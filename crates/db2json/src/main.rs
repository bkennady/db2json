use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Context;
use clap::{Parser, Subcommand};
use db2json::config::Settings;
use db2json::event::to_ndjson;
use db2json::replay;
use tracing_subscriber::EnvFilter;

/// Change data capture for IBM Db2: reads the transaction log, emits JSON.
#[derive(Parser)]
#[command(version)]
struct Cli {
    /// TOML file with settings not given on the command line or in the
    /// environment
    #[arg(long, global = true, env = "DB2JSON_CONFIG")]
    config: Option<PathBuf>,
    #[command(flatten)]
    settings: Settings,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Stream changes until stopped (the default)
    Run,
    /// Save raw log bytes and table definitions, up to the end of the log
    Capture {
        dir: PathBuf,
        /// Also save the log unfiltered, which shows column renames. It holds
        /// changes to every table in the database
        #[arg(long)]
        unfiltered: bool,
    },
    /// Decode a saved capture to stdout, without a database
    Replay { dir: PathBuf },
}

fn main() -> ExitCode {
    // Standard output carries events, so logs go to standard error.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    match start(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("{e:#}");
            ExitCode::from(db2json::gaps::exit_status(&e))
        }
    }
}

fn start(cli: Cli) -> anyhow::Result<()> {
    let settings = match &cli.config {
        Some(path) => cli.settings.or(Settings::from_toml(path)?),
        None => cli.settings,
    };
    match cli.command.unwrap_or(Command::Run) {
        Command::Replay { dir } => {
            let on_error = settings.on_decode_error.unwrap_or_default();
            let (filter, gaps) = (settings.table_filter()?, settings.ignore_gaps()?);
            replay::replay(
                &dir,
                filter,
                on_error,
                gaps,
                settings.spill(),
                &mut |event| {
                    let line = to_ndjson(&[event]).context("serializing an event")?;
                    std::io::stdout()
                        .write_all(&line)
                        .context("writing to stdout")
                },
            )
        }
        #[cfg(feature = "db2")]
        Command::Capture { dir, unfiltered } => live::capture(&settings, &dir, unfiltered),
        #[cfg(feature = "db2")]
        Command::Run => live::run(&settings),
        #[cfg(not(feature = "db2"))]
        Command::Capture { .. } | Command::Run => {
            anyhow::bail!("this build cannot connect to Db2; rebuild with `--features db2`")
        }
    }
}

#[cfg(feature = "db2")]
mod live {
    use std::collections::HashSet;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use anyhow::Context;
    use db2json::checkpoint::{CheckpointStore, Position};
    use db2json::client::Client;
    use db2json::config::{Settings, SinkConfig, StartFrom};
    use db2json::decode::{Decoder, TableFilter};
    use db2json::history::History;
    use db2json::lri::Lri;
    use db2json::pipeline::{self, LogSource};
    use db2json::sink::{EventSink, HttpSink, Shutdown, StdoutSink};
    use db2json::topology::Topology;
    use tokio::runtime::Runtime;
    use tokio::signal::unix::{SignalKind, signal};
    use tokio::sync::watch;
    use tokio::time::Instant;

    /// How long a delivery in progress may take to finish at shutdown. Docker
    /// kills a container 10 seconds after asking it to stop.
    const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

    fn connect(settings: &Settings) -> anyhow::Result<Client> {
        // SAFETY: runs on the main thread before any other thread exists.
        // Without it libdb2 converts catalog names to the locale's code page.
        unsafe { std::env::set_var("DB2CODEPAGE", "1208") };
        Client::connect(settings.dsn()?, settings.log_buffer_bytes()?)
    }

    fn first_position(settings: &Settings, client: &mut Client) -> anyhow::Result<Lri> {
        let range = client.log_range()?;
        Ok(match settings.start_from.unwrap_or_default() {
            StartFrom::Current => range.current,
            StartFrom::Activation => range.activation,
            StartFrom::Lri(lri) => lri,
        })
    }

    /// Refuses pureScale unless the user opted in: it has never been run on a
    /// cluster, and IBM's documentation alone has been wrong before.
    fn topology(settings: &Settings, client: &mut Client) -> anyhow::Result<Topology> {
        if !client.is_purescale()? {
            return Ok(Topology::SingleMember);
        }
        anyhow::ensure!(
            settings.allow_purescale.unwrap_or(false),
            "this database is pureScale, which db2json has not been tested on; set \
             ALLOW_PURESCALE=true to read it anyway"
        );
        tracing::warn!(
            "reading a pureScale database: experimental; db2json stops if the merged log \
             breaks what it relies on"
        );
        Ok(Topology::PureScale)
    }

    /// Most tables named in the error about DATA CAPTURE NONE.
    const UNCAPTURED_SHOWN: usize = 20;

    /// Stops if a table the filter lets through has DATA CAPTURE NONE: its
    /// changes would be missing without a sign.
    ///
    /// Warns about patterns that match no table: a typo or a name in the wrong
    /// case would otherwise emit nothing, silently. Not an error, because the
    /// table may be created later.
    fn check_tables(filter: &TableFilter, client: &mut Client) -> anyhow::Result<()> {
        let tables = client.tables()?;
        let report = filter.report(&tables);
        if !report.uncaptured.is_empty() {
            let count = report.uncaptured.len();
            let mut names = report.uncaptured[..count.min(UNCAPTURED_SHOWN)].join(", ");
            if count > UNCAPTURED_SHOWN {
                names += &format!(" and {} more", count - UNCAPTURED_SHOWN);
            }
            anyhow::bail!(
                "{count} table(s) that TABLES and EXCLUDE_TABLES let through have DATA CAPTURE \
                 NONE, so their changes cannot be read from the log: {names}; run ALTER TABLE \
                 ... DATA CAPTURE CHANGES on them, or leave them out with EXCLUDE_TABLES"
            );
        }
        for pattern in &report.unmatched {
            tracing::warn!(
                pattern,
                "no table matches this pattern in TABLES or EXCLUDE_TABLES; names are case-sensitive"
            );
        }
        if !report.accepts_any {
            tracing::warn!(
                "TABLES and EXCLUDE_TABLES leave no existing table to emit; only tables created \
                 later will be"
            );
        }
        Ok(())
    }

    pub fn capture(settings: &Settings, dir: &Path, unfiltered: bool) -> anyhow::Result<()> {
        let mut client = connect(settings)?;
        // Captures are how pureScale support gets confirmed, so no opt-in is needed.
        let purescale = client.is_purescale()?;
        if purescale {
            tracing::warn!("capturing from a pureScale database");
        }
        let from = first_position(settings, &mut client)?;
        client.capture(from, dir, purescale, unfiltered)
    }

    pub fn run(settings: &Settings) -> anyhow::Result<()> {
        // Report bad settings before connecting.
        let (options, sink) = (settings.pipeline()?, settings.sink()?);
        let filter = settings.table_filter()?;
        let ignore_gaps = settings.ignore_gaps()?;
        let mut client = connect(settings)?;
        let topology = topology(settings, &mut client)?;
        check_tables(&filter, &mut client)?;

        let checkpoints = CheckpointStore::new(settings.checkpoint_path(), client.database());
        let history_path = settings.checkpoint_path().with_extension("schemas.json");
        let (start, history) = match checkpoints.load()? {
            Some(position) => (
                position,
                History::resume(&history_path, client.database(), position.restart)?,
            ),
            None => {
                let restart = first_position(settings, &mut client)?;
                // Saved, a position Db2 cannot read would fail every restart, even
                // after START_FROM is corrected.
                client.read(restart, &mut Vec::new())?;
                let position = Position {
                    restart,
                    committed: None,
                };
                // Saved now so that a crash before the first event loses nothing.
                checkpoints.save(position)?;
                // A history left by an earlier run says nothing about the log
                // between its end and here.
                let history = History::create(&history_path, client.database(), restart);
                (position, history)
            }
        };
        tracing::info!(
            version = env!("CARGO_PKG_VERSION"),
            server = client.server_version()?,
            database = client.database(),
            from = %start.restart,
            "reading the log"
        );
        let decoder = Decoder {
            database: client.database().to_string(),
            filter,
            on_error: settings.on_decode_error.unwrap_or_default(),
            ignore_gaps,
            history,
            skipped: HashSet::new(),
            topology,
        };

        let runtime = Runtime::new().context("starting the async runtime")?;
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = stop_on_signal(&runtime, stop.clone())?;
        let sink: Box<dyn EventSink> = match sink {
            SinkConfig::Stdout => Box::new(StdoutSink),
            SinkConfig::Http(config) => Box::new(HttpSink::new(config, shutdown)?),
            #[cfg(feature = "kafka")]
            SinkConfig::Kafka(config) => Box::new(db2json::sink::KafkaSink::new(config, shutdown)?),
            #[cfg(not(feature = "kafka"))]
            SinkConfig::Kafka(_) => unreachable!("Settings::sink refuses it in this build"),
        };
        pipeline::run(
            &runtime,
            &mut client,
            decoder,
            sink,
            checkpoints,
            start,
            &options,
            &stop,
        )
    }

    /// Requests a stop on SIGTERM or SIGINT.
    fn stop_on_signal(runtime: &Runtime, stop: Arc<AtomicBool>) -> anyhow::Result<Shutdown> {
        let _in_runtime = runtime.enter();
        let mut term = signal(SignalKind::terminate()).context("listening for SIGTERM")?;
        let mut int = signal(SignalKind::interrupt()).context("listening for SIGINT")?;
        let (stopping, shutdown) = watch::channel(None);
        runtime.spawn(async move {
            tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
            tracing::info!("stopping");
            stop.store(true, Ordering::Relaxed);
            stopping.send_replace(Some(Instant::now() + SHUTDOWN_GRACE));
        });
        Ok(shutdown)
    }
}
