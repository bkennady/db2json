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
    Capture { dir: PathBuf },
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
            ExitCode::FAILURE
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
            replay::replay(&dir, settings.table_filter()?, on_error, &mut |event| {
                let line = to_ndjson(&[event]).context("serializing an event")?;
                std::io::stdout()
                    .write_all(&line)
                    .context("writing to stdout")
            })
        }
        #[cfg(feature = "db2")]
        Command::Capture { dir } => live::capture(&settings, &dir),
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
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use anyhow::Context;
    use db2json::checkpoint::{CheckpointStore, Position};
    use db2json::client::Client;
    use db2json::config::{Settings, SinkConfig, StartFrom};
    use db2json::decode::Decoder;
    use db2json::lri::Lri;
    use db2json::pipeline;
    use db2json::schema::SchemaCache;
    use db2json::sink::{EventSink, HttpSink, Shutdown, StdoutSink};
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

    pub fn capture(settings: &Settings, dir: &Path) -> anyhow::Result<()> {
        let mut client = connect(settings)?;
        let from = first_position(settings, &mut client)?;
        client.capture(from, dir)
    }

    pub fn run(settings: &Settings) -> anyhow::Result<()> {
        // Report bad settings before connecting.
        let (options, sink) = (settings.pipeline()?, settings.sink()?);
        let filter = settings.table_filter()?;
        let mut client = connect(settings)?;

        let checkpoints = CheckpointStore::new(settings.checkpoint_path(), client.database());
        let start = match checkpoints.load()? {
            Some(position) => position,
            None => {
                let restart = first_position(settings, &mut client)?;
                let position = Position {
                    restart,
                    committed: None,
                };
                // Saved now so that a crash before the first event loses nothing.
                checkpoints.save(position)?;
                position
            }
        };
        tracing::info!(
            version = env!("CARGO_PKG_VERSION"),
            database = client.database(),
            from = %start.restart,
            "reading the log"
        );
        let decoder = Decoder {
            database: client.database().to_string(),
            filter,
            on_error: settings.on_decode_error.unwrap_or_default(),
            schemas: SchemaCache::default(),
        };

        let runtime = Runtime::new().context("starting the async runtime")?;
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = stop_on_signal(&runtime, stop.clone())?;
        let sink: Box<dyn EventSink> = match sink {
            SinkConfig::Stdout => Box::new(StdoutSink),
            SinkConfig::Http(config) => Box::new(HttpSink::new(config, shutdown)?),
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
