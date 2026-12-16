//! Settings from the command line, the environment and a TOML file, in that
//! order of precedence.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use serde::{Deserialize, Deserializer};

use crate::decode::{OnDecodeError, TableFilter};
use crate::lri::Lri;
use crate::pipeline;
use crate::sink::HttpConfig;
use crate::tx_buffer::SpillConfig;

/// Every setting, all optional, as given by one source.
#[derive(Debug, Default, Clone, clap::Args, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Settings {
    /// Db2 connection string. Prefer the environment variable: command lines are
    /// visible to other users
    #[arg(long, global = true, env = "DB2_DSN", hide_env_values = true)]
    pub dsn: Option<Secret>,
    /// Where to start without a checkpoint: `current`, `activation` (when the
    /// database was last activated) or an LRI as PART1:PART2
    #[arg(long, global = true, env = "START_FROM")]
    pub start_from: Option<StartFrom>,
    /// Only emit these tables: SCHEMA.TABLE or SCHEMA.*, comma separated
    #[arg(long, global = true, env = "TABLES", value_delimiter = ',')]
    pub tables: Option<Vec<String>>,
    /// Pause between reads once the log is exhausted
    #[arg(long, global = true, env = "POLL_INTERVAL_MS")]
    pub poll_interval_ms: Option<u64>,
    /// Size of the db2ReadLog buffer
    #[arg(long, global = true, env = "LOG_BUFFER_BYTES")]
    pub log_buffer_bytes: Option<u32>,
    /// What to do with a row that cannot be decoded
    #[arg(long, global = true, env = "ON_DECODE_ERROR", value_enum)]
    pub on_decode_error: Option<OnDecodeError>,
    #[arg(long, global = true, env = "CHECKPOINT_PATH")]
    pub checkpoint_path: Option<PathBuf>,
    #[arg(long, global = true, env = "SINK_MODE", value_enum)]
    pub sink_mode: Option<SinkMode>,
    /// Endpoint for the http sink. May contain credentials
    #[arg(long, global = true, env = "SINK_HTTP_URL", hide_env_values = true)]
    pub sink_http_url: Option<Secret>,
    /// `Authorization` header for the http sink
    #[arg(
        long,
        global = true,
        env = "SINK_HTTP_AUTHORIZATION",
        hide_env_values = true
    )]
    pub sink_http_authorization: Option<Secret>,
    #[arg(long, global = true, env = "SINK_HTTP_TIMEOUT_MS")]
    pub sink_http_timeout_ms: Option<u64>,
    /// Delivery attempts before exiting; 0 retries forever
    #[arg(long, global = true, env = "SINK_HTTP_MAX_ATTEMPTS")]
    pub sink_http_max_attempts: Option<u32>,
    /// Most events in one delivery
    #[arg(long, global = true, env = "BATCH_SIZE")]
    pub batch_size: Option<usize>,
    /// Bytes one transaction may hold in memory before spilling to disk
    #[arg(long, global = true, env = "SPILL_THRESHOLD_BYTES")]
    pub spill_threshold_bytes: Option<usize>,
    #[arg(long, global = true, env = "SPILL_DIR")]
    pub spill_dir: Option<PathBuf>,
}

macro_rules! first_set {
    ($a:expr, $b:expr; $($field:ident),+ $(,)?) => {
        Settings { $($field: $a.$field.or($b.$field)),+ }
    };
}

impl Settings {
    pub fn from_toml(path: &Path) -> anyhow::Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        // The error's own text quotes the line, which may hold a password.
        toml::from_str(&text).map_err(|e| {
            let line = e
                .span()
                .and_then(|span| text.get(..span.start))
                .map_or(0, |before| before.matches('\n').count())
                + 1;
            anyhow!("{} line {line}: {}", path.display(), e.message())
        })
    }

    /// Fills gaps in `self` from `other`.
    pub fn or(self, other: Self) -> Self {
        first_set!(self, other;
            dsn, start_from, tables, poll_interval_ms, log_buffer_bytes, on_decode_error,
            checkpoint_path, sink_mode, sink_http_url, sink_http_authorization,
            sink_http_timeout_ms, sink_http_max_attempts, batch_size, spill_threshold_bytes,
            spill_dir,
        )
    }

    pub fn dsn(&self) -> anyhow::Result<&str> {
        self.dsn
            .as_ref()
            .map(|s| s.0.as_str())
            .context("no database given: set DB2_DSN")
    }

    pub fn log_buffer_bytes(&self) -> anyhow::Result<u32> {
        let bytes = self.log_buffer_bytes.unwrap_or(1 << 20);
        // A buffer must hold the largest single record.
        ensure!(bytes >= 64 << 10, "log_buffer_bytes must be at least 65536");
        Ok(bytes)
    }

    pub fn table_filter(&self) -> anyhow::Result<TableFilter> {
        TableFilter::parse(self.tables.as_deref().unwrap_or_default())
    }

    pub fn checkpoint_path(&self) -> PathBuf {
        self.checkpoint_path
            .clone()
            .unwrap_or_else(|| "checkpoint.json".into())
    }

    pub fn sink(&self) -> anyhow::Result<SinkConfig> {
        Ok(match self.sink_mode.unwrap_or_default() {
            SinkMode::Stdout => SinkConfig::Stdout,
            SinkMode::Http => SinkConfig::Http(HttpConfig {
                url: self
                    .sink_http_url
                    .as_ref()
                    .context("the http sink needs SINK_HTTP_URL")?
                    .0
                    .parse()
                    .context("SINK_HTTP_URL is not a URL")?,
                timeout: Duration::from_millis(self.sink_http_timeout_ms.unwrap_or(30_000)),
                authorization: self.sink_http_authorization.clone(),
                max_attempts: self.sink_http_max_attempts.unwrap_or(0),
            }),
        })
    }

    pub fn pipeline(&self) -> anyhow::Result<pipeline::Options> {
        let batch_size = self.batch_size.unwrap_or(500);
        ensure!(batch_size > 0, "batch_size must be at least 1");
        let defaults = SpillConfig::default();
        Ok(pipeline::Options {
            poll_interval: Duration::from_millis(self.poll_interval_ms.unwrap_or(200)),
            batch_size,
            spill: SpillConfig {
                threshold: self.spill_threshold_bytes.unwrap_or(defaults.threshold),
                dir: self.spill_dir.clone().unwrap_or(defaults.dir),
            },
        })
    }
}

/// A string that never shows up in logs.
#[derive(Clone)]
pub struct Secret(pub String);

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // The original error would include the value.
        String::deserialize(d)
            .map(Self)
            .map_err(|_| serde::de::Error::custom("expected a string"))
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl FromStr for Secret {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.to_string()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StartFrom {
    #[default]
    Current,
    Activation,
    Lri(Lri),
}

impl FromStr for StartFrom {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        match s {
            "current" => Ok(Self::Current),
            "activation" => Ok(Self::Activation),
            lri => lri.parse().map(Self::Lri),
        }
    }
}

impl<'de> Deserialize<'de> for StartFrom {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum SinkMode {
    #[default]
    Stdout,
    Http,
}

pub enum SinkConfig {
    Stdout,
    Http(HttpConfig),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_source_wins_and_gaps_are_filled() {
        let cli = Settings {
            batch_size: Some(1),
            ..Default::default()
        };
        let file: Settings =
            toml::from_str("batch_size = 2\nstart_from = \"7:8\"\nsink_mode = \"http\"").unwrap();
        let merged = cli.or(file);
        assert_eq!(merged.batch_size, Some(1));
        assert_eq!(merged.start_from, Some(StartFrom::Lri(Lri::new(7, 8))));
        assert!(merged.sink().is_err(), "http without a URL");
    }

    #[test]
    fn typos_in_the_file_are_errors() {
        assert!(toml::from_str::<Settings>("batchsize = 2").is_err());
    }

    #[test]
    fn secrets_do_not_print() {
        let settings = Settings {
            dsn: Some(Secret("PWD=hunter2".into())),
            sink_http_url: Some(Secret("https://user:hunter2@example.com/".into())),
            ..Default::default()
        };
        assert!(!format!("{settings:?}").contains("hunter2"));
    }

    #[test]
    fn secrets_do_not_leak_through_parse_errors() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for bad in [
            "dns = 'PWD=41414141'",
            "dsn = PWD=41414141",
            "dsn = 41414141",
            "sink_http_url = 41414141",
        ] {
            std::fs::write(file.path(), format!("batch_size = 5\n{bad}\n")).unwrap();
            let error = format!("{:#}", Settings::from_toml(file.path()).unwrap_err());
            assert!(error.contains("line 2"), "{error}");
            assert!(!error.contains("41414141"), "{error}");
        }
    }
}
