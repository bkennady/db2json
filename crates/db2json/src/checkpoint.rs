//! Durable record of how far delivery has got.

use std::fs::{self, File};
use std::io::{BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::lri::Lri;

const VERSION: u32 = 1;

/// Two positions are needed because transactions overlap in the log. If A is
/// still open when B commits, B has been delivered but A's earlier changes have
/// not: reading must resume from A's first change, without sending B again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// Start reading here.
    pub restart: Lri,
    /// Transactions whose commit record is at or before this were delivered.
    pub committed: Option<Lri>,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    version: u32,
    database: String,
    restart_lri: Lri,
    committed_lri: Option<Lri>,
}

pub struct CheckpointStore {
    path: PathBuf,
    database: String,
}

impl CheckpointStore {
    pub fn new(path: impl Into<PathBuf>, database: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            database: database.into(),
        }
    }

    /// Returns `None` on first run. A checkpoint that exists but cannot be used
    /// is an error: starting over silently would skip or repeat changes.
    pub fn load(&self) -> anyhow::Result<Option<Position>> {
        let text = match fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e).context(format!("reading {}", self.path.display())),
        };
        let stored: Stored = serde_json::from_str(&text)
            .with_context(|| format!("{} is not a valid checkpoint", self.path.display()))?;
        if stored.version != VERSION {
            bail!(
                "{} has unsupported version {}",
                self.path.display(),
                stored.version
            );
        }
        if stored.database != self.database {
            bail!(
                "{} belongs to database {}, but we are connected to {}",
                self.path.display(),
                stored.database,
                self.database
            );
        }
        Ok(Some(Position {
            restart: stored.restart_lri,
            committed: stored.committed_lri,
        }))
    }

    /// Replaces the checkpoint. A crash leaves either the old or the new one.
    pub fn save(&self, position: Position) -> anyhow::Result<()> {
        let stored = Stored {
            version: VERSION,
            database: self.database.clone(),
            restart_lri: position.restart,
            committed_lri: position.committed,
        };
        replace_file(&self.path, &stored)
    }
}

/// Replaces the file at `path` with `value` as JSON. A crash leaves either the old
/// file or the new one.
pub(crate) fn replace_file(path: &Path, value: &impl Serialize) -> anyhow::Result<()> {
    let write = || -> anyhow::Result<()> {
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        fs::create_dir_all(dir)?;
        let mut temp = BufWriter::new(tempfile::NamedTempFile::new_in(dir)?);
        serde_json::to_writer_pretty(&mut temp, value)?;
        temp.write_all(b"\n")?;
        let temp = temp.into_inner()?;
        temp.as_file().sync_all()?;
        temp.persist(path)?;
        // Make the rename itself durable.
        File::open(dir)?.sync_all()?;
        Ok(())
    };
    write().with_context(|| format!("saving {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = CheckpointStore::new(dir.path().join("state/checkpoint.json"), "DB");
        assert_eq!(store.load().unwrap(), None);
        let first = Position {
            restart: Lri::new(1, 2),
            committed: None,
        };
        let second = Position {
            restart: Lri::new(3, 4),
            committed: Some(Lri::new(5, 6)),
        };
        for position in [first, second] {
            store.save(position).unwrap();
            assert_eq!(store.load().unwrap(), Some(position));
        }
        // No temporary files left behind.
        assert_eq!(fs::read_dir(dir.path().join("state")).unwrap().count(), 1);
    }

    #[test]
    fn refuses_a_corrupt_or_foreign_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let store = CheckpointStore::new(&path, "ONE");
        store
            .save(Position {
                restart: Lri::new(1, 2),
                committed: None,
            })
            .unwrap();
        assert!(CheckpointStore::new(&path, "TWO").load().is_err());
        fs::write(&path, "{").unwrap();
        assert!(store.load().is_err());
    }

    #[test]
    fn a_checkpoint_from_another_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        fs::write(
            &path,
            r#"{"version": 2, "database": "DB", "restart_lri": {"part1": 1, "part2": 2}, "committed_lri": null}"#,
        )
        .unwrap();
        let error = CheckpointStore::new(&path, "DB").load().unwrap_err();
        assert!(
            format!("{error:#}").contains("unsupported version 2"),
            "{error:#}"
        );
    }

    #[test]
    fn a_checkpoint_with_a_type_2_position_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        fs::write(
            &path,
            r#"{"version": 1, "database": "DB", "restart_lri": {"type": 2, "part1": 1, "part2": 2}, "committed_lri": null}"#,
        )
        .unwrap();
        let error = CheckpointStore::new(&path, "DB").load().unwrap_err();
        assert!(
            format!("{error:#}").contains("unsupported LRI type 2"),
            "{error:#}"
        );
    }
}
