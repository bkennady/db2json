//! What kind of database the log comes from, and the checks that keep reading
//! it safe.
//!
//! On pureScale `db2ReadLog` merges every member's log stream into one, so a
//! single reader sees them all. IBM does not say whether type 1 LRIs keep
//! increasing across that merge. The checkpoint depends on it (commits at or
//! before `committed` are skipped, and reading resumes at `restart`), so it is
//! checked on every record rather than assumed.

use anyhow::bail;

use crate::lri::Lri;
use crate::parser::{LogRecord, LogStream};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Topology {
    /// One member, one log stream.
    #[default]
    SingleMember,
    /// Several members, each with its own log stream, merged by `db2ReadLog`.
    /// Experimental: never run against a cluster.
    PureScale,
}

/// Checks each record, in the order read, against what the checkpoint relies on.
#[derive(Debug)]
pub struct LogOrder {
    topology: Topology,
    last: Option<Lri>,
}

impl LogOrder {
    pub fn new(topology: Topology) -> Self {
        Self {
            topology,
            last: None,
        }
    }

    pub fn check(&mut self, record: &LogRecord<'_>) -> anyhow::Result<()> {
        if let Some(last) = self.last
            && record.lri <= last
        {
            bail!(
                "log record {} came after {last}; db2json relies on log positions increasing \
                 and cannot continue safely",
                record.lri
            );
        }
        match self.topology {
            Topology::SingleMember if record.stream != LogStream(0) => bail!(
                "the log holds records from log stream {}: this looks like pureScale; set \
                 ALLOW_PURESCALE=true to read it",
                record.stream
            ),
            Topology::SingleMember | Topology::PureScale => {}
        }
        self.last = Some(record.lri);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::records;
    use crate::parser::testing::record_on;

    fn check_all(topology: Topology, log: &[Vec<u8>]) -> anyhow::Result<()> {
        let bytes = log.concat();
        let mut order = LogOrder::new(topology);
        records(&bytes).try_for_each(|r| order.check(&r.unwrap()))
    }

    const COMMIT: &[u8] = &[0; 8];

    #[test]
    fn log_positions_must_increase() {
        for lsns in [[10, 10], [11, 10]] {
            let log = [
                record_on(0, 0x84, 1, lsns[0], COMMIT),
                record_on(1, 0x84, 1, lsns[1], COMMIT),
            ];
            let error = check_all(Topology::PureScale, &log).unwrap_err();
            assert!(
                error.to_string().contains("cannot continue safely"),
                "{error:#}"
            );
        }
    }

    #[test]
    fn a_second_stream_is_refused_on_a_single_member() {
        let log = [
            record_on(0, 0x84, 1, 10, COMMIT),
            record_on(1, 0x84, 1, 11, COMMIT),
        ];
        let error = check_all(Topology::SingleMember, &log).unwrap_err();
        assert!(error.to_string().contains("ALLOW_PURESCALE"), "{error:#}");
    }

    #[test]
    fn purescale_accepts_interleaved_streams() {
        let log = [
            record_on(1, 0x84, 1, 10, COMMIT),
            record_on(0, 0x84, 1, 11, COMMIT),
            record_on(1, 0x84, 2, 12, COMMIT),
        ];
        check_all(Topology::PureScale, &log).unwrap();
    }
}
