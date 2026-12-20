//! Changes that Db2 made without logging them, so db2json cannot see them.
//!
//! A gap in a table we emit stops db2json with [`DataGap`], unless a rule in
//! `IGNORE_GAPS` allows it. See `docs/log-format.md` for how each is detected.

use std::fmt;
use std::str::FromStr;

use anyhow::{Context, bail};

use crate::lri::Lri;

/// Exit status when db2json stops at a [`DataGap`]. Restarting does not help:
/// the same record stops it again until a rule allows the gap.
pub const EXIT_DATA_GAP: u8 = 3;

/// Why changes to a table are missing from the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GapKind {
    /// The `LOAD` utility wrote rows without logging them.
    Load,
    /// `NOT LOGGED INITIALLY` was in effect: from `ALTER TABLE ... ACTIVATE NOT
    /// LOGGED INITIALLY`, or in the transaction that created the table with it.
    NotLogged,
    /// `ALTER TABLE ... DATA CAPTURE NONE`: later changes are logged without
    /// what db2json needs.
    CaptureDisabled,
    /// Db2 could not expand a compressed row: the dictionary it was compressed
    /// with is gone, typically after `REORG ... RESETDICTIONARY` ran twice while
    /// db2json was behind. Every such change is its own gap.
    Dictionary,
    /// A data manager record db2json has never seen, so cannot apply. It may
    /// change rows in ways the events would not show.
    UnknownRecord,
    /// Db2 undid a change that db2json should have read and did not find, so the
    /// transaction may hold a row that was rolled back.
    UnmatchedUndo,
}

impl GapKind {
    const ALL: [Self; 6] = [
        Self::Load,
        Self::NotLogged,
        Self::CaptureDisabled,
        Self::Dictionary,
        Self::UnknownRecord,
        Self::UnmatchedUndo,
    ];

    /// The name used in `IGNORE_GAPS`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Load => "load",
            Self::NotLogged => "not_logged",
            Self::CaptureDisabled => "capture_disabled",
            Self::Dictionary => "dictionary",
            Self::UnknownRecord => "unknown_record",
            Self::UnmatchedUndo => "unmatched_undo",
        }
    }

    fn consequence(self) -> &'static str {
        match self {
            Self::Load => "rows written by LOAD are not in the log",
            Self::NotLogged => {
                "changes made while NOT LOGGED INITIALLY was active are not in the log"
            }
            Self::CaptureDisabled => {
                "DATA CAPTURE NONE was set, so later changes cannot be captured"
            }
            Self::Dictionary => {
                "a change was compressed with a dictionary Db2 no longer has, so it cannot \
                 be read; since then REORG RESETDICTIONARY probably ran more than once, or the \
                 table was dropped"
            }
            Self::UnknownRecord => {
                "the log holds a data manager record db2json does not understand, so the \
                 table's changes may be missing or wrong; the warning logged when it was read \
                 names its function code"
            }
            Self::UnmatchedUndo => {
                "part of a transaction was rolled back, and db2json did not find a change that \
                 was undone, so a row it has may be one that is gone; please report it"
            }
        }
    }
}

impl fmt::Display for GapKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for GapKind {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.name() == s)
            .with_context(|| {
                let names: Vec<_> = Self::ALL.iter().map(|k| k.name()).collect();
                format!("unknown gap {s:?}: expected one of {}", names.join(", "))
            })
    }
}

/// db2json stopped because a table it emits has changes the log does not hold.
#[derive(Debug, thiserror::Error)]
#[error(
    "{schema}.{table}: {consequence} (LRI {lri}); bring the receiver's copy of the table up \
     to date another way, then allow {which} with IGNORE_GAPS={kind}:{schema}.{table}{at}",
    consequence = kind.consequence(),
    // One REORG can leave many unreadable changes. A rule per change would mean a
    // restart per change, so the suggested rule covers the table at every position.
    which = if *kind == GapKind::Dictionary { "every such change" } else { "this gap" },
    at = if *kind == GapKind::Dictionary { String::new() } else { format!("@{lri}") },
)]
pub struct DataGap {
    pub kind: GapKind,
    pub schema: String,
    pub table: String,
    pub lri: Lri,
}

/// One entry of `IGNORE_GAPS`: `KIND[:SCHEMA.TABLE][@PART1:PART2]`. The table may
/// be `SCHEMA.*`. Without a table it covers every table, and without an LRI every
/// position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GapRule {
    kind: GapKind,
    table: Option<(String, String)>,
    lri: Option<Lri>,
}

impl FromStr for GapRule {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        let s = s.trim();
        let explain =
            || format!("IGNORE_GAPS entry {s:?} is not KIND[:SCHEMA.TABLE][@PART1:PART2]");
        let (rest, lri) = match s.split_once('@') {
            Some((rest, lri)) => (rest, Some(lri.parse().with_context(explain)?)),
            None => (s, None),
        };
        let (kind, table) = match rest.split_once(':') {
            Some((kind, table)) => {
                let Some((schema, name)) = table.split_once('.') else {
                    bail!(explain());
                };
                if schema.is_empty() || name.is_empty() {
                    bail!(explain());
                }
                (kind, Some((schema.to_string(), name.to_string())))
            }
            None => (rest, None),
        };
        Ok(Self {
            kind: kind.parse().with_context(explain)?,
            table,
            lri,
        })
    }
}

impl GapRule {
    fn allows(&self, kind: GapKind, schema: &str, table: &str, lri: Lri) -> bool {
        self.kind == kind
            && self.lri.is_none_or(|at| at == lri)
            && self
                .table
                .as_ref()
                .is_none_or(|(s, t)| s == schema && (t == "*" || t == table))
    }
}

/// The gaps the user has accepted. Empty, the default, stops at every gap.
#[derive(Debug, Clone, Default)]
pub struct IgnoredGaps(Vec<GapRule>);

impl IgnoredGaps {
    /// Parses rules. Empty entries are skipped, so that `IGNORE_GAPS=` with
    /// nothing after it allows nothing rather than failing.
    pub fn parse<S: AsRef<str>>(rules: &[S]) -> anyhow::Result<Self> {
        rules
            .iter()
            .filter(|rule| !rule.as_ref().trim().is_empty())
            .map(|rule| rule.as_ref().parse())
            .collect::<anyhow::Result<_>>()
            .map(Self)
    }

    /// Whether a rule allows the gap whichever table it is in.
    pub fn allows_in_any_table(&self, kind: GapKind, lri: Lri) -> bool {
        self.0
            .iter()
            .any(|rule| rule.table.is_none() && rule.allows(kind, "", "", lri))
    }

    /// Returns the gap as an error unless a rule allows it.
    pub fn check(&self, gap: DataGap) -> Result<(), DataGap> {
        let allowed = self
            .0
            .iter()
            .any(|rule| rule.allows(gap.kind, &gap.schema, &gap.table, gap.lri));
        if allowed {
            tracing::warn!(
                gap = %gap.kind,
                schema = gap.schema,
                table = gap.table,
                lri = %gap.lri,
                "{}; continuing because IGNORE_GAPS allows it",
                gap.kind.consequence()
            );
            Ok(())
        } else {
            Err(gap)
        }
    }
}

/// The exit status for an error that ended the process.
pub fn exit_status(error: &anyhow::Error) -> u8 {
    if error.downcast_ref::<DataGap>().is_some() {
        EXIT_DATA_GAP
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gap(kind: GapKind, table: &str, lri: Lri) -> DataGap {
        DataGap {
            kind,
            schema: "APP".into(),
            table: table.into(),
            lri,
        }
    }

    const AT: Lri = Lri::new(8608, 5084389);

    #[test]
    fn every_gap_stops_by_default() {
        let none = IgnoredGaps::default();
        for kind in GapKind::ALL {
            assert!(none.check(gap(kind, "T", AT)).is_err(), "{kind}");
        }
    }

    #[test]
    fn a_rule_allows_only_what_it_names() {
        let rules = IgnoredGaps::parse(&[
            "capture_disabled",
            "load:APP.STAGING",
            "not_logged:APP.*@8608:5084389",
        ])
        .unwrap();
        let allowed = |kind, table, lri| rules.check(gap(kind, table, lri)).is_ok();
        // A kind on its own covers every table.
        assert!(allowed(GapKind::CaptureDisabled, "ANY", AT));
        // A table narrows it.
        assert!(allowed(GapKind::Load, "STAGING", AT));
        assert!(!allowed(GapKind::Load, "ORDERS", AT));
        // An LRI allows that one gap, and later ones still stop.
        assert!(allowed(GapKind::NotLogged, "ORDERS", AT));
        assert!(!allowed(GapKind::NotLogged, "ORDERS", Lri::new(8609, 1)));
    }

    #[test]
    fn rules_that_do_not_parse_are_errors() {
        for bad in [
            "loads",
            "LOAD",
            "load:ORDERS",
            "load:APP.",
            "load@8608",
            "load:APP.T@x:y",
            "*",
        ] {
            assert!(IgnoredGaps::parse(&[bad]).is_err(), "{bad:?}");
        }
        assert!(IgnoredGaps::parse(&[" load "]).is_ok());
    }

    #[test]
    fn an_empty_setting_allows_nothing() {
        // As from IGNORE_GAPS= in a compose file or a shell.
        for empty in [&[""][..], &["", " "], &[]] {
            let rules = IgnoredGaps::parse(empty).unwrap();
            assert!(
                rules.check(gap(GapKind::Load, "T", AT)).is_err(),
                "{empty:?}"
            );
        }
    }

    #[test]
    fn the_error_names_the_rule_that_would_allow_it() {
        let message = gap(GapKind::Load, "ORDERS", AT).to_string();
        assert!(
            message.starts_with("APP.ORDERS: rows written by LOAD"),
            "{message}"
        );
        let rule = message.rsplit_once("IGNORE_GAPS=").unwrap().1;
        let rules = IgnoredGaps::parse(&[rule]).unwrap();
        assert!(rules.check(gap(GapKind::Load, "ORDERS", AT)).is_ok());
    }

    #[test]
    fn every_kind_explains_what_is_missing() {
        for (kind, cause) in [
            (GapKind::Load, "LOAD"),
            (GapKind::NotLogged, "NOT LOGGED INITIALLY"),
            (GapKind::CaptureDisabled, "DATA CAPTURE NONE"),
            (GapKind::UnknownRecord, "does not understand"),
            (GapKind::UnmatchedUndo, "rolled back"),
        ] {
            let message = gap(kind, "T", AT).to_string();
            assert!(message.contains(cause), "{message}");
            let rule = format!("IGNORE_GAPS={}:APP.T@8608:5084389", kind.name());
            assert!(message.ends_with(&rule), "{message}");
            assert_eq!(kind.name().parse::<GapKind>().unwrap(), kind);
        }
    }

    #[test]
    fn a_data_gap_has_its_own_exit_status() {
        let error = anyhow::Error::new(gap(GapKind::Load, "T", AT)).context("decoding");
        assert_eq!(exit_status(&error), EXIT_DATA_GAP);
        assert_eq!(exit_status(&anyhow::anyhow!("anything else")), 1);
    }

    #[test]
    fn a_lost_dictionary_suggests_a_rule_for_the_whole_table() {
        let lri = Lri::new(1, 2);
        let message = gap(GapKind::Dictionary, "ORDERS", lri).to_string();
        assert!(
            message.ends_with("IGNORE_GAPS=dictionary:APP.ORDERS"),
            "{message}"
        );
        let rule = message.rsplit_once('=').unwrap().1;
        let rules = IgnoredGaps::parse(&[rule]).unwrap();
        assert!(
            rules
                .check(gap(GapKind::Dictionary, "ORDERS", Lri::new(3, 4)))
                .is_ok()
        );
        let load = gap(GapKind::Load, "ORDERS", lri).to_string();
        assert!(load.ends_with("IGNORE_GAPS=load:APP.ORDERS@1:2"), "{load}");
    }
}
