//! Log record identifiers.

use std::fmt;
use std::str::FromStr;

use anyhow::Context;
use serde::{Deserialize, Serialize};

/// A type 1 LRI (`DB2READLOG_LRI_1`): `part1` is the log flush sequence and
/// `part2` the log sequence number. Field order makes the derived `Ord` match
/// log order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Lri {
    #[serde(rename = "type", default = "type_1", deserialize_with = "only_type_1")]
    kind: u64,
    pub part1: u64,
    pub part2: u64,
}

fn type_1() -> u64 {
    1
}

fn only_type_1<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    match u64::deserialize(d)? {
        1 => Ok(1),
        other => Err(serde::de::Error::custom(format!(
            "unsupported LRI type {other}"
        ))),
    }
}

impl Lri {
    pub const fn new(part1: u64, part2: u64) -> Self {
        Self {
            kind: 1,
            part1,
            part2,
        }
    }
}

impl fmt::Display for Lri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.part1, self.part2)
    }
}

impl FromStr for Lri {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        s.split_once(':')
            .and_then(|(a, b)| Some(Self::new(a.trim().parse().ok()?, b.trim().parse().ok()?)))
            .with_context(|| format!("expected an LRI as PART1:PART2, got {s:?}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orders_by_part1_then_part2() {
        assert!(Lri::new(1, 900) < Lri::new(2, 1));
        assert!(Lri::new(2, 1) < Lri::new(2, 2));
    }

    #[test]
    fn parses_what_it_prints() {
        let lri = Lri::new(5730, 371142);
        assert_eq!(lri.to_string().parse::<Lri>().unwrap(), lri);
        assert!("5730".parse::<Lri>().is_err());
    }
}
