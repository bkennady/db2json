//! Runs the `db2json` binary, to check what only the whole program does: how
//! settings reach it, what it prints where, and its exit status.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

/// Replays the gaps capture with only `env` set, plus `args` after `replay DIR`.
fn replay(env: &[(&str, &str)], args: &[&str]) -> Output {
    // Coverage tools tell the binary where to write through this variable.
    let profile = std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v));
    Command::new(env!("CARGO_BIN_EXE_db2json"))
        .env_clear()
        .envs(profile)
        .envs(env.iter().copied())
        .arg("replay")
        .arg(fixture("db2-12.1-gaps"))
        .args(args)
        .output()
        .unwrap()
}

/// Standard error without colour codes.
fn stderr(output: &Output) -> String {
    let text = String::from_utf8(output.stderr.clone()).unwrap();
    let mut plain = String::new();
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            chars.by_ref().find(|c| c.is_ascii_alphabetic());
        } else {
            plain.push(c);
        }
    }
    plain
}

/// The `ID` of each event on standard output.
fn ids(output: &Output) -> Vec<i64> {
    String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(|line| {
            let event: serde_json::Value = serde_json::from_str(line).unwrap();
            event["after"]["ID"].as_i64().unwrap()
        })
        .collect()
}

const ONLY_G_LOAD: (&str, &str) = ("TABLES", "DB2INST1.G_LOAD");

#[test]
fn a_data_gap_exits_with_status_3_and_names_the_rule_that_allows_it() {
    let output = replay(&[ONLY_G_LOAD], &[]);
    let log = stderr(&output);
    assert_eq!(output.status.code(), Some(3), "{log}");
    // Events before the gap are still written, and only events go to stdout.
    assert_eq!(ids(&output), [1]);
    assert!(
        log.contains("IGNORE_GAPS=load:DB2INST1.G_LOAD@8608:5084389"),
        "{log}"
    );
}

#[test]
fn an_allowed_gap_is_logged_without_row_data() {
    let rule = ("IGNORE_GAPS", "load:DB2INST1.G_LOAD@8608:5084389");
    let output = replay(&[ONLY_G_LOAD, rule], &[]);
    let log = stderr(&output);
    assert_eq!(output.status.code(), Some(0), "{log}");
    assert_eq!(ids(&output), [1, 3]);
    let warning = log
        .lines()
        .find(|line| line.contains("continuing because IGNORE_GAPS allows it"))
        .unwrap_or_else(|| panic!("no warning in:\n{log}"));
    assert!(warning.contains("WARN"), "{warning}");
    assert!(warning.contains("gap=load"), "{warning}");
    assert!(warning.contains("lri=8608:5084389"), "{warning}");
    assert!(warning.contains(r#"table="G_LOAD""#), "{warning}");
    assert!(!log.contains("\"ID\""), "row data in the log:\n{log}");
}

#[test]
fn ignore_gaps_can_be_a_flag_or_in_the_config_file() {
    let output = replay(&[ONLY_G_LOAD], &["--ignore-gaps", "not_logged,load"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(ids(&output), [1, 3]);

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("db2json.toml");
    std::fs::write(
        &config,
        "tables = [\"DB2INST1.G_LOAD\"]\nignore_gaps = [\"load:DB2INST1.*\"]\n",
    )
    .unwrap();
    let output = replay(&[], &["--config", config.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(ids(&output), [1, 3]);
}

#[test]
fn an_empty_ignore_gaps_variable_stops_at_every_gap() {
    let output = replay(&[ONLY_G_LOAD, ("IGNORE_GAPS", "")], &[]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    assert_eq!(ids(&output), [1]);
}

#[test]
fn an_empty_tables_variable_means_every_table() {
    let allow = ("IGNORE_GAPS", "load,not_logged");
    let output = replay(&[("TABLES", ""), allow], &[]);
    let log = stderr(&output);
    assert_eq!(output.status.code(), Some(0), "{log}");
    // Every logged row of all four tables: G_NLI, G_LOAD, G_OTHER, G_NEW.
    assert_eq!(ids(&output), [1, 3, 1, 3, 1, 2]);
}

#[test]
fn a_rule_that_does_not_parse_is_refused_before_reading() {
    let output = replay(&[ONLY_G_LOAD, ("IGNORE_GAPS", "loads")], &[]);
    let log = stderr(&output);
    assert_eq!(output.status.code(), Some(1), "{log}");
    assert!(output.stdout.is_empty());
    assert!(log.contains(r#"IGNORE_GAPS entry "loads""#), "{log}");
}

#[test]
fn excluded_tables_emit_nothing_and_their_gaps_do_not_stop_us() {
    let output = replay(&[], &[]);
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));
    // Every table with a gap left out: only G_OTHER's row comes through.
    let exclude = (
        "EXCLUDE_TABLES",
        "DB2INST1.G_NLI,DB2INST1.G_LOAD,DB2INST1.G_NEW",
    );
    let output = replay(&[exclude], &[]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(ids(&output), [1]);
    // The flag form, beside TABLES: excluding wins over including.
    let output = replay(
        &[("TABLES", "DB2INST1.G_OTHER,DB2INST1.G_LOAD")],
        &["--exclude-tables", "DB2INST1.G_LOAD"],
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(ids(&output), [1]);
}
