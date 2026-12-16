use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Output};

use serde_json::Value;

const FULL: &str = include_str!("fixtures/ledgers-109005196-7.jsonl");

/// The two real ledgers, a gap, and a half-written last line, as a live log can have.
fn log(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("xle-scan-{name}-{}.jsonl", std::process::id()));
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(FULL.trim_end().as_bytes()).unwrap();
    f.write_all(b"\n{\"kind\":\"gap\",\"seq\":109005198,\"reason\":\"x\"}\n{\"kind\":\"led")
        .unwrap();
    path
}

fn scan(name: &str, args: &[&str]) -> Output {
    let path = log(name);
    let out = Command::new(env!("CARGO_BIN_EXE_xrpl-light-events"))
        .arg("scan")
        .arg("--log")
        .arg(&path)
        .args(args)
        .output()
        .unwrap();
    std::fs::remove_file(path).unwrap();
    out
}

#[test]
fn prints_the_events_of_one_account() {
    let account = "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De";
    let out = scan("one", &["--account", account]);
    assert!(out.status.success(), "{out:?}");
    let events: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(!events.is_empty());
    assert!(events.iter().all(|e| e["account"] == account));
}

#[test]
fn prints_totals() {
    let out = scan("all", &["--all"]);
    assert!(out.status.success(), "{out:?}");
    let text = String::from_utf8(out.stdout).unwrap();
    for (name, n) in [
        ("ledgers", "2"),
        ("gaps", "1"),
        ("transactions", "310"),
        ("decode errors", "0"),
    ] {
        let line = text.lines().find(|l| l.starts_with(name)).unwrap();
        assert_eq!(line.split_whitespace().last(), Some(n), "{line}");
    }
    assert!(text.contains("account.tx"));
}

#[test]
fn needs_an_account_or_all() {
    assert!(!scan("none", &[]).status.success());
    let out = scan("bad", &["--account", "nope"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("nope"));
}
