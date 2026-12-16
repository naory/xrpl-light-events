//! Runs the extraction over an `xrpl-ingest` log file, without a node or a database.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, ErrorKind, Write};
use std::path::Path;

use anyhow::{ensure, Context, Result};

use crate::decode::decode;
use crate::event::{Details, Kind};
use crate::extract::to_events;
use crate::ledger::Record;
use crate::rules::{Rule, Spec};

const ACCOUNT_KINDS: [Kind; 6] = [
    Kind::AccountTx,
    Kind::PaymentReceived,
    Kind::PaymentSent,
    Kind::BalanceChanged,
    Kind::TrustLineChanged,
    Kind::SecurityChanged,
];

/// Prints events for `accounts` as JSON lines, or only totals if `all`.
pub fn run(log: &Path, accounts: &[String], all: bool) -> Result<()> {
    let rule = if all {
        None
    } else {
        ensure!(
            !accounts.is_empty(),
            "give at least one --account, or --all"
        );
        let spec = Spec {
            name: None,
            accounts: accounts.to_vec(),
            kinds: ACCOUNT_KINDS.to_vec(),
            destination_tag: None,
            asset: None,
            min_amount: None,
            webhook_url: None,
        };
        Some(spec.validate().map_err(anyhow::Error::msg)?)
    };
    let file = File::open(log).with_context(|| format!("opening {}", log.display()))?;
    let mut out = BufWriter::new(io::stdout().lock());
    match scan(BufReader::new(file), rule.as_ref(), &mut out) {
        // The reader went away, as with `| head`.
        Err(e) if is_broken_pipe(&e) => Ok(()),
        other => other,
    }
}

fn is_broken_pipe(e: &anyhow::Error) -> bool {
    e.downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == ErrorKind::BrokenPipe)
}

#[derive(Default)]
struct Totals {
    ledgers: u64,
    gaps: u64,
    txs: u64,
    decode_errors: u64,
    kinds: BTreeMap<Kind, u64>,
    security: BTreeMap<&'static str, u64>,
}

fn scan(mut log: impl BufRead, rule: Option<&Rule>, out: &mut impl Write) -> Result<()> {
    let mut totals = Totals::default();
    let mut line = String::new();
    loop {
        line.clear();
        log.read_line(&mut line)?;
        // The end, or a line that is still being written.
        if !line.ends_with('\n') {
            break;
        }
        let ledger = match serde_json::from_str(&line).context("reading a log line")? {
            Record::Ledger(l) => l,
            Record::Gap(_) => {
                totals.gaps += 1;
                continue;
            }
        };
        totals.ledgers += 1;
        for tx in &ledger.txs {
            totals.txs += 1;
            let decoded = match decode(tx) {
                Ok(d) => d,
                Err(e) => {
                    totals.decode_errors += 1;
                    eprintln!("ledger {} transaction {}: {e}", ledger.seq, tx.hash);
                    continue;
                }
            };
            for event in to_events(&ledger, tx, &decoded, false) {
                match rule {
                    Some(rule) if rule.matches(&event) => writeln!(out, "{}", event.to_json())?,
                    Some(_) => {}
                    None => {
                        *totals.kinds.entry(event.kind).or_default() += 1;
                        if let Details::Security { change, .. } = event.details {
                            *totals.security.entry(change).or_default() += 1;
                        }
                    }
                }
            }
        }
    }
    if rule.is_none() {
        totals.print(out)?;
    }
    out.flush()?;
    Ok(())
}

impl Totals {
    fn print(&self, out: &mut impl Write) -> io::Result<()> {
        let mut row = |name: &str, n: u64| writeln!(out, "{name:<26}{n:>10}");
        row("ledgers", self.ledgers)?;
        row("gaps", self.gaps)?;
        row("transactions", self.txs)?;
        row("decode errors", self.decode_errors)?;
        for (kind, n) in &self.kinds {
            row(kind.name(), *n)?;
        }
        for (change, n) in &self.security {
            row(&format!("  {change}"), *n)?;
        }
        Ok(())
    }
}
