//! The only way ledgers are accounted for: match, then commit events and coverage together.

use std::sync::Arc;

use anyhow::{ensure, Context, Result};

use crate::decode::decode;
use crate::event::Event;
use crate::extract::to_events;
use crate::ledger::{LedgerRecord, TxRecord};
use crate::store::{Matched, Prepared, Rules, Store, Undecoded};

/// Applies consecutive ledgers, oldest first, in one commit. Ledgers that are already covered are
/// skipped. `late` marks ledgers that come from backfill. Returns the number of new events.
pub fn apply_ledgers(store: &Store, ledgers: &[LedgerRecord], late: bool) -> Result<usize> {
    ensure!(
        ledgers.windows(2).all(|w| w[0].seq + 1 == w[1].seq),
        "ledgers are not consecutive"
    );
    loop {
        let rules = store.rules();
        let prepared = ledgers
            .iter()
            .map(|l| prepare(&rules, l, late))
            .collect::<Result<Vec<_>>>()?;
        if let Some(new_events) = store.commit(&rules, &prepared, late)? {
            return Ok(new_events);
        }
        // A subscription was added or removed in the meantime. Match again.
    }
}

/// Tries again to decode transactions that an earlier version could not. Returns how many worked.
pub fn retry_undecoded(store: &Store) -> Result<usize> {
    let mut repaired = 0;
    for row in store.undecoded()? {
        let ledger = row.ledger();
        let tx = &ledger.txs[0];
        let Ok(decoded) = decode(tx) else { continue };
        loop {
            let rules = store.rules();
            let events = matched(&rules, to_events(&ledger, tx, &decoded, true));
            if store.resolve_undecoded(&rules, &tx.hash, &events)? {
                break;
            }
        }
        repaired += 1;
    }
    Ok(repaired)
}

fn prepare(rules: &Arc<Rules>, ledger: &LedgerRecord, late: bool) -> Result<Prepared> {
    let mut events = Vec::new();
    let mut undecoded = Vec::new();
    for tx in &ledger.txs {
        let (tx_blob, meta_blob) = raw(tx)?;
        if !rules.watched.mentions(&tx_blob) && !rules.watched.mentions(&meta_blob) {
            continue;
        }
        match decode(tx) {
            Ok(decoded) => events.extend(matched(rules, to_events(ledger, tx, &decoded, late))),
            Err(error) => undecoded.push(Undecoded {
                tx_hash: tx.hash.clone(),
                ledger_seq: ledger.seq,
                ledger_hash: ledger.hash.clone(),
                close_time: ledger.close_time,
                tx_index: tx.index,
                tx_blob,
                meta_blob,
                error,
            }),
        }
    }
    Ok(Prepared {
        seq: ledger.seq,
        hash: ledger.hash.clone(),
        close_time: ledger.close_time,
        events,
        undecoded,
    })
}

fn raw(tx: &TxRecord) -> Result<(Vec<u8>, Vec<u8>)> {
    let bytes = |hex: &str| hex::decode(hex).with_context(|| format!("{} is not hex", tx.hash));
    Ok((bytes(&tx.tx_blob)?, bytes(&tx.meta_blob)?))
}

/// Keeps the events somebody subscribed to.
fn matched(rules: &Rules, events: Vec<Event>) -> Vec<Matched> {
    events
        .into_iter()
        .filter_map(|event| {
            let seq = event.tx.as_ref()?.ledger_index;
            let subs: Vec<usize> = (0..rules.subs.len())
                .filter(|&i| {
                    let sub = &rules.subs[i];
                    sub.active_from <= seq && sub.rule.matches(&event)
                })
                .collect();
            (!subs.is_empty()).then_some(Matched { event, subs })
        })
        .collect()
}
