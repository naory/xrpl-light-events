//! Turns one decoded transaction into events for every account it touches.

mod accounts;
mod balance;
mod payment;
mod security;
mod trustline;

use std::collections::HashMap;

use serde_json::Value;

use crate::decode::DecodedTx;
use crate::event::{Draft, Event, Kind, TxRef};
use crate::ledger::{LedgerRecord, TxRecord};

/// Seconds between the Unix epoch and the Ripple epoch (2000-01-01 UTC).
pub const RIPPLE_EPOCH_OFFSET: u64 = 946_684_800;

/// Everything the transaction did, for all accounts, in a fixed order.
pub fn extract(tx: &DecodedTx) -> Vec<Draft> {
    let mut out = accounts::extract(tx);
    out.extend(payment::extract(tx));
    out.extend(balance::extract(tx));
    out.extend(trustline::extract(tx));
    out.extend(security::extract(tx));
    out
}

/// [`extract`], with the ledger's details and an id on every event.
pub fn to_events(
    ledger: &LedgerRecord,
    record: &TxRecord,
    tx: &DecodedTx,
    late: bool,
) -> Vec<Event> {
    let tx_ref = TxRef {
        ledger_index: ledger.seq,
        ledger_hash: ledger.hash.clone(),
        close_time: u64::from(ledger.close_time) + RIPPLE_EPOCH_OFFSET,
        tx_index: record.index,
        tx_hash: record.hash.clone(),
        tx_type: tx.tx_type.clone(),
        result: tx.result.clone(),
    };
    let mut counts: HashMap<(Kind, String), u32> = HashMap::new();
    extract(tx)
        .into_iter()
        .map(|d| {
            let n = counts.entry((d.kind, d.account.clone())).or_default();
            let event_id = format!("{}:{}:{}:{n}", record.hash, d.kind.name(), d.account);
            *n += 1;
            Event {
                event_id,
                kind: d.kind,
                account: Some(d.account),
                tx: Some(tx_ref.clone()),
                late,
                details: d.details,
            }
        })
        .collect()
}

/// One affected ledger object from the metadata.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Node<'a> {
    /// `CreatedNode`, `ModifiedNode` or `DeletedNode`.
    pub action: &'a str,
    pub entry_type: &'a str,
    body: &'a Value,
}

impl<'a> Node<'a> {
    /// The object after the transaction: `FinalFields`, or `NewFields` if it was created.
    pub fn fields(&self) -> Option<&'a Value> {
        self.body
            .get("FinalFields")
            .or_else(|| self.body.get("NewFields"))
    }

    /// The old values of the fields that changed, except fields that did not exist before.
    pub fn previous(&self) -> Option<&'a Value> {
        self.body.get("PreviousFields")
    }
}

pub(crate) fn nodes(tx: &DecodedTx) -> impl Iterator<Item = Node<'_>> {
    tx.meta_json
        .get("AffectedNodes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|n| n.as_object()?.iter().next())
        .map(|(action, body)| Node {
            action,
            entry_type: text(body, "LedgerEntryType").unwrap_or_default(),
            body,
        })
}

pub(crate) fn succeeded(tx: &DecodedTx) -> bool {
    tx.result.starts_with("tes")
}

pub(crate) fn text<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str)
}

pub(crate) fn number(v: &Value, key: &str) -> Option<u32> {
    v.get(key)
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
}
