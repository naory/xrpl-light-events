//! Ledger and transaction records, in the line format `xrpl-ingest` logs use.
// Ported from xrpl-ingest crates/ingest-log/src/lib.rs

use serde::{Deserialize, Serialize};

/// One line of the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    /// A quorum-validated ledger and its proven transaction set.
    Ledger(LedgerRecord),
    /// A ledger the fetcher could not get. A backfill job can fill it later.
    Gap(GapRecord),
}

impl Record {
    /// Ledger sequence this record is for.
    pub fn seq(&self) -> u32 {
        match self {
            Record::Ledger(l) => l.seq,
            Record::Gap(g) => g.seq,
        }
    }
}

/// A ledger as returned by the light node's `tx_set` RPC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRecord {
    /// Ledger sequence.
    pub seq: u32,
    /// Ledger hash, uppercase hex.
    pub hash: String,
    /// Transaction SHAMap root from the ledger header, uppercase hex.
    pub tx_root: String,
    /// Close time in seconds since the Ripple epoch (2000-01-01 UTC).
    pub close_time: u32,
    /// Transactions in `TransactionIndex` order.
    pub txs: Vec<TxRecord>,
}

/// One transaction with its metadata, as raw bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxRecord {
    /// `TransactionIndex` within the ledger.
    pub index: u32,
    /// Transaction id, uppercase hex.
    pub hash: String,
    /// Serialized transaction, uppercase hex.
    pub tx_blob: String,
    /// Serialized metadata, uppercase hex.
    pub meta_blob: String,
}

/// A ledger the fetcher skipped, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GapRecord {
    /// Ledger sequence.
    pub seq: u32,
    /// Last error from the light node.
    pub reason: String,
}
