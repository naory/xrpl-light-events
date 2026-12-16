//! Real mainnet transactions used across the tests.
#![allow(dead_code)]

use serde_json::Value;
use xrpl_light_events::decode::{decode, DecodedTx};
use xrpl_light_events::ledger::{LedgerRecord, Record, TxRecord};

const GOLDEN: &str = include_str!("../fixtures/golden-txs.jsonl");
const FULL: &str = include_str!("../fixtures/ledgers-109005196-7.jsonl");

pub const GOLDEN_NAMES: [&str; 13] = [
    "xrp_payment",
    "tec_offer",
    "self_payment_batch_inner",
    "delegated_tx",
    "check_cash_iou",
    "trustline_created",
    "account_delete_tagged",
    "set_regular_key_first",
    "disable_master",
    "trustline_limit_removed",
    "partial_payment_attack",
    "mpt_payment_to_issuer",
    "signer_list_set",
];

/// A one-transaction ledger holding the named transaction. Its `tx_root` is not real.
pub fn golden(name: &str) -> (LedgerRecord, DecodedTx) {
    let row: Value = GOLDEN
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|r| r["name"] == name)
        .unwrap_or_else(|| panic!("no golden {name}"));
    let tx: TxRecord = serde_json::from_value(row["tx"].clone()).unwrap();
    let decoded = decode(&tx).unwrap();
    let ledger = LedgerRecord {
        seq: row["seq"].as_u64().unwrap() as u32,
        hash: row["ledger_hash"].as_str().unwrap().to_owned(),
        tx_root: "0".repeat(64),
        close_time: row["close_time"].as_u64().unwrap() as u32,
        txs: vec![tx],
    };
    (ledger, decoded)
}

pub fn full_ledgers() -> Vec<LedgerRecord> {
    FULL.lines()
        .map(|l| match serde_json::from_str(l).unwrap() {
            Record::Ledger(l) => l,
            Record::Gap(g) => panic!("unexpected gap {}", g.seq),
        })
        .collect()
}
