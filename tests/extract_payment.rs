mod common;

use std::collections::HashSet;

use common::{all_events, golden_events, none, one};
use serde_json::json;
use xrpl_light_events::event::{Event, Kind};
use xrpl_light_events::ledger::LedgerRecord;

fn accounts(name: &str) -> Vec<String> {
    golden_events(name)
        .into_iter()
        .filter(|e| e.kind == Kind::AccountTx)
        .map(|e| e.account.unwrap())
        .collect()
}

#[test]
fn partial_payment_reports_delivered_not_amount() {
    let d = one(
        "partial_payment_attack",
        "payment.received",
        "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp",
    );
    assert_eq!(d["amount"], json!({"currency":"XRP","drops":"1174"}));
    assert_eq!(d["destination_tag"], 11809094);
    assert_eq!(d["from"], "rEvGGNnTJ5FS2iPNBk8VjiiAtJgYYV4s8s");
}

#[test]
fn the_sender_sees_the_same_amount() {
    let d = one(
        "partial_payment_attack",
        "payment.sent",
        "rEvGGNnTJ5FS2iPNBk8VjiiAtJgYYV4s8s",
    );
    assert_eq!(d["amount"]["drops"], "1174");
    assert_eq!(d["to"], "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp");
    assert!(d.get("from").is_none());
}

#[test]
fn account_delete_is_a_tagged_deposit() {
    let d = one(
        "account_delete_tagged",
        "payment.received",
        "rPNe7ShTn5h5Rgu9RXYvoYfVxBkqyADP9X",
    );
    assert_eq!(d["amount"]["drops"], "800010");
    assert_eq!(d["destination_tag"], 80432);
}

#[test]
fn check_cash_pays_the_casher_from_the_check_owner() {
    let d = one(
        "check_cash_iou",
        "payment.received",
        "rBi1QrVjwaNofisZAQnovoXdHkS73FG1tJ",
    );
    assert_eq!(d["from"], "r9CaVb4X1JVQoi6Q8Gw5cznAMRFARJDWyN");
    assert_eq!(d["amount"]["value"], "0.583571");
}

#[test]
fn self_payments_and_failures_are_not_payments() {
    none("self_payment_batch_inner", "payment.received");
    none("self_payment_batch_inner", "payment.sent");
    none("tec_offer", "payment.sent");
}

#[test]
fn account_tx_covers_everyone_named() {
    assert_eq!(
        accounts("xrp_payment"),
        [
            "rMkwDPr8UFfDGsYW8hujMR5ucKKGBER2S1",
            "rynxJZRxM7W8YJMvzfUyJkWGVvDnA44fo"
        ]
    );
    // rU5n… appears only as the counterparty in a trust line limit.
    assert_eq!(
        accounts("trustline_created"),
        [
            "rDW6enTTpKnLCiNoD9kDhUK3v28c3PYHAj",
            "rU5nUwkBUPx3MFPQSHmMnr9S9yg4g8cKLc"
        ]
    );
    assert!(accounts("delegated_tx").contains(&"rJupjyxmqN65QB2eeZFAnKW9qeJvMv8A3s".to_string()));
    assert_eq!(
        accounts("tec_offer"),
        ["rhurES4L8PkHDww77T3X1insxJXyG3WJA1"]
    );
}

#[test]
fn common_fields() {
    let e = golden_events("partial_payment_attack")
        .iter()
        .map(Event::to_json)
        .find(|e| e["kind"] == "payment.received")
        .unwrap();
    let hash = "5C5BEF906CEE735A6CFB63A3FB5E1B4E43AC5420010A3C2A7BDD823213F7A9CF";
    assert_eq!(
        e["event_id"],
        format!("{hash}:payment.received:rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp:0")
    );
    assert_eq!(e["tx_hash"], hash);
    assert_eq!(e["ledger_index"], 109006791);
    // 850659470 Ripple epoch seconds.
    assert_eq!(e["close_time"], 850659470u64 + 946684800);
    assert_eq!(e["tx_index"], 7);
    assert_eq!(e["tx_type"], "Payment");
    assert_eq!(e["result"], "tesSUCCESS");
    assert_eq!(e["late"], false);
}

#[test]
fn event_ids_are_stable_and_unique() {
    let ids = |l: &LedgerRecord| -> Vec<String> {
        all_events(l).into_iter().map(|e| e.event_id).collect()
    };
    for l in common::full_ledgers() {
        let a = ids(&l);
        assert!(!a.is_empty());
        assert_eq!(a, ids(&l));
        assert_eq!(a.len(), a.iter().collect::<HashSet<_>>().len());
    }
}
