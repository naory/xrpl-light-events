mod common;

use std::collections::HashSet;

use common::{all_events, golden_events, none, one};
use serde_json::{json, Value};
use xrpl_light_events::decode::DecodedTx;
use xrpl_light_events::event::{Event, Kind};
use xrpl_light_events::extract::to_events;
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

const SHOP: &str = "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp";
const PAYER: &str = "rEvGGNnTJ5FS2iPNBk8VjiiAtJgYYV4s8s";

/// The amount in the shop's `payment.received`, for a made-up payment.
fn received(tx: Value, meta: Value) -> Value {
    let (ledger, _) = common::golden("xrp_payment");
    let mut tx_json = json!({"Account":PAYER,"Destination":SHOP});
    tx_json
        .as_object_mut()
        .unwrap()
        .extend(tx.as_object().unwrap().clone());
    let decoded = DecodedTx {
        tx_type: "Payment".into(),
        result: "tesSUCCESS".into(),
        account: None,
        fee_drops: None,
        tx_json,
        meta_json: meta,
    };
    let events = to_events(&ledger, &ledger.txs[0], &decoded, false);
    let mut hits = events.iter().filter(|e| e.kind == Kind::PaymentReceived);
    let amount = hits.next().unwrap().to_json()["details"]["amount"].clone();
    assert!(hits.next().is_none());
    amount
}

/// A trust line between `low` and `high`, with the balance as the low side sees it.
fn line(low: &str, high: &str, before: &str, after: &str) -> Value {
    json!({"ModifiedNode":{"LedgerEntryType":"RippleState",
        "FinalFields":{"Balance":{"currency":"USD","issuer":"rrrrrrrrrrrrrrrrrrrrBZbvji","value":after},
            "LowLimit":{"currency":"USD","issuer":low,"value":"0"},
            "HighLimit":{"currency":"USD","issuer":high,"value":"0"}},
        "PreviousFields":{"Balance":{"currency":"USD","issuer":"rrrrrrrrrrrrrrrrrrrrBZbvji","value":before}}}})
}

const GATEWAY: &str = "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De";
const OTHER: &str = "rDW6enTTpKnLCiNoD9kDhUK3v28c3PYHAj";

#[test]
fn a_payment_in_any_issuers_token_names_the_real_issuer() {
    // The payer may name the recipient as issuer, meaning any issuer the recipient trusts.
    let tx = json!({"Amount":{"currency":"USD","issuer":SHOP,"value":"50"}});
    for nodes in [
        json!([
            line(SHOP, GATEWAY, "5", "55"),
            line(PAYER, GATEWAY, "90", "40")
        ]),
        json!([line(GATEWAY, SHOP, "-5", "-55")]),
    ] {
        let amount = received(tx.clone(), json!({"AffectedNodes":nodes}));
        assert_eq!(
            amount,
            json!({"currency":"USD","issuer":GATEWAY,"value":"50"})
        );
    }
}

#[test]
fn the_recipient_stays_the_issuer_of_its_own_or_of_mixed_tokens() {
    let tx = json!({"Amount":{"currency":"USD","issuer":SHOP,"value":"50"}});
    for nodes in [
        // Its own tokens coming back: what it owes shrinks.
        json!([line(SHOP, PAYER, "-60", "-10")]),
        // Two issuers at once.
        json!([line(SHOP, GATEWAY, "0", "20"), line(SHOP, OTHER, "0", "30")]),
    ] {
        let amount = received(tx.clone(), json!({"AffectedNodes":nodes}));
        assert_eq!(amount["issuer"], SHOP);
    }
}

#[test]
fn an_mpt_partial_payment_without_delivered_amount_is_unknown() {
    let amount = json!({"mpt_issuance_id":"0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD","value":"1000000"});
    let meta = json!({"AffectedNodes":[]});
    let partial = 0x0002_0000;
    let got = received(json!({"Amount":amount,"Flags":partial}), meta.clone());
    assert!(got.is_null(), "{got}");
    assert_eq!(
        received(json!({"Amount":amount,"Flags":0}), meta.clone()),
        amount
    );
    // For XRP and tokens, a missing DeliveredAmount means it was delivered in full.
    let got = received(json!({"Amount":"5","Flags":partial}), meta);
    assert_eq!(got["drops"], "5");
}
