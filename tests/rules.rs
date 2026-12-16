mod common;

use common::{golden, golden_events};
use serde_json::{json, Value};
use xrpl_light_events::decode::DecodedTx;
use xrpl_light_events::event::{Event, Kind};
use xrpl_light_events::extract::to_events;
use xrpl_light_events::rules::{Rule, Spec};

const VICTIM: &str = "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp";
const CASHER: &str = "rBi1QrVjwaNofisZAQnovoXdHkS73FG1tJ";
const RLUSD_ISSUER: &str = "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De";
const MPT_HOLDER: &str = "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp";
const MPT: &str = "0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD";

fn parse(v: Value) -> Result<Rule, String> {
    serde_json::from_value::<Spec>(v)
        .map_err(|e| e.to_string())?
        .validate()
}

fn rule(v: Value) -> Rule {
    parse(v).unwrap()
}

fn matches(rule: &Rule, events: &[Event]) -> Vec<Kind> {
    let hits = events.iter().filter(|e| rule.matches(e));
    hits.map(|e| e.kind).collect()
}

#[test]
fn rejects_bad_specs() {
    let pay = ["payment.received"];
    let many = vec![VICTIM; 1001];
    for (bad, reason) in [
        (json!({"accounts":[VICTIM],"kinds":[]}), "kinds"),
        (json!({"accounts":[],"kinds":pay}), "accounts"),
        (
            json!({"accounts":[],"kinds":["system.gap","account.tx"]}),
            "accounts",
        ),
        (json!({"accounts":many,"kinds":pay}), "1000"),
        (
            json!({"accounts":["rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKq"],"kinds":pay}),
            "address",
        ),
        (
            json!({"accounts":["X7AcgcsBL6XDcUb289X4mJ8djcdyKaB5hJDWMArnXr61cqZ"],"kinds":pay}),
            "address",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"min_amount":"1"}),
            "asset",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"asset":"XRP","min_amount":"-1"}),
            "min_amount",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"asset":"XRP","min_amount":"ten"}),
            "min_amount",
        ),
        // Someone thinking in XRP, not drops.
        (
            json!({"accounts":[VICTIM],"kinds":pay,"asset":"XRP","min_amount":"0.5"}),
            "drops",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":["balance.changed"],"destination_tag":1}),
            "destination_tag",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":["payment.received","account.tx"],"destination_tag":1}),
            "destination_tag",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":["account.tx"],"asset":"XRP"}),
            "asset",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"webhook_url":"ftp://example.com/"}),
            "webhook_url",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"webhook_url":"example.com"}),
            "webhook_url",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":pay,"min_ammount":"1"}),
            "min_ammount",
        ),
        (
            json!({"accounts":[VICTIM],"kinds":["payment.recieved"]}),
            "payment.recieved",
        ),
        (json!({"kinds":pay}), "accounts"),
    ] {
        let err = parse(bad.clone()).expect_err(reason);
        assert!(err.contains(reason), "{reason}: {err}");
    }
}

#[test]
fn accepts_system_only_without_accounts() {
    parse(json!({"accounts":[],"kinds":["system.gap"]})).unwrap();
}

#[test]
fn accepts_a_full_spec() {
    parse(
        json!({"name":"shop","accounts":[VICTIM],"kinds":["payment.received"],
        "destination_tag":42,"asset":{"currency":"RLUSD","issuer":RLUSD_ISSUER},
        "min_amount":"10.5","webhook_url":"https://shop.example/hook"}),
    )
    .unwrap();
}

#[test]
fn matches_only_its_accounts_and_kinds() {
    let events = golden_events("partial_payment_attack");
    let r = rule(json!({"accounts":[VICTIM],"kinds":["payment.received","payment.sent"]}));
    assert_eq!(matches(&r, &events), [Kind::PaymentReceived]);
}

#[test]
fn filters_by_tag() {
    let events = golden_events("partial_payment_attack");
    let tagged = |tag: u32| {
        rule(json!({"accounts":[VICTIM],"kinds":["payment.received"],"destination_tag":tag}))
    };
    assert_eq!(matches(&tagged(11809094), &events).len(), 1);
    assert_eq!(matches(&tagged(1), &events).len(), 0);
}

#[test]
fn min_amount_uses_delivered() {
    let events = golden_events("partial_payment_attack");
    let min = |drops: &str| {
        rule(json!({"accounts":[VICTIM],"kinds":["payment.received"],
            "asset":"XRP","min_amount":drops}))
    };
    assert_eq!(matches(&min("1175"), &events).len(), 0);
    assert_eq!(matches(&min("1174"), &events).len(), 1);
}

#[test]
fn asset_matches_friendly_code() {
    let events = golden_events("check_cash_iou");
    let asset = json!({"currency":"RLUSD","issuer":RLUSD_ISSUER});
    for kind in ["payment.received", "balance.changed"] {
        let r = rule(json!({"accounts":[CASHER],"kinds":[kind],"asset":asset}));
        assert_eq!(matches(&r, &events).len(), 1, "{kind}");
        let r = rule(json!({"accounts":[CASHER],"kinds":[kind],
            "asset":{"currency":"USD","issuer":RLUSD_ISSUER}}));
        assert_eq!(matches(&r, &events).len(), 0, "{kind} wrong currency");
        let r = rule(json!({"accounts":[CASHER],"kinds":[kind],
            "asset":{"currency":"RLUSD","issuer":VICTIM}}));
        assert_eq!(matches(&r, &events).len(), 0, "{kind} wrong issuer");
    }
    // The issuer watching its own token.
    let r = rule(json!({"accounts":[RLUSD_ISSUER],"kinds":["balance.changed"],"asset":asset}));
    assert!(!matches(&r, &events).is_empty());
}

#[test]
fn negative_changes_compare_by_size() {
    let events = golden_events("mpt_payment_to_issuer");
    let min = |n: &str| {
        rule(json!({"accounts":[MPT_HOLDER],"kinds":["balance.changed"],
            "asset":{"mpt_issuance_id":MPT},"min_amount":n}))
    };
    assert_eq!(matches(&min("95177701"), &events).len(), 1);
    assert_eq!(matches(&min("95177702"), &events).len(), 0);
}

fn synthetic(tx_type: &str, tx: Value, nodes: Value) -> Vec<Event> {
    let (ledger, _) = golden("xrp_payment");
    let decoded = DecodedTx {
        tx_type: tx_type.into(),
        result: "tesSUCCESS".into(),
        account: None,
        fee_drops: None,
        tx_json: tx,
        meta_json: json!({ "AffectedNodes": nodes }),
    };
    to_events(&ledger, &ledger.txs[0], &decoded, false)
}

#[test]
fn unknown_change_always_matches() {
    let events = synthetic(
        "Payment",
        json!({}),
        json!([{"ModifiedNode":{"LedgerEntryType":"MPToken",
            "FinalFields":{"Account":MPT_HOLDER,"MPTokenIssuanceID":MPT,"MPTAmount":"5"}}}]),
    );
    let r = rule(json!({"accounts":[MPT_HOLDER],"kinds":["balance.changed"],
        "asset":{"mpt_issuance_id":MPT},"min_amount":"999999"}));
    assert_eq!(matches(&r, &events).len(), 1);
}

#[test]
fn unknown_payment_amount_always_matches() {
    let events = synthetic(
        "Payment",
        json!({"Account":MPT_HOLDER,"Destination":VICTIM}),
        json!([]),
    );
    let r = rule(
        json!({"accounts":[VICTIM],"kinds":["payment.received"],"asset":"XRP","min_amount":"9"}),
    );
    assert_eq!(matches(&r, &events).len(), 1);
}

#[test]
fn a_payment_whose_issuer_is_unresolved_matches_by_currency() {
    // Paid in "any issuer the recipient trusts", with nothing that says which.
    let rlusd = "524C555344000000000000000000000000000000";
    let events = synthetic(
        "Payment",
        json!({"Account":MPT_HOLDER,"Destination":VICTIM,
            "Amount":{"currency":rlusd,"issuer":VICTIM,"value":"50"}}),
        json!([]),
    );
    let pay = |account: &str, kind: &str, currency: &str| {
        let r = rule(json!({"accounts":[account],"kinds":[kind],
            "asset":{"currency":currency,"issuer":RLUSD_ISSUER}}));
        matches(&r, &events).len()
    };
    assert_eq!(pay(VICTIM, "payment.received", "RLUSD"), 1);
    assert_eq!(pay(MPT_HOLDER, "payment.sent", "RLUSD"), 1);
    assert_eq!(pay(VICTIM, "payment.received", "USD"), 0);
}
