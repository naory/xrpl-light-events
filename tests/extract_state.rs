mod common;

use common::{golden_events, none, one};
use serde_json::{json, Value};
use xrpl_light_events::decode::DecodedTx;
use xrpl_light_events::event::{Event, Kind};
use xrpl_light_events::extract::to_events;

const RLUSD: &str = "524C555344000000000000000000000000000000";
const RLUSD_ISSUER: &str = "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De";

fn balances(events: &[Event], account: &str, asset: &Value) -> Vec<Value> {
    events
        .iter()
        .map(Event::to_json)
        .filter(|e| e["kind"] == "balance.changed" && e["account"] == account)
        .map(|e| e["details"].clone())
        .filter(|d| d["asset"] == *asset)
        .collect()
}

fn balance(name: &str, account: &str, asset: Value) -> Value {
    let hits = balances(&golden_events(name), account, &asset);
    assert_eq!(hits.len(), 1, "{name} {account} {asset}: {hits:?}");
    hits[0].clone()
}

/// Events of a made-up transaction with the given metadata nodes.
fn synthetic(tx_type: &str, result: &str, tx: Value, nodes: Value) -> Vec<Event> {
    let (ledger, _) = common::golden("xrp_payment");
    let decoded = DecodedTx {
        tx_type: tx_type.into(),
        result: result.into(),
        account: None,
        fee_drops: None,
        tx_json: tx,
        meta_json: json!({ "AffectedNodes": nodes }),
    };
    to_events(&ledger, &ledger.txs[0], &decoded, false)
}

#[test]
fn fee_only_change_on_a_failed_tx() {
    let d = balance(
        "tec_offer",
        "rhurES4L8PkHDww77T3X1insxJXyG3WJA1",
        json!("XRP"),
    );
    assert_eq!(
        (&d["previous"], &d["final"], &d["change"]),
        (&json!("46557494"), &json!("46557484"), &json!("-10"))
    );
    assert_eq!(
        (&d["fee_drops"], &d["fee_only"]),
        (&json!("10"), &json!(true))
    );
}

#[test]
fn a_payment_is_more_than_its_fee() {
    let d = balance(
        "xrp_payment",
        "rynxJZRxM7W8YJMvzfUyJkWGVvDnA44fo",
        json!("XRP"),
    );
    assert_eq!(
        (&d["change"], &d["fee_drops"], &d["fee_only"]),
        (&json!("-21"), &json!("11"), &json!(false))
    );
    let d = balance(
        "xrp_payment",
        "rMkwDPr8UFfDGsYW8hujMR5ucKKGBER2S1",
        json!("XRP"),
    );
    assert_eq!(
        (&d["change"], &d["fee_drops"], &d["fee_only"]),
        (&json!("10"), &json!(null), &json!(false))
    );
}

#[test]
fn the_delegate_pays_the_fee() {
    let d = balance(
        "delegated_tx",
        "rJupjyxmqN65QB2eeZFAnKW9qeJvMv8A3s",
        json!("XRP"),
    );
    assert_eq!(
        (&d["change"], &d["fee_only"]),
        (&json!("-12"), &json!(true))
    );
    assert!(golden_events("delegated_tx")
        .iter()
        .all(
            |e| e.account.as_deref() != Some("raRCBot4kAZks5SCq3VmnT9XKtpUbqfFpu")
                || e.kind != Kind::BalanceChanged
        ));
}

#[test]
fn token_change_is_exact_and_signed_per_side() {
    let holder = "rDa1rMpo4VeWZJwZqVP7792aByrrqkxSFN";
    let h = balance(
        "self_payment_batch_inner",
        holder,
        json!({"currency":RLUSD,"counterparty":RLUSD_ISSUER}),
    );
    assert_eq!(h["change"], "93.54688712158477");
    assert_eq!(h["final"], "93.59688712158547");
    let i = balance(
        "self_payment_batch_inner",
        RLUSD_ISSUER,
        json!({"currency":RLUSD,"counterparty":holder}),
    );
    assert_eq!(i["change"], "-93.54688712158477");
    assert_eq!(i["final"], "-93.59688712158547");
}

#[test]
fn mpt_balance() {
    let d = balance(
        "mpt_payment_to_issuer",
        "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp",
        json!({"mpt_issuance_id":"0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD"}),
    );
    assert_eq!(
        (&d["previous"], &d["final"], &d["change"]),
        (
            &json!("4189716331191"),
            &json!("4189621153490"),
            &json!("-95177701")
        )
    );
}

#[test]
fn mpt_from_zero_has_unknown_previous() {
    let holder = "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp";
    let id = "0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD";
    let events = synthetic(
        "Payment",
        "tesSUCCESS",
        json!({}),
        json!([{"ModifiedNode":{"LedgerEntryType":"MPToken",
            "FinalFields":{"Account":holder,"MPTokenIssuanceID":id,"MPTAmount":"5"}}}]),
    );
    let hits = balances(&events, holder, &json!({"mpt_issuance_id":id}));
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["final"], "5");
    assert!(hits[0]["previous"].is_null() && hits[0]["change"].is_null());
}

#[test]
fn mpt_emptied_to_zero() {
    let holder = "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp";
    let id = "0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD";
    let events = synthetic(
        "Payment",
        "tesSUCCESS",
        json!({}),
        json!([{"ModifiedNode":{"LedgerEntryType":"MPToken",
            "FinalFields":{"Account":holder,"MPTokenIssuanceID":id},
            "PreviousFields":{"MPTAmount":"5"}}}]),
    );
    let hits = balances(&events, holder, &json!({"mpt_issuance_id":id}));
    assert_eq!(
        (&hits[0]["final"], &hits[0]["change"]),
        (&json!("0"), &json!("-5"))
    );
}

#[test]
fn a_funded_new_account_starts_from_zero() {
    let a = "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp";
    let events = synthetic(
        "Payment",
        "tesSUCCESS",
        json!({}),
        json!([{"CreatedNode":{"LedgerEntryType":"AccountRoot",
            "NewFields":{"Account":a,"Balance":"1000000"}}}]),
    );
    let hits = balances(&events, a, &json!("XRP"));
    assert_eq!(
        (&hits[0]["previous"], &hits[0]["change"]),
        (&json!("0"), &json!("1000000"))
    );
}

#[test]
fn a_deleted_account_ends_at_zero() {
    let d = balance(
        "account_delete_tagged",
        "rp7Dd4MW7zKmZGnWk6GbUVDbqGDfQPiFP2",
        json!("XRP"),
    );
    assert_eq!(
        (&d["previous"], &d["final"]),
        (&json!("1000010"), &json!("0"))
    );
}

#[test]
fn trust_lines() {
    let d = one(
        "trustline_created",
        "trustline.changed",
        "rU5nUwkBUPx3MFPQSHmMnr9S9yg4g8cKLc",
    );
    assert_eq!(
        d,
        json!({"action":"created","currency":"XYZ","counterparty":"rDW6enTTpKnLCiNoD9kDhUK3v28c3PYHAj"})
    );
    let d = one(
        "trustline_limit_removed",
        "trustline.changed",
        "rwG5huGCbXUGsB3NXJQ4A8tdny4rax5iEa",
    );
    assert_eq!(d["action"], "modified");
    // A balance change alone is not a trust line change, and an empty new line has no balance.
    none("check_cash_iou", "trustline.changed");
    assert!(golden_events("trustline_created")
        .iter()
        .all(|e| e.kind != Kind::BalanceChanged || e.to_json()["details"]["asset"] == "XRP"));
}

#[test]
fn security_changes() {
    for (name, account, change) in [
        (
            "set_regular_key_first",
            "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC",
            "regular_key_set",
        ),
        (
            "disable_master",
            "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC",
            "master_key_disabled",
        ),
        (
            "signer_list_set",
            "rpeB9FTrvNsZqrzEepcn1Axty5k1HYdDGE",
            "signer_list_set",
        ),
        (
            "account_delete_tagged",
            "rp7Dd4MW7zKmZGnWk6GbUVDbqGDfQPiFP2",
            "account_deleted",
        ),
    ] {
        assert_eq!(
            one(name, "security.changed", account)["change"],
            change,
            "{name}"
        );
    }
    none("xrp_payment", "security.changed");
}

#[test]
fn security_changes_without_a_real_example() {
    let a = "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC";
    let change = |ty: &str, result: &str, mut tx: Value| -> Vec<Value> {
        tx["Account"] = json!(a);
        synthetic(ty, result, tx, json!([]))
            .iter()
            .filter(|e| e.kind == Kind::SecurityChanged)
            .map(|e| e.to_json()["details"]["change"].clone())
            .collect()
    };
    let ok = "tesSUCCESS";
    assert_eq!(
        change("SetRegularKey", ok, json!({})),
        ["regular_key_removed"]
    );
    assert_eq!(
        change("SignerListSet", ok, json!({"SignerQuorum":0})),
        ["signer_list_removed"]
    );
    assert_eq!(
        change("AccountSet", ok, json!({"ClearFlag":4})),
        ["master_key_enabled"]
    );
    assert_eq!(change("DelegateSet", ok, json!({})), ["delegate_set"]);
    assert_eq!(
        change("DepositPreauth", ok, json!({})),
        ["deposit_preauth_changed"]
    );
    assert!(change("AccountSet", ok, json!({"SetFlag":8})).is_empty());
    assert!(change("SetRegularKey", "tecNO_ALTERNATIVE_KEY", json!({})).is_empty());
}

#[test]
fn security_changes_say_what_was_set() {
    let d = one(
        "set_regular_key_first",
        "security.changed",
        "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC",
    );
    let (_, tx) = common::golden("set_regular_key_first");
    assert!(tx.tx_json["RegularKey"].is_string());
    assert_eq!(d["regular_key"], tx.tx_json["RegularKey"]);

    let d = one(
        "signer_list_set",
        "security.changed",
        "rpeB9FTrvNsZqrzEepcn1Axty5k1HYdDGE",
    );
    assert_eq!(
        d,
        json!({"change":"signer_list_set","quorum":1,"signers":[
            {"account":"rDj6uovQRg2EDnnYTeT7N1FToVRWFqEkig","weight":1},
            {"account":"r4dJhyfHmDFH5nbBR6P1LfdjSEczpDxb2d","weight":1},
            {"account":"rJM4BF5hdc8rdfyg6XoGPXdxVi9ZoHxnTT","weight":1}]})
    );

    // From 109006137, 9587FA25….
    let events = synthetic(
        "DelegateSet",
        "tesSUCCESS",
        json!({"Account":"rpZp7PYjvnp5NTJNh2tLh1KRQ9g35PVCJc",
            "Authorize":"r9abb3AkA1YL7uKfpVZxgUYuQwEdibgBtC",
            "Permissions":[{"Permission":{"PermissionValue":8}},{"Permission":{"PermissionValue":9}}]}),
        json!([]),
    );
    let e = events
        .iter()
        .find(|e| e.kind == Kind::SecurityChanged)
        .unwrap();
    assert_eq!(
        e.to_json()["details"],
        json!({"change":"delegate_set","delegate":"r9abb3AkA1YL7uKfpVZxgUYuQwEdibgBtC",
            "permissions":[8,9]})
    );
    // Nothing to add, so nothing but the change.
    let d = one(
        "disable_master",
        "security.changed",
        "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC",
    );
    assert_eq!(d, json!({"change":"master_key_disabled"}));
}

#[test]
fn mpt_released_from_escrow_is_a_balance_change() {
    let holder = "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp";
    let id = "0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD";
    let change = |previous: Value| {
        let events = synthetic(
            "EscrowCancel",
            "tesSUCCESS",
            json!({}),
            json!([{"ModifiedNode":{"LedgerEntryType":"MPToken",
                "FinalFields":{"Account":holder,"MPTokenIssuanceID":id,"MPTAmount":"100"},
                "PreviousFields":previous}}]),
        );
        balances(&events, holder, &json!({"mpt_issuance_id":id}))
    };
    let hits = change(json!({"LockedAmount":"100"}));
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["final"], "100");
    assert!(hits[0]["change"].is_null());
    assert!(change(json!({"Flags":0})).is_empty());
}
