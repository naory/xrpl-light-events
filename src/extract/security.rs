//! `security.changed`: the account changed who can control it.
//!
//! This reads the transaction, not the metadata. Metadata leaves a field out of `PreviousFields`
//! when it did not exist before, so the first regular key an account sets looks like no change.

use serde_json::{json, Map, Value};

use super::{number, succeeded, text};
use crate::decode::DecodedTx;
use crate::event::{Details, Draft, Kind};

/// `AccountSet` flag that disables the master key.
const ASF_DISABLE_MASTER: u32 = 4;

pub(super) fn extract(tx: &DecodedTx) -> Vec<Draft> {
    if !succeeded(tx) {
        return Vec::new();
    }
    let Some(account) = text(&tx.tx_json, "Account") else {
        return Vec::new();
    };
    changes(tx)
        .into_iter()
        .map(|change| Draft {
            kind: Kind::SecurityChanged,
            account: account.to_owned(),
            details: Details::Security {
                change,
                extra: extra(tx, change),
            },
        })
        .collect()
}

fn changes(tx: &DecodedTx) -> Vec<&'static str> {
    let t = &tx.tx_json;
    let pick = |cond, yes, no| vec![if cond { yes } else { no }];
    match tx.tx_type.as_str() {
        "SetRegularKey" => pick(
            t.get("RegularKey").is_some(),
            "regular_key_set",
            "regular_key_removed",
        ),
        "SignerListSet" => pick(
            number(t, "SignerQuorum") != Some(0),
            "signer_list_set",
            "signer_list_removed",
        ),
        "AccountSet" => {
            let mut out = Vec::new();
            if number(t, "SetFlag") == Some(ASF_DISABLE_MASTER) {
                out.push("master_key_disabled");
            }
            if number(t, "ClearFlag") == Some(ASF_DISABLE_MASTER) {
                out.push("master_key_enabled");
            }
            out
        }
        "DelegateSet" => vec!["delegate_set"],
        "DepositPreauth" => vec!["deposit_preauth_changed"],
        "AccountDelete" => vec!["account_deleted"],
        _ => Vec::new(),
    }
}

/// What the owner needs to see to tell whether it was them.
fn extra(tx: &DecodedTx, change: &str) -> Map<String, Value> {
    let t = &tx.tx_json;
    let v = match change {
        "regular_key_set" => json!({ "regular_key": t.get("RegularKey") }),
        "signer_list_set" => json!({
            "quorum": t.get("SignerQuorum"),
            "signers": inner(t, "SignerEntries", "SignerEntry")
                .map(|s| json!({ "account": s.get("Account"), "weight": s.get("SignerWeight") }))
                .collect::<Vec<_>>(),
        }),
        "delegate_set" => json!({
            "delegate": t.get("Authorize"),
            // An empty list takes the delegation away.
            "permissions": inner(t, "Permissions", "Permission")
                .filter_map(|p| p.get("PermissionValue"))
                .collect::<Vec<_>>(),
        }),
        _ => return Map::new(),
    };
    v.as_object().cloned().unwrap_or_default()
}

/// The objects in an array field, each of which is wrapped in its own name.
fn inner<'a>(t: &'a Value, array: &str, name: &'a str) -> impl Iterator<Item = &'a Value> {
    t.get(array)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(move |v| v.get(name))
}
