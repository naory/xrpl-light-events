//! `security.changed`: the account changed who can control it.
//!
//! This reads the transaction, not the metadata. Metadata leaves a field out of `PreviousFields`
//! when it did not exist before, so the first regular key an account sets looks like no change.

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
            details: Details::Security { change },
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
