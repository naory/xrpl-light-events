//! `payment.received` and `payment.sent`.
//!
//! The amount is what was delivered. `Amount` in a partial payment is only a ceiling that the
//! sender picks, and fake deposits rely on software that reads it.

use serde_json::Value;

use super::{nodes, number, succeeded, text};
use crate::amount::Amount;
use crate::decode::DecodedTx;
use crate::event::{Details, Draft, Kind};

pub(super) fn extract(tx: &DecodedTx) -> Vec<Draft> {
    sides(tx).unwrap_or_default()
}

fn sides(tx: &DecodedTx) -> Option<Vec<Draft>> {
    if !succeeded(tx) {
        return None;
    }
    let t = &tx.tx_json;
    // `tagged` is the object that holds the tags: the check itself when one is cashed.
    let (from, to, tagged): (&str, &str, &Value) = match tx.tx_type.as_str() {
        "Payment" | "AccountDelete" => (text(t, "Account")?, text(t, "Destination")?, t),
        "CheckCash" => {
            let check = nodes(tx)
                .find(|n| n.action == "DeletedNode" && n.entry_type == "Check")?
                .fields()?;
            (text(check, "Account")?, text(t, "Account")?, check)
        }
        _ => return None,
    };
    if from == to {
        return None;
    }
    let amount = tx
        .meta_json
        .get("DeliveredAmount")
        .or_else(|| t.get("Amount"))
        .and_then(Amount::from_xrpl);
    let side = |kind, account: &str, counterparty: &str| Draft {
        kind,
        account: account.to_owned(),
        details: Details::Payment {
            amount: amount.clone(),
            counterparty: counterparty.to_owned(),
            destination_tag: number(tagged, "DestinationTag"),
            source_tag: number(tagged, "SourceTag"),
        },
    };
    Some(vec![
        side(Kind::PaymentReceived, to, from),
        side(Kind::PaymentSent, from, to),
    ])
}
