//! `payment.received` and `payment.sent`.
//!
//! The amount is what was delivered. `Amount` in a partial payment is only a ceiling that the
//! sender picks, and fake deposits rely on software that reads it.

use bigdecimal::{BigDecimal, Zero};
use serde_json::Value;

use super::{balance, nodes, number, succeeded, text};
use crate::amount::{Amount, Asset};
use crate::decode::DecodedTx;
use crate::event::{BalanceAsset, Details, Draft, Kind};

/// `Payment` flag that allows less than `Amount` to be delivered.
const TF_PARTIAL_PAYMENT: u32 = 0x0002_0000;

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
    let amount = delivered(tx).map(|a| name_issuer(tx, to, a));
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

/// What was delivered. The ledger adds `DeliveredAmount` to a partial payment only if it differs
/// from `Amount`. It has not always done so for MPTs, so there its absence proves nothing.
fn delivered(tx: &DecodedTx) -> Option<Amount> {
    if let Some(v) = tx.meta_json.get("DeliveredAmount") {
        return Amount::from_xrpl(v);
    }
    let amount = Amount::from_xrpl(tx.tx_json.get("Amount")?)?;
    let partial = number(&tx.tx_json, "Flags").is_some_and(|f| f & TF_PARTIAL_PAYMENT != 0);
    let unknown = partial && matches!(amount.asset, Asset::Mpt { .. });
    (!unknown).then_some(amount)
}

/// A payer may name the recipient as the issuer, which means any issuer the recipient trusts. The
/// recipient's trust lines then say whose tokens arrived. If they name several issuers, or the
/// recipient really is the issuer, the amount stays as it is.
fn name_issuer(tx: &DecodedTx, recipient: &str, mut amount: Amount) -> Amount {
    let Asset::Token { currency, issuer } = &mut amount.asset else {
        return amount;
    };
    if issuer != recipient {
        return amount;
    }
    let zero = BigDecimal::zero();
    let mut issuers: Vec<String> = balance::extract(tx)
        .into_iter()
        .filter(|d| d.account == recipient)
        .filter_map(|d| match d.details {
            Details::Balance {
                asset:
                    BalanceAsset::Token {
                        currency: c,
                        counterparty,
                    },
                current,
                change: Some(change),
                ..
            } if c == *currency && current > zero && change > zero => Some(counterparty),
            _ => None,
        })
        .collect();
    if issuers.len() == 1 {
        *issuer = issuers.remove(0);
    }
    amount
}
