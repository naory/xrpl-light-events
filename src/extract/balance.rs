//! `balance.changed`: every XRP, token and MPT balance a transaction moved, from its metadata.

use bigdecimal::BigDecimal;
use serde_json::Value;

use super::{nodes, text, Node};
use crate::amount::parse_decimal;
use crate::decode::DecodedTx;
use crate::event::{BalanceAsset, Details, Draft, Kind};

pub(super) fn extract(tx: &DecodedTx) -> Vec<Draft> {
    let fee = fee(tx);
    nodes(tx)
        .filter_map(|n| match n.entry_type {
            "AccountRoot" => account_root(&n, fee),
            "RippleState" => trust_line(&n),
            "MPToken" => mpt(&n),
            _ => None,
        })
        .flatten()
        .collect()
}

/// Who paid the fee, and how many drops.
fn fee(tx: &DecodedTx) -> Option<(&str, u64)> {
    let drops = text(&tx.tx_json, "Fee")?.parse().ok().filter(|&f| f > 0)?;
    let payer = text(&tx.tx_json, "Delegate").or_else(|| text(&tx.tx_json, "Account"))?;
    Some((payer, drops))
}

/// A balance before and after.
struct Change {
    /// `None` if the metadata does not say.
    previous: Option<BigDecimal>,
    current: BigDecimal,
}

impl Change {
    fn delta(&self) -> Option<BigDecimal> {
        self.previous.as_ref().map(|p| &self.current - p)
    }

    /// The same change seen from the other side of a trust line.
    fn negated(&self) -> Change {
        Change {
            previous: self.previous.as_ref().map(|p| -p),
            current: -&self.current,
        }
    }

    fn draft(self, account: &str, asset: BalanceAsset, fee_drops: Option<u64>) -> Draft {
        let change = self.delta();
        let fee_only = match (&change, fee_drops) {
            (Some(c), Some(f)) => *c == -BigDecimal::from(f),
            _ => false,
        };
        Draft {
            kind: Kind::BalanceChanged,
            account: account.to_owned(),
            details: Details::Balance {
                asset,
                previous: self.previous,
                current: self.current,
                change,
                fee_drops,
                fee_only,
            },
        }
    }
}

/// Reads `field` before and after. `None` if it did not change.
fn change(node: &Node, read: impl Fn(&Value) -> Option<BigDecimal>) -> Option<Change> {
    let current = read(node.fields()?)?;
    let previous = if node.action == "CreatedNode" {
        BigDecimal::from(0)
    } else {
        read(node.previous()?)?
    };
    (previous != current).then_some(Change {
        previous: Some(previous),
        current,
    })
}

fn account_root(node: &Node, fee: Option<(&str, u64)>) -> Option<Vec<Draft>> {
    let change = change(node, |f| parse_decimal(text(f, "Balance")?))?;
    let account = text(node.fields()?, "Account")?;
    let fee_drops = fee.filter(|(payer, _)| *payer == account).map(|(_, f)| f);
    Some(vec![change.draft(account, BalanceAsset::Xrp, fee_drops)])
}

/// `Balance` is from the low account's side, so the high account sees it negated.
fn trust_line(node: &Node) -> Option<Vec<Draft>> {
    let change = change(node, |f| parse_decimal(text(f.get("Balance")?, "value")?))?;
    let line = super::trustline::sides(node.fields()?)?;
    let asset = |counterparty: &str| BalanceAsset::Token {
        currency: line.currency.to_owned(),
        counterparty: counterparty.to_owned(),
    };
    Some(vec![
        change.negated().draft(line.high, asset(line.low), None),
        change.draft(line.low, asset(line.high), None),
    ])
}

/// `MPTAmount` is left out when it is zero. Metadata also leaves a field out of `PreviousFields`
/// when it did not exist before, so going from zero to something looks like no change at all. That
/// case is reported with an unknown previous balance, and so is a release from escrow, which changes
/// `LockedAmount` as well.
fn mpt(node: &Node) -> Option<Vec<Draft>> {
    let fields = node.fields()?;
    let amount = |f: &Value| text(f, "MPTAmount").and_then(parse_decimal);
    let current = amount(fields).unwrap_or_default();
    let zero = BigDecimal::from(0);
    let before = node.previous();
    let previous = match (node.action, before.and_then(amount)) {
        ("CreatedNode", _) => Some(zero.clone()),
        (_, Some(p)) => Some(p),
        ("ModifiedNode", None) if before.is_none_or(may_hide_zero) && current != zero => None,
        _ => return None,
    };
    if previous.as_ref() == Some(&current) {
        return None;
    }
    let asset = BalanceAsset::Mpt {
        id: text(fields, "MPTokenIssuanceID")?.to_ascii_uppercase(),
    };
    let change = Change { previous, current };
    Some(vec![change.draft(text(fields, "Account")?, asset, None)])
}

/// Whether a balance of zero could be missing from these previous fields.
fn may_hide_zero(previous: &Value) -> bool {
    previous
        .as_object()
        .is_none_or(|o| o.is_empty() || o.contains_key("LockedAmount"))
}
