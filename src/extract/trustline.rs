//! `trustline.changed`: a trust line was created, deleted, or had a limit or flag changed.

use serde_json::Value;

use super::{nodes, text, Node};
use crate::decode::DecodedTx;
use crate::event::{Details, Draft, Kind};

pub(super) fn extract(tx: &DecodedTx) -> Vec<Draft> {
    nodes(tx)
        .filter(|n| n.entry_type == "RippleState")
        .filter_map(|n| Some((action(&n)?, sides(n.fields()?)?)))
        .flat_map(|(action, line)| {
            [(line.low, line.high), (line.high, line.low)].map(|(account, counterparty)| Draft {
                kind: Kind::TrustLineChanged,
                account: account.to_owned(),
                details: Details::TrustLine {
                    action,
                    currency: line.currency.to_owned(),
                    counterparty: counterparty.to_owned(),
                },
            })
        })
        .collect()
}

fn action(node: &Node) -> Option<&'static str> {
    match node.action {
        "CreatedNode" => Some("created"),
        "DeletedNode" => Some("deleted"),
        _ => {
            let before = node.previous()?;
            ["LowLimit", "HighLimit", "Flags"]
                .iter()
                .any(|k| before.get(k).is_some())
                .then_some("modified")
        }
    }
}

/// The two accounts of a trust line, and its currency.
pub(super) struct Sides<'a> {
    pub low: &'a str,
    pub high: &'a str,
    pub currency: &'a str,
}

pub(super) fn sides(fields: &Value) -> Option<Sides<'_>> {
    let low = fields.get("LowLimit")?;
    Some(Sides {
        low: text(low, "issuer")?,
        high: text(fields.get("HighLimit")?, "issuer")?,
        currency: text(low, "currency")?,
    })
}
