//! `account.tx`: every account a transaction names.

use std::collections::BTreeSet;

use serde_json::Value;

use super::{nodes, text};
use crate::amount::is_address;
use crate::decode::DecodedTx;
use crate::event::{Details, Draft, Kind};

/// Placeholders, not accounts: the zero account, and the issuer in a trust line balance.
const SPECIAL: [&str; 2] = ["rrrrrrrrrrrrrrrrrrrrrhoLvTp", "rrrrrrrrrrrrrrrrrrrrBZbvji"];

pub(super) fn extract(tx: &DecodedTx) -> Vec<Draft> {
    affected(tx)
        .into_iter()
        .map(|account| Draft {
            kind: Kind::AccountTx,
            account,
            details: Details::AccountTx,
        })
        .collect()
}

fn affected(tx: &DecodedTx) -> BTreeSet<String> {
    let mut found: Vec<&str> = ["Account", "Delegate", "Destination"]
        .iter()
        .filter_map(|k| text(&tx.tx_json, k))
        .collect();
    for fields in nodes(tx).filter_map(|n| n.fields()) {
        let values = fields.as_object().into_iter().flat_map(|o| o.values());
        found.extend(values.filter_map(Value::as_str).filter(|s| is_address(s)));
        found.extend(
            ["LowLimit", "HighLimit", "TakerPays", "TakerGets"]
                .iter()
                .filter_map(|k| text(fields.get(k)?, "issuer")),
        );
    }
    found
        .into_iter()
        .filter(|a| !SPECIAL.contains(a))
        .map(str::to_owned)
        .collect()
}
