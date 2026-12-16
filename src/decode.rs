//! Decodes raw transaction and metadata blobs with `xrpl-codec`.
// Ported from xrpl-ingest crates/xrpl-process/src/decode.rs

use crate::ledger::TxRecord;
use serde_json::Value;

/// One decoded transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedTx {
    /// `TransactionType` name, e.g. `Payment`. A type the codec does not know yet (a new
    /// amendment) shows as `Unknown(<code>)`.
    pub tx_type: String,
    /// `TransactionResult` from the metadata, e.g. `tesSUCCESS` or `tecPATH_DRY`.
    pub result: String,
    /// Sending account (classic address).
    pub account: Option<String>,
    /// Fee in drops.
    pub fee_drops: Option<u64>,
    /// Full transaction as rippled-style JSON.
    pub tx_json: Value,
    /// Full metadata as rippled-style JSON.
    pub meta_json: Value,
}

/// Decodes one logged transaction and checks that the blob hashes to the logged id.
pub fn decode(tx: &TxRecord) -> Result<DecodedTx, String> {
    let tx_bytes = hex::decode(&tx.tx_blob).map_err(|e| format!("tx_blob hex: {e}"))?;
    let meta_bytes = hex::decode(&tx.meta_blob).map_err(|e| format!("meta_blob hex: {e}"))?;
    let tx_obj = xrpl_codec::deserialize(&tx_bytes).map_err(|e| format!("tx: {e}"))?;
    let meta_obj = xrpl_codec::deserialize(&meta_bytes).map_err(|e| format!("meta: {e}"))?;

    let id = xrpl_codec::transaction_id(&tx_obj).map_err(|e| format!("tx id: {e}"))?;
    let id = hex::encode_upper(id.0);
    if !id.eq_ignore_ascii_case(&tx.hash) {
        return Err(format!("blob hashes to {id}, log says {}", tx.hash));
    }

    let tx_json = xrpl_codec::stobject_to_json(&tx_obj).map_err(|e| format!("tx json: {e}"))?;
    let meta_json =
        xrpl_codec::stobject_to_json(&meta_obj).map_err(|e| format!("meta json: {e}"))?;

    let meta_index = meta_json.get("TransactionIndex").and_then(Value::as_u64);
    if meta_index != Some(u64::from(tx.index)) {
        return Err(format!(
            "logged at index {} but metadata says {meta_index:?}",
            tx.index
        ));
    }

    let tx_type = match tx_json.get("TransactionType") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => format!("Unknown({n})"),
        _ => return Err("no TransactionType".into()),
    };
    let result = match meta_json.get("TransactionResult") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => format!("Unknown({n})"),
        _ => return Err("no TransactionResult in metadata".into()),
    };
    let account = tx_json
        .get("Account")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let fee_drops = tx_json
        .get("Fee")
        .and_then(Value::as_str)
        .and_then(|s| s.parse().ok());
    Ok(DecodedTx {
        tx_type,
        result,
        account,
        fee_drops,
        tx_json,
        meta_json,
    })
}
