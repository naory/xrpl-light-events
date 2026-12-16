//! JSON-RPC client for the challenger light node.
// Ported from xrpl-ingest crates/xrpl-fetch/src/node.rs

use std::time::Duration;

use crate::ledger::{LedgerRecord, TxRecord};
use crate::source::describe;
use serde::Deserialize;
use serde_json::{json, Value};

/// Why a call to the node failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeError {
    /// The node could not be reached, or sent something that is not a JSON-RPC reply.
    Transport(String),
    /// The node answered with an RPC error such as `lgrNotFound` or `txSetUnavailable`.
    Rpc { code: String, message: String },
    /// A successful reply that is inconsistent: a node bug or the wrong node version.
    BadReply(String),
}

impl std::fmt::Display for NodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeError::Transport(e) => write!(f, "node unreachable: {e}"),
            NodeError::Rpc { code, message } => write!(f, "{code}: {message}"),
            NodeError::BadReply(e) => write!(f, "bad reply: {e}"),
        }
    }
}

/// What the engine needs from a light node. A trait so the loops can be tested without one.
pub trait Node {
    /// Sequence of the latest quorum-validated ledger.
    fn validated_tip(&mut self) -> Result<u32, NodeError>;
    /// Name of the network the node is on, such as `mainnet`.
    fn network(&mut self) -> Result<String, NodeError>;
    /// The proven transaction set of ledger `seq`.
    fn tx_set(&mut self, seq: u32) -> Result<LedgerRecord, NodeError>;
}

/// A light node reached over HTTP JSON-RPC.
pub struct HttpNode {
    url: String,
    agent: ureq::Agent,
}

impl HttpNode {
    /// `url` is the node's `--rpc` address, e.g. `http://127.0.0.1:5005`.
    pub fn new(url: impl Into<String>) -> Self {
        // A tx-set fetch can run up to the node's 90 s deadline.
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(5))
            .timeout(Duration::from_secs(120))
            .build();
        Self {
            url: url.into(),
            agent,
        }
    }

    fn call(&self, method: &str, params: Value) -> Result<Value, NodeError> {
        let reply: Value = self
            .agent
            .post(&self.url)
            .send_json(json!({ "method": method, "params": [params] }))
            .map_err(|e| {
                // Without the URL, which can hold credentials.
                NodeError::Transport(match e {
                    ureq::Error::Status(code, _) => format!("HTTP {code}"),
                    ureq::Error::Transport(t) => describe(&t),
                })
            })?
            .into_json()
            .map_err(|e| NodeError::Transport(e.to_string()))?;
        let result = reply
            .get("result")
            .cloned()
            .ok_or_else(|| NodeError::Transport("reply has no result".into()))?;
        check_status(result)
    }
}

/// Splits a JSON-RPC `result` into success or [`NodeError::Rpc`].
fn check_status(result: Value) -> Result<Value, NodeError> {
    if result.get("status").and_then(Value::as_str) == Some("success") {
        return Ok(result);
    }
    let field = |k: &str| {
        result
            .get(k)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned()
    };
    Err(NodeError::Rpc {
        code: field("error"),
        message: field("error_message"),
    })
}

impl Node for HttpNode {
    fn validated_tip(&mut self) -> Result<u32, NodeError> {
        let r = self.call("ledger", json!({ "ledger_index": "validated" }))?;
        r.get("ledger_index")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| NodeError::Transport(format!("ledger reply has no ledger_index: {r}")))
    }

    fn network(&mut self) -> Result<String, NodeError> {
        parse_network(&self.call("server_info", json!({}))?)
    }

    fn tx_set(&mut self, seq: u32) -> Result<LedgerRecord, NodeError> {
        let r = self.call("tx_set", json!({ "ledger_index": seq }))?;
        parse_tx_set(seq, r)
    }
}

fn parse_network(result: &Value) -> Result<String, NodeError> {
    result["info"]["network"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| NodeError::BadReply("server_info does not name the network".into()))
}

#[derive(Deserialize)]
struct TxSetReply {
    validated: bool,
    ledger_index: u32,
    ledger_hash: String,
    transaction_hash: String,
    close_time: Option<u32>,
    tx_count: usize,
    transactions: Vec<TxReply>,
}

#[derive(Deserialize)]
struct TxReply {
    index: u32,
    hash: String,
    tx_blob: String,
    meta_blob: String,
}

/// Checks a `tx_set` result and turns it into a record. Anything inconsistent is reported
/// as [`NodeError::BadReply`].
pub fn parse_tx_set(seq: u32, result: Value) -> Result<LedgerRecord, NodeError> {
    let bad = |what: String| NodeError::BadReply(format!("tx_set for {seq}: {what}"));
    let r: TxSetReply = serde_json::from_value(result).map_err(|e| bad(e.to_string()))?;
    if r.ledger_index != seq {
        return Err(bad(format!("got ledger {}", r.ledger_index)));
    }
    if !r.validated {
        return Err(bad("ledger is not validated".into()));
    }
    let close_time = r.close_time.ok_or_else(|| {
        bad("no close_time; the light node needs the tx_set version that returns it".into())
    })?;
    if r.tx_count != r.transactions.len() {
        return Err(bad(format!(
            "tx_count {} but {} transactions",
            r.tx_count,
            r.transactions.len()
        )));
    }
    if let Some((pos, tx)) = r
        .transactions
        .iter()
        .enumerate()
        .find(|(pos, tx)| tx.index as usize != *pos)
    {
        return Err(bad(format!("transaction {pos} has index {}", tx.index)));
    }
    Ok(LedgerRecord {
        seq,
        hash: r.ledger_hash,
        tx_root: r.transaction_hash,
        close_time,
        txs: r
            .transactions
            .into_iter()
            .map(|t| TxRecord {
                index: t.index,
                hash: t.hash,
                tx_blob: t.tx_blob,
                meta_blob: t.meta_blob,
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(seq: u32) -> Value {
        json!({
            "status": "success",
            "validated": true,
            "ledger_index": seq,
            "ledger_hash": "AA",
            "transaction_hash": "BB",
            "close_time": 850_000_000,
            "tx_count": 2,
            "transactions": [
                { "index": 0, "hash": "H0", "tx_blob": "12", "meta_blob": "20" },
                { "index": 1, "hash": "H1", "tx_blob": "12", "meta_blob": "20" }
            ],
            "fetch": { "rounds": 1 }
        })
    }

    #[test]
    fn parses_a_good_reply() {
        let rec = parse_tx_set(7, reply(7)).unwrap();
        assert_eq!(rec.seq, 7);
        assert_eq!(rec.close_time, 850_000_000);
        assert_eq!(rec.txs.len(), 2);
        assert_eq!(rec.txs[1].hash, "H1");
    }

    #[test]
    fn rejects_inconsistent_replies() {
        assert!(parse_tx_set(8, reply(7)).is_err());
        let mut r = reply(7);
        r["tx_count"] = json!(3);
        assert!(parse_tx_set(7, r).is_err());
        let mut r = reply(7);
        r["transactions"][1]["index"] = json!(5);
        assert!(parse_tx_set(7, r).is_err());
        let mut r = reply(7);
        r.as_object_mut().unwrap().remove("close_time");
        assert!(parse_tx_set(7, r).is_err());
        let mut r = reply(7);
        r["validated"] = json!(false);
        assert!(parse_tx_set(7, r).is_err());
    }

    #[test]
    fn splits_rpc_errors() {
        let err = check_status(json!({
            "status": "error", "error": "lgrNotFound", "error_message": "nope"
        }))
        .unwrap_err();
        assert_eq!(
            err,
            NodeError::Rpc {
                code: "lgrNotFound".into(),
                message: "nope".into()
            }
        );
    }

    #[test]
    fn errors_do_not_contain_the_url() {
        // A remote node's address can hold credentials.
        for url in [
            "http://127.0.0.1:1/secret",
            "http://user:secret@127.0.0.1:1/",
        ] {
            let err = HttpNode::new(url).validated_tip().unwrap_err().to_string();
            assert!(!err.contains("secret"), "{err}");
        }
    }

    #[test]
    fn reads_the_network() {
        let v = json!({"status":"success","info":{"network":"testnet"}});
        assert_eq!(parse_network(&v).unwrap(), "testnet");
        assert!(parse_network(&json!({"status":"success","info":{}})).is_err());
    }
}
