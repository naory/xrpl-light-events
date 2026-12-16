//! Checks ledgers from an untrusted full-history server.
//!
//! Nothing the server says is taken on trust. A ledger is accepted only if:
//! - its 118-byte header hashes (`LWR\0`) to the hash we expected, which comes either from a
//!   ledger the light node verified by quorum or from the `parent_hash` of a ledger already
//!   accepted this way;
//! - the transaction tree rebuilt from the returned blobs has the header's `transaction_hash`
//!   as its root;
//! - every metadata `TransactionIndex` is present exactly once, 0..n-1.
// Ported from xrpl-ingest crates/xrpl-backfill/src/verify.rs

use crate::ledger::{LedgerRecord, TxRecord};
use xrpl_codec::{sf, STValue};
use xrpl_crypto::hash::{sha512_half_prefixed, HashPrefix};
use xrpl_shamap::{compute_ledger_header_hash, LedgerHeader, SHAMap, SHAMapKind};

/// A ledger as a full-history server returned it.
#[derive(Debug, Clone)]
pub struct SourceLedger {
    /// Serialized 118-byte header (`ledger_data` in rippled's binary `ledger` reply), hex.
    pub ledger_data: String,
    /// `(tx_blob, meta)` pairs, hex, in any order. Empty when only the header was asked for.
    pub txs: Vec<(String, String)>,
}

/// A checked header: its fields and its computed hash.
#[derive(Debug, Clone)]
pub struct Header {
    pub hash: [u8; 32],
    pub parent_hash: [u8; 32],
    pub tx_root: [u8; 32],
    pub close_time: u32,
}

/// Decodes a header and checks that it is ledger `seq` and hashes to `expected`.
pub fn check_header(seq: u32, ledger_data: &str, expected: &[u8; 32]) -> Result<Header, String> {
    let bytes = hex::decode(ledger_data).map_err(|e| format!("ledger_data hex: {e}"))?;
    let header =
        LedgerHeader::decode_raw(&bytes, false).map_err(|e| format!("ledger_data: {e}"))?;
    if header.ledger_seq != seq {
        return Err(format!("asked for ledger {seq}, got {}", header.ledger_seq));
    }
    let hash = compute_ledger_header_hash(&header);
    if &hash != expected {
        return Err(format!(
            "ledger {seq} header hashes to {}, expected {}",
            hex::encode_upper(hash),
            hex::encode_upper(expected)
        ));
    }
    Ok(Header {
        hash,
        parent_hash: header.parent_hash,
        tx_root: header.tx_hash,
        close_time: header.close_time,
    })
}

/// Checks a whole ledger against `expected` and returns it as a record, plus its
/// `parent_hash` (the hash the previous ledger must have).
pub fn check_ledger(
    seq: u32,
    source: &SourceLedger,
    expected: &[u8; 32],
) -> Result<(LedgerRecord, [u8; 32]), String> {
    let header = check_header(seq, &source.ledger_data, expected)?;

    let mut map = SHAMap::new(SHAMapKind::TransactionWithMeta);
    let mut txs: Vec<Option<TxRecord>> = vec![None; source.txs.len()];
    for (tx_hex, meta_hex) in &source.txs {
        let tx = hex::decode(tx_hex).map_err(|e| format!("tx_blob hex: {e}"))?;
        let meta = hex::decode(meta_hex).map_err(|e| format!("meta hex: {e}"))?;
        let id = sha512_half_prefixed(HashPrefix::TransactionId, &[&tx]);

        let mut leaf = Vec::with_capacity(tx.len() + meta.len() + 6);
        xrpl_codec::write_vl(&tx, &mut leaf).map_err(|e| format!("tx vl: {e}"))?;
        xrpl_codec::write_vl(&meta, &mut leaf).map_err(|e| format!("meta vl: {e}"))?;
        map.insert(id, leaf)
            .map_err(|e| format!("tx {}: {e}", hex::encode_upper(id)))?;

        let index = transaction_index(&meta)?;
        let slot = txs
            .get_mut(index as usize)
            .ok_or_else(|| format!("TransactionIndex {index} out of range"))?;
        if slot.is_some() {
            return Err(format!("TransactionIndex {index} appears twice"));
        }
        *slot = Some(TxRecord {
            index,
            hash: hex::encode_upper(id),
            tx_blob: tx_hex.to_uppercase(),
            meta_blob: meta_hex.to_uppercase(),
        });
    }
    if map.root_hash() != header.tx_root {
        return Err(format!(
            "ledger {seq}: rebuilt transaction root {} != header {}",
            hex::encode_upper(map.root_hash()),
            hex::encode_upper(header.tx_root)
        ));
    }
    // Every slot is filled: n indexes, each in 0..n, none twice.
    let txs = txs
        .into_iter()
        .map(|t| t.expect("all slots filled"))
        .collect();
    let record = LedgerRecord {
        seq,
        hash: hex::encode_upper(header.hash),
        tx_root: hex::encode_upper(header.tx_root),
        close_time: header.close_time,
        txs,
    };
    Ok((record, header.parent_hash))
}

/// Reads `TransactionIndex`, which sorts first in all metadata so far. Not decoding the rest keeps
/// a field from a new amendment, which this version cannot read, from blocking the whole ledger.
fn transaction_index(meta: &[u8]) -> Result<u32, String> {
    if let [0x20, 0x1C, a, b, c, d, ..] = *meta {
        return Ok(u32::from_be_bytes([a, b, c, d]));
    }
    let obj = xrpl_codec::deserialize(meta).map_err(|e| format!("meta: {e}"))?;
    match obj.get(&sf::TRANSACTION_INDEX) {
        Some(STValue::UInt32(i)) => Ok(*i),
        _ => Err("metadata has no TransactionIndex".into()),
    }
}

/// Parses a 64-character hex hash.
pub fn parse_hash(hex_str: &str) -> Result<[u8; 32], String> {
    let bytes = hex::decode(hex_str).map_err(|e| format!("hash hex: {e}"))?;
    bytes
        .try_into()
        .map_err(|_| format!("hash {hex_str} is not 32 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ledger::Record;
    use serde_json::Value;

    const HEADERS: &str = include_str!("../tests/fixtures/headers_108985559_108985560.json");
    const LEDGER: &str = include_str!("../tests/fixtures/ledger_108985559.json");

    fn headers() -> Value {
        serde_json::from_str(HEADERS).unwrap()
    }

    fn fixture() -> LedgerRecord {
        match serde_json::from_str(LEDGER).unwrap() {
            Record::Ledger(l) => l,
            Record::Gap(_) => unreachable!(),
        }
    }

    /// The fixture ledger as a full-history server would return it, in reverse order to show
    /// that order doesn't matter.
    fn source() -> SourceLedger {
        SourceLedger {
            ledger_data: headers()["108985559"]["ledger_data"]
                .as_str()
                .unwrap()
                .into(),
            txs: fixture()
                .txs
                .into_iter()
                .rev()
                .map(|t| (t.tx_blob, t.meta_blob))
                .collect(),
        }
    }

    fn hash_of(seq: &str) -> [u8; 32] {
        parse_hash(headers()[seq]["ledger_hash"].as_str().unwrap()).unwrap()
    }

    #[test]
    fn accepts_a_real_ledger_and_reproduces_the_light_node_record() {
        let (record, parent) = check_ledger(108_985_559, &source(), &hash_of("108985559")).unwrap();
        assert_eq!(record, fixture());
        assert_ne!(parent, [0; 32]);
    }

    #[test]
    fn follows_the_hash_chain_from_the_next_ledger() {
        let next = check_header(
            108_985_560,
            headers()["108985560"]["ledger_data"].as_str().unwrap(),
            &hash_of("108985560"),
        )
        .unwrap();
        // The anchor's parent_hash is what ledger 108985559 must hash to.
        assert!(check_ledger(108_985_559, &source(), &next.parent_hash).is_ok());
    }

    #[test]
    fn rejects_a_header_with_the_wrong_hash() {
        let wrong = hash_of("108985560");
        let err = check_ledger(108_985_559, &source(), &wrong).unwrap_err();
        assert!(err.contains("header hashes to"), "{err}");
    }

    #[test]
    fn rejects_the_wrong_ledger() {
        let err = check_ledger(108_985_560, &source(), &hash_of("108985559")).unwrap_err();
        assert!(err.contains("asked for ledger 108985560"), "{err}");
    }

    #[test]
    fn rejects_a_missing_or_altered_transaction() {
        let expected = hash_of("108985559");
        let mut missing = source();
        missing.txs.pop();
        // 60 txs with indexes 0..61: one index is out of range, or the root differs.
        assert!(check_ledger(108_985_559, &missing, &expected).is_err());

        let mut altered = source();
        let meta = &mut altered.txs[3].1;
        let last = meta.pop().unwrap();
        meta.push(if last == '0' { '1' } else { '0' });
        let err = check_ledger(108_985_559, &altered, &expected).unwrap_err();
        assert!(
            err.contains("transaction root") || err.contains("meta"),
            "{err}"
        );
    }
}
