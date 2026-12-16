mod common;
use xrpl_light_events::decode::decode;

#[test]
fn decodes_every_golden_and_full_ledger_tx() {
    for name in common::GOLDEN_NAMES {
        common::golden(name);
    }
    assert_eq!(common::golden("xrp_payment").1.tx_type, "Payment");
    assert_eq!(common::golden("tec_offer").1.result, "tecKILLED");
    let ledgers = common::full_ledgers();
    let txs: Vec<_> = ledgers.iter().flat_map(|l| &l.txs).collect();
    assert_eq!(txs.len(), 310);
    for tx in txs {
        decode(tx).unwrap();
    }
}

#[test]
fn rejects_a_blob_that_does_not_hash_to_its_id() {
    let (mut l, _) = common::golden("xrp_payment");
    l.txs[0].hash = "00".repeat(32);
    assert!(decode(&l.txs[0]).unwrap_err().contains("blob hashes to"));
}
