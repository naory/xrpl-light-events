use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tempfile::TempDir;
use xrpl_crypto::hash::{sha512_half_prefixed, HashPrefix};
use xrpl_crypto::AccountId;
use xrpl_light_events::apply::apply_ledgers;
use xrpl_light_events::backfill::{pass, run_with, Limits, Pass};
use xrpl_light_events::decode::decode;
use xrpl_light_events::ledger::{LedgerRecord, Record};
use xrpl_light_events::node::{Node, NodeError};
use xrpl_light_events::source::{Source, STOPPED};
use xrpl_light_events::stop::Stop;
use xrpl_light_events::store::Store;
use xrpl_light_events::verify::{check_ledger, SourceLedger};
use xrpl_shamap::{compute_ledger_header_hash, LedgerHeader, SHAMap, SHAMapKind};

const HEADERS: &str = include_str!("fixtures/headers_108985559_108985560.json");
const LEDGER: &str = include_str!("fixtures/ledger_108985559.json");
const HOLE: u32 = 108_985_559;
const ANCHOR: u32 = 108_985_560;
const LIMITS: Limits = Limits {
    chunk: 20,
    parallel: 4,
};

fn fixture() -> LedgerRecord {
    match serde_json::from_str(LEDGER).unwrap() {
        Record::Ledger(l) => l,
        Record::Gap(_) => unreachable!(),
    }
}

fn header(seq: u32) -> (String, String) {
    let h: Value = serde_json::from_str(HEADERS).unwrap();
    let field = |k| h[seq.to_string()][k].as_str().unwrap().to_owned();
    (field("ledger_data"), field("ledger_hash"))
}

type Txs = Vec<(String, String)>;

fn blobs() -> Txs {
    let txs = fixture().txs.into_iter();
    txs.map(|t| (t.tx_blob, t.meta_blob)).collect()
}

/// Ledgers and their hashes.
type Chain = BTreeMap<u32, (SourceLedger, String)>;

/// The two real ledgers.
fn real() -> Chain {
    let ledger = |seq, txs| {
        let (ledger_data, hash) = header(seq);
        (seq, (SourceLedger { ledger_data, txs }, hash))
    };
    [ledger(HOLE, blobs()), ledger(ANCHOR, vec![])].into()
}

/// Made-up ledgers that chain correctly. Only `busy` has transactions, those of the real ledger.
fn chain(first: u32, last: u32, busy: u32) -> Chain {
    chain_with(first, last, busy, None)
}

/// [`chain`], with other transactions, and the root that belongs to them.
fn chain_with(first: u32, last: u32, busy: u32, other: Option<(Txs, [u8; 32])>) -> Chain {
    let bytes = hex::decode(header(HOLE).0).unwrap();
    let mut h = LedgerHeader::decode_raw(&bytes, false).unwrap();
    let (txs, root) = other.unwrap_or((blobs(), h.tx_hash));
    let mut out = Chain::new();
    for seq in first..=last {
        h.ledger_seq = seq;
        h.tx_hash = if seq == busy { root } else { [0; 32] };
        let hash = compute_ledger_header_hash(&h);
        let ledger = SourceLedger {
            ledger_data: hex::encode_upper(h.encode_raw(false)),
            txs: if seq == busy { txs.clone() } else { vec![] },
        };
        out.insert(seq, (ledger, hex::encode_upper(hash)));
        h.parent_hash = hash;
    }
    out
}

type Hook = Box<dyn Fn(u32) + Send + Sync>;

struct FakeSource {
    ledgers: Chain,
    calls: Mutex<Vec<(u32, bool)>>,
    delay: Duration,
    running: AtomicUsize,
    most: AtomicUsize,
    /// Called at the start of every request.
    hook: Hook,
}

fn source(ledgers: Chain) -> FakeSource {
    FakeSource {
        ledgers,
        calls: Mutex::default(),
        delay: Duration::ZERO,
        running: AtomicUsize::new(0),
        most: AtomicUsize::new(0),
        hook: Box::new(|_| {}),
    }
}

impl FakeSource {
    fn calls(&self) -> Vec<(u32, bool)> {
        let mut calls = self.calls.lock().unwrap().clone();
        calls.sort();
        calls
    }
}

impl Source for FakeSource {
    fn ledger(&self, seq: u32, with_txs: bool) -> Result<SourceLedger, String> {
        self.calls.lock().unwrap().push((seq, with_txs));
        (self.hook)(seq);
        let now = self.running.fetch_add(1, SeqCst) + 1;
        self.most.fetch_max(now, SeqCst);
        std::thread::sleep(self.delay);
        self.running.fetch_sub(1, SeqCst);
        let (ledger, _) = self.ledgers.get(&seq).ok_or("lgrNotFound: not here")?;
        let mut ledger = ledger.clone();
        if !with_txs {
            ledger.txs.clear();
        }
        Ok(ledger)
    }
}

/// A light node that still holds some ledgers.
#[derive(Default)]
struct FakeNode {
    ledgers: HashMap<u32, LedgerRecord>,
    error: Option<NodeError>,
    calls: Vec<u32>,
    network: Option<&'static str>,
}

impl Node for FakeNode {
    fn validated_tip(&mut self) -> Result<u32, NodeError> {
        unreachable!("backfill does not need the tip")
    }

    fn network(&mut self) -> Result<String, NodeError> {
        Ok(self.network.unwrap_or("mainnet").into())
    }

    fn tx_set(&mut self, seq: u32) -> Result<LedgerRecord, NodeError> {
        self.calls.push(seq);
        if let Some(e) = self.error.take() {
            return Err(e);
        }
        self.ledgers.get(&seq).cloned().ok_or(NodeError::Rpc {
            code: "lgrNotFound".into(),
            message: String::new(),
        })
    }
}

fn record(chain: &Chain, seq: u32) -> LedgerRecord {
    let (ledger, hash) = &chain[&seq];
    let hash = hex::decode(hash).unwrap().try_into().unwrap();
    check_ledger(seq, ledger, &hash).unwrap().0
}

struct World {
    store: Store,
    id: String,
    _dir: TempDir,
}

/// Subscribed to `kinds` from `active_from`, with only `anchor` covered.
fn world(kinds: &[&str], active_from: u32, chain: &Chain, anchor: u32) -> World {
    let dir = TempDir::new().unwrap();
    let store = Store::open(&dir.path().join("e.sqlite")).unwrap();
    store.set_tip(active_from - 1);
    let account = decode(&fixture().txs[0]).unwrap().account.unwrap();
    let spec = json!({"accounts":[account],"kinds":kinds});
    let spec = serde_json::from_value(spec).unwrap();
    let id = store.create_subscription(spec).unwrap().id;
    let anchor = LedgerRecord {
        hash: chain[&anchor].1.clone(),
        seq: anchor,
        tx_root: String::new(),
        close_time: 0,
        txs: vec![],
    };
    apply_ledgers(&store, &[anchor], false).unwrap();
    World {
        store,
        id,
        _dir: dir,
    }
}

impl World {
    fn events(&self) -> Vec<Value> {
        let page = self.store.page(&self.id, 0, 500).unwrap();
        page.into_iter().map(|d| d.event).collect()
    }

    fn complete(&self) -> bool {
        let c = self.store.coverage(&self.id, None, None).unwrap();
        c.complete
    }

    fn pass(&self, node: &mut FakeNode, source: Option<&FakeSource>) -> Pass {
        let source = source.map(|s| s as &dyn Source);
        pass(&self.store, node, source, &LIMITS, &Stop::new()).unwrap()
    }
}

#[test]
fn hole_is_visible_then_filled() {
    let w = world(&["account.tx"], HOLE, &real(), ANCHOR);
    let caught_up = {
        let spec = json!({"accounts":[],"kinds":["system.caught_up"]});
        let spec = serde_json::from_value(spec).unwrap();
        w.store.create_subscription(spec).unwrap().id
    };
    assert!(!w.complete());
    let src = source(real());
    let p = w.pass(&mut FakeNode::default(), Some(&src));
    assert_eq!((p.from_node, p.from_source), (0, 1));
    assert!(p.failed.is_empty(), "{:?}", p.failed);
    assert_eq!(src.calls(), [(HOLE, true), (ANCHOR, false)]);
    assert!(w.complete());
    let events = w.events();
    assert!(!events.is_empty());
    assert!(events.iter().all(|e| e["late"] == true));
    assert_eq!(w.store.page(&caught_up, 0, 9).unwrap().len(), 1);
}

#[test]
fn a_new_hole_wakes_backfill() {
    let chain = chain(100, 120, 0);
    let w = world(&["account.tx"], 110, &chain, 110);
    let called = std::sync::Arc::new(Mutex::new(None));
    let seen = called.clone();
    let mut src = source(chain.clone());
    src.hook = Box::new(move |_| {
        seen.lock().unwrap().get_or_insert(Instant::now());
    });
    let stop = Stop::new();
    std::thread::scope(|s| {
        s.spawn(|| {
            let mut node = FakeNode::default();
            run_with(&w.store, &mut node, Some(&src), &LIMITS, &stop).unwrap();
        });
        std::thread::sleep(Duration::from_millis(300));
        assert!(called.lock().unwrap().is_none());
        let t = Instant::now();
        apply_ledgers(&w.store, &[record(&chain, 120)], false).unwrap();
        while !w.store.holes().unwrap().is_empty() && t.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(5));
        }
        stop.request();
        let waited = called.lock().unwrap().expect("no request") - t;
        assert!(waited < Duration::from_millis(100), "{waited:?}");
    });
    assert!(w.store.holes().unwrap().is_empty());
}

#[test]
fn light_node_is_tried_first() {
    let w = world(&["account.tx"], HOLE, &real(), ANCHOR);
    let mut node = FakeNode {
        ledgers: [(HOLE, record(&real(), HOLE))].into(),
        ..Default::default()
    };
    let src = source(real());
    let p = w.pass(&mut node, Some(&src));
    assert_eq!((p.from_node, p.from_source), (1, 0));
    assert!(src.calls().is_empty());
    assert!(w.complete());
}

#[test]
fn waits_out_a_busy_node() {
    let w = world(&["account.tx"], HOLE, &real(), ANCHOR);
    let mut node = FakeNode {
        ledgers: [(HOLE, record(&real(), HOLE))].into(),
        error: Some(NodeError::Rpc {
            code: "tooBusy".into(),
            message: String::new(),
        }),
        ..Default::default()
    };
    assert_eq!(w.pass(&mut node, None).from_node, 1);
    assert_eq!(node.calls, [HOLE, HOLE]);
}

#[test]
fn node_fills_without_a_source() {
    let chain = chain(100, 120, 0);
    let w = world(&["account.tx"], 100, &chain, 120);
    let mut node = FakeNode {
        ledgers: (115..120).map(|s| (s, record(&chain, s))).collect(),
        ..Default::default()
    };
    let p = w.pass(&mut node, None);
    assert_eq!((p.from_node, p.from_source), (5, 0));
    assert!(p.failed.is_empty());
    let holes = w.store.holes().unwrap();
    assert_eq!((holes[0].first, holes[0].last), (100, 114));
}

#[test]
fn an_unreachable_node_without_a_source_is_tried_again() {
    let w = world(&["account.tx"], HOLE, &real(), ANCHOR);
    let mut node = FakeNode {
        error: Some(NodeError::Transport("refused".into())),
        ..Default::default()
    };
    assert_eq!(w.pass(&mut node, None).failed.len(), 1);
}

#[test]
fn fills_newest_first_and_releases_early() {
    // 50 missing ledgers, with the only transactions in the newest of them.
    let chain = chain(100, 150, 149);
    let w = world(&["account.tx"], 100, &chain, 150);
    let (store, id) = (w.store.clone(), w.id.clone());
    let early = std::sync::Arc::new(AtomicUsize::new(0));
    let seen = early.clone();
    let mut src = source(chain);
    src.hook = Box::new(move |seq| {
        if seq < 130 {
            let n = store.page(&id, 0, 500).unwrap().len();
            seen.fetch_max(n, SeqCst);
            assert!(n > 0, "ledger {seq} requested before anything was released");
        }
    });
    let p = w.pass(&mut FakeNode::default(), Some(&src));
    assert_eq!(p.from_source, 50);
    assert!(early.load(SeqCst) > 0);
    assert!(w.complete());
}

#[test]
fn at_most_four_requests_at_once() {
    let chain = chain(100, 120, 0);
    let w = world(&["account.tx"], 100, &chain, 120);
    let mut src = source(chain);
    src.delay = Duration::from_millis(20);
    w.pass(&mut FakeNode::default(), Some(&src));
    assert!(w.complete());
    assert_eq!(src.most.load(SeqCst), 4);
}

#[test]
fn tampered_ledger_leaves_the_hole() {
    let mut chain = chain(100, 110, 105);
    let w = world(&["account.tx"], 100, &chain, 110);
    let meta = &mut chain.get_mut(&105).unwrap().0.txs[3].1;
    let last = meta.pop().unwrap();
    meta.push(if last == '0' { '1' } else { '0' });
    let p = w.pass(&mut FakeNode::default(), Some(&source(chain)));
    assert_eq!(p.failed.len(), 1, "{:?}", p.failed);
    assert_eq!(p.failed[0].0, (100, 105));
    assert_eq!(p.from_source, 4);
    let holes = w.store.holes().unwrap();
    assert_eq!((holes[0].first, holes[0].last), (100, 105));
    assert!(w.events().is_empty());
}

#[test]
fn refuses_a_chain_that_does_not_reach_the_verified_anchor() {
    let mut lie = real();
    lie.get_mut(&ANCHOR).unwrap().1 = "AB".repeat(32);
    let w = world(&["account.tx"], HOLE, &lie, ANCHOR);
    let p = w.pass(&mut FakeNode::default(), Some(&source(real())));
    assert_eq!((p.from_source, p.failed.len()), (0, 1));
    assert!(p.failed[0].1.contains("anchor"), "{:?}", p.failed);
}

#[test]
fn a_bad_hole_does_not_block_another() {
    let mut chain = chain(100, 120, 0);
    let w = world(&["account.tx"], 100, &chain, 110);
    apply_ledgers(&w.store, &[record(&chain, 120)], false).unwrap();
    chain.remove(&119);
    let p = w.pass(&mut FakeNode::default(), Some(&source(chain)));
    assert_eq!((p.from_source, p.failed.len()), (10, 1));
    let holes = w.store.holes().unwrap();
    assert_eq!(holes.len(), 1);
    assert_eq!((holes[0].first, holes[0].last), (111, 119));
}

#[test]
fn skips_holes_older_than_every_subscription() {
    let w = world(&["account.tx"], ANCHOR, &real(), ANCHOR);
    let mut node = FakeNode::default();
    let src = source(real());
    let p = w.pass(&mut node, Some(&src));
    assert_eq!(p, Pass::default());
    assert!(src.calls().is_empty() && node.calls.is_empty());
}

#[test]
fn stop_interrupts_between_requests() {
    let chain = chain(100, 1100, 0);
    let w = world(&["account.tx"], 100, &chain, 1100);
    let stop = Stop::new();
    let mut src = source(chain);
    src.delay = Duration::from_millis(50);
    let trigger = stop.clone();
    src.hook = Box::new(move |seq| {
        if seq < 1090 {
            trigger.request();
        }
    });
    let t = Instant::now();
    let p = pass(
        &w.store,
        &mut FakeNode::default(),
        Some(&src),
        &LIMITS,
        &stop,
    )
    .unwrap();
    assert!(t.elapsed() < Duration::from_secs(1));
    assert!(src.calls().len() < 30);
    assert!(p.failed.is_empty(), "a stop is not a failure");
}

#[test]
fn a_stopped_source_is_not_a_failure() {
    struct Stopped;
    impl Source for Stopped {
        fn ledger(&self, _: u32, _: bool) -> Result<SourceLedger, String> {
            Err(STOPPED.into())
        }
    }
    let w = world(&["account.tx"], HOLE, &real(), ANCHOR);
    let mut node = FakeNode::default();
    let p = pass(&w.store, &mut node, Some(&Stopped), &LIMITS, &Stop::new()).unwrap();
    assert!(p.failed.is_empty());
}

/// The real transactions, with a field this version does not know in the metadata of `unknown`.
fn amended(unknown: usize) -> (Txs, [u8; 32]) {
    let mut txs = blobs();
    // UInt32 field 250, right after TransactionIndex, where its sort order puts it.
    txs[unknown].1.insert_str(12, "20FA00000001");
    let mut map = SHAMap::new(SHAMapKind::TransactionWithMeta);
    for (tx, meta) in &txs {
        let (tx, meta) = (hex::decode(tx).unwrap(), hex::decode(meta).unwrap());
        let id = sha512_half_prefixed(HashPrefix::TransactionId, &[&tx]);
        let mut leaf = Vec::new();
        xrpl_codec::write_vl(&tx, &mut leaf).unwrap();
        xrpl_codec::write_vl(&meta, &mut leaf).unwrap();
        map.insert(id, leaf).unwrap();
    }
    (txs, map.root_hash())
}

#[test]
fn an_amendment_does_not_block_backfill() {
    let sender = |i: usize| decode(&fixture().txs[i]).unwrap().account.unwrap();
    // Break a transaction that the watched account, the sender of the first, has no part in.
    let unrelated = (1..fixture().txs.len())
        .find(|&i| {
            let tx = &fixture().txs[i];
            let id = hex::encode_upper(AccountId::from_base58(&sender(0)).unwrap());
            !tx.tx_blob.contains(&id) && !tx.meta_blob.contains(&id)
        })
        .unwrap();
    for (broken, complete) in [(unrelated, true), (0, false)] {
        let chain = chain_with(100, 110, 105, Some(amended(broken)));
        let w = world(&["account.tx"], 100, &chain, 110);
        let p = w.pass(&mut FakeNode::default(), Some(&source(chain)));
        assert!(p.failed.is_empty(), "{:?}", p.failed);
        assert!(w.store.holes().unwrap().is_empty());
        assert_eq!(w.complete(), complete);
        assert_eq!(!w.events().is_empty(), complete);
    }
}

#[test]
fn a_fill_must_also_join_the_range_below() {
    let chain = chain(100, 120, 0);
    let w = world(&["account.tx"], 100, &chain, 120);
    // Covered earlier, but not part of this chain.
    let stranger = LedgerRecord {
        hash: "CD".repeat(32),
        ..record(&chain, 110)
    };
    apply_ledgers(&w.store, &[stranger], true).unwrap();
    let p = w.pass(&mut FakeNode::default(), Some(&source(chain)));
    let bad: Vec<_> = p
        .failed
        .iter()
        .filter(|(_, e)| e.contains("below"))
        .collect();
    assert_eq!(bad.len(), 1, "{:?}", p.failed);
    assert_eq!(bad[0].0 .0, 111);
}

#[test]
fn a_node_on_another_network_fills_nothing() {
    let chain = chain(100, 110, 0);
    let w = world(&["account.tx"], 100, &chain, 110);
    w.store.check_network("testnet").unwrap();
    let mut node = FakeNode {
        ledgers: (100..110).map(|s| (s, record(&chain, s))).collect(),
        ..Default::default()
    };
    let err = pass(&w.store, &mut node, None, &LIMITS, &Stop::new()).unwrap_err();
    assert!(err.to_string().contains("testnet"), "{err}");
    assert!(node.calls.is_empty());
}
