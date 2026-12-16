mod common;

use std::time::Duration;

use common::{full_ledgers, golden, GOLDEN_NAMES};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;
use xrpl_crypto::AccountId;
use xrpl_light_events::apply::{apply_ledgers, retry_undecoded};
use xrpl_light_events::decode::decode;
use xrpl_light_events::event::Kind;
use xrpl_light_events::extract::to_events;
use xrpl_light_events::ledger::LedgerRecord;
use xrpl_light_events::stop::Stop;
use xrpl_light_events::store::{Created, Hole, Refused, Store};
use xrpl_light_events::watched::Watched;

/// Receives in `partial_payment_attack`.
const PAYEE: &str = "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp";
/// In none of the fixtures.
const NOBODY: &str = "rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh";

struct Db {
    store: Store,
    dir: TempDir,
}

impl Db {
    fn new() -> Db {
        let dir = TempDir::new().unwrap();
        let store = Store::open(&dir.path().join("events.sqlite")).unwrap();
        Db { store, dir }
    }

    /// A second connection, to look at the tables or break something.
    fn sql(&self) -> Connection {
        Connection::open(self.dir.path().join("events.sqlite")).unwrap()
    }

    fn count(&self, query: &str) -> i64 {
        self.sql().query_row(query, [], |r| r.get(0)).unwrap()
    }

    /// Subscribes so that the subscription is active from `active_from`.
    fn subscribe(&self, active_from: u32, spec: Value) -> Created {
        self.store.set_tip(active_from - 1);
        let created = self
            .store
            .create_subscription(serde_json::from_value(spec).unwrap())
            .unwrap();
        assert_eq!(created.active_from, active_from);
        created
    }

    fn watch(&self, active_from: u32, account: &str) -> String {
        let spec = json!({"accounts":[account],"kinds":["account.tx"]});
        self.subscribe(active_from, spec).id
    }

    fn kinds(&self, id: &str) -> Vec<Value> {
        let page = self.store.page(id, 0, 500).unwrap();
        page.into_iter().map(|d| d.event["kind"].clone()).collect()
    }

    fn live(&self, ledger: &LedgerRecord) -> usize {
        apply_ledgers(&self.store, std::slice::from_ref(ledger), false).unwrap()
    }

    fn late(&self, ledgers: &[LedgerRecord]) -> usize {
        apply_ledgers(&self.store, ledgers, true).unwrap()
    }
}

fn empty(seq: u32) -> LedgerRecord {
    LedgerRecord {
        seq,
        hash: format!("{seq:064X}"),
        tx_root: "0".repeat(64),
        close_time: 850_000_000 + seq,
        txs: vec![],
    }
}

fn empties(seqs: std::ops::RangeInclusive<u32>) -> Vec<LedgerRecord> {
    seqs.map(empty).collect()
}

/// A ledger with one payment to [`PAYEE`].
fn paying(seq: u32) -> LedgerRecord {
    LedgerRecord {
        txs: golden("partial_payment_attack").0.txs,
        ..empty(seq)
    }
}

/// Ledger 11, full of other transactions, and the sender of its first.
fn busy() -> (LedgerRecord, String) {
    let txs = full_ledgers().remove(0).txs;
    let sender = decode(&txs[0]).unwrap().account.unwrap();
    (LedgerRecord { txs, ..empty(11) }, sender)
}

fn break_tx(ledger: &mut LedgerRecord, i: usize) -> String {
    ledger.txs[i].tx_blob.push_str("FF");
    ledger.txs[i].hash.clone()
}

#[test]
fn raw_search_never_misses_an_event() {
    let mut ledgers = full_ledgers();
    ledgers.extend(GOLDEN_NAMES.iter().map(|n| golden(n).0));
    let mut checked = 0;
    for ledger in &ledgers {
        for tx in &ledger.txs {
            let blobs = [&tx.tx_blob, &tx.meta_blob].map(|b| hex::decode(b).unwrap());
            for event in to_events(ledger, tx, &decode(tx).unwrap(), false) {
                let account = event.account.unwrap();
                let watched = Watched::new([AccountId::from_base58(&account).unwrap()]);
                assert!(
                    blobs.iter().any(|b| watched.mentions(b)),
                    "{account} {}",
                    event.event_id
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 500);
}

#[test]
fn raw_search_finds_ids_at_either_end_only_when_whole() {
    let id = AccountId::from_base58(PAYEE).unwrap();
    let watched = Watched::new([id]);
    let blob = [&[7u8; 9][..], id.as_ref()].concat();
    assert!(watched.mentions(&blob));
    assert!(watched.mentions(&blob[9..]));
    assert!(!watched.mentions(&blob[..28]));
    assert!(!watched.mentions(&blob[10..]));
    assert!(!watched.mentions(&[]));
    assert!(!Watched::new([]).mentions(&blob));
}

#[test]
fn unmatched_ledgers_leave_one_row() {
    let db = Db::new();
    db.watch(1, NOBODY);
    assert_eq!(db.late(&empties(1..=1000)), 0);
    assert_eq!(db.count("SELECT count(*) FROM covered"), 1);
    assert_eq!(db.count("SELECT count(*) FROM events"), 0);
}

#[test]
fn apply_is_idempotent() {
    let db = Db::new();
    db.watch(10, PAYEE);
    assert_eq!(db.live(&paying(10)), 1);
    assert_eq!(db.live(&paying(10)), 0);
    assert_eq!(db.count("SELECT count(*) FROM deliveries"), 1);
}

#[test]
fn rejects_ledgers_that_are_not_consecutive() {
    let db = Db::new();
    db.watch(10, PAYEE);
    assert!(apply_ledgers(&db.store, &[empty(10), empty(12)], true).is_err());
    assert_eq!(db.count("SELECT count(*) FROM covered"), 0);
}

#[test]
fn nothing_commits_when_apply_fails() {
    let db = Db::new();
    db.watch(10, PAYEE);
    db.live(&empty(10));
    db.sql()
        .execute_batch(
            "CREATE TRIGGER broken BEFORE INSERT ON deliveries
             BEGIN SELECT RAISE(ABORT, 'broken'); END",
        )
        .unwrap();
    assert!(apply_ledgers(&db.store, &[paying(11)], false).is_err());
    assert_eq!(db.store.newest_covered().unwrap().unwrap().seq, 10);
    assert_eq!(db.count("SELECT count(*) FROM events"), 0);
}

#[test]
fn ranges_merge() {
    let db = Db::new();
    db.watch(10, NOBODY);
    db.live(&empty(10));
    db.live(&empty(14));
    db.late(&empties(11..=13));
    let row = db
        .sql()
        .query_row(
            "SELECT first, last, first_hash, last_hash, last_close_time FROM covered",
            [],
            |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, u32>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, u32>(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        row,
        (10, 14, empty(10).hash, empty(14).hash, empty(14).close_time)
    );
    assert_eq!(db.count("SELECT count(*) FROM covered"), 1);
}

#[test]
fn downward_fill_extends_the_range_above() {
    let db = Db::new();
    db.watch(10, NOBODY);
    db.live(&empty(10));
    db.live(&empty(20));
    db.late(&empties(18..=19));
    assert_eq!(
        db.store.holes().unwrap(),
        [Hole {
            first: 11,
            last: 17,
            anchor_hash: empty(18).hash,
            below_hash: Some(empty(10).hash),
        }]
    );
}

#[test]
fn one_event_two_subscriptions() {
    let db = Db::new();
    let (a, b) = (db.watch(10, PAYEE), db.watch(10, PAYEE));
    assert_eq!(db.live(&paying(10)), 1);
    assert_eq!(db.count("SELECT count(*) FROM events"), 1);
    assert_eq!((db.kinds(&a).len(), db.kinds(&b).len()), (1, 1));
}

#[test]
fn active_from_is_after_the_tip() {
    let db = Db::new();
    let spec = || serde_json::from_value(json!({"accounts":[PAYEE],"kinds":["account.tx"]}));
    let err = db.store.create_subscription(spec().unwrap()).unwrap_err();
    assert!(matches!(err.downcast_ref(), Some(Refused::NotReady)));
    let id = db.watch(11, PAYEE);
    db.late(&[paying(9)]);
    assert!(db.kinds(&id).is_empty());
    assert_eq!(db.count("SELECT count(*) FROM events"), 0);
}

#[test]
fn active_from_is_after_the_newest_covered() {
    let db = Db::new();
    db.watch(10, NOBODY);
    db.live(&empty(10));
    // The polled tip can lag behind what was already covered.
    db.store.set_tip(8);
    let spec = serde_json::from_value(json!({"accounts":[PAYEE],"kinds":["account.tx"]})).unwrap();
    assert_eq!(db.store.create_subscription(spec).unwrap().active_from, 11);
}

#[test]
fn nothing_matched_is_provable() {
    let db = Db::new();
    let id = db.watch(109005196, NOBODY);
    apply_ledgers(&db.store, &full_ledgers(), false).unwrap();
    let c = db.store.coverage(&id, None, None).unwrap();
    assert!(c.complete);
    assert_eq!((c.from, c.to, c.events), (109005196, 109005197, 0));
}

#[test]
fn coverage_is_not_complete_before_the_first_ledger() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    assert!(!db.store.coverage(&id, None, None).unwrap().complete);
}

#[test]
fn hole_makes_coverage_incomplete() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    db.live(&empty(10));
    db.live(&empty(14));
    let c = db.store.coverage(&id, None, None).unwrap();
    assert_eq!((c.complete, c.gaps), (false, vec![[11, 13]]));
    let c = db.store.coverage(&id, Some(12), Some(14)).unwrap();
    assert_eq!(c.gaps, [[12, 13]]);
    assert!(db.store.coverage(&id, Some(14), Some(14)).unwrap().complete);
}

#[test]
fn ledgers_beyond_the_newest_are_gaps() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    db.live(&empty(10));
    let c = db.store.coverage(&id, Some(10), Some(15)).unwrap();
    assert_eq!((c.complete, c.gaps), (false, vec![[11, 15]]));
}

#[test]
fn range_before_active_is_not_watched() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    db.live(&empty(10));
    let c = db.store.coverage(&id, Some(5), Some(10)).unwrap();
    assert_eq!((c.complete, c.not_watched), (false, vec![[5, 9]]));
    assert!(c.gaps.is_empty());
}

#[test]
fn coverage_refuses_bad_requests() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    let err = db.store.coverage(&id, Some(9), Some(8)).unwrap_err();
    assert!(matches!(err.downcast_ref(), Some(Refused::Invalid(_))));
    let err = db.store.coverage("sub_nope", None, None).unwrap_err();
    assert!(matches!(err.downcast_ref(), Some(Refused::NotFound)));
}

#[test]
fn gap_event_commits_with_the_ledger() {
    let db = Db::new();
    let id = db
        .subscribe(10, json!({"accounts":[],"kinds":["system.gap"]}))
        .id;
    db.live(&empty(10));
    db.live(&empty(14));
    db.live(&empty(14));
    let page = db.store.page(&id, 0, 10).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].event["kind"], "system.gap");
    assert_eq!(page[0].event["event_id"], "system:gap:11-13");
    assert_eq!(page[0].event["details"], json!({"first":11,"last":13}));
}

#[test]
fn missing_the_first_active_ledgers_is_a_gap() {
    let db = Db::new();
    let id = db
        .subscribe(10, json!({"accounts":[],"kinds":["system.gap"]}))
        .id;
    db.live(&empty(5000));
    assert_eq!(db.kinds(&id), ["system.gap"]);
    let holes = db.store.holes().unwrap();
    assert_eq!((holes[0].first, holes[0].last), (10, 4999));
}

#[test]
fn caught_up_when_the_last_hole_closes() {
    let db = Db::new();
    let id = db
        .subscribe(10, json!({"accounts":[],"kinds":["system.caught_up"]}))
        .id;
    for seq in [10, 12, 14] {
        db.live(&empty(seq));
    }
    db.late(&[empty(13)]);
    assert!(db.kinds(&id).is_empty());
    db.late(&[empty(11)]);
    assert_eq!(db.kinds(&id), ["system.caught_up"]);
    db.live(&empty(15));
    assert_eq!(db.kinds(&id).len(), 1);
}

#[test]
fn system_events_reach_only_those_who_asked() {
    let db = Db::new();
    let asked = db
        .subscribe(10, json!({"accounts":[],"kinds":["system.stalled"]}))
        .id;
    let other = db.watch(10, PAYEE);
    db.store.emit_system(Kind::SystemStalled).unwrap();
    assert_eq!(db.kinds(&asked), ["system.stalled"]);
    assert!(db.kinds(&other).is_empty());
}

#[test]
fn undecodable_tx_makes_coverage_incomplete_then_repairs() {
    let db = Db::new();
    let id = db.watch(10, PAYEE);
    let mut ledger = paying(10);
    let good = ledger.txs[0].tx_blob.clone();
    let hash = break_tx(&mut ledger, 0);
    let mut other = full_ledgers().remove(0).txs;
    ledger.txs.append(&mut other);
    let sender = decode(&ledger.txs[1]).unwrap().account.unwrap();
    let healthy = db.watch(10, &sender);

    db.live(&ledger);
    assert!(!db.kinds(&healthy).is_empty());
    let c = db.store.coverage(&id, None, None).unwrap();
    assert_eq!((c.complete, c.undecoded), (false, vec![hash.clone()]));
    assert!(db.store.coverage(&healthy, None, None).unwrap().complete);
    assert_eq!(retry_undecoded(&db.store).unwrap(), 0);

    db.sql()
        .execute(
            "UPDATE undecoded SET tx_blob = ?1 WHERE tx_hash = ?2",
            (hex::decode(good).unwrap(), &hash),
        )
        .unwrap();
    assert_eq!(retry_undecoded(&db.store).unwrap(), 1);
    let page = db.store.page(&id, 0, 10).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].event["tx_hash"], hash);
    assert_eq!(page[0].event["ledger_index"], 10);
    assert_eq!(page[0].event["late"], true);
    assert!(db.store.coverage(&id, None, None).unwrap().complete);
}

#[test]
fn unrelated_undecodable_tx_is_ignored() {
    let db = Db::new();
    let id = db.watch(10, NOBODY);
    let mut ledger = paying(10);
    break_tx(&mut ledger, 0);
    db.live(&ledger);
    assert_eq!(db.count("SELECT count(*) FROM undecoded"), 0);
    assert!(db.store.coverage(&id, None, None).unwrap().complete);
}

#[test]
fn deleted_subscription_gets_nothing_new() {
    let db = Db::new();
    let spec = json!({"accounts":[PAYEE, busy().1],"kinds":["account.tx"]});
    let id = db.subscribe(10, spec).id;
    db.live(&paying(10));
    db.store.delete_subscription(&id).unwrap();
    db.live(&busy().0);
    assert_eq!(db.count("SELECT count(*) FROM deliveries"), 1);
    assert!(!db.store.has_live_subscriptions().unwrap());
    assert!(db.store.list_subscriptions().unwrap().is_empty());
    let gone = |e: anyhow::Error| matches!(e.downcast_ref(), Some(Refused::NotFound));
    assert!(gone(db.store.get_subscription(&id).unwrap_err()));
    assert!(gone(db.store.delete_subscription(&id).unwrap_err()));
    assert!(gone(db.store.page(&id, 0, 1).unwrap_err()));
}

#[test]
fn only_webhooks_get_a_secret_and_pending_deliveries() {
    let db = Db::new();
    let hook = db.subscribe(
        10,
        json!({"accounts":[PAYEE],"kinds":["account.tx"],"webhook_url":"http://127.0.0.1:1/x"}),
    );
    let plain = db.subscribe(10, json!({"accounts":[PAYEE],"kinds":["account.tx"]}));
    let secret = hook.secret.unwrap();
    assert!(
        secret.starts_with("whsec_") && secret.len() == 70,
        "{secret}"
    );
    assert!(plain.secret.is_none());
    assert!(hook.id.starts_with("sub_") && hook.id.len() == 20);
    db.live(&paying(10));
    let state = |id: &str| -> String {
        db.sql()
            .query_row(
                "SELECT state FROM deliveries WHERE subscription_id = ?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    };
    assert_eq!(
        (state(&hook.id), state(&plain.id)),
        ("pending".into(), "stream".into())
    );
    let listed = serde_json::to_value(db.store.list_subscriptions().unwrap()).unwrap();
    assert_eq!(listed[0]["pending"], 1);
    assert_eq!(listed[0]["accounts"], json!([PAYEE]));
    assert!(!listed.to_string().contains("whsec_"));
}

#[test]
fn pages_continue_from_the_cursor_and_watchers_are_told() {
    let db = Db::new();
    let id = db.watch(10, PAYEE);
    let watcher = db.store.watch();
    let spec =
        json!({"accounts":[PAYEE],"kinds":["account.tx","payment.received","balance.changed"]});
    let all = db.subscribe(10, spec).id;
    db.live(&paying(10));
    let first = db.store.page(&all, 0, 2).unwrap();
    let rest = db.store.page(&all, first[1].cursor, 2).unwrap();
    assert_eq!((first.len(), rest.len()), (2, 1));
    assert!(rest[0].cursor > first[1].cursor);
    assert_eq!(db.kinds(&id).len(), 1);
    assert_eq!(
        *watcher.borrow(),
        db.count("SELECT max(cursor) FROM deliveries")
    );
}

#[test]
fn a_live_gap_signals_backfill_but_filling_does_not() {
    let db = Db::new();
    db.watch(10, NOBODY);
    let signal = db.store.hole_signal();
    let stop = Stop::new();
    let woken = || signal.wait(Duration::from_millis(1), &stop);
    db.live(&empty(10));
    assert!(!woken());
    db.live(&empty(20));
    assert!(woken());
    assert!(!woken());
    // Otherwise a source that keeps failing would be retried on every live ledger.
    db.late(&[empty(19)]);
    db.live(&empty(21));
    assert!(!woken());
}

#[test]
fn state_survives_reopening() {
    let db = Db::new();
    let spec = json!({"accounts":[PAYEE, busy().1],"kinds":["account.tx"]});
    let id = db.subscribe(10, spec).id;
    db.live(&paying(10));
    let again = Store::open(&db.dir.path().join("events.sqlite")).unwrap();
    assert!(again.has_live_subscriptions().unwrap());
    assert_eq!(again.page(&id, 0, 10).unwrap().len(), 1);
    assert_eq!(*again.watch().borrow(), 1);
    assert!(apply_ledgers(&again, &[busy().0], false).unwrap() > 0);
}

#[test]
fn refuses_a_newer_database() {
    let db = Db::new();
    db.sql().pragma_update(None, "user_version", 2).unwrap();
    let err = Store::open(&db.dir.path().join("events.sqlite"))
        .err()
        .unwrap();
    assert!(err.to_string().contains("newer"), "{err}");
}

#[test]
fn the_network_is_fixed_at_first_contact() {
    let db = Db::new();
    db.store.check_network("testnet").unwrap();
    db.store.check_network("testnet").unwrap();
    let again = Store::open(&db.dir.path().join("events.sqlite")).unwrap();
    let err = again.check_network("mainnet").unwrap_err().to_string();
    assert!(err.contains("testnet") && err.contains("mainnet"), "{err}");
}

#[test]
fn the_database_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let db = Db::new();
    db.watch(10, PAYEE);
    for file in std::fs::read_dir(db.dir.path()).unwrap() {
        let file = file.unwrap();
        let mode = file.metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{:?}", file.file_name());
    }
}

#[test]
fn finding_the_next_webhook_stays_fast_with_a_backlog() {
    let db = Db::new();
    let hook =
        json!({"accounts":[PAYEE],"kinds":["account.tx"],"webhook_url":"http://127.0.0.1:1/"});
    let id = db.subscribe(10, hook).id;
    let sql = db.sql();
    sql.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000)
         INSERT INTO events (event_id, ledger_seq, body) SELECT i, i, '{}' FROM n",
    )
    .unwrap();
    sql.execute(
        "INSERT INTO deliveries (subscription_id, event_row, state)
         SELECT ?1, id, 'pending' FROM events ORDER BY id",
        [&id],
    )
    .unwrap();
    db.store.due(1, 16).unwrap();
    let t = std::time::Instant::now();
    assert_eq!(db.store.due(1, 16).unwrap()[0].cursor, 1);
    // Reading the whole backlog takes over 100 ms.
    assert!(t.elapsed() < Duration::from_millis(20), "{:?}", t.elapsed());
}
