#[path = "common/server.rs"]
mod server;

use std::time::{Duration, Instant};

use rusqlite::Connection;
use serde_json::{json, Value};
use server::{Reply, Server};
use tempfile::TempDir;
use xrpl_light_events::apply::apply_ledgers;
use xrpl_light_events::decode::decode;
use xrpl_light_events::deliver::{pass, run, sign};
use xrpl_light_events::ledger::{LedgerRecord, Record};
use xrpl_light_events::stop::Stop;
use xrpl_light_events::store::{Created, Refused, Store};

const LEDGER: &str = include_str!("fixtures/ledger_108985559.json");
const TIMEOUT: Duration = Duration::from_secs(5);
const T: u64 = 1_000_000;

fn ledger() -> LedgerRecord {
    match serde_json::from_str(LEDGER).unwrap() {
        Record::Ledger(l) => l,
        Record::Gap(_) => unreachable!(),
    }
}

struct Db {
    store: Store,
    dir: TempDir,
}

impl Db {
    fn new() -> Db {
        let dir = TempDir::new().unwrap();
        let store = Store::open(&dir.path().join("e.sqlite")).unwrap();
        store.set_tip(ledger().seq - 1);
        Db { store, dir }
    }

    /// A webhook for the senders of the ledger's first `n` transactions.
    fn hook(&self, url: &str, n: usize) -> Created {
        let mut accounts: Vec<String> = Vec::new();
        for tx in ledger().txs {
            let sender = decode(&tx).unwrap().account.unwrap();
            if !accounts.contains(&sender) && accounts.len() < n {
                accounts.push(sender);
            }
        }
        let spec = json!({"accounts":accounts,"kinds":["account.tx"],"webhook_url":url});
        let spec = serde_json::from_value(spec).unwrap();
        self.store.create_subscription(spec).unwrap()
    }

    /// Applies the ledger and keeps only the first `n` deliveries of each subscription.
    fn fill(&self, n: i64) {
        apply_ledgers(&self.store, &[ledger()], false).unwrap();
        let sql = self.sql();
        sql.execute(
            "DELETE FROM deliveries WHERE (SELECT count(*) FROM deliveries d
               WHERE d.subscription_id = deliveries.subscription_id
                 AND d.cursor < deliveries.cursor) >= ?1",
            [n],
        )
        .unwrap();
        let subs = self.store.list_subscriptions().unwrap();
        assert!(subs.iter().all(|s| s.pending == n as u64), "{subs:?}");
    }

    fn sql(&self) -> Connection {
        Connection::open(self.dir.path().join("e.sqlite")).unwrap()
    }

    fn states(&self, id: &str) -> Vec<String> {
        let sql = self.sql();
        let mut q = sql
            .prepare("SELECT state FROM deliveries WHERE subscription_id = ?1 ORDER BY cursor")
            .unwrap();
        let rows = q.query_map([id], |r| r.get(0)).unwrap();
        rows.collect::<Result<_, _>>().unwrap()
    }

    fn next_attempt_at(&self, id: &str) -> u64 {
        self.sql()
            .query_row(
                "SELECT next_attempt_at FROM subscriptions WHERE id = ?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn pass(&self, now: u64) -> usize {
        pass(&self.store, now, TIMEOUT).unwrap()
    }
}

fn cursors(server: &Server) -> Vec<i64> {
    let requests = server.requests();
    let bodies = requests.iter().map(|r| &r.body);
    bodies
        .map(|b| {
            serde_json::from_str::<Value>(b).unwrap()["cursor"]
                .as_i64()
                .unwrap()
        })
        .collect()
}

#[test]
fn signature_vector() {
    assert_eq!(
        sign("whsec_test", 1_700_000_000, r#"{"a":1}"#),
        "t=1700000000,v1=38877139021993b830af32feea6e18a8da83eb2f6e49ee50bd9e4cf4ca4d3789"
    );
}

#[test]
fn sends_the_signed_event() {
    let db = Db::new();
    let server = Server::start(|_| 200);
    let hook = db.hook(&format!("{}/hook?x=1", server.url), 1);
    db.fill(1);
    assert_eq!(db.pass(T), 1);
    let r = &server.requests()[0];
    assert_eq!(r.path, "/hook?x=1");
    assert_eq!(r.header("content-type"), Some("application/json"));
    assert_eq!(
        r.header("x-xle-signature").unwrap(),
        sign(&hook.secret.unwrap(), T, &r.body)
    );
    let body: Value = serde_json::from_str(&r.body).unwrap();
    let stored = &db.store.page(&hook.id, 0, 1).unwrap()[0];
    assert_eq!(body, serde_json::to_value(stored).unwrap());
    assert_eq!(db.states(&hook.id), ["delivered"]);
    assert_eq!(db.pass(T), 0);
}

#[test]
fn outage_keeps_order_and_loses_nothing() {
    let db = Db::new();
    let server = Server::start(|n| if n < 3 { 503 } else { 200 });
    let id = db.hook(&server.url, 9).id;
    db.fill(3);
    let mut now = T;
    for _ in 0..3 {
        assert_eq!(db.pass(now), 1);
        let next = db.next_attempt_at(&id);
        assert!(next > now);
        assert_eq!(db.pass(next - 1), 0);
        now = next;
    }
    while db.pass(now) > 0 {}
    let got = cursors(&server);
    assert_eq!(got[..4], [got[0]; 4]);
    assert!(got[3..].windows(2).all(|w| w[0] < w[1]), "{got:?}");
    assert_eq!(db.states(&id), ["delivered"; 3]);
    assert!(db.store.get_subscription(&id).unwrap().last_error.is_none());
}

#[test]
fn backoff_doubles_to_an_hour() {
    let db = Db::new();
    let server = Server::start(|n| if n == 12 { 200 } else { 500 });
    let id = db.hook(&server.url, 9).id;
    db.fill(2);
    let mut now = T;
    let mut waits = Vec::new();
    for _ in 0..12 {
        db.pass(now);
        let next = db.next_attempt_at(&id);
        waits.push(next - now);
        now = next;
    }
    assert_eq!(
        waits,
        [5, 10, 20, 40, 80, 160, 320, 640, 1280, 2560, 3600, 3600]
    );
    db.pass(now);
    db.pass(now);
    assert_eq!(db.next_attempt_at(&id), now + 5);
}

#[test]
fn rejected_event_does_not_block_the_rest() {
    let db = Db::new();
    let server = Server::start(|n| if n == 0 { 400 } else { 200 });
    let id = db.hook(&server.url, 9).id;
    db.fill(2);
    while db.pass(T) > 0 {}
    assert_eq!(db.states(&id), ["dead", "delivered"]);
    assert_eq!(db.store.get_subscription(&id).unwrap().dead, 1);
}

#[test]
fn redirects_are_not_followed() {
    let db = Db::new();
    let target = Server::start(|_| 200);
    let location = format!("Location: {}/\r\n", target.url);
    let server = Server::start(move |_| Reply {
        headers: location.clone(),
        ..302.into()
    });
    let id = db.hook(&server.url, 1).id;
    db.fill(1);
    db.pass(T);
    assert_eq!(db.states(&id), ["dead"]);
    assert!(target.requests().is_empty());
}

#[test]
fn retryable_statuses() {
    for (status, state) in [
        (408, "pending"),
        (429, "pending"),
        (410, "dead"),
        (204, "delivered"),
    ] {
        let db = Db::new();
        let server = Server::start(move |_| status);
        let id = db.hook(&server.url, 1).id;
        db.fill(1);
        db.pass(T);
        assert_eq!(db.states(&id), [state], "{status}");
    }
}

#[test]
fn slow_endpoint_does_not_starve_others() {
    let db = Db::new();
    let slow = Server::start(|_| Reply {
        delay: Duration::from_secs(30),
        ..200.into()
    });
    let quick = Server::start(|_| 200);
    let a = db.hook(&slow.url, 1).id;
    let b = db.hook(&quick.url, 1).id;
    db.fill(1);
    let t = Instant::now();
    assert_eq!(pass(&db.store, T, Duration::from_millis(300)).unwrap(), 2);
    assert!(t.elapsed() < Duration::from_secs(3));
    assert_eq!(db.states(&a), ["pending"]);
    assert_eq!(db.states(&b), ["delivered"]);
}

#[test]
fn redeliver_requeues_dead_only() {
    let db = Db::new();
    let server = Server::start(|n| if n < 2 { 400 } else { 200 });
    let id = db.hook(&server.url, 9).id;
    db.fill(3);
    while db.pass(T) > 0 {}
    assert_eq!(db.states(&id), ["dead", "dead", "delivered"]);
    let first = db.store.page(&id, 0, 1).unwrap()[0].cursor;
    assert_eq!(db.store.redeliver(&id, Some(first + 2)).unwrap(), 0);
    assert_eq!(db.store.redeliver(&id, Some(first)).unwrap(), 1);
    assert_eq!(db.states(&id), ["pending", "dead", "delivered"]);
    assert_eq!(db.store.redeliver(&id, None).unwrap(), 1);
    while db.pass(T) > 0 {}
    assert_eq!(db.states(&id), ["delivered"; 3]);
    let err = db.store.redeliver("sub_nope", None).unwrap_err();
    assert!(matches!(err.downcast_ref(), Some(Refused::NotFound)));
}

#[test]
fn deleted_subscription_is_not_sent() {
    let db = Db::new();
    let server = Server::start(|_| 200);
    let id = db.hook(&server.url, 9).id;
    db.fill(2);
    db.store.delete_subscription(&id).unwrap();
    assert_eq!(db.pass(T), 0);
    assert!(server.requests().is_empty());
}

#[test]
fn errors_do_not_leak_the_url() {
    let db = Db::new();
    let id = db
        .hook("http://127.0.0.1:1/hidden-path?key=hidden-query", 1)
        .id;
    db.fill(1);
    db.pass(T);
    let error = db.store.get_subscription(&id).unwrap().last_error.unwrap();
    assert!(!error.contains("hidden"), "{error}");
}

#[test]
fn run_delivers_what_arrives_and_stops() {
    let db = Db::new();
    let server = Server::start(|_| 200);
    db.hook(&server.url, 9);
    let stop = Stop::new();
    std::thread::scope(|s| {
        s.spawn(|| run(&db.store, &stop).unwrap());
        std::thread::sleep(Duration::from_millis(100));
        apply_ledgers(&db.store, &[ledger()], false).unwrap();
        let t = Instant::now();
        while server.requests().len() < 3 && t.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.request();
    });
    assert!(server.requests().len() >= 3);
}

#[test]
fn a_slow_endpoint_that_works_does_not_set_the_pace() {
    let db = Db::new();
    let slow = Server::start(|_| Reply {
        delay: Duration::from_millis(700),
        ..200.into()
    });
    let quick = Server::start(|_| 200);
    db.hook(&slow.url, 99);
    let b = db.hook(&quick.url, 99).id;
    db.fill(20);
    let stop = Stop::new();
    std::thread::scope(|s| {
        s.spawn(|| run(&db.store, &stop).unwrap());
        let t = Instant::now();
        while db.store.get_subscription(&b).unwrap().pending > 0
            && t.elapsed() < Duration::from_secs(20)
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.request();
        assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    });
    // Each still gets its events one at a time and in order.
    let got = cursors(&quick);
    assert_eq!(got.len(), 20);
    assert!(got.windows(2).all(|w| w[0] < w[1]));
    assert!(slow.requests().len() <= 6);
}
