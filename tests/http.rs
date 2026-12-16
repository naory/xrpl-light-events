use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use tempfile::TempDir;
use xrpl_light_events::apply::apply_ledgers;
use xrpl_light_events::decode::decode;
use xrpl_light_events::http::{load_or_create_token, router, AppState};
use xrpl_light_events::ledger::{LedgerRecord, Record};
use xrpl_light_events::store::Store;
use xrpl_light_events::supervise::{State, Status};

const LEDGER: &str = include_str!("fixtures/ledger_108985559.json");
const TOKEN: &str = "test-token";
const EPOCH: u64 = 946_684_800;

fn ledger() -> LedgerRecord {
    match serde_json::from_str(LEDGER).unwrap() {
        Record::Ledger(l) => l,
        Record::Gap(_) => unreachable!(),
    }
}

/// Senders of the ledger's transactions, each once.
fn senders() -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for tx in ledger().txs {
        let sender = decode(&tx).unwrap().account.unwrap();
        if !out.contains(&sender) {
            out.push(sender);
        }
    }
    out
}

fn unix_now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap().as_secs()
}

struct Api {
    url: String,
    store: Store,
    /// Unix seconds, as the API sees it.
    clock: Arc<AtomicU64>,
    _runtime: tokio::runtime::Runtime,
    _dir: TempDir,
}

impl Api {
    fn start() -> Api {
        let dir = TempDir::new().unwrap();
        let store = Store::open(&dir.path().join("e.sqlite")).unwrap();
        let clock = Arc::new(AtomicU64::new(unix_now()));
        let now = clock.clone();
        let mut follow = Status::new(State::Running);
        follow.restarts = 2;
        let state = AppState {
            store: store.clone(),
            token: TOKEN.into(),
            stages: Arc::new([("follow", Arc::new(Mutex::new(follow)))].into()),
            now: Arc::new(move || now.load(SeqCst)),
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        runtime.spawn(async move { axum::serve(listener, router(state)).await });
        Api {
            url,
            store,
            clock,
            _runtime: runtime,
            _dir: dir,
        }
    }

    /// An API that knows the tip and can take subscriptions.
    fn ready() -> Api {
        let api = Api::start();
        api.store.set_tip(ledger().seq - 1);
        api
    }

    fn request(&self, method: &str, path: &str, token: Option<&str>, body: &str) -> (u16, String) {
        let mut r = ureq::request(method, &format!("{}{path}", self.url));
        if let Some(t) = token {
            r = r.set("Authorization", &format!("Bearer {t}"));
        }
        let reply = if body.is_empty() {
            r.call()
        } else {
            r.send_string(body)
        };
        match reply {
            Ok(r) | Err(ureq::Error::Status(_, r)) => (r.status(), r.into_string().unwrap()),
            Err(e) => panic!("{e}"),
        }
    }

    fn call(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        let (status, text) = self.request(method, path, Some(TOKEN), body);
        let value = match text.as_str() {
            "" => Value::Null,
            t => serde_json::from_str(t).unwrap_or_else(|_| panic!("not JSON: {t}")),
        };
        (status, value)
    }

    fn subscribe(&self, spec: Value) -> Value {
        let (status, v) = self.call("POST", "/v1/subscriptions", &spec.to_string());
        assert_eq!(status, 201, "{v}");
        v
    }

    fn watch(&self, accounts: usize) -> String {
        let accounts = &senders()[..accounts];
        let v = self.subscribe(json!({"accounts":accounts,"kinds":["account.tx"]}));
        v["id"].as_str().unwrap().to_owned()
    }

    fn apply(&self) -> usize {
        apply_ledgers(&self.store, &[ledger()], false).unwrap()
    }

    fn health(&self) -> (u16, Value) {
        let (status, text) = self.request("GET", "/healthz", None, "");
        (status, serde_json::from_str(&text).unwrap())
    }

    /// Cursors from the event stream, as they arrive.
    fn stream(&self, id: &str, last: Option<i64>) -> Stream {
        let mut r = ureq::get(&format!("{}/v1/subscriptions/{id}/stream", self.url))
            .timeout(Duration::from_secs(10))
            .set("Authorization", &format!("Bearer {TOKEN}"));
        if let Some(last) = last {
            r = r.set("Last-Event-ID", &last.to_string());
        }
        let r = r.call().unwrap();
        assert_eq!(r.content_type(), "text/event-stream");
        Stream(BufReader::new(Box::new(r.into_reader())))
    }
}

struct Stream(BufReader<Box<dyn std::io::Read + Send>>);

impl Stream {
    /// The next event: its cursor and data.
    fn next(&mut self) -> (i64, Value) {
        let (mut id, mut data) = (None, None);
        loop {
            let mut line = String::new();
            assert!(self.0.read_line(&mut line).unwrap() > 0, "stream ended");
            if let Some(v) = line.strip_prefix("id:") {
                id = Some(v.trim().parse().unwrap());
            } else if let Some(v) = line.strip_prefix("data:") {
                data = Some(serde_json::from_str(v).unwrap());
            } else if line.trim().is_empty() {
                if let (Some(id), Some(data)) = (id.take(), data.take()) {
                    return (id, data);
                }
            }
        }
    }
}

const ROUTES: [(&str, &str); 8] = [
    ("POST", ""),
    ("GET", ""),
    ("GET", "/sub_x"),
    ("DELETE", "/sub_x"),
    ("GET", "/sub_x/events"),
    ("GET", "/sub_x/stream"),
    ("GET", "/sub_x/coverage"),
    ("POST", "/sub_x/redeliver"),
];

#[test]
fn every_v1_route_needs_the_token() {
    let api = Api::ready();
    for (method, path) in ROUTES {
        let path = format!("/v1/subscriptions{path}");
        for token in [None, Some("wrong"), Some("test-tokem"), Some("")] {
            let (status, _) = api.request(method, &path, token, "");
            assert_eq!(status, 401, "{method} {path} {token:?}");
        }
    }
}

#[test]
fn unknown_id_is_404() {
    let api = Api::ready();
    for (method, path) in &ROUTES[2..] {
        let (status, v) = api.call(method, &format!("/v1/subscriptions{path}"), "");
        assert_eq!(status, 404, "{method} {path}");
        assert!(v["error"].is_string());
    }
}

#[test]
fn secret_is_shown_only_once() {
    let api = Api::ready();
    let v = api.subscribe(json!({"accounts":senders()[..1],"kinds":["account.tx"],
        "webhook_url":"http://127.0.0.1:1/"}));
    let secret = v["secret"].as_str().unwrap();
    assert!(secret.starts_with("whsec_"));
    assert_eq!(v["active_from"], ledger().seq);
    let id = v["id"].as_str().unwrap();
    for path in [
        "/v1/subscriptions".to_owned(),
        format!("/v1/subscriptions/{id}"),
        "/healthz".into(),
    ] {
        let (status, text) = api.request("GET", &path, Some(TOKEN), "");
        assert!(status == 200 || path == "/healthz");
        assert!(!text.contains("whsec_") && !text.contains(secret), "{path}");
    }
}

#[test]
fn subscriptions_can_be_listed_read_and_deleted() {
    let api = Api::ready();
    let id = api.watch(1);
    let (_, list) = api.call("GET", "/v1/subscriptions", "");
    let (_, one) = api.call("GET", &format!("/v1/subscriptions/{id}"), "");
    assert_eq!(list["subscriptions"][0], one);
    assert_eq!(one["id"], id.as_str());
    assert_eq!(one["kinds"], json!(["account.tx"]));
    assert_eq!((&one["pending"], &one["dead"]), (&json!(0), &json!(0)));
    let path = format!("/v1/subscriptions/{id}");
    assert_eq!(api.call("DELETE", &path, "").0, 204);
    assert_eq!(api.call("GET", &path, "").0, 404);
}

#[test]
fn bad_spec_is_400_with_a_reason() {
    let api = Api::ready();
    for (body, reason) in [
        (
            json!({"accounts":["nope"],"kinds":["account.tx"]}).to_string(),
            "nope",
        ),
        (
            json!({"accounts":[],"kinds":["system.gap"],"min_ammount":"1"}).to_string(),
            "min_ammount",
        ),
        ("{".into(), "EOF"),
    ] {
        let (status, v) = api.call("POST", "/v1/subscriptions", &body);
        assert_eq!(status, 400);
        assert!(v["error"].as_str().unwrap().contains(reason), "{v}");
    }
    let huge = "x".repeat(70_000);
    assert_eq!(
        api.request("POST", "/v1/subscriptions", Some(TOKEN), &huge)
            .0,
        413
    );
}

#[test]
fn subscribing_needs_the_light_node() {
    let api = Api::start();
    let spec = json!({"accounts":[],"kinds":["system.gap"]}).to_string();
    assert_eq!(api.call("POST", "/v1/subscriptions", &spec).0, 503);
}

#[test]
fn events_are_paged() {
    let api = Api::ready();
    let id = api.watch(9);
    let n = api.apply();
    assert!(n > 4);
    let base = format!("/v1/subscriptions/{id}/events");
    let (_, first) = api.call("GET", &format!("{base}?limit=3"), "");
    assert_eq!(first["events"].as_array().unwrap().len(), 3);
    assert_eq!(first["next"], first["events"][2]["cursor"]);
    assert_eq!(first["events"][0]["event"]["kind"], "account.tx");
    let (_, rest) = api.call("GET", &format!("{base}?after={}", first["next"]), "");
    assert_eq!(rest["events"].as_array().unwrap().len(), n - 3);
    // Nothing new: ask again from the same place.
    let (_, end) = api.call("GET", &format!("{base}?after={}", rest["next"]), "");
    assert_eq!((&end["events"], &end["next"]), (&json!([]), &rest["next"]));
    assert_eq!(api.call("GET", &format!("{base}?limit=501"), "").0, 400);
    assert_eq!(api.call("GET", &format!("{base}?after=x"), "").0, 400);
}

#[test]
fn coverage_is_reported() {
    let api = Api::ready();
    let id = api.watch(1);
    api.apply();
    let seq = ledger().seq;
    let base = format!("/v1/subscriptions/{id}/coverage");
    let (status, c) = api.call("GET", &base, "");
    assert_eq!((status, &c["complete"]), (200, &json!(true)));
    let (_, c) = api.call("GET", &format!("{base}?from={seq}&to={}", seq + 1), "");
    assert_eq!(c["complete"], false);
    assert_eq!(c["gaps"], json!([[seq + 1, seq + 1]]));
    assert_eq!(api.call("GET", &format!("{base}?from=9&to=8"), "").0, 400);
}

#[test]
fn redeliver_requeues() {
    let api = Api::ready();
    let v = api.subscribe(json!({"accounts":senders()[..9],"kinds":["account.tx"],
        "webhook_url":"http://127.0.0.1:1/"}));
    let id = v["id"].as_str().unwrap();
    api.apply();
    for d in api.store.page(id, 0, 2).unwrap() {
        api.store.mark_dead(d.cursor, "HTTP 400").unwrap();
    }
    let path = format!("/v1/subscriptions/{id}/redeliver");
    // A typo must not requeue everything.
    assert_eq!(api.call("POST", &path, r#"{"curser":1}"#).0, 400);
    let first = api.store.page(id, 0, 1).unwrap()[0].cursor;
    let body = json!({"cursor":first}).to_string();
    assert_eq!(api.call("POST", &path, &body), (200, json!({"requeued":1})));
    assert_eq!(api.call("POST", &path, "{}"), (200, json!({"requeued":1})));
}

#[test]
fn stream_resumes_without_loss_or_repeat() {
    let api = Api::ready();
    let id = api.watch(9);
    api.apply();
    let all: Vec<i64> = api
        .store
        .page(&id, 0, 500)
        .unwrap()
        .iter()
        .map(|d| d.cursor)
        .collect();
    let mut stream = api.stream(&id, Some(all[1]));
    let mut got = Vec::new();
    while got.len() < all.len() - 2 {
        let (cursor, event) = stream.next();
        assert_eq!(event["kind"], "account.tx");
        got.push(cursor);
    }
    assert_eq!(got, all[2..]);
    // One that is applied while connected: a new subscription's view of nothing, then the gap.
    let sys = api.subscribe(json!({"accounts":[],"kinds":["system.gap"]}));
    let sys = sys["id"].as_str().unwrap();
    let mut live = api.stream(sys, Some(0));
    let next = LedgerRecord {
        seq: ledger().seq + 5,
        txs: vec![],
        ..ledger()
    };
    apply_ledgers(&api.store, &[next], false).unwrap();
    let (cursor, event) = live.next();
    assert_eq!(event["kind"], "system.gap");
    assert!(cursor > *all.last().unwrap());
}

#[test]
fn stream_without_last_event_id_is_live_only() {
    let api = Api::ready();
    let id = {
        let spec = json!({"accounts":senders()[..9],"kinds":["account.tx","system.gap"]});
        api.subscribe(spec)["id"].as_str().unwrap().to_owned()
    };
    api.apply();
    let mut stream = api.stream(&id, None);
    let next = LedgerRecord {
        seq: ledger().seq + 5,
        txs: vec![],
        ..ledger()
    };
    apply_ledgers(&api.store, &[next], false).unwrap();
    assert_eq!(stream.next().1["kind"], "system.gap");
}

#[test]
fn stream_starts_with_the_current_cursor() {
    // So that a client that loses the connection before the first event can still resume.
    let api = Api::ready();
    let id = api.watch(9);
    api.apply();
    let newest = api.store.page(&id, 0, 500).unwrap().pop().unwrap().cursor;
    let mut line = String::new();
    api.stream(&id, None).0.read_line(&mut line).unwrap();
    assert_eq!(line.trim(), format!("id: {newest}"));
}

#[test]
fn health_is_503_when_blind() {
    let api = Api::ready();
    api.watch(1);
    api.apply();
    let closed = u64::from(ledger().close_time) + EPOCH;
    api.clock.store(closed + 119, SeqCst);
    let (status, v) = api.health();
    assert_eq!((status, &v["status"]), (200, &json!("ok")));
    assert_eq!(v["newest_covered"]["age_secs"], 119);
    assert_eq!(v["stages"]["follow"]["restarts"], 2);
    api.clock.store(closed + 121, SeqCst);
    let (status, v) = api.health();
    assert_eq!((status, &v["status"]), (503, &json!("blind")));
}

#[test]
fn health_counts_what_is_missing() {
    let api = Api::ready();
    api.watch(1);
    api.apply();
    let next = LedgerRecord {
        seq: ledger().seq + 5,
        txs: vec![],
        ..ledger()
    };
    apply_ledgers(&api.store, &[next], false).unwrap();
    assert_eq!(api.health().1["missing_ledgers"], 4);
}

#[test]
fn health_is_idle_without_subscriptions() {
    let api = Api::start();
    assert_eq!(api.health().0, 503);
    api.store.set_tip(5);
    api.clock.store(unix_now() + 10, SeqCst);
    let (status, v) = api.health();
    assert_eq!((status, &v["status"]), (200, &json!("idle")));
    api.clock.store(unix_now() + 122, SeqCst);
    assert_eq!(api.health().0, 503);
}

#[test]
fn health_hides_accounts_and_urls() {
    let api = Api::ready();
    let account = &senders()[0];
    api.subscribe(json!({"accounts":[account],"kinds":["account.tx"],
        "webhook_url":"http://hook.example/private"}));
    let (_, text) = api.request("GET", "/healthz", None, "");
    assert!(
        !text.contains(account.as_str()) && !text.contains("hook.example"),
        "{text}"
    );
}

#[test]
fn token_file_is_private() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("api-token");
    let token = load_or_create_token(&path).unwrap();
    assert_eq!(token.len(), 64);
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    assert_eq!(load_or_create_token(&path).unwrap(), token);
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o640)).unwrap();
    let err = load_or_create_token(&path).unwrap_err().to_string();
    assert!(err.contains("600"), "{err}");
    let empty = dir.path().join("empty");
    std::fs::write(&empty, "").unwrap();
    std::fs::set_permissions(&empty, PermissionsExt::from_mode(0o600)).unwrap();
    assert!(load_or_create_token(&empty).is_err());
}
