#[path = "common/server.rs"]
mod server;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use server::{Reply, Server};
use tempfile::TempDir;
use xrpl_light_events::apply::apply_ledgers;
use xrpl_light_events::config::Config;
use xrpl_light_events::decode::decode;
use xrpl_light_events::deliver::sign;
use xrpl_light_events::ledger::{LedgerRecord, Record};
use xrpl_light_events::store::Store;

const BIN: &str = env!("CARGO_BIN_EXE_xrpl-light-events");
const FULL: &str = include_str!("fixtures/ledgers-109005196-7.jsonl");
const FIRST: u32 = 109_005_196;

fn ledgers() -> Vec<LedgerRecord> {
    FULL.lines()
        .map(|l| match serde_json::from_str(l).unwrap() {
            Record::Ledger(l) => l,
            Record::Gap(_) => unreachable!(),
        })
        .collect()
}

/// Accounts that send something in either ledger.
fn senders() -> Vec<String> {
    let set: BTreeSet<String> = ledgers()
        .iter()
        .flat_map(|l| &l.txs)
        .map(|t| decode(t).unwrap().account.unwrap())
        .collect();
    set.into_iter().collect()
}

/// A light node holding the two real ledgers, at whatever tip the test sets.
fn light_node(tip: &Arc<AtomicU32>) -> Server {
    let tip = tip.clone();
    Server::answering(move |_, request| {
        let call: Value = serde_json::from_str(&request.body).unwrap();
        let result = match call["method"].as_str().unwrap() {
            "server_info" => json!({"status":"success","info":{"network":"mainnet"}}),
            "ledger" => json!({"status":"success","ledger_index":tip.load(SeqCst)}),
            "tx_set" => {
                let seq = call["params"][0]["ledger_index"].as_u64().unwrap() as u32;
                match ledgers().into_iter().find(|l| l.seq == seq) {
                    Some(l) => json!({
                        "status":"success","validated":true,"ledger_index":l.seq,
                        "ledger_hash":l.hash,"transaction_hash":l.tx_root,
                        "close_time":l.close_time,"tx_count":l.txs.len(),"transactions":l.txs}),
                    None => json!({"status":"error","error":"lgrNotFound"}),
                }
            }
            other => panic!("unexpected call {other}"),
        };
        Reply {
            headers: "Content-Type: application/json\r\n".into(),
            body: json!({ "result": result }).to_string(),
            ..200.into()
        }
    })
}

struct Engine {
    dir: TempDir,
    listen: String,
    child: Option<Child>,
}

impl Engine {
    fn new(rpc: &str) -> Engine {
        let dir = TempDir::new().unwrap();
        // Free a moment ago, so very likely still free.
        let listen = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().to_string()
        };
        let engine = Engine {
            dir,
            listen: listen.clone(),
            child: None,
        };
        let toml = format!("rpc = \"{rpc}\"\nlisten = \"{listen}\"\ndata_dir = \"d\"\n");
        std::fs::write(engine.config(), toml).unwrap();
        engine
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("events.toml")
    }

    fn start(&mut self) {
        let child = Command::new(BIN)
            .args(["run", "--config"])
            .arg(self.config())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.child = Some(child);
        wait("the API", || {
            let r = ureq::get(&format!("http://{}/healthz", self.listen)).call();
            let body = match r {
                Ok(r) | Err(ureq::Error::Status(_, r)) => r.into_string().unwrap(),
                Err(_) => return false,
            };
            // Ready for subscriptions once it has seen the node.
            serde_json::from_str::<Value>(&body).unwrap()["tip"].is_u64()
        });
    }

    fn signal(&mut self, name: &str) -> std::process::ExitStatus {
        let mut child = self.child.take().unwrap();
        let sent = Command::new("kill")
            .args([name, &child.id().to_string()])
            .status();
        assert!(sent.unwrap().success());
        child.wait().unwrap()
    }

    fn cli(&self, args: &[&str]) -> Output {
        Command::new(BIN)
            .args(args)
            .arg("--config")
            .arg(self.config())
            .output()
            .unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        let out = self.cli(args);
        assert!(out.status.success(), "{out:?}");
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn covered(&self, id: &str, to: u32) -> bool {
        self.json(&["coverage", id, "--to", &to.to_string()])["complete"] == true
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn wait(what: &str, mut done: impl FnMut() -> bool) {
    let t = Instant::now();
    while !done() {
        assert!(t.elapsed() < Duration::from_secs(20), "timed out: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn load(toml: &str) -> Result<Config, String> {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("c.toml");
    std::fs::write(&path, toml).unwrap();
    Config::load(&path).map_err(|e| format!("{e:#}"))
}

#[test]
fn example_config_loads() {
    let example = Config::load(Path::new("events.example.toml")).unwrap();
    let source = example.backfill_source.clone();
    assert_eq!(source.as_deref(), Some("https://s2.ripple.com:51234"));
    let defaults = Config {
        backfill_source: source,
        ..Config::default()
    };
    assert_eq!(example, defaults);
    assert!(Config::default().backfill_source.is_none());
}

#[test]
fn data_dir_is_relative_to_the_config_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("c.toml");
    std::fs::write(&path, "data_dir = \"x\"").unwrap();
    assert_eq!(Config::load(&path).unwrap().data_dir, dir.path().join("x"));
    std::fs::write(&path, "data_dir = \"/abs\"").unwrap();
    assert_eq!(Config::load(&path).unwrap().data_dir, Path::new("/abs"));
}

#[test]
fn unknown_key_is_an_error() {
    let err = load("backfil_source = \"x\"").unwrap_err();
    assert!(err.contains("backfil_source"), "{err}");
}

#[test]
fn refuses_public_listen() {
    let err = load("listen = \"0.0.0.0:5050\"").unwrap_err();
    assert!(err.contains("allow_remote"), "{err}");
    assert!(load("listen = \"0.0.0.0:5050\"\nallow_remote = true").is_ok());
    assert!(load("listen = \"[::1]:5050\"").is_ok());
    assert!(load("listen = \"nonsense\"").is_err());
}

#[test]
fn second_instance_is_refused() {
    let tip = Arc::new(AtomicU32::new(FIRST - 1));
    let node = light_node(&tip);
    let mut engine = Engine::new(&node.url);
    engine.start();
    let out = engine.cli(&["run"]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("in use"), "{err}");
}

#[test]
fn end_to_end() {
    let tip = Arc::new(AtomicU32::new(FIRST - 1));
    let node = light_node(&tip);
    let hook = Server::start(|_| 200);
    let mut engine = Engine::new(&node.url);
    engine.start();
    let sender = &senders()[0];
    let created = engine.json(&[
        "sub",
        "add",
        "--account",
        sender,
        "--kind",
        "account.tx",
        "--kind",
        "balance.changed",
        "--webhook",
        &hook.url,
        "--name",
        "test",
    ]);
    let id = created["id"].as_str().unwrap().to_owned();
    assert_eq!(created["active_from"], FIRST);
    assert!(!engine.covered(&id, FIRST + 1));

    let mut tail = Command::new(BIN)
        .args(["tail", &id, "--after", "0", "--config"])
        .arg(engine.config())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    tip.store(FIRST + 1, SeqCst);
    wait("both ledgers", || engine.covered(&id, FIRST + 1));
    let expected = engine.json(&["coverage", &id])["events"].as_u64().unwrap() as usize;
    assert!(expected > 0);
    wait("webhooks", || hook.requests().len() >= expected);

    let secret = created["secret"].as_str().unwrap();
    for r in hook.requests() {
        let header = r.header("x-xle-signature").unwrap();
        let t = header[2..].split(',').next().unwrap().parse().unwrap();
        assert_eq!(header, sign(secret, t, &r.body));
    }
    let mut line = String::new();
    let mut tailed = BufReader::new(tail.stdout.take().unwrap());
    tailed.read_line(&mut line).unwrap();
    let event: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(event["account"], sender.as_str());
    tail.kill().unwrap();
    tail.wait().unwrap();

    let list = engine.json(&["sub", "list"]);
    assert_eq!(list["subscriptions"][0]["name"], "test");
    assert!(engine.cli(&["sub", "rm", &id]).status.success());
    let gone = engine.cli(&["coverage", &id]);
    assert!(!gone.status.success());
    assert!(String::from_utf8_lossy(&gone.stderr).contains("no such subscription"));
}

#[test]
fn kill_and_restart_loses_nothing() {
    // What an uninterrupted run gives.
    let spec = json!({"accounts":senders(),"kinds":["account.tx","balance.changed"]});
    let dir = TempDir::new().unwrap();
    let store = Store::open(&dir.path().join("e.sqlite")).unwrap();
    store.set_tip(FIRST - 1);
    let spec = serde_json::from_value(spec).unwrap();
    let sub = store.create_subscription(spec).unwrap().id;
    apply_ledgers(&store, &ledgers(), false).unwrap();
    let mut expected = BTreeSet::new();
    let mut after = 0;
    loop {
        let page = store.page(&sub, after, 500).unwrap();
        let Some(last) = page.last() else { break };
        after = last.cursor;
        expected.extend(page.iter().map(|d| d.event["event_id"].to_string()));
    }

    let tip = Arc::new(AtomicU32::new(FIRST - 1));
    let node = light_node(&tip);
    let mut engine = Engine::new(&node.url);
    engine.start();
    let mut args = vec![
        "sub",
        "add",
        "--kind",
        "account.tx",
        "--kind",
        "balance.changed",
    ];
    let senders = senders();
    for s in &senders {
        args.extend(["--account", s]);
    }
    let id = engine.json(&args)["id"].as_str().unwrap().to_owned();
    tip.store(FIRST, SeqCst);
    wait("the first ledger", || engine.covered(&id, FIRST));
    engine.signal("-KILL");
    tip.store(FIRST + 1, SeqCst);
    engine.start();
    wait("the second ledger", || engine.covered(&id, FIRST + 1));

    let token = std::fs::read_to_string(engine.dir.path().join("d/api-token")).unwrap();
    let mut got = BTreeSet::new();
    let mut after = 0;
    loop {
        let url = format!(
            "http://{}/v1/subscriptions/{id}/events?limit=500&after={after}",
            engine.listen
        );
        let r = ureq::get(&url).set("Authorization", &format!("Bearer {token}"));
        let page: Value = r.call().unwrap().into_json().unwrap();
        let events = page["events"].as_array().unwrap();
        if events.is_empty() {
            break;
        }
        after = page["next"].as_i64().unwrap();
        for e in events {
            assert!(got.insert(e["event"]["event_id"].to_string()), "repeated");
        }
    }
    assert_eq!(got, expected);
}

#[test]
fn clean_stop() {
    let tip = Arc::new(AtomicU32::new(FIRST - 1));
    let node = light_node(&tip);
    let mut engine = Engine::new(&node.url);
    engine.start();
    let account = &senders()[0];
    let sub = engine.json(&["sub", "add", "--account", account, "--kind", "account.tx"]);
    // An open stream must not hold up the stop.
    let mut tail = Command::new(BIN)
        .args(["tail", sub["id"].as_str().unwrap(), "--config"])
        .arg(engine.config())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let t = Instant::now();
    let status = engine.signal("-TERM");
    assert_eq!(status.code(), Some(0));
    assert!(t.elapsed() < Duration::from_secs(15));
    tail.kill().unwrap();
    tail.wait().unwrap();
}

#[test]
fn data_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let tip = Arc::new(AtomicU32::new(FIRST - 1));
    let node = light_node(&tip);
    let mut engine = Engine::new(&node.url);
    engine.start();
    let mode = |p: &str| {
        let path = engine.dir.path().join(p);
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    };
    assert_eq!((mode("d"), mode("d/api-token")), (0o700, 0o600));
}

#[test]
fn refuses_a_data_folder_others_can_read() {
    use std::os::unix::fs::PermissionsExt;
    let engine = Engine::new("http://127.0.0.1:1");
    let dir = engine.dir.path().join("d");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, PermissionsExt::from_mode(0o755)).unwrap();
    let out = engine.cli(&["run"]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("chmod 700"), "{err}");
    assert!(!dir.join("events.sqlite").exists());
}

#[test]
fn the_backfill_rate_cannot_be_zero() {
    let err = load("backfill_rate = 0").unwrap_err();
    assert!(err.contains("backfill_rate"), "{err}");
    assert_eq!(load("backfill_rate = 5").unwrap().backfill_rate, 5);
}

#[test]
fn commands_explain_a_missing_server() {
    let engine = Engine::new("http://127.0.0.1:1");
    let out = engine.cli(&["sub", "list"]);
    assert!(!out.status.success());
    let mut err = String::new();
    (&out.stderr[..]).read_to_string(&mut err).unwrap();
    assert!(err.contains("xrpl-light-events run"), "{err}");
}
