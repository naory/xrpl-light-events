//! Client for a full-history rippled JSON-RPC server. Nothing it returns is trusted; see
//! [`crate::verify`].
// Ported from xrpl-ingest crates/xrpl-backfill/src/source.rs

use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use log::warn;
use serde_json::{json, Value};

use crate::stop::Stop;
use crate::verify::SourceLedger;

/// The error a source returns when a stop was requested.
pub const STOPPED: &str = "stopped";

/// First pause when the server asks for one. Doubles up to [`MAX_PAUSE`].
const FIRST_PAUSE: Duration = Duration::from_secs(2);
const MAX_PAUSE: Duration = Duration::from_secs(60);
/// How often to try one ledger while the server keeps asking for pauses.
const SLOW_ATTEMPTS: u32 = 6;
/// How often to try one ledger while the server cannot be reached.
const UNREACHABLE_ATTEMPTS: u32 = 2;

/// Somewhere to get historical ledgers from. Used by several threads at once.
pub trait Source: Sync {
    /// Ledger `seq`: header only, or header and transactions.
    fn ledger(&self, seq: u32, with_txs: bool) -> Result<SourceLedger, String>;
}

/// A rippled server over HTTPS JSON-RPC, e.g. `https://s2.ripple.com:51234`.
pub struct HttpSource {
    url: String,
    agent: ureq::Agent,
    /// Interrupts pauses.
    stop: Stop,
    first_pause: Duration,
    /// Least time between the starts of two requests.
    interval: Duration,
    throttle: Mutex<Throttle>,
}

/// Shared by all threads, so that one "slow down" holds all of them back.
struct Throttle {
    /// No request starts before this.
    until: Instant,
    /// No request starts before this either, to keep to the rate.
    slot: Instant,
    /// Length of the next pause.
    next: Duration,
}

/// Why a request did not work.
enum Failure {
    /// The server is overloaded or limits us. Worth waiting out.
    Slow(String),
    /// The request did not get through.
    Unreachable(String),
    /// Asking again will not help, as with `lgrNotFound`: no history this far back.
    Final(String),
}

impl HttpSource {
    /// Sends at most `rate` requests a second, so as not to be told to slow down in the first
    /// place.
    pub fn new(url: impl Into<String>, rate: u32, stop: Stop) -> Self {
        Self::with_pause(url, rate, FIRST_PAUSE, stop)
    }

    fn with_pause(url: impl Into<String>, rate: u32, first_pause: Duration, stop: Stop) -> Self {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build();
        Self {
            url: url.into(),
            agent,
            stop,
            first_pause,
            interval: Duration::from_secs(1) / rate.max(1),
            throttle: Mutex::new(Throttle {
                until: Instant::now(),
                slot: Instant::now(),
                next: first_pause,
            }),
        }
    }

    fn throttle(&self) -> MutexGuard<'_, Throttle> {
        self.throttle.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Waits until requests are allowed. `false` if stop was requested.
    fn wait_turn(&self) -> bool {
        loop {
            let left = {
                let mut t = self.throttle();
                let now = Instant::now();
                let left = t.until.max(t.slot).saturating_duration_since(now);
                if left.is_zero() {
                    t.slot = now + self.interval;
                }
                left
            };
            if left.is_zero() {
                return !self.stop.is_set();
            }
            if !self.stop.sleep(left) {
                return false;
            }
        }
    }

    /// Holds back all requests, unless a pause is already running.
    fn pause(&self, why: &str) {
        let mut t = self.throttle();
        let now = Instant::now();
        if t.until <= now {
            warn!("backfill source: {why}; pausing for {:?}", t.next);
            t.until = now + t.next;
            t.next = (t.next * 2).min(MAX_PAUSE);
        }
    }

    fn succeeded(&self) {
        let mut t = self.throttle();
        // A reply to a request sent before the pause says nothing about the pause.
        if t.until <= Instant::now() {
            t.next = self.first_pause;
        }
    }

    fn call(&self, params: &Value) -> Result<Value, String> {
        let (mut slow, mut unreachable) = (0, 0);
        loop {
            if !self.wait_turn() {
                return Err(STOPPED.into());
            }
            let (why, give_up) = match self.request(params) {
                Ok(result) => {
                    self.succeeded();
                    return Ok(result);
                }
                Err(Failure::Final(why)) => return Err(why),
                Err(Failure::Slow(why)) => {
                    slow += 1;
                    (why, slow >= SLOW_ATTEMPTS)
                }
                Err(Failure::Unreachable(why)) => {
                    unreachable += 1;
                    (why, unreachable >= UNREACHABLE_ATTEMPTS)
                }
            };
            if give_up {
                return Err(why);
            }
            self.pause(&why);
        }
    }

    fn request(&self, params: &Value) -> Result<Value, Failure> {
        let reply = self
            .agent
            .post(&self.url)
            .send_json(json!({ "method": "ledger", "params": [params] }));
        let reply = match reply {
            Ok(r) => r,
            Err(ureq::Error::Status(code, _)) if code == 429 || code >= 500 => {
                return Err(Failure::Slow(format!("HTTP {code}")))
            }
            Err(ureq::Error::Status(code, _)) => {
                return Err(Failure::Final(format!("HTTP {code}")))
            }
            Err(ureq::Error::Transport(t)) => return Err(Failure::Unreachable(describe(&t))),
        };
        let mut body: Value = reply
            .into_json()
            .map_err(|e| Failure::Unreachable(format!("bad reply: {e}")))?;
        let result = body["result"].take();
        if result["status"] == "success" {
            return Ok(result);
        }
        let code = result["error"].as_str().unwrap_or("no error code");
        Err(match code {
            "slowDown" | "tooBusy" | "noNetwork" => Failure::Slow(code.into()),
            _ => {
                let message = result["error_message"].as_str().unwrap_or("");
                Failure::Final(format!("{code}: {message}"))
            }
        })
    }
}

/// What went wrong with a request, without the URL, which can contain secrets.
pub(crate) fn describe(t: &ureq::Transport) -> String {
    match t.message() {
        Some(message) => format!("{}: {message}", t.kind()),
        None => t.kind().to_string(),
    }
}

impl Source for HttpSource {
    fn ledger(&self, seq: u32, with_txs: bool) -> Result<SourceLedger, String> {
        let result = self.call(&json!({
            "ledger_index": seq,
            "binary": true,
            "transactions": with_txs,
            "expand": with_txs,
        }))?;
        parse_ledger(&result, with_txs)
    }
}

/// Extracts the header and transactions from a binary `ledger` result.
pub fn parse_ledger(result: &Value, with_txs: bool) -> Result<SourceLedger, String> {
    let ledger = result.get("ledger").ok_or("reply has no ledger")?;
    let ledger_data = ledger
        .get("ledger_data")
        .and_then(Value::as_str)
        .ok_or("reply has no ledger_data")?
        .to_owned();
    let mut txs = Vec::new();
    if with_txs {
        let list = ledger
            .get("transactions")
            .and_then(Value::as_array)
            .ok_or("reply has no transactions")?;
        for t in list {
            let field = |k: &str| {
                t.get(k)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| format!("transaction without {k}"))
            };
            txs.push((field("tx_blob")?, field("meta")?));
        }
    }
    Ok(SourceLedger { ledger_data, txs })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::time::Instant;

    const OK: &str = r#"{"result":{"status":"success","ledger":{"ledger_data":"AB"}}}"#;
    const SLOW_DOWN: &str = r#"{"result":{"status":"error","error":"slowDown"}}"#;

    /// Answers request `n` (from 0) with `reply(n)`, and records when each one arrived.
    fn server(reply: fn(usize) -> (u16, &'static str)) -> (String, Arc<Mutex<Vec<Instant>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let times: Arc<Mutex<Vec<Instant>>> = Arc::default();
        let seen = times.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let mut conn = BufReader::new(conn.unwrap());
                let mut length = 0;
                let mut line = String::new();
                while conn.read_line(&mut line).unwrap() > 2 {
                    let lower = line.to_lowercase();
                    if let Some(n) = lower.strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap();
                    }
                    line.clear();
                }
                conn.read_exact(&mut vec![0; length]).unwrap();
                let n = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(Instant::now());
                    seen.len() - 1
                };
                let (status, body) = reply(n);
                let head = format!(
                    "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                );
                let _ = conn.get_mut().write_all((head + body).as_bytes());
            }
        });
        (url, times)
    }

    fn client(url: &str, stop: Stop) -> HttpSource {
        HttpSource::with_pause(url, 1000, Duration::from_millis(200), stop)
    }

    #[test]
    fn slow_down_pauses_every_worker() {
        let (url, times) = server(|n| (200, if n == 0 { SLOW_DOWN } else { OK }));
        let s = client(&url, Stop::new());
        std::thread::scope(|scope| {
            for i in 0..4 {
                let s = &s;
                scope.spawn(move || {
                    // The first one is told to slow down before the others start.
                    std::thread::sleep(Duration::from_millis(if i == 0 { 0 } else { 60 }));
                    s.ledger(i, false).unwrap();
                });
            }
        });
        let times = times.lock().unwrap();
        assert_eq!(times.len(), 5);
        for t in &times[1..] {
            let waited = *t - times[0];
            assert!(waited >= Duration::from_millis(190), "{waited:?}");
        }
    }

    #[test]
    fn pauses_double_until_a_success() {
        let (url, times) = server(|n| match n {
            0 => (429, ""),
            1 => (503, ""),
            3 => (200, SLOW_DOWN),
            _ => (200, OK),
        });
        let s = client(&url, Stop::new());
        s.ledger(1, false).unwrap();
        s.ledger(2, false).unwrap();
        let times = times.lock().unwrap();
        let waits: Vec<u128> = times
            .windows(2)
            .map(|w| (w[1] - w[0]).as_millis())
            .collect();
        assert!(waits[0] >= 190 && waits[0] < 390, "{waits:?}");
        assert!(waits[1] >= 390, "{waits:?}");
        assert!(waits[3] >= 190 && waits[3] < 390, "{waits:?}");
    }

    #[test]
    fn all_workers_together_keep_to_the_rate() {
        let (url, times) = server(|_| (200, OK));
        let s = HttpSource::new(url, 20, Stop::new());
        std::thread::scope(|scope| {
            for i in 0..4 {
                let s = &s;
                scope.spawn(move || (0..3).for_each(|_| drop(s.ledger(i, false).unwrap())));
            }
        });
        let times = times.lock().unwrap();
        assert_eq!(times.len(), 12);
        // 12 requests at 20 a second.
        let took = times[11] - times[0];
        assert!(took >= Duration::from_millis(530), "{took:?}");
    }

    #[test]
    fn missing_history_is_final() {
        let (url, times) = server(|_| {
            (
                200,
                r#"{"result":{"status":"error","error":"lgrNotFound"}}"#,
            )
        });
        let err = client(&url, Stop::new()).ledger(1, false).unwrap_err();
        assert!(err.contains("lgrNotFound"), "{err}");
        assert_eq!(times.lock().unwrap().len(), 1);
    }

    #[test]
    fn errors_do_not_contain_the_url() {
        // Private servers often have an API key in the path.
        let s = client("http://127.0.0.1:1/secret-key", Stop::new());
        let err = s.ledger(1, false).unwrap_err();
        assert!(!err.contains("secret-key"), "{err}");
    }

    #[test]
    fn stop_interrupts_a_pause() {
        let (url, _) = server(|_| (200, SLOW_DOWN));
        let stop = Stop::new();
        let s = HttpSource::with_pause(url, 1000, Duration::from_secs(30), stop.clone());
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            stop.request();
        });
        let t = Instant::now();
        assert_eq!(s.ledger(1, false).unwrap_err(), STOPPED);
        assert!(t.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn parses_a_binary_ledger_reply() {
        let result = json!({
            "status": "success",
            "ledger": {
                "closed": true,
                "ledger_data": "AB",
                "transactions": [{ "tx_blob": "12", "meta": "20" }]
            }
        });
        let l = parse_ledger(&result, true).unwrap();
        assert_eq!(l.ledger_data, "AB");
        assert_eq!(l.txs, vec![("12".to_owned(), "20".to_owned())]);
        assert!(parse_ledger(&result, false).unwrap().txs.is_empty());
        assert!(parse_ledger(&json!({ "ledger": {} }), false).is_err());
    }
}
