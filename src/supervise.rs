//! Restart supervision for one pipeline stage.
// Ported from xrpl-ingest crates/xrpl-ingest/src/supervise.rs

use crate::stop::Stop;
use serde::Serialize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Serialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Starting,
    Running,
    Restarting,
    Stopped,
    Off,
}

#[derive(Serialize, Clone, Debug)]
pub struct Status {
    pub state: State,
    pub restarts: u32,
    pub last_error: Option<String>,
    /// Unix seconds of the last state change.
    pub since: u64,
}

impl Status {
    pub fn new(state: State) -> Status {
        Status {
            state,
            restarts: 0,
            last_error: None,
            since: now(),
        }
    }
}

pub type Shared = Arc<Mutex<Status>>;

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

const CAP: Duration = Duration::from_secs(60);

/// Restart delay: 1 s doubling to a 60 s cap, back to 1 s after a stage ran healthy for 60 s.
struct Backoff {
    next: Duration,
}

impl Backoff {
    pub fn new() -> Backoff {
        Backoff {
            next: Duration::from_secs(1),
        }
    }

    pub fn next(&mut self, healthy_for: Duration) -> Duration {
        if healthy_for >= CAP {
            self.next = Duration::from_secs(1);
        }
        let d = self.next;
        self.next = (self.next * 2).min(CAP);
        d
    }
}

/// Path-like: has a backslash, starts like a path, or has two or more slashes. A lone inner
/// slash (`I/O`) is ordinary prose.
fn looks_like_path(w: &str) -> bool {
    let w = w.trim_start_matches(['"', '\'', '(', '`']);
    w.contains('\\') || w.starts_with(['/', '.', '~']) || w.matches('/').count() >= 2
}

/// The root cause of `e`, with path-like tokens replaced by `<path>`, at most 200 characters.
pub fn short_error(e: &anyhow::Error) -> String {
    let root = e.root_cause().to_string();
    let cleaned = root
        .split(' ')
        .map(|w| if looks_like_path(w) { "<path>" } else { w })
        .collect::<Vec<_>>()
        .join(" ");
    cleaned.chars().take(200).collect()
}

pub fn set(status: &Shared, f: impl FnOnce(&mut Status)) {
    let mut s = status.lock().unwrap_or_else(|e| e.into_inner());
    f(&mut s);
    s.since = now();
}

pub fn panic_message(p: &(dyn std::any::Any + Send)) -> String {
    let msg = p
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown".to_string());
    format!("panic: {msg}").chars().take(200).collect()
}

/// Runs `stage` until stop. A return while stop is set ends as `Stopped` (an `Err` still
/// records `last_error`). Any other return, or a panic, is a failure: record it, wait out the
/// backoff as `Restarting`, then count the restart and run again. A stop during the wait ends
/// the loop as `Stopped`.
pub fn supervise(status: &Shared, stop: &Stop, mut stage: impl FnMut() -> anyhow::Result<()>) {
    let mut backoff = Backoff::new();
    while !stop.is_set() {
        set(status, |s| s.state = State::Running);
        let started = Instant::now();
        let outcome = catch_unwind(AssertUnwindSafe(&mut stage));
        let error = match outcome {
            Ok(Ok(())) => None,
            Ok(Err(e)) => Some(short_error(&e)),
            Err(p) => Some(panic_message(p.as_ref())),
        };
        if stop.is_set() {
            set(status, |s| {
                if error.is_some() {
                    s.last_error = error.clone();
                }
                s.state = State::Stopped;
            });
            return;
        }
        let error = error.unwrap_or_else(|| "stage returned without error".to_string());
        log::error!("stage failed: {error}");
        set(status, |s| {
            s.last_error = Some(error);
            s.state = State::Restarting;
        });
        if !stop.sleep(backoff.next(started.elapsed())) {
            break;
        }
        set(status, |s| s.restarts += 1);
    }
    set(status, |s| s.state = State::Stopped);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn shared() -> Shared {
        Arc::new(Mutex::new(Status::new(State::Starting)))
    }

    fn snap(s: &Shared) -> Status {
        s.lock().unwrap().clone()
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn backoff_doubles_to_cap_and_resets() {
        let mut b = Backoff::new();
        let got: Vec<_> = (0..9).map(|_| b.next(Duration::ZERO)).collect();
        assert_eq!(got, [1, 2, 4, 8, 16, 32, 60, 60, 60].map(secs).to_vec());
        assert_eq!(b.next(secs(59)), secs(60));
        assert_eq!(b.next(secs(60)), secs(1));
        assert_eq!(b.next(Duration::ZERO), secs(2));
    }

    #[test]
    fn short_error_strips_paths_and_truncates() {
        let e = anyhow::anyhow!("unable to open /var/data/ingest.sqlite: disk I/O error")
            .context("opening db");
        let s = short_error(&e);
        assert!(!s.contains("/var"), "{s}");
        assert!(s.contains("<path>"), "{s}");
        assert!(s.contains("disk I/O error"), "{s}");
        let e = anyhow::anyhow!("C:\\Users\\x\\f.db is locked");
        assert_eq!(short_error(&e), "<path> is locked");
        let e = anyhow::anyhow!("x".repeat(500));
        assert_eq!(short_error(&e).chars().count(), 200);
    }

    #[test]
    fn failing_stage_backs_off() {
        let status = shared();
        let stop = Stop::new();
        let calls = Arc::new(AtomicU32::new(0));
        let h = {
            let (status, stop, calls) = (status.clone(), stop.clone(), calls.clone());
            std::thread::spawn(move || {
                supervise(&status, &stop, || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    anyhow::bail!("db is gone at /x/y.sqlite")
                })
            })
        };
        std::thread::sleep(Duration::from_millis(3500));
        let s = snap(&status);
        // Runs at 0 s, 1 s and 3 s: two restarts so far, not a tight loop.
        assert_eq!(s.restarts, 2, "{s:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(s.last_error.as_deref(), Some("db is gone at <path>"));
        stop.request();
        h.join().unwrap();
        assert_eq!(snap(&status).state, State::Stopped);
    }

    #[test]
    fn panicking_stage_is_restarted() {
        let status = shared();
        let stop = Stop::new();
        let calls = Arc::new(AtomicU32::new(0));
        let h = {
            let (status, stop, calls, s2) =
                (status.clone(), stop.clone(), calls.clone(), stop.clone());
            std::thread::spawn(move || {
                supervise(&status, &stop, || {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("boom");
                    }
                    while s2.sleep(Duration::from_millis(10)) {}
                    Ok(())
                })
            })
        };
        let t = Instant::now();
        loop {
            let s = snap(&status);
            if s.restarts == 1 && s.state == State::Running {
                assert_eq!(s.last_error.as_deref(), Some("panic: boom"));
                break;
            }
            assert!(t.elapsed() < secs(5), "never restarted: {s:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
        stop.request();
        h.join().unwrap();
        let s = snap(&status);
        assert_eq!(s.state, State::Stopped);
        assert!(s.last_error.unwrap().starts_with("panic:"));
    }

    #[test]
    fn ok_return_without_stop_counts_as_failure() {
        let status = shared();
        let stop = Stop::new();
        let h = {
            let (status, stop) = (status.clone(), stop.clone());
            std::thread::spawn(move || supervise(&status, &stop, || Ok(())))
        };
        let t = Instant::now();
        while snap(&status).state != State::Restarting {
            assert!(t.elapsed() < secs(5));
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(snap(&status).last_error.is_some());
        stop.request();
        h.join().unwrap();
        assert_eq!(snap(&status).state, State::Stopped);
    }

    #[test]
    fn ok_return_with_stop_is_stopped_not_failure() {
        let status = shared();
        let stop = Stop::new();
        stop.request();
        let s2 = stop.clone();
        supervise(&status, &stop, || {
            assert!(s2.is_set());
            Ok(())
        });
        let s = snap(&status);
        assert_eq!(s.state, State::Stopped);
        assert_eq!((s.restarts, s.last_error), (0, None));
    }
}
