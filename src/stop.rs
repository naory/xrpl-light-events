//! A shared stop flag that sleepers can be woken from.
// Ported from xrpl-ingest crates/ingest-log/src/stop.rs

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Cooperative shutdown signal. Clones share state.
#[derive(Clone, Default)]
pub struct Stop(Arc<(Mutex<bool>, Condvar)>);

impl Stop {
    /// A new, unset stop.
    pub fn new() -> Stop {
        Stop::default()
    }

    /// Requests stop and wakes every sleeper.
    pub fn request(&self) {
        let (lock, cv) = &*self.0;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        cv.notify_all();
    }

    /// Whether stop has been requested.
    pub fn is_set(&self) -> bool {
        *self.0 .0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Sleeps for `d`. Returns `true` if it slept the whole duration, `false` as soon as stop is
    /// requested.
    pub fn sleep(&self, d: Duration) -> bool {
        let (lock, cv) = &*self.0;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = cv
            .wait_timeout_while(guard, d, |stopped| !*stopped)
            .unwrap_or_else(|e| e.into_inner());
        !*guard
    }

    /// Installs a SIGINT and SIGTERM handler: the first signal requests stop, the second exits
    /// the process with code 130. The OS allows one handler per process, so a second call
    /// returns an error. Not unit-tested for that reason.
    pub fn on_signals(&self) -> anyhow::Result<()> {
        let stop = self.clone();
        ctrlc::set_handler(move || {
            if stop.is_set() {
                std::process::exit(130);
            }
            stop.request();
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn sleep_runs_full_duration_without_stop() {
        let t = Instant::now();
        assert!(Stop::new().sleep(Duration::from_millis(20)));
        assert!(t.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn sleep_returns_early_on_request() {
        let stop = Stop::new();
        let s2 = stop.clone();
        let h = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            s2.request();
        });
        let t = Instant::now();
        assert!(!stop.sleep(Duration::from_secs(5)));
        assert!(t.elapsed() < Duration::from_secs(1));
        h.join().unwrap();
    }

    #[test]
    fn is_set_after_request() {
        let stop = Stop::new();
        assert!(!stop.is_set());
        stop.request();
        assert!(stop.is_set());
        assert!(!stop.sleep(Duration::from_secs(5)));
    }

    #[test]
    fn clones_share_state() {
        let a = Stop::new();
        let b = a.clone();
        b.request();
        assert!(a.is_set());
    }
}
