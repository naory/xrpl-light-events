//! Sends events to webhooks: signed, in order for each subscription, and at least once.

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use hmac::{Hmac, Mac};
use log::{debug, warn};
use sha2::Sha256;

use crate::source::describe;
use crate::stop::Stop;
use crate::store::{Due, Store};

const TIMEOUT: Duration = Duration::from_secs(10);
/// Endpoints contacted at once.
const PARALLEL: u32 = 16;
const FIRST_BACKOFF: u64 = 5;
const MAX_BACKOFF: u64 = 3600;
const POLL: Duration = Duration::from_secs(1);

/// The `X-XLE-Signature` header for a body sent at Unix time `t`.
pub fn sign(secret: &str, t: u64, body: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC takes keys of any length");
    mac.update(format!("{t}.{body}").as_bytes());
    format!("t={t},v1={}", hex::encode(mac.finalize().into_bytes()))
}

/// What became of one attempt.
enum Outcome {
    Delivered,
    /// The endpoint does not want this one. Sending it again would not help.
    Rejected(String),
    /// The endpoint is down or overloaded.
    Retry(String),
}

/// Sends at most one event to each subscription that is due, and waits for all of them. Returns the
/// number of attempts.
pub fn pass(store: &Store, now: u64, timeout: Duration) -> Result<usize> {
    let due = store.due(now, PARALLEL)?;
    let agent = agent(timeout);
    let outcomes: Vec<Outcome> = thread::scope(|s| {
        let agent = &agent;
        let threads: Vec<_> = due
            .iter()
            .map(|d| s.spawn(move || send(agent, d, now)))
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    for (d, outcome) in due.iter().zip(outcomes) {
        settle(store, d, outcome, now)?;
    }
    Ok(due.len())
}

/// Delivers until stopped. Each subscription has at most one event on its way, and none of them
/// waits for another.
pub fn run(store: &Store, stop: &Stop) -> Result<()> {
    let agent = agent(TIMEOUT);
    let (done, finished) = mpsc::channel::<(Due, Outcome)>();
    thread::scope(|s| {
        let mut busy: HashSet<String> = HashSet::new();
        while !stop.is_set() {
            let now = unix_now();
            // Enough to find someone who is not busy, if there is anyone.
            for d in store.due(now, 2 * PARALLEL)? {
                if busy.len() >= PARALLEL as usize || !busy.insert(d.subscription_id.clone()) {
                    continue;
                }
                let (agent, done) = (&agent, done.clone());
                s.spawn(move || {
                    let outcome = catch_unwind(AssertUnwindSafe(|| send(agent, &d, now)))
                        .unwrap_or_else(|_| Outcome::Retry("sending failed".into()));
                    // Fails only if the loop is gone. The event is then sent again later.
                    let _ = done.send((d, outcome));
                });
            }
            if busy.is_empty() {
                stop.sleep(POLL);
                continue;
            }
            if let Ok((d, outcome)) = finished.recv_timeout(POLL) {
                busy.remove(&d.subscription_id);
                settle(store, &d, outcome, unix_now())?;
            }
        }
        Ok(())
    })
}

fn unix_now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs())
}

fn agent(timeout: Duration) -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(timeout)
        // A redirect could lead to an address the user did not choose.
        .redirects(0)
        .user_agent("xrpl-light-events")
        .build()
}

/// Records what became of an attempt that ended at `now`.
fn settle(store: &Store, d: &Due, outcome: Outcome, now: u64) -> Result<()> {
    match outcome {
        Outcome::Delivered => {
            debug!("{}: delivered {}", d.subscription_id, d.cursor);
            store.mark_delivered(d.cursor)
        }
        Outcome::Rejected(why) => {
            warn!("{}: {} was refused: {why}", d.subscription_id, d.cursor);
            store.mark_dead(d.cursor, &why)
        }
        Outcome::Retry(why) => {
            let wait = backoff(d.fail_count);
            warn!("{}: {why}; retrying in {wait} s", d.subscription_id);
            store.back_off(&d.subscription_id, now + wait, &why)
        }
    }
}

fn backoff(fail_count: u32) -> u64 {
    FIRST_BACKOFF
        .saturating_mul(1u64.checked_shl(fail_count).unwrap_or(u64::MAX))
        .min(MAX_BACKOFF)
}

fn send(agent: &ureq::Agent, d: &Due, now: u64) -> Outcome {
    let reply = agent
        .post(&d.url)
        .set("Content-Type", "application/json")
        .set("X-XLE-Signature", &sign(&d.secret, now, &d.body))
        .send_string(&d.body);
    // The body of the reply is never read.
    let status = match reply {
        Ok(r) => r.status(),
        Err(ureq::Error::Status(status, _)) => status,
        Err(ureq::Error::Transport(t)) => return Outcome::Retry(describe(&t)),
    };
    match status {
        200..=299 => Outcome::Delivered,
        408 | 429 | 500.. => Outcome::Retry(format!("HTTP {status}")),
        _ => Outcome::Rejected(format!("HTTP {status}")),
    }
}
