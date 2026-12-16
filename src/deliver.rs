//! Sends events to webhooks: signed, in order for each subscription, and at least once.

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

/// Sends at most one event to each subscription that is due. Returns the number of attempts.
pub fn pass(store: &Store, now: u64, timeout: Duration) -> Result<usize> {
    let due = store.due(now, PARALLEL)?;
    if due.is_empty() {
        return Ok(0);
    }
    let agent = ureq::AgentBuilder::new()
        .timeout(timeout)
        // A redirect could lead to an address the user did not choose.
        .redirects(0)
        .user_agent("xrpl-light-events")
        .build();
    let outcomes: Vec<Outcome> = thread::scope(|s| {
        let agent = &agent;
        let threads: Vec<_> = due
            .iter()
            .map(|d| s.spawn(move || send(agent, d, now)))
            .collect();
        threads
            .into_iter()
            .map(|t| {
                t.join()
                    .unwrap_or_else(|_| Outcome::Retry("sending failed".into()))
            })
            .collect()
    });
    for (d, outcome) in due.iter().zip(outcomes) {
        match outcome {
            Outcome::Delivered => {
                debug!("{}: delivered {}", d.subscription_id, d.cursor);
                store.mark_delivered(d.cursor)?;
            }
            Outcome::Rejected(why) => {
                warn!("{}: {} was refused: {why}", d.subscription_id, d.cursor);
                store.mark_dead(d.cursor, &why)?;
            }
            Outcome::Retry(why) => {
                let wait = backoff(d.fail_count);
                warn!("{}: {why}; retrying in {wait} s", d.subscription_id);
                store.back_off(&d.subscription_id, now + wait, &why)?;
            }
        }
    }
    Ok(due.len())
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

/// Delivers until stopped.
pub fn run(store: &Store, stop: &Stop) -> Result<()> {
    while !stop.is_set() {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = since.map_or(0, |d| d.as_secs());
        if pass(store, now, TIMEOUT)? == 0 {
            stop.sleep(POLL);
        }
    }
    Ok(())
}
