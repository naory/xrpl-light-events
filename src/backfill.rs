//! Fills missed ledgers as soon as they are missed, newest first.
//!
//! The light node is asked first, since it verified what it still holds. The rest comes from an
//! untrusted full-history server, checked by hash from a ledger the light node verified.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use anyhow::Result;
use log::{info, warn};

use crate::apply::apply_ledgers;
use crate::ledger::LedgerRecord;
use crate::node::{HttpNode, Node, NodeError};
use crate::source::{HttpSource, Source, STOPPED};
use crate::stop::Stop;
use crate::store::{Hole, Store};
use crate::verify::{check_header, check_ledger, parse_hash, SourceLedger};

/// Wait while the light node serves as many requests as it allows.
const BUSY_WAIT: Duration = Duration::from_secs(1);
const BUSY_ATTEMPTS: u32 = 30;
/// Wait before retrying holes that failed. Doubles up to [`MAX_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY: Duration = Duration::from_secs(300);
/// With nothing to fill, look again this often anyway.
const IDLE: Duration = Duration::from_secs(3600);

/// How much to do at a time.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Ledgers per commit. Their events are released together.
    pub chunk: u32,
    /// Requests to the source at once.
    pub parallel: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            chunk: 20,
            parallel: 4,
        }
    }
}

/// What one pass over the holes did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Pass {
    /// Ledgers filled from the light node.
    pub from_node: u64,
    /// Ledgers filled from the source.
    pub from_source: u64,
    /// What is left of the holes that failed, and why.
    pub failed: Vec<((u32, u32), String)>,
}

/// Ledgers below a verified one, newest first, and why there are no more of them.
struct Batch {
    ledgers: Vec<LedgerRecord>,
    ended: End,
}

enum End {
    /// Got everything asked for.
    Done,
    /// This is all there is here.
    NotHeld,
    Stopped,
    Failed(String),
}

/// Fills every hole it can. The holes are looked up again after each chunk, so a fresh one is
/// never stuck behind an old one.
pub fn pass(
    store: &Store,
    node: &mut dyn Node,
    source: Option<&dyn Source>,
    limits: &Limits,
    stop: &Stop,
) -> Result<Pass> {
    let mut pass = Pass::default();
    // Ledger numbers mean nothing on another network. A node that does not answer fills nothing.
    if let Ok(name) = node.network() {
        store.check_network(&name)?;
    }
    let mut given_up = HashSet::new();
    while !stop.is_set() {
        let holes = store.holes()?;
        let Some(hole) = holes
            .iter()
            .find(|h| !given_up.contains(&(h.first, h.last)))
        else {
            break;
        };
        let lowest = hole
            .first
            .max((hole.last + 1).saturating_sub(limits.chunk.max(1)));

        let batch = from_node(node, lowest, hole.last, stop);
        let got = batch.ledgers.len() as u64;
        fill(store, batch.ledgers)?;
        pass.from_node += got;
        let node_error = match batch.ended {
            End::Stopped => break,
            End::Failed(e) => Some(e),
            End::Done | End::NotHeld => None,
        };
        if got > 0 {
            // The hole is smaller now, or gone.
            continue;
        }

        let Some(source) = source else {
            given_up.insert((hole.first, hole.last));
            if let Some(e) = node_error {
                pass.failed.push(((hole.first, hole.last), e));
            }
            continue;
        };
        let batch = from_source(source, hole, lowest, limits, stop);
        let got = batch.ledgers.len() as u32;
        fill(store, batch.ledgers)?;
        pass.from_source += u64::from(got);
        match batch.ended {
            End::Done => info!(
                "filled {lowest} to {}, {} still missing below",
                hole.last,
                lowest - hole.first
            ),
            End::Stopped => break,
            End::NotHeld => unreachable!("only the light node answers this"),
            End::Failed(e) => {
                let left = (hole.first, hole.last - got);
                warn!("ledgers {} to {} stay missing: {e}", left.0, left.1);
                given_up.insert(left);
                pass.failed.push((left, e));
            }
        }
    }
    Ok(pass)
}

/// Applies ledgers given newest first.
fn fill(store: &Store, mut ledgers: Vec<LedgerRecord>) -> Result<()> {
    ledgers.reverse();
    if !ledgers.is_empty() {
        apply_ledgers(store, &ledgers, true)?;
    }
    Ok(())
}

fn from_node(node: &mut dyn Node, lowest: u32, highest: u32, stop: &Stop) -> Batch {
    let mut ledgers = Vec::new();
    let mut busy = 0;
    let mut seq = highest;
    let ended = loop {
        if stop.is_set() {
            break End::Stopped;
        }
        match node.tx_set(seq) {
            Ok(ledger) => {
                ledgers.push(ledger);
                busy = 0;
                if seq == lowest {
                    break End::Done;
                }
                seq -= 1;
            }
            Err(NodeError::Rpc { code, .. }) if code == "lgrNotFound" => break End::NotHeld,
            Err(NodeError::Rpc { code, .. }) if code == "tooBusy" && busy < BUSY_ATTEMPTS => {
                busy += 1;
                if !stop.sleep(BUSY_WAIT) {
                    break End::Stopped;
                }
            }
            Err(e) => break End::Failed(format!("light node: {e}")),
        }
    };
    Batch { ledgers, ended }
}

/// Gets ledgers `lowest..=hole.last` from the source and checks them from the top down, each
/// against the `parent_hash` of the one above.
fn from_source(
    source: &dyn Source,
    hole: &Hole,
    lowest: u32,
    limits: &Limits,
    stop: &Stop,
) -> Batch {
    let anchor = hole.last + 1;
    // The anchor first: only its header is needed, for its parent_hash.
    let wanted: Vec<u32> = (lowest..=anchor).rev().collect();
    let mut replies = fetch(source, &wanted, anchor, limits.parallel, stop).into_iter();

    let mut ledgers = Vec::new();
    let mut next = || replies.next().flatten().unwrap_or(Err(STOPPED.into()));
    let mut check = || -> Result<(), String> {
        let expected = parse_hash(&hole.anchor_hash)?;
        let mut expected = check_header(anchor, &next()?.ledger_data, &expected)
            .map_err(|e| format!("anchor: {e}"))?
            .parent_hash;
        for seq in (lowest..anchor).rev() {
            let (ledger, parent) = check_ledger(seq, &next()?, &expected)?;
            ledgers.push(ledger);
            expected = parent;
        }
        if let Some(below) = hole.below_hash.as_ref().filter(|_| lowest == hole.first) {
            if parse_hash(below)? != expected {
                ledgers.pop();
                return Err(format!(
                    "ledger {lowest} does not follow the covered ledger below it"
                ));
            }
        }
        Ok(())
    };
    let ended = match check() {
        Ok(()) => End::Done,
        Err(e) if e == STOPPED => End::Stopped,
        Err(e) => End::Failed(e),
    };
    Batch { ledgers, ended }
}

type Reply = Result<SourceLedger, String>;

/// Requests `wanted` in order, several at once. After an error or a stop no new requests start,
/// which leaves `None` for the rest.
fn fetch(
    source: &dyn Source,
    wanted: &[u32],
    anchor: u32,
    parallel: usize,
    stop: &Stop,
) -> Vec<Option<Reply>> {
    let replies: Vec<Mutex<Option<Reply>>> = wanted.iter().map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let work = || {
        while !stop.is_set() && !failed.load(Relaxed) {
            let i = next.fetch_add(1, Relaxed);
            let Some(&seq) = wanted.get(i) else { break };
            let reply = source.ledger(seq, seq != anchor);
            if reply.is_err() {
                failed.store(true, Relaxed);
            }
            *replies[i].lock().unwrap_or_else(|e| e.into_inner()) = Some(reply);
        }
    };
    thread::scope(|s| {
        for _ in 0..parallel.clamp(1, wanted.len()) {
            s.spawn(work);
        }
    });
    replies
        .into_iter()
        .map(|r| r.into_inner().unwrap_or_else(|e| e.into_inner()))
        .collect()
}

/// Fills holes until stopped: at once when one appears, and again later if filling failed.
/// `rate` is the most requests a second to send to the source.
pub fn run(
    rpc: &str,
    source_url: Option<&str>,
    rate: u32,
    store: &Store,
    stop: &Stop,
) -> Result<()> {
    let source = source_url.map(|url| HttpSource::new(url, rate, stop.clone()));
    let source = source.as_ref().map(|s| s as &dyn Source);
    run_with(
        store,
        &mut HttpNode::new(rpc),
        source,
        &Limits::default(),
        stop,
    )
}

/// [`run`] with any node and source.
pub fn run_with(
    store: &Store,
    node: &mut dyn Node,
    source: Option<&dyn Source>,
    limits: &Limits,
    stop: &Stop,
) -> Result<()> {
    let signal = store.hole_signal();
    let mut retry = FIRST_RETRY;
    while !stop.is_set() {
        let pass = pass(store, node, source, limits, stop)?;
        let filled = pass.from_node + pass.from_source;
        if filled > 0 {
            info!(
                "backfilled {filled} ledgers, {} of them from the light node",
                pass.from_node
            );
            retry = FIRST_RETRY;
        }
        let wait = if pass.failed.is_empty() { IDLE } else { retry };
        if signal.wait(wait, stop) || pass.failed.is_empty() {
            retry = FIRST_RETRY;
        } else {
            retry = (retry * 2).min(MAX_RETRY);
        }
    }
    Ok(())
}
