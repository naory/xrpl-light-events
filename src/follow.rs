//! Follows the light node's validated ledgers, staying at the tip.
//!
//! Ledgers it cannot get, or jumps over to keep up, are left as holes for backfill.
// Ported from xrpl-ingest crates/xrpl-fetch/src/fetch.rs

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use log::{debug, info, warn};

use crate::apply::apply_ledgers;
use crate::event::Kind;
use crate::ledger::LedgerRecord;
use crate::node::{HttpNode, Node, NodeError};
use crate::stop::Stop;
use crate::store::Store;

/// Further behind than this, go straight to the tip and leave the rest to backfill.
const MAX_LAG: u32 = 8;
/// A tip this far below the newest covered ledger is from another network.
const WRONG_NETWORK_LAG: u32 = 1000;

/// Retry policy.
#[derive(Debug, Clone)]
pub struct Policy {
    /// Wait between tip polls when caught up.
    pub poll: Duration,
    /// Attempts for a ledger that the node reports as `lgrNotFound` before skipping it.
    pub not_found_attempts: u32,
    /// Retry `lgrNotFound` only within this many ledgers of the tip, where validations may
    /// still be arriving.
    pub retry_window: u32,
    /// Attempts for any other RPC error (usually `txSetUnavailable`) before skipping.
    pub rpc_attempts: u32,
    /// First retry delay; doubles each attempt up to `max_backoff`.
    pub backoff: Duration,
    /// Longest retry delay, also used while the node is unreachable.
    pub max_backoff: Duration,
    /// Send `system.stalled` after this many seconds without a covered ledger.
    pub stall_secs: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            poll: Duration::from_secs(1),
            not_found_attempts: 3,
            retry_window: 8,
            rpc_attempts: 5,
            backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(10),
            stall_secs: 60,
        }
    }
}

/// What the last [`Follower::step`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Applied a ledger.
    Ledger(u32),
    /// Gave up on a ledger, leaving a hole.
    Skipped(u32),
    /// Caught up with the tip, not subscribed to anything, or the node is not ready yet.
    Idle,
    /// A sleep reported a stop request; nothing was written for the ledger in flight.
    Stopped,
}

/// Follows the node and applies each ledger to the store.
pub struct Follower<N, S, C> {
    node: N,
    store: Store,
    policy: Policy,
    sleep: S,
    now: C,
    /// First ledger not yet tried.
    next: u32,
    tip: u32,
    /// When a ledger was last covered, or nobody was waiting for one. Unix seconds.
    last_progress: u64,
    stalled: bool,
    /// The node was not away since its network was last checked.
    network_checked: bool,
}

impl<N: Node, S: FnMut(Duration) -> bool, C: Fn() -> u64> Follower<N, S, C> {
    /// Resumes after the newest covered ledger. `sleep` returns `false` when asked to stop, and
    /// `now` is in Unix seconds.
    pub fn new(node: N, store: Store, policy: Policy, sleep: S, now: C) -> Result<Self> {
        Ok(Self {
            next: store.newest_covered()?.map_or(0, |n| n.seq + 1),
            // Both from the store, so that a follower that keeps failing and being restarted
            // neither hides a stall nor reports it every time.
            last_progress: store.last_progress()?,
            stalled: store.is_stalled()?,
            node,
            store,
            policy,
            sleep,
            now,
            tip: 0,
            network_checked: false,
        })
    }

    /// Polls the tip and applies at most one ledger.
    pub fn step(&mut self) -> Result<Step> {
        let result = self.try_step();
        if result.is_err() {
            self.check_stall()?;
        }
        result
    }

    fn try_step(&mut self) -> Result<Step> {
        self.poll_tip()?;
        let Some(oldest) = self.store.oldest_active() else {
            self.last_progress = (self.now)();
            self.stalled = false;
            return self.idle();
        };
        let mut seq = self.next.max(oldest);
        if seq > self.tip {
            self.check_stall()?;
            return self.idle();
        }
        if self.tip - seq > MAX_LAG {
            info!("{} ledgers behind: jumping to {}", self.tip - seq, self.tip);
            seq = self.tip;
        }
        match self.fetch(seq)? {
            Fetched::Ledger(ledger) => {
                apply_ledgers(&self.store, &[ledger], false)
                    .with_context(|| format!("applying ledger {seq}"))?;
                self.next = seq + 1;
                self.progress()?;
                Ok(Step::Ledger(seq))
            }
            Fetched::GaveUp => {
                self.next = seq + 1;
                Ok(Step::Skipped(seq))
            }
            Fetched::Stopped => Ok(Step::Stopped),
        }
    }

    fn idle(&mut self) -> Result<Step> {
        Ok(if (self.sleep)(self.policy.poll) {
            Step::Idle
        } else {
            Step::Stopped
        })
    }

    fn poll_tip(&mut self) -> Result<()> {
        let tip = match self.check_network()? {
            Ok(()) => self.node.validated_tip(),
            Err(e) => Err(e),
        };
        match tip {
            Ok(tip) => {
                let covered = self.next.saturating_sub(1);
                if tip.saturating_add(WRONG_NETWORK_LAG) < covered {
                    bail!(
                        "the light node is at ledger {tip}, far below {covered} in the database: \
                         wrong network?"
                    );
                }
                self.tip = self.tip.max(tip);
                self.store.set_tip(self.tip);
            }
            // The node briefly has no validated header every so often; that is routine.
            Err(NodeError::Rpc { code, message }) if code == "lgrNotFound" => {
                debug!("waiting for the node: {code}: {message}")
            }
            Err(e) => {
                self.network_checked = false;
                warn!("waiting for the node: {e}")
            }
        }
        Ok(())
    }

    /// Makes sure the node is on the network the database is for, again after each time it was
    /// away. The outer error is a mismatch, the inner one a node that did not answer.
    fn check_network(&mut self) -> Result<Result<(), NodeError>> {
        if !self.network_checked {
            match self.node.network() {
                Ok(name) => self.store.check_network(&name)?,
                Err(e) => return Ok(Err(e)),
            }
            self.network_checked = true;
        }
        Ok(Ok(()))
    }

    /// Gets ledger `seq`, retrying as the policy allows. Never gives up while the node is down:
    /// ledgers it misses while down come back as `lgrNotFound` and are skipped then. A bad reply
    /// is an error, not a skip: it means a node bug or the wrong node version.
    fn fetch(&mut self, seq: u32) -> Result<Fetched> {
        let mut not_found = 0;
        let mut rpc_errors = 0;
        let mut delay = self.policy.backoff;
        loop {
            let reply = match self.check_network()? {
                Ok(()) => self.node.tx_set(seq),
                Err(e) => Err(e),
            };
            let err = match reply {
                Ok(ledger) => return Ok(Fetched::Ledger(ledger)),
                Err(e) => e,
            };
            let give_up = match &err {
                NodeError::Rpc { code, .. } if code == "lgrNotFound" => {
                    not_found += 1;
                    not_found >= self.policy.not_found_attempts
                        || self.tip.saturating_sub(seq) > self.policy.retry_window
                }
                NodeError::Rpc { .. } => {
                    rpc_errors += 1;
                    rpc_errors >= self.policy.rpc_attempts
                }
                NodeError::Transport(_) => {
                    self.network_checked = false;
                    false
                }
                NodeError::BadReply(_) => bail!("ledger {seq}: {err}"),
            };
            if give_up {
                warn!("skipping ledger {seq}: {err}");
                return Ok(Fetched::GaveUp);
            }
            warn!("ledger {seq}: {err}; retrying in {delay:?}");
            self.check_stall()?;
            if !(self.sleep)(delay) {
                return Ok(Fetched::Stopped);
            }
            delay = (delay * 2).min(self.policy.max_backoff);
        }
    }

    fn check_stall(&mut self) -> Result<()> {
        let quiet = (self.now)().saturating_sub(self.last_progress);
        if !self.stalled && quiet > self.policy.stall_secs && self.store.has_live_subscriptions()? {
            warn!("no ledger for {quiet} s");
            self.store.emit_system(Kind::SystemStalled)?;
            self.stalled = true;
        }
        Ok(())
    }

    fn progress(&mut self) -> Result<()> {
        self.last_progress = (self.now)();
        if self.stalled {
            info!("ledgers are arriving again");
            self.store.emit_system(Kind::SystemRecovered)?;
            self.stalled = false;
        }
        Ok(())
    }
}

enum Fetched {
    Ledger(LedgerRecord),
    GaveUp,
    Stopped,
}

/// Follows the node at `rpc` until stopped.
pub fn run(rpc: &str, store: &Store, stall_secs: u64, stop: &Stop) -> Result<()> {
    let policy = Policy {
        stall_secs,
        ..Policy::default()
    };
    let now = || {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        since.map_or(0, |d| d.as_secs())
    };
    let sleep = |d| stop.sleep(d);
    let mut follower = Follower::new(HttpNode::new(rpc), store.clone(), policy, sleep, now)?;
    while !stop.is_set() {
        match follower.step()? {
            Step::Ledger(seq) => debug!("ledger {seq}"),
            Step::Stopped => break,
            Step::Skipped(_) | Step::Idle => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apply::apply_ledgers;
    use crate::ledger::LedgerRecord;
    use crate::store::Hole;
    use serde_json::json;
    use std::cell::Cell;
    use std::collections::{HashMap, VecDeque};
    use std::rc::Rc;
    use tempfile::TempDir;

    #[derive(Default)]
    struct FakeNode {
        /// The last one repeats.
        tips: VecDeque<Result<u32, NodeError>>,
        /// Scripted failures per ledger. A ledger with none left is returned.
        errors: HashMap<u32, VecDeque<NodeError>>,
        calls: Vec<u32>,
        network: Option<&'static str>,
    }

    fn rpc(code: &str) -> NodeError {
        NodeError::Rpc {
            code: code.into(),
            message: "m".into(),
        }
    }

    fn refused() -> NodeError {
        NodeError::Transport("refused".into())
    }

    fn ledger(seq: u32) -> LedgerRecord {
        LedgerRecord {
            seq,
            hash: format!("{seq:064X}"),
            tx_root: "BB".into(),
            close_time: 0,
            txs: vec![],
        }
    }

    impl Node for FakeNode {
        fn validated_tip(&mut self) -> Result<u32, NodeError> {
            match self.tips.len() {
                0 => Err(refused()),
                1 => self.tips[0].clone(),
                _ => self.tips.pop_front().unwrap(),
            }
        }

        fn network(&mut self) -> Result<String, NodeError> {
            Ok(self.network.unwrap_or("mainnet").into())
        }

        fn tx_set(&mut self, seq: u32) -> Result<LedgerRecord, NodeError> {
            self.calls.push(seq);
            match self.errors.get_mut(&seq).and_then(VecDeque::pop_front) {
                Some(e) => Err(e),
                None => Ok(ledger(seq)),
            }
        }
    }

    /// A store, and a clock that only sleeping moves.
    struct World {
        store: Store,
        clock: Rc<Cell<u64>>,
        _dir: TempDir,
    }

    type Fake<S, C> = Follower<FakeNode, S, C>;

    impl World {
        fn new() -> World {
            let dir = TempDir::new().unwrap();
            let store = Store::open(&dir.path().join("e.sqlite")).unwrap();
            // Well after the subscriptions below are created.
            let clock = Rc::new(Cell::new(10_000_000_000));
            World {
                store,
                clock,
                _dir: dir,
            }
        }

        /// Watches the engine itself from `active_from` on. Returns the subscription id.
        fn subscribe(&self, active_from: u32) -> String {
            self.store.set_tip(active_from - 1);
            let spec = json!({"accounts":[],"kinds":["system.stalled","system.recovered"]});
            let spec = serde_json::from_value(spec).unwrap();
            let created = self.store.create_subscription(spec).unwrap();
            assert_eq!(created.active_from, active_from);
            created.id
        }

        /// Covers `seq`, subscribed from there.
        fn covered(seq: u32) -> (World, String) {
            let w = World::new();
            let id = w.subscribe(seq);
            apply_ledgers(&w.store, &[ledger(seq)], false).unwrap();
            (w, id)
        }

        fn follower(&self, node: FakeNode) -> Fake<impl FnMut(Duration) -> bool, impl Fn() -> u64> {
            let (c1, c2) = (self.clock.clone(), self.clock.clone());
            let sleep = move |d: Duration| {
                c1.set(c1.get() + d.as_secs());
                true
            };
            let mut f = Follower::new(
                node,
                self.store.clone(),
                Policy::default(),
                sleep,
                move || c2.get(),
            )
            .unwrap();
            // The fixtures' close times mean nothing on this clock.
            f.last_progress = self.clock.get();
            f
        }

        fn system_events(&self, id: &str) -> Vec<String> {
            let page = self.store.page(id, 0, 100).unwrap();
            page.iter()
                .map(|d| d.event["kind"].as_str().unwrap().to_owned())
                .collect()
        }

        fn newest(&self) -> Option<u32> {
            self.store.newest_covered().unwrap().map(|n| n.seq)
        }
    }

    fn at(tip: u32) -> FakeNode {
        FakeNode {
            tips: [Ok(tip)].into(),
            ..Default::default()
        }
    }

    // ---- ported ----

    #[test]
    fn follows_every_ledger() {
        let w = World::new();
        w.subscribe(100);
        let mut f = w.follower(FakeNode {
            tips: [Ok(100), Ok(100), Ok(103)].into(),
            ..Default::default()
        });
        assert_eq!(f.step().unwrap(), Step::Ledger(100));
        assert_eq!(f.step().unwrap(), Step::Idle);
        for seq in 101..=103 {
            assert_eq!(f.step().unwrap(), Step::Ledger(seq));
        }
        assert!(w.store.holes().unwrap().is_empty());
    }

    #[test]
    fn retries_then_leaves_a_hole() {
        let (w, _) = World::covered(10);
        let errors = [
            // 11 recovers after one failure; 12 is never found.
            (11, [rpc("txSetUnavailable")].into()),
            (12, (0..3).map(|_| rpc("lgrNotFound")).collect()),
        ];
        let mut f = w.follower(FakeNode {
            errors: errors.into(),
            ..at(13)
        });
        assert_eq!(f.step().unwrap(), Step::Ledger(11));
        assert_eq!(f.step().unwrap(), Step::Skipped(12));
        assert_eq!(f.step().unwrap(), Step::Ledger(13));
        assert_eq!(f.node.calls, [11, 11, 12, 12, 12, 13]);
        let holes = w.store.holes().unwrap();
        assert_eq!((holes[0].first, holes[0].last), (12, 12));
    }

    #[test]
    fn a_bad_reply_is_an_error_and_writes_nothing() {
        let (w, _) = World::covered(10);
        let mut f = w.follower(FakeNode {
            errors: [(11, [NodeError::BadReply("tx_count".into())].into())].into(),
            ..at(11)
        });
        assert!(f.step().is_err());
        assert_eq!(w.newest(), Some(10));
    }

    #[test]
    fn waits_out_a_node_outage() {
        let (w, _) = World::covered(4);
        let mut f = w.follower(FakeNode {
            tips: [Err(refused()), Ok(5)].into(),
            errors: [(5, (0..20).map(|_| refused()).collect())].into(),
            ..Default::default()
        });
        assert_eq!(f.step().unwrap(), Step::Idle);
        assert_eq!(f.step().unwrap(), Step::Ledger(5));
        assert_eq!(f.node.calls.len(), 21);
    }

    #[test]
    fn stop_during_a_sleep_writes_nothing() {
        let (w, _) = World::covered(10);
        let node = FakeNode {
            errors: [(11, [rpc("txSetUnavailable")].into())].into(),
            ..at(11)
        };
        let mut f =
            Follower::new(node, w.store.clone(), Policy::default(), |_| false, || 0).unwrap();
        assert_eq!(f.step().unwrap(), Step::Stopped);
        assert_eq!(w.newest(), Some(10));
        // And while polling.
        let mut f =
            Follower::new(at(10), w.store.clone(), Policy::default(), |_| false, || 0).unwrap();
        assert_eq!(f.step().unwrap(), Step::Stopped);
    }

    // ---- new ----

    #[test]
    fn downloads_nothing_without_subscriptions() {
        let w = World::new();
        let mut f = w.follower(at(100));
        for _ in 0..200 {
            assert_eq!(f.step().unwrap(), Step::Idle);
        }
        assert_eq!(w.store.tip(), Some(100));
        assert!(f.node.calls.is_empty());
        // Nor does the quiet time count as a stall once somebody subscribes.
        let id = w.subscribe(101);
        assert_eq!(f.step().unwrap(), Step::Idle);
        assert!(w.system_events(&id).is_empty());
    }

    #[test]
    fn starts_at_the_first_active_ledger() {
        let w = World::new();
        w.subscribe(101);
        let mut f = w.follower(at(103));
        while f.step().unwrap() != Step::Idle {}
        assert_eq!(f.node.calls, [101, 102, 103]);
    }

    #[test]
    fn a_new_subscription_after_a_pause_does_not_fetch_the_pause() {
        let (w, old) = World::covered(100);
        w.store.delete_subscription(&old).unwrap();
        w.subscribe(5000);
        let mut f = w.follower(at(5001));
        while f.step().unwrap() != Step::Idle {}
        assert_eq!(f.node.calls, [5000, 5001]);
        assert!(w.store.holes().unwrap().is_empty());
    }

    #[test]
    fn jumps_to_the_tip_when_behind() {
        let (w, _) = World::covered(100);
        let mut f = w.follower(at(5000));
        assert_eq!(f.step().unwrap(), Step::Ledger(5000));
        assert_eq!(f.node.calls, [5000]);
        assert_eq!(
            w.store.holes().unwrap(),
            [Hole {
                first: 101,
                last: 4999,
                anchor_hash: ledger(5000).hash,
                below_hash: Some(ledger(100).hash),
            }]
        );
    }

    #[test]
    fn small_lag_is_caught_up_in_order() {
        let (w, _) = World::covered(100);
        let mut f = w.follower(at(108));
        while f.step().unwrap() != Step::Idle {}
        assert_eq!(f.node.calls, (101..=108).collect::<Vec<_>>());
        assert!(w.store.holes().unwrap().is_empty());
    }

    #[test]
    fn refuses_a_tip_far_below_the_database() {
        let (w, _) = World::covered(5000);
        let mut f = w.follower(at(100));
        let err = f.step().unwrap_err().to_string();
        assert!(err.contains("wrong network"), "{err}");
        // A subscription made now would start at the wrong place.
        assert_ne!(w.store.tip(), Some(100));
        assert_eq!(w.newest(), Some(5000));
    }

    #[test]
    fn refuses_another_network_even_if_it_is_ahead() {
        // Tried on testnet first, then pointed at mainnet with the same database.
        let (w, _) = World::covered(100);
        let testnet = FakeNode {
            network: Some("testnet"),
            ..at(101)
        };
        assert_eq!(w.follower(testnet).step().unwrap(), Step::Ledger(101));
        let mut f = w.follower(at(109_000_000));
        let err = f.step().unwrap_err().to_string();
        assert!(err.contains("mainnet") && err.contains("testnet"), "{err}");
        assert_eq!((w.store.tip(), w.newest()), (Some(101), Some(101)));
        assert!(f.node.calls.is_empty());
    }

    #[test]
    fn notices_a_node_restarted_on_another_network() {
        let (w, _) = World::covered(100);
        let mut f = w.follower(at(101));
        assert_eq!(f.step().unwrap(), Step::Ledger(101));
        f.node.tips = [Err(refused()), Ok(5000)].into();
        f.node.network = Some("testnet");
        assert_eq!(f.step().unwrap(), Step::Idle);
        assert!(f.step().is_err());
        assert_eq!(w.newest(), Some(101));
    }

    #[test]
    fn tolerates_a_slightly_old_tip() {
        let (w, _) = World::covered(5000);
        let mut f = w.follower(at(4990));
        assert_eq!(f.step().unwrap(), Step::Idle);
    }

    #[test]
    fn stall_fires_once_then_recovers() {
        let (w, id) = World::covered(10);
        let mut f = w.follower(at(10));
        for _ in 0..59 {
            f.step().unwrap();
        }
        assert!(w.system_events(&id).is_empty());
        for _ in 0..61 {
            f.step().unwrap();
        }
        assert_eq!(w.system_events(&id), ["system.stalled"]);
        f.node.tips = [Ok(12)].into();
        while f.step().unwrap() != Step::Idle {}
        assert_eq!(w.system_events(&id), ["system.stalled", "system.recovered"]);
    }

    #[test]
    fn stalls_while_the_node_is_unreachable() {
        let (w, id) = World::covered(10);
        let mut f = w.follower(FakeNode {
            errors: [(11, (0..20).map(|_| refused()).collect())].into(),
            ..at(11)
        });
        assert_eq!(f.step().unwrap(), Step::Ledger(11));
        assert_eq!(w.system_events(&id), ["system.stalled", "system.recovered"]);
    }

    #[test]
    fn restarting_neither_hides_nor_repeats_a_stall() {
        let (w, id) = World::covered(10);
        let broken = || FakeNode {
            errors: [(11, [NodeError::BadReply("x".into())].into())].into(),
            ..at(11)
        };
        // The supervisor makes a new follower after every error. The covered ledger closed long
        // ago on this clock, so each of them is blind from the start.
        for _ in 0..3 {
            let clock = w.clock.clone();
            let now = move || clock.get();
            let mut f =
                Follower::new(broken(), w.store.clone(), Policy::default(), |_| true, now).unwrap();
            assert!(f.step().is_err());
        }
        assert_eq!(w.system_events(&id), ["system.stalled"]);
        let mut f = w.follower(at(11));
        assert_eq!(f.step().unwrap(), Step::Ledger(11));
        assert_eq!(w.system_events(&id), ["system.stalled", "system.recovered"]);
    }
}
