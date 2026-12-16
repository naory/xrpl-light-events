//! Everything on disk: matched events, their deliveries, subscriptions and covered ranges.
//!
//! One connection behind a mutex does all reads and writes, so SQLite never has to arbitrate. No
//! method does network I/O, and callers must not hold anything from here while they do.

use std::collections::HashSet;
use std::fmt;
use std::fs::OpenOptions;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::watch;
use xrpl_crypto::AccountId;

use crate::event::{Details, Event, Kind};
use crate::extract::RIPPLE_EPOCH_OFFSET;
use crate::ledger::{LedgerRecord, TxRecord};
use crate::rules::{Rule, Spec};
use crate::stop::Stop;
use crate::watched::Watched;

const SCHEMA: &str = include_str!("schema.sql");
const SCHEMA_VERSION: i64 = 1;

/// A request the store turns down because of what was asked, not because something broke.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    NotFound,
    /// The light node has not been reached yet, so there is no ledger to start from.
    NotReady,
    Invalid(String),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Refused::NotFound => write!(f, "no such subscription"),
            Refused::NotReady => write!(f, "the light node has not been reached yet"),
            Refused::Invalid(why) => write!(f, "{why}"),
        }
    }
}

impl std::error::Error for Refused {}

/// The highest covered ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Newest {
    pub seq: u32,
    /// Seconds since the Ripple epoch.
    pub close_time: u32,
}

/// Ledgers missed between covered ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hole {
    pub first: u32,
    pub last: u32,
    /// Hash of ledger `last + 1`, which the hole's ledgers must chain up to.
    pub anchor_hash: String,
    /// Hash of ledger `first - 1`, if it is covered. The hole's first ledger must follow it.
    pub below_hash: Option<String>,
}

/// What a subscriber gets back once, when subscribing.
#[derive(Debug, Clone, Serialize)]
pub struct Created {
    pub id: String,
    /// Signs webhooks. Never shown again.
    pub secret: Option<String>,
    pub active_from: u32,
}

/// A live subscription, without its secret.
#[derive(Debug, Clone, Serialize)]
pub struct Subscription {
    pub id: String,
    #[serde(flatten)]
    pub spec: Spec,
    pub active_from: u32,
    pub created_at: i64,
    pub last_error: Option<String>,
    pub pending: u64,
    pub dead: u64,
}

/// What was and was not seen for one subscription between two ledgers.
#[derive(Debug, Clone, Serialize)]
pub struct Coverage {
    pub from: u32,
    pub to: u32,
    /// Every ledger was seen, and every transaction naming the accounts was understood.
    pub complete: bool,
    pub gaps: Vec<[u32; 2]>,
    /// Hashes of transactions that name a watched account but could not be decoded.
    pub undecoded: Vec<String>,
    /// Before the subscription existed.
    pub not_watched: Vec<[u32; 2]>,
    pub events: u64,
}

/// One event on its way to one subscriber.
#[derive(Debug, Clone, Serialize)]
pub struct Delivery {
    pub cursor: i64,
    pub subscription_id: String,
    pub event: Value,
}

/// Numbers for `/healthz`. Nothing here names an account or a URL.
#[derive(Debug, Clone)]
pub struct Health {
    pub newest_covered: Option<Newest>,
    pub tip: Option<u32>,
    /// When the light node last reported a tip. Unix seconds.
    pub tip_seen_at: Option<u64>,
    pub subscriptions: usize,
    pub missing_ledgers: u64,
    pub undecoded: u64,
    pub pending: u64,
    pub dead: u64,
}

/// The next webhook to send for one subscription.
#[derive(Debug, Clone)]
pub struct Due {
    pub cursor: i64,
    pub subscription_id: String,
    pub url: String,
    pub secret: String,
    /// A [`Delivery`] as JSON.
    pub body: String,
    /// Failed attempts since the last one that got through.
    pub fail_count: u32,
}

/// The live subscriptions at one moment.
pub(crate) struct Rules {
    pub subs: Vec<Sub>,
    pub watched: Watched,
}

pub(crate) struct Sub {
    pub id: String,
    pub rule: Rule,
    pub active_from: u32,
    webhook: bool,
}

impl Rules {
    fn load(db: &Connection) -> Result<Rules> {
        let mut query = db.prepare(
            "SELECT id, spec, active_from FROM subscriptions WHERE deleted_at IS NULL ORDER BY rowid",
        )?;
        let rows = query.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get(2)?))
        })?;
        let mut subs = Vec::new();
        let mut accounts = HashSet::new();
        for row in rows {
            let (id, spec, active_from) = row?;
            let spec: Spec = serde_json::from_str(&spec)?;
            accounts.extend(account_ids(&spec)?);
            subs.push(Sub {
                id,
                webhook: spec.webhook_url.is_some(),
                rule: spec.validate().map_err(anyhow::Error::msg)?,
                active_from,
            });
        }
        Ok(Rules {
            subs,
            watched: Watched::new(accounts),
        })
    }

    /// Ledgers before this matter to nobody. `None` without subscriptions.
    fn oldest_active(&self) -> Option<u32> {
        self.subs.iter().map(|s| s.active_from).min()
    }
}

fn account_ids(spec: &Spec) -> Result<Vec<AccountId>> {
    let ids = spec.accounts.iter().map(|a| AccountId::from_base58(a));
    ids.collect::<Result<_, _>>()
        .map_err(|e| anyhow::anyhow!("bad stored address: {e}"))
}

/// An event and the subscriptions, by index in [`Rules::subs`], that want it.
pub(crate) struct Matched {
    pub event: Event,
    pub subs: Vec<usize>,
}

/// A ledger reduced to what is worth keeping.
pub(crate) struct Prepared {
    pub seq: u32,
    pub hash: String,
    pub close_time: u32,
    pub events: Vec<Matched>,
    pub undecoded: Vec<Undecoded>,
}

/// A transaction that names a watched account but could not be decoded.
pub(crate) struct Undecoded {
    pub tx_hash: String,
    pub ledger_seq: u32,
    pub ledger_hash: String,
    pub close_time: u32,
    pub tx_index: u32,
    pub tx_blob: Vec<u8>,
    pub meta_blob: Vec<u8>,
    pub error: String,
}

impl Undecoded {
    const COLUMNS: &str =
        "tx_hash, ledger_seq, ledger_hash, close_time, tx_index, tx_blob, meta_blob, error";

    fn from_row(r: &Row) -> rusqlite::Result<Undecoded> {
        Ok(Undecoded {
            tx_hash: r.get(0)?,
            ledger_seq: r.get(1)?,
            ledger_hash: r.get(2)?,
            close_time: r.get(3)?,
            tx_index: r.get(4)?,
            tx_blob: r.get(5)?,
            meta_blob: r.get(6)?,
            error: r.get(7)?,
        })
    }

    /// The transaction in a ledger of its own.
    pub fn ledger(&self) -> LedgerRecord {
        LedgerRecord {
            seq: self.ledger_seq,
            hash: self.ledger_hash.clone(),
            tx_root: String::new(),
            close_time: self.close_time,
            txs: vec![TxRecord {
                index: self.tx_index,
                hash: self.tx_hash.clone(),
                tx_blob: hex::encode_upper(&self.tx_blob),
                meta_blob: hex::encode_upper(&self.meta_blob),
            }],
        }
    }
}

/// Wakes a waiting thread. A notification sent while nobody waits is kept.
#[derive(Default)]
pub struct Signal {
    raised: Mutex<bool>,
    changed: Condvar,
}

impl Signal {
    /// How long a stop request can go unnoticed.
    const STOP_POLL: Duration = Duration::from_millis(200);

    pub fn notify(&self) {
        *self.raised.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.changed.notify_all();
    }

    /// Waits for a notification, at most `timeout`. Returns whether there was one; also returns
    /// when stop is requested.
    pub fn wait(&self, timeout: Duration, stop: &Stop) -> bool {
        let deadline = Instant::now() + timeout;
        let mut raised = self.raised.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if std::mem::take(&mut *raised) {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || stop.is_set() {
                return false;
            }
            raised = self
                .changed
                .wait_timeout(raised, left.min(Self::STOP_POLL))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

/// The database. Clones share it.
#[derive(Clone)]
pub struct Store {
    inner: Arc<Mutex<Inner>>,
    newest_cursor: watch::Sender<i64>,
    holes: Arc<Signal>,
}

struct Inner {
    db: Connection,
    rules: Arc<Rules>,
    tip: Option<u32>,
    tip_seen_at: Option<u64>,
}

impl Store {
    /// Opens the database, creating it if needed.
    pub fn open(path: &Path) -> Result<Store> {
        // Private from the start; SQLite gives its other files the same mode.
        OpenOptions::new()
            .append(true)
            .create(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("creating {}", path.display()))?;
        let mut db =
            Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.pragma_update(None, "foreign_keys", true)?;
        match db.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? {
            SCHEMA_VERSION => {}
            0 => {
                let tx = db.transaction()?;
                tx.execute_batch(SCHEMA)?;
                tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
                tx.commit()?;
            }
            v => bail!("the database has version {v}, which is newer than this program"),
        }
        let rules = Arc::new(Rules::load(&db)?);
        let (newest_cursor, _) = watch::channel(newest_cursor(&db)?);
        let inner = Inner {
            db,
            rules,
            tip: None,
            tip_seen_at: None,
        };
        Ok(Store {
            inner: Arc::new(Mutex::new(inner)),
            newest_cursor,
            holes: Arc::default(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    // ---- ledgers ----

    /// Remembers the network at first contact, and from then on refuses any other: ledger numbers
    /// mean nothing across networks.
    pub fn check_network(&self, name: &str) -> Result<()> {
        let inner = self.lock();
        let known: Option<String> = inner
            .db
            .query_row("SELECT name FROM network", [], |r| r.get(0))
            .optional()?;
        match known {
            Some(known) => ensure!(
                known == name,
                "wrong network: the light node is on {name}, but this database is for {known}; \
                 use another data_dir"
            ),
            None => {
                inner
                    .db
                    .execute("INSERT INTO network VALUES (?1)", [name])?;
            }
        }
        Ok(())
    }

    /// The newest validated ledger the light node reported. Not kept across restarts.
    pub fn set_tip(&self, seq: u32) {
        let mut inner = self.lock();
        inner.tip = Some(seq);
        inner.tip_seen_at = Some(unix_now() as u64);
    }

    pub fn tip(&self) -> Option<u32> {
        self.lock().tip
    }

    pub fn newest_covered(&self) -> Result<Option<Newest>> {
        newest_covered(&self.lock().db)
    }

    /// Missed ledgers that some live subscription needs, newest first.
    pub fn holes(&self) -> Result<Vec<Hole>> {
        let inner = self.lock();
        holes(&inner.db, &inner.rules)
    }

    /// Raised when a live ledger leaves a hole below it. Filling part of a hole does not raise it,
    /// so a source that keeps failing is not retried on every ledger.
    pub fn hole_signal(&self) -> Arc<Signal> {
        self.holes.clone()
    }

    /// The newest cursor, updated after each commit.
    pub fn watch(&self) -> watch::Receiver<i64> {
        self.newest_cursor.subscribe()
    }

    pub(crate) fn rules(&self) -> Arc<Rules> {
        self.lock().rules.clone()
    }

    /// Commits ledgers that were matched against `rules`. Returns the number of new events, or
    /// `None`, having done nothing, if the subscriptions are no longer those.
    pub(crate) fn commit(
        &self,
        rules: &Arc<Rules>,
        ledgers: &[Prepared],
        late: bool,
    ) -> Result<Option<usize>> {
        let mut inner = self.lock();
        if !Arc::ptr_eq(&inner.rules, rules) {
            return Ok(None);
        }
        let tx = inner.db.transaction()?;
        let had_holes = !holes(&tx, rules)?.is_empty();
        let mut new_events = 0;
        let mut new_hole = false;
        for ledger in ledgers {
            let gap = gap_below(&tx, rules, ledger.seq)?;
            if !cover(&tx, ledger)? {
                continue;
            }
            for m in &ledger.events {
                new_events += usize::from(insert_event(&tx, rules, m)?);
            }
            for u in &ledger.undecoded {
                insert_undecoded(&tx, u)?;
            }
            if let Some((first, last)) = gap.filter(|_| !late) {
                new_hole = true;
                let id = format!("system:gap:{first}-{last}");
                insert_system(&tx, rules, Kind::SystemGap, id, Some((first, last)))?;
            }
        }
        if had_holes && holes(&tx, rules)?.is_empty() {
            let newest = newest_covered(&tx)?.map_or(0, |n| n.seq);
            let id = format!("system:caught_up:{newest}");
            insert_system(&tx, rules, Kind::SystemCaughtUp, id, None)?;
        }
        tx.commit()?;
        self.publish_cursor(&inner.db)?;
        if new_hole {
            self.holes.notify();
        }
        Ok(Some(new_events))
    }

    /// Records `system.stalled` or `system.recovered` for those who subscribed to it.
    pub fn emit_system(&self, kind: Kind) -> Result<()> {
        ensure!(kind.is_system(), "{} is not a system event", kind.name());
        let mut inner = self.lock();
        let rules = inner.rules.clone();
        let tx = inner.db.transaction()?;
        let id = format!("{}:{}", kind.name().replace('.', ":"), unix_now());
        insert_system(&tx, &rules, kind, id, None)?;
        tx.commit()?;
        self.publish_cursor(&inner.db)
    }

    /// When the engine last had nothing to worry about: the newest covered ledger closed, or the
    /// first live subscription was made. Unix seconds, 0 if neither happened.
    pub(crate) fn last_progress(&self) -> Result<u64> {
        let db = &self.lock().db;
        let closed =
            newest_covered(db)?.map_or(0, |n| u64::from(n.close_time) + RIPPLE_EPOCH_OFFSET);
        let created: Option<i64> = db.query_row(
            "SELECT min(created_at) FROM subscriptions WHERE deleted_at IS NULL",
            [],
            |r| r.get(0),
        )?;
        Ok(closed.max(created.map_or(0, |t| t.max(0) as u64)))
    }

    /// Whether the last `system.stalled` still waits for its `system.recovered`.
    pub(crate) fn is_stalled(&self) -> Result<bool> {
        let last: Option<String> = self
            .lock()
            .db
            .query_row(
                "SELECT event_id FROM events
                 WHERE event_id GLOB 'system:stalled:*' OR event_id GLOB 'system:recovered:*'
                 ORDER BY id DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        Ok(last.is_some_and(|id| id.starts_with("system:stalled:")))
    }

    fn publish_cursor(&self, db: &Connection) -> Result<()> {
        let newest = newest_cursor(db)?;
        self.newest_cursor.send_if_modified(|c| {
            let changed = *c != newest;
            *c = newest;
            changed
        });
        Ok(())
    }

    // ---- undecodable transactions ----

    pub(crate) fn undecoded(&self) -> Result<Vec<Undecoded>> {
        let inner = self.lock();
        let sql = format!("SELECT {} FROM undecoded", Undecoded::COLUMNS);
        let mut query = inner.db.prepare(&sql)?;
        let rows = query.query_map([], Undecoded::from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Replaces an undecodable transaction with its events. `false`, having done nothing, if the
    /// subscriptions are no longer `rules`.
    pub(crate) fn resolve_undecoded(
        &self,
        rules: &Arc<Rules>,
        tx_hash: &str,
        events: &[Matched],
    ) -> Result<bool> {
        let mut inner = self.lock();
        if !Arc::ptr_eq(&inner.rules, rules) {
            return Ok(false);
        }
        let tx = inner.db.transaction()?;
        for m in events {
            insert_event(&tx, rules, m)?;
        }
        tx.execute("DELETE FROM undecoded WHERE tx_hash = ?1", [tx_hash])?;
        tx.commit()?;
        self.publish_cursor(&inner.db)?;
        Ok(true)
    }

    // ---- subscriptions ----

    pub fn has_live_subscriptions(&self) -> Result<bool> {
        Ok(!self.lock().rules.subs.is_empty())
    }

    /// The first ledger any live subscription needs.
    pub fn oldest_active(&self) -> Option<u32> {
        self.lock().rules.oldest_active()
    }

    /// Adds a subscription, active from the next ledger.
    pub fn create_subscription(&self, spec: Spec) -> Result<Created> {
        spec.clone().validate().map_err(Refused::Invalid)?;
        let id = format!("sub_{}", random_hex(8)?);
        let secret = match spec.webhook_url {
            Some(_) => Some(format!("whsec_{}", random_hex(32)?)),
            None => None,
        };
        let mut inner = self.lock();
        let tip = inner.tip.ok_or(Refused::NotReady)?;
        let covered = newest_covered(&inner.db)?.map_or(0, |n| n.seq);
        let active_from = tip.max(covered) + 1;
        let tx = inner.db.transaction()?;
        tx.execute(
            "INSERT INTO subscriptions (id, spec, secret, active_from, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                id,
                serde_json::to_string(&spec)?,
                secret,
                active_from,
                unix_now()
            ],
        )?;
        let rules = Arc::new(Rules::load(&tx)?);
        tx.commit()?;
        inner.rules = rules;
        Ok(Created {
            id,
            secret,
            active_from,
        })
    }

    pub fn list_subscriptions(&self) -> Result<Vec<Subscription>> {
        subscriptions(&self.lock().db, None)
    }

    pub fn get_subscription(&self, id: &str) -> Result<Subscription> {
        subscription(&self.lock().db, id)
    }

    /// Stops a subscription for good. Its past events stay on disk.
    pub fn delete_subscription(&self, id: &str) -> Result<()> {
        let mut inner = self.lock();
        let tx = inner.db.transaction()?;
        let deleted = tx.execute(
            "UPDATE subscriptions SET deleted_at = ?2, secret = NULL
             WHERE id = ?1 AND deleted_at IS NULL",
            params![id, unix_now()],
        )?;
        if deleted == 0 {
            return Err(Refused::NotFound.into());
        }
        let rules = Arc::new(Rules::load(&tx)?);
        tx.commit()?;
        inner.rules = rules;
        Ok(())
    }

    /// Deliveries after cursor `after`, oldest first.
    pub fn page(&self, id: &str, after: i64, limit: u32) -> Result<Vec<Delivery>> {
        let inner = self.lock();
        ensure_live(&inner.db, id)?;
        let mut query = inner.db.prepare_cached(
            "SELECT d.cursor, e.body FROM deliveries d JOIN events e ON e.id = d.event_row
             WHERE d.subscription_id = ?1 AND d.cursor > ?2 ORDER BY d.cursor LIMIT ?3",
        )?;
        let rows = query.query_map(params![id, after, limit], |r| {
            Ok((r.get(0)?, r.get::<_, String>(1)?))
        })?;
        rows.map(|row| {
            let (cursor, body) = row?;
            Ok(Delivery {
                cursor,
                subscription_id: id.to_owned(),
                event: serde_json::from_str(&body)?,
            })
        })
        .collect()
    }

    pub fn health(&self) -> Result<Health> {
        let inner = self.lock();
        let count = |sql: &str| -> Result<u64> { Ok(inner.db.query_row(sql, [], |r| r.get(0))?) };
        let deliveries = |state: &str| {
            count(&format!(
                "SELECT count(*) FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id
                 WHERE s.deleted_at IS NULL AND d.state = '{state}'"
            ))
        };
        let holes = holes(&inner.db, &inner.rules)?;
        Ok(Health {
            newest_covered: newest_covered(&inner.db)?,
            tip: inner.tip,
            tip_seen_at: inner.tip_seen_at,
            subscriptions: inner.rules.subs.len(),
            missing_ledgers: holes.iter().map(|h| u64::from(h.last - h.first + 1)).sum(),
            undecoded: count("SELECT count(*) FROM undecoded")?,
            pending: deliveries("pending")?,
            dead: deliveries("dead")?,
        })
    }

    // ---- webhooks ----

    /// The oldest pending delivery of every live subscription that is not backing off.
    pub fn due(&self, now: u64, limit: u32) -> Result<Vec<Due>> {
        let inner = self.lock();
        let mut query = inner.db.prepare_cached(
            // Finds one row per subscription by index, however long the backlog. CROSS JOIN keeps
            // SQLite from starting at the other end.
            "SELECT d.cursor, s.id, s.spec, s.secret, s.fail_count, e.body
             FROM subscriptions s
             CROSS JOIN deliveries d ON d.cursor = (
               SELECT cursor FROM deliveries WHERE subscription_id = s.id AND state = 'pending'
               ORDER BY cursor LIMIT 1)
             CROSS JOIN events e ON e.id = d.event_row
             WHERE s.deleted_at IS NULL AND s.next_attempt_at <= ?1
             ORDER BY d.cursor LIMIT ?2",
        )?;
        let rows = query.query_map(params![now as i64, limit], |r| {
            Ok((
                r.get(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get::<_, String>(5)?,
            ))
        })?;
        rows.map(|row| {
            let (cursor, id, spec, secret, fail_count, event) = row?;
            let spec: Spec = serde_json::from_str(&spec)?;
            let delivery = Delivery {
                cursor,
                subscription_id: id.clone(),
                event: serde_json::from_str(&event)?,
            };
            Ok(Due {
                cursor,
                subscription_id: id,
                url: spec.webhook_url.context("pending delivery without a URL")?,
                secret,
                body: serde_json::to_string(&delivery)?,
                fail_count,
            })
        })
        .collect()
    }

    pub fn mark_delivered(&self, cursor: i64) -> Result<()> {
        self.finish(cursor, "delivered", None)
    }

    /// Sets a delivery aside that the endpoint refused, so that the next ones can go out.
    pub fn mark_dead(&self, cursor: i64, error: &str) -> Result<()> {
        self.finish(cursor, "dead", Some(error))
    }

    /// The endpoint answered, so there is nothing to back off from.
    fn finish(&self, cursor: i64, state: &str, error: Option<&str>) -> Result<()> {
        let mut inner = self.lock();
        let tx = inner.db.transaction()?;
        tx.execute(
            "UPDATE deliveries SET state = ?2, last_error = ?3 WHERE cursor = ?1",
            params![cursor, state, error],
        )?;
        tx.execute(
            "UPDATE subscriptions SET fail_count = 0, next_attempt_at = 0, last_error = ?2
             WHERE id = (SELECT subscription_id FROM deliveries WHERE cursor = ?1)",
            params![cursor, error],
        )?;
        Ok(tx.commit()?)
    }

    /// Sends nothing to this subscription before `until`, Unix seconds.
    pub fn back_off(&self, id: &str, until: u64, error: &str) -> Result<()> {
        self.lock().db.execute(
            "UPDATE subscriptions SET fail_count = fail_count + 1, next_attempt_at = ?2,
               last_error = ?3 WHERE id = ?1",
            params![id, until as i64, error],
        )?;
        Ok(())
    }

    /// Queues a dead delivery again, or all of them. Returns how many.
    pub fn redeliver(&self, id: &str, cursor: Option<i64>) -> Result<u64> {
        let inner = self.lock();
        ensure_live(&inner.db, id)?;
        let n = inner.db.execute(
            "UPDATE deliveries SET state = 'pending', last_error = NULL
             WHERE subscription_id = ?1 AND state = 'dead' AND (?2 IS NULL OR cursor = ?2)",
            params![id, cursor],
        )?;
        Ok(n as u64)
    }

    // ---- coverage ----

    /// What was seen between two ledgers. By default, from the subscription's start to the newest
    /// covered ledger.
    pub fn coverage(&self, id: &str, from: Option<u32>, to: Option<u32>) -> Result<Coverage> {
        let inner = self.lock();
        let sub = subscription(&inner.db, id)?;
        let from = from.unwrap_or(sub.active_from);
        let newest = newest_covered(&inner.db)?.map_or(0, |n| n.seq);
        // With nothing covered yet, ask about the first ledger, which is then a gap.
        let to = to.unwrap_or(newest.max(from));
        if from > to {
            return Err(Refused::Invalid("from is after to".into()).into());
        }
        let not_watched = match from < sub.active_from {
            true => vec![[from, to.min(sub.active_from - 1)]],
            false => vec![],
        };
        let gaps = uncovered(&ranges(&inner.db)?, from.max(sub.active_from), to);
        let events = inner.db.query_row(
            "SELECT count(*) FROM deliveries d JOIN events e ON e.id = d.event_row
             WHERE d.subscription_id = ?1 AND e.ledger_seq BETWEEN ?2 AND ?3",
            params![id, from, to],
            |r| r.get(0),
        )?;
        let watched = Watched::new(account_ids(&sub.spec)?);
        let sql = format!(
            "SELECT {} FROM undecoded WHERE ledger_seq BETWEEN ?1 AND ?2 ORDER BY ledger_seq, tx_index",
            Undecoded::COLUMNS
        );
        let mut query = inner.db.prepare(&sql)?;
        let undecoded = query
            .query_map([from.max(sub.active_from), to], Undecoded::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .into_iter()
            .filter(|u| watched.mentions(&u.tx_blob) || watched.mentions(&u.meta_blob))
            .map(|u| u.tx_hash)
            .collect::<Vec<_>>();
        Ok(Coverage {
            from,
            to,
            complete: gaps.is_empty() && undecoded.is_empty() && not_watched.is_empty(),
            gaps,
            undecoded,
            not_watched,
            events,
        })
    }
}

// ---- covered ranges ----

struct Range {
    first: u32,
    last: u32,
    first_hash: String,
    last_hash: String,
}

fn ranges(db: &Connection) -> Result<Vec<Range>> {
    let mut query =
        db.prepare_cached("SELECT first, last, first_hash, last_hash FROM covered ORDER BY first")?;
    let rows = query.query_map([], |r| {
        Ok(Range {
            first: r.get(0)?,
            last: r.get(1)?,
            first_hash: r.get(2)?,
            last_hash: r.get(3)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The parts of `from..=to` that no range covers, oldest first.
fn uncovered(ranges: &[Range], from: u32, to: u32) -> Vec<[u32; 2]> {
    let mut gaps = Vec::new();
    let mut next = from;
    for r in ranges.iter().filter(|r| r.last >= from && r.first <= to) {
        if r.first > next {
            gaps.push([next, r.first - 1]);
        }
        next = r.last + 1;
    }
    if next <= to {
        gaps.push([next, to]);
    }
    gaps
}

fn holes(db: &Connection, rules: &Rules) -> Result<Vec<Hole>> {
    let ranges = ranges(db)?;
    let (Some(oldest), Some(top)) = (rules.oldest_active(), ranges.last()) else {
        return Ok(Vec::new());
    };
    let gaps = uncovered(&ranges, oldest, top.last);
    let holes = gaps.iter().rev().filter_map(|&[first, last]| {
        let above = ranges.iter().find(|r| r.first == last + 1)?;
        Some(Hole {
            first,
            last,
            anchor_hash: above.first_hash.clone(),
            below_hash: ranges
                .iter()
                .find(|r| r.last + 1 == first)
                .map(|r| r.last_hash.clone()),
        })
    });
    Ok(holes.collect())
}

/// The needed ledgers that would be left out if `seq` became the newest covered ledger.
fn gap_below(db: &Connection, rules: &Rules, seq: u32) -> Result<Option<(u32, u32)>> {
    let Some(oldest) = rules.oldest_active() else {
        return Ok(None);
    };
    let first = newest_covered(db)?.map_or(0, |n| n.seq + 1).max(oldest);
    Ok((first < seq).then(|| (first, seq - 1)))
}

fn newest_covered(db: &Connection) -> Result<Option<Newest>> {
    Ok(db
        .prepare_cached("SELECT last, last_close_time FROM covered ORDER BY first DESC LIMIT 1")?
        .query_row([], |r| {
            Ok(Newest {
                seq: r.get(0)?,
                close_time: r.get(1)?,
            })
        })
        .optional()?)
}

/// Adds a ledger to the covered ranges, joining those it touches. `false` if it already was.
fn cover(tx: &Transaction, l: &Prepared) -> Result<bool> {
    let covered = tx
        .prepare_cached("SELECT 1 FROM covered WHERE first <= ?1 AND last >= ?1")?
        .exists([l.seq])?;
    if covered {
        return Ok(false);
    }
    let start_of = |sql: &str| -> Result<Option<u32>> {
        let mut query = tx.prepare_cached(sql)?;
        Ok(query.query_row([l.seq], |r| r.get(0)).optional()?)
    };
    let below = start_of("SELECT first FROM covered WHERE last = ?1 - 1")?;
    let above = start_of("SELECT first FROM covered WHERE first = ?1 + 1")?;
    match (below, above) {
        (Some(below), Some(above)) => {
            tx.execute(
                "UPDATE covered SET (last, last_hash, last_close_time) =
                   (SELECT last, last_hash, last_close_time FROM covered WHERE first = ?2)
                 WHERE first = ?1",
                [below, above],
            )?;
            tx.execute("DELETE FROM covered WHERE first = ?1", [above])?;
        }
        (Some(below), None) => {
            tx.execute(
                "UPDATE covered SET last = ?2, last_hash = ?3, last_close_time = ?4
                 WHERE first = ?1",
                params![below, l.seq, l.hash, l.close_time],
            )?;
        }
        (None, Some(above)) => {
            tx.execute(
                "UPDATE covered SET first = ?2, first_hash = ?3 WHERE first = ?1",
                params![above, l.seq, l.hash],
            )?;
        }
        (None, None) => {
            tx.execute(
                "INSERT INTO covered VALUES (?1, ?1, ?2, ?2, ?3)",
                params![l.seq, l.hash, l.close_time],
            )?;
        }
    }
    Ok(true)
}

// ---- events ----

/// Stores an event and its deliveries. `false` if it was already there.
fn insert_event(tx: &Transaction, rules: &Rules, m: &Matched) -> Result<bool> {
    let seq = m.event.tx.as_ref().map(|t| t.ledger_index);
    let body = m.event.to_json().to_string();
    let new = tx
        .prepare_cached(
            "INSERT OR IGNORE INTO events (event_id, ledger_seq, body) VALUES (?1, ?2, ?3)",
        )?
        .execute(params![m.event.event_id, seq, body])?;
    for &i in &m.subs {
        let sub = &rules.subs[i];
        let state = if sub.webhook { "pending" } else { "stream" };
        tx.prepare_cached(
            "INSERT OR IGNORE INTO deliveries (subscription_id, event_row, state)
             SELECT ?1, id, ?2 FROM events WHERE event_id = ?3",
        )?
        .execute(params![sub.id, state, m.event.event_id])?;
    }
    Ok(new == 1)
}

fn insert_system(
    tx: &Transaction,
    rules: &Rules,
    kind: Kind,
    event_id: String,
    ledgers: Option<(u32, u32)>,
) -> Result<()> {
    let event = Event {
        event_id,
        kind,
        account: None,
        tx: None,
        late: false,
        details: Details::System {
            first: ledgers.map(|l| l.0),
            last: ledgers.map(|l| l.1),
        },
    };
    // A gap that ended before a subscription started is none of its business.
    let concerns = |s: &Sub| ledgers.is_none_or(|(_, last)| last >= s.active_from);
    let subs: Vec<usize> = (0..rules.subs.len())
        .filter(|&i| concerns(&rules.subs[i]) && rules.subs[i].rule.matches(&event))
        .collect();
    if !subs.is_empty() {
        insert_event(tx, rules, &Matched { event, subs })?;
    }
    Ok(())
}

fn insert_undecoded(tx: &Transaction, u: &Undecoded) -> Result<()> {
    let sql = format!(
        "INSERT OR REPLACE INTO undecoded ({}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        Undecoded::COLUMNS
    );
    tx.execute(
        &sql,
        params![
            u.tx_hash,
            u.ledger_seq,
            u.ledger_hash,
            u.close_time,
            u.tx_index,
            u.tx_blob,
            u.meta_blob,
            u.error
        ],
    )?;
    Ok(())
}

fn newest_cursor(db: &Connection) -> Result<i64> {
    let max: Option<i64> = db
        .prepare_cached("SELECT max(cursor) FROM deliveries")?
        .query_row([], |r| r.get(0))?;
    Ok(max.unwrap_or(0))
}

// ---- subscriptions ----

fn subscriptions(db: &Connection, id: Option<&str>) -> Result<Vec<Subscription>> {
    let count = |state: &str| {
        format!(
            "(SELECT count(*) FROM deliveries WHERE subscription_id = s.id AND state = '{state}')"
        )
    };
    let mut query = db.prepare_cached(&format!(
        "SELECT id, spec, active_from, created_at, last_error, {}, {} FROM subscriptions s
         WHERE deleted_at IS NULL AND (?1 IS NULL OR id = ?1) ORDER BY rowid",
        count("pending"),
        count("dead"),
    ))?;
    let rows = query.query_map([id], |r| {
        let spec = r.get::<_, String>(1)?;
        Ok((
            spec,
            r.get(0)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
        ))
    })?;
    rows.map(|row| {
        let (spec, id, active_from, created_at, last_error, pending, dead) = row?;
        Ok(Subscription {
            id,
            spec: serde_json::from_str(&spec)?,
            active_from,
            created_at,
            last_error,
            pending,
            dead,
        })
    })
    .collect()
}

fn subscription(db: &Connection, id: &str) -> Result<Subscription> {
    let found = subscriptions(db, Some(id))?.pop();
    found.ok_or_else(|| Refused::NotFound.into())
}

fn ensure_live(db: &Connection, id: &str) -> Result<()> {
    let live = db
        .prepare_cached("SELECT 1 FROM subscriptions WHERE id = ?1 AND deleted_at IS NULL")?
        .exists([id])?;
    if !live {
        return Err(Refused::NotFound.into());
    }
    Ok(())
}

pub(crate) fn random_hex(bytes: usize) -> Result<String> {
    let mut buf = vec![0; bytes];
    getrandom::fill(&mut buf).map_err(|e| anyhow::anyhow!("no random numbers: {e}"))?;
    Ok(hex::encode(buf))
}

fn unix_now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs() as i64)
}
