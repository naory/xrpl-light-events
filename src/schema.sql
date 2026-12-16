-- The network all of this came from. One row, set at first contact.
CREATE TABLE network (name TEXT NOT NULL);
-- One row per unbroken stretch. Missed ledgers are the holes between rows.
CREATE TABLE covered (
  first INTEGER PRIMARY KEY, last INTEGER NOT NULL CHECK (last >= first),
  first_hash TEXT NOT NULL, last_hash TEXT NOT NULL, last_close_time INTEGER NOT NULL);
-- Only transactions that mention a watched account.
CREATE TABLE undecoded (
  tx_hash TEXT PRIMARY KEY, ledger_seq INTEGER NOT NULL, ledger_hash TEXT NOT NULL,
  close_time INTEGER NOT NULL, tx_index INTEGER NOT NULL,
  tx_blob BLOB NOT NULL, meta_blob BLOB NOT NULL, error TEXT NOT NULL);
CREATE TABLE subscriptions (
  id TEXT PRIMARY KEY, spec TEXT NOT NULL, secret TEXT, active_from INTEGER NOT NULL,
  created_at INTEGER NOT NULL, deleted_at INTEGER,
  fail_count INTEGER NOT NULL DEFAULT 0, next_attempt_at INTEGER NOT NULL DEFAULT 0, last_error TEXT);
CREATE TABLE events (
  id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, ledger_seq INTEGER, body TEXT NOT NULL);
CREATE TABLE deliveries (
  cursor INTEGER PRIMARY KEY AUTOINCREMENT, subscription_id TEXT NOT NULL REFERENCES subscriptions(id),
  event_row INTEGER NOT NULL REFERENCES events(id),
  state TEXT NOT NULL CHECK (state IN ('stream','pending','delivered','dead')),
  last_error TEXT, UNIQUE (subscription_id, event_row));
CREATE INDEX deliveries_pending ON deliveries(subscription_id, cursor) WHERE state = 'pending';
CREATE INDEX deliveries_dead ON deliveries(subscription_id, cursor) WHERE state = 'dead';
