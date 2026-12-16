# xrpl-light-events: design

Status: **approved 2026-12-16.** Revised 2026-12-16: store matched
events only, and backfill immediately.

## Why

Running a `challenger-light` node mostly rewards altruism today. This engine gives its owner a
direct benefit: "tell me when something happens to my accounts", from their own node, with two
properties a public RPC server cannot offer.

- **Completeness.** Every ledger is read in full and proven against its header, so the engine
  can say "nothing matched between ledgers A and B", and can say when it does *not* know.
- **Privacy.** Whole ledgers are fetched and matched locally. Peers and backfill servers never
  learn which accounts are watched.

The first users are programs: a wallet watchdog (Sentinel), a checkout, a data pipeline. Each
is a later project built on this engine's webhooks and stream.

## Goals

1. Follow a light node and turn each ledger into events for watched accounts.
2. Survive restarts, sleep and outages without silently losing an event.
3. Deliver by signed webhook and by a resumable event stream.
4. Report coverage honestly: covered, missed, or undecodable.
5. Stay light. Only matched events are stored. Ledgers, unrelated transactions and missed ledgers
   are never stored, and with no subscriptions nothing is downloaded.
6. Fill missed ledgers as soon as possible, starting the moment a hole appears.

## Non-goals for v1

- A UI, chat or phone notifications, invoices. Those are consumers of this engine.
- Holding keys, signing or submitting transactions.
- Unvalidated ("pending") transactions.
- Transferable proofs. Coverage is a statement by your own node, not a certificate for others.
- Pausing or editing a subscription. Both would make "nothing matched" ambiguous. Delete and
  create instead.
- Pruning events. It would make coverage counts wrong; it needs its own design.
- Browser clients. `EventSource` cannot send the required `Authorization` header.

**Anti-goal:** an engine that looks healthy while blind. Any hole must be visible in coverage,
in `/healthz`, and as an event.

## What the real data says

Measured on 2026-12-16 from the local `xrpl-ingest` log (mainnet from ledger 109005196). Decode
figures cover 704,230 transactions from two of its three segments.

| Finding | Consequence |
|---|---|
| 13% of ledgers (2,336 of 17,961) were gaps, in 16 runs, 13 of them longer than 50 ledgers | They look like outages, not random drops. Backfill is a core part, not an extra. |
| A transaction claimed 100 XRP and delivered 0.001174 XRP to a tagged account (`109006791#7`) | Amounts must come from `DeliveredAmount`. This is the most important test. |
| 56 of 61 `SetRegularKey` changes had no previous key in the metadata | Metadata omits fields that did not exist before. Security events are derived from the transaction, not the diff. |
| 57 of 601 `CheckCash` had no `DeliveredAmount` | Fall back to `Amount`. |
| `AccountDelete` can pay a destination with a tag | It counts as a payment received. |
| 18% of payments were to self (currency conversion) | Not `payment.*`; they show as `balance.changed`. |
| Some transactions have a `Delegate` who pays the fee | Fee attribution uses `Delegate` when present. |
| No decode errors; about 30,000 tx/s on one thread, against about 24 tx/s arriving | One thread is enough. JSON decoding is fine. |
| The log grows about 4 GB a day as hex, so about 2 GB of raw data | That is network traffic, not disk: ledgers are matched in memory and dropped. Suits an always-on machine, not a phone. |

## Approaches considered

1. **Standalone process following the node's `tx_set` RPC (proposed).** Works with any
   `challenger-light`, needs nothing else. Run beside `xrpl-ingest`, each ledger is fetched
   twice (the node allows two `tx_set` walks at once).
2. **Read the `xrpl-ingest` log.** No double fetch, but every user would have to run the whole
   ingest pipeline, and ledgers it backfills never reach its log, so gaps would stay gaps.
3. **Build it into `challenger-light`.** One binary, but that program belongs to upstream and
   deliberately has no database. It also conflicts with the decision to keep the two separate.

## Architecture

One Rust binary, one SQLite file, next to a separate `challenger-light` process.

```
challenger-light ──tx_set──▶ follow ──┐
                                      ├─▶ apply: decode ▶ extract ▶ match ▶ one SQLite commit
full-history server ─verified─▶ backfill ┘                                  │
                                                     ┌──────────────────────┴───────┐
                                                  deliver ▶ webhooks     http ▶ API + stream
```

- `follow`, `backfill` and `deliver` are threads, restarted with backoff if they fail. `http`
  runs on tokio.
- Before decoding, each transaction's raw bytes are searched for the 20-byte IDs of the watched
  accounts. Transactions that mention none of them are dropped undecoded.
- All database access goes through one `Store` holding one connection behind a mutex. That rules
  out the "database is locked" failures `xrpl-ingest` documents.
- `apply` is the only way ledgers are accounted for. The covered range, the matched events and
  their deliveries commit together, so a crash leaves all or none.

### What is on disk

| Stored | Size |
|---|---|
| Matched events and their delivery state | about 1 KB per event (estimate) |
| Subscriptions | one row each |
| Covered ranges: first and last ledger, their hashes, last close time | one row per unbroken stretch, so usually one |
| Undecodable transactions that mention a watched account | normally none |

A missed ledger has no row. It is simply a hole between two covered ranges, and it disappears when
backfill joins them.

## Events

Every event has: `event_id`, `kind`, `account`, `ledger_index`, `ledger_hash`, `close_time`
(Unix seconds), `tx_index`, `tx_hash`, `tx_type`, `result`, `late` (true if backfilled) and
`details`. `event_id` is `<tx_hash>:<kind>:<account>:<n>`, where `n` counts from 0 within that
transaction, kind and account. It is stable across reprocessing.

| Kind | When | `details` |
|---|---|---|
| `account.tx` | Any transaction, including `tec`, that names the account: sender, `Delegate`, `Destination`, or any affected object | `{}` |
| `payment.received` | `tes` `Payment`, `AccountDelete` or `CheckCash` that delivers to the account from someone else | `amount`, `from`, `destination_tag`, `source_tag` |
| `payment.sent` | The other side of the same | `amount`, `to`, `destination_tag`, `source_tag` |
| `balance.changed` | XRP, token or MPT balance changed, for any reason | `asset`, `previous`, `final`, `change`, `fee_drops`, `fee_only` |
| `trustline.changed` | A trust line was created, deleted, or had a limit or flag changed | `action`, `currency`, `counterparty` |
| `security.changed` | `tes` transaction by the account that changes who controls it | `change`, and what was set |

`security.changed` values: `regular_key_set`, `regular_key_removed`, `signer_list_set`,
`signer_list_removed`, `master_key_disabled`, `master_key_enabled`, `delegate_set`,
`deposit_preauth_changed`, `account_deleted`. `regular_key_set` adds `regular_key`; `signer_list_set` adds
`quorum` and `signers` (`account`, `weight`); `delegate_set` adds `delegate` and `permissions`, the
ledger's numeric codes, where an empty list means the delegation was removed.

System kinds have no transaction or account and must be subscribed to by name:
`system.stalled` (no ledger covered for 60 s), `system.recovered`, `system.gap` (with `first` and
`last`) and `system.caught_up` (no holes remain).

**Amounts.** XRP is `{"currency":"XRP","drops":"800010"}`. Tokens are
`{"currency","issuer","value"}`, MPTs `{"mpt_issuance_id","value"}`. Values are exact decimal
strings, never floats and never exponent notation. `balance.changed` for a token names the
`counterparty` instead of an issuer and is signed from the watched account's point of view.

**Issuer.** A payer can name the recipient as issuer, meaning any issuer the recipient trusts. The event
names the real one, from the recipient's trust lines. If there were several, it keeps the recipient, and
asset filters go by currency alone.

**Known limit.** When an MPT balance goes from zero to something, the metadata has no previous
value. The event is still sent, with `previous` and `change` set to null.

## Subscriptions

```json
{"name":"shop","accounts":["r..."],"kinds":["payment.received"],
 "destination_tag":42,"asset":{"currency":"RLUSD","issuer":"r..."},"min_amount":"10",
 "webhook_url":"https://shop.example/hook"}
```

- `accounts` (1 to 1000) and `kinds` (at least 1) are required. `accounts` may be empty only if
  every kind is a system kind.
- `destination_tag` applies to payments only. `asset` and `min_amount` apply to payments and
  balance changes. `min_amount` needs `asset`, is in drops for XRP, and compares the absolute
  value. A filter on a kind it cannot apply to is rejected at creation, not ignored.
- Unknown fields are rejected.
- A subscription is active from the ledger after the newest one known when it was created. Until
  the engine has reached the light node once, creating one is refused with 503.

## Coverage

`GET /v1/subscriptions/{id}/coverage?from=&to=` returns `complete`, `gaps`, `undecoded`,
`not_watched` and `events`. `complete` is true only if every ledger in the range is covered,
every transaction mentioning its accounts was decoded, and the subscription was active throughout. `complete: true`
with `events: 0` means nothing matched.

A transaction that mentions a watched account but cannot be decoded (a new amendment, say) is
stored raw, makes coverage incomplete for the subscriptions watching that account, and is retried at
each start, so a codec upgrade repairs the history. Undecodable transactions that mention no watched
account cannot match and are ignored.

## Gaps and backfill

- **Live first.** If the engine is more than 8 ledgers behind, it jumps straight to the tip. The
  ledgers it jumped over become a hole, and live events are never held up.
- **Filled at once.** Covering the ledger above a hole wakes backfill immediately. There is no
  schedule to wait for.
- **Light node first.** The node keeps about 256 ledgers (about 15 minutes), so short holes are
  filled from it without any public server. It cannot serve ledgers it did not watch; those come
  from `backfill_source`.
- **At a fixed rate.** At most `backfill_rate` requests a second go to the source, 1 by default, so as
  not to run into a public server's limit. Up to 4 can be open at a time. If it still says to slow
  down, all of them wait. At 1 a second, an hour offline takes about 15 minutes.
- Without `backfill_source` the engine warns at start, and holes the node cannot fill stay open.
  The sample config sets `https://s2.ripple.com:51234`.
- The source is not trusted. Each ledger must hash into the `parent_hash` chain below a ledger
  the light node verified, and its rebuilt transaction tree must match its header.
- Only holes at or after the oldest live subscription's start are filled, newest first, and their
  events are released every 20 ledgers.
- Backfilled events are marked `late` and arrive after newer ones. Consumers order by
  `ledger_index` and `tx_index`, not by arrival.

- A database belongs to the network it first saw, taken from the node's `server_info`. The engine
  refuses a node on any other one.

## Delivery

- **At least once.** Consumers deduplicate on `event_id`. Each subscription has an increasing
  `cursor`.
- **Webhook:** `POST` with `{"cursor","subscription_id","event"}`, a 10 s timeout, no redirects.
  `X-XLE-Signature: t=<unix>,v1=<hex HMAC-SHA256 of "<t>.<body>">`, keyed by the subscription
  secret, which is shown once at creation.
- 2xx is delivered. Connection errors, 408, 429 and 5xx back off that subscription from 5 s,
  doubling to 1 h, for as long as it takes, in order. Any other status marks that one delivery
  `dead` and moves on. Dead deliveries can be requeued.
- Each subscription has its own event in flight, so a slow endpoint delays nobody else.
- **Stream:** server-sent events, resumable with `Last-Event-ID`.

## API and security

All routes except `/healthz` need `Authorization: Bearer <token>`. The token is created at first
start in a file with mode 0600. Without it, any web page could reach the loopback port through
DNS rebinding and read the watch list. The server refuses a non-loopback `listen` unless
`allow_remote = true`.

`/healthz` is 200 only if the newest covered ledger closed within 120 s; otherwise 503. With no
subscriptions it is 200 with status `idle` while the light node answers. It also
shows stage states, missing ledgers, undecoded transactions, and pending and dead deliveries. It does
not show accounts or URLs.

## Deployment

Two processes, with systemd units. No Docker. Secrets and the watch list are in `data/`, created
with mode 0700.

## Calls made here, to check

1. Standalone, not a reader of the `xrpl-ingest` log.
2. About 450 lines (node client, ledger types, verifier, history client, stop, supervisor) are
   copied from `xrpl-ingest` rather than shared. Its useful modules are private or tied to its
   database. Sharing can come later if both keep changing.
3. Live events first, backfilled events late, rather than strict ledger order.
4. Backfill is on in the sample config. It contacts a public server but reveals no accounts.
5. Matched events are kept after delivery, so a consumer can replay them. They are the only data
   that grows.
