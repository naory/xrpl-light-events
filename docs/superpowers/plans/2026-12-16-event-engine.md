# XRPL Light Event Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One `xrpl-light-events` binary that follows a `challenger-light` node, matches every proven transaction against account subscriptions, and delivers events by webhook and stream, with honest coverage.

**Architecture:** Threads `follow` and `backfill` feed verified ledgers into one function, `apply_ledgers`, which drops unrelated transactions, then decodes, extracts, matches and commits in a single SQLite transaction. Only matched events and covered ranges are stored; a missed ledger is a hole between ranges. A `deliver` thread posts webhooks and an axum server exposes the API and stream. All of them share one `Store` (one connection behind a mutex).

**Tech Stack:** Rust 1.89, rusqlite (bundled), ureq 2, axum 0.8 + tokio, bigdecimal, hmac + sha2, clap 4, toml, and `xrpl-codec` / `xrpl-crypto` / `xrpl-shamap` from challenger.

**Spec:** `docs/superpowers/specs/2026-12-16-event-engine-design.md`

## Global Constraints

- Single crate, `xrpl-light-events`, with `src/lib.rs` and `src/main.rs`. Edition 2021, `rust-version = "1.89"`, `publish = false`.
- The three challenger crates come from `https://github.com/LJ-XRPL/challenger` at `rev = "9db6db8ab586ec62f6b39a1f6d4860c9d9c774c2"`, all at the same rev.
- Amounts are `BigDecimal` or strings. No `f32` or `f64` anywhere in amount handling. Output is plain decimal with no exponent and no trailing zeros.
- Incoming amounts come from `DeliveredAmount`, falling back to `Amount` only when it is absent.
- Never store a ledger, an unmatched event, or a row per missed ledger. Disk use depends only on matched events.
- Database writes happen only in `store.rs`. Never hold the store lock during network I/O.
- Never log or return a webhook secret (except in the create reply), the API token, or a watched account at `info` level or above.
- Tests make no network calls beyond loopback. Live checks are separate, manual steps.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` passing.
- "Port" means: copy from `~/Dev/xrpl-ingest` with its unit tests, change only imports and what the step names, and put `// Ported from xrpl-ingest <path>` at the top.

## Review Focus

1. **A fake deposit** (`Amount` 100 XRP, delivered 1174 drops). The event must say 1174. Pinned by `partial_payment_reports_delivered_not_amount` (Task 3).
2. **The laptop sleeps for hours.** Live events resume at once, the hole is visible, and filling starts immediately. Pinned by `jumps_to_the_tip_when_behind` (Task 7), `hole_is_visible_then_filled` and `a_new_hole_wakes_backfill` (Task 8).
3. **The node is pointed at another network** with an existing database. The engine must refuse, not record thousands of wrong ledgers. Pinned by `refuses_a_tip_far_below_the_database` (Task 7).
4. **A webhook endpoint is down for a day, or hangs.** Nothing is lost and other subscriptions keep flowing. Pinned by `outage_keeps_order_and_loses_nothing` and `slow_endpoint_does_not_starve_others` (Task 9).
5. **A new amendment adds a field the codec does not know.** Coverage says incomplete for the accounts involved, the rest of the ledger still produces events, and an upgrade repairs it. Pinned by `undecodable_tx_makes_coverage_incomplete_then_repairs` (Task 6).

## File structure

| File | Responsibility |
|---|---|
| `src/ledger.rs` | `LedgerRecord`, `TxRecord`, `GapRecord`, `Record` |
| `src/decode.rs` | Blobs to checked JSON (`DecodedTx`) |
| `src/node.rs` | Light node JSON-RPC client |
| `src/amount.rs` | Exact assets and amounts |
| `src/event.rs` | `Kind`, `Event`, `Details` |
| `src/extract/{mod,accounts,payment,balance,trustline,security}.rs` | One transaction to events, one file per kind |
| `src/rules.rs` | Subscription validation and matching |
| `src/schema.sql`, `src/store.rs` | Tables, and every read and write |
| `src/watched.rs` | The set of watched account IDs, and the raw-byte search |
| `src/apply.rs` | `apply_ledgers`: filter, decode, extract, match, commit |
| `src/follow.rs` | Live loop, jumping to the tip, stall detection |
| `src/{verify,source,backfill}.rs` | Header chain checks, history client, fill loop |
| `src/deliver.rs` | Webhook signing, backoff, sending |
| `src/http.rs` | API, stream, health, token check |
| `src/{config,stop,supervise,run,cli,scan}.rs`, `src/main.rs` | Wiring and commands |

Fixtures already in `tests/fixtures/`, all real mainnet data:

- `golden-txs.jsonl`: 13 transactions, one per line: `{"name","seq","ledger_hash","close_time","tx":{"index","hash","tx_blob","meta_blob"}}`
- `ledgers-109005196-7.jsonl`: two full ledgers (190 and 120 transactions) as `Record` lines
- `ledger_108985559.json` and `headers_108985559_108985560.json`: for the verifier

---

### Task 1: Crate, ledger types, decoding and node client

**Files:**
- Create: `Cargo.toml`, `.gitignore` (`/target`, `/data`), `src/lib.rs`, `src/main.rs`, `src/ledger.rs`, `src/decode.rs`, `src/node.rs`, `src/stop.rs`, `tests/common/mod.rs`
- Test: `tests/decode.rs`, plus ported unit tests

**Interfaces:**
- Produces:
  - `ledger::{LedgerRecord { seq: u32, hash: String, tx_root: String, close_time: u32, txs: Vec<TxRecord> }, TxRecord { index: u32, hash: String, tx_blob: String, meta_blob: String }, GapRecord { seq: u32, reason: String }, Record::{Ledger, Gap}}`
  - `decode::decode(&TxRecord) -> Result<DecodedTx, String>`; `DecodedTx { tx_type, result: String, account: Option<String>, fee_drops: Option<u64>, tx_json, meta_json: Value }`
  - `node::{trait Node, HttpNode, NodeError::{Transport, Rpc { code, message }, BadReply}}`; `Node::validated_tip(&mut self) -> Result<u32, NodeError>`; `Node::tx_set(&mut self, seq: u32) -> Result<LedgerRecord, NodeError>`
  - `stop::Stop` with `new`, `request`, `is_set`, `sleep(Duration) -> bool`, `on_signals`
  - `tests/common`: `golden(name: &str) -> (LedgerRecord, DecodedTx)`, a one-transaction ledger from `golden-txs.jsonl` with `tx_root` set to 64 zeros; `full_ledgers() -> Vec<LedgerRecord>`

- [ ] **Step 1: Run `git init`, then create the crate** with the dependencies from the header and Global Constraints. `ureq` needs features `json` and `tls`; `ctrlc` needs `termination`.
- [ ] **Step 2: Write the failing tests** in `tests/decode.rs`:

```rust
#[test]
fn decodes_every_golden_and_full_ledger_tx() {
    assert_eq!(common::golden("xrp_payment").1.tx_type, "Payment");
    assert_eq!(common::golden("tec_offer").1.result, "tecKILLED");
    let n: usize = common::full_ledgers().iter()
        .map(|l| l.txs.iter().map(|t| decode(t).unwrap()).count()).sum();
    assert_eq!(n, 310);
}

#[test]
fn rejects_a_blob_that_does_not_hash_to_its_id() {
    let (mut l, _) = common::golden("xrp_payment");
    l.txs[0].hash = "00".repeat(32);
    assert!(decode(&l.txs[0]).unwrap_err().contains("blob hashes to"));
}
```

- [ ] **Step 3: Run `cargo test`.** Expected: fails to compile, modules missing.
- [ ] **Step 4: Port the code:** the four record types from `crates/ingest-log/src/lib.rs` (no writer or reader), `crates/ingest-log/src/stop.rs`, `crates/xrpl-process/src/decode.rs` (without `result_class`), `crates/xrpl-fetch/src/node.rs`.
- [ ] **Step 5: Run `cargo test`.** Expected: PASS, including the ported tests.
- [ ] **Step 6: Commit** the crate, fixtures and `docs/`: `feat: crate, ledger types, decoding and node client`

---

### Task 2: Exact assets and amounts

**Files:** Create `src/amount.rs` (unit tests inside)

**Interfaces:**
- Produces:
  - `enum Asset { Xrp, Token { currency: String, issuer: String }, Mpt { id: String } }` (`Eq`, `Hash`, `Clone`)
  - `struct Amount { asset: Asset, value: BigDecimal }`; for XRP, `value` is drops
  - `Amount::from_xrpl(&Value) -> Option<Amount>`, `Amount::to_json(&self) -> Value`
  - `parse_asset(&Value) -> Result<Asset, String>` for user input
  - `normalize_currency(&str) -> Result<String, String>`, `plain(&BigDecimal) -> String`, `parse_decimal(&str) -> Option<BigDecimal>`

- [ ] **Step 1: Write the failing tests:**

```rust
#[test]
fn currency_codes_normalize_to_ledger_form() {
    let rlusd = "524C555344000000000000000000000000000000";
    assert_eq!(normalize_currency("RLUSD").unwrap(), rlusd);
    assert_eq!(normalize_currency(&rlusd.to_lowercase()).unwrap(), rlusd);
    assert_eq!(normalize_currency("USD").unwrap(), "USD");
    for bad in ["", "AB", "XRP", "THIS-CODE-IS-TOO-LONG"] {
        assert!(normalize_currency(bad).is_err(), "{bad}");
    }
}

#[test]
fn token_arithmetic_is_exact() {
    let d = parse_decimal("93.59688712158547").unwrap() - parse_decimal("0.0500000000007").unwrap();
    assert_eq!(plain(&d), "93.54688712158477");
}

#[test]
fn never_prints_an_exponent() {
    assert_eq!(plain(&parse_decimal("1000000000000000e-3").unwrap()), "1000000000000");
    let max = plain(&parse_decimal("9999999999999999e80").unwrap());
    assert_eq!(max.len(), 96);
    assert!(!max.to_lowercase().contains('e'));
}

#[test]
fn json_shapes() {
    assert_eq!(Amount::from_xrpl(&json!("800010")).unwrap().to_json(),
               json!({"currency":"XRP","drops":"800010"}));
    let mpt = json!({"mpt_issuance_id":"0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD","value":"95177701"});
    assert_eq!(Amount::from_xrpl(&mpt).unwrap().to_json(), mpt);
}
```

- [ ] **Step 2: Run `cargo test amount`.** Expected: fails to compile.
- [ ] **Step 3: Implement.** Three-character codes stay as they are; 4 to 20 printable ASCII characters become right-padded uppercase hex; 40 hex characters are uppercased. `XRP` is only valid through `parse_asset`, as `"XRP"` or `{"currency":"XRP"}`.
- [ ] **Step 4: Run `cargo test amount`.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat: exact assets and amounts`

---

### Task 3: Events, affected accounts and payments

**Files:**
- Create: `src/event.rs`, `src/extract/mod.rs`, `src/extract/accounts.rs`, `src/extract/payment.rs`
- Test: `tests/extract_payment.rs`

**Interfaces:**
- Consumes: `DecodedTx`, `Amount`, `common::golden`
- Produces:
  - `event::Kind`: the ten kinds in the spec, serialized by dotted name (`"payment.received"`); `Kind::is_system(self) -> bool`
  - `event::Details`, an enum: `AccountTx`, `Payment { amount: Option<Amount>, counterparty: String, destination_tag: Option<u32>, source_tag: Option<u32> }`, `Balance {..}`, `TrustLine {..}`, `Security {..}` (Task 4), `System { first: Option<u32>, last: Option<u32> }`. `Payment` serializes `counterparty` as `from` or `to`, depending on the kind.
  - `event::Draft { kind: Kind, account: String, details: Details }`
  - `event::Event`: the spec's common fields plus `details`; `Event::to_json(&self) -> Value`
  - `extract::extract(&DecodedTx) -> Vec<Draft>` for all accounts, in a fixed order; `extract::to_events(&LedgerRecord, &TxRecord, &DecodedTx, late: bool) -> Vec<Event>`, which assigns `event_id`
  - `extract::nodes(&DecodedTx)`, an iterator of `(node_kind: &str, entry_type: &str, body: &Value)`

- [ ] **Step 1: Write the failing tests.** `one(name, kind, account) -> Value` returns the only matching event's `details` as JSON and panics unless there is exactly one; `none(name, kind)` asserts there are none.

```rust
#[test]
fn partial_payment_reports_delivered_not_amount() {
    let d = one("partial_payment_attack", "payment.received", "rwKAAFPooqhj4fQQdcb8hxorPWTFrj4sKp");
    assert_eq!(d["amount"], json!({"currency":"XRP","drops":"1174"}));
    assert_eq!(d["destination_tag"], 11809094);
    assert_eq!(d["from"], "rEvGGNnTJ5FS2iPNBk8VjiiAtJgYYV4s8s");
}

#[test]
fn account_delete_is_a_tagged_deposit() {
    let d = one("account_delete_tagged", "payment.received", "rPNe7ShTn5h5Rgu9RXYvoYfVxBkqyADP9X");
    assert_eq!(d["amount"]["drops"], "800010");
    assert_eq!(d["destination_tag"], 80432);
}

#[test]
fn check_cash_pays_the_casher_from_the_check_owner() {
    let d = one("check_cash_iou", "payment.received", "rBi1QrVjwaNofisZAQnovoXdHkS73FG1tJ");
    assert_eq!(d["from"], "r9CaVb4X1JVQoi6Q8Gw5cznAMRFARJDWyN");
    assert_eq!(d["amount"]["value"], "0.583571");
}

#[test]
fn self_payments_and_failures_are_not_payments() {
    none("self_payment_batch_inner", "payment.received");
    none("self_payment_batch_inner", "payment.sent");
    none("tec_offer", "payment.sent");
}

#[test]
fn account_tx_covers_everyone_named() {
    assert_eq!(accounts("xrp_payment"),
        ["rMkwDPr8UFfDGsYW8hujMR5ucKKGBER2S1", "rynxJZRxM7W8YJMvzfUyJkWGVvDnA44fo"]);
    // rU5n… appears only as the counterparty in a trust line limit.
    assert_eq!(accounts("trustline_created"),
        ["rDW6enTTpKnLCiNoD9kDhUK3v28c3PYHAj", "rU5nUwkBUPx3MFPQSHmMnr9S9yg4g8cKLc"]);
    assert!(accounts("delegated_tx").contains(&"rJupjyxmqN65QB2eeZFAnKW9qeJvMv8A3s".to_string()));
    assert_eq!(accounts("tec_offer"), ["rhurES4L8PkHDww77T3X1insxJXyG3WJA1"]);
}

#[test]
fn event_ids_are_stable_and_unique() {
    let ids = |l: &LedgerRecord| -> Vec<String> { all_events(l).into_iter().map(|e| e.event_id).collect() };
    for l in common::full_ledgers() {
        let a = ids(&l);
        assert_eq!(a, ids(&l));
        assert_eq!(a.len(), a.iter().collect::<HashSet<_>>().len());
    }
}
```

- [ ] **Step 2: Run `cargo test --test extract_payment`.** Expected: fails to compile.
- [ ] **Step 3: Implement `accounts::affected(&DecodedTx) -> BTreeSet<String>`** (`accounts()` in the tests is the set of `account.tx` events): `Account`, `Delegate` and `Destination` of the transaction; then for each node's `FinalFields` or `NewFields`, every top-level string value that is a valid classic address (`AccountId::from_base58` in `xrpl-crypto`, or its equivalent), plus the `issuer` of `LowLimit`, `HighLimit`, `TakerPays` and `TakerGets`. Leave out the special accounts `rrrrrrrrrrrrrrrrrrrrrhoLvTp` and `rrrrrrrrrrrrrrrrrrrrBZbvji`.
  The issuer rule would add the RLUSD issuer to an offer event, which is intended; `tec_offer` touches no offer object, so its set has one account.
- [ ] **Step 4: Implement `payment::extract`** for `tes` results only. For `CheckCash` the receiver is `Account`, and the sender, `destination_tag` and `source_tag` come from the `DeletedNode` `Check`. `amount` is `DeliveredAmount`, else `Amount`, else null.
- [ ] **Step 5: Run `cargo test --test extract_payment`.** Expected: PASS.
- [ ] **Step 6: Commit:** `feat: events, affected accounts and payments`

---

### Task 4: Balance, trust line and security events

**Files:**
- Create: `src/extract/balance.rs`, `src/extract/trustline.rs`, `src/extract/security.rs`
- Modify: `src/event.rs`, `src/extract/mod.rs`
- Test: `tests/extract_state.rs`

**Interfaces:**
- Produces:
  - `Details::Balance { asset: BalanceAsset, previous: Option<BigDecimal>, final_: BigDecimal, change: Option<BigDecimal>, fee_drops: Option<u64>, fee_only: bool }` (`final_` serializes as `final`)
  - `enum BalanceAsset { Xrp, Token { currency: String, counterparty: String }, Mpt { id: String } }`, serialized as `"XRP"`, `{"currency","counterparty"}` or `{"mpt_issuance_id"}`
  - `Details::TrustLine { action: &'static str, currency: String, counterparty: String }`, with `action` one of `created`, `deleted`, `modified`
  - `Details::Security { change: &'static str }`, values from the spec

- [ ] **Step 1: Write the failing tests,** using the Task 3 helpers (move them to `tests/common`). `balance(name, account, asset)` picks one `balance.changed` by its asset JSON.

```rust
#[test]
fn fee_only_change_on_a_failed_tx() {
    let d = balance("tec_offer", "rhurES4L8PkHDww77T3X1insxJXyG3WJA1", json!("XRP"));
    assert_eq!((&d["previous"], &d["final"], &d["change"]),
               (&json!("46557494"), &json!("46557484"), &json!("-10")));
    assert_eq!((&d["fee_drops"], &d["fee_only"]), (&json!("10"), &json!(true)));
}

#[test]
fn the_delegate_pays_the_fee() {
    let d = balance("delegated_tx", "rJupjyxmqN65QB2eeZFAnKW9qeJvMv8A3s", json!("XRP"));
    assert_eq!((&d["change"], &d["fee_only"]), (&json!("-12"), &json!(true)));
    assert!(kinds_for("delegated_tx", "raRCBot4kAZks5SCq3VmnT9XKtpUbqfFpu")
        .iter().all(|k| k != "balance.changed"));
}

#[test]
fn token_change_is_exact_and_signed_per_side() {
    let cur = "524C555344000000000000000000000000000000";
    let (holder, issuer) = ("rDa1rMpo4VeWZJwZqVP7792aByrrqkxSFN", "rMxCKbEDwqr76QuheSUMdEGf4B9xJ8m5De");
    let h = balance("self_payment_batch_inner", holder, json!({"currency":cur,"counterparty":issuer}));
    assert_eq!(h["change"], "93.54688712158477");
    let i = balance("self_payment_batch_inner", issuer, json!({"currency":cur,"counterparty":holder}));
    assert_eq!(i["change"], "-93.54688712158477");
}

#[test]
fn mpt_balance() {
    let d = balance("mpt_payment_to_issuer", "rHu6YTJhAaxfHYAMtdp265PeQpXKohTcUp",
        json!({"mpt_issuance_id":"0627B6859931344A3871ED63805BBF07DECBF03F9C2698BD"}));
    assert_eq!(d["change"], "-95177701");
}

#[test]
fn trust_lines() {
    let d = one("trustline_created", "trustline.changed", "rU5nUwkBUPx3MFPQSHmMnr9S9yg4g8cKLc");
    assert_eq!(d, json!({"action":"created","currency":"XYZ","counterparty":"rDW6enTTpKnLCiNoD9kDhUK3v28c3PYHAj"}));
    let d = one("trustline_limit_removed", "trustline.changed", "rwG5huGCbXUGsB3NXJQ4A8tdny4rax5iEa");
    assert_eq!(d["action"], "modified");
    none("check_cash_iou", "trustline.changed"); // a balance change alone is not a trust line change
}

#[test]
fn security_changes() {
    for (name, account, change) in [
        ("set_regular_key_first", "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC", "regular_key_set"),
        ("disable_master", "raJaFDR3gxNPfhZHsGqHieZ63pVJ4hZsMC", "master_key_disabled"),
        ("signer_list_set", "rpeB9FTrvNsZqrzEepcn1Axty5k1HYdDGE", "signer_list_set"),
        ("account_delete_tagged", "rp7Dd4MW7zKmZGnWk6GbUVDbqGDfQPiFP2", "account_deleted"),
    ] {
        assert_eq!(one(name, "security.changed", account)["change"], change, "{name}");
    }
}
```

  Add `mpt_from_zero_has_unknown_previous`: a hand-built `DecodedTx` whose `MPToken` `ModifiedNode` has `FinalFields.MPTAmount` `"5"` and no `PreviousFields`. Expect `final` `"5"`, `previous` and `change` null.

- [ ] **Step 2: Run `cargo test --test extract_state`.** Expected: fails to compile.
- [ ] **Step 3: Implement `balance::extract`** from metadata, for any result:

| Entry | Balance | Created | Deleted |
|---|---|---|---|
| `AccountRoot` | `Balance` | previous is 0 | final from `FinalFields` |
| `RippleState` | `Balance` is the low account's view; negate it for the high account. Emit both sides. | previous is 0 | final from `FinalFields` |
| `MPToken` | `MPTAmount`, absent means 0 | previous is 0 | final is 0 if absent |

  - No previous balance in `PreviousFields` means unchanged: no event. The exception is an `MPToken` `ModifiedNode` with a non-zero final amount and empty or missing `PreviousFields`: unknown, as tested above.
  - A change of zero gives no event. A node without `FinalFields` or `NewFields` is skipped.
  - `fee_drops` is set on the XRP change of the fee payer: `Delegate` if present, else `Account`, when the fee is above 0. `fee_only` is `change == -fee_drops`.
- [ ] **Step 4: Implement `trustline::extract`:** one event per side of each created or deleted `RippleState`, and of each modified one whose `PreviousFields` has `LowLimit`, `HighLimit` or `Flags`.
- [ ] **Step 5: Implement `security::extract`** from the transaction alone (`tes` only, for `Account`). Do not use metadata diffs: they omit a first regular key.

| Transaction | Change |
|---|---|
| `SetRegularKey` with / without `RegularKey` | `regular_key_set` / `regular_key_removed` |
| `SignerListSet` with `SignerQuorum` above 0 / equal to 0 | `signer_list_set` / `signer_list_removed` |
| `AccountSet` with `SetFlag` 4 / `ClearFlag` 4 | `master_key_disabled` / `master_key_enabled` |
| `DelegateSet`, `DepositPreauth`, `AccountDelete` | `delegate_set`, `deposit_preauth_changed`, `account_deleted` |

- [ ] **Step 6: Run `cargo test`.** Expected: PASS.
- [ ] **Step 7: Commit:** `feat: balance, trust line and security events`

---

### Task 5: Subscriptions, matching and the offline `scan` command

**Files:**
- Create: `src/rules.rs`, `src/scan.rs`, `tests/rules.rs`
- Modify: `src/main.rs`

**Interfaces:**
- Produces:
  - `rules::Spec`: the spec's JSON fields, `#[serde(deny_unknown_fields)]`; `Spec::validate(self) -> Result<Rule, String>`
  - `rules::Rule::matches(&self, &Event) -> bool`
  - `scan::run(log: &Path, accounts: &[String], all: bool) -> anyhow::Result<()>`

- [ ] **Step 1: Write the failing tests:**

| Test | Asserts |
|---|---|
| `rejects_bad_specs` | `Err` for: no kinds; no accounts with a non-system kind; 1001 accounts; a bad address; an X-address; `min_amount` without `asset`; negative or non-numeric `min_amount`; `destination_tag` with kinds that include no payment; `asset` with `account.tx`; a `webhook_url` that is not http or https; an unknown field; an unknown kind |
| `accepts_system_only_without_accounts` | `kinds: ["system.gap"]`, `accounts: []` is `Ok` |
| `filters_by_tag` | tag 11809094 matches `partial_payment_attack`; tag 1 does not |
| `min_amount_uses_delivered` | XRP `min_amount` 1175 does not match `partial_payment_attack`; 1174 does |
| `asset_matches_friendly_code` | `{"currency":"RLUSD","issuer":"rMxC…8m5De"}` matches `check_cash_iou` as `payment.received`, and as `balance.changed` for the holder |
| `negative_changes_compare_by_size` | `balance.changed`, MPT asset, `min_amount` 95177701 matches `mpt_payment_to_issuer` |
| `unknown_change_always_matches` | a balance event with null `change` matches any `min_amount`: alert rather than miss |

- [ ] **Step 2: Run `cargo test --test rules`.** Expected: fails to compile.
- [ ] **Step 3: Implement `rules.rs`.** For `balance.changed`, a token asset matches when its issuer is the counterparty or the watched account. A payment whose `amount` is null also matches any `asset` and `min_amount`.
- [ ] **Step 4: Implement `scan`:** read a `Record` JSONL file line by line, print matching events as JSON lines for `--account` (repeatable). With `--all`, print only totals: ledgers, gaps, transactions, decode errors, events per kind, and security events per change.
- [ ] **Step 5: Run `cargo test`.** Expected: PASS.
- [ ] **Step 6: Check against real data** (read-only):

Run: `cargo run --release -- scan --all --log ~/Dev/xrpl-ingest/data/log/ledgers-0109000000.jsonl`

Expected: 4108 ledgers, 696 gaps, 426938 transactions, 0 decode errors; security: `regular_key_set` + `regular_key_removed` = 43, `signer_list_set` + `signer_list_removed` = 2, `master_key_disabled` = 10, `delegate_set` = 1, `account_deleted` = 103.

- [ ] **Step 7: Commit:** `feat: subscriptions, matching and offline scan`

---

### Task 6: Store, atomic apply and coverage

**Files:** Create `src/schema.sql`, `src/store.rs`, `src/watched.rs`, `src/apply.rs`, `tests/store.rs`

**Interfaces:**
- Produces:
  - `watched::Watched::new(accounts: impl IntoIterator<Item = AccountId>)`; `Watched::mentions(&self, blob: &[u8]) -> bool`, true if any 20-byte window is a watched ID
  - `Store::open(&Path) -> Result<Store>` (`Clone`, inner `Arc<Mutex<Connection>>`)
  - `apply::apply_ledgers(&Store, &[LedgerRecord], late: bool) -> Result<usize>`: consecutive ledgers in ascending order, one commit, returns new events; ledgers already covered are skipped
  - `apply::retry_undecoded(&Store) -> Result<usize>`, the number repaired
  - `Store::emit_system(&self, Kind) -> Result<()>` for `system.stalled` and `system.recovered`
  - `Store::newest_covered(&self) -> Result<Option<Newest>>`; `Newest { seq: u32, close_time: u32 }`
  - `Store::holes(&self) -> Result<Vec<Hole>>`, newest first, clipped to the oldest live `active_from`; `Hole { first: u32, last: u32, anchor_hash: String }`, where `anchor_hash` is the hash of ledger `last + 1`
  - `Store::{set_tip(u32), tip() -> Option<u32>}`, in memory only
  - `Store::has_live_subscriptions(&self) -> Result<bool>`
  - `Store::{create_subscription(&self, Spec) -> Result<Created>, list_subscriptions, get_subscription, delete_subscription}`; `Created { id: String, secret: Option<String>, active_from: u32 }`
  - `Store::coverage(&self, id: &str, from: Option<u32>, to: Option<u32>) -> Result<Coverage>`
  - `Store::page(&self, id: &str, after: i64, limit: u32) -> Result<Vec<Delivery>>`; `Delivery { cursor: i64, subscription_id: String, event: Value }`
  - `Store::watch(&self) -> tokio::sync::watch::Receiver<i64>`, the newest cursor, updated after each commit
  - `Store::hole_signal(&self) -> Arc<Signal>`; `Signal::wait(&self, Duration, &Stop) -> bool`, notified after any commit that leaves a hole

- [ ] **Step 1: Write `src/schema.sql`:**

```sql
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
```

- [ ] **Step 2: Write the failing tests:**

| Test | Asserts |
|---|---|
| `raw_search_never_misses_an_event` | for both full ledgers and all goldens: every account in every extracted event is found by `mentions` in that transaction's `tx_blob` or `meta_blob` |
| `unmatched_ledgers_leave_one_row` | 1000 consecutive ledgers with no match: one `covered` row, `events` empty |
| `apply_is_idempotent` | applying a ledger twice gives its events, then 0, with no extra deliveries |
| `nothing_commits_when_apply_fails` | after `DROP TABLE deliveries`, apply is `Err` and `covered` is unchanged |
| `ranges_merge` | 10, then 14, then 11 to 13: one row, 10 to 14, with the hashes of 10 and 14 |
| `one_event_two_subscriptions` | one `events` row, two deliveries |
| `active_from_is_after_the_tip` | `set_tip(10)`, create: `active_from` is 11, and a later fill of ledger 9 creates no delivery. With no tip set, create is `Err` |
| `nothing_matched_is_provable` | two covered ledgers, an account in neither: `complete` true, `events` 0 |
| `hole_makes_coverage_incomplete` | 10 and 14 covered: `gaps == [[11,13]]`, `complete` false |
| `ledgers_beyond_the_newest_are_gaps` | `to` beyond the newest covered ledger: that tail is in `gaps` |
| `range_before_active_is_not_watched` | `not_watched` lists the range, `complete` false |
| `gap_event_commits_with_the_ledger` | 10, then 14 live: exactly one `system.gap` with `first` 11 and `last` 13; re-applying 14 adds none |
| `caught_up_when_the_last_hole_closes` | two holes: `system.caught_up` only after the second is filled |
| `undecodable_tx_makes_coverage_incomplete_then_repairs` | append `FF` to one `tx_blob` that mentions a watched account: other transactions still give events and `undecoded` lists that hash. Restore the blob in the table, call `retry_undecoded`: returns 1, the events appear, `complete` true |
| `unrelated_undecodable_tx_is_ignored` | the same damage to a transaction that mentions no watched account: no row, `complete` true |

- [ ] **Step 3: Run `cargo test --test store`.** Expected: fails to compile.
- [ ] **Step 4: Implement.**
  - Pragmas: WAL, `synchronous=FULL`, `foreign_keys=ON`. Schema version in `PRAGMA user_version = 1`; a newer version is an error.
  - Filter, decode and extract before taking the lock, against a snapshot of the live rules. Under the lock, if the rules changed since the snapshot, start again.
  - Extending or joining ranges updates `covered` in the same transaction as the events. A live (`late: false`) ledger that starts a new range above an older one emits `system.gap`, if any of that hole is at or after the oldest live `active_from`.
  - `active_from` is `max(tip, newest covered) + 1`.
  - A delivery starts as `pending` if the subscription has a webhook, otherwise `stream`.
  - `id` is `sub_` + 16 random hex characters. `secret` is `whsec_` + 64, only with a webhook.
  - A deleted subscription keeps its rows and gets no new deliveries; its pending ones are not sent.
  - `event_id` is `system:gap:<first>-<last>`, `system:caught_up:<newest covered>`, or `system:<kind>:<unix seconds>` for the others.
  - `coverage.undecoded` lists the rows in range whose blobs mention one of that subscription's accounts.
- [ ] **Step 5: Run `cargo test`.** Expected: PASS.
- [ ] **Step 6: Commit:** `feat: store with atomic apply and coverage`

---

### Task 7: Live follower

**Files:** Create `src/follow.rs` (unit tests inside, with a scripted `FakeNode`)

**Interfaces:**
- Consumes: `Node`, `Store`, `apply_ledgers`
- Produces:
  - `Follower::new(node: N, store: Store, policy: Policy, sleep: S, now: C)`, with `S: FnMut(Duration) -> bool` and `C: Fn() -> u64` (Unix seconds)
  - `Follower::step(&mut self) -> Result<Step>`; `enum Step { Ledger(u32), Skipped(u32), Idle, Stopped }`
  - `follow::run(rpc: &str, store: &Store, stall_secs: u64, stop: &Stop) -> Result<()>`

- [ ] **Step 1: Port `crates/xrpl-fetch/src/fetch.rs` with its tests,** replacing `LogWriter` with `Store`: resume from the newest covered ledger + 1, write with `apply_ledgers`. Giving up on a ledger writes nothing and moves on, leaving a hole. Keep the retry values. Drop the metrics.
- [ ] **Step 2: Write the failing tests for what is new:**

| Test | Asserts |
|---|---|
| `downloads_nothing_without_subscriptions` | tip polled and `set_tip` called, no `tx_set` call |
| `starts_at_the_first_active_ledger` | empty store, subscription active from 101, tip 103: fetches 101, 102, 103 |
| `jumps_to_the_tip_when_behind` | newest covered 100, tip 5000: the first `tx_set` call is 5000, and the hole is 101 to 4999 |
| `small_lag_is_caught_up_in_order` | newest covered 100, tip 108: fetches 101 to 108, no hole |
| `refuses_a_tip_far_below_the_database` | newest covered 5000, tip 100: `Err` containing `wrong network`, nothing written |
| `tolerates_a_slightly_old_tip` | newest covered 5000, tip 4990: `Idle` |
| `stall_fires_once_then_recovers` | 61 s without a covered ledger: one `system.stalled`, not repeated at 120 s; the next ledger gives one `system.recovered` |
| `stalls_while_the_node_is_unreachable` | `Transport` errors past 60 s also give `system.stalled` |

- [ ] **Step 3: Run `cargo test follow`.** Expected: the new tests fail.
- [ ] **Step 4: Implement.** Jump when the next ledger is more than 8 below the tip. If `active_from` is above the newest covered ledger + 1, start at `active_from`, subject to the same jump. The network check fires when the tip is more than 1000 below the newest covered ledger. Check for a stall before every sleep, including retry sleeps, but not while there are no subscriptions.
- [ ] **Step 5: Run `cargo test follow`.** Expected: PASS.
- [ ] **Step 6: Commit:** `feat: live follower that stays at the tip`

---

### Task 8: Immediate, verified backfill

**Files:** Create `src/verify.rs`, `src/source.rs`, `src/backfill.rs`, `tests/backfill.rs`

**Interfaces:**
- Consumes: `Node`, `Store::{holes, hole_signal}`, `apply_ledgers`
- Produces:
  - Ported: `verify::{check_header, check_ledger, parse_hash, SourceLedger}`, `source::HttpSource`
  - `source::Source`: the ported trait with `ledger(&self, seq: u32, with_txs: bool)`, plus `Sync`, so requests can run in parallel
  - `backfill::pass(&Store, &mut dyn Node, Option<&dyn Source>, &Limits, &Stop) -> Result<Pass>`; `Limits { chunk: 20, parallel: 4 }`; `Pass { from_node: u64, from_source: u64, failed: Vec<((u32, u32), String)> }`
  - `backfill::run(rpc: &str, source_url: Option<&str>, &Store, &Stop) -> Result<()>`

- [ ] **Step 1: Port** `crates/xrpl-backfill/src/{verify,source}.rs` with their tests and fixtures. Replace the fixed 250 ms delay with a shared pause that is set only when the source answers `slowDown`, `tooBusy`, 429 or 5xx: 2 s, doubling to 60 s, cleared by a success.
- [ ] **Step 2: Write the failing tests** (a `FakeSource` as in `fill.rs`; ledger 108985559 is the hole, 108985560 the anchor):

| Test | Asserts |
|---|---|
| `hole_is_visible_then_filled` | a subscription to `account.tx` for an account in 108985559: coverage incomplete before the pass; after it, complete, the events have `late: true`, and one `system.caught_up` was sent |
| `a_new_hole_wakes_backfill` | `run` is waiting; applying a ledger that leaves a hole causes a request within 100 ms |
| `light_node_is_tried_first` | the node still holds the ledger: `from_node` 1, no source calls |
| `node_fills_without_a_source` | source `None`: holes the node holds are filled, the others stay, no error |
| `fills_newest_first_and_releases_early` | a 50-ledger hole: after the first 20 are applied, their events can already be paged |
| `at_most_four_requests_at_once` | the fake source counts concurrent calls: maximum 4, and above 1 |
| `slow_down_pauses_every_worker` | one `slowDown` reply: no request starts until the pause ends |
| `tampered_ledger_leaves_the_hole` | one metadata byte changed: `failed` has one entry, nothing at or below that ledger is applied |
| `skips_holes_older_than_every_subscription` | `active_from` above the hole: no calls |
| `stop_interrupts_between_requests` | a stop set during the pass returns within 1 s |

- [ ] **Step 3: Run `cargo test --test backfill`.** Expected: fails to compile.
- [ ] **Step 4: Implement `pass`:** take the newest hole and its top `chunk` ledgers. Try the node for each from the top down, stopping at the first `lgrNotFound`; `tooBusy` waits 1 s and retries. Get the rest from the source, up to `parallel` at a time by sequence number, then verify them one by one from the top down: the first `expected` hash is the `parent_hash` in the checked header of the ledger above. Apply each verified chunk in ascending order in one commit, then look up the holes again, so a fresh one is never stuck behind an old one.
- [ ] **Step 5: Implement `run`:** start with a pass, then wait on `hole_signal`. If a pass left failures, retry after 5 s, doubling to 5 minutes; a new hole always wakes it at once.
- [ ] **Step 6: Run `cargo test`.** Expected: PASS.
- [ ] **Step 7: Commit:** `feat: immediate verified backfill`

---

### Task 9: Webhook delivery

**Files:** Create `src/deliver.rs`, `tests/deliver.rs` (with a loopback test server). Modify `src/store.rs`.

**Interfaces:**
- Produces:
  - `deliver::sign(secret: &str, t: u64, body: &str) -> String`
  - `deliver::pass(&Store, now: u64, timeout: Duration) -> Result<usize>`, the number of attempts; `deliver::run(&Store, &Stop) -> Result<()>`
  - `Store::due(&self, now: u64, limit: u32) -> Result<Vec<Due>>`: the oldest pending delivery of each live subscription that is not backing off. `Due { cursor, subscription_id, url, secret, body }`
  - `Store::{mark_delivered(cursor), mark_dead(cursor, &str), back_off(subscription_id: &str, until: u64, &str)}`; `Store::redeliver(&self, id: &str, cursor: Option<i64>) -> Result<u64>`

- [ ] **Step 1: Write the failing tests:**

```rust
#[test]
fn signature_vector() {
    assert_eq!(sign("whsec_test", 1_700_000_000, r#"{"a":1}"#),
        "t=1700000000,v1=38877139021993b830af32feea6e18a8da83eb2f6e49ee50bd9e4cf4ca4d3789");
}
```

| Test | Asserts |
|---|---|
| `outage_keeps_order_and_loses_nothing` | 503 three times, then 200: cursors arrive ascending, all `delivered`, and no attempt is made before `next_attempt_at` |
| `backoff_doubles_to_an_hour` | 5, 10, 20, … capped at 3600 s, and reset by a success |
| `rejected_event_does_not_block_the_rest` | 400 for the first, 200 for the second: `dead`, `delivered` |
| `redirects_are_not_followed` | 302 gives `dead`, and the target gets no request |
| `slow_endpoint_does_not_starve_others` | A hangs until the timeout, B answers: B is delivered in the same pass |
| `redeliver_requeues_dead_only` | `None` requeues every dead delivery; delivered ones stay |
| `deleted_subscription_is_not_sent` | pending deliveries, then delete: no requests |
| `errors_do_not_leak_the_url` | the `last_error` for a refused connection contains neither the URL's path nor its query |

- [ ] **Step 2: Run `cargo test --test deliver`.** Expected: fails to compile.
- [ ] **Step 3: Implement.** Each pass takes up to 16 due deliveries, one per subscription, on scoped threads, and joins them. `run` loops at once while there is work, otherwise waits up to 1 s. Responses are classified as in the spec. Read at most 1 KB of a response body.
- [ ] **Step 4: Run `cargo test`.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat: signed webhook delivery with per-endpoint backoff`

---

### Task 10: HTTP API, stream and health

**Files:** Create `src/http.rs`, `tests/http.rs`

**Interfaces:**
- Consumes: the `Store` methods from Tasks 6 and 9
- Produces:
  - `http::router(AppState) -> axum::Router`; `AppState { store: Store, token: Arc<str>, stages: Stages, now: Arc<dyn Fn() -> u64 + Send + Sync> }`
  - `http::load_or_create_token(&Path) -> Result<String>`
  - `type Stages = Arc<Mutex<BTreeMap<&'static str, supervise::Status>>>`

| Route | Reply |
|---|---|
| `GET /healthz` | 200 or 503, fields as in the spec. No token needed. |
| `POST /v1/subscriptions` | 201 `{id, secret, active_from}`; 400 `{error}` with the validation message; 503 until the light node has been reached |
| `GET /v1/subscriptions`, `GET …/{id}` | the specs with `id`, `active_from`, `last_error` and pending and dead counts. Never `secret`. |
| `DELETE …/{id}` | 204 |
| `GET …/{id}/events?after=&limit=` | `{events: [{cursor, event}], next}`; limit 100 by default, at most 500 |
| `GET …/{id}/stream` | SSE, `id:` is the cursor, keep-alive every 15 s |
| `GET …/{id}/coverage?from=&to=` | `Coverage` |
| `POST …/{id}/redeliver` | body `{}` or `{"cursor":n}`; replies `{requeued}` |

- [ ] **Step 1: Write the failing tests:**

| Test | Asserts |
|---|---|
| `every_v1_route_needs_the_token` | 401 for each route with no token and with a wrong one |
| `secret_is_shown_only_once` | present in the 201; absent from the list, get and health bodies |
| `unknown_id_is_404` | for every `{id}` route |
| `bad_spec_is_400_with_a_reason` | the body names the problem |
| `stream_resumes_without_loss_or_repeat` | read 2 of 4 events, reconnect with `Last-Event-ID`: exactly the other 2, then one applied while connected |
| `stream_without_last_event_id_is_live_only` | earlier events are not replayed |
| `health_is_503_when_blind` | newest covered ledger closed 121 s ago: 503; 119 s: 200 |
| `health_is_idle_without_subscriptions` | no subscriptions and the node seen 10 s ago: 200 with `idle`; 121 s ago: 503 |
| `health_hides_accounts_and_urls` | the body contains neither |
| `token_file_is_private` | created with mode 0600, reused on the next start; an existing file readable by others is an error |

- [ ] **Step 2: Run `cargo test --test http`.** Expected: fails to compile.
- [ ] **Step 3: Implement.** Compare tokens in constant time. Subscribe to `Store::watch` before the first page is read, so no event falls between the two. Run store calls in `spawn_blocking`. `close_time` in ledgers is Ripple epoch; add 946684800. Request bodies are capped at 64 KB.
- [ ] **Step 4: Run `cargo test`.** Expected: PASS.
- [ ] **Step 5: Commit:** `feat: HTTP API, resumable stream and health`

---

### Task 11: Config, supervised `run` and CLI

**Files:** Create `src/config.rs`, `src/supervise.rs`, `src/run.rs`, `src/cli.rs`, `events.example.toml`, `tests/run.rs`. Modify `src/main.rs`.

**Interfaces:**
- Produces: `Config::load(&Path) -> Result<Config>`; `run::run(Config, Stop) -> Result<()>`; commands `run --config`, `sub add|list|rm`, `coverage <id>`, `tail <id>`, `scan`

- [ ] **Step 1: Write `events.example.toml`:**

```toml
rpc = "http://127.0.0.1:5005"          # challenger-light --rpc
listen = "127.0.0.1:5050"
data_dir = "data"                      # events.sqlite and api-token
stall_secs = 60
# Fills ledgers missed while the light node was off, starting at once. Every ledger is verified, and whole ledgers
# are requested, so the server cannot tell which accounts you watch. Remove to turn it off.
backfill_source = "https://s2.ripple.com:51234"
```

- [ ] **Step 2: Write the failing tests** (`tests/run.rs` starts the binary against a loopback fake node that serves the two full ledgers):

| Test | Asserts |
|---|---|
| `example_config_loads` | and equals the defaults, except that `backfill_source` defaults to none |
| `unknown_key_is_an_error` | a misspelt `backfil_source` fails and is named |
| `refuses_public_listen` | `0.0.0.0:5050` fails unless `allow_remote = true` |
| `second_instance_is_refused` | the same `data_dir` fails with `in use` |
| `end_to_end` | create a webhook subscription through the API, let the fake node advance: a correctly signed webhook arrives and coverage is complete |
| `kill_and_restart_loses_nothing` | SIGKILL between the two ledgers, restart: the union of events equals an uninterrupted run, by `event_id` |
| `clean_stop` | SIGTERM exits 0 within 15 s |

- [ ] **Step 3: Run `cargo test --test run`.** Expected: FAIL.
- [ ] **Step 4: Port `crates/xrpl-ingest/src/supervise.rs`** with its tests, and implement `run`: create `data_dir` with mode 0700, lock `data_dir/lock` with `File::try_lock`, call `retry_undecoded`, then start the stages `follow`, `backfill` (with or without a source), `deliver` and `http`. Warn at start if there is no `backfill_source`, or if `rpc` is not loopback. Log with `env_logger`, default `info`, showing the thread name.
- [ ] **Step 5: Implement the CLI** as a client of the HTTP API that reads the token from `data_dir`. `sub add` takes `--account` and `--kind` (both repeatable), `--tag`, `--asset XRP|CUR:rIssuer|<mpt id>`, `--min`, `--webhook` and `--name`. `tail` reconnects with the last cursor.
- [ ] **Step 6: Run `cargo test`.** Expected: PASS.
- [ ] **Step 7: Commit:** `feat: config, supervised run and CLI`

---

### Task 12: Documentation, deployment and live acceptance

**Files:** Create `README.md`, `docs/webhooks.md`, `deploy/systemd/xrpl-light-events.service`, `deploy/README.md`

- [ ] **Step 1: Write `README.md`:** what it does, quick start with `challenger-light`, the event kinds, the coverage statement and its limits, about 2 GB of traffic a day, what is stored on disk, and that running beside `xrpl-ingest` fetches each ledger twice.
- [ ] **Step 2: Write `docs/webhooks.md`:** payload, signature check in Python and Node (reject timestamps older than 5 minutes), deduplicate on `event_id`, order by ledger and index, `late` events. Run both samples against the Task 9 signature vector.
- [ ] **Step 3: Write the systemd unit,** modelled on `~/Dev/xrpl-ingest/deploy/systemd/xrpl-ingest.service`: `Requires=` and `After=challenger-light.service`, `StateDirectory=xrpl-light-events`, `UMask=0077`, `TimeoutStopSec=20`.
- [ ] **Step 4: Live test against the running node.** It shares the node with `xrpl-ingest`, so ask the user first. Subscribe to a busy account with `account.tx`, run for an hour, then check:
  - `coverage` is complete, and `tail` printed the same number of events as `coverage` reports.
  - For the same range, `scan --account` over the `xrpl-ingest` log finds the same `event_id`s.
  - The ingest log still reports a maximum lag of 0 to 2 ledgers.
  - `covered` has one row, and the database grew only with the number of events.
- [ ] **Step 5: Live gap test.** Stop the engine (not the node) for 20 minutes, then start it. Expected: live events at once, one `system.gap`, then `late` events, `system.caught_up` and complete coverage. Record how long the fill took and the rate, and correct the spec's estimate. Then repeat with the light node stopped too (ask first, `xrpl-ingest` uses it), which forces the fill to come from the public source.
- [ ] **Step 6: Record the results in `README.md`,** with the date and ledger range.
- [ ] **Step 7: Commit:** `docs: usage, webhooks, deployment and acceptance results`

---

## Order and checkpoints

Tasks run in order; 8, 9 and 10 depend on 6 but not on each other.

- **After Task 5:** extraction is proven on 426,938 real transactions, before any service code exists. Stop and review the event shapes here, because consumers will depend on them.
- **After Task 8:** the completeness promise and the fill speed are testable.
- **After Task 11:** usable end to end.
