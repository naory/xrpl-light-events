# xrpl-light-events

Watches XRPL accounts through your own [challenger](https://github.com/LJ-XRPL/challenger) light
node and tells you what happened to them, by webhook or stream.

- **Your node, your data.** Every ledger comes from a light node that verified it. No API key, and
  nobody learns which accounts you watch.
- **Amounts you can trust.** Payments report what was delivered, not the `Amount` field that fake
  deposits abuse.
- **Honest about silence.** `coverage` says whether every ledger was seen. If nothing happened, you
  can tell that apart from having missed it.
- **Light.** One binary and one SQLite file. Only events you subscribed to are stored.

## Quick start

You need Rust 1.89 or newer, and a running light node:

```sh
challenger-light --no-tui --network mainnet --rpc 127.0.0.1:5005
```

Then:

```sh
cargo install --path .
cp events.example.toml events.toml
xrpl-light-events run
```

In another terminal, from the same folder:

```sh
xrpl-light-events sub add --account rYourAccount --kind payment.received --kind security.changed
xrpl-light-events tail sub_…
```

Add `--webhook https://…` to have events POSTed to you instead; see [docs/webhooks.md](docs/webhooks.md).
`sub add --help` lists the filters: destination tag, asset and minimum amount.

## Events

| Kind | When |
|---|---|
| `account.tx` | Any transaction that names the account, including failed ones (`tec`) |
| `payment.received`, `payment.sent` | A payment, cashed check or account deletion moved value between two accounts |
| `balance.changed` | An XRP, token or MPT balance changed for any reason |
| `trustline.changed` | A trust line was created, deleted, or had a limit or flag changed |
| `security.changed` | The account changed who controls it: regular key, signer list, master key, delegate, or who may deposit to it (`DepositPreauth`); or it was deleted |
| `system.stalled`, `system.recovered` | No ledger arrived for a minute, and when they arrive again |
| `system.gap`, `system.caught_up` | Ledgers were missed, and when the last of them has been filled |

```json
{
  "event_id": "5C5BEF90…A9CF:payment.received:rwKAAF…:0",
  "kind": "payment.received",
  "account": "rwKAAF…",
  "ledger_index": 109006791,
  "ledger_hash": "6CD5E445…",
  "close_time": 1797344270,
  "tx_index": 7,
  "tx_hash": "5C5BEF90…",
  "tx_type": "Payment",
  "result": "tesSUCCESS",
  "late": false,
  "details": {
    "amount": {"currency": "XRP", "drops": "1174"},
    "from": "rEvGGN…",
    "destination_tag": 11809094,
    "source_tag": null
  }
}
```

That payment claimed to be for 100 XRP.

A filter must fit every kind in its subscription, so a subscription for payments with a tag cannot
also ask for `system.gap`. Make two.

## Coverage

```sh
xrpl-light-events coverage sub_…
```

`complete: true` with `events: 0` means nothing matched. Otherwise the reply says why not:

- `gaps`: ledgers that were not seen (yet)
- `undecoded`: transactions that name a watched account, but that this version cannot read. They are
  kept and tried again at each start, so updating the program fills them in.
- `not_watched`: ledgers from before the subscription

Without `--to`, it covers up to the newest ledger seen. Check `/healthz` as well to know that this is
recent. Coverage is a statement by your own node, not a proof for somebody else.

A subscription starts with the ledger after it was made. It does not look into the past.

## Missed ledgers

After a restart, live events come first. Whatever was missed is filled in right away, newest first,
and those events are marked `late`. Recent ledgers come from the light node, older ones from
`backfill_source`. That server is not trusted: each ledger must chain by hash to one your light node
verified. It sees that you ask for whole ledgers, not which accounts you care about. Requests are limited to
`backfill_rate` a second, so a long outage takes a while: at the default of 1, about a quarter of the
time you were away. Public servers cut off clients that ask for more than they allow.

## What it costs

- **Network:** about 2 GB a day between the light node and its peers, when there is at least one
  subscription. Without any, nothing is downloaded. If you also run `xrpl-ingest` on the same node,
  each ledger is fetched twice.
- **Disk:** about 1 KB per event. Events are kept until you delete the database.
- **CPU:** about 40,000 transactions a second on an Apple laptop; the network makes about 24.

## Tested on mainnet

On 2026-12-16, ledgers 109028000 to 109029335, next to a running `xrpl-ingest`, watching three of the
busiest accounts:

- All 74,743 events were the same as those `scan` finds in the separate `xrpl-ingest` log for the same
  ledgers. None were missing, extra, repeated or different.
- The engine was stopped for 20 minutes. After the restart, new ledgers arrived within 5 seconds, and
  the 312 missed ones were filled in 5 minutes 20 seconds: 203 from the light node and 109 from the
  public server, which never asked to slow down.
- The database grew by about 1 KB per event.

Not tested live: filling a gap with the light node itself stopped, so that everything has to come from
the public server.

## HTTP API

On `127.0.0.1:5050`. Everything but `/healthz` needs `Authorization: Bearer <token>`, with the token
from `data/api-token`.

| Route | |
|---|---|
| `POST /v1/subscriptions` | Subscribe. Replies with the `id`, and the webhook `secret`, which is not shown again |
| `GET /v1/subscriptions`, `GET …/{id}` | Read |
| `DELETE …/{id}` | Remove for good |
| `GET …/{id}/events?after=&limit=` | Page through events |
| `GET …/{id}/stream` | Server-sent events; resumes from `Last-Event-ID` |
| `GET …/{id}/coverage?from=&to=` | What was seen |
| `POST …/{id}/redeliver` | Send refused webhooks again: `{}` for all, `{"cursor": n}` for one |
| `GET /healthz` | 200 if the newest ledger closed less than 2 minutes ago, or if there are no subscriptions and the node answers. Otherwise 503 |

```json
{"name": "shop", "accounts": ["r…"], "kinds": ["payment.received"],
 "destination_tag": 42, "asset": {"currency": "RLUSD", "issuer": "r…"}, "min_amount": "10",
 "webhook_url": "https://shop.example/hook"}
```

`asset` is `"XRP"`, a currency with its issuer, or `{"mpt_issuance_id": "…"}`. For XRP, `min_amount`
is in drops.

One database belongs to one network. To switch between testnet and mainnet, use another `data_dir`.

## More

- [Webhooks](docs/webhooks.md)
- [Running it as a service](deploy/README.md)
- [Design](docs/superpowers/specs/2026-12-16-event-engine-design.md)

To look at events without a node, run `xrpl-light-events scan` over an `xrpl-ingest` log file.
