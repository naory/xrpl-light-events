# Webhooks

Each event is a `POST` with a JSON body:

```json
{"cursor": 17, "subscription_id": "sub_…", "event": {"event_id": "…", "kind": "payment.received", "…": "…"}}
```

Reply with any 2xx within 10 seconds. Do slow work afterwards.

## Check the signature

Anyone who finds your URL can post to it. The `X-XLE-Signature` header proves that a request came
from your engine:

```
X-XLE-Signature: t=1700000000,v1=38877139021993b8…
```

`v1` is the HMAC-SHA256 of `<t>.<raw body>` in hex, keyed with the whole `secret` you got when
subscribing, `whsec_` included. Use the body exactly as received, before parsing it. Reject old
timestamps, so that a captured request cannot be replayed.

Python:

```python
import hashlib, hmac, time

def verify(secret: str, header: str, body: bytes, now: float | None = None) -> bool:
    parts = dict(p.split("=", 1) for p in header.split(",") if "=" in p)
    t = parts.get("t", "")
    if not t.isdecimal() or abs((now or time.time()) - int(t)) > 300:
        return False
    expected = hmac.new(secret.encode(), t.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected.encode(), parts.get("v1", "").encode())
```

Node:

```js
const crypto = require("node:crypto");

function verify(secret, header, body, now = Date.now() / 1000) {
  const parts = Object.fromEntries(header.split(",").map((p) => p.split("=", 2)));
  if (!/^\d+$/.test(parts.t ?? "") || Math.abs(now - Number(parts.t)) > 300) return false;
  const expected = crypto.createHmac("sha256", secret).update(`${parts.t}.`).update(body).digest();
  const given = Buffer.from(parts.v1 ?? "", "hex");
  return given.length === expected.length && crypto.timingSafeEqual(given, expected);
}
```

## Expect repeats

Delivery is at least once: if your reply is lost, the event comes again. Remember the `event_id`s you
have handled and skip those. An `event_id` never changes.

## Expect late events

Events of one subscription arrive in `cursor` order, which is the order they were found in. After an
outage, live events come first and older ones follow with `"late": true`. To sort by when things
happened, use `ledger_index`, then `tx_index`.

## Before you credit a payment

- Use `details.amount`. It is what was delivered.
- Check the asset, including the issuer. Anyone can issue a token called `USD`.
- If `issuer` is your own address and you are not an issuer, the payment mixed tokens of several
  issuers you trust. An `asset` filter lets it through on the currency alone. Subscribe to
  `balance.changed` as well to see each part.
- `amount` can be `null`, if the ledger does not say what was delivered. Such events pass every amount
  and asset filter, so handle them by hand.

## When your endpoint fails

| Reply | What happens |
|---|---|
| 2xx | Delivered |
| No connection, 408, 429, 5xx | The same event is tried again after 5 s, doubling up to 1 hour, for as long as it takes. Later ones wait, so order is kept |
| Anything else, including redirects | The event is set aside as `dead`, and the next one is sent |

`GET /v1/subscriptions/{id}` shows `pending`, `dead` and `last_error`. To send dead events again:

```sh
curl -X POST http://127.0.0.1:5050/v1/subscriptions/sub_…/redeliver \
  -H "Authorization: Bearer $(cat data/api-token)" -d '{}'
```
