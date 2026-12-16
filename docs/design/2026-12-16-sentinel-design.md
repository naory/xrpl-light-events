# Sentinel: wallet alerts from your own light node

Status: proposed, 2026-12-16.

## Why

Sentinel gives an ordinary holder a reason to keep a light node running: it tells them when someone
gains control of their wallet, when money moves, and when it can no longer see. It is the first
application of the [event engine](2026-12-16-event-engine-design.md).

**Goals**

1. Never lose an alert. It may arrive twice, or late, but it arrives.
2. Never be silent by accident. "I have stopped watching" is itself an alert.
3. Light: one small program, one small database, no public XRPL server.
4. The messaging services learn as little as possible.

**Not in this version:** WhatsApp, a web page, commands by chat, anything that signs or submits
transactions. Sentinel never asks for a wallet key.

**It has failed if** someone learns from another source that their key was changed while Sentinel was
said to be watching, or turns it off because it sends too much.

**Who it is for:** you first, with a settings file and a few commands. A setup page for other people can come
later.

## Approaches considered

1. **A separate program in this repo (chosen).** It outlives the engine, so it can report that the
   engine stopped. The messaging passwords stay out of the engine. One more program to run.
2. **Built into the engine.** One program, but if it crashes, the alert about it is lost too.
3. **A separate program in its own repo.** Same benefits, but two repos to keep in step while both
   change. Moving there later is easy.

## How it works

```
engine ──events──▶ read ──▶ alerts + outbox (SQLite) ──▶ one sender per channel ──▶ ntfy
       ──health──▶ check ─┘                                                    ├──▶ Telegram
                   daily summary ─┘                                            └──▶ email
```

- The repo becomes a Cargo workspace. The new crate is `sentinel/`, the program `xrpl-sentinel`. It
  uses the engine only through its HTTP API.
- **Reading.** It asks the engine for new events every 2 seconds (`GET …/events?after=<cursor>`). The
  alerts made from a page, their outbox rows and the new cursor are committed together, so a crash
  neither loses nor skips an event.
- **Subscriptions.** Sentinel creates and owns one engine subscription covering all wallets. When the
  wallet list changes it creates a new one, keeps reading the old one until the new one is active,
  then deletes the old one. Events seen in both are recognised by `event_id`.
- **Senders.** Each channel has its own thread and queue, so a slow one delays nobody else.

## What you are told

All events of one transaction become one alert per wallet.

| What happened | Level |
|---|---|
| Regular key, signer list, master key or delegate changed; account deleted | urgent |
| Money left: a payment sent, or a balance that fell in another way, such as a trade | urgent |
| Payment received, if at least `min_xrp` or any token | normal |
| New trust line; change to who may deposit | normal |
| Sentinel cannot see: engine unreachable, or no new ledger, for 5 minutes | urgent |
| Watching again, and whether anything was missed | same channels as the alert it follows |
| Ledgers still missing after an hour | urgent |
| A channel stopped working | urgent, through the others |

A fee alone is not an alert. Each level can be changed per wallet, or turned off.

```
🔴 Savings: a new key can now sign for this wallet
If this wasn't you, act now.
16:42 · details: xrpl-sentinel show 41

🟢 Shop: received 25 RLUSD
16:44 · #42

🟠 Not watching since 17:05
The event engine does not answer.
```

- Times are when it happened, in the computer's time zone. An alert that is more than 10 minutes late
  says so.
- `xrpl-sentinel show 41` prints addresses, the new key and the transaction hash. These are not in the
  message.
- Text chosen by strangers, such as memos, is never shown. A token is shown with its shortened issuer,
  unless you listed it under `tokens`, because anyone can issue a token called `RLUSD`.

## Reaching you

- **Urgent** goes to every channel in `urgent` at once, by default ntfy and Telegram. If none of
  them has accepted it after 2 minutes, it also goes to `backup`, by default email.
- **Normal** goes to the channels in `normal`, by default Telegram.
- **Daily summary** by email at 08:00: what happened per wallet, including payments too small for an
  alert, whether every ledger was seen, and whether each channel works. It is sent on quiet days too, so
  its absence means something.
- A channel you have not set up is skipped. Sentinel refuses to start if no channel can carry urgent
  alerts, and warns if only one can.
- **Flooding.** Anyone can send a wallet thousands of small payments to bury a real alert. Urgent
  alerts therefore go first, and when more than 5 normal ones are waiting for a channel they become one
  message ("38 payments received").
- **Limits.** At most one message a second per channel. If the service asks to wait, Sentinel waits that
  long. Failures are retried after 5 s, doubling to 10 min, until it works.
- **Refused for good** (a revoked token, a blocked bot): the channel is marked broken, the others
  say so once, and it is tried again every hour.

| Channel | Sent as | Set up with |
|---|---|---|
| ntfy | `POST` to your server or ntfy.sh; top priority if urgent | `setup ntfy` makes a long random topic, which acts as its password |
| Telegram | `sendMessage` from your own bot, plain text | `setup telegram` asks for the bot token, then shows a link with a one-time code, so that nobody else can attach their chat |
| Email | SMTP, only over TLS | `setup email` asks for server, user and app password |

Every channel implements one `send` function, which returns sent, retry (after how long) or refused.
WhatsApp can be added the same way.

## If the whole computer is off

Sentinel cannot report that. Optionally, set `heartbeat_url` to a monitoring service, such as
Healthchecks.io. Sentinel calls it every 5 minutes, only while it can see and at least one urgent
channel works. The service alerts you when the calls stop. It learns your IP address and nothing about your
wallets.

## Settings

`sentinel.toml` has no passwords in it:

```toml
engine = "http://127.0.0.1:5050"
engine_token = "data/api-token"        # made by the engine
data_dir = "sentinel-data"
show_amounts = true

urgent = ["ntfy", "telegram"]
normal = ["telegram"]
backup = ["email"]
daily = { channel = "email", at = "08:00" }
# heartbeat_url = "https://…"

[[wallet]]
name = "Savings"
address = "r…"

[[wallet]]
name = "Shop"
address = "r…"
min_xrp = "1"                          # smaller payments only appear in the summary
alerts = { sent = "normal" }           # levels: urgent, normal, off

[tokens]
RLUSD = "r…"                           # issuers you know
```

Passwords, the bot token and the ntfy topic are stored by `setup` in `sentinel-data/channels.json`.

Commands: `setup <channel>`, `test [channel]`, `run`, `status`, `show <n>`.

## Security and privacy

- `sentinel-data` has mode 0700 and its files 0600. Sentinel refuses to start if others can read them.
- Tokens, topics and passwords never appear in logs or errors. Telegram's token is part of its URL, so
  URLs are never logged.
- Messages contain the wallet's nickname, not its address. **This is not anonymity:** the ledger is
  public, so an amount and a time can be enough to find the wallet. Set `show_amounts = false`, or run your own ntfy server,
  if that matters.
- Telegram, the ntfy server and your mail provider can read the messages.
- Sentinel opens no port and accepts no commands.

## Testing

- Alerts: real transactions from the engine's fixtures, plus constructed ones for each row of the table.
- Channels: a local fake server for success, rate limits, refusals, timeouts and garbage.
- Reliability: kill it between every two steps and check that each alert is sent at least once; change
  the wallet list while events arrive; flood it with 10,000 payments around one key change.
- Live: one test message per channel, then real events from a wallet you choose, then stopping the
  engine for 6 minutes.

## Calls made here, to check

1. Money leaving a wallet is urgent by default. Set it to `normal` for a wallet you pay from often.
2. Amounts are shown by default.
3. Normal alerts go to Telegram only, so ntfy stays quiet unless it matters.
4. Sentinel asks for new events every 2 seconds rather than holding a stream open. It is simpler, and
   the delay is small next to the 6 to 9 seconds a ledger takes to arrive.
5. The database keeps alerts for 90 days. The engine keeps the events.
