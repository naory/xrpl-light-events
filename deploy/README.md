# Running it as a service

Two programs, each with its own systemd unit: `challenger-light`, the light node, and
`xrpl-light-events`. If you run `xrpl-ingest`, you already have the first one; its unit is
`deploy/systemd/challenger-light.service` there. Both engines can share the node.

```sh
sudo useradd --system --home-dir /var/lib/xrpl-light-events --shell /usr/sbin/nologin xrpl  # if it does not exist
cargo build --release
sudo install -m 755 target/release/xrpl-light-events /usr/local/bin/
sudo install -m 644 events.example.toml /etc/xrpl-light-events.toml
sudo install -m 644 deploy/systemd/xrpl-light-events.service /etc/systemd/system/
```

In `/etc/xrpl-light-events.toml`, set the data folder:

```toml
data_dir = "/var/lib/xrpl-light-events"
```

Then:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now xrpl-light-events
curl -s http://127.0.0.1:5050/healthz
```

The data folder holds the list of accounts you watch, the webhook secrets and the API token, so only
the `xrpl` user can read it. Run commands as that user:

```sh
sudo -u xrpl xrpl-light-events --config /etc/xrpl-light-events.toml sub list
```

## Watching the watcher

Point an uptime check at `/healthz`. It answers 503 when the newest ledger is more than 2 minutes
old. A webhook subscribed to `system.stalled` covers trouble with the light node, but cannot tell you
that this program or the machine is down.

## Backup and updates

Stop the service before copying `events.sqlite`. Updating is replacing the binary and restarting;
ledgers closed in the meantime are filled in.
