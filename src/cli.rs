//! The command line. Everything but `run` and `scan` is a client of the HTTP API.

use std::io::{self, BufRead, BufReader, ErrorKind, Write};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use serde_json::{json, Map, Value};

use crate::config::Config;
use crate::run::{self, read_token};
use crate::scan;
use crate::source::describe;
use crate::stop::Stop;

#[derive(Parser)]
#[command(version, about)]
pub struct Cli {
    /// Configuration file.
    #[arg(long, global = true, default_value = "events.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Follow the light node, deliver events and serve the API.
    Run,
    /// Add, list or remove subscriptions.
    #[command(subcommand)]
    Sub(Sub),
    /// Say which ledgers were seen for a subscription.
    Coverage {
        id: String,
        /// First ledger. By default, the first one the subscription was active for.
        #[arg(long)]
        from: Option<u32>,
        /// Last ledger. By default, the newest one seen.
        #[arg(long)]
        to: Option<u32>,
    },
    /// Print events as they happen, one JSON object per line.
    Tail {
        id: String,
        /// Start after this cursor; 0 for everything so far. By default, only new events.
        #[arg(long)]
        after: Option<i64>,
    },
    /// Print the events in an xrpl-ingest log file. Needs no node and stores nothing.
    Scan {
        /// A `ledgers-*.jsonl` file.
        #[arg(long)]
        log: PathBuf,
        /// Account to print events for. Repeatable.
        #[arg(long = "account")]
        accounts: Vec<String>,
        /// Print only totals, for every account.
        #[arg(long, conflicts_with = "accounts")]
        all: bool,
    },
}

#[derive(Subcommand)]
enum Sub {
    /// Subscribe from the next ledger on. Prints the id, and the secret if there is a webhook.
    Add(Add),
    /// List live subscriptions.
    List,
    /// Remove a subscription for good.
    Rm { id: String },
}

#[derive(Args)]
struct Add {
    /// Account to watch. Repeatable.
    #[arg(long = "account")]
    accounts: Vec<String>,
    /// Event kind, such as `payment.received`. Repeatable.
    #[arg(long = "kind", required = true)]
    kinds: Vec<String>,
    /// Only payments with this destination tag.
    #[arg(long)]
    tag: Option<u32>,
    /// Only this asset: XRP, CURRENCY:rIssuer, or an MPT issuance id.
    #[arg(long)]
    asset: Option<String>,
    /// Only amounts of at least this much. In drops for XRP.
    #[arg(long)]
    min: Option<String>,
    /// Where to POST events.
    #[arg(long)]
    webhook: Option<String>,
    /// A name to recognise it by.
    #[arg(long)]
    name: Option<String>,
}

impl Add {
    fn spec(self) -> Value {
        let mut spec = Map::new();
        spec.insert("accounts".into(), json!(self.accounts));
        spec.insert("kinds".into(), json!(self.kinds));
        let asset = self.asset.map(|a| match a.split_once(':') {
            Some((currency, issuer)) => json!({ "currency": currency, "issuer": issuer }),
            None if a == "XRP" => json!("XRP"),
            None => json!({ "mpt_issuance_id": a }),
        });
        for (key, value) in [
            ("destination_tag", self.tag.map(Value::from)),
            ("asset", asset),
            ("min_amount", self.min.map(Value::from)),
            ("webhook_url", self.webhook.map(Value::from)),
            ("name", self.name.map(Value::from)),
        ] {
            spec.extend(value.map(|v| (key.to_owned(), v)));
        }
        Value::Object(spec)
    }
}

impl Cli {
    pub fn run(self) -> Result<()> {
        if let Command::Scan { log, accounts, all } = &self.command {
            return scan::run(log, accounts, *all);
        }
        let config = Config::load(&self.config)?;
        if matches!(self.command, Command::Run) {
            log_with_thread_names();
            let stop = Stop::new();
            stop.on_signals()?;
            return run::run(config, stop);
        }
        let api = Api::new(&config)?;
        match self.command {
            Command::Run | Command::Scan { .. } => unreachable!("handled above"),
            Command::Sub(Sub::Add(add)) => print(&api.call("POST", "", Some(add.spec()))?),
            Command::Sub(Sub::List) => print(&api.call("GET", "", None)?),
            Command::Sub(Sub::Rm { id }) => {
                api.call("DELETE", &format!("/{id}"), None)?;
                Ok(())
            }
            Command::Coverage { id, from, to } => {
                let range = [("from", from), ("to", to)];
                let query: Vec<String> = range
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|v| format!("{k}={v}")))
                    .collect();
                let path = format!("/{id}/coverage?{}", query.join("&"));
                print(&api.call("GET", &path, None)?)
            }
            Command::Tail { id, after } => match tail(&api, &id, after) {
                // The reader went away, as with `| head`.
                Err(e) if is_broken_pipe(&e) => Ok(()),
                other => other,
            },
        }
    }
}

fn is_broken_pipe(e: &anyhow::Error) -> bool {
    e.downcast_ref::<io::Error>()
        .is_some_and(|e| e.kind() == ErrorKind::BrokenPipe)
}

fn log_with_thread_names() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format(|buf, record| {
            let thread = thread_name();
            let time = buf.timestamp();
            writeln!(
                buf,
                "[{time} {:<5} {thread}] {}",
                record.level(),
                record.args()
            )
        })
        .init();
}

fn thread_name() -> String {
    std::thread::current().name().unwrap_or("?").to_owned()
}

fn print(v: &Value) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}

/// A client for a running engine.
struct Api {
    base: String,
    token: String,
    agent: ureq::Agent,
}

impl Api {
    fn new(config: &Config) -> Result<Api> {
        let mut address = config.listen;
        if address.ip().is_unspecified() {
            address.set_ip([127, 0, 0, 1].into());
        }
        Ok(Api {
            base: format!("http://{address}/v1/subscriptions"),
            token: read_token(config)?,
            // Streams send something at least every 15 s.
            agent: ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(5))
                .timeout_read(Duration::from_secs(45))
                .build(),
        })
    }

    fn request(&self, method: &str, path: &str) -> ureq::Request {
        self.agent
            .request(method, &format!("{}{path}", self.base))
            .set("Authorization", &format!("Bearer {}", self.token))
    }

    fn call(&self, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
        let request = self.request(method, path);
        let reply = match body {
            Some(body) => request.send_json(body),
            None => request.call(),
        };
        let text = reply.map_err(|e| explain(e).0)?.into_string()?;
        match text.is_empty() {
            true => Ok(Value::Null),
            false => serde_json::from_str(&text).context("reading the reply"),
        }
    }
}

/// The error to show, and whether trying again could help.
fn explain(e: ureq::Error) -> (anyhow::Error, bool) {
    match e {
        ureq::Error::Status(status, reply) => {
            let body: Option<Value> = reply.into_json().ok();
            let why = body.as_ref().and_then(|b| b["error"].as_str());
            let error = match why {
                Some(why) => anyhow!("{why}"),
                None => anyhow!("HTTP {status}"),
            };
            (error, status >= 500)
        }
        ureq::Error::Transport(t) => {
            let why = describe(&t);
            let error = anyhow!("{why}; is `xrpl-light-events run` running?");
            (error, true)
        }
    }
}

/// Prints events until interrupted, reconnecting where it left off.
fn tail(api: &Api, id: &str, mut after: Option<i64>) -> Result<()> {
    const MAX_WAIT: Duration = Duration::from_secs(30);
    let mut wait = Duration::from_secs(1);
    loop {
        let mut request = api.request("GET", &format!("/{id}/stream"));
        if let Some(cursor) = after {
            request = request.set("Last-Event-ID", &cursor.to_string());
        }
        match request.call() {
            Ok(reply) => {
                wait = Duration::from_secs(1);
                print_stream(BufReader::new(reply.into_reader()), &mut after)?;
            }
            Err(e) => match explain(e) {
                (error, true) => eprintln!("{error}"),
                (error, false) => bail!(error),
            },
        }
        eprintln!("disconnected; trying again in {} s", wait.as_secs());
        std::thread::sleep(wait);
        wait = (wait * 2).min(MAX_WAIT);
    }
}

/// Prints each event's data until the stream ends. `after` follows the cursors.
fn print_stream(mut stream: impl BufRead, after: &mut Option<i64>) -> Result<()> {
    let mut out = io::stdout().lock();
    let mut cursor = None;
    let mut line = String::new();
    loop {
        line.clear();
        // A lost connection is an ordinary end; a failure to print is not.
        if !matches!(stream.read_line(&mut line), Ok(n) if n > 0) {
            return Ok(());
        }
        if let Some(id) = line.strip_prefix("id:") {
            cursor = id.trim().parse().ok();
        } else if let Some(data) = line.strip_prefix("data:") {
            writeln!(out, "{}", data.trim())?;
            out.flush()?;
        } else if line.trim().is_empty() {
            *after = cursor.take().or(*after);
        }
    }
}
