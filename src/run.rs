//! The engine: four supervised stages around one store.

use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, File, TryLockError};
use std::net::TcpListener;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use log::{info, warn};

use crate::apply::retry_undecoded;
use crate::config::Config;
use crate::http::{load_or_create_token, router, AppState};
use crate::stop::Stop;
use crate::store::Store;
use crate::supervise::{supervise, Shared, State, Status};
use crate::{backfill, deliver, follow};

/// How long stages get to finish. What is cut off after that is done again at the next start.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(10);
/// How long open API requests get to finish.
const HTTP_GRACE: Duration = Duration::from_secs(1);

type Stage = Box<dyn FnMut(&Stop) -> Result<()> + Send>;

/// Runs until `stop`.
pub fn run(config: Config, stop: Stop) -> Result<()> {
    let dir = &config.data_dir;
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .with_context(|| format!("creating {}", dir.display()))?;
    let mode = fs::metadata(dir)?.permissions().mode();
    ensure!(
        mode & 0o077 == 0,
        "other users can read {}, which will hold secrets; run chmod 700 on it",
        dir.display()
    );
    let lock = File::create(dir.join("lock"))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            bail!("{} is in use by another xrpl-light-events", dir.display())
        }
        Err(TryLockError::Error(e)) => return Err(e).context("locking the data directory"),
    }

    if config.backfill_source.is_none() {
        warn!("no backfill_source: ledgers the light node missed will stay missing");
    }
    if !config.rpc_is_local() {
        warn!("rpc is on another machine, and everything it says is trusted");
    }

    let store = Store::open(&dir.join("events.sqlite"))?;
    let repaired = retry_undecoded(&store)?;
    if repaired > 0 {
        info!("decoded {repaired} transactions that an earlier version could not");
    }
    let token = load_or_create_token(&config.token_path())?;
    let listener = TcpListener::bind(config.listen)
        .with_context(|| format!("listening on {}", config.listen))?;
    listener.set_nonblocking(true)?;

    let names = ["follow", "backfill", "deliver", "http"];
    let stages: Arc<BTreeMap<&str, Shared>> = Arc::new(
        names
            .map(|n| (n, Arc::new(Mutex::new(Status::new(State::Starting)))))
            .into(),
    );
    let api = AppState {
        store: store.clone(),
        token: token.into(),
        stages: stages.clone(),
        now: Arc::new(unix_now),
    };
    let (rpc, stall_secs) = (config.rpc.clone(), config.stall_secs);
    let (rpc2, source) = (config.rpc.clone(), config.backfill_source.clone());
    let rate = config.backfill_rate;
    let (s1, s2, s3) = (store.clone(), store.clone(), store);
    let bodies: [Stage; 4] = [
        Box::new(move |stop| follow::run(&rpc, &s1, stall_secs, stop)),
        Box::new(move |stop| backfill::run(&rpc2, source.as_deref(), rate, &s2, stop)),
        Box::new(move |stop| deliver::run(&s3, stop)),
        Box::new(move |stop| serve(listener.try_clone()?, api.clone(), stop)),
    ];

    info!("listening on {}", config.listen);
    let mut threads = Vec::new();
    for (name, mut body) in names.into_iter().zip(bodies) {
        let (status, stop) = (stages[name].clone(), stop.clone());
        let thread = thread::Builder::new()
            .name(name.into())
            .spawn(move || supervise(&status, &stop, || body(&stop)))?;
        threads.push((name, thread));
    }

    while stop.sleep(Duration::from_secs(3600)) {}
    info!("stopping");
    let deadline = Instant::now() + SHUTDOWN_LIMIT;
    for (name, thread) in threads {
        while !thread.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }
        if !thread.is_finished() {
            // Commits are atomic, so nothing is left half done.
            info!("not waiting for {name}");
        }
    }
    Ok(())
}

/// Serves the API until stopped. Open streams are cut off.
fn serve(listener: TcpListener, api: AppState, stop: &Stop) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("http")
        .enable_all()
        .build()?;
    let stopped = |stop: Stop| async move {
        while !stop.is_set() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let result = runtime.block_on(async {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        let server =
            axum::serve(listener, router(api)).with_graceful_shutdown(stopped(stop.clone()));
        let cut_off = async {
            stopped(stop.clone()).await;
            tokio::time::sleep(HTTP_GRACE).await;
        };
        tokio::select! {
            r = server => Ok(r?),
            () = cut_off => Ok(()),
        }
    });
    runtime.shutdown_timeout(HTTP_GRACE);
    result
}

fn unix_now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_secs())
}

/// Reads the token that a running engine created.
pub fn read_token(config: &Config) -> Result<String> {
    let path = config.token_path();
    let token = fs::read_to_string(&path).with_context(|| {
        format!(
            "reading {}; has `xrpl-light-events run` been started?",
            path.display()
        )
    })?;
    Ok(token.trim().to_owned())
}
