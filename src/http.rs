//! The HTTP API: subscriptions, events by page or stream, coverage and health.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use axum::body::Bytes;
use axum::extract::rejection::QueryRejection;
use axum::extract::{self, DefaultBodyLimit, Query, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{self, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream::{self, Stream, StreamExt};
use log::error;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::sync::watch;

use crate::extract::RIPPLE_EPOCH_OFFSET;
use crate::rules::Spec;
use crate::store::{random_hex, Delivery, Refused, Store};
use crate::supervise::Shared;

const MAX_BODY: usize = 64 * 1024;
const DEFAULT_PAGE: u32 = 100;
const MAX_PAGE: u32 = 500;
const KEEP_ALIVE: Duration = Duration::from_secs(15);
/// Older than this, the engine counts as blind.
const MAX_AGE: u64 = 120;

/// The state of each stage, for `/healthz`.
pub type Stages = Arc<BTreeMap<&'static str, Shared>>;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    /// What clients must send as `Authorization: Bearer <token>`.
    pub token: Arc<str>,
    pub stages: Stages,
    /// Unix seconds.
    pub now: Arc<dyn Fn() -> u64 + Send + Sync>,
}

pub fn router(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/", post(create).get(list))
        .route("/{id}", get(read).delete(remove))
        .route("/{id}/events", get(events))
        .route("/{id}/stream", get(stream_events))
        .route("/{id}/coverage", get(coverage))
        .route("/{id}/redeliver", post(redeliver))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize));
    Router::new()
        .route("/healthz", get(health))
        .nest("/v1/subscriptions", v1)
        .with_state(state)
}

/// Reads the API token, creating it at first start in a file only the owner can read.
pub fn load_or_create_token(path: &Path) -> Result<String> {
    let created = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path);
    match created {
        Ok(mut file) => {
            let token = random_hex(32)?;
            file.write_all(token.as_bytes())?;
            file.sync_all()?;
            Ok(token)
        }
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let mode = fs::metadata(path)?.permissions().mode();
            ensure!(
                mode & 0o077 == 0,
                "{} can be read by others; run chmod 600 on it",
                path.display()
            );
            let token = fs::read_to_string(path)?.trim().to_owned();
            ensure!(
                !token.is_empty(),
                "{} is empty; delete it to get a new token",
                path.display()
            );
            Ok(token)
        }
        Err(e) => Err(e).with_context(|| format!("creating {}", path.display())),
    }
}

async fn authorize(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let sent = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "))
        .unwrap_or_default();
    if bool::from(sent.ct_eq(state.token.as_bytes())) {
        next.run(request).await
    } else {
        Failure(StatusCode::UNAUTHORIZED, "missing or wrong token".into()).into_response()
    }
}

/// An error reply, `{"error": …}`.
struct Failure(StatusCode, String);

impl Failure {
    fn bad_request(why: impl ToString) -> Failure {
        Failure(StatusCode::BAD_REQUEST, why.to_string())
    }
}

impl From<anyhow::Error> for Failure {
    fn from(e: anyhow::Error) -> Failure {
        let status = match e.downcast_ref() {
            Some(Refused::NotFound) => StatusCode::NOT_FOUND,
            Some(Refused::NotReady) => StatusCode::SERVICE_UNAVAILABLE,
            Some(Refused::Invalid(_)) => StatusCode::BAD_REQUEST,
            None => {
                error!("request failed: {e:#}");
                return Failure(StatusCode::INTERNAL_SERVER_ERROR, "internal error".into());
            }
        };
        Failure(status, e.to_string())
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

type Reply<T> = Result<T, Failure>;
type Id = extract::Path<String>;

/// Runs a store call where it may block.
async fn blocking<T: Send + 'static>(
    store: &Store,
    f: impl FnOnce(&Store) -> Result<T> + Send + 'static,
) -> Result<T> {
    let store = store.clone();
    tokio::task::spawn_blocking(move || f(&store)).await?
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Reply<T> {
    serde_json::from_slice(body).map_err(Failure::bad_request)
}

async fn create(State(s): State<AppState>, body: Bytes) -> Reply<Response> {
    let spec: Spec = parse(&body)?;
    let created = blocking(&s.store, |db| db.create_subscription(spec)).await?;
    Ok((StatusCode::CREATED, Json(created)).into_response())
}

async fn list(State(s): State<AppState>) -> Reply<Json<Value>> {
    let all = blocking(&s.store, |db| db.list_subscriptions()).await?;
    Ok(Json(json!({ "subscriptions": all })))
}

async fn read(State(s): State<AppState>, id: Id) -> Reply<Response> {
    let found = blocking(&s.store, move |db| db.get_subscription(&id)).await?;
    Ok(Json(found).into_response())
}

async fn remove(State(s): State<AppState>, id: Id) -> Reply<StatusCode> {
    blocking(&s.store, move |db| db.delete_subscription(&id)).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageQuery {
    #[serde(default)]
    after: i64,
    limit: Option<u32>,
}

async fn events(
    State(s): State<AppState>,
    id: Id,
    query: Result<Query<PageQuery>, QueryRejection>,
) -> Reply<Json<Value>> {
    let Query(q) = query.map_err(Failure::bad_request)?;
    let limit = q.limit.unwrap_or(DEFAULT_PAGE);
    if !(1..=MAX_PAGE).contains(&limit) {
        let why = format!("limit must be 1 to {MAX_PAGE}");
        return Err(Failure::bad_request(why));
    }
    let page = blocking(&s.store, move |db| db.page(&id, q.after, limit)).await?;
    let next = page.last().map_or(q.after, |d| d.cursor);
    let events: Vec<Value> = page
        .into_iter()
        .map(|d| json!({ "cursor": d.cursor, "event": d.event }))
        .collect();
    Ok(Json(json!({ "events": events, "next": next })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoverageQuery {
    from: Option<u32>,
    to: Option<u32>,
}

async fn coverage(
    State(s): State<AppState>,
    id: Id,
    query: Result<Query<CoverageQuery>, QueryRejection>,
) -> Reply<Response> {
    let Query(q) = query.map_err(Failure::bad_request)?;
    let coverage = blocking(&s.store, move |db| db.coverage(&id, q.from, q.to)).await?;
    Ok(Json(coverage).into_response())
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Redeliver {
    cursor: Option<i64>,
}

async fn redeliver(State(s): State<AppState>, id: Id, body: Bytes) -> Reply<Json<Value>> {
    let what: Redeliver = match body.is_empty() {
        true => Redeliver::default(),
        false => parse(&body)?,
    };
    let n = blocking(&s.store, move |db| db.redeliver(&id, what.cursor)).await?;
    Ok(Json(json!({ "requeued": n })))
}

/// Server-sent events from `Last-Event-ID` on, or only new ones without it.
async fn stream_events(
    State(s): State<AppState>,
    id: Id,
    headers: HeaderMap,
) -> Reply<Sse<impl Stream<Item = Result<sse::Event, Infallible>>>> {
    // Watch before reading, so that nothing can arrive unnoticed in between.
    let mut newest = s.store.watch();
    let now = *newest.borrow_and_update();
    let after = match headers.get("last-event-id") {
        None => now,
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| Failure::bad_request("Last-Event-ID is not a cursor"))?,
    };
    let extract::Path(id) = id;
    let check = id.clone();
    blocking(&s.store, move |db| db.get_subscription(&check)).await?;
    let feed = Feed {
        store: s.store,
        id,
        after,
        newest,
        ready: VecDeque::new(),
    };
    // Tells a new client where it starts, without an event, so that it can resume even if the
    // connection is lost before the first one.
    let start = sse::Event::default().id(after.to_string());
    let events = stream::unfold(feed, |mut feed| async {
        let d = feed.next().await?;
        let event = sse::Event::default()
            .id(d.cursor.to_string())
            .data(d.event.to_string());
        Some((Ok(event), feed))
    });
    let events = stream::once(std::future::ready(Ok(start))).chain(events);
    Ok(Sse::new(events).keep_alive(KeepAlive::new().interval(KEEP_ALIVE)))
}

/// One open stream.
struct Feed {
    store: Store,
    id: String,
    /// Cursor of the last delivery read.
    after: i64,
    newest: watch::Receiver<i64>,
    ready: VecDeque<Delivery>,
}

impl Feed {
    /// The next delivery, however long it takes. `None` ends the stream: the subscription was
    /// deleted or the store failed.
    async fn next(&mut self) -> Option<Delivery> {
        loop {
            if let Some(d) = self.ready.pop_front() {
                return Some(d);
            }
            self.newest.borrow_and_update();
            let (id, after) = (self.id.clone(), self.after);
            let page = blocking(&self.store, move |db| db.page(&id, after, DEFAULT_PAGE)).await;
            self.ready = match page {
                Ok(page) => page.into(),
                Err(e) => {
                    if !matches!(e.downcast_ref(), Some(Refused::NotFound)) {
                        error!("stream ended: {e:#}");
                    }
                    return None;
                }
            };
            match self.ready.back() {
                Some(last) => self.after = last.cursor,
                None => self.newest.changed().await.ok()?,
            }
        }
    }
}

async fn health(State(s): State<AppState>) -> Reply<Response> {
    let h = blocking(&s.store, |db| db.health()).await?;
    let now = (s.now)();
    let age = |t: u64| now.saturating_sub(t);
    let newest = h.newest_covered.map(|n| {
        let close_time = u64::from(n.close_time) + RIPPLE_EPOCH_OFFSET;
        json!({ "ledger_index": n.seq, "close_time": close_time, "age_secs": age(close_time) })
    });
    let fresh = |age: Option<u64>| age.is_some_and(|a| a <= MAX_AGE);
    let status = if h.subscriptions == 0 {
        // Nothing to watch, so nothing is downloaded. It is enough that the node answers.
        match fresh(h.tip_seen_at.map(age)) {
            true => "idle",
            false => "blind",
        }
    } else {
        match fresh(newest.as_ref().and_then(|n| n["age_secs"].as_u64())) {
            true => "ok",
            false => "blind",
        }
    };
    let stages: BTreeMap<_, _> = s
        .stages
        .iter()
        .map(|(name, s)| (*name, s.lock().unwrap_or_else(|e| e.into_inner()).clone()))
        .collect();
    let code = match status {
        "blind" => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::OK,
    };
    let body = json!({
        "status": status,
        "newest_covered": newest,
        "tip": h.tip,
        "subscriptions": h.subscriptions,
        "missing_ledgers": h.missing_ledgers,
        "undecoded": h.undecoded,
        "pending": h.pending,
        "dead": h.dead,
        "stages": stages,
    });
    Ok((code, Json(body)).into_response())
}
