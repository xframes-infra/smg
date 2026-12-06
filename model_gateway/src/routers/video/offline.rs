use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    extract::{OriginalUri, Path, Query, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use futures::{stream::FuturesUnordered, StreamExt};
use lru::LruCache;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{Notify, Semaphore};

use super::{
    error,
    pool::{Api, Health, Lease, Slot, RELEASE_TIMEOUT},
    upstream, Video,
};

const AFFINITY_TTL: Duration = Duration::from_secs(24 * 3600);
const JOB_POLL: Duration = Duration::from_secs(1);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const JSON_LIMIT: usize = 1024 * 1024;

#[derive(Clone)]
struct Destination {
    slot: Arc<Slot>,
    /// An owned permit survives a client observing completion just before the tracker waits.
    terminal: Arc<Notify>,
}

struct Records {
    active: HashMap<String, Destination>,
    recent: LruCache<String, (Arc<Slot>, Instant)>,
}

pub(super) struct Jobs(Mutex<Records>);
impl Default for Jobs {
    fn default() -> Self {
        Self(Mutex::new(Records {
            active: HashMap::new(),
            recent: LruCache::new(const { NonZeroUsize::new(16_384).unwrap() }),
        }))
    }
}

impl Jobs {
    fn find(&self, id: &str) -> Option<Arc<Slot>> {
        let mut r = self.0.lock();
        if let Some(d) = r.active.get(id) {
            return Some(d.slot.clone());
        }
        if let Some((s, t)) = r.recent.get(id) {
            if t.elapsed() < AFFINITY_TTL {
                return Some(s.clone());
            }
        }
        r.recent.pop(id);
        None
    }
    fn terminal(&self, id: &str) {
        if let Some(d) = self.0.lock().active.get(id) {
            d.terminal.notify_one();
        }
    }
    fn remember(&self, id: String, s: Arc<Slot>) {
        self.0.lock().recent.put(id, (s, Instant::now()));
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

fn status_path(s: &Slot, id: &str) -> String {
    if s.api == Api::Genesis {
        format!("/v1/jobs/{id}")
    } else {
        format!("/v1/videos/{id}")
    }
}

fn is_terminal(v: &Value) -> bool {
    matches!(
        v.get("state")
            .or_else(|| v.get("status"))
            .and_then(Value::as_str),
        Some("completed" | "failed" | "cancelled" | "canceled" | "deleted")
    )
}

async fn json_body(mut response: reqwest::Response) -> Option<Bytes> {
    let mut bytes = Vec::new();
    while let Some(part) = response.chunk().await.ok()? {
        if part.len() > JSON_LIMIT - bytes.len() {
            return None;
        }
        bytes.extend_from_slice(&part);
    }
    Some(Bytes::from(bytes))
}

fn reply(status: StatusCode, headers: &HeaderMap, body: Body) -> Response {
    let mut response = (status, body).into_response();
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_DISPOSITION,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::CACHE_CONTROL,
        header::RETRY_AFTER,
    ] {
        if let Some(value) = headers.get(&name) {
            response.headers_mut().insert(name, value.clone());
        }
    }
    response
}

pub(super) fn stream_response(response: reqwest::Response) -> Response {
    let status = response.status();
    let headers = response.headers().clone();
    reply(status, &headers, Body::from_stream(response.bytes_stream()))
}

fn bad_gateway() -> Response {
    error(StatusCode::BAD_GATEWAY, "SERVING_UPSTREAM_UNAVAILABLE")
}

/// FIFO per compatible pool. Capacity bounds all waiting requests together.
/// A dropped HTTP request drops its semaphore permits and its place in line.
pub(super) struct WaitQueue {
    pending: Semaphore,
    heads: [Semaphore; 4],
    timeout: Duration,
}
impl WaitQueue {
    pub fn new(capacity: usize, timeout: Duration) -> Self {
        Self {
            pending: Semaphore::new(capacity),
            heads: std::array::from_fn(|_| Semaphore::new(1)),
            timeout,
        }
    }
    #[cfg(test)]
    pub(super) fn available(&self) -> usize {
        self.pending.available_permits()
    }

    async fn wait(&self, v: &Video, res: &str, api: Api) -> Result<Lease, Response> {
        let head = &self.heads[2 * usize::from(res == "720p") + usize::from(api == Api::OpenAi)];
        let turn = head.try_acquire().ok();
        let mut changed = v.changed.subscribe();
        if turn.is_some() {
            match v.admit(res, api) {
                Err(e) if e.status() == StatusCode::TOO_MANY_REQUESTS => {}
                result => return result,
            }
        }
        let shed = || error(StatusCode::TOO_MANY_REQUESTS, "SERVING_BUSY");
        let _place = self.pending.try_acquire().map_err(|_| shed())?;
        tokio::time::timeout(self.timeout, async {
            let _turn = match turn {
                Some(permit) => permit,
                None => head.acquire().await.map_err(|_| bad_gateway())?,
            };
            loop {
                match v.admit(res, api) {
                    Err(e) if e.status() == StatusCode::TOO_MANY_REQUESTS => {
                        changed.changed().await.map_err(|_| bad_gateway())?
                    }
                    result => return result,
                }
            }
        })
        .await
        .map_err(|_| shed())?
    }
}

#[derive(Deserialize, Default)]
pub(super) struct Selector {
    resolution: Option<String>,
    model: Option<String>,
}

pub(super) async fn create(
    State(video): State<Arc<Video>>,
    Query(selector): Query<Selector>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // Genesis and standard OpenAI both accept JSON; Genesis requests carry
    // the encoded source image and audio. Multipart is the OpenAI contract.
    #[derive(Deserialize)]
    struct Fields<'a> {
        model: Option<&'a str>,
        image_base64: Option<&'a serde_json::value::RawValue>,
        audio_base64: Option<&'a serde_json::value::RawValue>,
    }
    let fields = if headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .starts_with("multipart/form-data")
    {
        None
    } else {
        match serde_json::from_slice::<Fields>(&body) {
            Ok(v) => Some(v),
            Err(_) => return error(StatusCode::BAD_REQUEST, "REQUEST_INVALID"),
        }
    };
    let model = fields.as_ref().and_then(|v| v.model);
    let api = if fields
        .as_ref()
        .is_some_and(|v| v.image_base64.is_some() || v.audio_base64.is_some())
    {
        Api::Genesis
    } else {
        Api::OpenAi
    };
    let resolution = |s: &str| match s {
        "480p" | "genesis-480p" => Some("480p"),
        "720p" | "genesis-720p" => Some("720p"),
        _ => None,
    };
    let mut target = None;
    for input in [
        selector.resolution.as_deref(),
        selector.model.as_deref(),
        headers.get("x-resolution").and_then(|h| h.to_str().ok()),
        model.filter(|m| api == Api::Genesis || resolution(m).is_some()),
    ]
    .into_iter()
    .flatten()
    {
        let Some(r) = resolution(input) else {
            return error(StatusCode::BAD_REQUEST, "REQUEST_INVALID");
        };
        if target.replace(r).is_some_and(|previous| previous != r) {
            return error(StatusCode::BAD_REQUEST, "REQUEST_INVALID");
        }
    }
    let r = target.unwrap_or("720p");
    let body = if api == Api::Genesis && model != Some(r) {
        let Ok(mut value) = serde_json::from_slice::<Value>(&body) else {
            return error(StatusCode::BAD_REQUEST, "REQUEST_INVALID");
        };
        value["model"] = Value::String(r.to_owned());
        Bytes::from(value.to_string())
    } else {
        body
    };
    let admission = match &video.queue {
        Some(queue) => queue.wait(&video, r, api).await,
        None => video.admit(r, api),
    };
    let lease = match admission {
        Ok(v) => v,
        Err(e) => return e,
    };
    // A disconnected HTTP caller may already have submitted work. Finish observing the
    // response and hand the lease to the tracker independently of that caller.
    tokio::spawn(submit(video, lease, headers, body))
        .await
        .unwrap_or_else(|_| bad_gateway())
}

async fn submit(video: Arc<Video>, mut lease: Lease, headers: HeaderMap, body: Bytes) -> Response {
    // Only connection setup errors guarantee no request body reached the first worker.
    let mut attempted = Vec::new();
    let response = loop {
        let result = upstream(&lease.slot, Method::POST, "/v1/videos", &headers)
            .timeout(REQUEST_TIMEOUT)
            .body(body.clone())
            .send()
            .await;
        match result {
            Ok(r) => break r,
            Err(e) if e.is_connect() => {
                attempted.push(lease.slot.worker.url().to_owned());
                let Ok(next) = video.reserve(&lease.slot.resolution, lease.slot.api, &attempted)
                else {
                    return bad_gateway();
                };
                lease = next;
            }
            Err(_) => {
                lease.unknown_submission();
                return bad_gateway();
            }
        }
    };
    if !response.status().is_success() {
        if response.status().is_server_error() {
            lease.unknown_submission();
        }
        return stream_response(response);
    }
    let status = response.status();
    let reply_headers = response.headers().clone();
    let Some(bytes) = json_body(response).await else {
        lease.unknown_submission();
        return bad_gateway();
    };
    let parsed = serde_json::from_slice::<Value>(&bytes).ok();
    let Some(id) = parsed
        .as_ref()
        .and_then(|v| v["id"].as_str())
        .filter(|id| valid_id(id))
    else {
        lease.unknown_submission();
        return bad_gateway();
    };
    let destination = Destination {
        slot: lease.slot.clone(),
        terminal: Arc::new(Notify::new()),
    };
    {
        let mut records = video.jobs.0.lock();
        if records.active.contains_key(id) {
            lease.unknown_submission();
            return bad_gateway();
        }
        records.active.insert(id.to_owned(), destination.clone());
    }
    tokio::spawn(track(video, id.to_owned(), destination, lease));
    reply(status, &reply_headers, Body::from(bytes))
}

async fn track(video: Arc<Video>, id: String, destination: Destination, lease: Lease) {
    let slot = &lease.slot;
    let mut last_status = Instant::now();
    loop {
        tokio::select! {
            _=destination.terminal.notified()=>break,
            _=tokio::time::sleep(JOB_POLL)=>{}
        }
        let path = status_path(slot, &id);
        let response = upstream(slot, Method::GET, &path, &HeaderMap::new())
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        if let Ok(r) = response {
            if r.status() == StatusCode::OK {
                if let Some(v) = json_body(r)
                    .await
                    .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                {
                    if is_terminal(&v) {
                        break;
                    }
                    if v["state"].is_string() || v["status"].is_string() {
                        last_status = Instant::now();
                    }
                }
            }
        }
        if last_status.elapsed() >= RELEASE_TIMEOUT {
            // The next drain probe must independently confirm absence of work.
            tracing::warn!(worker=%slot.worker.redacted_url(),jid=%id,"video job status unavailable");
            break;
        }
    }
    let mut records = video.jobs.0.lock();
    records.active.remove(&id);
    records.recent.put(id, (slot.clone(), Instant::now()));
    drop(records);
    drop(lease);
}

/// The plain-health worker exposes queued/running jobs through its list API.
/// Page over it only on admission reconciliation, never for media downloads.
pub(super) async fn inventory(slot: &Slot) -> Health {
    let mut path = "/v1/videos?limit=100".to_owned();
    loop {
        let Ok(r) = upstream(slot, Method::GET, &path, &HeaderMap::new())
            .timeout(Duration::from_secs(3))
            .send()
            .await
        else {
            return Health::Unavailable;
        };
        if r.status() != StatusCode::OK {
            return Health::Unavailable;
        }
        let Some(v) = json_body(r)
            .await
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        else {
            return Health::Unavailable;
        };
        let Some(jobs) = v["data"].as_array() else {
            return Health::Unavailable;
        };
        if jobs.iter().any(|j| !is_terminal(j)) {
            return Health::Busy;
        }
        if jobs.len() < 100 {
            return Health::Free;
        }
        let Some(id) = jobs
            .last()
            .and_then(|j| j["id"].as_str())
            .filter(|id| valid_id(id))
        else {
            return Health::Unavailable;
        };
        let next = format!("/v1/videos?limit=100&after={id}");
        if path == next {
            return Health::Unavailable;
        }
        path = next;
    }
}

async fn owner(video: &Video, id: &str) -> Result<Arc<Slot>, Response> {
    if !valid_id(id) {
        return Err(error(StatusCode::NOT_FOUND, "JOB_NOT_FOUND"));
    }
    if let Some(slot) = video.jobs.find(id) {
        return Ok(slot);
    }
    // On restart use only lightweight status resources, even for a download or DELETE.
    let mut pending = FuturesUnordered::new();
    for slot in video.offline_slots().into_iter().filter(|s| s.eligible()) {
        pending.push(async move {
            let path = status_path(&slot, id);
            match upstream(&slot, Method::GET, &path, &HeaderMap::new())
                .timeout(Duration::from_secs(3))
                .send()
                .await
            {
                Ok(r) if r.status() == StatusCode::OK => {
                    match json_body(r)
                        .await
                        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                    {
                        Some(job) if job["id"].as_str() == Some(id) => Ok(Some(slot)),
                        Some(_) => Ok(None),
                        None => Err(()),
                    }
                }
                Ok(r) if r.status() == StatusCode::NOT_FOUND => Ok(None),
                _ => Err(()),
            }
        });
    }
    let mut incomplete = false;
    while let Some(result) = pending.next().await {
        match result {
            Ok(Some(slot)) => {
                video.jobs.remember(id.to_owned(), slot.clone());
                return Ok(slot);
            }
            Err(()) => incomplete = true,
            Ok(None) => {}
        }
    }
    Err(if incomplete {
        bad_gateway()
    } else {
        error(StatusCode::NOT_FOUND, "JOB_NOT_FOUND")
    })
}

async fn forward(
    video: Arc<Video>,
    id: String,
    uri: http::Uri,
    headers: HeaderMap,
    method: Method,
) -> Response {
    let slot = match owner(&video, &id).await {
        Ok(s) => s,
        Err(e) => return e,
    };
    let path = uri.path_and_query().map_or(uri.path(), |p| p.as_str());
    let status_request = uri.path() == status_path(&slot, &id);
    let Ok(r) = upstream(&slot, method, path, &headers)
        .timeout(REQUEST_TIMEOUT)
        .send()
        .await
    else {
        return bad_gateway();
    };
    if !status_request || !r.status().is_success() {
        return stream_response(r);
    }
    let status = r.status();
    let h = r.headers().clone();
    let Some(bytes) = json_body(r).await else {
        return bad_gateway();
    };
    if serde_json::from_slice::<Value>(&bytes)
        .as_ref()
        .is_ok_and(is_terminal)
    {
        video.jobs.terminal(&id);
    }
    reply(status, &h, Body::from(bytes))
}

pub(super) async fn job(
    State(v): State<Arc<Video>>,
    Path(id): Path<String>,
    OriginalUri(uri): OriginalUri,
    h: HeaderMap,
) -> Response {
    forward(v, id, uri, h, Method::GET).await
}
pub(super) async fn delete(
    State(v): State<Arc<Video>>,
    Path(id): Path<String>,
    OriginalUri(uri): OriginalUri,
    h: HeaderMap,
) -> Response {
    forward(v, id, uri, h, Method::DELETE).await
}
