//! Capacity-one video endpoints registered through the SMG admin API.
mod offline;
mod pool;
mod realtime;
#[cfg(test)]
mod tests;

use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use parking_lot::RwLock;
use serde::Deserialize;
use serde_json::json;
use smg_worker::identity::basic::Worker;
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::broadcast::error::RecvError;

use crate::routers::common::snapshot::WorkerRegistry;
pub(crate) use pool::Api;
use pool::{Health, Lease, Slot, PROBE_INTERVAL};

pub(crate) fn profile(tags: &HashMap<String, String>) -> Result<Option<(&str, Api)>, &'static str> {
    let (resolution, api) = match (tags.get("video.resolution"), tags.get("video.api")) {
        (None, None) => return Ok(None),
        (Some(r), Some(a)) if matches!(r.as_str(), "480p" | "720p") => (r.as_str(), a.as_str()),
        _ => return Err("video workers require video.resolution=480p or 720p and video.api"),
    };
    let api = match api {
        "offline" => Api::Genesis,
        "openai" => Api::OpenAi,
        "realtime" => Api::Realtime,
        _ => return Err("video.api must be offline, openai or realtime"),
    };
    Ok(Some((resolution, api)))
}

pub(crate) fn routes<S: Clone + Send + Sync + 'static>(
    registry: Arc<WorkerRegistry>,
    queue_size: usize,
    queue_timeout: Duration,
    upstream_init_timeout: Duration,
) -> (Router<S>, Router<S>) {
    let mut events = registry.subscribe_events();
    let video = Arc::new(Video {
        queue: (queue_size > 0).then(|| offline::WaitQueue::new(queue_size, queue_timeout)),
        ..Video::new(upstream_init_timeout)
    });
    let mut draining = video.sync(registry.get_all());
    let weak = Arc::downgrade(&video);
    let registry = Arc::downgrade(&registry);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                res=events.recv()=>if matches!(res,Err(RecvError::Closed)){break},
                _=tokio::time::sleep(PROBE_INTERVAL),if draining=>{}
            }
            let (Some(video), Some(registry)) = (weak.upgrade(), registry.upgrade()) else {
                break;
            };
            draining = video.sync(registry.get_all());
        }
    });
    (
        offline_routes().with_state(video.clone()),
        realtime::routes().with_state(video),
    )
}

fn offline_routes() -> Router<Arc<Video>> {
    Router::new()
        .route("/v1/videos", post(offline::create))
        .route("/v1/jobs/{id}", get(offline::job))
        .route("/v1/videos/{id}", get(offline::job).delete(offline::delete))
        .route("/v1/videos/{id}/content", get(offline::job))
}

struct Video {
    slots: RwLock<HashMap<String, Arc<Slot>>>,
    jobs: offline::Jobs,
    sessions: realtime::Sessions,
    upstream_init_timeout: Duration,
    changed: tokio::sync::watch::Sender<()>,
    queue: Option<offline::WaitQueue>,
}

impl Video {
    fn new(upstream_init_timeout: Duration) -> Self {
        Self {
            slots: RwLock::new(HashMap::new()),
            jobs: offline::Jobs::default(),
            sessions: realtime::Sessions::default(),
            upstream_init_timeout,
            changed: tokio::sync::watch::channel(()).0,
            queue: None,
        }
    }
    fn sync(&self, workers: Vec<Arc<dyn Worker>>) -> bool {
        let mut draining = false;
        let mut slots = self.slots.write();
        let mut current = HashMap::new();
        for w in workers {
            let Ok(Some((resolution, api))) = profile(&w.metadata().spec.labels) else {
                continue;
            };
            let url = w.url().to_owned();
            // A registry refresh must not manufacture a second lease. If
            // credentials or labels change, wait for the old lease to drain.
            let s = match slots.remove(&url) {
                Some(s) if Arc::ptr_eq(&w, &s.worker) => {
                    s.listed.store(true, std::sync::atomic::Ordering::Release);
                    s
                }
                Some(old) if old.held() => {
                    old.listed
                        .store(false, std::sync::atomic::Ordering::Release);
                    draining = true;
                    old
                }
                old => {
                    if let Some(old) = old {
                        old.listed
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                    let s = Arc::new(Slot::new(w.clone(), resolution.to_owned(), api));
                    tokio::spawn(monitor(Arc::downgrade(&s), self.changed.clone()));
                    s
                }
            };
            current.insert(url, s);
        }
        // Keep draining slots off the admission list. They remain discoverable
        // across remove/re-add while a submission or cleanup holds the resource.
        for (url, s) in slots.drain() {
            s.listed.store(false, std::sync::atomic::Ordering::Release);
            if s.held() {
                current.insert(url, s);
                draining = true;
            }
        }
        *slots = current;
        self.changed.send_replace(());
        draining
    }

    fn offline_slots(&self) -> Vec<Arc<Slot>> {
        self.slots
            .read()
            .values()
            .filter(|s| s.api != Api::Realtime)
            .cloned()
            .collect()
    }

    fn admit(&self, resolution: &str, api: Api) -> Result<Lease, Response> {
        self.reserve(resolution, api, &[])
    }

    fn reserve(&self, resolution: &str, api: Api, excluded: &[String]) -> Result<Lease, Response> {
        let listed = self.slots.read();
        let candidates: Vec<_> = listed
            .values()
            .filter(|s| {
                s.resolution == resolution
                    && s.api == api
                    && s.registered()
                    && !excluded.iter().any(|u| u == s.worker.url())
            })
            .cloned()
            .collect();
        if let Some(lease) = pool::acquire(&candidates) {
            return Ok(lease);
        }
        if candidates.iter().any(|s| s.busy()) {
            return Err(error(StatusCode::TOO_MANY_REQUESTS, "SERVING_BUSY"));
        }
        Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            if candidates.is_empty() {
                "RESOLUTION_UNAVAILABLE"
            } else {
                "SERVING_UPSTREAM_UNAVAILABLE"
            },
        ))
    }
}

async fn monitor(weak: Weak<Slot>, changed: tokio::sync::watch::Sender<()>) {
    loop {
        let Some(s) = weak.upgrade() else { break };
        if !s.registered() && !s.held() {
            break;
        }
        let snapshot = s.snapshot();
        if Slot::needs_probe(snapshot) {
            // Admin removal disables admission immediately. The old lease still
            // needs a real cleanup probe even when its registry entry is draining.
            let health = if Slot::draining(snapshot) || s.eligible() {
                probe(&s, snapshot).await
            } else {
                Health::Unavailable
            };
            if s.update_probe(snapshot, health) {
                changed.send_replace(());
            }
        }
        drop(s);
        tokio::time::sleep(PROBE_INTERVAL).await;
    }
}

async fn probe(s: &Slot, snapshot: u64) -> Health {
    let Ok(response) = upstream(s, reqwest::Method::GET, "/health", &HeaderMap::new())
        .timeout(Duration::from_secs(2))
        .send()
        .await
    else {
        return Health::Unavailable;
    };
    if response.status() != StatusCode::OK {
        return Health::Unavailable;
    }
    if s.api == Api::OpenAi {
        // Plain health has no activity count. Reconcile persisted jobs after
        // gateway restart before this endpoint can be leased for the first time.
        if Slot::needs_job_inventory(snapshot) {
            return offline::inventory(s).await;
        }
        return Health::Free;
    }
    #[derive(Deserialize)]
    struct RichHealth {
        status: String,
        active_sessions: u64,
        admission_busy: Option<bool>,
        #[serde(default)]
        supported_sizes: Vec<String>,
    }
    match response.json::<RichHealth>().await {
        Ok(h)
            if s.api == Api::Realtime
                && s.resolution == "480p"
                && !(h.supported_sizes.iter().any(|s| s == "480x848")
                    && h.supported_sizes.iter().any(|s| s == "848x480")
                    && h.supported_sizes
                        .iter()
                        .all(|s| matches!(s.as_str(), "480x848" | "848x480"))) =>
        {
            Health::Unavailable
        }
        Ok(h) if matches!(h.status.as_str(), "failed" | "gateway_cleanup_failed") => Health::Failed,
        Ok(h) if h.active_sessions > 0 => Health::Busy,
        Ok(h) if h.status != "ready" => Health::Warming,
        Ok(h) => match h.admission_busy {
            Some(true) => Health::Busy,
            Some(false) => Health::Free,
            None if s.api == Api::Realtime => Health::Free,
            None => Health::Unavailable,
        },
        Err(_) => Health::Unavailable,
    }
}

fn upstream(
    slot: &Slot,
    method: reqwest::Method,
    path: &str,
    headers: &HeaderMap,
) -> reqwest::RequestBuilder {
    let w = &slot.worker;
    let mut req = w.http_client().request(
        method,
        format!("{}{path}", w.base_url().trim_end_matches('/')),
    );
    if let Some(key) = w.api_key() {
        req = req.bearer_auth(key);
    }
    for name in [
        "x-request-id",
        "x-root-session-id",
        "x-turn-id",
        "content-type",
        "range",
    ] {
        if let Some(v) = headers.get(name) {
            req = req.header(name, v);
        }
    }
    req
}

fn error(status: StatusCode, code: &'static str) -> Response {
    let mut response = (status, Json(json!({"code":code}))).into_response();
    if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        response
            .headers_mut()
            .insert("retry-after", http::HeaderValue::from_static("1"));
    }
    response
}
