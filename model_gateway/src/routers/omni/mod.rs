//! Role-aware routing for the Omni gateway, timeline, and Worker v2 services.
mod http;
mod pool;
mod ws;
use crate::routers::common::snapshot::WorkerRegistry;
use axum::{
    http::{HeaderMap, HeaderValue},
    Router,
};
pub(crate) use pool::profile;
use pool::{OmniPool, Role, Slot};
use smg_worker::identity::basic::{ConnectionMode, RuntimeType, Worker};
use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc, Weak},
    time::Duration,
};
use tokio::sync::broadcast::error::RecvError;

pub(crate) use http::dispatch_chat;
pub(crate) fn attach(
    registry: Arc<WorkerRegistry>,
    queue: usize,
    timeout: Duration,
) -> Arc<OmniPool> {
    let pool = Arc::new(OmniPool::new(queue, timeout));
    let mut events = registry.subscribe_events();
    sync(&pool, registry.get_all());
    let weak = Arc::downgrade(&pool);
    let registry = Arc::downgrade(&registry);
    tokio::spawn(async move {
        while !matches!(events.recv().await, Err(RecvError::Closed)) {
            let (Some(pool), Some(registry)) = (weak.upgrade(), registry.upgrade()) else {
                break;
            };
            sync(&pool, registry.get_all());
        }
    });
    pool
}
fn sync(pool: &OmniPool, workers: Vec<Arc<dyn Worker>>) {
    let mut slots = pool.slots.write();
    let mut counters = pool.counters.lock();
    counters.retain(|_, counter| counter.strong_count() > 0);
    let mut current = HashMap::new();
    for w in workers {
        if w.metadata().spec.runtime_type != RuntimeType::External
            || *w.connection_mode() != ConnectionMode::Http
        {
            continue;
        }
        let Ok(Some(p)) = profile(&w.metadata().spec.labels) else {
            continue;
        };
        let url = w.url().to_owned();
        let slot = match slots.remove(&url) {
            Some(s) if Arc::ptr_eq(&s.worker, &w) => s,
            _ => {
                // Leases survive removal. A new registration at the same URL shares their charge.
                let counter = counters.entry(url.clone()).or_default();
                let active = counter.upgrade().unwrap_or_default();
                *counter = Arc::downgrade(&active);
                let s = Arc::new(Slot::new(w, p, active, pool.changed.clone()));
                tokio::spawn(monitor(Arc::downgrade(&s)));
                s
            }
        };
        current.insert(url, slot);
    }
    pool.has_reply.store(
        current.values().any(|s| s.profile.role == Role::Reply),
        Ordering::Release,
    );
    *slots = current;
    pool.changed.send_replace(());
}
async fn monitor(weak: Weak<Slot>) {
    loop {
        let Some(s) = weak.upgrade() else { break };
        let path = if s.profile.role == Role::Brain {
            "/brain/health"
        } else {
            "/health"
        };
        let mut request = s
            .worker
            .http_client()
            .get(s.url(path))
            .timeout(Duration::from_secs(2));
        if let Some(key) = s.worker.api_key() {
            request = request.bearer_auth(key);
        }
        let load = match request.send().await {
            Ok(response) if response.status() == axum::http::StatusCode::OK => response
                .json()
                .await
                .ok()
                .and_then(|json| pool::health(s.profile.role, &json)),
            _ => None,
        };
        s.observe(load);
        drop(s);
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
pub(crate) fn routes<S: Clone + Send + Sync + 'static>(pool: Arc<OmniPool>) -> Router<S> {
    http::routes().merge(ws::routes()).with_state(pool)
}
#[expect(
    clippy::expect_used,
    reason = "UUID text contains only ASCII hex digits and hyphens"
)]
fn trace(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::with_capacity(3);
    for name in ["x-request-id", "x-root-session-id", "x-turn-id"] {
        if let Some(v) = headers.get(name) {
            out.insert(name, v.clone());
        }
    }
    out.entry("x-request-id").or_insert_with(|| {
        HeaderValue::from_str(&uuid::Uuid::now_v7().to_string()).expect("UUID is a header value")
    });
    out
}

#[cfg(test)]
#[path = "../../../tests/unit/routers/omni/tests.rs"]
mod tests;
