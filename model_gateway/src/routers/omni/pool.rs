use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant},
};

use axum::{
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use parking_lot::RwLock;
use serde_json::{json, Value};
use smg_worker::{health::circuit_breaker::CircuitState, identity::basic::Worker};
use tokio::sync::{watch, Semaphore};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    Gateway,
    Timeline,
    Action,
    Reply,
    Classifier,
    Brain,
}
impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Self::Gateway => "gateway",
            Self::Timeline => "timeline",
            Self::Action => "action",
            Self::Reply => "reply",
            Self::Classifier => "classifier",
            Self::Brain => "brain",
        }
    }
    pub fn limit(self) -> usize {
        (match self {
            Self::Action | Self::Classifier => 128,
            Self::Timeline => 16,
            _ => 64,
        }) * 1024
            * 1024
    }
    pub fn short(self) -> bool {
        !matches!(self, Self::Gateway | Self::Timeline)
    }
    fn capacity(self) -> usize {
        match self {
            Self::Gateway | Self::Classifier => 8,
            Self::Reply => 4,
            Self::Action | Self::Brain => 2,
            Self::Timeline => 1,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Profile {
    pub role: Role,
    pub model: Option<String>,
    pub capacity: usize,
}
pub(crate) fn profile(tags: &HashMap<String, String>) -> Result<Option<Profile>, &'static str> {
    let Some(role) = tags.get("omni.role") else {
        return if tags.contains_key("omni.model") || tags.contains_key("omni.max_concurrency") {
            Err("omni.role is required")
        } else {
            Ok(None)
        };
    };
    if tags.contains_key("video.api") || tags.contains_key("video.resolution") {
        return Err("worker cannot register both video and omni roles");
    }
    let role = match role.as_str() {
        "gateway" => Role::Gateway,
        "timeline" => Role::Timeline,
        "action" => Role::Action,
        "reply" => Role::Reply,
        "classifier" => Role::Classifier,
        "brain" => Role::Brain,
        _ => return Err("invalid omni.role"),
    };
    let capacity = match tags.get("omni.max_concurrency") {
        None => role.capacity(),
        Some(n) => n
            .parse::<usize>()
            .ok()
            .filter(|v| *v > 0)
            .ok_or("invalid omni.max_concurrency")?,
    };
    let model = tags.get("omni.model");
    if model.is_some_and(|m| m.trim().is_empty() || m.chars().any(char::is_control)) {
        return Err("invalid omni.model");
    }
    Ok(Some(Profile {
        role,
        capacity,
        model: model.cloned(),
    }))
}

pub(super) struct Slot {
    pub worker: Arc<dyn Worker>,
    pub profile: Profile,
    pub(super) active: Arc<AtomicUsize>,
    reported: AtomicUsize,
    ready: AtomicBool,
    last_idle: parking_lot::Mutex<Instant>,
    changed: watch::Sender<()>,
}
impl Slot {
    pub fn new(
        worker: Arc<dyn Worker>,
        profile: Profile,
        active: Arc<AtomicUsize>,
        changed: watch::Sender<()>,
    ) -> Self {
        Self {
            worker,
            profile,
            active,
            reported: 0.into(),
            ready: false.into(),
            last_idle: parking_lot::Mutex::new(Instant::now()),
            changed,
        }
    }
    pub fn url(&self, path: &str) -> String {
        let base = self.worker.base_url().trim_end_matches('/');
        if self.profile.role == Role::Brain && base.ends_with("/brain") {
            format!("{base}{}", path.strip_prefix("/brain").unwrap_or(path))
        } else {
            format!("{base}{path}")
        }
    }
    pub fn observe(&self, load: Option<usize>) {
        let Some(reported) = load else {
            if self.ready.swap(false, Ordering::AcqRel) {
                tracing::debug!(worker = %self.worker.redacted_url(), role = self.profile.role.name(), "Omni worker unavailable");
                self.changed.send_replace(());
            }
            return;
        };
        let previous = self.reported.swap(reported, Ordering::AcqRel);
        let was_ready = self.ready.swap(true, Ordering::AcqRel);
        if !was_ready {
            tracing::debug!(worker = %self.worker.redacted_url(), role = self.profile.role.name(), reported, "Omni worker ready");
        }
        if reported == 0 && (!was_ready || previous > 0) && self.active.load(Ordering::Acquire) == 0
        {
            *self.last_idle.lock() = Instant::now();
        }
        if previous != reported || !was_ready {
            self.changed.send_replace(());
        }
    }
    fn healthy(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && self.worker.is_healthy()
            && self.worker.circuit_breaker_state() == CircuitState::Closed
    }
    fn load(&self) -> usize {
        self.active
            .load(Ordering::Acquire)
            .max(self.reported.load(Ordering::Acquire))
    }
    fn matches(&self, role: Role, model: Option<&str>) -> bool {
        self.profile.role == role && model.is_none_or(|m| Some(m) == self.profile.model.as_deref())
    }
    fn acquire(self: &Arc<Self>) -> Option<Lease> {
        let mut active = self.active.load(Ordering::Acquire);
        while self.healthy()
            && active.max(self.reported.load(Ordering::Acquire)) < self.profile.capacity
        {
            match self.active.compare_exchange_weak(
                active,
                active + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Lease(self.clone())),
                Err(actual) => active = actual,
            }
        }
        None
    }
}
pub(super) struct Lease(pub Arc<Slot>);
impl Drop for Lease {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1
            && self.0.reported.load(Ordering::Acquire) == 0
        {
            *self.0.last_idle.lock() = Instant::now();
        }
        self.0.changed.send_replace(());
    }
}
#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub(super) enum Fault {
    Busy,
    Down,
    Invalid,
    Upstream,
}
impl IntoResponse for Fault {
    fn into_response(self) -> Response {
        let (status, msg) = match self {
            Self::Busy => (StatusCode::TOO_MANY_REQUESTS, "overloaded"),
            Self::Down => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            Self::Invalid => (StatusCode::BAD_REQUEST, "invalid_request"),
            Self::Upstream => (StatusCode::BAD_GATEWAY, "upstream_error"),
        };
        let mut response = (status, Json(json!({"error":msg}))).into_response();
        if matches!(self, Self::Busy | Self::Down) {
            response
                .headers_mut()
                .insert("retry-after", HeaderValue::from_static("1"));
        }
        response
    }
}
pub(crate) struct OmniPool {
    pub(super) slots: RwLock<HashMap<String, Arc<Slot>>>,
    pub(super) counters: parking_lot::Mutex<HashMap<String, Weak<AtomicUsize>>>,
    pub(super) changed: watch::Sender<()>,
    waiting: [Semaphore; 6],
    timeout: Duration,
    pub(super) has_reply: AtomicBool,
}
impl OmniPool {
    pub fn new(queue: usize, timeout: Duration) -> Self {
        Self {
            slots: RwLock::new(HashMap::new()),
            counters: Default::default(),
            changed: watch::channel(()).0,
            waiting: std::array::from_fn(|_| Semaphore::new(queue)),
            timeout,
            has_reply: false.into(),
        }
    }
    pub fn reply_model(&self, m: &str) -> bool {
        self.slots
            .read()
            .values()
            .any(|s| s.matches(Role::Reply, Some(m)))
    }
    pub(super) fn take(
        &self,
        role: Role,
        model: Option<&str>,
        excluded: &[String],
    ) -> Result<Lease, Fault> {
        let slots = self.slots.read();
        let mut candidates = Vec::new();
        let mut healthy = false;
        for s in slots.values().filter(|s| {
            s.matches(role, model) && !excluded.iter().any(|x| x == s.worker.url()) && s.healthy()
        }) {
            healthy = true;
            let load = s.load();
            if load < s.profile.capacity {
                candidates.push((load, s.profile.capacity, *s.last_idle.lock(), s));
            }
        }
        candidates.sort_unstable_by(|a, b| {
            ((a.0 as u128) * (b.1 as u128))
                .cmp(&((b.0 as u128) * (a.1 as u128)))
                .then(a.2.cmp(&b.2))
                .then_with(|| a.3.worker.url().cmp(b.3.worker.url()))
        });
        candidates
            .into_iter()
            .find_map(|(_, _, _, s)| s.acquire())
            .ok_or(if healthy { Fault::Busy } else { Fault::Down })
    }
    pub(super) async fn admit(&self, role: Role, model: Option<&str>) -> Result<Lease, Fault> {
        let mut changed = self.changed.subscribe();
        match self.take(role, model, &[]) {
            Err(Fault::Busy) if role.short() => {}
            res => return res,
        }
        let _place = self.waiting[role as usize]
            .try_acquire()
            .map_err(|_| Fault::Busy)?;
        tokio::time::timeout(self.timeout, async {
            loop {
                changed.changed().await.map_err(|_| Fault::Down)?;
                match self.take(role, model, &[]) {
                    Err(Fault::Busy) => continue,
                    res => return res,
                }
            }
        })
        .await
        .map_err(|_| Fault::Busy)?
    }
}

pub(super) fn health(role: Role, body: &Value) -> Option<usize> {
    let count = |path: &str| match body.pointer(path) {
        Some(v) => usize::try_from(v.as_u64()?).ok(),
        None => Some(0),
    };
    if role == Role::Reply {
        if body["status"] != "healthy" || body["running"] != true {
            return None;
        }
        if body.get("pending_completions").is_some() {
            count("/pending_completions")
        } else {
            Some(
                body.get("request_states")
                    .and_then(Value::as_object)
                    .map_or(0, |m| m.len()),
            )
        }
    } else if body["ok"] == true {
        match role {
            Role::Action => count("/runtime/workload_admission/inflight"),
            Role::Brain => count("/admission/active"),
            _ => Some(0),
        }
    } else {
        None
    }
}
