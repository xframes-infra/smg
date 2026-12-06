//! Genesis realtime: inspect the admission exchange, then relay unchanged media frames.
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    extract::{
        ws::{self, Message, WebSocket},
        Path, Query, State, WebSocketUpgrade,
    },
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use futures::{SinkExt, StreamExt};
use lru::LruCache;
use parking_lot::Mutex;
use rmpv::Value as Mp;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        protocol::{CloseFrame, WebSocketConfig},
        Message as Wire,
    },
    MaybeTlsStream, WebSocketStream,
};
use uuid::Uuid;

use super::{
    offline::stream_response,
    pool::{self, Api, Lease, Slot},
    upstream, Video,
};

const GENERATE: &str = "/v1/realtime_video/generate";
const MAX_FRAME: usize = 64 * 1024 * 1024;
const INIT_TIMEOUT: Duration = Duration::from_secs(10);
const SESSION_TTL: Duration = Duration::from_secs(3600);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(super) fn routes() -> Router<Arc<Video>> {
    Router::new()
        .route(GENERATE, get(generate))
        .route("/v1/realtime_video/sessions/{sid}/finish", post(finish))
        .route("/v1/realtime_video/sessions/{sid}/health", post(heartbeat))
}

struct SessionCache {
    active: HashMap<String, Arc<Slot>>,
    recent: LruCache<String, (Arc<Slot>, Instant)>,
}
pub(super) struct Sessions(Mutex<SessionCache>);
impl Default for Sessions {
    fn default() -> Self {
        Self(Mutex::new(SessionCache {
            active: HashMap::new(),
            recent: LruCache::new(const { NonZeroUsize::new(128).unwrap() }),
        }))
    }
}
impl Sessions {
    fn bind(&self, id: &str, slot: &Arc<Slot>) -> Result<(), Fault> {
        let mut cache = self.0.lock();
        if cache.active.contains_key(id) {
            return Err(Fault::Gateway);
        }
        cache.recent.pop(id);
        cache.active.insert(id.to_owned(), slot.clone());
        Ok(())
    }
    fn release(&self, id: &str) {
        let mut cache = self.0.lock();
        if let Some(slot) = cache.active.remove(id) {
            cache.recent.put(id.to_owned(), (slot, Instant::now()));
        }
    }
    fn find(&self, id: &str) -> Option<Arc<Slot>> {
        let mut cache = self.0.lock();
        if let Some(s) = cache.active.get(id) {
            return Some(s.clone());
        }
        if let Some((s, t)) = cache.recent.get(id) {
            if t.elapsed() < SESSION_TTL {
                return Some(s.clone());
            }
        }
        cache.recent.pop(id);
        None
    }
}

struct Binding<'a> {
    sessions: &'a Sessions,
    id: String,
}
impl Drop for Binding<'_> {
    fn drop(&mut self) {
        self.sessions.release(&self.id);
    }
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Invalid(&'static str),
    Missing,
    Busy,
    Warming,
    Failed,
    Down,
    Gateway,
    Timeout,
}
impl Fault {
    fn info(self) -> (&'static str, &'static str, &'static str, u16, StatusCode) {
        match self {
            Self::Invalid(cause) => (
                "REQUEST_INVALID",
                cause,
                "The request is invalid.",
                1008,
                StatusCode::BAD_REQUEST,
            ),
            Self::Missing => (
                "RESOLUTION_UNAVAILABLE",
                "resolution_unavailable",
                "No backend is configured for this resolution.",
                1008,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            Self::Busy => (
                "SERVING_BUSY",
                "server_busy",
                "All matching serving slots are occupied.",
                1013,
                StatusCode::TOO_MANY_REQUESTS,
            ),
            Self::Warming | Self::Failed => (
                "DIT_NOT_READY",
                "server_busy",
                "No matching backend is ready.",
                1013,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            Self::Down => (
                "SERVING_UPSTREAM_UNAVAILABLE",
                "server_busy",
                "The serving worker is unavailable.",
                1013,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            Self::Gateway => (
                "SERVING_UPSTREAM_UNAVAILABLE",
                "generation_error",
                "The serving worker is unavailable.",
                1011,
                StatusCode::BAD_GATEWAY,
            ),
            Self::Timeout => (
                "INIT_TIMEOUT",
                "init_timeout",
                "The initial request timed out.",
                1008,
                StatusCode::REQUEST_TIMEOUT,
            ),
        }
    }
    fn event(self, id: &str, session: Option<&str>) -> Value {
        let (code, legacy, message, close, _) = self.info();
        json!({"type":"error","code":code,"legacy_code":legacy,"message":message,"error_info":{
            "schema":"genesis.error.v1","code":code,"message":message,
            "cause_code":if matches!(self,Self::Invalid(_)){legacy.to_ascii_uppercase()}else{code.to_owned()},
            "origin":"serving","stage":if matches!(self,Self::Gateway){"serving_proxy"}else{"serving_admission"},"retryable":matches!(self,Self::Busy|Self::Down|Self::Warming),
            "session_usable":false,"instance_restart_required":matches!(self,Self::Failed),"cause_chain":[],"cleanup_errors":[],
            "incident_id":Uuid::now_v7().simple().to_string(),"request_id":id,"session_id":session,"job_id":null,"backend_id":null,"ws_close_code":close
        }})
    }
    fn http(self, id: &str) -> Response {
        let status = self.info().4;
        let mut r = (status, Json(self.event(id, None))).into_response();
        if matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) {
            r.headers_mut()
                .insert("retry-after", HeaderValue::from_static("1"));
        }
        r
    }
    async fn send(self, ws: &mut WebSocket, id: &str, session: Option<&str>) {
        let (code, _, _, close, _) = self.info();
        if let Ok(data) = rmp_serde::to_vec_named(&self.event(id, session)) {
            let _ = ws.send(Message::Binary(data.into())).await;
        }
        let _ = ws
            .send(Message::Close(Some(ws::CloseFrame {
                code: close,
                reason: code.into(),
            })))
            .await;
    }
}

fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

#[derive(Deserialize, Default)]
struct Selector {
    resolution: Option<String>,
    model: Option<String>,
}
impl Selector {
    fn resolve(&self, h: &HeaderMap) -> Result<Option<&'static str>, Fault> {
        let mut chosen = None;
        for (key, raw) in [
            ("resolution", self.resolution.as_deref()),
            ("model", self.model.as_deref()),
            (
                "resolution",
                h.get("x-resolution").map(|v| v.to_str().unwrap_or("")),
            ),
            ("model", h.get("x-model").map(|v| v.to_str().unwrap_or(""))),
        ] {
            let Some(raw) = raw else { continue };
            let r = match (key, raw) {
                (_, "480p") | ("model", "genesis-480p") => "480p",
                (_, "720p") | ("model", "genesis-720p") => "720p",
                _ => return Err(Fault::Invalid("invalid_resolution")),
            };
            if chosen.replace(r).is_some_and(|prev| prev != r) {
                return Err(Fault::Invalid("invalid_resolution"));
            }
        }
        Ok(chosen)
    }
}

fn group(s: &Slot) -> Option<&String> {
    s.worker.metadata().spec.labels.get("resource_group")
}
fn unavailable(candidates: &[Arc<Slot>]) -> Fault {
    if candidates.is_empty() {
        Fault::Missing
    } else if candidates.iter().any(|s| s.busy()) {
        Fault::Busy
    } else if candidates.iter().any(|s| s.failed()) {
        Fault::Failed
    } else if candidates.iter().any(|s| s.warming()) {
        Fault::Warming
    } else {
        Fault::Down
    }
}
impl Video {
    fn realtime_admit(
        &self,
        r: Option<&str>,
        exclude: &[String],
        reserve: bool,
    ) -> Result<Option<Lease>, Fault> {
        // One lock covers the sibling check and CAS for explicitly shared
        // hardware. Each ordinary endpoint still owns exactly one atomic slot.
        let slots = self.slots.write();
        let candidates: Vec<_> = slots
            .values()
            .filter(|s| {
                s.api == Api::Realtime
                    && s.registered()
                    && r.is_none_or(|r| r == s.resolution)
                    && !exclude.iter().any(|u| u == s.worker.url())
            })
            .cloned()
            .collect();
        let mut shared_busy = false;
        let eligible: Vec<_> = candidates
            .iter()
            .filter(|s| {
                let occupied = group(s).is_some_and(|g| {
                    slots
                        .values()
                        .any(|other| group(other) == Some(g) && other.occupies_group())
                });
                shared_busy |= occupied;
                !occupied
            })
            .cloned()
            .collect();
        if !reserve && eligible.iter().any(|s| s.idle()) {
            return Ok(None);
        }
        if reserve {
            if let Some(l) = pool::acquire(&eligible) {
                return Ok(Some(l));
            }
        }
        Err(if shared_busy {
            Fault::Busy
        } else {
            unavailable(&candidates)
        })
    }
}

async fn generate(
    State(video): State<Arc<Video>>,
    Query(selector): Query<Selector>,
    mut headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let id = headers
        .get("x-request-id")
        .and_then(|h| h.to_str().ok())
        .filter(|s| safe_id(s))
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::now_v7().simple().to_string());
    if let Ok(h) = HeaderValue::from_str(&id) {
        headers.insert("x-request-id", h);
    }
    let resolution = match selector.resolve(&headers) {
        Ok(v) => v,
        Err(e) => return e.http(&id),
    };
    let lease = match video.realtime_admit(resolution, &[], resolution.is_some()) {
        Ok(l) => l,
        Err(e) => return e.http(&id),
    };
    upgrade
        .max_message_size(MAX_FRAME)
        .max_frame_size(MAX_FRAME)
        .on_upgrade(move |ws| serve(video, ws, lease, headers, id))
}

enum Object {
    Binary(Vec<(Mp, Mp)>),
    Text(serde_json::Map<String, Value>),
}
impl Object {
    fn read(frame: &Message) -> Result<Self, ()> {
        match frame {
            Message::Binary(b) => {
                let mut input = b.as_ref();
                match rmpv::decode::read_value_with_max_depth(&mut input, 64) {
                    Ok(Mp::Map(m)) if input.is_empty() => Ok(Self::Binary(m)),
                    _ => Err(()),
                }
            }
            Message::Text(t) => serde_json::from_str(t.as_str())
                .map(Self::Text)
                .map_err(|_| ()),
            _ => Err(()),
        }
    }
    fn string(&self, key: &str) -> Option<Option<&str>> {
        match self {
            Self::Binary(m) => m
                .iter()
                .find(|(k, _)| k.as_str() == Some(key))
                .map(|(_, v)| v.as_str()),
            Self::Text(m) => m.get(key).map(Value::as_str),
        }
    }
    fn remove(&mut self, key: &str) {
        match self {
            Self::Binary(m) => m.retain(|(k, _)| k.as_str() != Some(key)),
            Self::Text(m) => {
                m.remove(key);
            }
        }
    }
    fn set(&mut self, key: &str, value: &str) {
        self.remove(key);
        match self {
            Self::Binary(m) => m.push((key.into(), value.into())),
            Self::Text(m) => {
                m.insert(key.into(), value.into());
            }
        }
    }
    fn frame(self) -> Result<Message, Fault> {
        match self {
            Self::Binary(m) => {
                let mut out = Vec::new();
                rmpv::encode::write_value(&mut out, &Mp::Map(m)).map_err(|_| Fault::Gateway)?;
                Ok(Message::Binary(out.into()))
            }
            Self::Text(m) => Ok(Message::Text(Value::Object(m).to_string().into())),
        }
    }
}

fn sniff(frame: Message, selected: Option<&str>) -> Result<(&str, Message), Fault> {
    let mut m = Object::read(&frame).map_err(|_| Fault::Invalid("invalid_init"))?;
    if m.string("type") != Some(Some("init")) {
        return Err(Fault::Invalid("invalid_init"));
    }
    let resolution = match m.string("resolution") {
        None => return Ok((selected.unwrap_or("720p"), frame)),
        Some(Some("480p")) => "480p",
        Some(Some("720p")) => "720p",
        _ => return Err(Fault::Invalid("invalid_resolution")),
    };
    if selected.is_some_and(|r| r != resolution) {
        return Err(Fault::Invalid("invalid_resolution"));
    }
    // 'resolution' belongs to the pool; the single-instance strict schema does not accept it.
    m.remove("resolution");
    Ok((resolution, m.frame()?))
}

async fn first_data(ws: &mut WebSocket) -> Result<Option<Message>, Fault> {
    tokio::time::timeout(INIT_TIMEOUT, async {
        loop {
            match ws.recv().await {
                Some(Ok(m @ (Message::Binary(_) | Message::Text(_)))) => return Ok(Some(m)),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                Some(Err(_)) => return Err(Fault::Invalid("invalid_init")),
            }
        }
    })
    .await
    .map_err(|_| Fault::Timeout)?
}

enum DialError {
    Connect,
    Busy,
    Other,
}
async fn dial(s: &Slot, h: &HeaderMap) -> Result<Socket, DialError> {
    let w = &s.worker;
    let mut url = url::Url::parse(w.base_url()).map_err(|_| DialError::Other)?;
    let scheme = match url.scheme() {
        "http" => "ws",
        "https" => "wss",
        _ => return Err(DialError::Other),
    };
    url.set_scheme(scheme).map_err(|_| DialError::Other)?;
    url.set_path(&format!("{}{GENERATE}", url.path().trim_end_matches('/')));
    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|_| DialError::Other)?;
    if let Some(key) = w.api_key() {
        req.headers_mut().insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| DialError::Other)?,
        );
    }
    for name in ["x-request-id", "x-root-session-id", "x-turn-id"] {
        if let Some(v) = h.get(name) {
            req.headers_mut().insert(name, v.clone());
        }
    }
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME));
    match tokio::time::timeout(
        Duration::from_secs(5),
        connect_async_with_config(req, Some(cfg), true),
    )
    .await
    {
        Ok(Ok((s, _))) => Ok(s),
        Err(_) | Ok(Err(tokio_tungstenite::tungstenite::Error::Io(_))) => Err(DialError::Connect),
        Ok(Err(tokio_tungstenite::tungstenite::Error::Http(r)))
            if r.status() == StatusCode::TOO_MANY_REQUESTS =>
        {
            Err(DialError::Busy)
        }
        _ => Err(DialError::Other),
    }
}

fn to_wire(m: Message) -> Result<Wire, Fault> {
    Ok(match m {
        Message::Binary(b) => Wire::Binary(b),
        Message::Text(t) => Wire::Text(Bytes::from(t).try_into().map_err(|_| Fault::Gateway)?),
        Message::Ping(b) => Wire::Ping(b),
        Message::Pong(b) => Wire::Pong(b),
        Message::Close(c) => Wire::Close(c.map(|c| CloseFrame {
            code: c.code.into(),
            reason: c.reason.as_str().into(),
        })),
    })
}
fn from_wire(m: Wire) -> Result<Message, Fault> {
    Ok(match m {
        Wire::Binary(b) => Message::Binary(b),
        Wire::Text(t) => Message::Text(Bytes::from(t).try_into().map_err(|_| Fault::Gateway)?),
        Wire::Ping(b) => Message::Ping(b),
        Wire::Pong(b) => Message::Pong(b),
        Wire::Close(c) => Message::Close(c.map(|c| ws::CloseFrame {
            code: c.code.into(),
            reason: c.reason.as_str().into(),
        })),
        Wire::Frame(_) => return Err(Fault::Gateway),
    })
}

async fn serve(
    video: Arc<Video>,
    mut client: WebSocket,
    lease: Option<Lease>,
    headers: HeaderMap,
    id: String,
) {
    let mut bound = None;
    let result = async {
        let Some(frame) = first_data(&mut client).await? else {
            return Ok(());
        };
        let (resolution, first) = sniff(frame, lease.as_ref().map(|l| l.slot.resolution.as_str()))?;
        let mut lease = match lease {
            Some(lease) => lease,
            None => video.realtime_admit(Some(resolution), &[], true)?.ok_or(Fault::Down)?,
        };
        let mut excluded = Vec::new();
        let mut up = loop {
            match dial(&lease.slot, &headers).await {
                Ok(s) => break s,
                Err(DialError::Connect) => {
                    excluded.push(lease.slot.worker.url().to_owned());
                    lease = video
                        .realtime_admit(Some(&lease.slot.resolution), &excluded, true)
                        .ok()
                        .flatten()
                        .ok_or(Fault::Down)?;
                }
                Err(DialError::Busy) => return Err(Fault::Busy),
                Err(DialError::Other) => return Err(Fault::Gateway),
            }
        };
        let trace_id = |name: &str| {
            headers.get(name).and_then(|h| h.to_str().ok()).filter(|v| safe_id(v))
        };
        tracing::info!(
            request_id = %id,
            root_session_id = trace_id("x-root-session-id"),
            turn_id = trace_id("x-turn-id"),
            backend_id = lease.slot.worker.metadata().spec.labels.get("video.backend_id").map(String::as_str),
            resolution = %lease.slot.resolution,
            "Video session upstream selected"
        );
        up.send(to_wire(first)?).await.map_err(|_| Fault::Gateway)?;
        // The worker can return its own structured error before init_ack.
        relay(&video, &lease, &id, &mut client, &mut up, &mut bound).await
    }
    .await;
    if let Err(e) = result {
        e.send(&mut client, &id, bound.as_ref().map(|b| b.id.as_str()))
            .await;
    }
}

async fn relay<'a>(
    video: &'a Video,
    lease: &Lease,
    id: &str,
    client: &mut WebSocket,
    up: &mut Socket,
    bound: &mut Option<Binding<'a>>,
) -> Result<(), Fault> {
    let (mut uplink, mut downlink) = up.split();
    let (mut tx, mut rx) = client.split();
    let send = async {
        while let Some(Ok(m)) = rx.next().await {
            let closed = matches!(m, Message::Close(_));
            uplink.send(to_wire(m)?).await.map_err(|_| Fault::Gateway)?;
            if closed {
                return Ok(());
            }
        }
        Ok(())
    };
    let recv = async {
        let deadline = tokio::time::Instant::now() + video.upstream_init_timeout;
        loop {
            let frame = if bound.is_some() {
                downlink.next().await
            } else {
                tokio::time::timeout_at(deadline, downlink.next())
                    .await
                    .map_err(|_| Fault::Gateway)?
            };
            let Some(r) = frame else {
                return Err(Fault::Gateway);
            };
            let mut m = from_wire(r.map_err(|_| Fault::Gateway)?)?;
            let closed = matches!(m, Message::Close(_));
            if bound.is_none() && matches!(m, Message::Binary(_) | Message::Text(_)) {
                let mut o = Object::read(&m).map_err(|_| Fault::Gateway)?;
                if o.string("type") == Some(Some("init_ack")) {
                    let sid = o
                        .string("session_id")
                        .flatten()
                        .filter(|s| safe_id(s))
                        .ok_or(Fault::Gateway)?
                        .to_owned();
                    video.sessions.bind(&sid, &lease.slot)?;
                    *bound = Some(Binding {
                        sessions: &video.sessions,
                        id: sid,
                    });
                    o.set("resolution", &lease.slot.resolution);
                    o.set("request_id", id);
                    o.set("error_schema", "genesis.error.v1");
                    if let Some(name) = lease
                        .slot
                        .worker
                        .metadata()
                        .spec
                        .labels
                        .get("video.backend_id")
                    {
                        o.set("backend_id", name);
                    }
                    m = o.frame()?;
                }
            }
            if tx.send(m).await.is_err() || closed {
                return Ok(());
            }
        }
    };
    tokio::select! {result=send=>result,result=recv=>result}
}

async fn control(video: Arc<Video>, sid: String, action: &str, h: HeaderMap) -> Response {
    let Some(slot) = video.sessions.find(&sid) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"code":"SESSION_NOT_FOUND","dh_session_id":sid})),
        )
            .into_response();
    };
    let path = format!("/v1/realtime_video/sessions/{sid}/{action}");
    match upstream(&slot, reqwest::Method::POST, &path, &h)
        .timeout(Duration::from_secs(if action == "finish" {
            305
        } else {
            5
        }))
        .send()
        .await
    {
        Ok(r) => stream_response(r),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"code":"SESSION_UPSTREAM_UNAVAILABLE","dh_session_id":sid})),
        )
            .into_response(),
    }
}
async fn finish(State(v): State<Arc<Video>>, Path(sid): Path<String>, h: HeaderMap) -> Response {
    control(v, sid, "finish", h).await
}
async fn heartbeat(State(v): State<Arc<Video>>, Path(sid): Path<String>, h: HeaderMap) -> Response {
    control(v, sid, "health", h).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routers::video::pool::Health;
    use smg_worker::{
        connection::engine::NoConnector,
        identity::{basic::Worker, builder::BasicWorkerBuilder},
        worker::WorkerStatus,
    };

    #[test]
    fn init_without_resolution_preserves_the_wire_frame() {
        // Non-canonical encodings make accidental re-serialization visible.
        let raw = Bytes::from_static(b"\xde\x00\x01\xa4type\xa4init");
        for (selected, expected) in [(None, "720p"), (Some("480p"), "480p")] {
            let (res, message) = sniff(Message::Binary(raw.clone()), selected).unwrap();
            assert_eq!(res, expected);
            assert!(matches!(message, Message::Binary(b) if b.as_ptr() == raw.as_ptr()));
        }
        let text = r#"{ "type" : "init" }"#;
        let (_, message) = sniff(Message::Text(text.into()), Some("720p")).unwrap();
        assert!(matches!(message, Message::Text(t) if t.as_str() == text));
    }

    #[test]
    fn init_resolution_is_checked_then_removed() {
        let image = Mp::Binary(vec![0, 255, 128]);
        let msg = Object::Binary(vec![
            ("type".into(), "init".into()),
            ("resolution".into(), "480p".into()),
            ("image".into(), image.clone()),
        ])
        .frame()
        .unwrap();
        assert!(matches!(
            sniff(msg.clone(), Some("720p")),
            Err(Fault::Invalid("invalid_resolution"))
        ));
        for selected in [None, Some("480p")] {
            let (res, frame) = sniff(msg.clone(), selected).unwrap();
            assert_eq!(res, "480p");
            let Object::Binary(fields) = Object::read(&frame).unwrap() else {
                panic!("expected MessagePack map")
            };
            assert_eq!(
                fields,
                vec![
                    ("type".into(), "init".into()),
                    ("image".into(), image.clone())
                ]
            );
        }
        let msg = |s: &str| Message::Text(s.to_owned().into());
        let (_, frame) =
            sniff(msg(r#"{"type":"init","resolution":"720p"}"#), Some("720p")).unwrap();
        let Object::Text(fields) = Object::read(&frame).unwrap() else {
            panic!("expected JSON object")
        };
        assert_eq!(Value::Object(fields), json!({"type":"init"}));
        for value in [Value::Null, json!(480), json!("1080p")] {
            let invalid = json!({"type":"init","resolution":value}).to_string();
            assert!(matches!(
                sniff(msg(&invalid), Some("480p")),
                Err(Fault::Invalid("invalid_resolution"))
            ));
        }
        for bad in ["[]", "invalid", r#"{"type":"event"}"#] {
            assert!(matches!(
                sniff(msg(bad), Some("480p")),
                Err(Fault::Invalid("invalid_init"))
            ));
        }
    }

    fn endpoint(label: &str, resolution: &str, resource: &str) -> Arc<Slot> {
        let worker = BasicWorkerBuilder::<NoConnector>::new(format!("http://{label}.invalid"))
            .labels([("resource_group".into(), resource.into())].into())
            .build();
        worker.set_status(WorkerStatus::Ready);
        let slot = Arc::new(Slot::new(
            Arc::new(worker),
            resolution.into(),
            Api::Realtime,
        ));
        slot.update_probe(slot.snapshot(), Health::Free);
        slot
    }

    #[test]
    fn profiles_hold_their_shared_hardware_until_cleanup_finishes() {
        let video = Video::new(Duration::from_secs(1));
        let high = endpoint("high", "720p", "gpu-group");
        let low = endpoint("low", "480p", "gpu-group");
        video
            .slots
            .write()
            .extend([high.clone(), low.clone()].map(|s| (s.worker.url().to_owned(), s)));
        let lease = video
            .realtime_admit(Some("720p"), &[], true)
            .unwrap()
            .unwrap();
        assert!(matches!(
            video.realtime_admit(Some("480p"), &[], true),
            Err(Fault::Busy)
        ));
        drop(lease);
        high.update_probe(high.snapshot(), Health::Busy);
        assert!(matches!(
            video.realtime_admit(None, &[], false),
            Err(Fault::Busy)
        ));
        high.update_probe(high.snapshot(), Health::Free);
        let new = video
            .realtime_admit(Some("480p"), &[], true)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&new.slot, &low));
        drop(new);
        low.update_probe(low.snapshot(), Health::Free);
        // A job admitted outside SMG must also veto the sibling profile.
        high.update_probe(high.snapshot(), Health::Busy);
        assert!(matches!(
            video.realtime_admit(Some("480p"), &[], true),
            Err(Fault::Busy)
        ));
    }

    #[test]
    fn session_affinity_survives_release_and_expires() {
        let sessions = Sessions::default();
        let slot = endpoint("worker", "720p", "gpu-group");
        sessions.bind("owner", &slot).unwrap();
        assert!(sessions.bind("owner", &slot).is_err());
        assert!(Arc::ptr_eq(&sessions.find("owner").unwrap(), &slot));
        drop(Binding {
            sessions: &sessions,
            id: "owner".into(),
        });
        assert!(sessions.0.lock().active.is_empty());
        assert!(Arc::ptr_eq(&sessions.find("owner").unwrap(), &slot));
        sessions.0.lock().recent.get_mut("owner").unwrap().1 = Instant::now() - SESSION_TTL;
        assert!(sessions.find("owner").is_none());
    }
}
