use std::{sync::Arc, time::Duration};

use super::{
    http::Selector,
    pool::{Fault, Lease, OmniPool, Role, Slot},
    trace,
};
use axum::{
    body::Bytes,
    extract::{
        ws::{self, Message, WebSocket, WebSocketUpgrade},
        OriginalUri, Query, State,
    },
    http::{HeaderMap, HeaderValue},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        protocol::{CloseFrame, WebSocketConfig},
        Error, Message as Wire,
    },
    MaybeTlsStream, WebSocketStream,
};

type Upstream = WebSocketStream<MaybeTlsStream<TcpStream>>;
pub(super) fn routes() -> Router<Arc<OmniPool>> {
    Router::new()
        .route("/v1/inference-session", get(upgrade))
        .route("/v1/timeline", get(upgrade))
        .route("/v1/action-recall", get(upgrade))
        .route("/v1/task-classification/realtime", get(upgrade))
        .route("/brain/v1/chat/completions/realtime", get(upgrade))
        .route("/v1/chat/completions/realtime", get(upgrade))
}

async fn upgrade(
    State(pool): State<Arc<OmniPool>>,
    OriginalUri(uri): OriginalUri,
    Query(selector): Query<Selector>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let path = uri.path();
    let role = match path {
        "/v1/inference-session" => Role::Gateway,
        "/v1/timeline" => Role::Timeline,
        "/v1/action-recall" => Role::Action,
        "/v1/task-classification/realtime" => Role::Classifier,
        "/brain/v1/chat/completions/realtime" => Role::Brain,
        _ => Role::Reply,
    };
    let model = match selector.resolve(&headers, None) {
        Ok(m) => m,
        Err(e) => return e.into_response(),
    };
    let ws = ws
        .max_message_size(role.limit())
        .max_frame_size(role.limit());
    let mut excluded = Vec::new();
    let trace = trace(&headers);
    let mut admission = pool.admit(role, model).await;
    loop {
        let lease = match admission {
            Ok(l) => l,
            Err(Fault::Busy) if role.short() => return ws.on_upgrade(reject_overload),
            Err(e) => return e.into_response(),
        };
        match dial(&lease.0, path, &trace).await {
            Ok(upstream) => return ws.on_upgrade(move |client| relay(client, upstream, lease)),
            Err(Dial::Connect) => {
                excluded.push(lease.0.worker.url().to_owned());
                drop(lease);
                admission = pool.take(role, model, &excluded);
            }
            Err(Dial::Fault(Fault::Busy)) if role.short() => return ws.on_upgrade(reject_overload),
            Err(Dial::Fault(f)) => return f.into_response(),
        }
    }
}
enum Dial {
    Connect,
    Fault(Fault),
}
async fn dial(slot: &Slot, path: &str, headers: &HeaderMap) -> Result<Upstream, Dial> {
    let mut url = url::Url::parse(&slot.url(path)).map_err(|_| Dial::Fault(Fault::Upstream))?;
    url.set_scheme(match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        _ => return Err(Dial::Fault(Fault::Upstream)),
    })
    .map_err(|_| Dial::Fault(Fault::Upstream))?;
    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|_| Dial::Fault(Fault::Upstream))?;
    req.headers_mut().extend(headers.clone());
    if let Some(key) = slot.worker.api_key() {
        req.headers_mut().insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {key}"))
                .map_err(|_| Dial::Fault(Fault::Upstream))?,
        );
    }
    let limit = slot.profile.role.limit();
    let cfg = WebSocketConfig::default()
        .max_message_size(Some(limit))
        .max_frame_size(Some(limit));
    match tokio::time::timeout(
        Duration::from_secs(5),
        connect_async_with_config(req, Some(cfg), true),
    )
    .await
    {
        Ok(Ok((ws, _))) => Ok(ws),
        Err(_) | Ok(Err(Error::Io(_))) => Err(Dial::Connect),
        Ok(Err(Error::Http(r))) if r.status() == 429 => Err(Dial::Fault(Fault::Busy)),
        _ => Err(Dial::Fault(Fault::Upstream)),
    }
}
fn to_up(m: Message) -> Option<Wire> {
    Some(match m {
        Message::Text(t) => Wire::Text(Bytes::from(t).try_into().ok()?),
        Message::Binary(b) => Wire::Binary(b),
        Message::Ping(b) => Wire::Ping(b),
        Message::Pong(b) => Wire::Pong(b),
        Message::Close(c) => Wire::Close(c.map(|c| CloseFrame {
            code: c.code.into(),
            reason: c.reason.as_str().into(),
        })),
    })
}
fn to_client(m: Wire) -> Option<Message> {
    Some(match m {
        Wire::Text(t) => Message::Text(Bytes::from(t).try_into().ok()?),
        Wire::Binary(b) => Message::Binary(b),
        Wire::Ping(b) => Message::Ping(b),
        Wire::Pong(b) => Message::Pong(b),
        Wire::Close(c) => Message::Close(c.map(|c| ws::CloseFrame {
            code: c.code.into(),
            reason: c.reason.as_str().into(),
        })),
        Wire::Frame(_) => return None,
    })
}
async fn relay(client: WebSocket, upstream: Upstream, _lease: Lease) {
    let (mut client_tx, mut client_rx) = client.split();
    let (mut up_tx, mut up_rx) = upstream.split();
    let send = async {
        while let Some(Ok(m)) = client_rx.next().await {
            let closed = matches!(m, Message::Close(_));
            let Some(m) = to_up(m) else { break };
            if up_tx.send(m).await.is_err() || closed {
                break;
            }
        }
    };
    let recv = async {
        while let Some(Ok(m)) = up_rx.next().await {
            let closed = matches!(m, Wire::Close(_));
            let Some(m) = to_client(m) else { break };
            if client_tx.send(m).await.is_err() || closed {
                break;
            }
        }
    };
    tokio::select! {_=send=>{},_=recv=>{}}
}
async fn data(ws: &mut WebSocket) -> Option<Message> {
    loop {
        match ws.recv().await? {
            Ok(m @ (Message::Text(_) | Message::Binary(_))) => return Some(m),
            Ok(Message::Ping(_) | Message::Pong(_)) => continue,
            _ => return None,
        }
    }
}
async fn control(ws: &mut WebSocket) -> Option<Value> {
    match data(ws).await? {
        Message::Text(t) => serde_json::from_slice(t.as_bytes()).ok(),
        _ => None,
    }
}
async fn send(ws: &mut WebSocket, event: &Value) -> Option<()> {
    ws.send(Message::Text(event.to_string().into())).await.ok()
}
async fn reject_overload(mut ws: WebSocket) {
    // The v2 client validates ready and each media acknowledgement before it can consume an error.
    let _ = tokio::time::timeout(Duration::from_secs(60), overloaded_exchange(&mut ws)).await;
}

async fn overloaded_exchange(ws: &mut WebSocket) -> Option<()> {
    let start = control(ws).await?;
    if start["type"] != "request.start" {
        return None;
    }
    let id = start["request_id"].as_str()?;
    send(
        ws,
        &json!({"type":"request.ready","contract_version":2,"request_id":id}),
    )
    .await?;
    loop {
        let mut event = control(ws).await?;
        if event["request_id"] != id {
            return None;
        }
        match event["type"].as_str()? {
            "input.media" => {
                let Message::Binary(bytes) = data(ws).await? else {
                    return None;
                };
                if event["payload_bytes"].as_u64()? != bytes.len() as u64 {
                    return None;
                }
                event["type"] = "input.media.ack".into();
                send(ws, &event).await?;
            }
            "request.commit" => {
                send(ws, &json!({"type":"error","request_id":id,"code":"overloaded","detail":"All matching omni workers are at capacity"})).await?;
                ws.send(Message::Close(Some(ws::CloseFrame {
                    code: 1013,
                    reason: "overloaded".into(),
                })))
                .await
                .ok()?;
                return Some(());
            }
            "request.cancel" => {
                return send(ws, &json!({"type":"request.cancelled","request_id":id})).await;
            }
            _ => return None,
        }
    }
}
