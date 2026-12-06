use super::{
    pool::{Fault, OmniPool, Role},
    trace,
};
use axum::{
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, OriginalUri, Query, Request, State},
    http::{header, HeaderMap, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use futures::{stream, StreamExt};
use serde::{Deserialize, Serialize, Serializer};
use std::sync::{atomic::Ordering, Arc};

#[derive(Default, Deserialize)]
pub(super) struct Selector {
    pub model: Option<String>,
}
impl Selector {
    pub fn resolve<'a>(
        &'a self,
        headers: &'a HeaderMap,
        body: Option<&'a str>,
    ) -> Result<Option<&'a str>, Fault> {
        let header = headers
            .get("x-model")
            .map(|v| v.to_str().map_err(|_| Fault::Invalid))
            .transpose()?;
        let mut result = None;
        for m in [self.model.as_deref(), header, body].into_iter().flatten() {
            if m.is_empty() || result.is_some_and(|r| r != m) {
                return Err(Fault::Invalid);
            }
            result = Some(m);
        }
        Ok(result)
    }
}
pub(super) fn routes() -> Router<Arc<OmniPool>> {
    let mount = |path, role: Role| {
        Router::new()
            .route(path, post(submit))
            .layer(DefaultBodyLimit::max(role.limit()))
    };
    mount("/v1/action-recall", Role::Action)
        .merge(mount("/v1/task-classification", Role::Classifier))
        .merge(mount("/brain/v1/chat/completions", Role::Brain))
        .merge(mount("/omni/v1/chat/completions", Role::Reply))
}
#[derive(Deserialize)]
struct Fields<'a> {
    #[serde(borrow)]
    model: Option<std::borrow::Cow<'a, str>>,
}
fn body_model(bytes: &Bytes) -> Result<Fields<'_>, Fault> {
    serde_json::from_slice(bytes).map_err(|_| Fault::Invalid)
}
async fn submit(
    State(pool): State<Arc<OmniPool>>,
    OriginalUri(uri): OriginalUri,
    Query(selector): Query<Selector>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (role, path) = match uri.path() {
        "/v1/action-recall" => (Role::Action, "/v1/action-recall"),
        "/v1/task-classification" => (Role::Classifier, "/v1/task-classification"),
        "/brain/v1/chat/completions" => (Role::Brain, "/brain/v1/chat/completions"),
        _ => (Role::Reply, "/v1/chat/completions"),
    };
    if role == Role::Classifier {
        return classifier(&pool, path, &selector, &headers, body).await;
    }
    let fields = match body_model(&body) {
        Ok(f) => f,
        Err(f) => return f.into_response(),
    };
    let model = match selector.resolve(&headers, fields.model.as_deref()) {
        Ok(m) => m,
        Err(f) => return f.into_response(),
    };
    forward(&pool, role, path, model, &headers, body.clone()).await
}
#[derive(Deserialize, Serialize)]
struct ClassifierEnvelope {
    #[serde(skip_serializing)]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    media: Option<Vec<ClassifierMedia>>,
    #[serde(flatten)]
    fields: serde_json::Map<String, serde_json::Value>,
}

#[derive(Deserialize, Serialize)]
struct ClassifierMedia {
    #[serde(serialize_with = "pack_bytes")]
    payload: Vec<u8>,
    #[serde(flatten)]
    fields: serde_json::Map<String, serde_json::Value>,
}

fn pack_bytes<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes)
}

async fn classifier(
    pool: &OmniPool,
    path: &str,
    selector: &Selector,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let native = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| {
            let mime = v.trim();
            mime.eq_ignore_ascii_case("application/msgpack")
                || mime.eq_ignore_ascii_case("application/vnd.sglang-omni.msgpack")
        });
    if native {
        // The selector lives outside the native v7 envelope; pass binary media through unchanged.
        let model = match selector.resolve(headers, None) {
            Ok(m) => m,
            Err(e) => return e.into_response(),
        };
        return forward(pool, Role::Classifier, path, model, headers, body).await;
    }
    let Ok(envelope) = serde_json::from_slice::<ClassifierEnvelope>(&body) else {
        return Fault::Invalid.into_response();
    };
    let model = match selector.resolve(headers, envelope.model.as_deref()) {
        Ok(m) => m,
        Err(e) => return e.into_response(),
    };
    let Ok(packed) = rmp_serde::to_vec_named(&envelope) else {
        return Fault::Invalid.into_response();
    };
    forward(
        pool,
        Role::Classifier,
        path,
        model,
        headers,
        Bytes::from(packed),
    )
    .await
}
/// Dispatch before the typed LLM body/stream middleware to preserve Omni extension fields.
pub(crate) async fn dispatch_chat(
    State((pool, clocks)): State<(Arc<OmniPool>, crate::middleware::RequestBodyTimeouts)>,
    request: Request,
    next: Next,
) -> Response {
    if request.uri().path() != "/v1/chat/completions" {
        return next.run(request).await;
    }
    let forced = request
        .headers()
        .get("x-omni-role")
        .is_some_and(|v| v == "reply");
    if !forced && !pool.has_reply.load(Ordering::Acquire) {
        return next.run(request).await;
    }
    let selector = match Query::<Selector>::try_from_uri(request.uri()) {
        Ok(q) => q.0,
        Err(e) => return e.into_response(),
    };
    let selected = match selector.resolve(request.headers(), None) {
        Ok(m) => m,
        Err(e) => return e.into_response(),
    };
    let explicit = forced || selected.is_some_and(|m| pool.reply_model(m));
    let (request, outcome) = crate::middleware::body_timeout::timed(request, clocks);
    let (parts, body) = request.into_parts();
    // The outer RequestBodyLimitLayer enforces the configured global limit even for chunked bodies.
    let limit = if explicit {
        Role::Reply.limit()
    } else {
        usize::MAX
    };
    let bytes = match axum::body::to_bytes(body, limit).await {
        Ok(b) => b,
        Err(_) => {
            return crate::middleware::body_timeout::settled(
                clocks,
                &outcome,
                StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            )
        }
    };
    if let Ok(fields) = body_model(&bytes) {
        if explicit || fields.model.as_deref().is_some_and(|m| pool.reply_model(m)) {
            let model = match selector.resolve(&parts.headers, fields.model.as_deref()) {
                Ok(m) => m,
                Err(e) => return e.into_response(),
            };
            if bytes.len() > Role::Reply.limit() {
                return StatusCode::PAYLOAD_TOO_LARGE.into_response();
            }
            return forward(
                &pool,
                Role::Reply,
                "/v1/chat/completions",
                model,
                &parts.headers,
                bytes.clone(),
            )
            .await;
        }
    } else if explicit {
        return Fault::Invalid.into_response();
    }
    next.run(Request::from_parts(parts, Body::from(bytes)))
        .await
}
async fn forward(
    pool: &OmniPool,
    role: Role,
    path: &str,
    model: Option<&str>,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let mut lease = match pool.admit(role, model).await {
        Ok(l) => l,
        Err(f) => return f.into_response(),
    };
    let mut excluded = Vec::new();
    let trace = trace(headers);
    loop {
        let s = &lease.0;
        let mut req = s
            .worker
            .http_client()
            .post(s.url(path))
            .headers(trace.clone())
            .header(
                header::CONTENT_TYPE,
                if role == Role::Classifier {
                    "application/msgpack"
                } else {
                    "application/json"
                },
            )
            .body(body.clone());
        if let Some(key) = s.worker.api_key() {
            req = req.bearer_auth(key);
        }
        if let Some(accept) = headers.get(header::ACCEPT) {
            req = req.header(header::ACCEPT, accept);
        }
        match req.send().await {
            Ok(up) => {
                tracing::debug!(
                    worker = %s.worker.redacted_url(), role = role.name(),
                    request_id = ?trace.get("x-request-id"), "Omni HTTP upstream responded"
                );
                let status = up.status();
                let mut headers = HeaderMap::new();
                for name in [
                    "content-type",
                    "server-timing",
                    "cache-control",
                    "retry-after",
                    "x-request-id",
                ] {
                    for v in up.headers().get_all(name) {
                        headers.append(name, v.clone());
                    }
                }
                let stream = stream::unfold(
                    (up.bytes_stream(), lease),
                    |(mut chunks, lease)| async move {
                        chunks.next().await.map(|chunk| (chunk, (chunks, lease)))
                    },
                );
                let mut response = Response::new(Body::from_stream(stream));
                *response.status_mut() = status;
                *response.headers_mut() = headers;
                return response;
            }
            Err(e) if e.is_connect() => {
                excluded.push(s.worker.url().to_owned());
                drop(lease);
                lease = match pool.take(role, model, &excluded) {
                    Ok(l) => l,
                    Err(f) => return f.into_response(),
                };
            }
            Err(_) => return Fault::Upstream.into_response(),
        }
    }
}
