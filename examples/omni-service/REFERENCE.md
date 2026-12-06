# SGLang-Omni Routing Reference

Complete registration, load-scheduling, health-probe, HTTP transcoding, and Worker v2 WebSocket specification for `model_gateway/src/routers/omni/`.

## 1. Worker Registration and Discovery

Omni workers register via `POST /workers` on the admin listener (`:30001`) with `runtime_type: "external"` and `connection_mode: "http"`.

| Field / Label | Required | Allowed Values | Behavior |
| --- | --- | --- | --- |
| `url` | Yes | `http(s)://host:port[/brain]` | Base URL of one worker replica. For `omni.role = "brain"`, SMG accepts either `http://host:port` or `http://host:port/brain` and normalizes `/brain/...` paths automatically without duplicating `/brain`. |
| `api_key` | Optional | Raw token string | Sent as `Authorization: Bearer <api_key>` on 250 ms health probes, HTTP forwards, and WebSocket handshakes. |
| `labels["omni.role"]` | Yes | `"gateway"`, `"timeline"`, `"action"`, `"reply"`, `"classifier"`, `"brain"` | Assigns the worker to its role pool. Cannot be combined with `video.api` or `video.resolution` on the same worker. |
| `labels["omni.max_concurrency"]` | Optional | Positive integer string (`"1"`, `"2"`, ...) | Overrides the role's default capacity (`gateway=8`, `classifier=8`, `reply=4`, `action=2`, `brain=2`, `timeline=1`). |
| `labels["omni.model"]` | Optional | Non-empty string without control chars | Optional model tag matched by `?model=`, `X-Model`, or HTTP JSON `model`. |

### Isolation from Standard LLM Pools

- **Model discovery (`DiscoverModelsStep`)**: Synthesizes a `ModelCard` from `omni.model` (or `omni-{role}` when omitted) without probing `GET /v1/models`.
- **LLM pool exclusion (`snapshot.rs`)**: Workers carrying `omni.role` are excluded from the standard LLM `RoutingPool` so generic `/v1/chat/completions` policies never accidentally schedule LLM traffic onto Omni stages.
- **Core health alignment (`CreateExternalWorkersStep`)**: Automatically rewrites SMG's base worker health check endpoint to `/brain/health` when `omni.role == "brain"` and `url` does not already end in `/brain`.

---

## 2. Dual-Source Load Scheduling and Leases

### Effective Load and Candidate Ordering

For each registered `Slot`, SMG tracks two concurrency signals:
- `active`: Local atomic count (`Arc<AtomicUsize>`) of leases currently held by SMG for in-flight HTTP streams and open WebSockets.
- `reported`: Latest active task/request count extracted from the backend's 250 ms health JSON response.

```text
effective_load = max(active, reported)
```

Using `max(active, reported)` prevents burst over-admission between 250 ms health polls (`active` increments immediately via CAS) while also respecting traffic that reaches the backend outside this SMG instance (`reported`).

A replica is eligible when `ready == true` (last role-specific probe succeeded), SMG core worker health is healthy, its circuit breaker is `Closed`, and `effective_load < capacity`. Eligible candidates are sorted by:

1. **Lowest fractional utilization (`effective_load / capacity`)**: Compared exactly as `(load_a as u128 * cap_b as u128).cmp(&(load_b as u128 * cap_a as u128))`. Every idle replica (`effective_load == 0`) sorts ahead of every occupied replica regardless of capacity differences.
2. **Longest-Idle-First (`last_idle` ascending)**: Among replicas tied on utilization (including all idle replicas), chooses the replica whose `last_idle` timestamp is oldest. `last_idle` updates whenever `active` drops to `0` while `reported == 0`, or when `reported` drops to `0` while `active == 0`.
3. **Deterministic URL tie-breaker**: Lexical order of `worker.url()`.

SMG acquires the first candidate in sorted order whose lock-free `compare_exchange_weak` succeeds while `max(active, reported) < capacity`.

### Lease Lifetime and Re-Registration Continuity

- **WebSocket routes**: The `Lease` is moved into the bidirectional `relay` task and held until either side closes or drops the connection.
- **HTTP routes (including SSE)**: The `Lease` is embedded inside the response body stream (`stream::unfold`) and held until the upstream response stream yields EOF or the client cancels/drops the response stream.
- **URL lease continuity**: `OmniPool` retains `Weak<AtomicUsize>` counters keyed by Worker URL while any `Lease` remains alive. If an operator removes and re-registers the same URL while existing connections are still draining, the new `Slot` inherits the live `Arc<AtomicUsize>` so active connections continue counting against `capacity`.

### Bounded Admission Queue (`--omni-queue-size`)

When `take()` returns `Fault::Busy` (at least one matching worker is healthy, and all healthy matching workers are at capacity):
- **Long-lived session roles (`gateway`, `timeline`)**: Never wait; reject immediately with `Fault::Busy`.
- **Short-lived roles (`action`, `reply`, `classifier`, `brain`)**: Acquire one permit from the role's bounded `Semaphore` (`--omni-queue-size`, or `0` when `--worker-overload-shed` is set) and await `watch::Receiver::changed()` notifications (fired on lease drop or health load decrease) up to `--queue-timeout-secs`. Queue overflow or timeout returns `Fault::Busy`.
- **Zero healthy replicas**: Returns `Fault::Down` (`503`) immediately without entering the queue.

---

## 3. Role-Specific Health and Load Probes

Each `Slot` spawns a background monitor polling every **`250 ms`** with a **`2 s`** HTTP timeout (attaching `Authorization: Bearer <api_key>` when configured). Non-`200` responses, transport timeouts, or schema mismatches mark `ready = false`.

| Role | Probe Path | Readiness Predicate | Extracted `reported` Load |
| --- | --- | --- | --- |
| `reply` | `GET /health` | `body["status"] == "healthy"` **and** `body["running"] == true` | `body["pending_completions"]` (`u64`) if present; else `body["request_states"]` JSON object length (`0` if absent). |
| `action` | `GET /health` | `body["ok"] == true` | `body["runtime"]["workload_admission"]["inflight"]` (`u64`, `0` if absent). |
| `brain` | `GET /brain/health` | `body["ok"] == true` | `body["admission"]["active"]` (`u64`, `0` if absent). |
| `gateway` | `GET /health` | `body["ok"] == true` | `0` (concurrency governed by local `active` leases). |
| `timeline` | `GET /health` | `body["ok"] == true` | `0` (concurrency governed by local `active` leases). |
| `classifier` | `GET /health` | `body["ok"] == true` | `0` (concurrency governed by local `active` leases). |

---

## 4. HTTP Routing and Wire Translation

### HTTP Endpoints and Upstream Path Mapping

| SMG Client Path | Role | Upstream Worker Path | Body Limit | Upstream `Content-Type` |
| --- | --- | --- | ---: | --- |
| `POST /v1/action-recall` | `action` | `POST /v1/action-recall` | `128 MiB` | `application/json` |
| `POST /v1/task-classification` | `classifier` | `POST /v1/task-classification` | `128 MiB` | `application/msgpack` |
| `POST /brain/v1/chat/completions` | `brain` | `POST /brain/v1/chat/completions` | `64 MiB` | `application/json` |
| `POST /omni/v1/chat/completions` | `reply` | `POST /v1/chat/completions` | `64 MiB` | `application/json` |
| `POST /v1/chat/completions` *(conditional)* | `reply` | `POST /v1/chat/completions` | `64 MiB` (capped by `--max-payload-size`) | `application/json` |

All dedicated Omni HTTP routes apply `RequestBodyTimeouts::stall_only()`, preventing slow-upload clocks designed for small JSON prompts from cutting off large multimodal media uploads that are actively making progress.

### Model Selector Resolution

HTTP routes inspect `?model=`, header `X-Model`, and (for JSON bodies) top-level `"model"`:
- Every non-null selector supplied on a request must be non-empty and **identical**; mismatches or empty strings return `400 {"error": "invalid_request"}`.
- If a model is resolved, only workers registered with `labels["omni.model"] == model` are eligible; if omitted, all healthy workers of that role are eligible.

### `/v1/chat/completions` Coexistence Middleware (`dispatch_chat`)

`dispatch_chat` runs ahead of SMG's typed OpenAI deserialization and stream layers on `POST /v1/chat/completions`:
1. **Zero-overhead bypass**: When `X-Omni-Role: reply` is absent and `pool.has_reply` is `false`, the request passes straight to standard LLM routing without reading the body.
2. **Explicit or body-matched dispatch**: Enters the `reply` pool if `X-Omni-Role: reply` is set, if `?model=` / `X-Model` names a registered `reply` worker's `omni.model`, or if the JSON body's `"model"` matches a registered `reply` worker's `omni.model`.
3. **Extension preservation**: Forwards the raw JSON bytes verbatim to `/v1/chat/completions` on the selected `reply` worker so SGLang-Omni multimodal/turn extension fields are never stripped by strict OpenAI structs.
4. **Difference vs `POST /omni/v1/chat/completions`**: `/v1/chat/completions` sits behind the outer `typed_routes` stack (`--max-payload-size`, priority admission, and WASM hooks if configured) and requires a `reply` model match or `X-Omni-Role: reply`. `POST /omni/v1/chat/completions` routes unconditionally to `reply` (even without `omni.model` labels) under the dedicated session-route stack.

### Classifier Dual-Mode Payload Handling (`POST /v1/task-classification`)

Upstream `Classifier` HTTP workers require v7 MessagePack (`application/msgpack`):
- **Native MessagePack passthrough**: When incoming `Content-Type` (ignoring parameters) is `application/msgpack` or `application/vnd.sglang-omni.msgpack`, SMG resolves optional model selection from `?model=` / `X-Model` only and forwards `body` untouched without decoding binary media.
- **JSON-to-MessagePack transcoding**: For JSON requests, SMG parses top-level `"model"` (for routing only; omitted from the upstream MessagePack map), converts each `media[].payload` JSON array of byte integers (`0..=255`) into a true MessagePack `bin` byte array (`serialize_bytes`), preserves all remaining envelope and media fields, and serializes the map with `rmp_serde::to_vec_named`.

### Connect-Error Retry and Header Forwarding

- **Pre-body connect retry**: If `reqwest` fails with `e.is_connect()` (TCP connection refused/reset before request transmission), SMG drops the failed lease, adds that worker URL to `excluded`, and immediately calls `pool.take(role, model, &excluded)` to retry on the next healthy replica without re-entering the wait queue. Post-connect errors return `502 {"error": "upstream_error"}` without retrying.
- **Request headers forwarded**: `X-Request-Id` (preserved if present, otherwise generated as a hyphenated UUIDv7), `X-Root-Session-Id`, `X-Turn-Id`, and `Accept`.
- **Response headers forwarded**: `Content-Type`, `Server-Timing`, `Cache-Control`, `Retry-After`, and `X-Request-Id`.

---

## 5. WebSocket Relay and Worker v2 Overload Handshake

### WebSocket Endpoints

| SMG Client Path | Role | Frame / Message Limit | Saturation Behavior (`Fault::Busy`) |
| --- | --- | ---: | --- |
| `GET /v1/inference-session` | `gateway` | `64 MiB` | Pre-upgrade HTTP `429 {"error": "overloaded"}` |
| `GET /v1/timeline` | `timeline` | `16 MiB` | Pre-upgrade HTTP `429 {"error": "overloaded"}` |
| `GET /v1/action-recall` | `action` | `128 MiB` | Upgrades WS -> Worker v2 `overloaded_exchange` (`1013`) |
| `GET /v1/task-classification/realtime` | `classifier` | `128 MiB` | Upgrades WS -> Worker v2 `overloaded_exchange` (`1013`) |
| `GET /brain/v1/chat/completions/realtime` | `brain` | `64 MiB` | Upgrades WS -> Worker v2 `overloaded_exchange` (`1013`) |
| `GET /v1/chat/completions/realtime` | `reply` | `64 MiB` | Upgrades WS -> Worker v2 `overloaded_exchange` (`1013`) |

SMG dials upstream `ws(s)://<worker><path>` with a **`5 s`** connect timeout, forwarding `X-Request-Id` (generated if absent), `X-Root-Session-Id`, `X-Turn-Id`, and `Authorization: Bearer <api_key>`. On TCP/timeout connect failure (`Dial::Connect`), SMG excludes that URL and retries another available replica via `pool.take`. If an upstream worker rejects the handshake with HTTP `429`, short-lived roles transition into `overloaded_exchange`.

### Why Saturated Worker v2 Pools Upgrade Before Rejecting

`InferenceGateway` distinguishes **stage unavailability** from **retryable stage overload**:
- If a WebSocket handshake fails with HTTP `503` (or if the server sends an error before acknowledging `request.start` and declared `input.media` frames), `InferenceGateway` marks the upstream stage unavailable or raises a protocol failure.
- When **zero healthy replicas** exist (`Fault::Down`), SMG intentionally returns HTTP **`503 Service Unavailable`** before WebSocket upgrade so `InferenceGateway` detects stage unavailability immediately.
- When healthy replicas exist but all are at capacity (`Fault::Busy` on `action`, `reply`, `classifier`, or `brain`), SMG upgrades the WebSocket and runs `overloaded_exchange` (bounded by a **`60 s`** overall timeout):

```mermaid
sequenceDiagram
    participant IGW as InferenceGateway (Worker v2 Client)
    participant SMG as SMG (overloaded_exchange)

    Note over IGW,SMG: Healthy pool at capacity -> 101 Switching Protocols
    alt Empty availability probe
        IGW->>SMG: Close / EOF
        Note over SMG: Exits cleanly
    else Worker v2 stage request
        IGW->>SMG: Text {"type": "request.start", "request_id": "<id>", ...}
        SMG->>IGW: Text {"type": "request.ready", "contract_version": 2, "request_id": "<id>"}
        loop Zero or more media attachments
            IGW->>SMG: Text {"type": "input.media", "request_id": "<id>", "payload_bytes": N, ...}
            IGW->>SMG: Binary (<N bytes>)
            SMG->>IGW: Text {"type": "input.media.ack", "request_id": "<id>", "payload_bytes": N, ...}
        end
        alt Client commits request
            IGW->>SMG: Text {"type": "request.commit", "request_id": "<id>"}
            SMG->>IGW: Text {"type": "error", "request_id": "<id>", "code": "overloaded", "detail": "All matching omni workers are at capacity"}
            SMG->>IGW: Close(1013, "overloaded")
        else Client cancels before commit
            IGW->>SMG: Text {"type": "request.cancel", "request_id": "<id>"}
            SMG->>IGW: Text {"type": "request.cancelled", "request_id": "<id>"}
        end
    end
```

---

## 6. Error and Status Code Summary

| Condition | HTTP Status | HTTP Body | Headers | Short-Lived WS Behavior |
| --- | --- | --- | --- | --- |
| Invalid JSON, bad UTF-8 header, conflicting `model` selectors, invalid Classifier JSON media | `400 Bad Request` | `{"error": "invalid_request"}` | — | Pre-upgrade `400` if query/`X-Model` invalid |
| Request body exceeds role limit (`64 MiB` / `128 MiB`) or `--max-payload-size` | `413 Payload Too Large` | Empty / Axum limit response | — | WS frame > role limit closes connection |
| All healthy matching workers at capacity (and queue full/timed out/disabled) | `429 Too Many Requests` | `{"error": "overloaded"}` | `Retry-After: 1` | Worker v2 `error(code="overloaded")` + Close `1013` (`gateway`/`timeline`: pre-upgrade `429`) |
| Upstream error after connect, or no fallback left after connect failure | `502 Bad Gateway` | `{"error": "upstream_error"}` | — | Pre-upgrade `502` on dial failure |
| No registered or healthy worker matches `(role, model)` | `503 Service Unavailable` | `{"error": "unavailable"}` | `Retry-After: 1` | Pre-upgrade `503` |
