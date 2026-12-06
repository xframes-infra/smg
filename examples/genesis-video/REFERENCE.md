# Genesis Video Routing Reference

Complete protocol, worker registration, health-probe, and state-machine specification for `model_gateway/src/routers/video/`.

## 1. Worker Registration Contract

Video workers register on the control-plane listener (`POST /workers`) with `runtime_type: "external"` and `connection_mode: "http"`.

| Field / Label | Required | Allowed Values | Behavior |
| --- | --- | --- | --- |
| `url` | Yes | `http://host:port` or `https://host:port` | Unique base URL of one single-instance Worker. Re-registering an existing URL while its previous lease is still held keeps the old slot draining off the admission list until cleanup completes. |
| `api_key` | Recommended | Raw token string | Sent by SMG as `Authorization: Bearer <api_key>` on `/health`, WebSocket handshakes, and HTTP requests. |
| `labels["video.resolution"]` | Yes | `"480p"`, `"720p"` | Selects the resolution pool. Must be paired with `video.api`. |
| `labels["video.api"]` | Yes | `"realtime"`, `"offline"`, `"openai"` | Maps to internal `Api::Realtime`, `Api::Genesis` (Genesis JSON offline), or `Api::OpenAi` (OpenAI-compatible offline). |
| `labels["video.backend_id"]` | Optional | Identifier string | Injected into `init_ack.backend_id` on Realtime WebSockets and emitted in `Video session upstream selected` structured logs. |
| `labels["resource_group"]` | Optional | Group identifier string | Mutual-exclusion key across Realtime slots sharing physical GPUs or DiT ranks. Cannot be combined with `omni.*` labels on the same worker. |

### Model Discovery Bypass

During `DiscoverModelsStep`, workers carrying valid `video.*` labels bypass upstream `GET /v1/models` probing and synthesize a single `ModelCard` named `genesis-480p` or `genesis-720p`. Video workers are isolated from the standard LLM routing pool.

---

## 2. Slot Lifecycle and Two-Phase Drain

Each registered URL owns one `Slot` backed by an `AtomicU64` packing a **60-bit monotonic generation counter** and a **4-bit state** (`MASK = 15`). Every state transition increments the generation via `compare_exchange`, ensuring a delayed `/health` response can never clobber a newer lease cycle.

```mermaid
stateDiagram-v2
    [*] --> UNAVAILABLE
    UNAVAILABLE --> IDLE : Health::Free
    UNAVAILABLE --> WARMING : Health::Warming
    UNAVAILABLE --> WORKER_BUSY : Health::Busy
    UNAVAILABLE --> FAILED : Health::Failed

    WARMING --> IDLE : Health::Free
    FAILED --> IDLE : Health::Free
    WORKER_BUSY --> IDLE : Health::Free

    IDLE --> LEASED : acquire() CAS (Longest-Idle-First)
    IDLE --> WORKER_BUSY : Health::Busy (external work)
    IDLE --> UNAVAILABLE : Health::Unavailable

    LEASED --> DRAINING : Drop(Lease) on WS close / job terminal
    LEASED --> UNKNOWN_JOB : Lease::unknown_submission()

    DRAINING --> IDLE : Health::Free (within 90s)
    DRAINING --> UNAVAILABLE : >= 90s non-free (drain timeout)

    UNKNOWN_JOB --> UNKNOWN_JOB_FREE_ONCE : >= 15s cooldown + 1st Health::Free
    UNKNOWN_JOB --> WORKER_BUSY : >= 15s cooldown + Health::Busy
    UNKNOWN_JOB_FREE_ONCE --> IDLE : 2nd consecutive Health::Free
    UNKNOWN_JOB_FREE_ONCE --> WORKER_BUSY : Health::Busy
    UNKNOWN_JOB_FREE_ONCE --> UNKNOWN_JOB : Unavailable / Warming / Failed
```

### Timing Constants and Selection Policy

| Constant | Value | Meaning |
| --- | --- | --- |
| `PROBE_INTERVAL` | `250 ms` | Background `/health` poll cadence per slot (`2 s` HTTP timeout per probe). Suppressed while state is `LEASED` or during the `UNKNOWN_JOB` cooldown window. |
| `RELEASE_TIMEOUT` | `90 s` | Maximum duration a slot stays in `DRAINING` without a `Health::Free` probe (and maximum duration the offline tracker tolerates missing job status) before transitioning to `UNAVAILABLE`. |
| `RECONCILE_COOLDOWN` | `15 s` | Mandatory quiet period in `UNKNOWN_JOB` before SMG begins reconciliation probes, giving an ambiguously delivered `POST /v1/videos` time to appear in worker state. |
| Idle Ordering | Oldest `last_idle` first | `pool::acquire` sorts eligible `IDLE` candidates by ascending `last_idle` timestamp (Longest-Idle-First) and acquires via atomic CAS. |

### Shared Hardware Exclusion (`resource_group`)

When a slot carries `labels["resource_group"] = G`, `realtime_admit` holds the slot table lock across candidate filtering and CAS acquisition. Any slot in group `G` whose state is `LEASED`, `DRAINING`, `WORKER_BUSY`, `UNKNOWN_JOB`, or `UNKNOWN_JOB_FREE_ONCE` vetoes all sibling profiles in group `G` with `429 SERVING_BUSY` (`ws_close_code: 1013`)—including out-of-band jobs detected via `WORKER_BUSY`.

---

## 3. Upstream Health Probe Contract (`GET /health`)

A slot is eligible for probing only when SMG's core worker health check is healthy and its circuit breaker is `Closed` (except during active `DRAINING` / `UNKNOWN_JOB` reconciliation after admin removal, which continues probing until release completes).

### Genesis Rich Health (`video.api = realtime` or `offline`)

Upstream `GET /health` must return `200 OK` with JSON:

```json
{
  "status": "ready",
  "active_sessions": 0,
  "admission_busy": false,
  "supported_sizes": ["480x848", "848x480"]
}
```

Evaluation order in `probe()`:
1. **480p Realtime orientation invariant**: If `video.api == "realtime"` and `video.resolution == "480p"`, `supported_sizes` must contain `"480x848"` and `"848x480"` and no other entries; otherwise `Health::Unavailable`.
2. `status` in `{"failed", "gateway_cleanup_failed"}` -> `Health::Failed`.
3. `active_sessions > 0` -> `Health::Busy`.
4. `status != "ready"` -> `Health::Warming`.
5. `admission_busy`:
   - `Some(true)` -> `Health::Busy`
   - `Some(false)` -> `Health::Free`
   - `None` (field omitted/`null`) -> `Health::Free` for `realtime`, **`Health::Unavailable` for `offline`** (`video.api = offline` requires explicit `admission_busy: false`).

### OpenAI Video Health & Inventory (`video.api = openai`)

Plain OpenAI-compatible workers do not expose `active_sessions` on `/health`:
- In steady-state `IDLE`, `GET /health` returning `200 OK` maps to `Health::Free`.
- Whenever the slot is in `UNAVAILABLE`, `WORKER_BUSY`, `DRAINING`, or `UNKNOWN_JOB` / `UNKNOWN_JOB_FREE_ONCE` (including initial registration after a gateway restart), SMG reconciles active work by paging `GET /v1/videos?limit=100` (`&after={last_id}`, `3 s` timeout per page). Any job whose `state` or `status` is not in `{"completed", "failed", "cancelled", "canceled", "deleted"}` yields `Health::Busy`; an empty/all-terminal inventory yields `Health::Free`.

---

## 4. Realtime Video Protocol

### Endpoints

| Method & Path | Upstream Timeout | Description |
| --- | --- | --- |
| `GET /v1/realtime_video/generate` | `5 s` WS connect; `--request-timeout-secs` until `init_ack` | Upgrades to WebSocket (`64 MiB` max message/frame size, uncompressed binary/text relay). |
| `POST /v1/realtime_video/sessions/{sid}/health` | `5 s` | Forwards session heartbeat to the Worker bound to `{sid}`. |
| `POST /v1/realtime_video/sessions/{sid}/finish` | `305 s` | Forwards graceful session termination to the Worker bound to `{sid}`. |

### Resolution Selection and `init` Handling

Callers may specify resolution during the HTTP upgrade handshake and/or inside the first WebSocket message (`init`):
- **Handshake selectors**: `?resolution=`, `?model=`, `X-Resolution`, `X-Model`. Accepted values are `"480p"`, `"720p"`, and (for `model` / `X-Model`) `"genesis-480p"`, `"genesis-720p"`. All present selectors must resolve to the same resolution or SMG rejects the handshake with HTTP `400 REQUEST_INVALID`.
- **Pre-upgrade check**:
  - When a handshake selector is present, SMG reserves an idle `Lease` **before** returning `101 Switching Protocols`. If none is available, SMG returns an HTTP JSON `genesis.error.v1` response immediately (`429` or `503` with `Retry-After: 1`).
  - When no handshake selector is present, SMG verifies at least one eligible idle Realtime worker exists before upgrading, deferring lease reservation until `init` is read.
- **First-frame `init` validation (`INIT_TIMEOUT = 10 s`)**:
  - After upgrading, SMG reads the first data frame (`Ping`/`Pong` frames are ignored; clean client close before `init` releases any pre-reserved lease without dialing upstream).
  - The frame must be a MessagePack map (max nesting depth 64) or JSON object with `"type": "init"`.
  - **Without `init.resolution`**: Uses the handshake resolution (defaulting to `"720p"` if none was given) and forwards the client's original `init` frame **byte-for-byte** without re-serialization.
  - **With `init.resolution`**: Must be `"480p"` or `"720p"` and must match any handshake selector; SMG **removes `"resolution"`** from the map before forwarding so single-instance Workers with strict schemas accept it.
- **Upstream dial & connect failover**: SMG dials `ws(s)://<worker>/v1/realtime_video/generate` (`5 s` timeout). If TCP/TLS connection setup fails before `init` is transmitted, SMG excludes that Worker URL and acquires another idle slot of the same resolution.
- **`init_ack` enrichment & session binding**: On the first upstream message with `"type": "init_ack"`, SMG validates `session_id` (`[A-Za-z0-9_-]{1,128}`), binds `session_id -> Slot` in `Sessions` (kept while active plus a **128-entry, 1-hour LRU** after WebSocket close), and writes `"resolution"`, `"request_id"`, `"error_schema": "genesis.error.v1"`, and `"backend_id"` (when `video.backend_id` is set) into `init_ack`.

### `genesis.error.v1` Error Envelope and Close Codes

Pre-upgrade failures return HTTP JSON; post-upgrade failures emit a MessagePack binary `error` frame followed by a WebSocket `Close` frame:

```json
{
  "type": "error",
  "code": "SERVING_BUSY",
  "legacy_code": "server_busy",
  "message": "All matching serving slots are occupied.",
  "error_info": {
    "schema": "genesis.error.v1",
    "code": "SERVING_BUSY",
    "message": "All matching serving slots are occupied.",
    "cause_code": "SERVING_BUSY",
    "origin": "serving",
    "stage": "serving_admission",
    "retryable": true,
    "session_usable": false,
    "instance_restart_required": false,
    "cause_chain": [],
    "cleanup_errors": [],
    "incident_id": "019...",
    "request_id": "...",
    "session_id": null,
    "job_id": null,
    "backend_id": null,
    "ws_close_code": 1013
  }
}
```

| Fault Condition | `code` | `legacy_code` | HTTP Status | WS Close | `retryable` | `instance_restart_required` |
| --- | --- | --- | --- | --- | --- | --- |
| Bad selector / malformed `init` | `REQUEST_INVALID` | `invalid_resolution` / `invalid_init` | `400` | `1008` | `false` | `false` |
| No `init` within 10s | `INIT_TIMEOUT` | `init_timeout` | `408` | `1008` | `false` | `false` |
| No worker registered for resolution | `RESOLUTION_UNAVAILABLE` | `resolution_unavailable` | `503` | `1008` | `false` | `false` |
| All matching slots/groups occupied | `SERVING_BUSY` | `server_busy` | `429` | `1013` | `true` | `false` |
| Worker warming (`status != "ready"`) | `DIT_NOT_READY` | `server_busy` | `503` | `1013` | `true` | `false` |
| Worker failed (`failed` / `gateway_cleanup_failed`) | `DIT_NOT_READY` | `server_busy` | `503` | `1013` | `false` | `true` |
| All workers unhealthy / unreachable | `SERVING_UPSTREAM_UNAVAILABLE` | `server_busy` | `503` | `1013` | `true` | `false` |
| Upstream protocol / relay / `init_ack` error | `SERVING_UPSTREAM_UNAVAILABLE` | `generation_error` | `502` | `1011` | `false` | `false` |

HTTP `429` and `503` responses include `Retry-After: 1`. Session control routes (`/health`, `/finish`) return `404 {"code": "SESSION_NOT_FOUND", "dh_session_id": "<sid>"}` or `503 {"code": "SESSION_UPSTREAM_UNAVAILABLE", "dh_session_id": "<sid>"}`.

---

## 5. Offline Video Protocol

### Endpoints and API Classification

| Method & Path | Target Pool | Behavior |
| --- | --- | --- |
| `POST /v1/videos` | `offline` or `openai` | Classifies `multipart/form-data` as `openai`; JSON with `image_base64` or `audio_base64` as `offline` (rewriting JSON `model` to `"480p"` or `"720p"`); other JSON as `openai`. Defaults to `720p` when no selector is supplied. |
| `GET /v1/jobs/{id}` | Owning worker (`offline`) | Proxies status JSON (`1 MiB` max status JSON); notifies tracker immediately when terminal. |
| `GET /v1/videos/{id}` | Owning worker (`openai`) | Proxies status JSON; notifies tracker immediately when terminal. |
| `DELETE /v1/videos/{id}` | Owning worker | Streams cancellation/deletion response from owning worker. |
| `GET /v1/videos/{id}/content` | Owning worker | Streams binary media payload with zero buffering (`120 s` upstream response header timeout). |

### Queueing, Retry Boundary, and Affinity

1. **Wait Queue (`WaitQueue`)**: Enabled when `--video-queue-size > 0` and `--worker-overload-shed` is off. Maintains 4 independent FIFO heads (`{480p, 720p} x {offline, openai}`) sharing `--video-queue-size` total permits bounded by `--queue-timeout-secs`. Dropping a waiting client HTTP connection immediately releases its queue slot.
2. **Detached Submission & Retry Rule**: Once a `Lease` is acquired, `submit` runs in a spawned task so an HTTP caller disconnecting mid-POST cannot leak or prematurely drop the lease.
   - **Connect error (`e.is_connect()`)**: Guaranteed no bytes reached the worker; SMG excludes that URL and tries another idle slot in the same pool.
   - **Post-connect error, HTTP `5xx`, unreadable/non-JSON `2xx` body, invalid `id`, or duplicate active `id`**: Calls `lease.unknown_submission()` -> `502 SERVING_UPSTREAM_UNAVAILABLE` without retrying, entering the 15-second `UNKNOWN_JOB` quarantine.
   - **HTTP `4xx` from worker**: Streams the error response back and drops the lease into normal `DRAINING`.
3. **Background Job Tracking (`track`)**: Holds the `Lease` until `GET /v1/jobs/{id}` (Genesis) or `GET /v1/videos/{id}` (OpenAI) returns `state`/`status` in `{"completed", "failed", "cancelled", "canceled", "deleted"}` (polled every `1 s` or woken early when a client status poll observes completion). Moves `{id}` into a **16,384-entry, 24-hour LRU** (`AFFINITY_TTL = 24h`) and drops the `Lease` into `DRAINING`.
4. **Stateless Restart Discovery**: If a client queries or downloads `{id}` not found in `Jobs` (for example, after an SMG restart), `owner()` concurrently probes read-only status paths (`/v1/jobs/{id}` or `/v1/videos/{id}`, `3 s` timeout) across eligible offline slots, caches the matching owner, and returns `404 JOB_NOT_FOUND` only if every eligible worker answered `404` (`502 SERVING_UPSTREAM_UNAVAILABLE` if any worker probe failed).

### Forwarded Headers

- **Client -> Worker**: `X-Request-Id` (generated if absent/unsafe on Realtime), `X-Root-Session-Id`, `X-Turn-Id`, `Content-Type`, `Range`.
- **Worker -> Client (Offline HTTP)**: `Content-Type`, `Content-Disposition`, `Content-Range`, `Accept-Ranges`, `Cache-Control`, `Retry-After`.

### Offline Error Codes

| HTTP Status | Body | Meaning |
| --- | --- | --- |
| `400 Bad Request` | `{"code": "REQUEST_INVALID"}` | Invalid JSON body or conflicting/unsupported resolution selector. |
| `404 Not Found` | `{"code": "JOB_NOT_FOUND"}` | Invalid job ID format or no eligible offline worker owns the job. |
| `429 Too Many Requests` | `{"code": "SERVING_BUSY"}` (`Retry-After: 1`) | All matching healthy slots are busy and the wait queue is disabled, full, or timed out. |
| `502 Bad Gateway` | `{"code": "SERVING_UPSTREAM_UNAVAILABLE"}` | Upstream failure after dispatch, ambiguous submission outcome, or incomplete restart discovery. |
| `503 Service Unavailable` | `{"code": "RESOLUTION_UNAVAILABLE"}` / `{"code": "SERVING_UPSTREAM_UNAVAILABLE"}` (`Retry-After: 1`) | No worker registered for `(api, resolution)`, or all registered workers are unhealthy. |
