# Genesis Video Gateway

Route capacity-one FrameX Genesis realtime video sessions and offline video generation jobs across dedicated GPU workers through a single SMG gateway.

Each registered Worker URL represents one single-instance FrameX Serving process (owning one Serving GPU for condition encoding and TinyVAE) paired with one dedicated remote DiT group over NCCL/ARTC. Unlike LLM engines that multiplex concurrent token batches, a Genesis video worker holds exclusive GPU and NCCL state for the full lifetime of a session or job—including post-disconnect DiT rank teardown. SMG acts as the single admission owner in front of the worker pool: it acquires an atomic Longest-Idle-First lease per session or job, preserves control-plane and download affinity, and withholds re-admission until worker health probes confirm cleanup completion.

For wire-level schemas, state transitions, and error contracts, see [REFERENCE.md](REFERENCE.md). For single-instance FrameX Worker deployment, see `deployments/smg-video-worker/README.md` in the companion `framex-sglang-diffuser` repository.

## Architecture Overview

```mermaid
flowchart LR
    subgraph Clients["External Callers"]
        RT["Realtime Client<br/>(WS + Session Control)"]
        OFF["Offline Client<br/>(HTTP Jobs & Media)"]
    end

    OPS["Operator CLI<br/>(worker.py / Admin API)"]

    subgraph SMG["SMG Process"]
        ADMIN["Admin Listener :30001<br/>(Worker Registry)"]
        DATA["Data Listener :30000<br/>(Auth + Idle Slot Pool)"]
        METRICS["Metrics Listener :29000<br/>(Prometheus)"]
    end

    subgraph Pool720["720p Worker Pool"]
        W1["Serving Worker #1<br/>(1x GPU + Dedicated DiT)"]
        W2["Serving Worker #2<br/>(1x GPU + Dedicated DiT)"]
    end

    subgraph Pool480["480p Worker Pool"]
        W3["Serving Worker #3<br/>(1x GPU + Dedicated DiT)"]
    end

    RT -->|"Bearer <public-token><br/>WS /v1/realtime_video/generate"| DATA
    OFF -->|"Bearer <public-token><br/>POST /v1/videos"| DATA
    OPS -->|"Bearer <operator-key><br/>POST/GET/DELETE /workers"| ADMIN
    ADMIN -.->|"Registry events"| DATA
    DATA -->|"Bearer <worker-token><br/>Lease + 250ms /health"| W1
    DATA -->|"Bearer <worker-token><br/>Lease + 250ms /health"| W2
    DATA -->|"Bearer <worker-token><br/>Lease + 250ms /health"| W3
```

### Key Capabilities

- **Strict Capacity-One Admission (`IDLE -> LEASED -> DRAINING`)**: Atomic generation-stamped slot leases prevent double-booking across concurrent WebSocket handshakes and offline HTTP job submissions, selecting the longest-idle healthy worker first so post-session GPU/NCCL teardown has maximum settle time.
- **Pre-Dial `init` Validation & Schema Adaptation**: Validates the first WebSocket `init` frame (MessagePack or JSON) within 10 seconds before dialing the upstream Worker, enforces agreement between handshake selectors and `init.resolution`, strips pool-level `resolution` for strict single-instance Workers, and enriches `init_ack` with `resolution`, `request_id`, `error_schema`, and `backend_id`.
- **Session & Job Affinity**: Routes `POST /v1/realtime_video/sessions/{sid}/{health|finish}` to the owning Worker during active sessions and for up to 1 hour after close; routes `GET /v1/jobs/{id}`, `GET|DELETE /v1/videos/{id}`, and `GET /v1/videos/{id}/content` (including `Range` requests) for 24 hours with automatic read-only status discovery after a gateway restart.
- **Ambiguous Offline Submission Quarantine**: Never replays a `POST /v1/videos` request that failed after TCP connection setup; quarantines the Worker for a 15-second cooldown and requires two consecutive idle probes (rich `/health` or paginated job inventory) before restoring admission.
- **Shared-Hardware Mutual Exclusion (`resource_group`)**: Optional worker label that prevents simultaneous admission across multiple resolution profiles (for example, `480p` and `720p` endpoints backed by the same physical GPUs).

## Security and Credential Boundaries

Keep credentials separated across each hop:

| Secret | Flag / Field | Used On | Purpose |
| --- | --- | --- | --- |
| Public serving token | `SMG_API_KEY_FILE` (`--api-key-file`) | Caller -> SMG `:30000` | Authenticates external callers on WebSocket and HTTP video routes. One token string in the file. |
| Control-plane entry | `CONTROL_PLANE_API_KEYS_FILE` (`--control-plane-api-keys-file`) | SMG Admin `:30001` | Configures operator identities in `<id>:<name>:admin:<operator-key>` format. |
| Raw operator token | `worker.py --admin-token-file` | Operator -> SMG `:30001` | Contains only `<operator-key>` from the admin entry above. Keep `:30001` on loopback, a private management network, or a trusted TLS tunnel. |
| Private Worker token | `worker.py --token-file` (`api_key`) | SMG -> Serving Worker | Injected by SMG as `Authorization: Bearer <worker-token>` on upstream probes, WebSockets, and HTTP calls. Never exposed to external callers. |
| DiT bridge token | FrameX `--bridge-token-file` | Serving Worker -> DiT | Used strictly between the Serving Worker and its remote DiT peers. Do **not** pass this token to SMG. |

## Start the Gateway

Build the `smg` binary from this checkout and prepare mounted secret files with restrictive permissions (`0600`):

```sh
cargo build --locked --release -p smg --bin smg
export SMG_BIN="$(pwd)/target/release/smg"

export SMG_API_KEY_FILE="$secrets_dir/serving-public"
export CONTROL_PLANE_API_KEYS_FILE="$secrets_dir/admin-list"
export SMG_HOST="$serving_bind_address"

examples/genesis-video/start.sh --video-queue-size 0
```

### Listener Environment Variables and CLI Flags

`examples/genesis-video/start.sh` enables structured JSON logging (`--log-json`) and forwards any trailing flags directly to `smg`:

| Variable / CLI Flag | Default | Description |
| --- | --- | --- |
| `SMG_HOST` / `SMG_PORT` | `127.0.0.1` / `30000` | Data-plane bind address and port for realtime WebSocket and offline HTTP video endpoints. |
| `SMG_ADMIN_HOST` / `SMG_ADMIN_PORT` | `127.0.0.1` / `30001` | Control-plane bind address and port for `/workers` registration mutations. |
| `SMG_METRICS_HOST` / `SMG_METRICS_PORT` | `127.0.0.1` / `29000` | Prometheus metrics listener bind address and port. |
| `--video-queue-size <N>` | `0` | Maximum offline `POST /v1/videos` requests waiting across all offline pools when workers are busy. `0` sheds immediately with `429 SERVING_BUSY`. Realtime WebSockets never queue. |
| `--queue-timeout-secs <SECS>` | `60` | Maximum wait duration in the offline video queue before shedding with `429 SERVING_BUSY`. |
| `--worker-overload-shed` | `false` | Forces immediate overload shedding even when `--video-queue-size` is non-zero. |
| `--request-timeout-secs <SECS>` | `1800` | Maximum time SMG waits for an upstream Realtime Worker to emit `init_ack` after receiving `init`. |
| `--max-payload-size <BYTES>` | `536870912` (512 MiB) | Maximum HTTP request body size for `/v1/videos` JSON or multipart uploads. |

## Worker Management Runbook

Define a shell helper wrapping `examples/genesis-video/worker.py`:

```sh
manage() {
    python3 examples/genesis-video/worker.py \
        --admin-url "http://127.0.0.1:30001" \
        --admin-token-file "$secrets_dir/operator" "$@"
}
```

### 1. Register Workers (Scale-Out)

Verify that the Worker's private `GET /health` reports `status="ready"` before registering it with SMG:

```sh
# Realtime 720p worker (sets video.api=realtime, video.resolution=720p, video.backend_id)
manage add \
    --url "http://10.0.1.11:19000" \
    --resolution 720p \
    --name "genesis-rt-720p-01" \
    --token-file "$secrets_dir/worker-01-token"

# Realtime 480p worker (must advertise both 480x848 and 848x480 in /health supported_sizes)
manage add \
    --url "http://10.0.1.12:19000" \
    --resolution 480p \
    --name "genesis-rt-480p-01" \
    --token-file "$secrets_dir/worker-02-token"

# Offline Genesis JSON worker (/v1/videos + /v1/jobs/{id})
manage add \
    --url "http://10.0.1.21:19000" \
    --api offline \
    --resolution 720p \
    --name "genesis-off-720p-01" \
    --token-file "$secrets_dir/worker-off-token"

# OpenAI-compatible offline video worker (/v1/videos + /v1/videos/{id})
manage add \
    --url "http://10.0.1.22:19000" \
    --api openai \
    --resolution 720p \
    --name "openai-vid-720p-01" \
    --token-file "$secrets_dir/worker-oai-token"
```

Worker registration is asynchronous:
1. Record the `worker_id` returned by `manage add`.
2. Poll `manage list` until the Worker reaches `"status": "ready"`.
3. SMG begins 250 ms rich `/health` polling automatically and admits traffic once the slot transitions from `UNAVAILABLE` to `IDLE`.

> **Gateway restarts**: Worker registrations live in the gateway's runtime registry unless an external controller or startup hook restores them. Re-run `manage add` for desired workers after a fresh SMG restart.

#### Shared Hardware (`resource_group`)

If two single-instance Worker endpoints share physical GPUs or a DiT group (for example, co-located `480p` and `720p` profiles), register them via `POST /workers` with an identical `resource_group` label so SMG never leases both simultaneously:

```sh
curl -fsS -X POST "http://127.0.0.1:30001/workers" \
    -H "Authorization: Bearer $(cat "$secrets_dir/operator")" \
    -H "Content-Type: application/json" \
    -d '{
      "url": "http://10.0.1.15:19000",
      "runtime_type": "external",
      "connection_mode": "http",
      "api_key": "'"$(cat "$secrets_dir/worker-15-token")"'",
      "labels": {
        "video.api": "realtime",
        "video.resolution": "720p",
        "video.backend_id": "shared-node-720p",
        "resource_group": "node-15-gpu0"
      }
    }'
```

### 2. Graceful Drain and Shutdown (Scale-In)

Never stop a Serving Worker container while a session or post-session DiT cleanup is still running:

1. **Remove from SMG admission**:
   ```sh
   manage remove "$worker_id"
   ```
   SMG immediately marks the slot unlisted for new admissions while keeping any in-flight WebSocket relay, `/v1/realtime_video/sessions/{sid}/{health|finish}` control affinity, and offline job polling intact.
2. **Wait for registry removal**: Poll `manage list` until `$worker_id` disappears (default admin drain grace is 5 seconds; if you plan to re-register the **same** URL, wait until removal finishes first).
3. **Confirm Worker-level idle state before stopping the process**: An HTTP `200`/`202` from `DELETE /workers/{id}` only confirms control-plane deregistration, **not** GPU teardown completion. Query the Worker's private `/health` directly and verify all three conditions before terminating the process:
   ```sh
   curl -fsS -H "Authorization: Bearer $(cat "$secrets_dir/worker-01-token")" \
       "http://10.0.1.11:19000/health"
   # Require: "status": "ready", "active_sessions": 0, "admission_busy": false
   ```

## Client Usage Summary

### Realtime WebSocket (`/v1/realtime_video/generate`)

1. Open `ws://<smg-host>:30000/v1/realtime_video/generate?resolution=720p` with `Authorization: Bearer <public-token>` and optional tracing headers `X-Request-Id`, `X-Root-Session-Id`, `X-Turn-Id`.
2. Send a MessagePack map or JSON object with `"type": "init"` within **10 seconds**.
   - If both the HTTP handshake (`?resolution=`, `?model=`, `X-Resolution`, `X-Model`) and `init` specify a resolution, they must match.
   - SMG strips `"resolution"` from `init` before forwarding to the single-instance Worker; an `init` without `"resolution"` is forwarded byte-for-byte using the handshake resolution (or `720p` by default).
3. Read `init_ack` to obtain `session_id` (along with SMG-injected `resolution`, `request_id`, `error_schema="genesis.error.v1"`, and `backend_id`).
4. Send periodic heartbeats to `POST /v1/realtime_video/sessions/{session_id}/health` (recommended every 5 seconds when Worker heartbeat enforcement is enabled) and terminate cleanly via `POST /v1/realtime_video/sessions/{session_id}/finish`.

### Offline Video Jobs (`/v1/videos`)

- **Genesis JSON (`video.api=offline`)**: `POST /v1/videos` with JSON containing `image_base64` or `audio_base64` (plus optional `"model": "720p"` or `?resolution=720p`), poll `GET /v1/jobs/{id}` until `state`/`status` reaches `completed`, then stream `GET /v1/videos/{id}/content`.
- **OpenAI Video (`video.api=openai`)**: `POST /v1/videos` with `multipart/form-data` or standard JSON, poll `GET /v1/videos/{id}`, download `GET /v1/videos/{id}/content` (supports HTTP `Range`), or cancel with `DELETE /v1/videos/{id}`.

## Observability and Troubleshooting

### Structured Log Events

When `--log-json` is enabled (default in `start.sh`), correlate gateway decisions with FrameX Worker logs using `request_id`, `root_session_id`, and `turn_id`:

| Log Message | Level | Meaning |
| --- | --- | --- |
| `Video session upstream selected` | `INFO` | Realtime session leased a slot and connected upstream; logs `request_id`, `root_session_id`, `turn_id`, `backend_id`, and `resolution`. |
| `indeterminate video submission; worker requires reconciliation` | `ERROR` | Offline `POST /v1/videos` failed after TCP connect; slot entered 15s `UNKNOWN_JOB` quarantine without retrying. |
| `reconciled indeterminate video submission; worker is idle` | `INFO` | Quarantined worker passed cooldown and two consecutive idle probes; returned to `IDLE`. |
| `video worker drain timed out` | `WARN` | Slot stayed in `DRAINING` for 90s without reporting free `/health`; moved to `UNAVAILABLE`. |
| `video job status unavailable` | `WARN` | Background offline tracker could not read valid job status for 90s; dropped lease into `DRAINING` so `/health` governs recovery. |

### Common Failure Modes

| Symptom / Code | Cause | Resolution |
| --- | --- | --- |
| `503 RESOLUTION_UNAVAILABLE` (WS close `1008`) | No worker is registered for the requested `(video.api, video.resolution)` pair. | Check `manage list` and verify `video.resolution` (`480p` / `720p`) and `video.api` (`realtime` / `offline` / `openai`). |
| `429 SERVING_BUSY` (WS close `1013`) | All healthy slots for the resolution are `LEASED`, `DRAINING`, `WORKER_BUSY`, or blocked by a busy `resource_group` sibling. | Add capacity, wait for post-session drain, or enable `--video-queue-size` for offline traffic. |
| `503 DIT_NOT_READY` (WS close `1013`) | Worker `/health` reports `status != "ready"` (`WARMING`) or `"failed"` / `"gateway_cleanup_failed"` (`FAILED`). | If `instance_restart_required: true`, restart the Serving Worker / DiT pair; verify DiT `health.process_liveness.enabled` is true. |
| 480p realtime worker stays unavailable after `manage add` | Worker `/health` does not list **both** `"480x848"` and `"848x480"` in `supported_sizes` (or lists extra sizes). | Extract the dual-orientation 480p profile as documented in `deployments/smg-video-worker/README.md` and confirm DiT supports both dimensions. |
| `400 REQUEST_INVALID` / WS close `1008` (`INIT_TIMEOUT`) | Conflicting resolution selectors, malformed `init`, or no `init` frame within 10s of WebSocket upgrade. | Send a valid MessagePack/JSON `{"type": "init", ...}` within 10s and align `?resolution=` with `init.resolution`. |
| `404 SESSION_NOT_FOUND` on `/finish` or `/health` | Unknown `session_id`, `init_ack` has not arrived yet, or >1 hour elapsed after WebSocket close (or >128 newer closed sessions evicted the LRU entry). | Trigger `/health` and `/finish` only after receiving `init_ack.session_id` and before closing out the session lifecycle. |

## Verification

Run the unit tests and the standalone three-worker WebSocket end-to-end suite (requires Python `aiohttp` and `msgpack`):

```sh
cargo test --locked -p smg --lib routers::video
python3 e2e_test/realtime/genesis_video_ws.py "$SMG_BIN"
```
