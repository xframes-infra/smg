# SGLang-Omni Service Routing

Route SGLang-Omni (`dev/genesis2.0`) realtime session orchestrators and GPU Worker v2 stages through bounded, role-aware pools in SMG.

An SGLang-Omni deployment splits interactive multimodal serving across six distinct service roles: session-scoped orchestrators (`gateway`, `timeline`) and bounded-concurrency compute stages (`reply`, `brain`, `classifier`, `action`) speaking HTTP, SSE, binary MessagePack, and duplex Worker v2 WebSockets. SMG exposes dedicated routes for all six roles on one data listener, polls each worker's role-specific health and live load endpoint, enforces per-worker concurrency caps (`max(active_leases, reported_active)`), and speaks the full Worker v2 `ready -> media.ack -> overloaded` WebSocket state machine when a stage pool is saturated.

For wire-level schemas, load-ranking rules, Classifier MessagePack transcoding, and the Worker v2 overload handshake, see [REFERENCE.md](REFERENCE.md).

## Deployment Topologies

SMG supports pooling outer session endpoints for the **Agent**, inner GPU stage workers behind **`InferenceGateway`** and **`Router`**, or both tiers simultaneously:

```mermaid
flowchart LR
    AGENT["Omni Agent"]
    ROUTER["Omni Router<br/>(HTTP Frontend)"]

    subgraph SMG["SMG (:30000 Data / :30001 Admin)"]
        GW_POOL["gateway pool<br/>WS /v1/inference-session"]
        TL_POOL["timeline pool<br/>WS /v1/timeline"]
        ACT_POOL["action pool<br/>WS & POST /v1/action-recall"]
        CLS_POOL["classifier pool<br/>WS & POST /v1/task-classification*"]
        BRN_POOL["brain pool<br/>WS & POST /brain/v1/chat/completions*"]
        RPL_POOL["reply pool<br/>WS /v1/chat/completions/realtime<br/>POST /omni/v1/chat/completions"]
    end

    IGW["InferenceGateway<br/>Replicas"]
    TL["Timeline<br/>Workers"]
    ACT["ActionRecall<br/>Workers"]
    CLS["Classifier<br/>Workers"]
    BRN["Brain<br/>Workers"]
    RPL["Reply SGLang<br/>Workers"]

    AGENT -->|"Session WS"| GW_POOL --> IGW
    AGENT -->|"Timeline WS"| TL_POOL --> TL
    AGENT -.->|"Direct Action WS (optional)"| ACT_POOL

    IGW -->|"body + expression v2 WS"| ACT_POOL --> ACT
    IGW -->|"classifier v2 WS"| CLS_POOL --> CLS
    IGW -->|"brain v2 WS"| BRN_POOL --> BRN
    IGW -->|"reply v2 WS"| RPL_POOL --> RPL
    ROUTER -->|"Chat SSE HTTP"| RPL_POOL
```

> **Prevent routing loops**: Every worker URL registered in SMG must point directly to the backend container's private HTTP/WS port—never register an SMG listener URL as a downstream worker of itself. Each hop (`Agent -> SMG`, `SMG -> InferenceGateway`, `InferenceGateway -> SMG`, `SMG -> Stage Worker`) authenticates independently with its own Bearer token.

## Role Matrix and Capacity Sizing

| Role (`omni.role`) | Traffic Kind | Default Capacity | Client Endpoints on SMG | Frame / Body Limit |
| --- | --- | ---: | --- | ---: |
| `gateway` | Long-lived session WS | `8` | `WS /v1/inference-session` | `64 MiB` |
| `timeline` | Long-lived session WS | `1` | `WS /v1/timeline` | `16 MiB` |
| `action` | Worker v2 WS / Session WS / HTTP | `2` | `WS /v1/action-recall`<br/>`POST /v1/action-recall` | `128 MiB` |
| `classifier` | Worker v2 WS / MessagePack & JSON HTTP | `8` | `WS /v1/task-classification/realtime`<br/>`POST /v1/task-classification` | `128 MiB` |
| `brain` | Worker v2 WS / HTTP | `2` | `WS /brain/v1/chat/completions/realtime`<br/>`POST /brain/v1/chat/completions` | `64 MiB` |
| `reply` | Worker v2 WS / SSE & JSON HTTP | `4` | `WS /v1/chat/completions/realtime`<br/>`POST /omni/v1/chat/completions`<br/>`POST /v1/chat/completions` *(model / header match)* | `64 MiB` |

### Capacity Sizing Guidelines (`--capacity` / `omni.max_concurrency`)

Match each worker registration's capacity to its upstream caller pattern and backend admission limit:

- **`action` (`2` behind `InferenceGateway` vs `1` direct from `Agent`)**:
  - **Pooled behind `InferenceGateway` (recommended default `--capacity 2`)**: `InferenceGateway` opens two short-lived Worker v2 requests in parallel on the same turn—one for `body` and one for `expression`—both mapped to `/v1/action-recall`. Setting `--capacity 2` matches `ActionRecallServer`'s `max_inflight_tasks=2` so parallel `body` + `expression` recalls on a single replica never self-deadlock or spuriously shed.
  - **Connected directly from `Agent` (`--capacity 1`)**: When the Agent opens one long-lived session WebSocket multiplexing both channels over the same connection, register dedicated replicas (or a separate `omni.model` tag) with `--capacity 1` so each replica serves one session exclusively.
- **`timeline` (`1`)**: Stateful per-session perception loop; keep at `1` unless the backend explicitly supports multi-session concurrency.
- **`brain` (`2`)**: Matches typical `Brain` `/admission/active` concurrency limits for background planning/reasoning.
- **`reply` (`4`)**: Balances KV-cache headroom and TTFT tail latency across SGLang multimodal reply engines.
- **`gateway` (`8`) & `classifier` (`8`)**: Lightweight orchestrator sessions and fast short-lived classification bursts; tune upward if CPU/GPU headroom allows.

## Start the Gateway

Build `smg` and supply separate secret files (`0600`) for public data-plane callers and control-plane operators (the launcher shares listener conventions with the [Genesis Video Gateway](../genesis-video/README.md)):

```sh
cargo build --locked --release -p smg --bin smg
export SMG_BIN="$(pwd)/target/release/smg"

export SMG_API_KEY_FILE="$secrets_dir/public"
export CONTROL_PLANE_API_KEYS_FILE="$secrets_dir/admin-list"
export SMG_HOST="$serving_bind_address"

examples/omni-service/start.sh --omni-queue-size 0
```

- `SMG_API_KEY_FILE`: Single-line public Bearer token used by `Agent`, `InferenceGateway`, and `Router` when calling SMG `:30000`.
- `CONTROL_PLANE_API_KEYS_FILE`: Operator entry in `<id>:<name>:admin:<operator-key>` format for `:30001`. Keep the admin listener on loopback, a private management network, or a trusted TLS tunnel.

### Key CLI Flags

| Variable / CLI Flag | Default | Description |
| --- | --- | --- |
| `SMG_HOST` / `SMG_PORT` | `127.0.0.1` / `30000` | Data-plane bind address and port for all Omni WS and HTTP routes. |
| `SMG_ADMIN_HOST` / `SMG_ADMIN_PORT` | `127.0.0.1` / `30001` | Control-plane bind address and port for `/workers` management. |
| `SMG_METRICS_HOST` / `SMG_METRICS_PORT` | `127.0.0.1` / `29000` | Prometheus metrics listener bind address and port. |
| `--omni-queue-size <N>` | `0` | Maximum waiting requests **per short-lived role** (`action`, `reply`, `classifier`, `brain`) when all healthy replicas are at capacity. `0` sheds immediately. `gateway` and `timeline` never queue. |
| `--queue-timeout-secs <SECS>` | `60` | Maximum wait time in `--omni-queue-size` before shedding as overloaded. |
| `--worker-overload-shed` | `false` | Forces immediate overload shedding across all roles regardless of `--omni-queue-size`. |
| `--max-payload-size <BYTES>` | `536870912` (512 MiB) | Global payload cap applied to `/v1/chat/completions` (dedicated Omni HTTP routes enforce their own 64–128 MiB per-role limits). |

## Register and Manage Workers

Register each worker replica individually with `examples/omni-service/worker.py` (`$secrets_dir/operator` contains only the raw `<operator-key>`):

```sh
manage() {
    python3 examples/omni-service/worker.py \
        --admin-url "http://127.0.0.1:30001" \
        --admin-token-file "$secrets_dir/operator" "$@"
}

# Reply SGLang replicas (unauthenticated or authenticated backend)
manage add --role reply --url "http://10.0.2.11:8100" --model "qwen-omni-reply" --capacity 4
manage add --role reply --url "http://10.0.2.12:8100" --model "qwen-omni-reply" --capacity 4

# Brain worker (accepts either root URL or URL ending in /brain)
manage add --role brain --url "http://10.0.2.21:8200/brain" \
    --capacity 2 --token-file "$secrets_dir/brain-token"

# Classifier, Action, Timeline, and Gateway workers
manage add --role classifier --url "http://10.0.2.31:8300" \
    --capacity 8 --token-file "$secrets_dir/classifier-token"
manage add --role action --url "http://10.0.2.41:8400" \
    --capacity 2 --token-file "$secrets_dir/action-token"
manage add --role timeline --url "http://10.0.2.51:8500" \
    --capacity 1 --token-file "$secrets_dir/timeline-token"
manage add --role gateway --url "http://10.0.2.61:8000" \
    --capacity 8 --token-file "$secrets_dir/gateway-token"

manage list
manage remove "$worker_id"
```

> **Authenticated `/health` endpoints**: SGLang-Omni services configured with Bearer authentication return `401` or `404` on unauthenticated `/health` and `/brain/health` probes. Always supply `--token-file` when registering protected workers; otherwise SMG marks the replica unavailable and refuses admission.

## Upstream Client Wiring

### 1. Pooling GPU Stages Behind `InferenceGateway`

Point each stage in `InferenceGatewayConfig` at SMG's WebSocket endpoint and authenticate with SMG's public Bearer token (`SMG_API_KEY_FILE`). Map both `body` and `expression` stages to `/v1/action-recall`:

| `InferenceGateway` Stage | SMG Upstream URL |
| --- | --- |
| `reply` | `ws://<smg-host>:30000/v1/chat/completions/realtime` |
| `brain` | `ws://<smg-host>:30000/brain/v1/chat/completions/realtime` |
| `classifier` | `ws://<smg-host>:30000/v1/task-classification/realtime` |
| `body` | `ws://<smg-host>:30000/v1/action-recall` |
| `expression` | `ws://<smg-host>:30000/v1/action-recall` |

When all `reply`, `brain`, `classifier`, or `action` workers are saturated, SMG completes the Worker v2 `request.start -> request.ready -> [input.media.ack] -> request.commit -> error(code="overloaded")` exchange and closes with `1013`, allowing an unmodified `InferenceGateway` to classify the failure as retryable (`429`, `retryable=True`) instead of marking the stage unhealthy.

### 2. Pooling Session Services for `Agent`

Point the Agent's realtime endpoints at SMG with `Authorization: Bearer <public-token>`:
- Session gateway: `ws://<smg-host>:30000/v1/inference-session`
- Timeline service: `ws://<smg-host>:30000/v1/timeline`
- Direct Action session (if used): `ws://<smg-host>:30000/v1/action-recall`

### 3. Routing `Router` and HTTP Callers

- **Dedicated Reply HTTP (`POST /omni/v1/chat/completions`)**: Recommended upstream URL for the Omni `Router` frontend. Routes unconditionally to the `reply` pool (64 MiB limit, stall-only body clock, zero WASM buffering) and holds the worker lease until the SSE stream reaches EOF or client disconnect.
- **Standard OpenAI Path Coexistence (`POST /v1/chat/completions`)**: Coexists safely with ordinary LLM workers on the same SMG instance. Enters the `reply` pool when `model` matches a registered `omni.model` on a `reply` worker or when the caller sends `X-Omni-Role: reply`; all other `/v1/chat/completions` requests fall through to standard LLM routing.
- **Classifier HTTP (`POST /v1/task-classification`)**: Accepts either native `application/msgpack` / `application/vnd.sglang-omni.msgpack` (forwarded byte-for-byte; use `?model=` or `X-Model` when targeting a model subset) or JSON (where each `media[].payload` array of `0..=255` byte integers is transcoded by SMG into the v7 MessagePack binary `payload` field).
- **Model subsetting**: Any Omni WS or HTTP route accepts `?model=<omni.model>` or `X-Model: <omni.model>` (and JSON `model` on HTTP) to restrict selection to matching replicas within that role; omit selectors to schedule across the entire role pool.

## Lifecycle Operations and Troubleshooting

### Scale-In and Re-Registration

- **Graceful drain (`manage remove <worker_id>`)**: Immediately stops new admissions to that worker while allowing active SSE streams and open WebSockets to finish holding their leases cleanly.
- **In-place capacity or credential update**: Removing and re-adding the **same** Worker URL automatically shares the in-flight `AtomicUsize` lease counter across the transition, preventing temporary over-admission while prior connections finish draining.

### Common Failure Modes

| Symptom | Cause | Resolution |
| --- | --- | --- |
| HTTP `503 {"error": "unavailable"}` before WS upgrade or on HTTP | Zero workers registered for the `(role, model)` target, or all matching workers failed their 250 ms role-specific health probe. | Run `manage list`, check worker reachability, and verify `--token-file` matches the backend's private Bearer token. |
| Worker v2 `error(code="overloaded")` + WS `1013` (or HTTP `429 {"error": "overloaded"}`) | All healthy replicas reached `omni.max_concurrency` (by local leases or backend-reported load) and `--omni-queue-size` is `0`, full, or timed out. | Scale out replicas, verify `action` uses `--capacity 2` behind `InferenceGateway`, or configure a bounded `--omni-queue-size`. |
| HTTP `400 {"error": "invalid_request"}` | Conflicting selectors across `?model=`, `X-Model`, and JSON `model`; malformed JSON; or Classifier JSON `media[].payload` is not an array of `0..=255` integers. | Align model selectors or send native `Content-Type: application/msgpack` for binary Classifier payloads. |
| HTTP `502 {"error": "upstream_error"}` | Upstream connection failed after initial selection and no healthy fallback replica remained, or non-429 handshake rejection from worker. | Inspect SMG debug logs (`Omni HTTP upstream responded` / `Omni worker unavailable`) and backend container logs correlated via `X-Request-Id`. |

## Verification

Run the unit tests and the loopback process regression suites (requires Python `aiohttp` and `msgpack`; the `ws` phase also launches the real `InferenceGateway` from `sglang-omni` via `uvicorn`):

```sh
cargo test --locked -p smg --lib routers::omni

python3 e2e_test/omni/routing.py "$SMG_BIN" http --log /tmp/smg-omni-http.log
PYTHONPATH="$sglang_omni_root" python3 e2e_test/omni/routing.py "$SMG_BIN" ws --log /tmp/smg-omni-ws.log
```
