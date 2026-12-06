# Route SGLang-Omni services through SMG

Build SMG with `cargo build --locked -p smg --bin smg`. Set `SMG_BIN` to the resulting executable. The launcher uses the same data, admin and metrics settings as the [Genesis launcher](../genesis-video/README.md). Provide separate public and operator secrets. Set `SMG_HOST` to the private address reachable by your clients and keep admin on loopback or a trusted management network.

```sh
export SMG_API_KEY_FILE="$secrets_dir/public"
export CONTROL_PLANE_API_KEYS_FILE="$secrets_dir/admin-list"
examples/omni-service/start.sh --omni-queue-size 0
```

The public key file contains one token. The admin list contains an entry such as `ops:Operations:admin:<operator-key>`. Registration uses a file containing only the raw operator key. Keep all secret files private.

```sh
manage() {
    python3 examples/omni-service/worker.py --admin-url "$admin_url" \
        --admin-token-file "$secrets_dir/operator" "$@"
}
manage add --role reply --url "$reply_url" --model "$reply_model" --capacity 4
manage add --role brain --url "$brain_url/brain" --token-file "$secrets_dir/brain"
manage list
manage remove "$worker_id"
```

Use one URL per Worker. Register each replica separately. Supply `--token-file` for services that require a private Bearer. Copy the ID from the add result or list output when removing a registration. Operations via the admin API are asynchronous. Readiness requires a successful role-specific health probe. Brain supports either a root base or a base ending in `/brain`. Removal stops new admission, and existing connections retain their lease.

| Role | Default capacity | Client endpoint | Per-message or HTTP body limit |
| --- | ---: | --- | ---: |
| gateway | 8 | WS `/v1/inference-session` | 64 MiB |
| timeline | 1 | WS `/v1/timeline` | 16 MiB |
| action | 2 | WS and POST `/v1/action-recall` | 128 MiB |
| classifier | 8 | WS `/v1/task-classification/realtime`, POST `/v1/task-classification` | 128 MiB |
| brain | 2 | WS `/brain/v1/chat/completions/realtime`, POST `/brain/v1/chat/completions` | 64 MiB |
| reply | 4 | WS `/v1/chat/completions/realtime`, POST `/omni/v1/chat/completions` | 64 MiB |

Configure the Agent's session, timeline and action addresses with the corresponding SMG endpoints. To pool the GPU workers behind an InferenceGateway, point each of its stage URLs at the matching SMG WebSocket and use SMG's public Bearer on that hop. Map both body and expression to action. Configure the Router frontend's chat upstream with the dedicated Reply HTTP URL. Reachability and credentials on each hop are independent. Keep the downstream Worker URLs direct to avoid routing a service back into itself.

`?model=` and `X-Model` select a registered `omni.model` within the role. The HTTP JSON body also supports this selector. Omit selectors to use the whole role pool. The existing `POST /v1/chat/completions` enters the Reply pool for a registered Reply model or the header `X-Omni-Role: reply`. Reply streams forward SSE data as it arrives and hold their lease until EOF or cancellation. Classifier HTTP accepts JSON and native `application/msgpack` or `application/vnd.sglang-omni.msgpack`. For JSON media, encode each `media[].payload` as an array of bytes (0–255). SMG transcodes it to the v7 MessagePack binary field. Native requests retain their bytes and use the query or header to select a model.

Healthy idle replicas are chosen oldest-idle first. Occupied replicas are ranked by the larger of local lease count and sampled backend load, divided by capacity. `--omni-queue-size N` bounds waiting requests per short-lived role. `--queue-timeout-secs` limits that wait. Gateway and timeline reject immediately when full, as do all roles with `--worker-overload-shed`. A full Worker v2 pool answers a valid start with ready, acknowledges declared media, and returns retryable `overloaded` at commit. An empty or unhealthy pool returns HTTP 503 before upgrade. Re-selection is confined to connection establishment. SMG carries the request, root session and turn IDs across both transports.

The [loopback regression](../../e2e_test/omni/routing.py) runs against a built SMG with `aiohttp` and `msgpack`. Pass the binary, `http` or `ws`, and `--log <file>`. The WS suite also imports the original InferenceGateway from the `dev/genesis2.0` checkout at `5f33c9c0` and runs it locally with Uvicorn.

The 2026-12-06 staging smoke registered seven workers across all six roles. Two untargeted streaming requests (16-token limit) reached distinct Reply workers and completed. A JSON classification request returned the v7 response with its original request ID. Overload, disconnect, concurrency and large payloads were exercised against isolated loopback workers.
