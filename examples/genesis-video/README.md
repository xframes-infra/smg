# Genesis video gateway

Use one SMG process as the admission owner for each registered set of workers. Each URL refers to one dedicated FrameX Serving process and its assigned DiT. Use the video-enabled build from this checkout.

## Start the gateway

```sh
cargo build --locked -p smg --bin smg
export SMG_BIN="$(pwd)/target/debug/smg"
export SMG_API_KEY_FILE="$secrets_dir/serving-public"
export CONTROL_PLANE_API_KEYS_FILE="$secrets_dir/admin-list"
export SMG_HOST="$serving_bind_address"
examples/genesis-video/start.sh
```

Supply the public serving token as one line in `serving-public`. Supply an operator entry of the form `ops:Operations:admin:<operator-token>` in `admin-list`. Protect the files as mounted secrets. The caller uses the public token on the data port. The operator uses the separate raw operator token on the admin port. Worker registration includes a private credential; use loopback, a private network or a trusted TLS tunnel for this administration path.

The data listener defaults to loopback port 30000. The admin and metrics listeners default to loopback ports 30001 and 29000. Set `SMG_PORT`, `SMG_ADMIN_HOST`, `SMG_ADMIN_PORT`, `SMG_METRICS_HOST` or `SMG_METRICS_PORT` as needed. Additional arguments to the script are passed to SMG. For a release/custom target directory, set `SMG_BIN` to the built executable there.

The example enables JSON logs. For each realtime upstream selection, filter on `Video session upstream selected` and correlate `request_id`, `root_session_id` and `turn_id` with the FrameX Worker logs. Supply these IDs through the corresponding HTTP headers when opening the WebSocket.

## Register and drain

The following commands run from the SMG checkout. `worker-token` contains the raw private Worker token used by FrameX. `operator` contains the raw key from the operator entry in `admin-list`.

```sh
manage() {
    python3 examples/genesis-video/worker.py --admin-url "$admin_url" \
        --admin-token-file "$secrets_dir/operator" "$@"
}
manage add --url "$worker_url" --resolution 720p --name "$worker_name" \
    --token-file "$secrets_dir/worker-token"
manage list
manage remove "$worker_id"
```

The add response supplies `worker_id`. Both mutations are asynchronous. After adding, wait for a ready entry in `list` and a successful rich health probe. When removing, wait for the ID to disappear before re-registering its URL. The admin drain grace defaults to 5 seconds. Existing video sessions keep their connection and control-route affinity as long as the Worker process remains alive. Before stopping its process, also check the Worker's private `/health` for `status=ready`, `active_sessions=0` and `admission_busy=false`. A successful DELETE alone cannot establish that condition.

For realtime, the registration helper sets `video.api=realtime`, `video.resolution` and `video.backend_id`. For a separate offline endpoint select `--api offline` (Genesis JSON) or `--api openai` (standard video). After a fresh gateway startup, register the desired workers again unless the deployment already restores its registry. See the companion FrameX checkout's `deployments/smg-video-worker/README.md` for the Worker launcher.

## Realtime init and offline recovery

Send a MessagePack map or JSON object with `type=init` within 10 seconds of the WebSocket upgrade. If both the handshake and the init specify a resolution, they must agree. SMG consumes the init's `resolution` field before connecting to the Worker. An init that omits the field is forwarded byte for byte, using the handshake resolution or the 720p default.

If an offline submission may have reached the Worker but its outcome is unknown, SMG returns the error and quarantines that Worker for 15 seconds. The gateway never resubmits the request. After cooldown, two consecutive idle probes restore admission. Genesis must report `status=ready`, `active_sessions=0` and `admission_busy=false`. For an OpenAI-compatible Worker, SMG checks the paginated job list. If a probe finds an active job, the Worker stays busy until a subsequent probe confirms completion.

To exercise admission and session routing against three local test Workers, run `python e2e_test/realtime/genesis_video_ws.py "$SMG_BIN"` from the checkout with `aiohttp` and `msgpack` installed.
