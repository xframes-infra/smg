"""Exercise a built SMG using three capacity-one Genesis-compatible WS workers."""

import argparse
import asyncio
import json
import socket
import tempfile
import time
import uuid
from contextlib import AsyncExitStack
from pathlib import Path

import aiohttp
from aiohttp import WSMsgType, web
from msgpack import packb as pack
from msgpack import unpackb as unpack

GENERATE = "/v1/realtime_video/generate"
SESSIONS = "/v1/realtime_video/sessions"
LIMIT = 64 * 1024 * 1024


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Worker:
    def __init__(self, name, resolution, token):
        self.name, self.resolution, self.token = name, resolution, token
        self.status = "ready"
        self.busy = False
        self.inits, self.traces, self.sessions = [], [], set()
        self.init_frames = []
        self.collisions = 0
        self.released_at = 0

    async def start(self, stack):
        @web.middleware
        async def auth(req, handler):
            if req.headers.get("Authorization") != "Bearer " + self.token:
                raise web.HTTPUnauthorized()
            return await handler(req)

        app = web.Application(middlewares=[auth])
        app.router.add_get("/health", self.health)
        app.router.add_get(GENERATE, self.generate)
        app.router.add_post(SESSIONS + "/{sid}/{action}", self.control)
        runner = web.AppRunner(app)
        await runner.setup()
        stack.push_async_callback(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        self.runner = runner
        self.url = "http://127.0.0.1:" + str(runner.addresses[0][1])

    async def health(self, req):
        if self.status == "probe_failed":
            raise web.HTTPServiceUnavailable(text="private-worker-error")
        sizes = ["480x848", "848x480"] if self.resolution == "480p" else ["720x1280"]
        return web.json_response(
            dict(
                status=self.status,
                active_sessions=int(self.busy),
                admission_busy=self.busy,
                supported_sizes=sizes,
            )
        )

    async def control(self, req):
        sid, op = req.match_info["sid"], req.match_info["action"]
        if sid not in self.sessions:
            raise web.HTTPNotFound()
        return web.json_response(
            dict(owner=self.name, action=op, dh_session_id=sid),
            headers={"Cache-Control": "no-store"},
            status=200 if self.busy or op == "finish" else 410,
        )

    def release(self):
        self.busy = False
        self.released_at = time.monotonic()

    async def generate(self, req):
        if self.busy:
            self.collisions += 1
            raise web.HTTPTooManyRequests()
        self.busy = True
        self.traces.append(
            tuple(req.headers.get(h) for h in ("X-Request-Id", "X-Root-Session-Id", "X-Turn-Id"))
        )
        ws = web.WebSocketResponse(max_msg_size=LIMIT + 1, compress=False)
        try:
            await ws.prepare(req)
            msg = await ws.receive()
            if msg.type not in (WSMsgType.BINARY, WSMsgType.TEXT):
                return ws
            self.init_frames.append(msg.data)
            init = unpack(msg.data) if msg.type == WSMsgType.BINARY else json.loads(msg.data)
            self.inits.append(init)
            if init.get("test") == "reject":
                await ws.send_bytes(init["native_error"])
                await ws.close(code=1008)
                return ws
            if init.get("test") != "no_ack":
                assert "resolution" not in init and init["type"] == "init"
                sid = uuid.uuid4().hex
                self.sessions.add(sid)
                await ws.send_bytes(
                    pack(dict(type="init_ack", session_id=sid, original=b"\x00\xff"))
                )
            async for msg in ws:
                if msg.type == WSMsgType.BINARY:
                    await ws.send_bytes(msg.data)
                elif msg.type == WSMsgType.TEXT:
                    if msg.data == "test-worker-disconnect":
                        req.transport.abort()
                        break
                    await ws.send_str(msg.data)
            return ws
        finally:
            asyncio.get_running_loop().call_later(1.5, self.release)


async def until(action, timeout=8):
    async with asyncio.timeout(timeout):
        while not await action():
            await asyncio.sleep(0.05)


async def main(exe, log):
    public, private = uuid.uuid4().hex, uuid.uuid4().hex
    data, adm, prom = port(), port(), port()
    base, admin = f"http://127.0.0.1:{data}", f"http://127.0.0.1:{adm}/workers"
    headers = {
        "Authorization": "Bearer " + public,
        "X-Request-Id": "req-ws",
        "X-Root-Session-Id": "root-ws",
        "X-Turn-Id": "turn-ws",
    }
    async with AsyncExitStack() as stack:
        workers = [
            Worker(n, s, private)
            for n, s in (("high-a", "720p"), ("high-b", "720p"), ("low", "480p"))
        ]
        for w in workers:
            await w.start(stack)
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        key = tmp / "key"
        key.write_text(public)
        key.chmod(0o600)
        output = stack.enter_context(open(log, "wb")) if log else asyncio.subprocess.DEVNULL
        proc = await asyncio.create_subprocess_exec(
            str(exe),
            "--host",
            "127.0.0.1",
            "--port",
            str(data),
            "--admin-host",
            "127.0.0.1",
            "--admin-port",
            str(adm),
            "--prometheus-host",
            "127.0.0.1",
            "--prometheus-port",
            str(prom),
            "--api-key-file",
            str(key),
            "--request-timeout-secs",
            "3",
            cwd=tmp,
            stdout=output,
            stderr=asyncio.subprocess.STDOUT,
        )

        async def stop():
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), 10)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()

        stack.push_async_callback(stop)
        c = await stack.enter_async_context(
            aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        )

        async def alive():
            assert proc.returncode is None, proc.returncode
            try:
                async with c.get(admin, headers=headers) as r:
                    return r.status == 200
            except aiohttp.ClientConnectionError:
                return False

        await until(alive)

        async def register(w, group=None):
            labels = {
                "video.api": "realtime",
                "video.resolution": w.resolution,
                "video.backend_id": w.name,
            }
            if group:
                labels["resource_group"] = group
            async with c.post(
                admin,
                headers=headers,
                json=dict(
                    url=w.url,
                    runtime_type="external",
                    connection_mode="http",
                    api_key=private,
                    labels=labels,
                ),
            ) as r:
                assert r.status in (200, 201, 202), (r.status, await r.text())

        async def connect(query="", extra=None):
            return await c.ws_connect(
                base + GENERATE + query,
                headers={**headers, **(extra or {})},
                max_msg_size=LIMIT + 1,
                compress=0,
            )

        async def reject(query, status, extra=None):
            try:
                ws = await connect(query, extra)
            except aiohttp.WSServerHandshakeError as e:
                assert e.status == status, (query, e.status, status)
                if status in (429, 503):
                    assert int(e.headers["Retry-After"]) > 0
                return
            await ws.close()
            raise AssertionError(f"unexpected upgrade for {query} (expected {status})")

        async def error(ws, code, close):
            msg = await ws.receive(timeout=13)
            assert msg.type == WSMsgType.BINARY, msg
            event = unpack(msg.data)
            info = event["error_info"]
            assert event["type"] == "error" and event["code"] == code, event
            assert (
                info["schema"] == "genesis.error.v1"
                and info["request_id"] == "req-ws"
                and info["incident_id"]
            )
            assert b"private-" not in msg.data
            msg = await ws.receive(timeout=3)
            assert (msg.type, msg.data) == (WSMsgType.CLOSE, close), (code, msg)
            return event

        async def create(query="", init=None, extra=None):
            ws = await connect(query, extra)
            await ws.send_bytes(pack(init or {"type": "init"}))
            msg = await ws.receive(timeout=5)
            assert msg.type == WSMsgType.BINARY, msg
            ack = unpack(msg.data)
            assert (
                ack["type"] == "init_ack"
                and ack["request_id"] == "req-ws"
                and ack["error_schema"] == "genesis.error.v1"
                and ack["original"] == b"\x00\xff"
            ), ack
            return ws, ack

        async def ready():
            try:
                ws = await connect()
            except aiohttp.WSServerHandshakeError as e:
                assert e.status in (429, 503)
                return False
            await ws.close()
            return True

        await reject("", 401, {"Authorization": "Bearer invalid"})
        await register(workers[0])
        await until(ready)
        for value in (None, 720, [], {}, "720P", "private-invalid-resolution"):
            async with await connect() as ws:
                await ws.send_bytes(pack({"type": "init", "resolution": value}))
                assert (await error(ws, "REQUEST_INVALID", 1008))[
                    "legacy_code"
                ] == "invalid_resolution"
        for bad in (
            b"\xc1",
            pack([]),
            pack({"type": "start"}),
            pack({"type": "init"}) + b"\x00",
        ):
            async with await connect() as ws:
                await ws.send_bytes(bad)
                assert (await error(ws, "REQUEST_INVALID", 1008))["legacy_code"] == "invalid_init"
        async with await connect() as ws:
            await ws.send_json({"type": "init", "resolution": "480p"})
            await error(ws, "RESOLUTION_UNAVAILABLE", 1008)
        await reject("?resolution=720p", 400, {"X-Model": "genesis-480p"})
        async with await connect() as ws:
            await error(ws, "INIT_TIMEOUT", 1008)
        assert not workers[0].inits
        print(
            "PASS invalid init/resolution, conflicting selectors, unconfigured pool, 10 s init timeout, public auth",
            flush=True,
        )
        await register(workers[1])
        await register(workers[2])
        await asyncio.sleep(1.25)
        ((a, aa), (b, ab), (lo, al)) = await asyncio.gather(
            create(),
            create("?model=genesis-720p"),
            create(init={"type": "init", "resolution": "480p", "image": b"\xff\x00"}),
        )
        assert {aa["backend_id"], ab["backend_id"]} == {"high-a", "high-b"} and al[
            "backend_id"
        ] == "low"
        assert aa["resolution"] == ab["resolution"] == "720p" and al["resolution"] == "480p"
        assert workers[2].inits == [{"type": "init", "image": b"\xff\x00"}]
        assert all(w.traces == [("req-ws", "root-ws", "turn-ws")] for w in workers)
        for query in ("", "?resolution=480p", "?model=genesis-720p"):
            await reject(query, 429)
        for ack in (aa, ab, al):
            for op in ("health", "finish"):
                async with c.post(
                    base + SESSIONS + "/" + ack["session_id"] + "/" + op,
                    headers=headers,
                ) as r:
                    body = await r.json()
                    assert (
                        r.status == 200
                        and body["owner"] == ack["backend_id"]
                        and body["action"] == op
                    )
                    assert r.headers["Cache-Control"] == "no-store"
        async with c.post(base + SESSIONS + "/absent/finish", headers=headers) as r:
            assert r.status == 404 and (await r.json()) == {
                "code": "SESSION_NOT_FOUND",
                "dh_session_id": "absent",
            }
        large = bytes(range(256)) * (LIMIT // 256)
        await lo.send_bytes(large)
        msg = await lo.receive(timeout=20)
        assert msg.type == WSMsgType.BINARY and msg.data == large
        del msg, large
        await b.send_str("audio.delta: π")
        assert (await b.receive(timeout=2)).data == "audio.delta: π"
        print(
            "PASS concurrent 2 x 720p + 1 x 480p, all busy HTTP 429, "
            "6/6 control calls on owner, exact 64 MiB round trip",
            flush=True,
        )
        start = time.monotonic()
        await lo.close()
        while time.monotonic() - start < 1.5:
            await reject("?resolution=480p", 429)
            await asyncio.sleep(0.05)

        async def low_ready():
            try:
                ws, ack = await create(extra={"X-Resolution": "480p"})
            except aiohttp.WSServerHandshakeError as e:
                assert e.status == 429
                return False
            assert workers[2].released_at >= start + 1.49 and ack["backend_id"] == "low"
            await ws.close()
            return True

        await until(low_ready, 2)
        print(
            f"PASS cleanup protected 1500 ms, first accepted reconnect {(time.monotonic()-start)*1000:.0f} ms",
            flush=True,
        )
        await asyncio.sleep(1.85)
        async with c.post(
            base + SESSIONS + "/" + al["session_id"] + "/health", headers=headers
        ) as r:
            assert r.status == 410 and (await r.json())["owner"] == "low"
        async with await connect() as ws:
            await ws.send_json({"type": "init"})
            assert (await error(ws, "SERVING_BUSY", 1013))["error_info"]["retryable"]
        count = sum(len(w.inits) for w in workers)
        await b.send_str("test-worker-disconnect")
        info = (await error(b, "SERVING_UPSTREAM_UNAVAILABLE", 1011))["error_info"]
        assert info["session_id"] == ab["session_id"] and info["stage"] == "serving_proxy"
        assert sum(len(w.inits) for w in workers) == count
        await a.close()
        await asyncio.sleep(1.85)
        for state, code in (
            ("warming_or_running", "DIT_NOT_READY"),
            ("failed", "DIT_NOT_READY"),
            ("probe_failed", "SERVING_UPSTREAM_UNAVAILABLE"),
        ):
            workers[2].status = state
            await asyncio.sleep(0.65)
            await reject("?resolution=480p", 503)
            async with await connect() as ws:
                await ws.send_json({"type": "init", "resolution": "480p"})
                e = await error(ws, code, 1013)
                assert e["error_info"]["instance_restart_required"] == (state == "failed")
        workers[2].status = "ready"
        native = pack(
            {
                "type": "error",
                "code": "DIT_REQUEST_INVALID",
                "error_info": {
                    "job_id": "worker-original",
                    "cleanup_errors": [{"incident_id": "second"}],
                },
            }
        )
        async with await connect() as ws:
            await ws.send_bytes(pack({"type": "init", "test": "reject", "native_error": native}))
            assert (await ws.receive(timeout=2)).data == native
            assert (await ws.receive(timeout=2)).data == 1008
        async with await connect() as ws:
            await ws.send_bytes(pack({"type": "init", "test": "no_ack"}))
            await error(ws, "SERVING_UPSTREAM_UNAVAILABLE", 1011)
        # With the first worker still cached as idle, fail its TCP handshake.
        # Only the second worker should see the business init.
        await asyncio.sleep(1.85)
        # The oldest release is from the request that returned its native error.
        refused = next(w for w in workers[:2] if w.inits[-1].get("test") == "reject")
        survivor = next(w for w in workers[:2] if w is not refused)
        before = [len(w.inits) for w in (refused, survivor)]
        await refused.runner.cleanup()
        ws, ack = await create("?resolution=720p")
        assert ack["backend_id"] == survivor.name
        assert [len(w.inits) for w in (refused, survivor)] == [before[0], before[1] + 1]
        await ws.close()
        assert all(w.collisions == 0 for w in workers)
        print(
            "PASS structured busy/warming/down, no replay on disconnect, native error preserved, "
            "stalled init bounded, same-pool recovery on worker loss, collisions=0",
            flush=True,
        )

        async def connect_low(query="?resolution=480p", extra=None):
            async with asyncio.timeout(6):
                while True:
                    try:
                        return await connect(query, extra)
                    except aiohttp.WSServerHandshakeError as exc:
                        assert exc.status == 429, exc.status
                        await asyncio.sleep(0.05)

        low = workers[2]
        before = [(len(w.traces), len(w.inits)) for w in workers]
        async with await connect_low():
            pass  # Close before init.
        async with await connect_low() as ws:
            await error(ws, "INIT_TIMEOUT", 1008)
        for obj, cause in [
            ({"type": "init", "resolution": "720p"}, "INVALID_RESOLUTION"),
            ({"type": "init", "resolution": "1080p"}, "INVALID_RESOLUTION"),
            ({"type": "init", "resolution": None}, "INVALID_RESOLUTION"),
            ({"type": "init", "resolution": 480}, "INVALID_RESOLUTION"),
            ({"type": "event"}, "INVALID_INIT"),
        ]:
            async with await connect_low() as ws:
                await ws.send_bytes(pack(obj))
                event = await error(ws, "REQUEST_INVALID", 1008)
                assert event["error_info"]["cause_code"] == cause
        assert [(len(w.traces), len(w.inits)) for w in workers] == before
        assert all(w.collisions == 0 for w in workers)

        # map16 instead of fixmap: re-encoding would change this payload.
        original = b"\xde\x00\x01" + pack("type") + pack("init")
        image = bytes(range(256))
        init = {"type": "init", "resolution": "480p", "image": image}
        for payload in (original, pack(init)):
            async with await connect_low() as ws:
                await ws.send_bytes(payload)
                ack = unpack(await ws.receive_bytes(timeout=5))
                assert ack["type"] == "init_ack" and ack["backend_id"] == low.name
                if payload == original:
                    assert low.init_frames[-1] == original
                else:
                    assert isinstance(low.init_frames[-1], bytes)
                    assert low.inits[-1] == {"type": "init", "image": image}
        async with await connect_low("", {"X-Model": "genesis-480p"}) as ws:
            await ws.send_json({"type": "init", "resolution": "480p"})
            ack = unpack(await ws.receive_bytes(timeout=5))
            assert ack["type"] == "init_ack" and ack["backend_id"] == low.name
            assert isinstance(low.init_frames[-1], str) and low.inits[-1] == {"type": "init"}
        print(
            "PASS explicit 480p: early close, 10 s timeout, conflicts and invalid init caused "
            "zero upstream handshakes; slot reused; original bytes and stripped binary/JSON verified",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("smg", type=Path)
    parser.add_argument("--server-log", type=Path)
    args = parser.parse_args()
    asyncio.run(main(args.smg.resolve(), args.server_log))
