"""Run Omni HTTP or WebSocket regressions with a real SMG and isolated loopback workers."""

import argparse
import asyncio
import hashlib
import json
import socket
import sys
import tempfile
from contextlib import AsyncExitStack
from pathlib import Path

import aiohttp
import msgpack
from aiohttp import web

ROUTES = {
    "gateway": "/v1/inference-session",
    "timeline": "/v1/timeline",
    "reply": "/v1/chat/completions/realtime",
    "brain": "/brain/v1/chat/completions/realtime",
    "classifier": "/v1/task-classification/realtime",
    "action": "/v1/action-recall",
}
PUBLIC = "test-public"
PRIVATE = "test-worker"
TRACE = {
    "X-Request-Id": "omni-http-test",
    "X-Turn-Id": "turn-test",
    "X-Root-Session-Id": "session-test",
}


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Worker:
    def __init__(self, role, name):
        self.role = role
        self.name = name
        self.calls = 0
        self.last_native = None
        self.state = 0
        self.handshakes = 0
        self.health_checks = 0
        self.auth_failures = 0
        self.cascade_gate = asyncio.Event()
        self.cascade_arrived = asyncio.Event()

    async def start(self, stack):
        @web.middleware
        async def auth(req, handler):
            if req.headers.get("Authorization") != "Bearer " + PRIVATE:
                self.auth_failures += 1
                raise web.HTTPNotFound()
            return await handler(req)

        app = web.Application(middlewares=[auth], client_max_size=128 * 1024**2 + 1)
        path = "/brain/health" if self.role == "brain" else "/health"

        async def health(req):
            self.health_checks += 1
            if self.role == "reply":
                return web.json_response(
                    {"status": "healthy", "running": True, "pending_completions": self.state}
                )
            return web.json_response(
                {
                    "ok": True,
                    "runtime": {"workload_admission": {"inflight": self.state}},
                    "admission": {"active": self.state},
                }
            )

        async def http(req):
            assert req.headers.get("X-Request-Id")
            if "X-Turn-Id" in req.headers:
                assert all(req.headers[k] == v for k, v in TRACE.items())
            self.calls += 1
            if self.role == "classifier":
                assert req.content_type == "application/msgpack"
                raw = await req.read()
                if len(raw) < 1024:
                    self.last_native = raw
                data = msgpack.unpackb(raw)
                assert "model" not in data
            else:
                data = await req.json()
            if data.get("disconnect"):
                req.transport.abort()
                return web.Response()
            return web.json_response(
                {
                    "worker": self.name,
                    "extra": data.get("extra"),
                    "bytes": len(data.get("padding", "")),
                },
                headers={"Server-Timing": "worker;dur=1.25"},
            )

        app.router.add_get(path, health)
        app.router.add_get(ROUTES[self.role], self.ws)
        paths = {
            "reply": "/v1/chat/completions",
            "brain": "/brain/v1/chat/completions",
            "classifier": "/v1/task-classification",
            "action": "/v1/action-recall",
        }
        if self.role in paths:
            app.router.add_post(paths[self.role], http)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        stack.push_async_callback(self.runner.cleanup)
        await web.TCPSite(self.runner, "127.0.0.1", 0).start()
        self.url = "http://127.0.0.1:" + str(self.runner.addresses[0][1])

    async def ws(self, req):
        assert req.headers.get("X-Request-Id")
        if "X-Turn-Id" in req.headers:
            assert all(req.headers[k] == v for k, v in TRACE.items())
        self.handshakes += 1
        ws = web.WebSocketResponse(max_msg_size=128 * 1024**2 + 1, compress=False)
        await ws.prepare(req)
        media = None
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.BINARY:
                if media:
                    assert "sha256:" + hashlib.sha256(msg.data).hexdigest() == media["checksum"]
                    await ws.send_json({**media, "type": "input.media.ack"})
                    media = None
                else:
                    await ws.send_bytes(msg.data)
            elif msg.type == aiohttp.WSMsgType.TEXT:
                event = json.loads(msg.data)
                kind = event.get("type")
                if kind == "request.start":
                    await ws.send_json(
                        {
                            "type": "request.ready",
                            "request_id": event["request_id"],
                            "contract_version": 2,
                            "worker": self.name,
                        }
                    )
                elif kind == "test.abort":
                    req.transport.abort()
                    break
                elif kind == "input.media":
                    media = event
                elif kind == "request.cancel":
                    await ws.send_json(
                        {"type": "request.cancelled", "request_id": event["request_id"]}
                    )
                elif kind == "request.commit":
                    if str(event["request_id"]).startswith("overlap-"):
                        self.cascade_arrived.set()
                        await asyncio.wait_for(self.cascade_gate.wait(), 8)
                    await ws.send_json(
                        {
                            "type": "response.completed",
                            "request_id": event["request_id"],
                            "response": {"worker": self.name},
                        }
                    )
                else:
                    await ws.send_str(msg.data)
        return ws


async def register_llm(c, admin, stack):
    app = web.Application()

    async def models(req):
        assert req.headers["Authorization"] == "Bearer " + PRIVATE
        return web.json_response({"data": [{"id": "ordinary-llm", "object": "model"}]})

    async def chat(req):
        assert (await req.json())["model"] == "ordinary-llm"
        return web.json_response(
            {
                "id": "ordinary-response",
                "object": "chat.completion",
                "created": 1,
                "model": "ordinary-llm",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "ordinary"},
                        "finish_reason": "stop",
                    }
                ],
            }
        )

    app.router.add_get("/v1/models", models)
    app.router.add_post("/v1/chat/completions", chat)
    runner = web.AppRunner(app)
    await runner.setup()
    stack.push_async_callback(runner.cleanup)
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    url = f"http://127.0.0.1:{runner.addresses[0][1]}"
    async with c.post(
        admin,
        headers={"Authorization": "Bearer operator-only"},
        json={
            "url": url,
            "runtime_type": "external",
            "connection_mode": "http",
            "api_key": PRIVATE,
        },
    ) as r:
        assert r.status in (200, 201, 202), r.status
    async with asyncio.timeout(10):
        while True:
            async with c.get(admin, headers={"Authorization": "Bearer operator-only"}) as r:
                rows = (await r.json())["workers"]
            if any(w["url"] == url and w.get("is_healthy") for w in rows):
                break
            await asyncio.sleep(0.05)


async def http_cases(c, base, workers):
    paths = {
        "reply": "/omni/v1/chat/completions",
        "action": "/v1/action-recall",
        "classifier": "/v1/task-classification",
        "brain": "/brain/v1/chat/completions",
    }
    for role, path in paths.items():
        owners = set()
        for _ in range(2):
            async with c.post(base + path, json={"extra": "preserved"}, headers=TRACE) as r:
                assert r.status == 200, (role, r.status, await r.text())
                assert r.headers["Server-Timing"] == "worker;dur=1.25"
                body = await r.json()
                assert body["extra"] == "preserved"
                owners.add(body["worker"])
        assert owners == {w.name for w in workers[role]}, (role, owners)
    for role, mib in [("action", 128), ("classifier", 128), ("brain", 64), ("reply", 64)]:
        prefix, suffix = b'{"padding":"', b'"}'
        n = mib * 1024**2 - len(prefix) - len(suffix)
        payload = prefix + b"p" * n + suffix
        async with c.post(
            base + paths[role], data=payload, headers={"Content-Type": "application/json"}
        ) as r:
            assert r.status == 200 and (await r.json())["bytes"] == n, (role, r.status)
        async with c.post(
            base + paths[role], data=payload + b" ", headers={"Content-Type": "application/json"}
        ) as r:
            assert r.status == 413, (role, r.status)
    print("PASS four HTTP routes accepted exact 64/128 MiB JSON and refused limit+1", flush=True)
    for model, header in [("m-reply-1", {}), ("m-reply-0", {"X-Omni-Role": "reply"})]:
        async with c.post(
            base + "/v1/chat/completions",
            json={"model": model, "messages": [], "extra": "custom"},
            headers=header,
        ) as r:
            assert r.status == 200 and (await r.json())["extra"] == "custom"
    before = sum(w.calls for ws in workers.values() for w in ws)
    async with c.post(
        base + "/v1/chat/completions",
        json={"model": "ordinary-llm", "messages": [{"role": "user", "content": "hi"}]},
    ) as r:
        ordinary = await r.json()
        assert r.status == 200 and ordinary["id"] == "ordinary-response", (r.status, ordinary)
    assert before == sum(w.calls for ws in workers.values() for w in ws)
    async with c.post(
        base + paths["classifier"],
        json={
            "model": "m-classifier-0",
            "extra": "json-media",
            "media": [{"media_id": "one", "payload": [0, 128, 255]}],
        },
    ) as r:
        assert r.status == 200
    envelope = msgpack.unpackb(workers["classifier"][0].last_native)
    assert envelope["media"] == [{"media_id": "one", "payload": bytes((0, 128, 255))}]
    assert "model" not in envelope
    native = msgpack.packb({"extra": "native", "media": [b"\xff"]})
    for mime in ("application/msgpack", "application/vnd.sglang-omni.msgpack"):
        async with c.post(
            base + paths["classifier"] + "?model=m-classifier-0",
            data=native,
            headers={"Content-Type": mime},
        ) as r:
            assert r.status == 200 and (await r.json())["extra"] == "native"
        assert workers["classifier"][0].last_native == native
    target = workers["reply"][0]
    target.state = 1
    await asyncio.sleep(0.55)
    async with c.post(base + paths["reply"], json={}) as r:
        assert r.status == 200 and (await r.json())["worker"] != target.name
    async with c.post(base + paths["reply"] + "?model=m-reply-0", json={}) as r:
        assert r.status == 429
    target.state = 0
    await asyncio.sleep(0.55)
    before = sum(w.calls for w in workers["reply"])
    async with c.post(base + paths["reply"], json={"disconnect": True}) as r:
        assert r.status == 502, r.status
    assert sum(w.calls for w in workers["reply"]) == before + 1
    # Refuse TCP before the next health sample. Re-selection is allowed only before sending.
    async with c.post(base + paths["reply"], json={}) as r:
        owner = (await r.json())["worker"]
    oldest = next(w for w in workers["reply"] if w.name != owner)
    await oldest.runner.cleanup()
    async with c.post(base + paths["reply"], json={}) as r:
        assert r.status == 200 and (await r.json())["worker"] == owner
    print(
        "PASS HTTP role pools, model dispatch, LLM coexistence, Server-Timing, reported load, "
        "connect failover and no POST replay",
        flush=True,
    )


async def ws_cases(c, base, admin, workers):
    import uvicorn
    from aiohttp import WSMsgType
    from sglang_omni.serve.inference_gateway.app import (
        InferenceGatewayConfig,
        UpstreamStage,
        create_inference_gateway_app,
    )

    upstream_roles = {
        "reply": "reply",
        "brain": "brain",
        "classifier": "classifier",
        "body": "action",
        "expression": "action",
    }
    root = base.replace("http://", "ws://")
    cfg = InferenceGatewayConfig(
        stages={
            stage: UpstreamStage(root + ROUTES[role], "Bearer " + PUBLIC)
            for stage, role in upstream_roles.items()
        }
    )
    ref_port = port()
    srv = uvicorn.Server(
        uvicorn.Config(
            create_inference_gateway_app(cfg),
            host="127.0.0.1",
            port=ref_port,
            access_log=False,
            log_level="critical",
        )
    )
    async with AsyncExitStack() as stack:
        task = asyncio.create_task(srv.serve())

        async def stop():
            srv.should_exit = True
            await asyncio.wait_for(task, 8)

        stack.push_async_callback(stop)
        async with asyncio.timeout(10):
            while not srv.started:
                if task.done():
                    task.result()
                await asyncio.sleep(0.05)
        async with c.post(
            admin,
            headers={"Authorization": "Bearer operator-only"},
            json={
                "url": f"http://127.0.0.1:{ref_port}",
                "runtime_type": "external",
                "connection_mode": "http",
                "labels": {"omni.role": "gateway", "omni.model": "cascade"},
            },
        ) as r:
            assert r.status in (200, 201, 202), r.status
        async with asyncio.timeout(10):
            while True:
                try:
                    ref = await stack.enter_async_context(
                        c.ws_connect(base + ROUTES["gateway"] + "?model=cascade")
                    )
                    break
                except aiohttp.WSServerHandshakeError as e:
                    if e.status != 503:
                        raise
                    await asyncio.sleep(0.05)
        await ref.send_json(
            {"type": "session.open", "session_id": "omni-regression", "contract_version": 4}
        )
        assert (await ref.receive_json())["type"] == "session.ready"
        media = bytes(range(256)) * 400
        await ref.send_json(
            {
                "type": "media.put",
                "media_id": "sample",
                "kind": "audio",
                "encoding": "pcm16",
                "evidence_role": "user_audio",
                "start_ms": 0,
                "end_ms": 3200,
                "checksum": "sha256:" + hashlib.sha256(media).hexdigest(),
                "payload_bytes": len(media),
            }
        )
        await ref.send_bytes(media)
        ack = await ref.receive_json()
        assert ack.get("media_id") == "sample", ack

        async def stage(name, rid):
            await ref.send_json(
                {
                    "type": "stage.request",
                    "request_id": rid,
                    "stage": name,
                    "payload": {},
                    "media_refs": ["sample"],
                }
            )
            ack = await ref.receive_json(timeout=5)
            assert ack["type"] == "stage.accepted", ack
            return await ref.receive_json(timeout=5)

        for name, role in upstream_roles.items():
            observed = set()
            for i in range(2):
                reply = await stage(name, f"{name}-{i}")
                assert reply["type"] == "stage.completed", reply
                observed.add(reply["response"]["worker"])
            assert observed == {w.name for w in workers[role]}, (name, observed)
        # Hold two committed stages per role until both distinct Workers have received them.
        for name, role in (
            ("reply", "reply"),
            ("brain", "brain"),
            ("classifier", "classifier"),
            ("body", "action"),
        ):
            ids = {f"overlap-{name}-{i}" for i in range(2)}
            for rid in ids:
                await ref.send_json(
                    {
                        "type": "stage.request",
                        "stage": name,
                        "request_id": rid,
                        "payload": {},
                        "media_refs": ["sample"],
                    }
                )
            await asyncio.wait_for(
                asyncio.gather(*(w.cascade_arrived.wait() for w in workers[role])), 6
            )
            for w in workers[role]:
                w.cascade_gate.set()
            received = {"stage.accepted": set(), "stage.completed": set()}
            for _ in range(4):
                e = await ref.receive_json(timeout=5)
                assert e["type"] in received, e
                received[e["type"]].add(e["request_id"])
            assert all(s == ids for s in received.values())
        print(
            "PASS overlapping committed stages occupied separate Workers in all four v2 role pools",
            flush=True,
        )
        async with AsyncExitStack() as occupied:

            async def hold(i):
                w = await occupied.enter_async_context(c.ws_connect(base + ROUTES["reply"]))
                await w.send_json(
                    {"type": "request.start", "contract_version": 2, "request_id": str(i)}
                )
                return (await w.receive_json())["worker"]

            assert len(set(await asyncio.gather(hold(0), hold(1)))) == 2
            async with c.ws_connect(base + ROUTES["reply"]):
                pass
            err = await stage("reply", "full")
            assert (err["type"], err["code"], err["retryable"]) == (
                "stage.error",
                "overloaded",
                True,
            ), err
        await asyncio.sleep(0.15)
        assert (await stage("reply", "available"))["type"] == "stage.completed"
        print(
            "PASS unmodified InferenceGateway v4: all five stages selected both replicas, media "
            "checksums and acknowledgements matched; saturated v2 produced retryable overloaded; next stage succeeded",
            flush=True,
        )
    for role, path in ROUTES.items():
        try:
            await c.ws_connect(base + path + "?model=missing-model")
        except aiohttp.WSServerHandshakeError as e:
            assert e.status == 503
        else:
            raise AssertionError("empty role/model upgraded")
        async with c.ws_connect(
            base + path + ("?model=m-gateway-0" if role == "gateway" else ""),
            headers=TRACE,
            compress=0,
            max_msg_size=128 * 1024**2 + 1,
        ) as w:
            if role in ("gateway", "timeline"):
                marker = ' { "type": "test.ping" } '
                await w.send_str(marker)
                assert (await w.receive()).data == marker
            else:
                await w.send_json({"type": "request.cancel", "request_id": "cancel"})
                assert (await w.receive_json()) == {
                    "type": "request.cancelled",
                    "request_id": "cancel",
                }
            if role == "action":
                payload = bytes(range(256)) * (128 * 1024**2 // 256)
                await w.send_bytes(payload)
                m = await w.receive(timeout=20)
                assert m.type == WSMsgType.BINARY, (m.type, w.close_code, w.exception())
                assert m.data == payload
        await asyncio.sleep(0.03)
    for role in ("gateway", "timeline"):
        path = ROUTES[role] + ("?model=m-gateway-0" if role == "gateway" else "")
        async with AsyncExitStack() as hold:
            for _ in range(1 if role == "gateway" else 2):
                await hold.enter_async_context(c.ws_connect(base + path))
            try:
                await c.ws_connect(base + path)
            except aiohttp.WSServerHandshakeError as e:
                assert e.status == 429
            else:
                raise AssertionError("long session upgraded over capacity")
    before = sum(w.handshakes for w in workers["action"])
    async with c.ws_connect(base + ROUTES["action"]) as w:
        await w.send_json({"type": "test.abort"})
        assert (await w.receive(timeout=5)).type in (
            WSMsgType.CLOSE,
            WSMsgType.CLOSED,
            WSMsgType.ERROR,
        )
    assert sum(w.handshakes for w in workers["action"]) == before + 1
    # Abort the oldest live listener before a background probe can mark it down.
    async with c.ws_connect(base + ROUTES["action"]) as w:
        await w.send_json({"type": "request.start", "contract_version": 2, "request_id": "owner"})
        owner = (await w.receive_json())["worker"]
    await asyncio.sleep(0.03)
    dead = next(w for w in workers["action"] if w.name != owner)
    await dead.runner.cleanup()
    async with c.ws_connect(base + ROUTES["action"]) as w:
        await w.send_json(
            {"type": "request.start", "contract_version": 2, "request_id": "survives"}
        )
        assert (await w.receive_json())["worker"] == owner
    print(
        "PASS six socket routes, capacity/empty probes, cancel acknowledgement, exact 128 MiB "
        "duplex transfer and WS pre-send failover",
        flush=True,
    )


async def management_cli(admin, key, private, stack):
    script = Path(__file__).resolve().parents[2] / "examples/omni-service/worker.py"

    async def run(*args):
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            str(script),
            "--admin-url",
            admin.removesuffix("/workers"),
            "--admin-token-file",
            str(key),
            *args,
            stdout=asyncio.subprocess.PIPE,
        )
        output, _ = await proc.communicate()
        assert proc.returncode == 0
        return json.loads(output)

    registered = await run("list")
    assert len(registered) == 12 and all(w["labels"].get("omni.role") for w in registered)
    worker = Worker("timeline", "cli")
    await worker.start(stack)
    await run(
        "add",
        "--url",
        worker.url,
        "--role",
        "timeline",
        "--capacity",
        "1",
        "--token-file",
        str(private),
    )
    async with asyncio.timeout(10):
        while True:
            rows = await run("list")
            found = next((w for w in rows if w["url"] == worker.url), None)
            if found and worker.health_checks:
                break
            await asyncio.sleep(0.05)
    await run("remove", found["id"])
    async with asyncio.timeout(10):
        while any(w["url"] == worker.url for w in await run("list")):
            await asyncio.sleep(0.05)
    print(
        "PASS operator CLI listed six roles, added and removed an authenticated worker", flush=True
    )


async def main(args):
    async with AsyncExitStack() as stack:
        tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        key = tmp / "public"
        key.write_text(PUBLIC)
        key.chmod(0o600)
        admin_list = tmp / "admin-list"
        admin_list.write_text("fixture:Test operator:admin:operator-only")
        operator = tmp / "operator"
        operator.write_text("operator-only")
        private = tmp / "private"
        private.write_text(PRIVATE)
        for f in (admin_list, operator, private):
            f.chmod(0o600)
        data, admin, metrics = port(), port(), port()
        log = stack.enter_context(open(args.log, "wb"))
        proc = await asyncio.create_subprocess_exec(
            str(args.smg.resolve()),
            "--host",
            "127.0.0.1",
            "--port",
            str(data),
            "--admin-host",
            "127.0.0.1",
            "--admin-port",
            str(admin),
            "--prometheus-host",
            "127.0.0.1",
            "--prometheus-port",
            str(metrics),
            "--api-key-file",
            str(key),
            "--control-plane-api-keys-file",
            str(admin_list),
            cwd=tmp,
            stdout=log,
            stderr=log,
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
            aiohttp.ClientSession(
                headers={"Authorization": "Bearer " + PUBLIC},
                timeout=aiohttp.ClientTimeout(total=25),
            )
        )
        base = f"http://127.0.0.1:{data}"
        admin = f"http://127.0.0.1:{admin}/workers"
        async with asyncio.timeout(12):
            while True:
                try:
                    async with c.get(admin, headers={"Authorization": "Bearer operator-only"}) as r:
                        if r.status == 200:
                            break
                except aiohttp.ClientConnectionError:
                    pass
                await asyncio.sleep(0.05)
        workers = {}
        for role in ROUTES:
            workers[role] = []
            for i in range(2):
                w = Worker(role, f"{role}-{i}")
                await w.start(stack)
                workers[role].append(w)
                url = w.url + ("/brain" if role == "brain" and i == 0 else "")
                async with c.post(
                    admin,
                    headers={"Authorization": "Bearer operator-only"},
                    json={
                        "url": url,
                        "runtime_type": "external",
                        "connection_mode": "http",
                        "api_key": PRIVATE,
                        "labels": {
                            "omni.role": role,
                            "omni.max_concurrency": "1",
                            "omni.model": "m-" + w.name,
                        },
                    },
                ) as r:
                    assert r.status in (200, 201, 202), (r.status, await r.text())
        async with asyncio.timeout(15):
            while any(w.health_checks < 1 for ws in workers.values() for w in ws):
                await asyncio.sleep(0.05)
        await asyncio.sleep(0.25)
        if args.phase == "http":
            await management_cli(admin, operator, private, stack)
            await register_llm(c, admin, stack)
            await http_cases(c, base, workers)
        else:
            await ws_cases(c, base, admin, workers)
        assert all(w.auth_failures == 0 for ws in workers.values() for w in ws)
        print(
            "PASS 12 Workers dynamically registered; private health and forward credentials; no auth mismatch",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("smg", type=Path)
    parser.add_argument("phase", choices=["http", "ws"])
    parser.add_argument("--log", required=True, type=Path)
    asyncio.run(main(parser.parse_args()))
