"""Exercise streaming and attempt bookkeeping through both Chat routes."""

import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

exe = Path(sys.argv[1]).resolve()

class MockUpstream(BaseHTTPRequestHandler):
    dispatched_models = []
    models = ("mock-model", "paid-model", "unconfirmed-model")

    def log_message(self, *args):
        pass

    def do_GET(self):
        data = json.dumps({
            "object": "list",
            "data": [{"id": model, "object": "model"} for model in self.models],
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        params = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.dispatched_models.append(params["model"])
        prompt = params.get("messages", [{}])[0].get("content")
        if prompt == "timeout-headers":
            time.sleep(3)
            return
        if not params.get("stream"):
            reply = b'{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(reply)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if prompt == "timeout-first-event":
            time.sleep(3)
            return
        self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"hello"}}]}\n\n')
        self.wfile.flush()
        time.sleep(.1)
        if params["messages"][0]["content"] == "clean":
            self.wfile.write(b'data: {"choices":[{"index":0,"finish_reason":"stop","delta":{}}]}\n\n')
            self.wfile.write(b'data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}\n\n')

with ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream) as upstream:
    Thread(target=upstream.serve_forever, daemon=True).start()
    with socket.socket() as bind:
        bind.bind(("127.0.0.1", 0))
        port = bind.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="harbor-stream-test-") as temp:
        root = Path(temp)
        (root / "config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 2}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models:
    local: [mock-model, paid-model]
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
  routing_groups:
    allowed: {{enabled: true, providers: [local], models: [mock-model]}}
    restricted: {{enabled: true, providers: [local], models: [other-model]}}
    stopped: {{enabled: false, providers: [disabled-only], models: [disabled-only-model]}}
  agent_profiles:
    allowed-agent: {{enabled: true, provider_groups: [allowed]}}
    orphan-agent: {{enabled: true, provider_groups: [missing]}}
    stopped-agent: {{enabled: false, provider_groups: [allowed]}}
    restricted-agent: {{enabled: true, provider_groups: [restricted]}}
models:
  mock-model: {{provider: local, model: mock-model}}
  paid-model: {{provider: local, model: paid-model}}
  unconfirmed-model: {{provider: local, model: unconfirmed-model}}
providers:
  local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{upstream.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: local-only, tier: free}}]
""", encoding="utf-8")
        (root / "state.json").write_text(json.dumps({"version":1, "providers":{},
            "provider_gates":{"local":list(MockUpstream.models)},
            "fallback_chains":{"cost-test":["paid-model", "unconfirmed-model", "mock-model"]},
            "updated_at":0}))
        with open(root / "test.log", "w+", encoding="utf-8") as log:
            app = subprocess.Popen([str(exe)], cwd=root, stdout=log, stderr=subprocess.STDOUT,
                env={**os.environ, "RUST_LOG": "info"})
            try:
                for _ in range(100):
                    if app.poll() is not None:
                        raise RuntimeError(f"gateway exited {app.returncode}")
                    try:
                        with urlopen(f"http://127.0.0.1:{port}/health/live", timeout=2) as res:
                            if res.status == 200:
                                break
                    except (URLError, TimeoutError):
                        time.sleep(.1)
                else:
                    raise RuntimeError("gateway not ready")
                with contextlib.closing(sqlite3.connect(root / "state.db")) as db:
                    db.execute("""
                        INSERT INTO model_meta (provider, model_id, pricing_prompt, first_seen_at, last_updated_at)
                        VALUES ('local', 'paid-model', 0.000001, 1, 1)
                    """)
                    db.commit()

                def request(path, body=None):
                    req = Request(f"http://127.0.0.1:{port}{path}",
                        data=json.dumps(body).encode() if body is not None else None,
                        headers={"Content-Type":"application/json"})
                    try:
                        with urlopen(req, timeout=10) as res:
                            return res.status, res.read()
                    except HTTPError as exc:
                        return exc.code, exc.read()

                status, body = request("/v1/models")
                advertised = {entry["id"] for entry in json.loads(body)["data"]}
                assert status == 200 and advertised == {"mock-model", "auto:cost-test"}, advertised

                seen = len(MockUpstream.dispatched_models)
                for model, expected_status, error_code in [
                    ("paid-model", 402, "paid_model"),
                    ("unconfirmed-model", 403, "free_model_unconfirmed"),
                ]:
                    for stream in (False, True):
                        body = {"model":model, "stream":stream,
                            "messages":[{"role":"user", "content":"clean"}]}
                        status, response = request("/v1/chat/completions", body)
                        assert status == expected_status, (model, stream, status, response)
                        assert json.loads(response)["error"]["code"] == error_code, response
                        status, response = request("/auto/v1/chat/completions", body)
                        assert status >= 400, (model, stream, status, response)
                    status, response = request("/v1/embeddings", {"model":model, "input":"hello"})
                    assert status == expected_status, (status, response)
                assert MockUpstream.dispatched_models[seen:] == [], MockUpstream.dispatched_models

                for stream in (False, True):
                    status, response = request("/v1/chat/completions", {
                        "model":"auto:cost-test", "stream":stream,
                        "messages":[{"role":"user", "content":"clean"}],
                    })
                    assert status == 200, (stream, status, response)
                assert MockUpstream.dispatched_models[seen:] == ["mock-model", "mock-model"]
                print("Paid and unconfirmed routes blocked before dispatch; free fallback verified")

                # Exercise every real adaptive namespace, not only pure selection tests.
                for route in ("/auto", "/local", "/provider-groups/allowed", "/agents/allowed-agent"):
                    for model in ("auto", "coding-auto", "mock-model"):
                        for stream in (False, True):
                            seen = len(MockUpstream.dispatched_models)
                            status, response = request(route + "/v1/chat/completions", {
                                "model": model, "stream": stream,
                                "messages": [{"role": "user", "content": "clean"}],
                            })
                            assert status == 200, (route, model, stream, status, response)
                            assert MockUpstream.dispatched_models[seen:] == ["mock-model"], (route, model, stream)
                for route in ("/provider-groups/restricted", "/provider-groups/stopped",
                              "/provider-groups/missing", "/agents/orphan-agent",
                              "/agents/stopped-agent", "/agents/restricted-agent"):
                    for model in ("auto", "mock-model"):
                        for stream in (False, True):
                            seen = len(MockUpstream.dispatched_models)
                            status, response = request(route + "/v1/chat/completions", {
                                "model": model, "stream": stream,
                                "messages": [{"role": "user", "content": "clean"}],
                            })
                            assert status >= 400, (route, model, stream, status, response)
                            assert MockUpstream.dispatched_models[seen:] == [], (route, model, stream)
                status, body = request("/provider-groups/allowed/v1/models")
                assert status == 200 and {x["id"] for x in json.loads(body)["data"]} == {"mock-model"}, body
                status, body = request("/agents/orphan-agent/v1/models")
                assert status >= 400 or not json.loads(body)["data"], body
                print("All Auto namespaces: model locking, group isolation, stream/nonstream verified")

                # Console's actual diagnostic and trace HTTP contract.
                seen = len(MockUpstream.dispatched_models)
                status, body = request("/admin/routing/diagnostics/resolve?model=auto")
                assert status == 200, body
                data = json.loads(body)
                assert data["sample_only"] is True, data
                candidates = data["auto_diagnostics"]["candidates"]
                assert candidates and {x["model"] for x in candidates} == {"mock-model"}, data
                for candidate in candidates:
                    assert isinstance(candidate["quota_headroom_known"], bool), candidate
                    assert "known_request_slots" in candidate and "estimated_completion_ms" in candidate
                    assert {"reliability", "task_fit", "performance", "quota"} <= candidate["breakdown"].keys()
                assert b"local-only" not in body
                # Telemetry is eventually consistent; do not block inference on SQLite.
                deadline = time.monotonic() + 5
                while True:
                    status, body = request("/admin/metadata/attempts/recent?limit=20")
                    assert status == 200, body
                    traces = json.loads(body)["traces"]
                    if traces and any(n["dispatched"] for t in traces for n in t["attempts"]):
                        break
                    assert time.monotonic() < deadline, body
                    time.sleep(.05)
                assert traces and any(n["dispatched"] for t in traces for n in t["attempts"]), body
                assert all(isinstance(n["dispatched"], bool) for t in traces for n in t["attempts"])
                assert b"local-only" not in body
                assert MockUpstream.dispatched_models[seen:] == []
                print("Console HTTP contract: Auto diagnostics and trace dispatch fields verified")


                def model_usage(db):
                    return db.execute("""
                        SELECT COALESCE(SUM(success_count), 0), COALESCE(SUM(error_count), 0),
                               COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0)
                        FROM model_usage WHERE provider = 'local' AND model_id = 'mock-model'
                    """).fetchone()

                # Allow previous fixture events to reach the database before baselining.
                deadline = time.monotonic() + 5
                while True:
                    with contextlib.closing(sqlite3.connect(root / "state.db")) as db:
                        count = db.execute("SELECT COUNT(*) FROM request_attempts WHERE provider = 'local' AND model_id = 'mock-model' AND success = 1").fetchone()[0]
                    if count >= 26:
                        break
                    assert time.monotonic() < deadline, count
                    time.sleep(.05)
                time.sleep(.4)
                for route in ("/v1/chat/completions", "/auto/v1/chat/completions"):
                    for prompt in ("clean", "truncated"):
                        with contextlib.closing(sqlite3.connect(root / "state.db")) as db:
                            before = model_usage(db)
                        data = json.dumps({"model":"mock-model", "stream":True,
                            "messages":[{"role":"user", "content":prompt}]}).encode()
                        req = Request(f"http://127.0.0.1:{port}{route}",
                            data=data, headers={"Content-Type":"application/json"})
                        try:
                            with urlopen(req, timeout=10) as reply:
                                assert reply.status == 200
                                request_id = reply.headers["X-Request-Id"]
                                assert request_id
                                body = reply.read()
                        except HTTPError as exc:
                            raise RuntimeError(exc.read().decode()) from exc
                        assert b"hello" in body, body
                        if prompt == "clean":
                            assert body.count(b"data: [DONE]") == 1 and b"completion_tokens" in body, body
                            assert b'"error"' not in body, body
                        else:
                            assert b"data: [DONE]" not in body and b'"stream_error"' in body, body
                        deadline = time.monotonic() + 5
                        expected = (1, 0, 7, 3) if prompt == "clean" else (0, 1, 0, 0)
                        while True:
                            with contextlib.closing(sqlite3.connect(root / "state.db")) as db:
                                rows = db.execute("select success from request_attempts where request_id = ?", (request_id,)).fetchall()
                                after = model_usage(db)
                            delta = tuple(end - start for start, end in zip(before, after))
                            if rows == [(int(prompt == "clean"),)] and (not route.startswith("/auto/") or delta == expected):
                                break
                            assert time.monotonic() < deadline, (request_id, rows, delta, expected, body)
                            time.sleep(.05)
                        time.sleep(.4)
                        print(route, prompt, "HTTP, SSE, and SQLite attempt verified")
                for route in ("/v1/chat/completions", "/auto/v1/chat/completions"):
                    for prompt, phase in [("timeout-headers", "response_headers"),
                                          ("timeout-first-event", "first_event")]:
                        size = (root / "test.log").stat().st_size
                        status, response = request(route, {
                            "model":"mock-model", "stream":True,
                            "messages":[{"role":"user", "content":prompt}],
                        })
                        assert status == 504, (route, phase, status, response)
                        with (root / "test.log").open("rb") as tail:
                            tail.seek(size)
                            recent = tail.read()
                        assert b"stream_open_deadline" in recent and phase.encode() in recent, recent
                print("Stream opening timeout recorded by phase on both Chat routes")
            except BaseException:
                log.flush()
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                app.terminate()
                app.wait(timeout=10)
                upstream.shutdown()

# Independent, isolated Console live-flow contract.
for concurrency in (1, 8, 32, 128):
    subprocess.run([sys.executable, str(Path(__file__).with_name("smoke_live_flow.py")), str(exe), str(concurrency)], check=True)

# Cover both protocols through the same CI smoke suite on Linux and Windows.
subprocess.run([sys.executable, str(Path(__file__).with_name("smoke_observation_scope.py")), str(exe)], check=True)

# Keep the initial-BOM HTTP and error-boundary fixture in the regular stream suite.
subprocess.run([sys.executable, str(Path(__file__).with_name("smoke_sse_bom.py")), str(exe)], check=True)
