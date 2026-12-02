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
    tool_sizes = []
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
        if prompt == "compression-replay":
            tool_text = next(m["content"] for m in params["messages"] if m["role"] == "tool")
            self.tool_sizes.append(len(tool_text))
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
adaptive_routing: {{enabled: true}}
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

                # Once the client has received content, replaying the request could
                # duplicate output or tool actions. Observe the actual upstream calls.
                seen = len(MockUpstream.dispatched_models)
                status, response = request("/v1/chat/completions", {
                    "model": "auto:cost-test", "stream": True,
                    "messages": [{"role": "user", "content": "truncated"}],
                })
                assert status == 200, (status, response)
                assert b"hello" in response and b'"stream_error"' in response, response
                assert b"data: [DONE]" not in response, response
                assert MockUpstream.dispatched_models[seen:] == ["mock-model"]
                print("Interrupted fallback stream surfaced to client with one upstream dispatch")

                # Send the same local tool transcript with compression off and on.
                transcript = "completed step successfully\n" * 256
                replay = {"model": "mock-model", "messages": [
                    {"role": "user", "content": "compression-replay"},
                    {"role": "assistant", "content": None, "tool_calls": [
                        {"id": "call_1", "type": "function", "function": {"name": "run", "arguments": "{}"}}]},
                    {"role": "tool", "tool_call_id": "call_1", "content": transcript},
                ]}
                config = root / "config.yaml"
                baseline = config.read_text(encoding="utf-8")
                # Python serves as a deterministic RTK stand-in on both CI platforms.
                (root / "log").write_text('print("summary")', encoding="utf-8")
                for enabled in (False, True):
                    if enabled:
                        config.write_text(baseline + "\ncontext_compression:\n  enabled: true\n"
                            + "  min_message_tokens: 1\n  command: " + json.dumps(sys.executable) + "\n",
                            encoding="utf-8")
                        code, result = request("/admin/hot-reload/reload", {})
                        assert code == 200 and json.loads(result)["success"], result
                    started = time.monotonic()
                    code, result = request("/v1/chat/completions", replay)
                    assert code == 200 and json.loads(result)["choices"][0]["message"]["content"] == "ok", result
                    print("Local compression replay", enabled, "elapsed_ms", round(1000 * (time.monotonic() - started)))
                assert MockUpstream.tool_sizes == [len(transcript), len("summary")], MockUpstream.tool_sizes
                config.write_text(baseline, encoding="utf-8")
                code, result = request("/admin/hot-reload/reload", {})
                assert code == 200 and json.loads(result)["success"], result

                correlated = Request(f"http://127.0.0.1:{port}/v1/chat/completions",
                    data=json.dumps(replay).encode(), headers={"Content-Type": "application/json",
                        "X-Task-Id": "stream-smoke-task", "X-Request-Id": "stream-smoke-request"})
                with urlopen(correlated, timeout=10) as response:
                    assert response.headers["X-Request-Id"] == "stream-smoke-request"
                with (root / "test.log").open(encoding="utf-8") as recorded:
                    assert any("agent_task_request" in line and "stream-smoke-task" in line
                               and "stream-smoke-request" in line for line in recorded)

                def model_usage(db):
                    return db.execute("""
                        SELECT COALESCE(SUM(success_count), 0), COALESCE(SUM(error_count), 0),
                               COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0)
                        FROM model_usage WHERE provider = 'local' AND model_id = 'mock-model'
                    """).fetchone()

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
                        with contextlib.closing(sqlite3.connect(root / "state.db")) as db:
                            rows = db.execute("select success from request_attempts where request_id = ?", (request_id,)).fetchall()
                            assert rows == [(int(prompt == "clean"),)], (request_id, rows, body)
                            if route.startswith("/auto/"):
                                after = model_usage(db)
                                delta = tuple(end - start for start, end in zip(before, after))
                                expected = (1, 0, 7, 3) if prompt == "clean" else (0, 1, 0, 0)
                                assert delta == expected, (request_id, delta, expected)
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
