"""Exercise streaming and attempt bookkeeping through both Chat routes."""

import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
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
    def log_message(self, *args):
        pass

    def do_GET(self):
        data = json.dumps({"object": "list", "data": [{"id": "mock-model", "object": "model"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        params = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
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
        (root / "config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 10}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
adaptive_routing: {{enabled: true}}
models:
  mock-model: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{upstream.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: local-only, tier: free}}]
""", encoding="utf-8")
        (root / "state.json").write_text(json.dumps({"version":1, "providers":{},
            "provider_gates":{"local":["mock-model"]}, "updated_at":0}))
        with open(root / "test.log", "w+", encoding="utf-8") as log:
            app = subprocess.Popen([str(exe)], cwd=root, stdout=log, stderr=subprocess.STDOUT)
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
            except BaseException:
                log.flush()
                log.seek(0)
                print(log.read(), file=sys.stderr)
                raise
            finally:
                app.terminate()
                app.wait(timeout=10)
                upstream.shutdown()
