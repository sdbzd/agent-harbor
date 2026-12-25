"""Isolated HTTP regression for SSE initial UTF-8 BOM and error boundaries."""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

exe = Path(sys.argv[1]).resolve()
BOM = b"\xef\xbb\xbf"
DONE = b"data: [DONE]\r\n\r\n"
CONTENT = "\u4e2d\ufeff\u6587"


def frame(delta, reason=None):
    value = {"id": "chatcmpl-bom-fixture", "object": "chat.completion.chunk",
             "created": 1700000000, "model": "mock-model",
             "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
    return ("data: " + json.dumps(value, ensure_ascii=False) + "\r\n\r\n").encode()


def inspect(raw):
    answers = []
    terminals = 0
    error = False
    for line in raw.splitlines():
        if not line.startswith(b"data:"):
            continue
        data = line[5:].strip()
        if data == b"[DONE]":
            terminals += 1
            continue
        obj = json.loads(data)
        error |= obj.get("error") is not None
        for choice in obj.get("choices", []):
            delta = choice.get("delta", {})
            if isinstance(delta.get("content"), str):
                answers.append(delta["content"])
    return "".join(answers), terminals, error


def case(route, kind):
    calls = []
    label = "bom-fixture-" + kind

    class Upstream(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}')

        def do_POST(self):
            obj = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if obj.get("messages", [{}])[-1].get("content") != label:
                self.send_response(400)
                self.end_headers()
                return
            calls.append(obj)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            try:
                for byte in BOM:
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
                    time.sleep(.01)
                if kind == "first-error":
                    self.wfile.write(b"event: error\r\n")
                    self.wfile.write(frame({"content": "UNUSABLE"}, "stop") + DONE)
                else:
                    self.wfile.write(frame({"role": "assistant", "content": CONTENT}))
                    self.wfile.flush()
                    time.sleep(.1)
                    if kind == "postcommit-error":
                        self.wfile.write(b"event: error\r\n")
                        self.wfile.write(frame({"content": "UNUSABLE"}, "stop") + DONE)
                    else:
                        self.wfile.write(frame({}, "stop") + DONE)
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Upstream) as up, tempfile.TemporaryDirectory(prefix="harbor-bom-") as td:
        Thread(target=up.serve_forever, daemon=True).start()
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        root = Path(td)
        (root / "config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 5}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
adaptive_routing: {{enabled: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models: {{mock: [mock-model]}}
models: {{mock-model: {{provider: mock, model: mock-model}}}}
providers:
  mock:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: synthetic-only, tier: free}}]
""", encoding="utf-8")
        (root / "state.json").write_text(json.dumps({"version": 1, "providers": {},
            "provider_gates": {"mock": ["mock-model"]}, "fallback_chains": {}, "updated_at": 0}), encoding="utf-8")
        env = {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "WINDIR", "TMP", "TEMP", "TMPDIR") if k in os.environ}
        env.update({"NO_PROXY": "127.0.0.1,localhost", "HTTP_PROXY": "http://127.0.0.1:9",
                    "HTTPS_PROXY": "http://127.0.0.1:9", "ALL_PROXY": "http://127.0.0.1:9",
                    "HARBOR_OFFLINE_PUBLIC_CATALOG": "1", "RUST_LOG": "info", "RUST_LOG_STYLE": "never"})

        def request(path, body=None):
            req = Request(f"http://127.0.0.1:{port}{path}",
                          data=None if body is None else json.dumps(body).encode(),
                          headers={"Content-Type": "application/json"})
            try:
                with urlopen(req, timeout=10) as res:
                    return res.status, res.read()
            except HTTPError as error:
                return error.code, error.read()

        with (root / "gateway.log").open("w+b") as log, subprocess.Popen(
            [str(exe)], cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
        ) as app:
            try:
                for _ in range(120):
                    assert app.poll() is None, app.returncode
                    try:
                        if request("/health/live")[0] == 200:
                            break
                    except (URLError, TimeoutError):
                        time.sleep(.05)
                else:
                    raise AssertionError("gateway not ready")
                status, raw = request(route, {"model": "mock-model", "stream": True,
                    "messages": [{"role": "user", "content": label}]})
                assert len(calls) == 1 and calls[0]["stream"] is True, (route, kind, status, len(calls), raw)
                content, terminals, error = inspect(raw)
                if kind == "valid":
                    assert status == 200 and content == CONTENT and terminals == 1 and not error, (status, raw)
                elif kind == "first-error":
                    assert not content and terminals == 0 and (status >= 400 or error), (status, raw)
                else:
                    assert status == 200 and content == CONTENT and terminals == 0 and error, (status, raw)
                print(route, kind, "exact 1 dispatch; BOM and terminal boundary verified", flush=True)
            except BaseException:
                log.seek(0)
                print(log.read()[-8000:].decode("ascii", errors="backslashreplace"), file=sys.stderr)
                raise
            finally:
                if app.poll() is None:
                    app.terminate()
                    app.wait(timeout=10)
                up.shutdown()


for route in ("/v1/chat/completions", "/auto/v1/chat/completions"):
    for kind in ("valid", "first-error", "postcommit-error"):
        case(route, kind)
