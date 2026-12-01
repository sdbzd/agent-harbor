"""Verify that HTTP inference and admin reload see coherent runtime revisions."""

from concurrent.futures import ThreadPoolExecutor, TimeoutError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time
from urllib.error import URLError
from urllib.request import Request, urlopen


class MockUpstream(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"data":[{"id":"mock-model"}]}')

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.append((self.headers.get("Authorization"), body))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"ok"}}]}\n\n')
        self.wfile.flush()
        if self.server.pause:
            self.server.release.wait(8)
        self.wfile.write(b'data: {"choices":[{"index":0,"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')


def start_upstream(pause):
    server = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
    server.requests = []
    server.pause = pause
    server.release = Event()
    Thread(target=server.serve_forever, daemon=True).start()
    return server


def config_text(gateway_port, upstream, key, usage):
    return f"""server: {{host: 127.0.0.1, port: {gateway_port}}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
models:
  mock-model: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    base_url: http://127.0.0.1:{upstream.server_port}/v1
    request_stream_usage: {str(usage).lower()}
    keys: [{{value: {key}, tier: free}}]
"""


def open_stream(base):
    request = Request(
        base + "/v1/chat/completions",
        data=json.dumps({"model": "mock-model", "stream": True,
                         "messages": [{"role": "user", "content": "test"}]}).encode(),
        headers={"Content-Type": "application/json"},
    )
    return urlopen(request, timeout=9)


def reload_now(base):
    with urlopen(Request(base + "/admin/hot-reload/reload", method="POST"), timeout=9) as response:
        return json.load(response)


def verify(exe):
    with start_upstream(True) as old, start_upstream(False) as new, socket.socket() as bind:
        bind.bind(("127.0.0.1", 0))
        port = bind.getsockname()[1]
        bind.close()
        base = f"http://127.0.0.1:{port}"
        with tempfile.TemporaryDirectory(prefix="harbor-reload-") as temp:
            root = Path(temp)
            config = root / "config.yaml"
            config.write_text(config_text(port, old, "old-key", False), encoding="utf-8")
            (root / "state.json").write_text(json.dumps({
                "version": 1, "providers": {}, "provider_gates": {"local": ["mock-model"]},
                "updated_at": 0,
            }), encoding="utf-8")
            with (root / "gateway.log").open("w+", encoding="utf-8") as log:
                gateway = subprocess.Popen([str(exe)], cwd=root, stdout=log, stderr=subprocess.STDOUT)
                try:
                    for _ in range(100):
                        assert gateway.poll() is None, "gateway failed to start"
                        try:
                            with urlopen(base + "/health/live", timeout=2) as response:
                                assert response.status == 200
                            break
                        except (URLError, TimeoutError):
                            time.sleep(.1)
                    else:
                        raise RuntimeError("gateway did not start")

                    with open_stream(base) as existing, ThreadPoolExecutor(max_workers=1) as executor:
                        try:
                            assert b'"content":"ok"' in existing.readline()
                            config.write_text(config_text(port, new, "new-key", True), encoding="utf-8")
                            pending = executor.submit(reload_now, base)
                            try:
                                result = pending.result(timeout=.35)
                            except TimeoutError:
                                pass
                            else:
                                raise AssertionError(f"reload finished while the old stream was active: {result}")
                            assert len(old.requests) == 1 and not new.requests
                            old.release.set()
                            assert b"[DONE]" in existing.read()
                            assert pending.result(timeout=6)["success"]
                        finally:
                            old.release.set()

                    with open_stream(base) as response:
                        assert b"[DONE]" in response.read()
                    assert [key for key, _ in old.requests] == ["Bearer old-key"]
                    assert [key for key, _ in new.requests] == ["Bearer new-key"]
                    assert "stream_options" not in old.requests[0][1]
                    assert new.requests[0][1]["stream_options"]["include_usage"] is True

                    config.write_text("not: [valid", encoding="utf-8")
                    assert not reload_now(base)["success"]
                    with open_stream(base) as response:
                        assert b"[DONE]" in response.read()
                    assert [key for key, _ in new.requests] == ["Bearer new-key"] * 2
                    print("Concurrent stream, endpoint and key rotation, and rejected reload verified")
                except BaseException:
                    log.flush()
                    log.seek(0)
                    print(log.read(), file=sys.stderr)
                    raise
                finally:
                    old.release.set()
                    gateway.terminate()
                    gateway.wait(timeout=10)
                    old.shutdown()
                    new.shutdown()


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
