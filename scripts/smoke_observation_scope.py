"""Observe Chat and Responses over real HTTP with a synthetic loopback upstream.

No real keys, providers or external model discovery. The caller ID is intentionally
identical; one internal row must describe each request, even after the handler exits.
"""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.error import URLError
from urllib.request import Request, ProxyHandler, build_opener
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import time

binary = str(Path(sys.argv[1]).resolve())
opener = build_opener(ProxyHandler({}))
gate = Event()
calls = []
guard = Lock()
mode = "text"
opaque = "synthetic-content-never-in-monitor"
tool = {"type": "function", "name": "lookup", "parameters": {"type": "object"}, "strict": False}

class Server(ThreadingHTTPServer):
    daemon_threads = True

class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        value = {"object": "list", "data": [{"id": "mock-model", "object": "model"}]}
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(value).encode())

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with guard:
            case = mode
            calls.append(case)
        header = dict(id="chatcmpl-obs", created=1700000000, model="mock-model")
        usage = dict(prompt_tokens=7, completion_tokens=2, total_tokens=9)
        if not payload.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            item = dict(index=0, message=dict(role="assistant", content=opaque), finish_reason="stop")
            self.wfile.write(json.dumps(dict(header, object="chat.completion", choices=[item], usage=usage)).encode())
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def event(delta=None, finish=None):
            choices = [] if delta is None else [dict(index=0, delta=delta, finish_reason=finish)]
            obj = dict(header, object="chat.completion.chunk", choices=choices)
            if delta is None:
                obj["usage"] = usage
            self.wfile.write(("data: " + json.dumps(obj) + "\n\n").encode())
            self.wfile.flush()

        try:
            event({"role": "assistant"})
            time.sleep(.32)
            if case == "tool":
                function = {"name": payload["tools"][0]["function"]["name"], "arguments": "{}"}
                event({"tool_calls":[{"index":0,"type":"function","id":"call_observation","function":function}]})
            else:
                event({"content": opaque})
            if case == "truncated":
                # One useful event followed by silence until the missing-terminal EOF.
                time.sleep(.24)
                return
            if case == "cancel":
                if not gate.wait(8):
                    return
            time.sleep(.27)
            if case != "tool":
                if case == "codec_error":
                    # Valid Chat frame with inconsistent immutable stream metadata:
                    # the Responses codec fails closed after prior useful output.
                    header["created"] += 1
                event({"content": "second-observed-piece"})
            event({}, "tool_calls" if case == "tool" else "stop")
            event()
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

def eventually(fn, seconds=8):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except (ConnectionError, URLError, TimeoutError):
            pass
        time.sleep(.04)
    raise AssertionError("timed out waiting for observation")

with Server(("127.0.0.1", 0), Upstream) as upstream, tempfile.TemporaryDirectory(prefix="harbor-observation-") as td:
    Thread(target=upstream.serve_forever, daemon=True).start()
    root = Path(td)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    (root / "config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 12, max_concurrent_requests: 64}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models: {{local: [mock-model]}}
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
models:
  mock-model: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{upstream.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: local-test-credential, tier: free}}]
""", encoding="utf-8")
    (root / "state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model"]},"updated_at":0}))
    log_path = root / "tinybrain-shadow.jsonl"
    cfg = {k:v for k,v in os.environ.items() if k.upper() in {"PATH","SYSTEMROOT","WINDIR","TEMP","TMP","COMSPEC"}}
    cfg.update(HARBOR_TINYBRAIN_SHADOW="1", HARBOR_TINYBRAIN_SHADOW_LOG=str(log_path),
               HARBOR_OFFLINE_PUBLIC_CATALOG="1", HTTP_PROXY="http://127.0.0.1:1",
               HTTPS_PROXY="http://127.0.0.1:1", ALL_PROXY="http://127.0.0.1:1", NO_PROXY="127.0.0.1,localhost")

    def request(path, payload=None):
        return opener.open(Request(f"http://127.0.0.1:{port}{path}",
            data=None if payload is None else json.dumps(payload).encode(),
            headers={"X-Request-Id":"shared-test-id","Content-Type":"application/json"}), timeout=10)

    def read_shadow():
        if not log_path.exists():
            return []
        try:
            return [json.loads(row) for row in log_path.read_text(encoding="utf-8").splitlines() if row]
        except ValueError:
            return []

    def rows():
        with request("/admin/live-flow") as r:
            raw=r.read()
            assert b"shared-test-id" not in raw and b"local-test-credential" not in raw and opaque.encode() not in raw
            snapshot=json.loads(raw)
            if not snapshot["available"]:
                return None
            return {r["id"]:r for r in snapshot["requests"]}, snapshot["counters"]

    with (root / "gateway.log").open("w+", encoding="utf-8") as log:
        app=subprocess.Popen([binary],cwd=root,env=cfg,stdout=log,stderr=subprocess.STDOUT)
        try:
            eventually(lambda: request("/health/live").status == 200)
            eventually(lambda: any(m["id"]=="mock-model" for m in json.load(request("/v1/models"))["data"]))
            observed = set()
            for scope in ("standard","auto"):
                prefix = "/v1" if scope == "standard" else "/auto/v1"
                model = "mock-model" if scope == "standard" else "coding-auto"
                for protocol in ("chat/completions","responses"):
                    for case in ("text", "truncated", "cancel", *((("tool","json","codec_error") if protocol == "responses" else ()))):
                        gate.clear()
                        before, counts = eventually(rows)
                        before_calls = len(calls)
                        with guard:
                            mode = case
                        payload = {"model":model,"stream":case!="json"}
                        if protocol == "responses":
                            payload["input"] = "synthetic input"
                            if case == "tool":
                                payload["tools"] = [tool]
                        else:
                            payload["messages"] = [{"role":"user","content":"synthetic input"}]
                        path = f"{prefix}/{protocol}"
                        if case == "cancel":
                            cli=http.client.HTTPConnection("127.0.0.1",port,timeout=10)
                            cli.request("POST",path,json.dumps(payload),{"Content-Type":"application/json","X-Request-Id":"shared-test-id"})
                            with cli.getresponse() as response:
                                assert response.status==200 and response.getheader("X-Request-Id")=="shared-test-id"
                                while first:=response.readline():
                                    if opaque.encode() in first:
                                        break
                                assert first
                                if cli.sock is not None:
                                    cli.sock.shutdown(socket.SHUT_RDWR)
                            cli.close()
                        else:
                            with request(path,payload) as r:
                                data=r.read()
                                assert r.status==200 and r.headers["X-Request-Id"]=="shared-test-id"
                            if case in ("truncated", "codec_error"):
                                assert b"stream_error" in data or b"event: error" in data, data
                                assert b"[DONE]" not in data and b"event: response.completed" not in data, data
                            elif case!="json":
                                marker=b"event: response.completed" if protocol=="responses" else b"data: [DONE]"
                                assert data.count(marker)==1, data
                                if case=="tool":
                                    assert b"event: response.function_call_arguments.delta" in data, data
                        status={"text":"finished","tool":"finished","json":"finished","truncated":"failed","codec_error":"failed","cancel":"cancelled"}[case]
                        def terminal():
                            v=rows()
                            if not v:
                                return None
                            current,counters=v
                            added=[row for i,row in current.items() if i not in before]
                            return (added[0],counters) if len(added)==1 and added[0]["status"]==status else None
                        row,counters=eventually(terminal)
                        gate.set()
                        ident=row["id"]
                        assert ident.startswith("flow-") and ident not in observed
                        observed.add(ident)
                        assert len(row["attempts"])==1 and len(calls)==before_calls+1,(row,calls,before_calls)
                        assert counters[status]==counts[status]+1 and counters["started"]==counts["started"]+1, (counts,counters)
                        if case != "json":
                            assert row["useful_output_events"]>=1 and row["first_useful_output_ms"]>=200,row
                        else:
                            assert row["useful_output_events"]==0 and row["first_useful_output_ms"] is None,row
                        if case == "truncated":
                            # The inter-output metric is intentionally null. This failed,
                            # one-output stream still contributes to failure and duration.
                            assert row["useful_output_events"] == 1
                            assert row["max_useful_output_gap_ms"] is None
                            assert row["elapsed_ms"] - row["first_useful_output_ms"] >= 140,row
                        if case == "text":
                            assert row["useful_output_events"]==2 and row["max_useful_output_gap_ms"]>=150,row
                            # Router may release buffered metadata and the first useful frame in
                            # one clock tick; the classifier is separately tested on metadata.
                            assert row["first_data_ms"] is not None and row["first_data_ms"]<=row["first_useful_output_ms"],row
                        def shadow():
                            return [e for e in read_shadow() if e["request_id"]==ident]
                        matching=eventually(shadow)
                        assert len(matching)==1 and len(matching[0]["attempts"])==1,matching
                        print(scope, protocol, case, status, row["first_useful_output_ms"],
                              row["max_useful_output_gap_ms"], "one dispatch/terminal, joined",flush=True)
            assert len(observed) == 18
            before, counts = eventually(rows)
            with guard:
                mode = "text"
                before_calls = len(calls)

            def complete_same_header(i):
                model = "mock-model" if i % 2 == 0 else "coding-auto"
                prefix = "/v1" if i % 2 == 0 else "/auto/v1"
                payload = {"model": model, "stream": True}
                if i % 4 < 2:
                    path = prefix + "/chat/completions"
                    payload["messages"] = [{"role": "user", "content": "simultaneous fixture"}]
                    marker = b"data: [DONE]"
                else:
                    path = prefix + "/responses"
                    payload["input"] = "simultaneous fixture"
                    marker = b"event: response.completed"
                with request(path, payload) as r:
                    assert r.status == 200 and r.headers["X-Request-Id"] == "shared-test-id"
                    assert r.read().count(marker) == 1

            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(complete_same_header, range(8)))

            def concurrent_terminals():
                v = rows()
                if not v:
                    return None
                current, counters = v
                added = [r for ident, r in current.items() if ident not in before]
                return (added, counters) if len(added) == 8 and all(r["status"] == "finished" for r in added) else None

            added, counters = eventually(concurrent_terminals)
            assert counters["finished"] == counts["finished"] + 8
            assert counters["started"] == counts["started"] + 8 and len(calls) == before_calls + 8
            assert all(r["id"] not in observed and len(r["attempts"]) == 1 and r["useful_output_events"] == 2 for r in added), added
            print("8 concurrent mixed ingress requests with one caller ID: 8 distinct internal terminal rows", flush=True)
        except BaseException:
            log.flush();log.seek(0);print(log.read()[-9000:],file=sys.stderr);raise
        finally:
            gate.set()
            app.terminate()
            try:app.wait(5)
            except subprocess.TimeoutExpired:app.kill();app.wait()
            upstream.shutdown()
