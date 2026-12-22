"""Loopback live-flow contract shared with Console; no external providers or credentials."""
import concurrent.futures as futures
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Lock, Thread
import time
from urllib.error import URLError
from urllib.request import Request, build_opener, ProxyHandler

binary = str(Path(sys.argv[1]).resolve())
n = int(sys.argv[2]) if len(sys.argv) > 2 else 2; assert n in (1,2,8,32,128)
opener = build_opener(ProxyHandler({}))
release = Event()
sent = []
guard = Lock()
class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        b = b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}'
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.end_headers()
        self.wfile.write(b)
    def do_POST(self):
        obj = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with guard: sent.append(obj["model"])
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream")
        self.end_headers()
        if not release.wait(12): return
        self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"example-only-live-flow"}}]}\n\n'
            b'data: {"choices":[{"index":0,"finish_reason":"stop","delta":{}}]}\n\n'
            b'data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}\n\n'
            b'data: [DONE]\n\n')
        self.wfile.flush()

class DrainingHTTPServer(ThreadingHTTPServer):
    # Drain accepted requests before socket close and interpreter shutdown.
    daemon_threads = False
    block_on_close = True
    request_queue_size = 256

    def get_request(self):
        conn, address = super().get_request()
        conn.settimeout(15)
        return conn, address

@contextmanager
def mock_upstream():
    with DrainingHTTPServer(("127.0.0.1", 0), Upstream) as upstream:
        server = Thread(target=upstream.serve_forever, kwargs={"poll_interval": 0.05})
        server.start()
        try:
            yield upstream
        finally:
            release.set()
            upstream.shutdown()
            server.join()

with mock_upstream() as upstream, tempfile.TemporaryDirectory(prefix="harbor-flow-") as d:
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        port = s.getsockname()[1]
    cfg = Path(d)/"config.yaml"
    cfg.write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 20, max_concurrent_requests: 160}}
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
    (Path(d)/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model"]},"updated_at":0}))
    env={k:v for k,v in os.environ.items() if k.upper() in {"PATH","SYSTEMROOT","WINDIR","TEMP","TMP","COMSPEC"}}
    env.update(HARBOR_OFFLINE_PUBLIC_CATALOG="1",HTTP_PROXY="http://127.0.0.1:1",HTTPS_PROXY="http://127.0.0.1:1",ALL_PROXY="http://127.0.0.1:1",NO_PROXY="127.0.0.1,localhost")
    def http(path,payload=None):
        req = Request(f"http://127.0.0.1:{port}"+path,
                 data=json.dumps(payload).encode() if payload is not None else None,
                 headers={"X-Request-Id":"shared-test-id","Content-Type":"application/json"})
        with opener.open(req, timeout=12) as res: return res.status,res.headers,res.read()
    def eventually(f, timeout=5):
        deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            try:
                if r:=f(): return r
            except (URLError,TimeoutError,ConnectionError): pass
            time.sleep(.04)
        raise AssertionError("live-flow poll deadline exceeded")
    def snapshot():
        st,_,content=http("/admin/live-flow")
        assert st==200 and b"example-only-live-flow" not in content and b"local-test-credential" not in content
        return json.loads(content)
    def live():
        s=snapshot()
        if not s["available"]: return None
        return s["requests"]
    with open(Path(d)/"gateway.log","w+",encoding="utf-8") as log:
        app=subprocess.Popen([binary],cwd=d,env=env,stdout=log,stderr=subprocess.STDOUT)
        try:
            eventually(lambda: http("/health/live")[0]==200,timeout=10)
            eventually(lambda: any(x["id"]=="mock-model" for x in json.loads(http("/v1/models")[2])["data"]))
            with futures.ThreadPoolExecutor(max_workers=n) as pool:
                def request(path,model):
                    return http(path,{"model":model,"stream":True,"messages":[{"role":"user","content":"synthetic smoke"}]})
                outcomes=[pool.submit(request,*pair) for pair in
                          [("/v1/chat/completions","mock-model") if i%2==0 else ("/auto/v1/chat/completions","coding-auto") for i in range(n)]]
                seen={}
                try:
                    def waiting():
                        rows=live()
                        for row in (rows or []): seen.setdefault(row["id"],row["elapsed_ms"])
                        return rows if rows is not None and len(rows)==n and all(row["status"]=="waiting" and len(row["attempts"])==1 for row in rows) else None
                    rows=eventually(waiting)
                    assert len({row["id"] for row in rows})==n
                    assert all(row["id"]!="shared-test-id" and row["bytes"]==0 for row in rows)
                finally: release.set()
                for f in outcomes:
                    st,h,b=f.result(timeout=12)
                    assert st==200 and h["X-Request-Id"]=="shared-test-id" and b.count(b"data: [DONE]")==1
                def ended():
                    rows=live()
                    return rows if rows is not None and len(rows)==n and all(row["status"]=="finished" for row in rows) else None
                rows=eventually(ended)
                assert all(row["bytes"]>0 and row["last_response_ms"] is not None for row in rows)
                assert len(sent)==n
                assert snapshot()["dropped"] == 0, "monitor discarded an observation"
        except BaseException:
            log.flush()
            log.seek(0)
            print(log.read()[-6000:],file=sys.stderr)
            raise
        finally:
            release.set()
            app.terminate()
            try: app.wait(5)
            except subprocess.TimeoutExpired:
                app.kill()
                app.wait()

# Only report success after all the fixture's sockets and threads were cleaned up.
print("PASS parallel",n,"first-snapshot-p95-ms", sorted(seen.values())[math.ceil(.95*n)-1], "max-ms", max(seen.values()),"dropped-events",0)
