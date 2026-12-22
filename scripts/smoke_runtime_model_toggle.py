"""An authenticated model toggle takes effect while already admitted streams are open."""
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass
    def do_GET(self):
        payload = json.dumps({"object":"list","data":[{"id":m,"object":"model"} for m in ("mock-model","keep-model","middle-model")]}).encode()
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)
    def do_POST(self):
        req=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model=req["model"]
        auth=self.headers.get("Authorization")
        self.server.seen.append(model)
        if getattr(self.server,"wait_before_primary_failure",False):
            self.server.calls.append(auth)
            if auth=="Bearer primary-test":
                self.server.primary_entered.set()
                if not self.server.release.wait(5):
                    return
                payload=b'{"error":{"message":"local mock fault"}}'
                self.send_response(500)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream")
        self.end_headers()
        def chunk(delta, end=None):
            x={"id":"chatcmpl-toggle-test","created":1700000000,"object":"chat.completion.chunk",
               "model":model,"choices":[{"index":0,"delta":delta,"finish_reason":end}]}
            self.wfile.write(("data: " + json.dumps(x) + "\n\n").encode())
            self.wfile.flush()
        chunk({"role":"assistant","content":"hello"})
        if model=="mock-model" and not self.server.release.wait(8):
            return
        chunk({}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()

def fetch(base,path,body=None,auth="client-test",method=None):
    headers={"Content-Type":"application/json"}
    if auth is not None:
        headers["Authorization"]=f"Bearer {auth}"
    data=None if body is None else json.dumps(body).encode()
    req=Request(base+path,data=data,headers=headers,method=method)
    return urlopen(req,timeout=9)

def attempt(base,path,body=None,auth="client-test",method=None):
    try:
        with fetch(base,path,body,auth,method) as res:
            return res.status,res.read()
    except HTTPError as e:
        return e.code,e.read()

def ask(model):
    return {"model":model,"stream":True,"messages":[{"role":"user","content":"say hello"}]}

def wait_ready(base,process):
    for _ in range(80):
        assert process.poll() is None,"gateway process exited"
        try:
            with fetch(base,"/health/live",auth=None) as r:
                assert r.status==200
            return
        except (TimeoutError,URLError):
            time.sleep(.08)
    raise AssertionError("health check did not become ready")

def check(exe):
    with ThreadingHTTPServer(("127.0.0.1",0),Upstream) as up, tempfile.TemporaryDirectory(prefix="harbor-model-toggle-") as tmp:
        up.release=Event()
        up.seen=[]
        Thread(target=up.serve_forever,daemon=True).start()
        root=Path(tmp)
        with socket.socket() as s:
            s.bind(("127.0.0.1",0))
            port=s.getsockname()[1]
        base=f"http://127.0.0.1:{port}"
        cfg=f"""server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth: {{management_token: admin-test, inference_token: client-test, allow_loopback_anonymous: false}}
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: 2
  confirmed_free_models:
    local: [mock-model, keep-model]
  quality_guard: {{enabled: false}}
adaptive_routing: {{enabled: true}}
models:
  mock-model: {{provider: local, model: mock-model}}
  keep-model: {{provider: local, model: keep-model}}
  selected-alias: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    keys: [{{value: fake-key, tier: free}}]
"""
        (root/"config.yaml").write_text(cfg)
        (root/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model","keep-model","selected-alias"]},"fallback_chains":{"test-chain":["mock-model"]},"updated_at":0}))
        classic="/v1/chat/completions"
        adaptive="/auto/v1/chat/completions"
        toggle="/admin/providers/local/models/mock-model/toggle"
        with (root/"gateway.log").open("w+") as logs:
            proc=subprocess.Popen([str(exe)],cwd=root,stdout=logs,stderr=subprocess.STDOUT)
            try:
                wait_ready(base,proc)
                with fetch(base,classic,ask("mock-model")) as x, fetch(base,adaptive,ask("mock-model")) as y:
                    for stream in (x,y):
                        for line in stream:
                            if b'"hello"' in line: break
                        else: raise AssertionError("no first stream frame")
                    seen=list(up.seen)
                    assert seen == ["mock-model","mock-model"],seen
                    code,raw=attempt(base,adaptive,ask("mock-model"))
                    assert code==503 and up.seen==seen,(code,raw)
                    code,raw=attempt(base,adaptive,ask("unknown-fixture-model"))
                    assert code==404 and up.seen==seen,(code,raw)
                    assert attempt(base,toggle,auth="client-test",method="POST")[0]==401
                    assert attempt(base,toggle,auth=None,method="POST")[0]==401
                    before=json.loads(attempt(base,"/v1/models")[1])
                    assert "auto:test-chain" in {d["id"] for d in before["data"]},before
                    with ThreadPoolExecutor(max_workers=2) as workers:
                        listing=workers.submit(attempt,base,"/v1/models")
                        t=time.monotonic()
                        status,body=attempt(base,toggle,auth="admin-test",method="POST")
                        elapsed=time.monotonic()-t
                        assert listing.result(timeout=2)[0]==200
                    after=json.loads(attempt(base,"/v1/models")[1])
                    assert {d["id"] for d in after["data"]}=={"keep-model"},after
                    assert status==200 and not json.loads(body)["enabled"] and json.loads(body)["persisted"],(status,body,elapsed)
                    assert elapsed<2,elapsed
                    for route in (classic,adaptive):
                        status,body=attempt(base,route,ask("mock-model"))
                        assert status==403 and json.loads(body)["error"]["code"]=="model_not_allowed",(route,status,body)
                    assert attempt(base,classic,ask("selected-alias"))[0]==403
                    assert up.seen==seen,up.seen
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        write=pool.submit(attempt,base,"/admin/hot-reload/reload",None,"admin-test","POST")
                        status,body=write.result(timeout=7)
                        assert status==503 and b"Runtime update deferred" in body,(status,body)
                    up.release.set()
                    for stream in (x,y):
                        assert stream.read().count(b"[DONE]")==1
                    status,b=attempt(base,classic,ask("keep-model"))
                    assert status==200 and b"[DONE]" in b
                    assert up.seen==seen+["keep-model"]
                    status,body=attempt(base,adaptive,ask("auto"))
                    assert status==200 and b"[DONE]" in body and up.seen==seen+["keep-model","keep-model"]
                    print("Auto: occupied 503, unknown 404, withdrawn 403, virtual Auto 200")
                print(f"toggle_ms={elapsed*1000:.1f} old_streams_completed=2 blocked_without_dispatch=2 sibling_healthy=1 structural_writer_still_protected=1")
                proc.terminate()
                proc.wait(timeout=8)
                proc=subprocess.Popen([str(exe)],cwd=root,stdout=logs,stderr=subprocess.STDOUT)
                wait_ready(base,proc)
                seen=list(up.seen)
                status,_=attempt(base,classic,ask("mock-model"))
                assert status==403 and up.seen==seen
                status,body=attempt(base,toggle,auth="admin-test",method="POST")
                assert status==200 and json.loads(body)["enabled"]
                assert attempt(base,classic,ask("mock-model"))[0]==200
                print("restart_kept_withdrawn=1 reenabled=1")
            except BaseException:
                logs.flush()
                logs.seek(0)
                print(logs.read(),file=sys.stderr)
                raise
            finally:
                up.release.set()
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=8)
                up.shutdown()

def check_preselected_fallback(exe):
    for case in ("unchanged","withdraw-provider","withdraw-member"):
        withdraw=case!="unchanged"
        chain=case=="withdraw-member"
        with ThreadingHTTPServer(("127.0.0.1",0),Upstream) as up, tempfile.TemporaryDirectory(prefix="harbor-deferred-fallback-") as tmp:
            up.release=Event()
            up.primary_entered=Event()
            up.seen=[]
            up.calls=[]
            up.wait_before_primary_failure=True
            Thread(target=up.serve_forever,daemon=True).start()
            root=Path(tmp)
            with socket.socket() as s:
                s.bind(("127.0.0.1",0))
                port=s.getsockname()[1]
            base=f"http://127.0.0.1:{port}"
            cfg=f"""server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth: {{management_token: admin-test, inference_token: client-test, allow_loopback_anonymous: false}}
watcher: {{enabled: false, startup_check: true}}
routing:
  confirmed_free_models:
    primary: [mock-model]
    secondary: [mock-model, middle-model]
    final: [keep-model]
  quality_guard: {{enabled: false}}
adaptive_routing: {{enabled: true}}
fallback: [primary, secondary, final]
models:
  mock-model: {{provider: primary, model: mock-model}}
  middle-model: {{provider: secondary, model: middle-model}}
  keep-model: {{provider: final, model: keep-model}}
providers:
  primary:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: primary-test, tier: free}}]
  secondary:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: secondary-test, tier: free}}]
  final:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    keys: [{{value: final-test, tier: free}}]
"""
            (root/"config.yaml").write_text(cfg)
            (root/"state.json").write_text(json.dumps({"version":1,"providers":{},
                "provider_gates":{"primary":["mock-model"],"secondary":["middle-model" if chain else "mock-model"],
                    "final":["keep-model"]},"fallback_chains":{"test-chain":["mock-model","middle-model","keep-model"]},"updated_at":0}))
            with (root/"gateway.log").open("w+") as logs, ThreadPoolExecutor(max_workers=1) as pool:
                proc=subprocess.Popen([str(exe)],cwd=root,stdout=logs,stderr=subprocess.STDOUT)
                try:
                    wait_ready(base,proc)
                    running=pool.submit(attempt,base,"/v1/chat/completions",ask("auto:test-chain" if chain else "mock-model"))
                    assert up.primary_entered.wait(3),up.calls
                    if withdraw:
                        model="middle-model" if chain else "mock-model"
                        code,body=attempt(base,f"/admin/providers/secondary/models/{model}/toggle",auth="admin-test",method="POST")
                        assert code==200 and not json.loads(body)["enabled"],(code,body)
                        assert up.calls==["Bearer primary-test"]
                    up.release.set()
                    code,body=running.result(timeout=6)
                    if chain:
                        assert code==200 and b"[DONE]" in body and up.calls==["Bearer primary-test","Bearer final-test"],(code,up.calls,body)
                    elif withdraw:
                        assert code!=200 and up.calls==["Bearer primary-test"],(code,up.calls,body)
                    else:
                        assert code==200 and b"[DONE]" in body and up.calls==["Bearer primary-test","Bearer secondary-test"],(code,up.calls,body)
                    print(f"preselected_fallback case={case} calls={len(up.calls)} status={code}")
                except BaseException:
                    logs.flush()
                    logs.seek(0)
                    print(logs.read(),file=sys.stderr)
                    raise
                finally:
                    up.release.set()
                    proc.terminate()
                    proc.wait(timeout=8)
                    up.shutdown()

if __name__=="__main__":
    binary=Path(sys.argv[1]).resolve(strict=True)
    check(binary)
    check_preselected_fallback(binary)
