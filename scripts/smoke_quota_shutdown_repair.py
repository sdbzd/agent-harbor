"""Local router cutoff/missing SSE terminal and real SQLite writer shutdown probe."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from urllib.request import build_opener, ProxyHandler, Request
from urllib.error import URLError
import json, os, signal, socket, sqlite3, subprocess, sys, tempfile, time

BINARY = Path(sys.argv[1]).resolve(strict=True)
opener = build_opener(ProxyHandler({}))

class Mock(BaseHTTPRequestHandler):
    def log_message(self, *_): pass
    def reply(self, body, content_type):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        body = {"object":"list","data":[{"id":"mock-model","object":"model"}]}
        self.reply(json.dumps(body).encode(), "application/json")
    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert payload["stream"] and payload["model"] == "mock-model"
        assert self.headers.get("Authorization") == "Bearer fake-quota-only"
        self.server.count += 1
        self.server.started.set()
        assert self.server.resume.wait(6)
        common = {"id":"loop","object":"chat.completion.chunk","created":1700000000,"model":"mock-model"}
        frames = [{"choices":[{"index":0,"delta":{"role":"assistant","content":"answer"},"finish_reason":None}]}]
        if not self.server.truncated:
            frames.extend([{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]},
                {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}])
        wire = "".join("data: "+json.dumps(common|frame)+"\n\n" for frame in frames)
        if not self.server.truncated: wire += "data: [DONE]\n\n"
        self.reply(wire.encode(), "text/event-stream")

def eventually(call, timeout=10):
    until=time.monotonic()+timeout
    while time.monotonic() < until:
        try:
            value=call()
            if value: return value
        except (URLError, ConnectionError, TimeoutError, sqlite3.Error):
            pass
        time.sleep(.025)
    raise AssertionError("loopback wait expired")

def arm(truncated, locked):
    with ThreadingHTTPServer(("127.0.0.1",0),Mock) as upstream, tempfile.TemporaryDirectory(prefix="harbor-test-") as tmp:
        upstream.count=0; upstream.started=Event(); upstream.resume=Event(); upstream.truncated=truncated
        Thread(target=upstream.serve_forever,daemon=True).start()
        root=Path(tmp)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0)); port=sock.getsockname()[1]
        (root/"config.yaml").write_text(json.dumps({
            "server":{"host":"127.0.0.1","port":port,"request_timeout":10},
            "keys_file":"","watcher":{"enabled":False,"startup_check":True},
            "routing":{"confirmed_free_models":{"local":["mock-model"]},"max_key_concurrency":1,"quality_guard":{"enabled":False}},
            "models":{"mock-model":{"provider":"local","model":"mock-model"}},
            "providers":{"local":{"type":"openai_compatible","enabled":True,"base_url":f"http://127.0.0.1:{upstream.server_port}/v1",
                    "health_check_model":"mock-model","keys":[{"value":"fake-quota-only","tier":"free"}]}}
        }))
        state=root/"state.json"
        db=root/"state.db"
        state.write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model"]},"updated_at":0}))
        env={k:v for k,v in os.environ.items() if k.upper() in {"PATH","SYSTEMROOT","WINDIR","TEMP","TMP","COMSPEC"}}
        env.update(HARBOR_OFFLINE_PUBLIC_CATALOG="1",HTTP_PROXY="http://127.0.0.1:1",HTTPS_PROXY="http://127.0.0.1:1",
                   ALL_PROXY="http://127.0.0.1:1",NO_PROXY="127.0.0.1,localhost")
        children=[]
        logs=[]
        def fetch(path, payload=None):
            req=Request(f"http://127.0.0.1:{port}{path}", data=None if payload is None else json.dumps(payload).encode(),
                        headers={"Content-Type":"application/json"})
            with opener.open(req,timeout=8) as reply: return reply.status, reply.read()
        def start():
            log=root/f"gateway-{len(children)}.log"
            logs.append(log)
            with log.open("w") as out:
                app=subprocess.Popen([str(BINARY)],cwd=root,env=env,stdout=out,stderr=subprocess.STDOUT)
            children.append(app)
            eventually(lambda: app.poll() is None and fetch("/health/live")[0]==200)
            return app,log
        def ledger():
            with closing(sqlite3.connect(db,timeout=.1)) as con:
                return json.loads(con.execute("SELECT checkpoint_json FROM quota_checkpoints WHERE provider='local'").fetchone()[0])
        try:
            app,log=start()
            with ThreadPoolExecutor(1) as requests:
                request=requests.submit(fetch,"/v1/chat/completions",{"model":"mock-model","stream":True,"max_tokens":4,
                    "messages":[{"role":"user","content":"synthetic"}]})
                assert upstream.started.wait(5)
                seeded=ledger()
                assert seeded["pending"]>0
                with closing(sqlite3.connect(db,timeout=1)) as fault:
                    if locked: fault.execute("BEGIN IMMEDIATE")
                    upstream.resume.set()
                    status,body=request.result(9)
                    assert status==200 and upstream.count==1
                    if truncated:
                        assert b"stream_error" in body and b"[DONE]" not in body
                    else:
                        assert body.count(b"data: [DONE]")==1
                    if locked:
                        eventually(lambda: "Settlement checkpoint failed" in log.read_text())
                        assert ledger()==seeded
                        fault.rollback()
                    else:
                        eventually(lambda: ledger()["pending"]==0)
            app.send_signal(signal.SIGTERM)
            assert app.wait(10)==0
            sealed=ledger()
            assert sealed["pending"]==0 and sealed["day_hold"]==0
            if locked: assert "Idle quota settlements reconciled" in log.read_text()
            restart,_=start()
            status,body=fetch("/admin/save",{})
            assert status==200 and json.loads(body)["success"]
            snap=json.loads(state.read_text())["providers"]["local"]["keys"][0]
            result=(snap["tpd_prompt_count"],snap["tpd_completion_count"],snap["recovered_tpd_hold"],snap["rpd_count"])
            assert result == (sealed["day_prompt"],sealed["day_completion"],0,1)
            assert upstream.count==1
            print(json.dumps({"truncated":truncated,"writer":locked,"settled_and_restart":result,"upstream_posts":upstream.count}),flush=True)
            return result
        except:
            for log in logs:
                if log.exists(): print(log.read_text()[-15000:],file=sys.stderr)
            raise
        finally:
            upstream.resume.set()
            for child in children:
                if child.poll() is None: child.kill(); child.wait()
            upstream.shutdown()

assert arm(False,False) == arm(False,True) == (3,2,0,1)
truncated=arm(True,False)
assert truncated == arm(True,True) and sum(truncated[:2]) > 0
