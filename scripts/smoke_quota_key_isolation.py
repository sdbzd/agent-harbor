"""Loopback: one unreadable quota checkpoint must not block a healthy sibling."""
from contextlib import closing
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from threading import Thread
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
from pathlib import Path
import json,socket,sqlite3,subprocess,sys,tempfile,time
exe=Path(sys.argv[1]).resolve()
class Mock(BaseHTTPRequestHandler):
    posts=[]
    def log_message(self,*args): pass
    def body(self,obj,kind):
        blob=obj if isinstance(obj,bytes) else json.dumps(obj).encode()
        self.send_response(200); self.send_header("Content-Type",kind); self.send_header("Content-Length",str(len(blob))); self.end_headers()
        self.wfile.write(blob)
    def do_GET(self):
        self.body({"object":"list","data":[{"id":"mock-model","object":"model"}]},"application/json")
    def do_POST(self):
        req=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert req["model"]=="mock-model"
        self.posts.append(self.headers.get("Authorization"))
        u={"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
        if req.get("stream"):
            chunks=[[{"index":0,"delta":{"role":"assistant","content":"ok"},"finish_reason":None}],[{"index":0,"delta":{},"finish_reason":"stop"}],[]]
            s=b"".join(("data: "+json.dumps({"id":"loop","object":"chat.completion.chunk","created":1700000000,"model":"mock-model","choices":x,**({"usage":u} if not x else {})})+"\n\n").encode() for x in chunks)
            self.body(s+b"data: [DONE]\n\n","text/event-stream")
        else:
            self.body({"object":"chat.completion","id":"loop","created":1700000000,"model":"mock-model","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":u},"application/json")
def fingerprint(s):
    n=0xcbf29ce484222325
    for c in s.encode(): n=((n^c)*0x100000001b3)&((1<<64)-1)
    return f"key-{n:016x}"
with ThreadingHTTPServer(("127.0.0.1",0),Mock) as dummy,tempfile.TemporaryDirectory(prefix="scope-fixture-") as td:
    Thread(target=dummy.serve_forever,args=(.03,),daemon=True).start()
    root=Path(td)
    with socket.socket() as s: s.bind(("127.0.0.1",0)); port=s.getsockname()[1]
    api=f"http://127.0.0.1:{port}"
    def config(keys):
        cfg={"server":{"host":"127.0.0.1","port":port,"request_timeout":3},"keys_file":"",
             "watcher":{"enabled":False,"startup_check":True},"routing":{"quality_guard":{"enabled":False},"confirmed_free_models":{"local":["mock-model"]}},
             "models":{"mock-model":{"provider":"local","model":"mock-model"}},
             "providers":{"local":{"type":"openai_compatible","enabled":True,"base_url":f"http://127.0.0.1:{dummy.server_port}/v1","health_check_model":"mock-model","keys":[{"value":k,"tier":"free","tpd_limit":300} for k in keys]}}}
        (root/"config.yaml").write_text(json.dumps(cfg))
    config(["fake-b"])
    (root/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model"]},"updated_at":0}))
    log=(root/"local.log").open("w+")
    app=subprocess.Popen([str(exe)],cwd=root,stdout=log,stderr=subprocess.STDOUT)
    def call(path,body=None,method=None):
        req=Request(api+path,data=None if body is None else json.dumps(body).encode(),headers={"Content-Type":"application/json"},method=method)
        try:
            with urlopen(req,timeout=6) as x: return x.status,x.read()
        except HTTPError as e:return e.code,e.read()
    def ask(stream=False):
        return call("/v1/chat/completions",{"model":"mock-model","max_tokens":4,"stream":stream,"messages":[{"role":"user","content":"x"}]})
    def reload():
        c,b=call("/admin/hot-reload/reload",method="POST")
        assert c==200 and json.loads(b)["success"],(c,b)
    def a_record(payload):
        with closing(sqlite3.connect(root/"state.db")) as conn, conn:
            conn.execute("INSERT INTO quota_checkpoints(provider,key_id,checkpoint_json) VALUES(?,?,?) ON CONFLICT(provider,key_id) DO UPDATE SET checkpoint_json=excluded.checkpoint_json",("local",fingerprint("fake-a"),payload))
    try:
        for _ in range(100):
            assert app.poll() is None
            try:
                if call("/health/live")[0]==200: break
            except (URLError,TimeoutError):time.sleep(.02)
        else: raise RuntimeError("starting gateway")
        assert ask()[0]==200 and Mock.posts==["Bearer fake-b"]
        a_record("{}")
        config(["fake-a","fake-b"])
        reload()
        for stream in (False,True):
            before=len(Mock.posts)
            c,b=ask(stream)
            assert c==200 and Mock.posts[before:]==["Bearer fake-b"],(c,b,Mock.posts[before:])
            if stream: assert b.count(b"data: [DONE]")==1
            print("hot-add",stream,c,Mock.posts[before:])
        assert app.poll() is None
    except:
        log.seek(0);print(log.read(),file=sys.stderr);raise
    finally:
        if app.poll() is None:
            app.terminate()
            try: app.wait(timeout=8)
            except subprocess.TimeoutExpired: app.kill(); app.wait()
        log.close()
        dummy.shutdown()

# The shutdown fault fixture relies on Linux SIGTERM and is intentionally
# independent of Windows quota/admission and artifact gates.
if sys.platform.startswith("linux"):
    subprocess.run(
        [sys.executable, str(Path(__file__).with_name("smoke_quota_shutdown_repair.py")), str(exe)],
        check=True,
    )
