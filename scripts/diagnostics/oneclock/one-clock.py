from contextlib import closing, contextmanager
import sqlite3,concurrent.futures,json,os,socket,subprocess,sys,tempfile,time,urllib.request
from pathlib import Path
from threading import Thread
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer

class Up(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def send(self,code,obj,headers=None):
        body=json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(body)))
        for k,v in (headers or {}).items():self.send_header(k,v)
        self.end_headers();self.wfile.write(body)
    def do_GET(self):self.send(200,{"object":"list","data":[{"id":"neutral-model","object":"model"}]})
    def do_POST(self):
        body=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if body.get("messages",[{}])[-1].get("content")!="harbor-test-nonce":
            self.server.other_posts.append(True)
            self.send(400,{"error":{"message":"unexpected fixture post"}});return
        k=self.headers.get("Authorization","").removeprefix("Bearer ")
        self.server.calls.append(k)
        case=self.server.mode
        if k=="fake-aa-0" and case!="success":
            ms={
                "short":(429,"key rate limit exceeded","4"),
                "missing":(429,"key rate limit exceeded",None),
                "invalid":(429,"key rate limit exceeded","bogus"),
                "shared":(429,"upstream_provider_shared_pool","40"),
                "hard":(429,"insufficient balance","300"),
                "auth":(401,"invalid API key",None)
            }[case]
            self.send(ms[0],{"error":{"message":ms[1],"code":ms[1]}},{"Retry-After":ms[2]} if ms[2] else {});return
        msg={"role":"assistant","content":"A green leaf grows as roots draw water from the soil."}
        usage={"prompt_tokens":5,"completion_tokens":4,"total_tokens":9}
        if not body.get("stream"):
            self.send(200,{"id":"synthetic","object":"chat.completion","created":1,"model":"neutral-model","choices":[{"index":0,"message":msg,"finish_reason":"stop"}],"usage":usage});return
        self.send_response(200);self.send_header("Content-Type","text/event-stream");self.end_headers()
        d={"id":"synthetic","object":"chat.completion.chunk","created":1,"model":"neutral-model","choices":[{"index":0,"delta":msg,"finish_reason":None}]}
        self.wfile.write(("data: "+json.dumps(d)+"\n\n").encode())
        d["choices"]=[{"index":0,"delta":{},"finish_reason":"stop"}];d["usage"]=usage
        self.wfile.write(("data: "+json.dumps(d)+"\n\ndata: [DONE]\n\n").encode());self.wfile.flush()

@contextmanager
def fake_upstream():
    with ThreadingHTTPServer(("127.0.0.1",0),Up) as server:
        thread=Thread(target=server.serve_forever,kwargs={"poll_interval":.05},daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join(timeout=2)
            assert not thread.is_alive()

A="fake-aa-0"; B="fake-aa-1"; Z="fake-zz-0"

def run(exe,case,stream,path,correct,keys=1,alt=False,honor=True,wait=False,restart=False):
    with tempfile.TemporaryDirectory() as tmp, fake_upstream() as up:
        up.calls=[];up.other_posts=[];up.mode=case
        with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
        addr=f"http://127.0.0.1:{port}"; url=f"http://127.0.0.1:{up.server_port}/v1"; root=Path(tmp)
        gates={"aa":["neutral-model"],**({"zz":["neutral-model"]} if alt else {})}
        def provider(name,n,tier):
            vals=[{"value":f"fake-{name}-{i}","tier":tier,"rpm_limit":100,"rpd_limit":100} for i in range(n)]
            return f"  {name}:\n    type: openai_compatible\n    base_url: {url}\n    keys: {json.dumps(vals)}\n"
        (root/"config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth: {{management_token: admin-test, inference_token: client-test, allow_loopback_anonymous: false}}
watcher: {{enabled: false, startup_check: true}}
routing:
  retry: {{honor_retry_after: {str(honor).lower()}}}
  confirmed_free_models: {json.dumps(gates)}
adaptive_routing: {{enabled: true, allow_paid: false, candidate_limit: 20}}
providers:
"""+provider("aa",keys,"free")+provider("zz",1,"free" if alt else "paid")+provider("unknown",1,"free"),encoding="utf8")
        (root/"state.json").write_text(json.dumps({"version":1,"provider_gates":gates,"providers":{},"updated_at":0}),encoding="utf8")
        def request(endpoint,payload=None,token="client-test",timeout=3):
            req=urllib.request.Request(addr+endpoint,data=json.dumps(payload).encode() if payload is not None else None,headers={"Content-Type":"application/json","Authorization":"Bearer "+token})
            try:
                with urllib.request.urlopen(req,timeout=timeout) as res:return res.status,res.read(),res.headers.get("Retry-After")
            except urllib.error.HTTPError as e:
                return e.code,e.read(),e.headers.get("Retry-After")
        data={"model":"auto" if path=="auto" else "neutral-model","stream":stream,"messages":[{"role":"user","content":"harbor-test-nonce"}]}
        endpoint="/auto/v1/chat/completions" if path=="auto" else "/v1/chat/completions"
        def state():
            status,b,_=request("/admin/keys",token="admin-test")
            assert status==200
            return json.loads(b)["providers"]["aa"]
        def good(a):
            assert a[0]==200 and b"A green leaf" in a[1],a
            if stream:assert a[1].count(b"[DONE]")==1
        with (root/"gateway.log").open("wb") as f:
            p=subprocess.Popen([str(exe)],cwd=tmp,stdout=f,stderr=f)
            try:
                for _ in range(100):
                    assert p.poll() is None,(root/"gateway.log").read_text()[-4500:]
                    try:
                        if request("/health/live",timeout=.15)[0]==200:break
                    except OSError:time.sleep(.04)
                else:assert False,"gateway not ready"
                first=request(endpoint,data); after=state()
                print(path,stream,case,keys,alt,honor,"first",first[0],"calls",up.calls,
                      "keys",[(s["status"],s["cooldown_source"],s["cooldown_remaining_seconds"],s["total_fail_count"]) for s in after],flush=True)
                lead=next((s for s in after if s["last_error_status"] is not None or s["cooldown_source"] is not None),after[0])
                assert first[0]==429 and up.calls==[A],(first,up.calls)
                assert lead["status"]=="rate_limited" and 2<=lead["cooldown_remaining_seconds"]<=4
                def deployment():
                    with closing(sqlite3.connect((root/"state.db").as_uri()+"?mode=ro",uri=True,timeout=1)) as db:
                        r=db.execute("SELECT cooldown_until,last_error_category,error_count FROM deployment_state WHERE provider='aa' AND model_id='neutral-model'").fetchone()
                        a=db.execute("SELECT cooldown_seconds FROM request_attempts WHERE provider='aa' AND attempt_index>0 AND error_category='rate_limited'").fetchall()
                        return r,a
                for _ in range(80):
                    row, attempts=deployment()
                    if row and attempts:break
                    time.sleep(.025)
                assert row==(None,"rate_limited",1),row
                assert len(attempts)==1 and attempts[0][0] in (4,60),attempts
                key=lead["cooldown_until"];anchor=key-4
                auto={**data,"model":"auto"}
                if restart:
                    saved=request("/admin/save",{},token="admin-test")
                    assert saved[0]==200 and json.loads(saved[1])["success"],saved
                    persisted=json.loads((root/"state.json").read_text())
                    assert persisted["providers"]["aa"]["keys"][0].get("models",[])==[]
                    p.kill();p.wait(timeout=5)
                    p=subprocess.Popen([str(exe)],cwd=tmp,stdout=f,stderr=f)
                    for _ in range(80):
                        assert p.poll() is None
                        try:
                            if request("/health/live",timeout=.15)[0]==200:break
                        except OSError:time.sleep(.025)
                    else:assert False,"not ready"
                second=request("/auto/v1/chat/completions",auto)
                assert second[0]==503 and up.calls==[A],(second,up.calls)
                assert time.time()<key
                up.mode="success"
                time.sleep(max(0,key-time.time())+.25)
                if restart:
                    cold=request("/auto/v1/chat/completions",auto)
                    assert cold[0]==503 and up.calls==[A],(cold,up.calls)
                    snap=state()[0]
                    assert snap["status"]=="available" and not snap["models"],snap
                    refresh=request("/admin/providers/aa/refresh",{},token="admin-test")
                    assert refresh[0]==200 and json.loads(refresh[1])["models_found"]==1,refresh
                a=request("/auto/v1/chat/completions",auto)
                good(a);assert up.calls==[A,A] and not up.other_posts
                time.sleep(max(0,anchor+11.25-time.time()))
                good(request("/auto/v1/chat/completions",auto))
                assert up.calls==[A,A,A] and not up.other_posts
                print("pass",path,stream,"restart" if restart else "warm","one failure trace",attempts[0][0],"no deadline",flush=True)
            finally:p.terminate();p.wait(timeout=5)
if __name__=="__main__":
    exe=Path(sys.argv[1]).resolve(strict=True)
    for restart in (False,True):
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for job in [ex.submit(run,exe,"short",stream,route,True,restart=restart)
                      for stream in (True,False) for route in ("standard","auto")]:job.result()
