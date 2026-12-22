"""Regression: a mock upstream cooling Key is not local quota exhaustion or occupied."""
import http.server as h,json,os,socket,subprocess,sys,tempfile,time
from pathlib import Path
from threading import Thread
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
exe=Path(sys.argv[1]).resolve()
def case(mode, auto, stream, preview=False):
 calls=[]
 class Up(h.BaseHTTPRequestHandler):
  def log_message(self,*_): pass
  def emit(self,status,data,typ='application/json',retry=None):
   self.send_response(status)
   self.send_header('Content-Type',typ)
   if retry:self.send_header('Retry-After',retry)
   self.end_headers()
   self.wfile.write(data)
  def do_GET(self): self.emit(200,b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}')
  def do_POST(self):
   b=self.rfile.read(int(self.headers['Content-Length']))
   assert b'run-cooldown-sse' in b and bool(json.loads(b).get('stream')) == stream
   calls.append(1)
   if len(calls)==1:
    return self.emit(429,b'{"error":{"message":"rate limit exceeded","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}',retry='10')
   if not stream:
    return self.emit(200,json.dumps({'id':'mock','object':'chat.completion','created':1,'model':'mock-model','choices':[{'index':0,'message':{'role':'assistant','content':'pong'},'finish_reason':'stop'}],'usage':{'prompt_tokens':2,'completion_tokens':1,'total_tokens':3}}).encode())
   self.emit(200,b'data: {"id":"mock","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"pong"},"finish_reason":null}]}\n\ndata: {"id":"mock","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n','text/event-stream')
 with h.ThreadingHTTPServer(('127.0.0.1',0),Up) as up,tempfile.TemporaryDirectory(prefix='harbor-cool-') as td:
  Thread(target=up.serve_forever,daemon=True).start()
  with socket.socket() as sock:
   sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
  p=Path(td)
  (p/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 3}}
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
""")
  (p/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'mock':['mock-model']},'fallback_chains':{},'updated_at':0}))
  def req(path,payload=None):
   q=Request(f'http://127.0.0.1:{port}'+path,data=None if payload is None else json.dumps(payload).encode(),headers={'Content-Type':'application/json'})
   try:
    with urlopen(q,timeout=8) as r:return r.status,r.headers.get('Retry-After'),r.read()
   except HTTPError as e:return e.code,e.headers.get('Retry-After'),e.read()
  path='/v1/chat/completions' if mode=='chat' else '/v1/responses'
  if auto: path='/auto'+path
  data={'model':'mock-model','stream':stream,**({'messages':[{'role':'user','content':'run-cooldown-sse'}]} if mode=='chat' else {'input':'run-cooldown-sse'})}
  with (p/'trace').open('w+b') as trace:
   env={k:os.environ[k] for k in ('PATH','SYSTEMROOT','WINDIR','TMP','TEMP','TMPDIR') if k in os.environ}
   env.update({'NO_PROXY':'127.0.0.1,localhost','HTTP_PROXY':'http://127.0.0.1:9','HTTPS_PROXY':'http://127.0.0.1:9','ALL_PROXY':'http://127.0.0.1:9','HARBOR_OFFLINE_PUBLIC_CATALOG':'1','RUST_LOG':'debug','RUST_LOG_STYLE':'never'})
   if preview: env['HARBOR_REALTIME_PREVIEW']='1'
   with subprocess.Popen([str(exe)],cwd=p,env=env,stdout=trace,stderr=subprocess.STDOUT) as app:
    try:
     for _ in range(120):
      try:
       if req('/health/live')[0]==200:break
      except (URLError,TimeoutError):time.sleep(.04)
     else:raise AssertionError('not ready')
     a=req(path,data); assert ((a[0]>=400) if auto else (a[0]==429)) and len(calls)==1,(a,calls)
     b=req(path,data); assert ((b[0]>=400) if auto else (b[0]==503 and 1<=int(b[1] or 0)<=10)) and len(calls)==1,(b,calls)
     time.sleep(11.15)
     c=req(path,data)
     final=b'data: [DONE]' if mode=='chat' else b'response.completed'
     assert c[0]==200 and b'pong' in c[2] and (not stream or final in c[2]) and len(calls)==2,(c,calls)
     trace.seek(0);log=trace.read()
     assert b'local_quota_window_exhausted' not in log and b'OccupiedUnchecked' not in log
     print(('Preview Auto' if preview else 'Auto' if auto else 'Standard'),mode,('SSE' if stream else 'JSON'),'exact 1/0/1 business dispatch; recovered after explicit 10s cooldown',flush=True)
    except BaseException:
     trace.seek(0);print(trace.read()[-6000:].decode('ascii',errors='backslashreplace'));raise
    finally:
     app.terminate();app.wait(timeout=8);up.shutdown()
for auto in (False,True):
 for mode in ('chat','responses'):
  for stream in (False,True):
   case(mode,auto,stream)

def compare_scheduler(preview):
 from collections import Counter
 from concurrent.futures import ThreadPoolExecutor
 from threading import Barrier, Event, Lock
 from smoke_runtime_model_toggle import Upstream, ask, attempt, fetch, wait_ready

 class SchedulingMock(Upstream):
  def do_POST(self):
   req=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
   key=self.headers.get('Authorization','').removeprefix('Bearer ')
   label=req['messages'][-1]['content']
   with self.server.lock:
    self.server.calls.append((label,key))
    self.server.active[key]+=1
    self.server.peak[key]=max(self.server.peak[key],self.server.active[key])
   try:
    self.send_response(200)
    self.send_header('Content-Type','text/event-stream')
    self.end_headers()
    def chunk(delta, reason=None):
     event={'id':'chatcmpl-probe','object':'chat.completion.chunk','created':1700000000,
            'model':req['model'],'choices':[{'index':0,'delta':delta,'finish_reason':reason}]}
     self.wfile.write(('data: '+json.dumps(event)+'\n\n').encode())
     self.wfile.flush()
    chunk({'role':'assistant','content':'begin'})
    if label=='hold':
     if not self.server.release.wait(6):
      return
    elif label.startswith('burst-'):
     time.sleep(.15)
    chunk({'content':'end'})
    with self.server.lock:
     self.server.active[key]-=1
    key=None
    chunk({},'stop')
    self.wfile.write(b'data: [DONE]\n\n')
    self.wfile.flush()
   finally:
    if key is not None:
     with self.server.lock:
      self.server.active[key]-=1

 with h.ThreadingHTTPServer(('127.0.0.1',0),SchedulingMock) as up,tempfile.TemporaryDirectory(prefix='harbor-preview-') as td:
  up.lock,up.release=Lock(),Event()
  up.calls,up.active,up.peak=[],Counter(),Counter()
  Thread(target=up.serve_forever,daemon=True).start()
  with socket.socket() as sock:
   sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
  root=Path(td)
  (root/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth: {{management_token: admin-test, inference_token: client-test, allow_loopback_anonymous: false}}
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: 2
  confirmed_free_models: {{local: [mock-model]}}
  quality_guard: {{enabled: false}}
adaptive_routing: {{enabled: true}}
models:
  mock-model: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    keys: [{{value: credential-alpha, tier: free}}, {{value: credential-beta, tier: free}}]
""",encoding='utf-8')
  (root/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'local':['mock-model']},'updated_at':0}),encoding='utf-8')
  base=f'http://127.0.0.1:{port}'
  normal='/v1/chat/completions'
  auto='/auto/v1/chat/completions'
  def payload(label,history=()):
   body=ask('mock-model')
   body['messages']=[*history,{'role':'user','content':label}]
   return body
  def succeeded(raw):
   return all(x in raw for x in (b'"begin"',b'"end"')) and raw.count(b'data: [DONE]')==1

  env={k:os.environ[k] for k in ('PATH','SYSTEMROOT','WINDIR','TMP','TEMP','TMPDIR') if k in os.environ}
  env.update({'NO_PROXY':'127.0.0.1,localhost','HTTP_PROXY':'http://127.0.0.1:9',
              'HTTPS_PROXY':'http://127.0.0.1:9','ALL_PROXY':'http://127.0.0.1:9',
              'HARBOR_OFFLINE_PUBLIC_CATALOG':'1','RUST_LOG':'info','RUST_LOG_STYLE':'never'})
  if preview:
   env['HARBOR_REALTIME_PREVIEW']='1'
  policy='preview' if preview else 'legacy'
  path=root/'gateway.log'
  with path.open('w+b') as log,subprocess.Popen([str(exe)],cwd=root,env=env,stdout=log,stderr=subprocess.STDOUT) as proc:
   try:
    wait_ready(base,proc)
    with fetch(base,normal,payload('hold')) as held:
     first=next(line for line in held if b'"begin"' in line)
     assert first and len(up.calls)==1 and up.calls[0][0]=='hold',up.calls
     code,raw=attempt(base,auto,payload('while-held'))
     assert code==200 and succeeded(raw) and len(up.calls)==2,(code,raw,up.calls)
     assert up.calls[1][0]=='while-held'
     sibling=up.calls[0][1]!=up.calls[1][1]
     assert sibling or not preview,up.calls
     assert not up.release.is_set()
     up.release.set()
     assert held.read().count(b'data: [DONE]')==1
    print(policy,'idle sibling selected=',sibling,'held stream completed=1',flush=True)
    for n in (8,32):
     start=Barrier(n,timeout=8)
     before=len(up.calls)
     def agent(index):
      history=[]
      start.wait()
      results=[]
      for turn in range(3):
       label=f'burst-{n}-{index}-{turn}'
       code,raw=attempt(base,auto,payload(label,history))
       assert code==200 or code==503,(label,code,raw)
       if code==200:
        assert succeeded(raw),(label,raw)
        history.extend(({'role':'user','content':label},{'role':'assistant','content':'beginend'}))
       results.append((label,code))
       if code!=200:
        break
      return results
     with ThreadPoolExecutor(max_workers=n) as pool:
      rows=list(pool.map(agent,range(n)))
     success={label for row in rows for label,code in row if code==200}
     counts=Counter(label for label,key in up.calls[before:])
     assert counts==Counter({label:1 for label in success}),(policy,n,counts,success)
     complete=sum(len(row)==3 and all(code==200 for _,code in row) for row in rows)
     assert set(up.peak)<={'credential-alpha','credential-beta'} and max(up.peak.values())<=2,up.peak
     print(policy,'agents=',n,'completed=',complete,'dispatches=',len(success),
           'capacity_rejects=',sum(code==503 for row in rows for _,code in row),
           'peak_per_key=',sorted(up.peak.values()),flush=True)
   except BaseException:
    log.seek(0);print(log.read()[-8000:].decode('utf-8',errors='replace'));raise
   finally:
    up.release.set()
    proc.terminate()
    proc.wait(timeout=8)
    up.shutdown()

for preview in (False,True):
 compare_scheduler(preview)
for mode in ('chat','responses'):
 for stream in (False,True):
  case(mode,True,stream,preview=True)

# Known-busy admission is not a deadline from an unrelated key.
import threading
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import ProxyHandler, build_opener

def busy_standard_chat(arm, stream):
    posts=[]; release=threading.Event()
    class LocalHTTPServer(ThreadingHTTPServer):
        daemon_threads = False

    class Mock(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def output(self,status,payload,hdr=None):
            self.send_response(status);self.send_header("Content-Type","application/json")
            if hdr: self.send_header("Retry-After",str(hdr))
            self.end_headers();self.wfile.write(json.dumps(payload).encode())
        def do_GET(self):
            key=self.headers.get("Authorization","").split(" ")[-1]
            m={"fake-for-a":"only-a","fake-for-b":"only-b"}.get(key)
            self.output(200,{"object":"list","data":[{"id":m,"object":"model"}] if m else []})
        def do_POST(self):
            key=self.headers.get("Authorization","").split(" ")[-1]
            obj=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            m=obj["model"]; label=obj["messages"][-1]["content"];posts.append((m,key,label))
            if (m,key) not in (("only-a","fake-for-a"),("only-b","fake-for-b")):
                self.output(404,{"error":{"message":"unknown model for test identity"}});return
            if label=="cool" and m=="only-b":
                self.output(429,{"error":{"message":"Rate limit reached for this key","code":"rate_limit_exceeded"}},9);return
            if obj.get("stream"):
                self.send_response(200);self.send_header("Content-Type","text/event-stream");self.end_headers()
                self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"usable"}}]}\n\n');self.wfile.flush()
                release.wait(12)
                try: self.wfile.write(b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
                except OSError: pass
            else:
                self.output(200,{"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"usable"},"finish_reason":"stop"}]})
    with LocalHTTPServer(("127.0.0.1",0),Mock) as up, tempfile.TemporaryDirectory(prefix="harbor-standard-timer-") as dd, ExitStack() as upkeep:
        serving = threading.Thread(target=up.serve_forever, kwargs={"poll_interval": 0.05})
        serving.start()
        # LIFO cleanup stops the selector before ContextManager closes its socket.
        upkeep.callback(serving.join)
        upkeep.callback(up.shutdown)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        p=Path(dd)
        (p/"config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 8, max_concurrent_requests: 8}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: 1
  fail_threshold: 1
  transient_key_cooldown_seconds: 1
  provider_aggregate_cooldown_seconds: 0
  retry: {{attempts: 1, on_status_codes: []}}
  circuit_breaker: {{failure_threshold: 8, success_threshold: 1}}
  confirmed_free_models: {{mock: [only-a, only-b]}}
models:
  only-a: {{provider: mock, model: only-a}}
  only-b: {{provider: mock, model: only-b}}
providers:
  mock:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{up.server_port}/v1
    keys: [{{value: fake-for-a, tier: free, tpd_limit: 100000}}, {{value: fake-for-b, tier: free, tpd_limit: 100000}}]
""")
        (p/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"mock":["only-a","only-b"]},"updated_at":0}))
        env={k:v for k,v in os.environ.items() if k.upper() in ("PATH","SYSTEMROOT","WINDIR","TEMP","TMP","COMSPEC")}
        env.update(HARBOR_OFFLINE_PUBLIC_CATALOG="1", HTTP_PROXY="http://127.0.0.1:1",HTTPS_PROXY="http://127.0.0.1:1",ALL_PROXY="http://127.0.0.1:1",NO_PROXY="127.0.0.1,localhost")
        def req(path,obj=None):
            return build_opener(ProxyHandler({})).open(Request(f"http://127.0.0.1:{port}"+path,data=json.dumps(obj).encode() if obj is not None else None, headers={"Content-Type":"application/json"}),timeout=2)
        def submit(m,label,stream=False):
            return req("/v1/chat/completions",{"model":m,"stream":stream,"messages":[{"role":"user","content":label}]})
        def read(m,label,stream=False):
            try:
                with submit(m,label,stream) as r: return [r.status,r.headers.get("Retry-After"),json.load(r)]
            except HTTPError as e:
                with e: return [e.code,e.headers.get("Retry-After"),json.load(e)]
        with (p/"log.txt").open("w+",encoding="utf-8") as log:
            proc=subprocess.Popen([str(exe)],cwd=dd,env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=(subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0))
            try:
                for _ in range(100):
                    if proc.poll() is not None: raise RuntimeError("startup exit")
                    try:
                        with req("/v1/models") as r:
                            if {x["id"] for x in json.load(r)["data"]}>={"only-a","only-b"}: break
                    except OSError: pass
                    time.sleep(.06)
                else: raise AssertionError("independent catalogs unavailable")
                assert read("only-a","warm-a")[0]==200
                assert read("only-b","warm-b")[0]==200
                with submit("only-a","hold",True) as h:
                    for _ in range(8):
                        if b"usable" in h.readline(): break
                    else:raise AssertionError("hold did not start")
                    if arm=="other-key-cooling":
                        status,retry,_=read("only-b","cool")
                        assert status==429 and retry=="9",(status,retry,posts)
                        b=read("only-b","cool-control")
                        assert b[0]==503 and not any(row[2]=="cool-control" for row in posts), (b,posts)
                    denied=read("only-a","blocked",stream)
                    assert denied[1] is None and denied[2]["error"].get("retry_after") is None, (denied,posts)
                    assert denied[0]==503 and denied[2]["error"]["code"]=="no_keys", (denied,posts)
                    assert not any(row[2]=="blocked" for row in posts)
                    release.set()
                    assert b"[DONE]" in h.read()
                t0=time.monotonic()
                recovered=read("only-a","next")
                next_ms=round((time.monotonic()-t0)*1000,3)
                assert recovered[0]==200 and posts.count(("only-a","fake-for-a","next"))==1,(recovered,posts)
                print(json.dumps({"arm":arm,"stream":stream,"header":denied[1],"body":denied[2]["error"].get("retry_after"),"next_ms":next_ms,"requests":posts}))
            except Exception:
                print("fixture context",posts)
                log.seek(0); print(log.read()[-3500:])
                raise
            finally:
                release.set()
                proc.terminate()
                try:proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill();proc.wait(timeout=5)

for _stream in (False, True):
 for _arm in ("no-timer", "other-key-cooling"):
  for _ in range(3):
   busy_standard_chat(_arm, _stream)
