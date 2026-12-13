"""Regression: a mock upstream cooling Key is not local quota exhaustion or occupied."""
import http.server as h,json,os,socket,subprocess,sys,tempfile,time
from pathlib import Path
from threading import Thread
from urllib.request import Request,urlopen
from urllib.error import HTTPError,URLError
exe=Path(sys.argv[1]).resolve()
def case(mode):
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
   assert b'run-cooldown-sse' in b and json.loads(b)['stream']
   calls.append(1)
   if len(calls)==1:
    return self.emit(429,b'{"error":{"message":"rate limit exceeded","type":"rate_limit_exceeded","code":"rate_limit_exceeded"}}',retry='3')
   self.emit(200,b'data: {"id":"mock","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"pong"},"finish_reason":null}]}\n\ndata: {"id":"mock","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n','text/event-stream')
 with h.ThreadingHTTPServer(('127.0.0.1',0),Up) as up,tempfile.TemporaryDirectory(prefix='harbor-cool-') as td:
  Thread(target=up.serve_forever,daemon=True).start()
  with socket.socket() as sock:
   sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
  p=Path(td)
  (p/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 3}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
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
  data={'model':'mock-model','stream':True,**({'messages':[{'role':'user','content':'run-cooldown-sse'}]} if mode=='chat' else {'input':'run-cooldown-sse'})}
  with (p/'trace').open('w+b') as trace:
   env={k:os.environ[k] for k in ('PATH','SYSTEMROOT','WINDIR','TMP','TEMP','TMPDIR') if k in os.environ}
   env.update({'NO_PROXY':'127.0.0.1,localhost','HTTP_PROXY':'http://127.0.0.1:9','HTTPS_PROXY':'http://127.0.0.1:9','ALL_PROXY':'http://127.0.0.1:9','HARBOR_OFFLINE_PUBLIC_CATALOG':'1','RUST_LOG':'debug','RUST_LOG_STYLE':'never'})
   with subprocess.Popen([str(exe)],cwd=p,env=env,stdout=trace,stderr=subprocess.STDOUT) as app:
    try:
     for _ in range(120):
      try:
       if req('/health/live')[0]==200:break
      except (URLError,TimeoutError):time.sleep(.04)
     else:raise AssertionError('not ready')
     a=req(path,data); assert a[0]==429 and len(calls)==1,(a,calls)
     b=req(path,data); assert b[:2]==(503,'3') and len(calls)==1,(b,calls)
     time.sleep(3.45)
     c=req(path,data)
     final=b'data: [DONE]' if mode=='chat' else b'response.completed'
     assert c[0]==200 and b'pong' in c[2] and final in c[2] and len(calls)==2,(c,calls)
     trace.seek(0);log=trace.read()
     assert b'local_quota_window_exhausted' not in log and b'OccupiedUnchecked' not in log
     print(mode,'429/503/200, exact 1/0/1 business dispatch, clean terminal output, no false local diagnostic',flush=True)
    except BaseException:
     trace.seek(0);print(trace.read()[-6000:].decode('ascii',errors='backslashreplace'));raise
    finally:
     app.terminate();app.wait(timeout=8);up.shutdown()
for mode in ('chat','responses'):
 for _ in range(3):case(mode)
