import json,os,pathlib,socket,subprocess,tempfile,threading,time,concurrent.futures
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.request import build_opener,ProxyHandler,Request
from urllib.error import HTTPError
import sys
exe=pathlib.Path(sys.argv[1]).resolve(strict=True)
def arm(job):
 rt,mode=job; scope="shared"; three=threading.Event(); release=threading.Event()
 sent=[]; lock=threading.Lock(); block=[False]
 class H(BaseHTTPRequestHandler):
  def log_message(self,*a):pass
  def do_GET(self):
   self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}')
  def do_POST(self):
   x=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
   tag=x['messages'][-1]['content']
   k={'Bearer fake-limit-a':'A','Bearer fake-limit-b':'B'}.get(self.headers.get('Authorization'),'other')
   limited=block[0] and (scope=='shared' or k=='A')
   with lock:
    sent.append((tag,k,429 if limited else 200))
    if sum(t.startswith("probe:") for t,_,_ in sent)==3: three.set()
   if tag.startswith("probe:"):assert release.wait(7)
   try:
    if limited:
     e={'type':'rate_limit_error','message':'mock temporary rate limit'}
     if scope=='shared':e['metadata']={'limit_source':'upstream_provider_shared_pool'}
     time.sleep(.045)
     self.send_response(429);self.send_header('Retry-After','3');self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(json.dumps({'error':e}).encode());return
    self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
    for _ in range(5):
     self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"scope token"}}]}\n\n');self.wfile.flush();time.sleep(.02)
    self.wfile.write(b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
   except (ConnectionResetError,BrokenPipeError): pass
 with ThreadingHTTPServer(('127.0.0.1',0),H) as up,tempfile.TemporaryDirectory(prefix='harbor-breaker-scope-') as d:
  up.request_queue_size=64
  u=threading.Thread(target=up.serve_forever,daemon=True);u.start()
  with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
  p=pathlib.Path(d)
  (p/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 5, max_concurrent_requests: 32}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models: {{mock-local: [mock-model]}}
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
models:
  mock-model: {{provider: mock-local, model: mock-model}}
providers:
  mock-local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: fake-limit-a, tier: free}}, {{value: fake-limit-b, tier: free}}]
""")
  (p/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'mock-local':['mock-model']},'updated_at':0}))
  env={k:v for k,v in os.environ.items() if k.upper() in ('PATH','SYSTEMROOT','WINDIR','TEMP','TMP','COMSPEC')}
  env.update(HARBOR_OFFLINE_PUBLIC_CATALOG='1',HTTP_PROXY='http://127.0.0.1:1',HTTPS_PROXY='http://127.0.0.1:1',ALL_PROXY='http://127.0.0.1:1',NO_PROXY='127.0.0.1,localhost')
  if rt:env['HARBOR_REALTIME_PREVIEW']='1'
  def req(path, obj=None):
   return build_opener(ProxyHandler({})).open(Request(f'http://127.0.0.1:{port}'+path,data=json.dumps(obj).encode() if obj else None,headers={'Content-Type':'application/json'}),timeout=12)
  def call(tag):
   try:
    with req('/auto/v1/chat/completions' if mode=='auto' else '/v1/chat/completions',{'model':'coding-auto' if mode=='auto' else 'mock-model','stream':True,'messages':[{'role':'user','content':tag}]}) as r:
     b=r.read();return (tag,r.status,b.count(b'scope token'),b.count(b'[DONE]'))
   except HTTPError as e:
    j=json.loads(e.read()); q=j.get('error',j); return (tag,e.code,q.get('code') or q.get('type'),e.headers.get('Retry-After'),q.get('retry_after'),q.get('reason'),'retry in 0s' in q.get('message',''))
  with open(p/'stderr','w+',encoding='utf-8') as log:
   proc=subprocess.Popen([str(exe)],cwd=d,env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=(subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0))
   try:
    for _ in range(80):
     if proc.poll() is not None:raise RuntimeError('gateway failed to start')
     try:
      with req('/v1/models') as f:
       if b'mock-model' in f.read():break
     except OSError:pass
     time.sleep(.05)
    warm=call('warm:0');assert warm[1:]==(200,5,1),warm
    block[0]=True;fault=call('fault:0');assert fault[1:5]==(429,'http_error','3',3),fault
    now=call('now:0');assert now[1:3]==(503,'circuit_open') and 1<=int(now[3])<=3 and int(now[3])==now[4],now
    block[0]=False;time.sleep(3.2)
    with concurrent.futures.ThreadPoolExecutor(3) as pool:
     futures=[pool.submit(call,f'probe:{i}') for i in range(3)]
     try:
      assert three.wait(4),sent
      fourth=call('fourth:0')
      print(json.dumps(dict(mode=mode,rt=rt,initial=fault,open=now,busy=fourth,upstream=len(sent))),flush=True)
      assert fourth[1:]==(503,'circuit_open',None,None,'recovery_pending',False),fourth
      assert len(sent)==5,sent
     finally:release.set()
     probes=[f.result() for f in futures]
     assert all(q[1:]==(200,5,1) for q in probes),probes
    later=call('after:0');assert later[1:]==(200,5,1),later
    assert len(sent)==6,sent
    print(json.dumps(dict(mode=mode,rt=rt,three_successes=probes,after_release=later,upstream=len(sent))),flush=True)
   finally:
    proc.terminate();proc.wait(8);up.shutdown()
with concurrent.futures.ThreadPoolExecutor(4) as e:list(e.map(arm,[(r,s) for r in (False,True) for s in ('standard','auto')]))

