from collections import Counter
import concurrent.futures, hashlib, json, os, pathlib, socket, subprocess, sys, tempfile, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import ProxyHandler, Request, build_opener
from urllib.error import HTTPError
exe=pathlib.Path(sys.argv[1]).resolve(strict=True)
if len(sys.argv)>2:assert hashlib.sha256(exe.read_bytes()).hexdigest()==sys.argv[2]
def case(args):
 auto, fault, stream=args
 posts=[]; responses=[]
 class Mock(BaseHTTPRequestHandler):
  def log_message(self,*args): pass
  def do_GET(self):
   self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers()
   self.wfile.write(b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}')
  def do_POST(self):
   obj=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
   message=obj['messages'][-1]['content']; posts.append(message)
   status=401 if fault=='auth401' else 403
   if message in ('warm','after') and not obj.get('stream'):
    self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers()
    self.wfile.write(b'{"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"usable"},"finish_reason":"stop"}]}')
    return
   if message in ('warm','after'):
    self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
    self.wfile.write(b'data: {"choices":[{"index":0,"delta":{"content":"usable"}}]}\n\ndata: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n')
    return
   self.send_response(status);self.send_header('Content-Type','application/json')
   self.end_headers()
   error={'message':{
     'bare':'Forbidden',
     'entitlement':'You do not have access to this model',
     'region':'This model is not available in your region.',
     'waf':'Cloudflare error 1009',
     'ambiguous':'Forbidden: this route is temporarily restricted',
     'authservice':'authentication service temporarily unavailable',
     'explicit':'invalid api key',
     'explicitcode':'Forbidden',
     'auth401':'Unauthorized',
     'quota':'Your account balance is insufficient',
    }[fault]}
   if fault=='explicitcode':error['code']='invalid_api_key'
   self.wfile.write(json.dumps({'error':error}).encode())
 with ThreadingHTTPServer(('127.0.0.1',0),Mock) as up,tempfile.TemporaryDirectory(prefix='harbor-preview-2-retry-') as dd:
  threading.Thread(target=up.serve_forever,daemon=True).start()
  with socket.socket() as s:s.bind(('127.0.0.1',0));port=s.getsockname()[1]
  p=pathlib.Path(dd)
  (p/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 8, max_concurrent_requests: 8}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models: {{mock: [mock-model]}}
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
models:
  mock-model: {{provider: mock, model: mock-model}}
providers:
  mock:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: fake-retry-preview, tier: free}}]
""")
  (p/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'mock':['mock-model']},'updated_at':0}))
  env={k:v for k,v in os.environ.items() if k.upper() in ('PATH','SYSTEMROOT','WINDIR','TEMP','TMP','COMSPEC')}
  env.update(HARBOR_OFFLINE_PUBLIC_CATALOG='1',HTTP_PROXY='http://127.0.0.1:1',HTTPS_PROXY='http://127.0.0.1:1',ALL_PROXY='http://127.0.0.1:1',NO_PROXY='127.0.0.1,localhost')
  if auto:env['HARBOR_REALTIME_PREVIEW']='1'
  def req(path,obj=None):
   return build_opener(ProxyHandler({})).open(Request(f'http://127.0.0.1:{port}'+path,data=json.dumps(obj).encode() if obj is not None else None,headers={'Content-Type':'application/json'}),timeout=12)
  def submit(message):
   return req('/auto/v1/chat/completions' if auto else '/v1/chat/completions',{'model':'coding-auto' if auto else 'mock-model','stream':stream,'messages':[{'role':'user','content':message}]})
  with (p/'log.txt').open('w+',encoding='utf-8') as log:
   child=subprocess.Popen([str(exe)],cwd=dd,env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=(subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0))
   try:
    for _ in range(80):
     if child.poll() is not None: raise RuntimeError('startup exit')
     try:
      with req('/v1/models') as r:
       if b'mock-model' in r.read():break
     except OSError:pass
     time.sleep(.06)
    with submit('warm') as r: assert r.status==200 and b'usable' in r.read()
    def invoke(label):
     try:
      with submit(label) as x:
       raw=x.read()
       good=b'usable' in raw and (not stream or raw.count(b'[DONE]')==1)
       return [x.status,good,x.headers.get('Retry-After'),None]
     except HTTPError as e:
      return [e.code,0,e.headers.get('Retry-After'),json.loads(e.read())['error'].get('code')]
    first=invoke('fault')
    after=invoke('after')
    with req('/admin/circuit-breakers') as r:
     cb=[(x['key'].count('::'),x['state'],x['failure_count']) for x in json.load(r)['circuit_breakers']]
    with req('/admin/keys') as r:
     obj=json.load(r)
    def walk(o):
     if isinstance(o,dict):
      if 'availability_reason' in o:yield [o.get('status'),o.get('availability_reason'),o.get('last_error_status')]
      for v in o.values():yield from walk(v)
     elif isinstance(o,list):
      for v in o:yield from walk(v)
    states=list(walk(obj))
    assert first[0]==(401 if fault=='auth401' else 403),(fault,first)
    if fault in ('explicit','explicitcode','auth401','quota'):
     reason='quota_exhausted' if fault=='quota' else 'auth_failed'
     state='rate_limited' if fault=='quota' else 'disabled'
     assert after[0]==503 and posts==['warm','fault'] and states==[[state,reason,first[0]]],(fault,after,posts,states)
     if fault=='quota' and after[2] is not None:assert 0<int(after[2])<=3600,(fault,after)
    else:
     assert after[:2]==[200,True] and posts==['warm','fault','after'],(fault,after,posts,cb)
     assert len(states)==1 and states[0][:2]==['available',None],(fault,states)
     assert states[0][2] in (None,403) and all(row[1]=='closed' for row in cb),(fault,states,cb)
    print(json.dumps({'auto':auto,'stream':stream,'case':fault,'first':first,'after':after,'posts':posts,'circuits':cb,'keys':list(walk(obj))}),flush=True)
   finally:
    child.terminate();child.wait(8);up.shutdown()
with concurrent.futures.ThreadPoolExecutor(2) as p:list(p.map(case,[(a,c,stream) for a in (False,True) for stream in (False,True) for c in ('bare','entitlement','region','waf','ambiguous','authservice','explicit','explicitcode','auth401','quota')]))

