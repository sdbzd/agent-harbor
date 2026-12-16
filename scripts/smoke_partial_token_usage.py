import json,os,pathlib,socket,subprocess,tempfile,threading,time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.request import build_opener,ProxyHandler,Request
from urllib.error import HTTPError
import sys
import hashlib
exe=pathlib.Path(sys.argv[1]).resolve(strict=True)
assert hashlib.sha256(exe.read_bytes()).hexdigest()==sys.argv[2]

for route in ("standard","auto"):
 for mode,usage in (("all",dict(prompt_tokens=37,completion_tokens=53,total_tokens=90)),("prompt",dict(prompt_tokens=37)),("completion",dict(completion_tokens=53)),("none",None),("zero",dict(prompt_tokens=0,completion_tokens=53)),("split",dict(prompt_tokens=37,completion_tokens=53))):
  hits=[]
  class H(BaseHTTPRequestHandler):
   def log_message(self,*a): pass
   def do_GET(self):
    self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}')
   def do_POST(self):
    assert self.headers.get("Authorization")=="Bearer fake-limit-a"
    self.rfile.read(int(self.headers["Content-Length"]));hits.append(self.path)
    self.send_response(200);self.send_header('Content-Type','text/event-stream');self.end_headers()
    frames=[{"id":"mock","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"content":"The owl flew home."}}]},{"id":"mock","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}]
    fragments=([{"prompt_tokens":37},{"completion_tokens":53}] if mode=="split" else [usage]) if usage is not None else []
    for fragment in fragments: frames.append({"id":"mock","object":"chat.completion.chunk","model":"mock-model","choices":[],"usage":fragment})
    for f in frames: self.wfile.write(("data: "+json.dumps(f)+"\n\n").encode())
    self.wfile.write(b"data: [DONE]\n\n"); self.wfile.flush()
  with ThreadingHTTPServer(('127.0.0.1',0),H) as up,tempfile.TemporaryDirectory(prefix='harbor-partial-usage-',ignore_cleanup_errors=True) as d:
   threading.Thread(target=up.serve_forever,daemon=True).start()
   with socket.socket() as ss: ss.bind(('127.0.0.1',0));port=ss.getsockname()[1]
   p=pathlib.Path(d)
   (p/'config.yaml').write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 5}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models: {{a-local: [mock-model]}}
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
models:
  mock-model: {{provider: a-local, model: mock-model}}
providers:
  a-local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{up.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: fake-limit-a, tier: free}}]
""")
   (p/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'a-local':['mock-model']},'updated_at':0}))
   env={k:v for k,v in os.environ.items() if k.upper() in ('PATH','SYSTEMROOT','WINDIR','TEMP','TMP','COMSPEC')}
   env.update(HARBOR_OFFLINE_PUBLIC_CATALOG='1',HTTP_PROXY='http://127.0.0.1:1',HTTPS_PROXY='http://127.0.0.1:1',ALL_PROXY='http://127.0.0.1:1',NO_PROXY='127.0.0.1,localhost')
   
   
   def req(path, obj=None):
    return build_opener(ProxyHandler({})).open(Request(f'http://127.0.0.1:{port}'+path,data=json.dumps(obj).encode() if obj else None,headers={'Content-Type':'application/json'}),timeout=12)
 
   with open(p/'gateway.log','w+',encoding='utf-8') as log:
    proc=subprocess.Popen([str(exe)],cwd=d,env=env,stdout=log,stderr=subprocess.STDOUT,creationflags=(subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0))
    try:
     for _ in range(100):
      try:
       with req('/v1/models') as f:
        if b'mock-model' in f.read():break
      except OSError:pass
      time.sleep(.05)
     route_url='/auto/v1/chat/completions' if route=='auto' else '/v1/chat/completions'
     with req(route_url,{'model':'coding-auto' if route=='auto' else 'mock-model','stream':True,'messages':[{'role':'user','content':'A short story about an owl.'}],'stream_options':{'include_usage':True}}) as r:
      b=r.read(); assert b.count(b'The owl flew home.')==1 and b.count(b'[DONE]')==1 and len(hits)==1,(route,mode,b,hits)
     rows=[]
     for _ in range(40):
      with req('/admin/metadata/usage/daily?days=7&by_model=true') as f: rows=json.load(f).get('models',[])
      if rows:break
      time.sleep(.05)
     assert len(rows)==1,(route,mode,rows)
     expected={
       "all":(37,53,37,53,0,0,1),"prompt":(37,5,37,0,0,5,0),"completion":(7,53,0,53,7,0,0),
       "none":(7,5,0,0,7,5,0),"zero":(0,53,0,53,0,0,1),"split":(37,53,37,53,0,0,1),
     }[mode]
     actual=tuple(rows[0][k] for k in ("total_prompt_tokens","total_completion_tokens","reported_prompt_tokens","reported_completion_tokens","estimated_prompt_tokens","estimated_completion_tokens","token_reported_requests"))
     assert actual==expected,(route,mode,actual,expected)
     print(json.dumps(dict(route=route,mode=mode,hit=len(hits),row=rows[0])),flush=True)
    finally:
     proc.terminate();proc.wait(8);up.shutdown()
