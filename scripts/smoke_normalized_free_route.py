"""Loopback: exact free releases and known prices with competing literal model names."""
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from threading import Thread
from urllib.request import urlopen, Request
from urllib.error import HTTPError, URLError
from pathlib import Path
from contextlib import closing, ExitStack
import tempfile, subprocess, socket, json, sys, time, os
exe=Path(sys.argv[1]).resolve()
def probe(tag,target,primary_models,primary_gates,confirmed,other_models,other_gates,other_tier,expected,primary='nvidia',known_paid=False,legacy_or_bound=False):
 with ExitStack() as stack:
  posts=[]
  def server(label, models):
   class Upstream(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def reply(self,p,typ):
     self.send_response(200);self.send_header("Content-Type",typ);self.send_header("Content-Length",str(len(p)));self.end_headers();self.wfile.write(p)
    def do_GET(self): self.reply(json.dumps({"data":[{"id":m,"object":"model"} for m in models]}).encode(),"application/json")
    def do_POST(self):
     data=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
     posts.append((label,data['model']))
     if data.get('stream'):
      self.reply(b'data: {"choices":[{"index":0,"delta":{"content":"answer"}}]}\n\ndata: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n',"text/event-stream")
     else:self.reply(b'{"choices":[{"message":{"content":"answer"},"finish_reason":"stop"}]}',"application/json")
   s=stack.enter_context(ThreadingHTTPServer(('127.0.0.1',0),Upstream))
   Thread(target=s.serve_forever, args=(.01,),daemon=True).start();stack.callback(s.shutdown)
   return f'http://127.0.0.1:{s.server_port}/v1'
  good=server(primary,primary_models); other=server('openrouter',other_models)
  with socket.socket() as s:
   s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
  root=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='harbor-incident-loopback-')))
  cfg={"server":{"host":"127.0.0.1","port":port,"request_timeout":2},"keys_file":"","watcher":{"enabled":False,"startup_check":True},"routing":{"confirmed_free_models":{primary:confirmed,"openrouter":other_models}},"providers":{p:{"type":"openai_compatible","enabled":True,"base_url":url,"health_check_model":(models or ['none'])[0],"keys":[{"value":"synthetic-only","tier":tier}]} for p,url,models,tier in [(primary,good,primary_models,"free"),("openrouter",other,other_models,other_tier)]}}
  (root/'config.yaml').write_text(json.dumps(cfg)); (root/'state.json').write_text(json.dumps({"version":1,"providers":{},"provider_gates":{primary:primary_gates,"openrouter":other_gates},"updated_at":0}))
  log=stack.enter_context(open(root/'run.log','w+',encoding='utf-8',errors='replace'))
  env=os.environ.copy()
  env['NO_PROXY']='127.0.0.1,localhost'
  if legacy_or_bound:
   allowlist=root/'legacy-probe.yaml'
   allowlist.write_text(json.dumps({"models":[{"model":target,"provider":"openrouter"}]+[{"model":m,"provider":primary} for m in primary_models]}))
   env["GATEWAY_MODEL_ALLOWLIST_PATH"]=str(allowlist)
  app=subprocess.Popen([str(exe)],cwd=root,stdout=log,stderr=subprocess.STDOUT,env=env)
  def stop():
   if app.poll() is None:app.terminate()
   try: app.wait(8)
   except subprocess.TimeoutExpired: app.kill(); app.wait()
  stack.callback(stop)
  try:
   url=f'http://127.0.0.1:{port}'
   for attempt in range(150):
    assert app.poll() is None,"died before health"
    try:
     with urlopen(url+'/health/live',timeout=.5) as resp:
      if resp.status==200:break
    except (URLError, TimeoutError):time.sleep(.02)
   else:raise RuntimeError("not ready")
   if known_paid:
    import sqlite3
    with closing(sqlite3.connect(root/'state.db')) as db, db:
     db.execute("INSERT INTO model_meta(provider,model_id,pricing_prompt,first_seen_at,last_updated_at) VALUES(?,?,0.01,1,1)",(primary,primary_models[0]))
   for stream in (False,True):
    posts.clear()
    req=Request(url+'/v1/chat/completions', data=json.dumps({"model":target,"stream":stream,"messages":[{"role":"user","content":"fixture"}]}).encode(),headers={"Content-Type":"application/json"})
    try:
     with urlopen(req,timeout=4) as res: code=res.status; body=res.read()
    except HTTPError as e:code=e.code;body=e.read()
    want=expected
    if want:
     assert code==200 and posts==[want] and b'answer' in body,(tag,stream,code,posts,body)
     if stream: assert body.count(b'data: [DONE]')==1,(tag,body)
    else: assert code!=200 and not posts,(tag,stream,code,posts,body)
    print(tag,"SSE" if stream else "JSON",code,posts,flush=True)
  except:
   log.seek(0);print(log.read(),file=sys.stderr);raise
raw="nvidia/unit-model:free"
full="nvidia/unit-model"
bare="unit-model"
probe('raw-or-only-full',raw,[full],[full],[full],[raw],[raw],'paid',None)
probe('raw-or-only-bare',raw,[bare],[bare],[bare],[raw],[raw],'paid',None)
probe('wrong-vendor',raw,['other/unit-model'],['other/unit-model'],['other/unit-model'],[raw],[raw],'paid',None)
probe('mapped-gate-missing',raw,[full],[],[full],[raw],[raw],'paid',None)
probe('unconfirmed',raw,[full],[raw,full],['unrelated'],[raw],[raw],'paid',None)
probe('known-priced',raw,[full],[raw,full],[full],[raw],[raw],'paid',None,known_paid=True)
probe('paid-variant',full+':paid',[full],[full],[full],[full+':paid'],[full+':paid'],'free',None)
probe('explicit-openrouter','openrouter/'+raw,[full],[full],[full],[raw],[raw,'openrouter/'+raw],'free',('openrouter',raw))
other_raw='other/unit-model:free'
probe('other-provider',other_raw,['other/unit-model'],[other_raw,'other/unit-model'],['other/unit-model'],[other_raw],[other_raw],'paid',('other','other/unit-model'),primary='other')
probe('healthy-competitor',raw,[full],[raw,full],[full],[raw],[raw],'free',('nvidia',full))
probe('exact-suffixed-nvidia',raw,[raw],[raw],[raw],[raw],[raw],'paid',('nvidia',raw))
probe('full-both-gated',raw,[full],[raw,full],[full],[raw],[raw],'paid',('nvidia',full))
probe('healthy-bare-competitor',raw,[bare],[raw,bare],[bare],[raw],[raw],'free',('nvidia',bare))
probe('healthy-or-only-raw',raw,[full],[full],[full],[raw],[raw],'free',('openrouter',raw))
probe('legacy-bound-or',raw,[full],[raw,full],[full],[raw],[raw],'free',('openrouter',raw),legacy_or_bound=True)
