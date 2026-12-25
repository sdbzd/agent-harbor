"""Issue #7: real Responses two-turn roundtrip through an isolated Chat mock."""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Thread
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

exe = Path(sys.argv[1]).resolve()

class Upstream(BaseHTTPRequestHandler):
    calls = []
    def log_message(self, *args):
        pass
    def reply(self, data):
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())
    def do_GET(self):
        self.reply({'object':'list','data':[{'id':'mock-model','object':'model'}]})
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        self.calls.append(req)
        base = {'id':'chatcmpl-fixture','created':1700000000,'model':'mock-model'}
        usage = {'prompt_tokens':7,'completion_tokens':2,'total_tokens':9}
        tool = req.get('tools', [])
        history = req['messages']
        if tool and not any(m['role'] == 'tool' for m in history):
            name = tool[0]['function']['name']
            arg = json.dumps({'input':'raw fixture text'} if name.startswith('gproxy_custom_') else {'q':'fixture'})
            call = {'id':'call_fixture','type':'function','function':{'name':name,'arguments':arg}}
            message = {'role':'assistant','content':None,'tool_calls':[call]}
            delta = {'role':'assistant','tool_calls':[dict(call,index=0)]}
            finish = 'tool_calls'
        else:
            message = delta = {'role':'assistant','content':'pong'}
            finish = 'stop'
        if not req.get('stream'):
            self.reply(dict(base,object='chat.completion',choices=[{'index':0,'message':message,'finish_reason':finish}],usage=usage))
            return
        self.send_response(200)
        self.send_header('Content-Type','text/event-stream')
        self.end_headers()
        for choices in ([{'index':0,'delta':delta,'finish_reason':None}],[{'index':0,'delta':{},'finish_reason':finish}],[]):
            event = dict(base,object='chat.completion.chunk',choices=choices)
            if not choices: event['usage'] = usage
            self.wfile.write(('data: '+json.dumps(event)+'\n\n').encode())
        self.wfile.write(b'data: [DONE]\n\n')
        self.wfile.flush()

def result(data, stream):
    if not stream:
        response = json.loads(data)
    else:
        events = [json.loads(line[6:]) for line in data.decode().splitlines() if line.startswith('data: ')]
        completed = [e for e in events if e['type']=='response.completed']
        assert len(completed)==1 and events[-1]['type']=='response.completed', [e['type'] for e in events]
        assert not any(e['type'] in ('error','response.failed','response.incomplete') for e in events)
        response = completed[0]['response']
        calls = [e['item'] for e in events if e['type']=='response.output_item.done' and e['item']['type'] in ('function_call','custom_tool_call')]
        assert len(calls)==len([i for i in response['output'] if i['type'] in ('function_call','custom_tool_call')])
    assert response['status']=='completed', response['status']
    return response

with ThreadingHTTPServer(('127.0.0.1',0),Upstream) as upstream:
    Thread(target=upstream.serve_forever,daemon=True).start()
    with socket.socket() as s:
        s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix='harbor-responses-') as tmp:
        root=Path(tmp)
        (root/'config.yaml').write_text(f'''server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth:
  inference_token: protocol-test
  management_token: protocol-admin
  allow_loopback_anonymous: false
watcher: {{enabled: false, startup_check: true}}
routing:
  quality_guard: {{enabled: false}}
  confirmed_free_models:
    local: [mock-model]
models:
  custom-alias: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    base_url: http://127.0.0.1:{upstream.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: local-only, tier: free}}]
''',encoding='utf-8')
        (root/'state.json').write_text(json.dumps({'version':1,'providers':{},'provider_gates':{'local':['mock-model']},'updated_at':0}))
        def request(path,body=None):
            req=Request(f'http://127.0.0.1:{port}'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json','Authorization':'Bearer protocol-test'})
            try:
                with urlopen(req,timeout=20) as r: return r.status,r.read()
            except HTTPError as e: return e.code,e.read()
        with (root/'gateway.log').open('w+',encoding='utf-8') as log:
            app=subprocess.Popen([str(exe)],cwd=root,stdout=log,stderr=subprocess.STDOUT)
            try:
                for _ in range(100):
                    if app.poll() is not None: raise RuntimeError('gateway exited')
                    try:
                        if request('/health/live')[0]==200: break
                    except (URLError,TimeoutError,OSError): pass
                    time.sleep(.2)
                else: raise RuntimeError('gateway not ready')
                failures=[]
                user={'role':'user','content':[{'type':'input_text','text':'fixture'}]}
                for kind in ('function','custom'):
                    tool={'type':'function','name':'lookup','parameters':{'type':'object','properties':{'q':{'type':'string'}},'required':['q']},'strict':False} if kind=='function' else {'type':'custom','name':'edit','format':{'type':'text'}}
                    for stream in (False,True):
                        label=f'{kind}/{"sse" if stream else "json"}'
                        try:
                            payload={'model':'custom-alias','input':[user],'tools':[tool],'stream':stream,'store':False}
                            before=len(Upstream.calls)
                            status,data=request('/v1/responses',payload)
                            assert status==200 and len(Upstream.calls)==before+1,(status,len(Upstream.calls)-before)
                            first=result(data,stream)
                            calls=[item for item in first['output'] if item['type'] in ('function_call','custom_tool_call')]
                            assert len(calls)==1 and calls[0]['type']==('function_call' if kind=='function' else 'custom_tool_call'),calls
                            call=calls[0]; assert call['name']==tool['name'] and call['call_id']
                            assert json.loads(call['arguments'])=={'q':'fixture'} if kind=='function' else call['input']=='raw fixture text'
                            output={'type':('function_call_output' if kind=='function' else 'custom_tool_call_output'),'call_id':call['call_id'],'output':'fixture result'}
                            before=len(Upstream.calls)
                            status,data=request('/v1/responses',dict(payload,input=[user,call,output]))
                            print(label,'round2',status,'dispatches',len(Upstream.calls)-before,flush=True)
                            assert status==200 and len(Upstream.calls)==before+1,(status,len(Upstream.calls)-before,data)
                            messages=Upstream.calls[-1]['messages']
                            assert [m['role'] for m in messages]==['user','assistant','tool']
                            assert len(messages[1]['tool_calls'])==1
                            assert messages[1]['tool_calls'][0]['id']==messages[2]['tool_call_id']
                            assert messages[2]['content']=='fixture result'
                            assert messages[1]['tool_calls'][0]['function']['name']==Upstream.calls[before-1]['tools'][0]['function']['name']
                            assert json.loads(messages[1]['tool_calls'][0]['function']['arguments'])==({'q':'fixture'} if kind=='function' else {'input':'raw fixture text'})
                            second=result(data,stream)
                            assert not any(i['type'] in ('function_call','custom_tool_call') for i in second['output'])
                            assert any(p.get('text')=='pong' for i in second['output'] for p in i.get('content',[]))
                        except Exception as e: failures.append((label,str(e)))
                # Raw Chat accepts omitted content only on assistant tool-call turns.
                # The WorkBuddy failure was at messages[3]; preserve the tool round-trip.
                msg={'role':'assistant','tool_calls':[{'id':'call_raw','type':'function','function':{'name':'lookup','arguments':'{}'}}]}
                raw={'model':'custom-alias','messages':[{'role':'system','content':'fixture instructions'},{'role':'user','content':'fixture'},{'role':'assistant','content':'calling lookup'},msg,{'role':'tool','tool_call_id':'call_raw','content':'fixture result'}]}
                for explicit_null in (False,True):
                    if explicit_null: msg['content']=None
                    before=len(Upstream.calls); status,data=request('/v1/chat/completions',raw)
                    assert status==200 and len(Upstream.calls)==before+1,(status,len(Upstream.calls)-before,data)
                    messages=Upstream.calls[-1]['messages']
                    assert [m['role'] for m in messages]==['system','user','assistant','assistant','tool'],messages
                    assert 'content' in messages[3] and messages[3]['content'] is None,messages[3]
                    assert messages[3]['tool_calls']==msg['tool_calls'] and messages[4]['tool_call_id']=='call_raw' and messages[4]['content']=='fixture result',messages[3:]
                # Keep missing-content rejection before any upstream dispatch.
                for invalid in ({'role':'user'},{'role':'assistant'},{'role':'assistant','tool_calls':[]},{'role':'tool','tool_call_id':'call_raw'},{'role':'user','tool_calls':msg['tool_calls']}):
                    before=len(Upstream.calls)
                    status,_=request('/v1/chat/completions',dict(raw,messages=[{'role':'user','content':'fixture'},invalid]))
                    assert status==422 and len(Upstream.calls)==before,(invalid,status,len(Upstream.calls)-before)
                print('raw Chat omitted/explicit-null tool history and 5 required-content negatives passed',flush=True)
                # Tighten only the assistant omitted-content compatibility boundary.
                # Check actual gateway routing and mock upstream dispatch count.
                for invalid in (
                    {'role':'assistant','tool_calls':[{}]},
                    {'role':'assistant','tool_calls':[None]},
                    {'role':'assistant','tool_calls':[{'id':'x','type':'function','function':{'name':'lookup'}}]},
                    {'role':'assistant','tool_calls':[{'id':'x','type':'function','function':{'name':'lookup','arguments':None}}]},
                    {'role':'assistant','tool_calls':[{'id':'x','type':'custom','custom':{'name':'edit','input':7}}]},
                    {'role':'assistant','tool_calls':[{'id':'x','type':'other','function':{'name':'lookup','arguments':'{}'}}]},
                    {'role':'assistant','tool_calls':msg['tool_calls']*2},
                    {'role':'assistant','function_call':{'name':'lookup'}},
                ):
                    before=len(Upstream.calls)
                    status,_=request('/v1/chat/completions',dict(raw,messages=[{'role':'user','content':'fixture'},invalid]))
                    assert status==422 and len(Upstream.calls)==before,(invalid,status,len(Upstream.calls)-before)
                print('raw Chat 8 structurally malformed omitted-content histories rejected before dispatch',flush=True)
                for field in ({'previous_response_id':'resp_fixture'},{'conversation':'conv_fixture'},{'background':True},{'tools':[{'type':'web_search'}]}):
                    before=len(Upstream.calls); status,_=request('/v1/responses',dict({'model':'custom-alias','input':'fixture','store':False},**field))
                    assert status==400 and len(Upstream.calls)==before,(field,status)
                before=len(Upstream.calls); status,data=request('/v1/responses',{'model':'custom-alias','input':'text fixture','store':False})
                assert status==200 and len(Upstream.calls)==before+1 and b'pong' in data
                assert not failures,failures
            finally:
                app.terminate()
                try: app.wait(timeout=10)
                except subprocess.TimeoutExpired: app.kill();app.wait()
                upstream.shutdown()
