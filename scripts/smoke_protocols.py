"""Independent HTTP protocol smoke: explicit custom alias, no model-list prerequisite."""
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
    def send_json(self, value):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(value).encode())
    def do_GET(self):
        self.send_json({"object":"list","data":[{"id":"mock-model","object":"model"}]})
    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.calls.append(req["model"])
        assert req["model"] == "mock-model", req["model"]
        base = {"id":"chatcmpl-smoke","created":1700000000,"model":"mock-model"}
        usage = {"prompt_tokens":7,"completion_tokens":1,"total_tokens":8}
        if not req.get("stream"):
            self.send_json(dict(base, object="chat.completion", choices=[{"index":0,"message":{"role":"assistant","content":"pong"},"finish_reason":"stop"}],usage=usage))
            return
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream")
        self.end_headers()
        for choices in ([{"index":0,"delta":{"role":"assistant","content":"pong"},"finish_reason":None}],
                        [{"index":0,"delta":{},"finish_reason":"stop"}], []):
            event = dict(base,object="chat.completion.chunk",choices=choices)
            if not choices: event["usage"] = usage
            self.wfile.write(("data: "+json.dumps(event)+"\n\n").encode())
            self.wfile.flush()
        self.wfile.write(b"data: [DONE]\n\n")

with ThreadingHTTPServer(("127.0.0.1",0),Upstream) as upstream:
    Thread(target=upstream.serve_forever,daemon=True).start()
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        port=s.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="harbor-protocol-") as tmp:
        root=Path(tmp)
        (root/"config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}}}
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
""",encoding="utf-8")
        (root/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"local":["mock-model"]},"updated_at":0}))
        def request(path,body=None,header="Authorization",token="Bearer protocol-test"):
            req=Request(f"http://127.0.0.1:{port}"+path,data=None if body is None else json.dumps(body).encode(),headers={"Content-Type":"application/json",header:token})
            try:
                with urlopen(req,timeout=20) as r: return r.status,r.read(),r.headers
            except HTTPError as e: return e.code,e.read(),e.headers
        with (root/"gateway.log").open("w+",encoding="utf-8") as log:
            app=subprocess.Popen([str(exe)],cwd=root,stdout=log,stderr=subprocess.STDOUT)
            try:
                for _ in range(100):
                    if app.poll() is not None: raise RuntimeError("Gateway exited")
                    try:
                        if request("/health/live")[0]==200: break
                    except (URLError,TimeoutError,OSError): pass
                    time.sleep(.2)
                else: raise RuntimeError("Gateway not ready")
                chat={"model":"custom-alias","messages":[{"role":"user","content":"ping"}]}
                responses={"model":"custom-alias","input":"ping","store":False,"tools":[{"type":"custom","name":"apply_patch","description":"patch","format":{"type":"text"}}]}
                anthropic={"model":"custom-alias","max_tokens":32,"messages":[{"role":"user","content":"ping"}]}
                gemini={"contents":[{"role":"user","parts":[{"text":"ping"}]}]}
                cases=[
                  ("chat","/v1/chat/completions","/v1/chat/completions",chat,"Authorization","Bearer protocol-test",b"data: [DONE]"),
                  ("responses","/v1/responses","/v1/responses",responses,"Authorization","Bearer protocol-test",b"response.completed"),
                  ("anthropic","/v1/messages","/v1/messages",anthropic,"x-api-key","protocol-test",b"message_stop"),
                  ("gemini","/v1beta/models/custom-alias:generateContent","/v1beta/models/custom-alias:streamGenerateContent?alt=sse",gemini,"x-goog-api-key","protocol-test",b"finishReason")]
                failures=[]
                for name,plain,stream,body,header,token,terminal in cases:
                    for streaming in (False,True):
                        try:
                            payload=dict(body)
                            if name!="gemini": payload["stream"]=streaming
                            status,data,headers=request(stream if streaming else plain,payload,header,token)
                            assert status==200,(status,data)
                            assert b"pong" in data,data
                            if streaming:
                                assert "text/event-stream" in headers.get("Content-Type",""),headers
                                assert terminal in data,data
                                assert b'event: error' not in data and b'"error":{' not in data,data
                            print(name,"stream" if streaming else "nonstream","passed")
                        except Exception as e:
                            failures.append((name,streaming,str(e)))
                for path,body,header in [("/v1/messages/count_tokens",anthropic,"x-api-key"),("/v1beta/models/custom-alias:countTokens",gemini,"x-goog-api-key")]:
                    try:
                        before=len(Upstream.calls)
                        status,data,headers=request(path,body,header,"protocol-test")
                        assert status==200,(status,data)
                        assert headers.get("x-harbor-token-count")=="estimated"
                        assert len(Upstream.calls)==before
                        print(path,"passed")
                    except Exception as e: failures.append((path,str(e)))
                assert not failures,failures
            except BaseException:
                log.flush();log.seek(0);print(log.read(),file=sys.stderr)
                raise
            finally:
                app.terminate()
                try: app.wait(timeout=10)
                except subprocess.TimeoutExpired: app.kill();app.wait()
                upstream.shutdown()
