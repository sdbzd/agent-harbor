"""Test local mock cancellation only. Temporary directory, bounded waits, no account."""
import contextlib
import http.client, json, os, pathlib, socket, sqlite3, subprocess, sys, tempfile, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

B={"model":"auto:cancel-test","stream":True,"messages":[{"role":"user","content":"cancel-test"}]}
delta=b'data: {"choices":[{"index":0,"delta":{"content":"mock marker"}}]}\n\n'
finish=b'data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}}\n\ndata: [DONE]\n\n'
def case(exe, mode, route):
    payload=dict(B,model="auto" if route else B["model"])
    hits=[]; hang=threading.Event(); upstream_end=threading.Event(); endings=[]
    class Mock(BaseHTTPRequestHandler):
        protocol_version="HTTP/1.1"
        def log_message(self,*args): pass
        def do_GET(self):
            raw=b'{"object":"list","data":[{"id":"mock-model","object":"model"}]}'
            self.send_response(200);self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(raw)));self.end_headers();self.wfile.write(raw)
        def do_POST(self):
            req=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            tag=req["messages"][-1]["content"];hits.append(tag)
            self.send_response(200);self.send_header("Content-Type","text/event-stream")
            self.send_header("Transfer-Encoding","chunked");self.end_headers()
            def chunk(data):
                self.wfile.write(("%x\r\n"%len(data)).encode()+data+b"\r\n");self.wfile.flush()
            if tag=="cancel-test":
                if mode=="after": chunk(delta)
                self.connection.settimeout(4)
                hang.set()
                try:
                    endings.append("peer_closed" if self.connection.recv(1)==b"" else "unexpected_data")
                except TimeoutError: endings.append("timeout")
                finally:
                    upstream_end.set()
                    self.close_connection=True
            else:
                chunk(delta+finish);self.wfile.write(b"0\r\n\r\n");self.wfile.flush()
    with ThreadingHTTPServer(("127.0.0.1",0), Mock) as mock, tempfile.TemporaryDirectory() as temp:
        threading.Thread(target=mock.serve_forever,daemon=True).start()
        with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
        p=pathlib.Path(temp)
        (p/"config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 7}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: 1
  quality_guard: {{enabled: false}}
  confirmed_free_models:
    mock: [mock-model]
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
    base_url: http://127.0.0.1:{mock.server_port}/v1
    health_check_model: mock-model
    keys: [{{value: mock-loopback-only, tier: free, rpm_limit: 100}}]
""")
        (p/"state.json").write_text(json.dumps({"version":1,"providers":{},"provider_gates":{"mock":["mock-model"]},"fallback_chains":{"cancel-test":["mock-model"]},"updated_at":0}))
        def exchange(path, msg=None):
            c=http.client.HTTPConnection("127.0.0.1",port,timeout=5)
            try:
                c.request("GET" if msg is None else "POST",path,
                    None if msg is None else json.dumps(dict(payload,messages=[{"role":"user","content":msg}])),
                    {"Content-Type":"application/json"})
                r=c.getresponse()
                return r.status,r.read()
            finally:c.close()
        path=f"{route}/v1/chat/completions"
        with (p/"gateway.log").open("w+") as log:
            proc=subprocess.Popen([str(exe)],cwd=p,stdout=log,stderr=subprocess.STDOUT,
                env={**{k:os.environ[k] for k in ("PATH","SystemRoot","WINDIR","TEMP","TMP") if k in os.environ},
                     "RUST_LOG":"info","NO_PROXY":"127.0.0.1"})
            try:
                for _ in range(100):
                    try:
                        if exchange("/health/live")[0]==200:break
                    except (OSError,http.client.HTTPException):time.sleep(.05)
                else:raise RuntimeError("readiness")
                raw=json.dumps(payload).encode()
                conn=socket.create_connection(("127.0.0.1",port),3)
                with conn:
                    conn.sendall(f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {len(raw)}\r\n\r\n".encode()+raw)
                    assert hang.wait(2)
                    if mode=="after":
                        received=b""
                        while b"mock marker" not in received:
                            buf=conn.recv(4096)
                            assert buf
                            received+=buf
                        assert b" 200 " in received and b"[DONE]" not in received
                    busy,busy_body=exchange(path,"while-occupied")
                    assert hits==["cancel-test"], hits
                    assert busy in (429, 503), (busy,busy_body)
                    busy_code=json.loads(busy_body)["error"]["code"]
                    t=time.monotonic()
                    conn.shutdown(socket.SHUT_RDWR)
                quick=upstream_end.wait(2.0)
                status,final=exchange(path,"after-cancel")
                elapsed=round((time.monotonic()-t)*1000,1)
                eventually=upstream_end.wait(5)
                deadline=time.monotonic()+5
                while True:
                    with contextlib.closing(sqlite3.connect(p/"state.db")) as db:
                        checkpoints=[json.loads(row[0]) for row in db.execute("SELECT checkpoint_json FROM quota_checkpoints WHERE provider='mock'")]
                        attempts=db.execute("SELECT success,error_category FROM request_attempts WHERE attempt_index>0 ORDER BY rowid").fetchall()
                    if sum(s for s,_ in attempts)==1 and (mode=="before" or (0,"stream_dropped") in attempts):
                        break
                    assert time.monotonic()<deadline,attempts
                    time.sleep(.05)
                assert len(checkpoints)==1,checkpoints
                quota={k:checkpoints[0][k] for k in ("rpd","day_prompt","day_completion","pending","day_hold")}
                result=dict(route=(route or "/"),quota=quota,mode=mode,busy=busy,busy_code=busy_code,upstream_closed_under_2s=quick,
                    followup=status,followup_done=b"[DONE]" in final,followup_ms=elapsed,
                    observed_upstream=hits,upstream_end=endings,ledger=attempts,eventually=eventually)
                print(json.dumps(result),flush=True)
                assert eventually and endings==["peer_closed"] and quick,result
                assert status==200 and b"[DONE]" in final and hits==["cancel-test","after-cancel"],result
                assert quota["rpd"]==2 and quota["pending"]==0,result
                assert (quota["day_hold"]==0 if mode=="after" else quota["day_hold"]>0),result
                assert sum(s for s,_ in attempts)==1,result
                if mode=="after":
                    assert attempts.count((0,"stream_dropped"))==1,result
            except BaseException:
                log.flush();log.seek(0);print(log.read(),file=sys.stderr);raise
            finally:
                proc.terminate()
                try:proc.wait(5)
                except subprocess.TimeoutExpired:proc.kill();proc.wait(5)
                mock.shutdown()
def run(exe):
    for route in ("", "/auto"):
        for mode in ("before", "after"):
            case(exe, mode, route)

if __name__ == "__main__":
    run(pathlib.Path(sys.argv[1]).resolve())
