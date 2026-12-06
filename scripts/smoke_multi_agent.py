"""Live Gateway concurrency tests with loopback upstreams and bounded waits."""
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import contextlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Condition, Event, Thread
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

delta = b'data: {"choices":[{"index":0,"delta":{"content":"backup response"}}]}\n\n'
end = b'data: {"choices":[{"index":0,"finish_reason":"stop","delta":{}}]}\n\ndata: [DONE]\n\n'

def case(exe, cap, same_pool_model=False, second_pool=False, rpm_limit=100, adaptive=False, burst=False):
    hits, requests = [], []
    active = Counter()
    peaks = Counter()
    combined_peak = 0
    rendezvous = Barrier(2, timeout=4)
    accepted = Condition()
    release = Event()
    agents = ("reviewer-a","reviewer-b","reviewer-c","reviewer-d") if burst else ("reviewer-a","reviewer-b")
    target_overlap=len(agents) if (cap>=2 and rpm_limit>1) or second_pool else 1

    class Mock(BaseHTTPRequestHandler):
        def log_message(self, *_): pass
        def do_GET(self):
            kind=self.path.split("/")[1]
            models = {"primary":["primary-model"], "backup":["backup-model","other-backup-model"],
                      "alternate":["alternate-model"]}[kind]
            data=json.dumps({"object":"list","data":[{"id":x,"object":"model"} for x in models]}).encode()
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        def do_POST(self):
            nonlocal combined_peak
            req=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            kind=self.path.split("/")[1]
            agent=req["messages"][-1]["content"]
            with accepted:
                hits.append((agent,kind,req["model"]))
                if kind!="primary":
                    active[kind]+=1
                    peaks[kind]=max(peaks[kind],active[kind])
                    combined_peak=max(combined_peak,sum(active.values()))
                accepted.notify_all()
            if kind=="primary":
                if agent in ("reviewer-a","reviewer-b"): rendezvous.wait()
                data=b'{"error":{"message":"fixture upstream temporarily unavailable","type":"service_unavailable"}}'
                self.send_response(503)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            try:
                self.send_response(200)
                self.send_header("Content-Type","text/event-stream")
                self.end_headers()
                self.wfile.write(delta.replace(b"backup response", ("response-for-"+agent).encode())); self.wfile.flush()
                if agent.startswith("reviewer-") and not release.wait(6):
                    raise RuntimeError("fixture did not release stream")
                self.wfile.write(end)
            finally:
                with accepted:
                    active[kind]-=1
                    accepted.notify_all()

    with ThreadingHTTPServer(("127.0.0.1",0),Mock) as mock,TemporaryDirectory(prefix="harbor-shared-model-") as tmp:
        Thread(target=mock.serve_forever,daemon=True).start()
        with socket.socket() as s: s.bind(("127.0.0.1",0)); port=s.getsockname()[1]
        root=Path(tmp)
        chain = [{"provider":"backup","model":"backup-model"}]
        if same_pool_model: chain.append({"provider":"backup","model":"other-backup-model"})
        if second_pool: chain.append({"provider":"alternate","model":"alternate-model"})
        b_group="alternate" if second_pool else "shared"
        (root/"config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}, request_timeout: 7}}
keys_file: ''
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: {cap}
  quality_guard: {{enabled: false}}
  confirmed_free_models:
    primary: [primary-model]
    backup: [backup-model, other-backup-model]
    alternate: [alternate-model]
adaptive_routing:
  enabled: true
  auto_models:
    coding-auto: {{task: coding}}
  routing_groups:
    shared: {{enabled: true, providers: [backup], models: [backup-model]}}
    alternate: {{enabled: true, providers: [alternate], models: [alternate-model]}}
  agent_profiles:
    reviewer-a: {{enabled: true, provider_groups: [shared]}}
    reviewer-b: {{enabled: true, provider_groups: [{b_group}]}}
    reviewer-c: {{enabled: true, provider_groups: [shared]}}
    reviewer-d: {{enabled: true, provider_groups: [{b_group}]}}
model_fallbacks:
  primary-model: {json.dumps(chain)}
models:
  primary-model: {{provider: primary, model: primary-model}}
  backup-model: {{provider: backup, model: backup-model}}
  other-backup-model: {{provider: backup, model: other-backup-model}}
  alternate-model: {{provider: alternate, model: alternate-model}}
providers:
  primary:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{mock.server_port}/primary/v1
    health_check_model: primary-model
    keys: [{{value: mock-primary-a, tier: free}}, {{value: mock-primary-b, tier: free}}]
  backup:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:{mock.server_port}/backup/v1
    health_check_model: backup-model
    keys: [{{value: mock-backup-a, tier: free, rpm_limit: {rpm_limit}}}]
  alternate:
    type: openai_compatible
    enabled: {str(second_pool).lower()}
    base_url: http://127.0.0.1:{mock.server_port}/alternate/v1
    health_check_model: alternate-model
    keys: [{{value: mock-alternate-a, tier: free, rpm_limit: 100}}]
""")
        (root/"state.json").write_text(json.dumps({"version":1,"updated_at":0,"providers":{},
            "provider_gates":{"primary":["primary-model"],"backup":["backup-model","other-backup-model"],"alternate":["alternate-model"]}}))
        def client(name, path=None):
            profile = name if name.startswith("reviewer-") else "reviewer-a"
            path = path or (f"/agents/{profile}/v1/chat/completions" if adaptive else "/v1/chat/completions")
            req=Request(f"http://127.0.0.1:{port}"+path,
                data=json.dumps({"model":("auto" if adaptive else "primary-model"),"stream":True,"messages":[{"role":"user","content":name}]}).encode(),
                headers={"Content-Type":"application/json","X-Agent-Name":name})
            try:
                with urlopen(req,timeout=9) as r:
                    data=r.read()
                    result=(name,r.status,b"[DONE]" in data and ("response-for-"+name).encode() in data
                            and all(("response-for-"+other).encode() not in data for other in agents if other!=name))
            except HTTPError as e:
                result=(name,e.code,json.loads(e.read())["error"]["code"])
            with accepted:
                requests.append(result); accepted.notify_all()
            return result
        with (root/"gateway.log").open("w+", encoding="utf-8") as log:
            proc=subprocess.Popen([str(exe)],cwd=root,stdout=log,stderr=subprocess.STDOUT,
                env={**{k:os.environ[k] for k in ("PATH","SystemRoot","WINDIR","TEMP","TMP") if k in os.environ},
                     "RUST_LOG":"info","NO_PROXY":"127.0.0.1"})
            try:
                for _ in range(100):
                    try:
                        with urlopen(f"http://127.0.0.1:{port}/health/live",timeout=1) as res:
                            if res.status==200:break
                    except (OSError,URLError):time.sleep(.05)
                else: raise RuntimeError("fixture gateway did not become ready")
                with ThreadPoolExecutor(max_workers=len(agents)) as executor:
                    fs=[executor.submit(client,name) for name in agents]
                    try:
                        with accepted:
                            if target_overlap>1:
                                assert accepted.wait_for(lambda:combined_peak==target_overlap,3.0), (hits,requests)
                            else:
                                assert accepted.wait_for(lambda:sum(active.values())==1 and len(requests)==1,3.0),(hits,requests)
                            observed_at_barrier=(dict(peaks),combined_peak,list(requests))
                    finally:release.set()
                    results=[f.result(timeout=5) for f in fs]
                wait_end=time.monotonic()+2
                while sum(active.values()) and time.monotonic()<wait_end:
                    time.sleep(.005)
                assert not sum(active.values()),active
                summary=dict(adaptive=adaptive,burst=burst,cap=cap,rpm_limit=rpm_limit,same_pool_model=same_pool_model,second_pool=second_pool,hits=hits[:],
                             results=results,peak=dict(peaks),combined_peak=combined_peak,while_busy=observed_at_barrier[2])
                print(json.dumps(summary),flush=True)
                assert Counter(a for a,k,_ in hits if k=="primary")==({} if adaptive else {"reviewer-a":1,"reviewer-b":1}),summary
                assert all(v<=cap for v in peaks.values()),summary
                assert all(len([1 for a,k,_ in hits if a==r[0] and k!="primary"])==(1 if r[1]==200 else 0) for r in results),summary
                assert sorted((status for _,status,_ in results))==([200]*target_overlap+[503]*(len(agents)-target_overlap)),summary
                assert all(flag is True if status==200 else flag in ("no_keys","all_providers_failed") for _,status,flag in results),summary
                if adaptive and second_pool:
                    expected_providers = {("reviewer-a","backup"),("reviewer-b","alternate")}
                    if burst: expected_providers.update({("reviewer-c","backup"),("reviewer-d","alternate")})
                    assert {(a,k) for a,k,_ in hits}==expected_providers,summary
                expected=Counter(kind for _,kind,_ in hits if kind!="primary")
                with contextlib.closing(sqlite3.connect(root/"state.db")) as db:
                    journals={provider:json.loads(raw) for provider,raw in db.execute("SELECT provider, checkpoint_json FROM quota_checkpoints WHERE provider IN ('backup','alternate')")}
                    assert all(journals[provider]["rpd"]==count and journals[provider]["pending"]==0 for provider,count in expected.items()),journals
                if rpm_limit>1:
                    follow=client("follow-up")
                    assert follow==("follow-up",200,True),follow
                log.flush();log.seek(0);report=log.read()
                assert "reviewer-a" in report and "reviewer-b" in report,report
            except BaseException:
                log.flush();log.seek(0);print(log.read(),file=sys.stderr);raise
            finally:
                release.set()
                proc.terminate()
                try:proc.wait(4)
                except subprocess.TimeoutExpired:proc.kill();proc.wait(4)
                mock.shutdown()
def run(exe):
    for options in ((1, False, False), (1, True, False), (1, False, True),
                    (2, False, False), (2, False, False, 1)):
        case(exe, *options)
    for options in ((1, False, False), (1, False, True), (2, False, False),
                    (2, False, False, 1)):
        case(exe, *options, adaptive=True)
    case(exe, 2, False, True, adaptive=True, burst=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())
