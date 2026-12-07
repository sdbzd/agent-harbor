"""Live Gateway concurrency tests with loopback upstreams and bounded waits."""
from concurrent.futures import ThreadPoolExecutor, wait
from collections import Counter, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import argparse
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

def case(exe, cap, same_pool_model=False, second_pool=False, rpm_limit=100, adaptive=False, burst=False, rounds=120, inject=True, trace_deadlines=False):
    hits, requests = [], []
    assert adaptive and second_pool and cap==2 and burst
    # A deterministic partial stream every fifth batch, one agent only.
    def truncated(name):
        agent, sep, seq = name.partition(":")
        return inject and agent == "reviewer-c" and bool(sep) and int(seq) % 5 == 0
    active = Counter()
    peaks = Counter()
    combined_peak = 0
    rendezvous = Barrier(2, timeout=4)
    accepted = Condition()
    release = Event()
    agents = ("reviewer-a","reviewer-b","reviewer-c","reviewer-d") if burst else ("reviewer-a","reviewer-b")
    phases=deque(maxlen=128)

    def stage(name, phase):
        if trace_deadlines:
            with accepted:
                phases.append((name, phase, time.monotonic_ns()))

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
            stage(agent, "mock_received")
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
                stage(agent, "mock_first_flushed")
                if agent.startswith("reviewer-"):
                    if agent.startswith("reviewer-a:"): time.sleep(.86)
                    else: time.sleep(.10)
                stage(agent, "mock_hold_elapsed")
                if not truncated(agent): self.wfile.write(end)
                stage(agent, "mock_body_written")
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
    keys: [{{value: mock-alternate-a, tier: free, rpm_limit: {rpm_limit}}}]
""")
        (root/"state.json").write_text(json.dumps({"version":1,"updated_at":0,"providers":{},
            "provider_gates":{"primary":["primary-model"],"backup":["backup-model","other-backup-model"],"alternate":["alternate-model"]}}))
        def client(name, path=None):
            profile = name.split(":",1)[0] if name.startswith("reviewer-") else "reviewer-a"
            path = path or (f"/agents/{profile}/v1/chat/completions" if adaptive else "/v1/chat/completions")
            req=Request(f"http://127.0.0.1:{port}"+path,
                data=json.dumps({"model":("auto" if adaptive else "primary-model"),"stream":True,"messages":[{"role":"user","content":name}]}).encode(),
                headers={"Content-Type":"application/json","X-Agent-Name":name})
            try:
                with urlopen(req,timeout=9) as r:
                    stage(name, "client_headers")
                    data=r.read()
                    stage(name, "client_body_read")
                    own=("response-for-"+name).encode() in data
                    isolated=all(("response-for-"+other).encode() not in data for other in agents if other!=profile)
                    done=data.count(b"[DONE]")
                    errored=b'"code":"stream_error"' in data or b'"type":"stream_error"' in data
                    result=(name,r.status,own and isolated and ((done==0 and errored) if truncated(name) else (done==1 and not errored)))
            except HTTPError as e:
                result=(name,e.code,json.loads(e.read())["error"]["code"])
            with accepted:
                requests.append(result); accepted.notify_all()
            return result
        with (root/"gateway.log").open("w+", encoding="utf-8", errors="replace") as log:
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
                def resources():
                    # /proc resource assertions apply only to Linux. The same
                    # runtime and accounting assertions still apply on Windows.
                    if sys.platform != "linux":
                        return {}
                    stat=Path(f"/proc/{proc.pid}/status").read_text()
                    val={k: int(v.split()[0]) for line in stat.splitlines() if ":" in line for k,v in [line.split(":",1)] if k in ("VmRSS","Threads")}
                    val["FD"]=len(list(Path(f"/proc/{proc.pid}/fd").iterdir()))
                    return val
                def checkpoint():
                    with contextlib.closing(sqlite3.connect(root/"state.db")) as db:
                        return {p:json.loads(raw) for p,raw in db.execute("SELECT provider, checkpoint_json FROM quota_checkpoints WHERE provider IN ('backup','alternate')")}
                samples=[]
                t0=time.monotonic()
                with ThreadPoolExecutor(max_workers=len(agents)) as executor:
                    for n in range(1,rounds+1):
                        t=time.monotonic()
                        futures=[executor.submit(client,f"{a}:{n:03d}") for a in agents]
                        try:
                            results=[f.result(timeout=4) for f in futures]
                        except TimeoutError:
                            detected=time.monotonic_ns()
                            if trace_deadlines:
                                # Collect late diagnostics, but still fail the original strict deadline.
                                wait(futures,timeout=6)
                                origin=int(t*1_000_000_000)
                                names={f"{a}:{n:03d}" for a in agents}
                                with accepted:
                                    phase_ms=[(a,p,round((stamp-origin)/1_000_000,3))
                                              for a,p,stamp in phases if a in names]
                                print(json.dumps(dict(round=n, deadline="client_future",
                                                      detected_ms=round((detected-origin)/1_000_000,3),
                                                      phases_ms=phase_ms)),flush=True)
                            raise
                        if any(status != 200 for _,status,_ in results):
                            try:
                                quota=checkpoint()
                            except sqlite3.Error as e:
                                quota={"checkpoint_error": str(e)}
                            print(json.dumps(dict(round=n, failed=results, quota=quota, received=hits[-12:], active=dict(active))),flush=True)
                        assert sorted(results)==sorted((f"{a}:{n:03d}",200,True) for a in agents),results
                        assert {a for a,k,_ in hits[-4:]}=={f"{a}:{n:03d}" for a in agents},hits[-5:]
                        assert all(k==("backup" if a.split(":")[0] in ("reviewer-a","reviewer-c") else "alternate") for a,k,_ in hits[-4:]),hits[-4:]
                        if n == rounds or n in (5,20,60,120,180,240,300,360,420):
                            q=checkpoint()
                            assert all(v["pending"]==0 and v["rpd"]==n*2 for v in q.values()) and len(q)==2,q
                            samples.append(dict(round=n,**resources(),booked={k:v["rpd"] for k,v in q.items()}))
                            print(json.dumps(samples[-1]),flush=True)
                        time.sleep(max(0,1.05-(time.monotonic()-t)))
                idle_before=resources()
                time.sleep(8)
                idle_after=resources()
                elapsed=round(time.monotonic()-t0,2)
                assert combined_peak==4 and peaks=={"backup":2,"alternate":2},(combined_peak,peaks)
                assert len(hits)==rounds*4 and len({a for a,_,_ in hits})==rounds*4
                if sys.platform == "linux":
                    assert samples[-1]["FD"]<=samples[0]["FD"]+2 and idle_after["FD"]<=samples[0]["FD"]+2,(samples,idle_before,idle_after)
                    assert samples[-1]["Threads"]<=samples[0]["Threads"]+2,samples
                assert client("follow-up")==("follow-up",200,True)
                failing=sum(truncated(a) for a,_,_ in hits)
                assert failing==(rounds//5 if inject else 0),(failing,rounds)
                print(json.dumps(dict(rounds=rounds,seconds=elapsed,peak=combined_peak,exact_dispatches=rounds*4,normal=rounds*4-failing,truncated=failing,idle=idle_after,followup=True)),flush=True)
            except BaseException:
                log.flush()
                log.seek(0)
                for line in deque(log, maxlen=220):
                    print(line.rstrip(), file=sys.stderr)
                raise
            finally:
                release.set()
                proc.terminate()
                try:proc.wait(4)
                except subprocess.TimeoutExpired:proc.kill();proc.wait(4)
                mock.shutdown()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Isolated four-Agent mock SSE continuity and accounting check")
    parser.add_argument("executable", type=Path)
    parser.add_argument("--rounds", type=int, default=120, choices=(20, 120, 450))
    parser.add_argument("--no-truncation", action="store_true")
    parser.add_argument("--trace-deadlines", action="store_true")
    args = parser.parse_args()
    case(args.executable.resolve(), 2, second_pool=True, adaptive=True, burst=True,
         rpm_limit=500, rounds=args.rounds, inject=not args.no_truncation, trace_deadlines=args.trace_deadlines)
