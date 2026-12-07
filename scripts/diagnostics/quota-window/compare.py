"""Run independent bounded loopback processes; retain both results on failure."""
import os
from pathlib import Path
import subprocess
import json
import re
import sys

def summarize_intervals(log):
    # Single process and single monotonic clock per arm. Do not join by wall clock
    # or console order; overlapping sampled intervals are not proof of causality.
    fields = ("op", "outcome", "requested_us", "timeout_us", "acquired_us",
              "guard_end_sample_us", "held_us", "sqlite_code", "retried")
    events = []
    for line in log.splitlines():
        if "quota journal operation" not in line:
            continue
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        data={}
        for k in fields:
            m=re.search(r"\b"+k+r'="?([A-Za-z_0-9-]+)',line)
            if m:
                x=m.group(1)
                data[k]=int(x) if x.lstrip("-").isdigit() else x
        events.append(data)
    holders=[e for e in events if "acquired_us" in e and "guard_end_sample_us" in e]
    for e in events:
        if e.get("outcome")!="journal_mutex_timeout" or not {"requested_us","timeout_us"}<=e.keys():
            continue
        overlaps=[]
        for h in holders:
            n=min(e["timeout_us"],h["guard_end_sample_us"])-max(e["requested_us"],h["acquired_us"])
            if n>0:
                overlaps.append(dict(op=h.get("op"),outcome=h.get("outcome"),
                    sqlite_code=h.get("sqlite_code"), overlap_us=n,held_us=h.get("held_us")))
        print("sampled_timeout_interval " + json.dumps(dict(timeout=e,intersections=overlaps)),flush=True)

exe = Path(sys.argv[1]).resolve(strict=True)
fixture = Path(__file__).with_name("soak_fixture.py")
load_kind = sys.argv[2] if len(sys.argv)>2 else "clean"
assert load_kind in ("clean","mixed")
rounds = int(sys.argv[3]) if len(sys.argv)>3 else 120
assert rounds in (20,120,450)
deadline = 590 if rounds==450 else 175
stream_args = ["--no-truncation"] if load_kind == "clean" else []
status = []
for mode in ("off", "on"):
    print(f"::group::Windows {load_kind} four-profile comparison, diagnostic {mode}",flush=True)
    try:
        p = subprocess.run([sys.executable, str(fixture), str(exe), "--rounds", str(rounds),
            *stream_args], env={**os.environ,"HARBOR_WINDOW_DIAGNOSTICS":mode},
            capture_output=True, timeout=deadline, encoding="utf-8",errors="replace")
        print(p.stdout[-120_000:],end="")
        print(p.stderr[-180_000:],end="")
        status.append(p.returncode)
        if mode=="on":
            summarize_intervals(p.stdout+"\n"+p.stderr)
    except subprocess.TimeoutExpired:
        print("comparison driver timed out; no successful result recorded for this arm")
        status.append(124)
    finally:
        print("::endgroup::",flush=True)
print(f"diagnostics off / on exit codes: {status}",flush=True)
raise SystemExit(0 if status==[0,0] else 1)
