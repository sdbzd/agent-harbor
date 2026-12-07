"""Use only isolated local fixtures and the just-built executable; no real credentials."""
import os
import subprocess
import sys
from pathlib import Path
base=Path(__file__).resolve().parents[2]
exe=Path(sys.argv[1]).resolve(strict=True)
wanted={"PATH","PATHEXT","SYSTEMROOT","SYSTEMDRIVE","WINDIR","TEMP","TMP"}
child_env={k:v for k,v in os.environ.items() if k.upper() in wanted}
child_env.update(NO_PROXY="127.0.0.1",PYTHONUTF8="1")
statuses=[]
for label, fixture, opts, deadline in (
    ("protocol and admission", base/"smoke_stream.py", (), 185),
    ("stateless tools", base/"smoke_responses_stateless.py", (), 185),
    ("450 clean rounds", base/"soak_mock_stream.py", ("--rounds", "450", "--no-truncation", "--trace-deadlines"), 590),
    ("450 mixed rounds", base/"soak_mock_stream.py", ("--rounds", "450", "--trace-deadlines"), 590),
):
    print(f"::group::{label}",flush=True)
    try:
        p=subprocess.run([sys.executable,str(fixture),str(exe),*opts],env=child_env,timeout=deadline)
        statuses.append(p.returncode)
    except subprocess.TimeoutExpired:
        print("fixture exceeded deadline; not a pass",flush=True)
        statuses.append(124)
    finally:
        print("::endgroup::",flush=True)
print("Scoped Auto windows fixture exit codes:",statuses,flush=True)
raise SystemExit(0 if statuses==[0,0,0,0] else 1)
