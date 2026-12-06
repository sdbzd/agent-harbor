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
for fixture,opts in (
    (base/"smoke_stream.py",()),
    (base/"smoke_responses_stateless.py",()),
    (base/"soak_mock_stream.py",("--rounds","120")),
):
    print(f"::group::{fixture.name}",flush=True)
    try:
        p=subprocess.run([sys.executable,str(fixture),str(exe),*opts],env=child_env,timeout=185)
        statuses.append(p.returncode)
    except subprocess.TimeoutExpired:
        print("fixture exceeded deadline; not a pass",flush=True)
        statuses.append(124)
    finally:
        print("::endgroup::",flush=True)
print("Scoped Auto windows fixture exit codes:",statuses,flush=True)
raise SystemExit(0 if statuses==[0,0,0] else 1)
