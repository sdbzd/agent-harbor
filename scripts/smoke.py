"""Offline runtime smoke test; no real provider account is used."""
import json
import os
import re
import tomllib
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error

exe = Path(sys.argv[1]).resolve()
workspace = Path(__file__).resolve().parents[1]
with (workspace / "Cargo.toml").open("rb") as f:
    package = tomllib.load(f)["package"]
with (workspace / "Cargo.lock").open("rb") as f:
    locked_versions = [p["version"] for p in tomllib.load(f)["package"] if p["name"] == package["name"]]
version = package["version"]
assert locked_versions == [version], (version, locked_versions)
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0))
    port = sock.getsockname()[1]
with tempfile.TemporaryDirectory(prefix='harbor-smoke-') as tmp:
    root = Path(tmp)
    config = root / 'config.yaml'
    config.write_text(f'''server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth:
  management_token: smoke-management
  inference_token: smoke-inference
  allow_loopback_anonymous: false
watcher: {{enabled: false, startup_check: false}}
providers:
  local:
    type: openai_compatible
    enabled: true
    base_url: http://127.0.0.1:1/v1
    keys: [local-only]
''', encoding='utf-8')
    cli_version = subprocess.check_output([str(exe), '--version'], text=True, timeout=15).strip()
    assert re.fullmatch(rf"Agent Harbor {re.escape(version)} \([^)]+\)", cli_version), cli_version
    print(cli_version)
    subprocess.run([str(exe), '--check-config', str(config)], check=True, timeout=15)
    def request(path, token=None, method='GET'):
        headers = {'Authorization': 'Bearer ' + token} if token else {}
        req = urllib.request.Request(f'http://127.0.0.1:{port}{path}', headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=3) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())
    with (root / 'smoke.log').open('w+', encoding='utf-8') as log:
        proc = subprocess.Popen([str(exe)], cwd=root, stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError(f'gateway exited: {proc.returncode}')
                try:
                    if request('/health/live')[0] == 200:
                        break
                except (OSError, urllib.error.URLError):
                    pass
                time.sleep(.2)
            else:
                raise RuntimeError('startup timed out')
            assert request('/health')[0] == 401
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/console', timeout=3) as page:
                assert page.status == 200 and b'Agent Harbor' in page.read()
            assert request('/health', 'smoke-inference')[0] == 401
            assert request('/health', 'smoke-management')[0] == 200
            assert request('/status')[0] == 401
            for surface in ('/health', '/status', '/admin/status'):
                status, document = request(surface, 'smoke-management')
                assert status == 200 and document.get('version') == version, (surface, status, document.get('version'))
            print(f'Version matches Cargo.toml, Cargo.lock, CLI, /health, /status and /admin/status: {version}')
            assert request('/v1/models')[0] == 401
            # A malformed config must be rejected without dropping live auth.
            config.write_text('not: [valid', encoding='utf-8')
            code, body = request('/admin/hot-reload/reload', 'smoke-management', 'POST')
            assert code == 200 and body['success'] is False, body
            assert request('/health', 'smoke-management')[0] == 200
            assert request('/health')[0] == 401
            print('Offline startup/auth/reload smoke checks passed')
        except BaseException:
            log.flush(); log.seek(0); print(log.read(), file=sys.stderr)
            raise
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill(); proc.wait()
