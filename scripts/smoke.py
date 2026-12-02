"""Offline runtime smoke test; no real provider account is used."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error

exe = Path(sys.argv[1]).resolve()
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
    subprocess.run([str(exe), '--version'], check=True, timeout=15)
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
            # A heartbeat is public; the lightweight status still requires management auth.
            assert request('/admin/status?include_key_waste=false')[0] == 401
            code, light = request('/admin/status?include_key_waste=false', 'smoke-management')
            assert code == 200 and light['key_waste_stats_included'] is False, light
            assert light['key_waste_stats_7d'] is None
            assert light['telemetry']['background_enabled'] is True, light
            assert light['telemetry']['failed'] == light['telemetry']['dropped'] == 0
            assert isinstance(light['providers'], list) and isinstance(light['uptime_seconds'], int)
            code, full = request('/admin/status', 'smoke-management')
            assert code == 200 and full['key_waste_stats_included'] is True, full
            assert isinstance(full['key_waste_stats_7d'], dict)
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
