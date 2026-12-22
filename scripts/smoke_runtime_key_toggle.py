"""An operator can stop admission for an active Key without interrupting its stream."""
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
from threading import Event, Lock, Thread
import time

from smoke_runtime_model_toggle import Upstream, ask, attempt, fetch, wait_ready


class KeyUpstream(Upstream):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        key = self.headers.get("Authorization", "").removeprefix("Bearer ")
        assert key in {"credential-alpha", "credential-beta"}, key
        content = request["messages"][-1]["content"]
        with self.server.calls_lock:
            self.server.calls.append((key, content))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def chunk(delta, reason=None):
            payload = {
                "id": "key-smoke", "object": "chat.completion.chunk", "created": 1700000000,
                "model": request["model"],
                "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
            }
            self.wfile.write(("data: " + json.dumps(payload) + "\n\n").encode())
            self.wfile.flush()

        chunk({"role": "assistant", "content": key})
        if content == "hold" and not self.server.release.wait(9):
            return
        chunk({}, "stop")
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


ANSI_SGR = re.compile(r"\x1b\[[0-9;]*m")


def read_log(path):
    # Rust tracing emits UTF-8; GitHub runners can force ANSI even with redirected stdout.
    return ANSI_SGR.sub("", path.read_text(encoding="utf-8"))


def check(binary, legacy=False):
    fingerprints = {
        "credential-alpha": "key-a5033f52d4cb8131",
        "credential-beta": "key-5aea6d266c2b62a5",
    }
    with ThreadingHTTPServer(("127.0.0.1", 0), KeyUpstream) as up, tempfile.TemporaryDirectory(prefix="harbor-key-toggle-") as tmp:
        up.release = Event()
        up.calls = []
        up.calls_lock = Lock()
        Thread(target=up.serve_forever, daemon=True).start()
        root = Path(tmp)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        (root / "config.yaml").write_text(f"""server: {{host: 127.0.0.1, port: {port}}}
keys_file: ''
auth: {{management_token: admin-test, inference_token: client-test, allow_loopback_anonymous: false}}
watcher: {{enabled: false, startup_check: true}}
routing:
  max_key_concurrency: 2
  confirmed_free_models: {{local: [mock-model]}}
  quality_guard: {{enabled: false}}
adaptive_routing: {{enabled: true}}
models:
  mock-model: {{provider: local, model: mock-model}}
providers:
  local:
    type: openai_compatible
    base_url: http://127.0.0.1:{up.server_port}/v1
    keys: [{{value: credential-alpha, tier: free}}, {{value: credential-beta, tier: free}}]
""")
        (root / "state.json").write_text(json.dumps({
            "version": 1, "providers": {}, "provider_gates": {"local": ["mock-model"]}, "updated_at": 0,
        }))
        classic, auto = "/v1/chat/completions", "/auto/v1/chat/completions"

        def read_json(path, **kwargs):
            code, raw = attempt(base, path, auth="admin-test", **kwargs)
            assert code == 200, (code, raw)
            return json.loads(raw)

        def key_info(key, *, poll=False):
            if poll:
                ps = read_json("/admin/status")["providers"]
                keys = next(p["keys"] for p in ps if p["name"] == "local")
                return next(k for k in keys if k["key_id"] == fingerprints[key])
            keys = read_json("/admin/providers/local/keys/status")["keys"]
            return next(k for k in keys if k["fingerprint"] == fingerprints[key])

        def endpoint(key):
            return f"/admin/providers/local/keys/{fingerprints[key]}/disabled"

        def switch(key, disabled):
            out = read_json(endpoint(key), method="PUT", body={"disabled": disabled})
            assert out["ok"] and out["disabled"] is disabled and out["persisted"], out
            return out

        log_path = root / "gateway.log"
        with log_path.open("wb") as logs:
            def start():
                return subprocess.Popen([str(binary)], cwd=root, stdout=logs, stderr=subprocess.STDOUT)

            proc = start()
            try:
                wait_ready(base, proc)
                request = ask("mock-model")
                request["messages"][-1]["content"] = "hold"
                with fetch(base, classic, request) as stream:
                    for line in stream:
                        if b"credential-" in line:
                            break
                    else:
                        raise AssertionError("first stream frame missing")
                    active = up.calls[0][0]
                    other = next(k for k in fingerprints if k != active)
                    if legacy:
                        t = time.monotonic()
                        code, raw = attempt(base, endpoint(active), {"disabled": True}, "admin-test", "PUT")
                        assert code == 503 and b"Runtime update deferred" in raw, (code, raw)
                        print(f"legacy_runtime_update_deferred_ms={(time.monotonic()-t)*1000:.1f}")
                        return
                    assert key_info(active)["in_flight"] == 1
                    assert not key_info(active, poll=True)["operator_disabled"]
                    for token in (None, "client-test"):
                        assert attempt(base, endpoint(active), {"disabled": True}, token, "PUT")[0] == 401
                    assert "error" in read_json(endpoint(active), method="PUT", body={"disabled": "true"})
                    assert not key_info(active)["operator_disabled"]
                    start_time = time.monotonic()
                    ack = switch(active, True)
                    elapsed = time.monotonic() - start_time
                    assert elapsed < 2 and ack["in_flight"] == 1, (elapsed, ack)
                    for poll in (False, True):
                        view = key_info(active, poll=poll)
                        assert view["operator_disabled"] and view["status"] == "disabled" and view["in_flight"] == 1, view
                    for route in (classic, auto):
                        code, raw = attempt(base, route, ask("mock-model"))
                        assert code == 200 and raw.count(b"[DONE]") == 1 and other.encode() in raw, (route, code, raw)
                    assert [key for key, _ in up.calls] == [active, other, other], up.calls
                    up.release.set()
                    assert stream.read().count(b"[DONE]") == 1
                for _ in range(50):
                    view = key_info(active)
                    if view["in_flight"] == 0:
                        break
                    time.sleep(.02)
                assert view["operator_disabled"] and view["in_flight"] == 0, view

                # Two simultaneous updates must not lose independent intent.
                with ThreadPoolExecutor(max_workers=2) as pool:
                    assert all(pool.map(lambda k: switch(k, True)["persisted"], fingerprints))
                disk = json.loads((root / "state.json").read_text())
                assert set(disk["disabled_keys"]["local"]) == set(fingerprints.values())
                proc.terminate()
                proc.wait(timeout=8)
                proc = start()
                wait_ready(base, proc)
                before = list(up.calls)
                for key in fingerprints:
                    assert key_info(key)["operator_disabled"] and key_info(key)["in_flight"] == 0
                for route in (classic, auto):
                    code, raw = attempt(base, route, ask("mock-model"))
                    assert code != 200 and up.calls == before, (route, code, raw, up.calls)
                switch(active, False)
                assert not key_info(active)["operator_disabled"] and key_info(other)["operator_disabled"]
                code, raw = attempt(base, classic, ask("mock-model"))
                assert code == 200 and active.encode() in raw and raw.count(b"[DONE]") == 1
                # Cold startup with both Keys off has no inventory to restore.
                refresh = read_json("/admin/providers/local/refresh", method="POST")
                assert refresh["success"], refresh
                code, raw = attempt(base, auto, ask("auto"))
                assert code == 200 and active.encode() in raw and raw.count(b"[DONE]") == 1
                assert up.calls == before + [(active, "say hello")] * 2, up.calls
                lines = [line for line in read_log(log_path).splitlines()
                         if 'stage="adaptive_candidate_plan"' in line]
                assert lines, "missing virtual Auto candidate audit"
                raw_plan = next(line for line in reversed(lines) if "planned_entries=1 " in line)
                plan = json.JSONDecoder().raw_decode(raw_plan.split(" providers=", 1)[1])[0]
                assert len(plan) == 1, plan
                row = plan[0]
                assert row["provider"] == "local" and row["planned"] == 1 and row["first_in_plan"] == 1, row
                assert row["collected"] >= row["ranked"] >= row["planned"], row
                assert row["score"] == sum(v for k, v in row["breakdown"].items() if k != "penalty") - row["breakdown"]["penalty"], row
                assert all(value not in raw_plan for value in list(fingerprints) + list(fingerprints.values()))
                # Server response must separate live admission from disk durability.
                state = root / "state.json"
                preserved = root / "old-state.json"
                state.rename(preserved)
                state.mkdir()
                out = read_json(endpoint(active), method="PUT", body={"disabled": True})
                assert out["ok"] and out["disabled"] and not out["persisted"], out
                assert key_info(active)["operator_disabled"]
                state.rmdir()
                preserved.rename(state)
                switch(active, True)
                print(f"key_toggle_ms={elapsed*1000:.1f} old_stream_completed=1 sibling_dispatches=2 "
                      "disabled_keys_recovered_after_restart=2 reenabled_dispatches=2 auth_protected=1 "
                      "persistence_failure_reported=1 provider_plan_verified=1")
            except BaseException:
                logs.flush()
                print(log_path.read_text(encoding="utf-8", errors="replace"), file=sys.stderr)
                raise
            finally:
                up.release.set()
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=8)
                up.shutdown()


if __name__ == "__main__":
    check(Path(sys.argv[1]).resolve(strict=True), legacy="--legacy" in sys.argv[2:])
