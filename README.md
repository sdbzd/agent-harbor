<p align="center"><img src="assets/logo.png" alt="Agent Harbor" width="640"></p>

# Agent Harbor

**A lightweight, resilient AI gateway for agent workflows.**

[简体中文](README.zh-CN.md) · [Configuration](CONFIG.md) · [Architecture](ARCHITECTURE.md) · [Upgrade notes](UPGRADE.md)

![Rust](https://img.shields.io/badge/Rust-2024-orange) ![License](https://img.shields.io/badge/license-MIT-blue) ![Status](https://img.shields.io/badge/status-release%20candidate-yellow)

Agent Harbor (formerly Free Agent Gateway) consolidates authorized upstream model APIs and local inference servers behind an OpenAI-compatible endpoint. It is intended for personal and small-team agent deployments. No Docker, Redis, or external database is required; runtime metadata uses embedded SQLite.

## Release status

**0.3.0-rc.1 — source release candidate, not a validated production release.** The candidate contains reliability fixes, but has not been compiled or tested in its preparation environment. Windows and Linux GitHub Actions run a locked build, Rust tests and an offline smoke test. Real upstream integration, agent compatibility, account-level quota accounting and soak testing remain release gates. See [UPGRADE.md](UPGRADE.md).

## Features

- OpenAI-compatible chat, completions, responses, embeddings and model endpoints; native Anthropic Messages entry point. Compatibility depends on the upstream and adapter.
- Provider/key selection, configured rate limits, cooldowns, circuit breakers and model fallback.
- Incremental SSE framing and cancellation handling; no silent concatenation of different responses after stream commitment.
- Authorized usage accounting, explicit model gates, local llama.cpp / Ollama integration, and SQLite telemetry.
- Management and inference credentials, configuration validation, guarded reload and a bundled read-only diagnostic console.

Free provider quotas are finite. Use only authorized credentials and respect account-level and provider limits. A local model can reduce reliance on upstream quotas; this project does not create unlimited cloud tokens or guarantee uninterrupted generation.

## Quick start (Windows, no Docker)

Install a current stable Rust toolchain. Start a local OpenAI-compatible model server (e.g. llama-server on port 8080). From the repository directory:

```powershell
Copy-Item examples/config.local.yaml config.yaml
$env:HARBOR_ADMIN_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$env:HARBOR_INFERENCE_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
cargo build --locked --release
.\target\release\free-agent-gateway.exe --check-config
.\target\release\free-agent-gateway.exe
```

Linux: copy the same example, set both environment variables to independent cryptographically random values, build with `cargo build --locked --release`, and run `./target/release/free-agent-gateway` from the configuration directory.

Open `http://127.0.0.1:9000/console` for the embedded read-only console. Enter the management token; data endpoints require authorization. `/admin` remains an authenticated entry point and supports an external UI via `FAG_ADMIN_UI_PATH`.

Explicitly authorize the local model ID before inference (replace `YOUR_MODEL_ID` with the exact upstream ID):

```powershell
$headers = @{Authorization = "Bearer $env:HARBOR_ADMIN_TOKEN"}
Invoke-RestMethod -Method Put -Uri 'http://127.0.0.1:9000/admin/providers/local/gates' -Headers $headers -ContentType 'application/json' -Body '["YOUR_MODEL_ID"]'
```

Inspect `/admin/models/available` with the management token; enable/discover the intended model if needed. Configure the agent base URL as `http://127.0.0.1:9000/v1` and use the **inference** token as its API key. Do not configure a paid provider unless you intend to authorize paid usage. The executable and crate retain the old name to preserve compatibility.

## Development and validation

```sh
cargo check --locked --all-targets
cargo test --locked --all-targets
cargo build --locked --release
```

Run `python scripts/smoke.py target/release/free-agent-gateway` (append `.exe` on Windows). The smoke test uses temporary files and no real provider account. Do not publish actual credentials, runtime state, logs or databases. For deployment, keep the listener on loopback or use a trusted TLS reverse proxy and explicit tokens.

## Roadmap

Before 0.3.0 stable: verify all build targets, complete shared-account quota reservation and reconciliation, unify stream outcome accounting and request deadlines, validate compatibility with real agent tasks, and run recovery and sustained-load tests. Contributions and reproducible bug reports are welcome.

## Acknowledgments

Agent Harbor grew out of the maintainer's practical need for a small, reliable AI gateway. On November 30, 2026, the fourth anniversary of ChatGPT's public launch, the project entered a new chapter with ChatGPT's assistance in architecture review, reliability improvements, tests, documentation, naming and visual identity.

Special thanks to ChatGPT for its help in shaping Agent Harbor. This acknowledgment describes AI-assisted development, not an OpenAI endorsement or guarantee. The maintainer and contributors remain responsible for reviewing, testing, and releasing the project.

## License

[MIT](LICENSE). Existing copyright and attribution notices are retained.
