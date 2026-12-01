# Agent Harbor — 0.3.0-rc.1 upgrade notes

2026-11-30. Based on the uploaded v0.2.0 source archive, not a rewrite. No additional crate, Docker, Redis or external database dependency introduced. This is an uncompiled source candidate: it is NOT a production release or a promise of unlimited upstream quotas.

## Changed in this candidate

- Ordinary and adaptive Chat streaming share incremental SSE framing; handles CR/LF/CRLF, split UTF-8, multiple events per HTTP chunk, multi-line data. Role-only and heartbeat events do not by themselves commit an upstream. Invalid JSON, explicit upstream error, missing terminal marker, oversized event/preamble, malformed assembled tool arguments are failures. Tool tracking uses choice+call index.
- Ordinary stream success accounting is moved after terminal validation. Terminal markers are held until final processing. No fake `[DONE]` on relay failure. Adaptive success accounting still needs unification (see below).
- Downstream cancellation, bounded downstream buffer and send timeout; gateway opening/request deadline for ordinary and adaptive Chat. Native Ollama NDJSON buffering and Anthropic missing message_stop error handling.
- Main routing and adaptive/generic dispatch reserve request and in-flight slot together under the key pool lock; RAII guard held through stream lifetime. Legacy relaxed reserve delegates to strict reserve. Ordinary fallback no longer selects rate-limited candidates through the relaxed path. Old success cannot re-enable Disabled/RateLimited/Cooldown keys. In-flight cancellation releases the slot, not possibly billed requests.
- Explicitly configured auth tokens are required even on loopback. For a local proxy, configure management and inference tokens and set allow_loopback_anonymous=false.
- State saves serialized within one process, unique temporary files, fsync before rename; backup rotation only from parseable primary; valid backup recovery; if both corrupt startup fails instead of resetting state. Backup may contain stale counters; reconcile with upstream before restoring traffic. This is not a transactional multi-process quota ledger or a full power-loss durability guarantee.
- Named fallback chain with no permitted models returns ModelNotFound rather than panicking. Saturating token sums avoid overflow.
- Added regression tests and Windows/Ubuntu GitHub Actions plus PowerShell validation. Cargo.lock retained with the local package version updated to 0.3.0-rc.1.

## Validate locally (Windows, no Docker)

Install stable Rust, then from extracted repository run:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\validate.ps1
```

Or `cargo check --locked --all-targets`, `cargo test --locked --all-targets`, `cargo build --release --locked`. Only after these pass, test with a copy of existing config, keys, state and database on a separate port. Do not replace the running binary directly. The archive does not include real keys, live config or a compiled binary. Preserve secrets externally, restrict filesystem permissions and do not commit runtime files. The original docs and features are preserved; historical docs describe prior behavior and may be stale.

## Compatibility decisions and limitations

The common chat stream adapter accepts explicit OpenAI `[DONE]` or a clean EOF after recognized finish reasons for all observed choices and complete tool arguments. It does not synthesize success after a transport error or partial frame. Provider-specific overrides are available under `routing.stream_end_policies`:

```yaml
routing:
  stream_end_policies:
    verified-eof-only-provider: clean_eof_text
    strict-provider: strict_done
```

The default is `finish_or_done`. Use `clean_eof_text` only for a provider verified to end with clean EOF, and only where text completeness risk is acceptable: a clean close without terminal evidence cannot prove that generation completed. The exception is disabled for tool/function calls, structured response formats and multi-choice requests; it also rejects tool deltas, reasoning-only responses, partial frames and transport errors. The policy does not change provider quotas. Native Anthropic and Ollama completion remains governed by their adapters. SSE normalization preserves JSON content but not original event formatting. Native Ollama adapter still does not fully translate tools and usage. Inference success after stream commitment cannot be repaired by concatenating a new model output; agent checkpoint/retry is needed. Backup recovery does not infer recent upstream consumption. Existing tests and CI have not been executed here because the build environment has no Cargo/Rust compiler. No actual provider accounts were called, and no real OpenClaw/Hermes compatibility results are claimed.

## Release blockers before calling this production-ready

| Priority | Remaining work | Release gate |
|---|---|---|
| P0 | Shared account/org/provider quota ledger and atomic token reservation (RPM/RPD/TPM/TPD); distinguish estimated/reported/unknown, cancellation, persistence, reset. | Concurrent same-account credentials cannot exceed shared configured pool; crash recovery reconciles uncertain consumption. |
| P0 | Unified request/attempt context across all endpoint and fallback layers; hard attempt cap and deadline; unique gateway request ID; scope-aware errors and versioned state. | Fault-injection 401/403/429/5xx, timeout, cancellation, stale response, circuit half-open. No repeated candidate or stale success restoring new failure. |
| P0 | Complete adaptive final-outcome accounting, failed/cancelled partial token accounting; bounded quality/text buffers; native adapter coverage. | Stream success only after valid finish; partial consumption tracked; slow client/heartbeat tests; long-running memory tests. |
| P1 | Atomic hot reload runtime snapshot, SQLite writer isolation, persisted reservation journal, durable state recovery on Windows. | Invalid config keeps last good revision; disk full/DB lock/process termination tests. |
| P1 | Capability-aware fallback (tool calls, JSON schema, multimodal, context), Responses streaming compatibility, Anthropic/Ollama tests. | Real OpenClaw/Hermes task replay, no unsupported model substitution. |
| P1 | Policy and credential hygiene, secret redaction review, account-level quota rules, safe free-only policy, model pricing verification. | No secret leakage; no unintended paid model or limit bypass. |
| P2 | Optimize authorized usage after correctness: reset-aware scheduling, queue fairness, local llama.cpp fallback, limited health checks, metrics and dashboard. | Benchmark task success, P95 first event, quota utilization, 429 rate, fallback cost, sustained soak test. |

## Benchmark references

Use LiteLLM and Bifrost as mature behavior references, not runtime dependencies. Rust projects cocoonstack/gateway and aisix.rs document staged dispatch, quota, fallback, observability and config validation. Match the useful reliability characteristics, not their entire feature surface. Links: https://github.com/BerriAI/litellm ; https://github.com/maximhq/bifrost ; https://github.com/cocoonstack/gateway ; https://github.com/VDHewei/aisix.rs .

All quotas are service-provider governed. Optimize legitimate allowance, use distinct authorized quota pools, and backstop with a permitted local model; do not assume extra credentials create additional entitlement or circumvent shared limits.
