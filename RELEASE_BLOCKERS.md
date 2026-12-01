# Agent Harbor — stable release gates

Status snapshot: 2026-12-01. Target: v0.3.0 stable. Current package: 0.3.0-rc.1. A source change is not a closed release gate until its relevant regression tests pass.

## Verified baseline

- Source import and streaming-memory patch: [547142ae](https://github.com/sdbzd/agent-harbor/commit/547142ae9c408b0b91b748370b60ccc4d45e7c6e).
- [CI 46589354774](https://github.com/sdbzd/agent-harbor/actions/runs/46589354774): Windows and Ubuntu both passed locked check, tests, release build, offline runtime smoke and artifact upload. This proves the baseline only, not every provider or release gate.
- [CI 46589776846](https://github.com/sdbzd/agent-harbor/actions/runs/46589776846): both platforms passed locked check and tests for deferred adaptive stream success; remaining jobs were still running at the time of this snapshot.
- [CI 46590221077](https://github.com/sdbzd/agent-harbor/actions/runs/46590221077): adaptive pre-commit time budget, generated request ID reuse, non-stream success usage. Validation in progress.
- [CI 46590389940](https://github.com/sdbzd/agent-harbor/actions/runs/46590389940): quality rejection consumption and ordinary stream error consumption. Validation in progress.

## Release blockers

| ID | State | Implementation and acceptance gate |
|---|---|---|
| P0-01 | Open | Account/org/provider/model shared quota ledger and atomic token reservation. Test simultaneous credentials sharing a quota, resets, conservative handling of unknown consumption, and restart recovery. |
| P0-02 | Partial | Adaptive candidate work now has a configured pre-commit time limit. Generated request IDs are reused across ordinary fallback chains. Still need a common hard attempt budget across all endpoint layers, unique attempt IDs, scope-aware errors, and versioned key state. |
| P0-03 | Partial | Stream memory bounding passed baseline CI. Deferred adaptive success, quality rejection accounting and ordinary error-path consumption have been changed. Still need targeted fault injection, exactly-once accounting including generator drop/cancellation, adapter coverage, reported versus estimated token handling and multi-hour tests. |
| P1-01 | Open | Atomic runtime configuration snapshot, SQLite writer isolation, reservation journal, database lock/disk-full/process-exit recovery on Windows and Linux. |
| P1-02 | Open | Capability-safe fallback, Responses protocol, Anthropic/Ollama compatibility, real authorized OpenClaw/Hermes task replay. |
| P1-03 | Open | Credential hygiene, provider/account limit policy, verified pricing and strict free-only routing. No service-limit bypass or quota circumvention. |
| P2-01 | Deferred | Optimize fairness, queue latency, reset-aware selection and local fallback only after correctness gates pass. |

## Release procedure

1. Keep the RC designation while blockers remain.
2. Require CI success on the exact release commit; do not reuse a green result from an older revision.
3. Add targeted regression tests for each blocker and retain failure logs; do not lower assertions to obtain green CI.
4. Validate real authorized upstream and agent integrations and sustained load, then review secret handling and dependencies.
5. Only then publish a stable tag and checksummed binaries.

No real upstream credentials are required for public CI. Free quotas remain finite; local inference is an optional permitted fallback.
