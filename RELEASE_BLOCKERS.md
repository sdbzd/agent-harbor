# Agent Harbor — stable release gates

Status snapshot: 2026-12-01. Target: v0.3.0 stable. Current package: 0.3.0-rc.1. A source change is not a closed release gate until its relevant regression tests pass.

## Verified baseline

- Source import and streaming-memory patch: [547142ae](https://github.com/sdbzd/agent-harbor/commit/547142ae9c408b0b91b748370b60ccc4d45e7c6e).
- [CI 46589354774](https://github.com/sdbzd/agent-harbor/actions/runs/46589354774): Windows and Ubuntu both passed locked check, tests, release build, offline runtime smoke and artifact upload. This proves the baseline only, not every provider or release gate.
- [CI 46589776846](https://github.com/sdbzd/agent-harbor/actions/runs/46589776846): both platforms passed locked check and tests for deferred adaptive stream success; remaining jobs were still running at the time of this snapshot.
- [CI 46590221077](https://github.com/sdbzd/agent-harbor/actions/runs/46590221077): adaptive pre-commit time budget, generated request ID reuse, non-stream success usage. Both platforms passed.
- [CI 46590389940](https://github.com/sdbzd/agent-harbor/actions/runs/46590389940): quality rejection consumption and ordinary stream error consumption. Both platforms passed.

## Quota architecture decision

Keys are manually configured by the operator. A key is the default local scheduling, health and accounting unit, with operator-configured RPM/RPD/TPM/TPD and reset settings. An independent quota pack is assumed only when the provider actually grants an independent entitlement. Multiple credentials sharing an upstream limit must not multiply that entitlement: the operator must respect the shared cap (for example, use one credential per shared entitlement or configure conservative allocations); known shared limits must be honored. If needed, a small explicit shared-cap guard may be added later without building an account or organization management subsystem. Unknown limits are not proof of unlimited or free usage. Preserve the existing provider-specific account_id connection field; do not reinterpret it as a quota identity. Prioritize atomic per-key token reservations, settlement and recovery over new account abstractions.

## Release blockers

| ID | State | Implementation and acceptance gate |
|---|---|---|
| P0-01 | Open | Key-centric quota accounting and atomic token reservation, reusing existing KeyConfig/KeyPool. Test concurrent reservations against each configured entitlement, reset boundaries, reported/estimated/unknown usage, cancellation, and restart recovery. Honor known shared upstream limits; do not infer independent entitlement from key count. Full account/org management is out of scope. |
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

## Quota and compression observability (2026-12-01)

RTK is integrated into ordinary and adaptive routes, with SQLite-backed aggregate
compression statistics (characters, not exact tokens). The built-in read-only
console displays per-key RPM/RPD/TPM/TPD, limit source and next-retry countdown.
Missing or ambiguous limits remain unknown. These are fixed-window counters,
not a true sliding 60-second throughput measurement or guaranteed upstream
reset. Live provider compatibility, exact tokenizer estimates, streaming
header capture and reliable TTFT/output token/s validation remain open.

Schema-only state.db and provider-rules.db are committed under db/templates.
Generation from runtime migrations passed [CI 46598442879](https://github.com/sdbzd/agent-harbor/actions/runs/46598442879).
The new read-only verification of the checked-in binaries against current
migrations and artifact packaging are pending CI. Live databases and sidecars
remain excluded from Git; the templates must not be opened as live state.

### Quota evidence hardening

The generic HTTP header parser accepts only explicitly named units/windows.
Ambiguous headers require a verified provider-specific mapping. A 429 or
Retry-After alone never establishes RPM/RPD. Old runtime_429 caps are discarded
on restore while counters remain intact. The console distinguishes local
eligibility from a subsequent successful response. Regression tests added;
full validation pending on the new revision. Existing legacy response-header
caps and provider-specific quota scope reconciliation remain to be reviewed.

### Log-driven routing improvements

Ordinary chat uses read-only candidate screening and scoped half-open permits
for actual dispatches. Network/timeout/shared/server failures skip sibling
keys for that provider+model within the current candidate traversal, not a
permanent provider ban. Stream open and first usable event share a 30-second
candidate budget. Pre-commit upstream errors permit model fallback; builder
errors do not. New INFO logs include attempt_start, stream_commit, attempt_end,
and relay_end, with key fingerprints, timings, outcome and observed usage.
Relay outcome means the event was queued, not acknowledged by the client.
CI and real workload replay are required. Adaptive admission, global
cross-model deadlines, stale outcome epochs and model-concurrency semantics
remain separate release gates.

Additional diagnostics: an attempt_ledger INFO event is independent of SQLite,
and adaptive stream breaker identifiers use the same provider/model/fingerprint
format as ordinary routing. Explicit model concurrency errors are treated as
model/deployment capacity signals instead of whole-key quota exhaustion;
unknown limit_source values alone are not evidence of a shared cap. The exact
upstream scope and Retry-After handling still need live validation. Existing
local legacy breaker snapshots may contain historical credential-bearing
identifiers: do not upload unredacted state files or old raw logs.

### Remaining reliability work update

Request-wide Chat dispatch budgets, adaptive probe permits, stale-success
epoch checks and explicit shared-capacity retry delays have been implemented.
RTK has opt-in bounded RAM caching and a global process cap. CI and real
workload replay remain required. Token reservation, precise generation
throughput, cancellation accounting, and non-chat endpoint budgets remain
open; do not declare stable until these are validated.

Initial in-process token admission now checks known TPM/TPD against settled
and in-flight estimated tokens, together with request count and concurrency.
The new leases release on Drop. This is not a durable quota ledger or
exactly-once cancellation/crash settlement; cross-process reconciliation,
provider-specific scope, non-chat admission, and accurate tokenizer usage
remain open. CI and live replay are required.

### Committed stream cancellation accounting

The ordinary and adaptive committed stream paths now carry an armed Drop guard
created before the returned generator is polled. It records observed partial
tokens in local key counters and a stream_dropped attempt event if abandoned,
without penalizing key or provider health. Explicit completion/error settlement
disarms the guard. Reported usage is preferred over character estimates; the
log explicitly marks billing incomplete. This does not account for unseen
upstream tokens, pre-commit cancellation, process crash or exact window
attribution. The guard uses the existing synchronous attempt ledger; SQLite
writer isolation remains a gate. Legacy single-colon breaker identifiers are
not restored or logged. Old files still require local sanitization.

### State reconciliation and generic endpoint budget

Current operator disable takes priority over persisted availability, and removed
configuration limits no longer reappear from the snapshot. UTC daily usage
sync is monotonic within the current local window and resets windows together;
non-UTC reset configurations reject the UTC snapshot. Configured cap provenance
is preserved consistently across request and token axes. Generic OpenAI JSON
requests now use the same deadline/dispatch budget and settle reported tokens
into the key pool. Unknown endpoint-specific token estimates remain unknown.
Tests added; CI and real provider validation pending. Explicit local caps and
upstream caps still require separate enforcement when they differ; durable
reservation recovery and full hot-reload atomicity remain open.

### SQLite consistency and bounded telemetry contention

Daily/hourly/lifetime usage writes and attempt/deployment writes now use atomic
transactions. Local admission rejection, gateway deadline and cancellation are
trace-only, not deployment failure evidence. Success cannot clear an active
SQLite deployment cooldown, and a shorter subsequent cooldown cannot shorten
it. Request telemetry lock acquisition is bounded at 100 ms and SQLite busy
wait at 250 ms per operation. Failed telemetry writes are logged; this is not a
durable asynchronous writer queue and does not guarantee a whole-request latency
bound. Periodic state save and explicit admin save run on blocking workers.
No schema change; database templates remain valid. Fault-injection tests cover
rollback and lock contention. Full crash-safe reservation recovery, all other
synchronous metadata paths, and actual multi-hour workload tests remain open.

### Durable local quota checkpoints (initial implementation)

The existing state.db now contains a schema-only quota_checkpoints table.
A dedicated SQLite connection with FULL synchronous mode persists guarded
admission before dispatch and updates current window counters during settlement
and lease release. Checkpoints carry only provider, key fingerprint, window
IDs, counters and pending estimate. On restart, unexpired pending estimates
become separate conservative holds (not billed tokens), and repeated restores
do not add them again. Known-cap admission fails if a required checkpoint
cannot be written; unknown-cap admission may continue with error logs.
Opening the required quota journal at startup fails explicitly on storage
errors. A corrupt individual checkpoint blocks known-cap admission in its
pool until restart. The template generation workflow must refresh state.db
before release CI can pass schema comparison.

This is not an exact provider billing ledger: actual upstream consumption can
exceed the reservation, partial settlement may race a crash, legacy callers
without a guard lack exact estimates, external use and reset-scope changes
need reconciliation, and concurrent gateway processes sharing a DB are not
supported. Normal cancellation remains based on observed usage; unobserved
tokens cannot be recovered exactly. Full crash-process integration tests,
multi-process exclusion and async writer isolation remain release gates.

### Independent configured and upstream caps

All four quota axes now carry separate configured, official API and explicitly
named response-header limits. The legacy limit field is the effective minimum.
Fresh official data supersedes older header evidence on the same axis; header
observations tighten conservatively. Missing and ambiguous values do not create
caps; zero-valued generic upstream limits remain untrusted. Configuration reload
and restart preserve the independent evidence, not the previous configured cap.
Legacy single-source inferred limits require a fresh observation. The admin API
exposes both sources and the effective cap. This assumes aligned scope/window;
shared upstream pools and header expiration remain separate validation gates.
No SQLite schema change. Regression tests added; CI pending.

### Single-instance protection and actual process termination test

The executable holds an OS-exclusive sidecar lock for its state database
before opening the quota journal. A second process using the same canonical
path fails at startup. The sidecar remains in place; the operating system
releases its lock at exit or forced termination. This protects normal local
filesystem use, not hard-link aliases, network filesystems or unrelated tools
writing directly to the DB. The regression test spawns the test executable,
waits for a real guarded durable admission, verifies second-lock refusal,
force-terminates the child, then reopens and verifies uncertain quota recovery.
The read-only console displays separate configured/official/header constraints
and recovered uncertain token holds. CI pending.


### P0 runtime revision and quota settlement

HTTP requests and background probes read one runtime revision. Reload prepares
all replacement adapters and takes an exclusive runtime lease before updating
provider adapters, Key pools and live configuration. Already committed stream
relays keep a read lease through completion or cancellation. A writer that
cannot drain active work in five seconds leaves the running configuration in
place. File polling retries deferred revisions. Disk format and quota tables
are unchanged.

Active Chat probes now use the official gateway provider adapter, model release
and cost checks, free keys, and token admission. Embeddings reserve estimated
text tokens or the supplied token-ID count. A dispatched attempt interrupted
before token settlement retains a separate uncertain quota hold for its original
window. The journal persists that hold and releases the in-flight slot together.
Existing reported or estimated consumption is used when available. Exact
provider charges, provider-specific shared scopes and real Agent replay still
require evidence from the deployed channels.
