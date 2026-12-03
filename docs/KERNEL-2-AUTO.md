# Kernel 2.0 — Auto-first migration

Baseline: d1095bc1d4c4bf4edc7aee432ef1f1fd505c04c6

First integration increment; no new dependencies or databases. Preserve /v1 exact semantics and /auto model locking, allowlists, billing authorization, candidate grouping, quality guard, stream commitment and quota accounting. Existing AttemptBudget and InFlightGuard remain authoritative.

## Increment 1
- Unknown local quota remains Option::None internally. Diagnostics retain the legacy numeric field with a neutral compatibility value and add quota_headroom_known. Console must use the flag; known does not mean every possible upstream constraint is known.
- Share the existing Beta-Bernoulli estimator, retaining Auto's historical cold-start prior of 1/3. No randomized exploration.
- Apply explicit exact-model provider preferences after scoring, including diagnostic ordering. Hard admission stays authoritative.
- Distinguish actual tool protocol requirements from plain-text mentions. Keep task labels as soft guidance.
- Reuse busy-aware key ordering in Auto candidate collection.

## Remaining gates
1. Audit actual quota scope, attempt vs request vs task attribution, shared-pool errors, and recovery without adding probes.
2. Establish deterministic replay and simulator, including no-data, all-blocked and changing-load cases. Historical traces cannot identify unobserved counterfactuals.
3. Extract common request context and outcome/settlement path; migrate Auto first while preserving stream/non-stream and explicit model scope.
4. Review snapshot freshness, decision budget, candidate re-evaluation, resource opportunity cost and latency prediction. Avoid uncontrolled queue/retry loops.
5. Three separate review passes: algorithm semantics; concurrency/protocol/crash safety; simplification, measured regression, rollback. Run full CI and controlled live tests before merging. No production release in this increment.

## Increment 2 — bounded Auto replanning
- Reuse one task profile per live request; bound non-streaming compression by the same deadline as streaming.
- CandidatePlan is a request-local bounded queue shared by both execution paths. Key-scoped failure promotes an already admitted sibling; transport/shared-pool failure suppresses the same provider/model; quality rejection defers siblings. No new candidates, no new attempts beyond existing budget, no extra upstream probes.
- Temporary absence of Auto candidates is not a 404. Known concrete free models also get a conservative 503; detailed empty-pool attribution remains pending.
- Cache metadata within a single selection pass, reuse a configuration snapshot, isolate current failure signals by deployment, and exclude expired/future/recovered events.
- Add missing pre-commit stream-body failure ledger entries. Preserve stream commitment and quota settlement.
- Mixed-category evidence no longer reaches a persistent route recommendation threshold. Actual per-key route evidence and fully unified outcome accounting remain pending.

## Increment 3 — scoped failure evidence
- Runtime route-learning calls now pass a credential fingerprint into a category-specific deployment record. No raw credential is persisted; legacy global snapshot keys remain readable. Deployment evidence does not produce a global model-disable recommendation; the operator's gate remains authoritative.
- Auto authentication failure excludes that credential across models for the current request and updates KeyHub via the existing persistent failure path. Transport failure defers siblings instead of suppressing the entire model; shared-pool failure remains scoped to the known provider/model, not a guessed cross-model pool.
- Only key-attributable failures use the existing key cooldown helper; generic outages and quota/auth failures no longer create negative task capability observations. Context-window evidence is retained pending finer capability attribution.
- Quota accounting is deliberately unchanged: account_id is not sufficient proof that different credentials share a quota. Confirmed shared-pool topology and atomic cross-key reservation require separate evidence and migration design; unknown quota scope remains unknown.

## Increment 4 — time-aware runtime learning
- Reuse the existing seven-day model usage estimate as a long-term reference; blend (do not sum) with a bounded, exponentially decayed recent Auto outcome estimate (30-minute half-life; maximum effective influence 80%). Runtime learning is intentionally ephemeral and has a hard model-count cap.
- Learn one primary task bucket per eligible attempt; task fit is relative to that model's observed usable-output rate, not a semantic correctness score or Agent task completion. Transport, credential and quota failures do not teach task quality.
- Separate streaming/non-streaming and prompt-size buckets for successful end-to-end latency. First-usable latency is the stream commitment/buffer point, not upstream TTFT; effective tokens/sec includes all elapsed time and may use locally estimated tokens. Unknown values stay null; require at least three effective samples before scoring latency.
- Fix Auto streaming persistence to record full completion time instead of precommit latency. No new DB tables, extra SQL queries or background workers.
- Add Chinese task hints and avoid treating the Hermes agent name alone as a coding requirement. Historical task classification and runtime estimates are not benchmarks; compare actual results and hot-path cost before release.

## Increment 5 — request-aware quota and bounded recovery
- KeyHub exports a local quota snapshot with independent RPM/RPD/TPM/TPD remaining values. Pending token reservations and recovered uncertain holds count against token capacity. Unknown limits remain None.
- Auto converts each known window to request-equivalent slots using the same reservation estimate as dispatch, takes the minimum, and filters known zero capacity before candidate truncation. Atomic reservation remains authoritative. A modest expiry bonus applies only to matching documented fixed-window reset evidence, never overrides rate limits.
- The legacy /v1 capacity ordering is retained for compatibility; Auto replaces the old cross-window capacity score. Forecasting demand, shared-account topology and rare-model reservation require further evidence and are not implemented.
- Both Auto paths share one bounded recovery recheck: at most one previously admitted but undispatched candidate may be reconsidered after a known local cooldown of 1–2s, only after immediate alternatives and with at least 3s remaining budget. No retry of a dispatched attempt, no active probing, no wait on unknown recovery, no reset of the shared attempt budget. Operator scope, gate, exclusions and cost checks are revalidated before dispatch. No claim of upstream availability at cooldown expiry.
- Diagnostic response adds local known request slots, estimated reservation tokens and supported daily reset seconds. Initially empty candidate pools still return the existing error; broader queue policy and full request accounting remain later increments.

## Increments 6–8 — settlement, deterministic replay, diagnostic compatibility
- Share successful Auto outcome accounting between stream and nonstream, keeping task buckets separate from the ordinary general row. Both stream routes use one idempotent partial-consumption settlement method. Ordinary stream success records actual end-to-end duration. Auto ledger uses dispatch ID for actual attempts and negative candidate ordinal for undispatched reservation failures; fallback means a later dispatched attempt, not existence of a remaining candidate.
- The replay test harness uses actual CandidatePlan transitions and synthetic outcomes, comparing static candidate order with adaptive recovery under a fixed attempt cap. This is a deterministic regression baseline, not real historical counterfactual data. Live shadow execution and production trace replay are not enabled.
- The existing admin resolve diagnostic endpoint recognizes configured Auto aliases (or explicit mode=auto), calls the same Auto scoring implementation on a synthetic short request, and distinguishes this sample from actual request decisions. Diagnostic previews do not advance round-robin counters or random selection. The configured learning window is honored (bounded 1–30 days).
- Full ordinary/Auto execution merger, precommit uncertain-token reconciliation, historical trace completeness and production benchmark validation are remaining review items. Do not merge until CI and final review.

## Increment 9 — review corrections (release remains gated)

1. Algorithm review: enforce enabled Agent/group and paired provider/model membership in selection, scoring, re-admission and scoped catalog. Missing/disabled referenced groups fail closed instead of expanding to global. Compatibility choice: an enabled group with providers but no model patterns allows those providers' released models; an explicit pattern list restricts both exact and Auto requests. Free-model cost gates remain unchanged. Known insufficient context excludes even a short request. Reduce correlated deployment penalties to a small bounded maximum.
2. Engineering review: restore KeyHub fallback reporting when the model-specific cooldown helper returns None; ignore client disconnects for health/learning; settle a precommit complete reported usage pair once, otherwise retain the original conservative uncertain reservation without adding estimated consumption a second time. Remaining: exact reconciliation of incomplete usage after upstream abort, complete shared execution lifecycle and confirmed cross-key quota topology.
3. Simplification/performance review: diagnostic preview reads cloned key state and does not reset live recovery/rotation; no new deps, schema, probes or tasks. Synthetic replay is not proof of production performance. Run Windows/Linux full CI and Console CI; controlled joint run, historical replay/shadow and performance regression are still release blockers, not completed work.

## Release gate — expanded integration coverage
- The previous reviewed gateway and Console commits both passed their complete CI workflows.
- Add HTTP-level coverage of global, provider, group and agent Auto scopes, explicit model locking, configured task alias, disabled/missing groups, and no upstream dispatch on rejected scope, for both stream and nonstream.
- Check the actual admin Auto diagnostic and request-trace payload consumed by Console; diagnostics must not dispatch upstream or expose the credential. This is API-contract verification, not a desktop UI end-to-end test.
- Add a 16-worker synchronized contention test with durable daily token cap, one allowed reservation, exactly-once accounting and pending release. Existing process crash recovery and locked journal tests remain mandatory.
- Release remains gated on the expanded CI; production performance, long-run observation, complete ordinary/Auto lifecycle consolidation, genuine historical replay and rollback across an actual deployed data directory are not proven by these tests.
