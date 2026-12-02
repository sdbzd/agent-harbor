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
