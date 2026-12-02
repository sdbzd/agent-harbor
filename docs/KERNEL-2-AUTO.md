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
