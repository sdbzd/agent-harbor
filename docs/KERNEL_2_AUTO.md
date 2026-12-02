# Kernel 2.0 — phase 1 (Auto first)

Baseline: d1095bc1d4c4bf4edc7aee432ef1f1fd505c04c6. Do not merge before CI and regression review.

## Landed in this change
- Share the Bayesian reliability estimator; preserve the conservative Auto cold-start prior.
- Apply exact-model provider/group preference after scoring, identically in execution and diagnostics; resolve overlapping patterns deterministically.
- Include existing in-flight load signal in Auto key candidate ordering.
- Use a neutral numerical ranking prior for entirely unknown quotas. This is not actual measured headroom; additive quota_has_known_limit metadata identifies when at least one local limit is known. Complete quota provenance, scope and Console rendering remain follow-up work.

- Reuse a single task profile across Auto dispatch and selection; enforce the existing deadline during non-stream context compression as in streaming.
- Add regression cases for unknown quota evidence and model preference patterns.

## Next, independent workstreams
1. Perception: explicit quota scope/source/freshness, no fabricated diagnostic percentages; preserve journal/reservation invariants.
2. Evaluation: decayed attempt-level observations, request outcome and task outcome kept separate; shadow comparison before enabling new policies.
3. Auto decision: dynamic re-evaluation with existing AttemptBudget, no policy widening; retain exact model lock, per-provider/model candidate limit, group and release gates.
4. Execution: share dispatch/settlement and pre-commit recovery for stream/non-stream while retaining protocol-specific adapters.
5. Validation: fixed-seed replay, synthetic upstream fault injection, CI, real logs. No extra production service or dependency.

## Review gates
- Algorithm: unknown is not unlimited; scoring cannot bypass authorization; a single success does not imply 100% reliability.
- Engineering: no new DB query or lock in this patch; preserve quota accounting and stream semantics.
- Necessity: no extra dependency or service; existing public diagnostics contract remains compatible until evidence migration.

These are preliminary source reviews, not executed test results. The larger kernel migration remains open.
