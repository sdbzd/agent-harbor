# Harbor Core real-time routing Preview
Opt in on an isolated test instance with `HARBOR_REALTIME_PREVIEW=1` before startup. Omit it and restart to return to the current selector. This flag is for Core Auto, not Console and not Standard. The Preview is free-only even when the legacy selector permits paid candidates.

Candidate admission stays behind current config, release gates, model capability checks, Key/provider cooldown, and projected token/request limits. The ordering prefers fewer current leases, then prefers not to use a confirmed last slot, followed by configured priority and existing Key configuration order inside a provider for identical ties. Explicit model provider/group preferences remain in force. The atomic KeyHub reservation and circuit checks still decide whether any proposed dispatch is allowed.

No EWMA, TTFT, historical score, active probes, or autonomous model changes enter this ordering. Existing score-shaped compatibility fields contain zero in this mode; zero is not a model quality judgment. Historic scoring remains available in legacy mode and measurements remain useful for validation. This batch does not implement bounded queueing, mid-stream migration, or provider-capacity prediction.

Validate on matching Windows and Linux commits with isolated fake Keys: exact dispatch count, release/concurrency, do not use paid or exhausted candidates, cooldown recovery, active-stream isolation, then compare completed multi-agent tasks. Do not infer production capacity from a loopback gateway.
