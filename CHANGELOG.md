# Changelog

## Unreleased

- Require a finish reason for every requested choice before accepting Chat SSE clean EOF without `[DONE]`.
- Relay adaptive Chat as soon as a validated event is available when quality checks are disabled.
- Exercise stream completion, truncation, and SQLite attempt outcomes through both Chat endpoints in CI.

## 0.3.0-rc.1 (2026-11-30)

- Adopted the Agent Harbor public name; retained the legacy crate and executable names.
- Improved streaming framing, cancellation, concurrency reservation, stale key state handling, and state backup recovery.
- Added configuration validation, constrained reload, a diagnostic console shell, offline smoke test, regression tests and Windows/Linux CI.
- Added bilingual documentation, branding and public contribution/security guidelines; excluded private operational history.

Uncompiled candidate; see UPGRADE.md for limitations and remaining release blockers.
