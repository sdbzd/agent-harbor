# Harbor Radar (foundation)

Radar is a server-side control-plane capability. The separate desktop GUI owns presentation, browser-based user interaction and explicit approval. It must not maintain a second copy of Gateway credentials, quota counters, routing policy or model gates.

## Implemented contract

`GET /admin/radar/resources` uses the existing management Bearer authentication, not the inference token. Run the gateway normally and query:

```powershell
$headers = @{ Authorization = "Bearer $env:HARBOR_ADMIN_TOKEN" }
Invoke-RestMethod -Uri 'http://127.0.0.1:9000/admin/radar/resources' -Headers $headers
```

The response has `schema_version: 1`, `source: "bundled_seed"`, `live_sync: false`, and a `resources` array. Each resource exposes its public ID, name, recognized API host suffixes, official portal, documentation, adapter hint, policy status, quota (null until verified), connection status and matching configured channels with key counts. The seed is a list of **candidates**, not a verified inventory of free services.

Connection status:
- `configured_with_key`: at least one matching channel has a non-empty configured key; does not imply working, authorized, enabled or free.
- `configured_without_key`: matching channels exist but no non-empty configured credential was found.
- `not_detected`: no recognized endpoint hostname matches; a custom proxy or unrecognized domain may conceal an existing connection.

The GUI should offer filters for these states, display each channel's enabled flag, link to official portal and documentation, and treat policy `unverified` and null quota as unknown. Never present a candidate as a verified free entitlement. OpenRouter, NVIDIA and Cloudflare are compared against the actual config rather than hard-coded as already connected. A found resource is not automatically enabled.

No API key values, account IDs, proxy URLs or full configured endpoint URLs are returned. All catalog metadata is informational. No third-party endpoint is fetched by this handler, no probe tokens are consumed, no runtime files are changed, and no new dependencies or database are required. The existing gateway works without the GUI.

## Boundaries and incremental plan

- Radar owns public resource metadata, evidence, discovery, deduplication and candidate selection.
- The GUI owns presentation and explicit user approval; launch the system browser for supported official authorization.
- Gateway owns existing credential storage, provider configuration, key and quota state, hot reload, model gates, and authenticated inference. Do not bypass these mechanisms. Adding a key to keys.yaml alone does not create a provider definition.
- Future data sync should use an independently scheduled, bounded task (not network I/O under the runtime read/write lock), versioned snapshots, last-known-good cache, source provenance, size/time limits, strict URL allowlists, and no credentials sent to catalog sources. Catalog data cannot supply an automatically trusted inference endpoint.
- Add policy verification and capability checks as separate stages with explicit authorization and an explicit probe budget. Free-only admission fails closed on unknown price or expired evidence. Account-level quota is not inferred from key count.
- Implement staged provider onboarding only after reviewing the existing provider/keys configuration transaction and reload semantics. Manual approval is required; no account farming, challenge bypass, unauthorized API use or automatic paid enablement.
- Host/deployment resources and Cloudflare Edge adaptation are out of scope for this initial API.

## Verification

Run `cargo test --locked --all-targets` and `cargo check --locked --all-targets`. Included unit tests cover the seed schema, uniqueness, unverified quota state, hostname matching and absence semantics. Also verify that an inference token and unauthenticated remote requests cannot access the endpoint under the configured auth policy, that credentials never appear in the response, and that existing smoke tests still pass. Account-specific provider behavior requires a separate authorized integration test.

This foundation is not live resource synchronization, automated authorization or free-availability verification.
