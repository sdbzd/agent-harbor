# Configuration Reference

## Key-level model capability and cost safety

`type` selects a protocol adapter. Use `openai_compatible` for services that
implement the OpenAI `/models` and `/chat/completions` APIs, regardless of
vendor. `github_models` and `nvidia` remain accepted as legacy aliases.

Keys should explicitly declare their cost tier:

```yaml
providers:
  example:
    type: openai_compatible
    base_url: "https://example.com/v1"
    keys:
      - value: "${EXAMPLE_FREE_KEY}"
        tier: free
      - value: "${EXAMPLE_PAID_KEY}"
        tier: paid
```

Valid tiers are `free`, `paid`, and `unknown`. Legacy string keys are parsed as
`unknown`. Only `free` keys are eligible for automatic chat routing; paid and
unknown keys are never selected automatically.

The gateway calls `/models` separately for every key because keys under the same
provider may expose different models. Normal fallback prefers the exact same
model ID on another available free key. If no usable exact-model candidate
exists, the router can choose a concrete automatic fallback model from the
discovered free inventory while respecting disabled models and filtering
non-chat/aggregate routes.

Both the top-level `models` alias map and provider `health_check_model` are
optional. `health_check_model` is accepted for compatibility but is not used for
routing or health decisions.

## File Location

Default: `config.yaml` in the same directory as the binary.

## Environment Variables

Configuration supports `${VAR_NAME}` expansion. The gateway reads environment variables at startup and substitutes them in the YAML.

Example:

```yaml
providers:
  github:
    keys:
      - "${GITHUB_TOKEN_1}"    # → reads GITHUB_TOKEN_1 from env
```

## Full Configuration

### server

```yaml
server:
  host: "127.0.0.1"          # Bind address
  port: 9000                  # Bind port
  log_level: "info"          # error | warn | info | debug
  request_timeout: 120        # Request timeout in seconds
  sse_keepalive: 15           # SSE keep-alive interval in seconds
  max_request_body_bytes: 4194304 # Maximum HTTP request body size
  max_concurrent_requests: 64 # Maximum in-flight HTTP requests
```

### logging

Console logging is always enabled. File logging is enabled by default, rolls
daily, and is cleaned up automatically by age and total size.

```yaml
logging:
  file_enabled: true
  directory: "logs"
  file_prefix: "gateway.log"
  retention_days: 14
  max_total_mb: 256
```

Set `file_enabled: false` if a supervisor already captures stdout/stderr and
handles rotation externally.

### routing

```yaml
routing:
  strategy: "least_failed"   # round_robin | random | least_failed | priority
  fail_threshold: 3          # Consecutive failures before cooldown
  cooldown_seconds: 600      # Key cooldown duration in seconds (default: 10 min)
  auto_discover: true         # Auto-discover models from providers
```

| Strategy | Description |
|----------|-------------|
| `round_robin` | Cycle through keys/providers in order |
| `random` | Random selection |
| `least_failed` | Prefer the key/provider with fewest failures (recommended) |
| `priority` | Use the first available key/provider |

### fallback

Provider fallback chain order. When a provider fails, the gateway tries the next in the list.

```yaml
fallback:
  - "github"      # Try GitHub Models first
  - "nvidia"      # Then NVIDIA NIM
  - "opencode"    # Then OpenCode
  - "ollama"      # Finally Ollama (local, always available)
```

**Important**: Ollama should always be the last in the fallback chain since it runs locally and is the ultimate fallback.

When the requested model has no currently usable free-key candidate, the router
can also choose a concrete automatic fallback model from the discovered free
inventory. This respects disabled models and key availability, skips
non-chat-style models such as embeddings/guards/audio/image models, and avoids
OpenRouter aggregate routes such as `openrouter/free` and `openrouter/auto`.
Manual model blocks therefore remain the source of truth; automatic fallback
only chooses from the models that are still visible and available.

For stronger automatic selection, enable `adaptive_routing` and call
`/auto/v1/chat/completions`. The adaptive route scores provider/model/key
candidates for each request and, for non-streaming chat, continues to the next
scored candidate if the selected upstream fails before a usable response.

### agents

Agent-aware routing. Each agent can have a default model that's automatically selected when the agent sends requests.

```yaml
agents:
  hermes:
    default_model: "coding"         # → github / openai/gpt-4.1-mini
  openclaw:
    default_model: "chat"            # → nvidia / meta/llama-3.1-70b-instruct
  zeroclaw:
    default_model: "chat"
  document:
    default_model: "local"           # → ollama / qwen2.5:7b
  coding_agent:
    default_model: "coding"
  mcp_agent:
    default_model: "chat"
```

Usage: Set `X-Agent-Name: hermes` header in the request.

### models

Model alias definitions. These map friendly names to actual `provider/model` combinations.

```yaml
models:
  coding:
    provider: "github"
    model: "openai/gpt-4.1-mini"
  chat:
    provider: "nvidia"
    model: "meta/llama-3.1-70b-instruct"
  local:
    provider: "ollama"
    model: "qwen2.5:7b"
  reasoning:
    provider: "github"
    model: "openai/o3-mini"
  embedding:
    provider: "nvidia"
    model: "nvidia/nv-embedqa-e5-v5"
```

Clients can then use `"model": "coding"` instead of `"model": "openai/gpt-4.1-mini"`.

### providers

Individual provider configurations.

#### github

```yaml
providers:
  github:
    type: "github_models"                              # Provider type
    enabled: true                                        # Can disable without removing config
    base_url: "https://models.github.ai/inference"       # API endpoint
    keys:                                               # Multiple keys for rotation
      - value: "${GITHUB_TOKEN_1}"
        tier: free
        rpm_limit: 15
        rpd_limit: 150
      - value: "${GITHUB_TOKEN_2}"
        tier: free
        rpm_limit: 15
        rpd_limit: 150
      - value: "${GITHUB_TOKEN_3}"
        tier: free
        rpm_limit: 15
        rpd_limit: 150
    health_check_model: "openai/gpt-4.1-mini"            # Model used for health checks
    timeout_seconds: 30                                  # Request timeout
```

GitHub Models requires a GitHub PAT with `models:read` permission. Free API
usage is rate-limited by model category. As a conservative default, low-tier
models can start at `15 RPM / 150 RPD` per token; high-tier and special models
can be lower, so keep automatic 429 learning enabled.

#### nvidia

```yaml
  nvidia:
    type: "nvidia"
    enabled: true
    base_url: "https://integrate.api.nvidia.com/v1"
    keys:
      - "${NVIDIA_API_KEY_1}"
      - "${NVIDIA_API_KEY_2}"
    health_check_model: "meta/llama-3.1-70b-instruct"
    timeout_seconds: 30
```

#### openai_compatible

For any service implementing the OpenAI API:

```yaml
  opencode:
    type: "openai_compatible"
    enabled: true
    base_url: "https://opencode.ai/zen/v1"
    keys:
      - "${OPENCODE_API_KEY}"
    health_check_model: "gpt-4o-mini"
    timeout_seconds: 30
```

#### huggingface

Hugging Face Inference Providers can use the OpenAI-compatible router. Use a
token with Inference Providers permission enabled. The gateway supports multiple
HF tokens with the same rotation, cooldown, RPM/RPD, and probing logic as other
remote providers.

```yaml
  huggingface:
    type: "huggingface"
    enabled: true
    base_url: "https://router.huggingface.co/v1"
    keys:
      - value: "${HF_TOKEN_1}"
        tier: free
        rpm_limit: 10
      - value: "${HF_TOKEN_2}"
        tier: free
        rpm_limit: 10
    health_check_model: ""
    timeout_seconds: 30
```

Hugging Face free usage is credit-based rather than a guaranteed unlimited free
RPM tier, so keep `enabled: false` until tokens are configured and keep watcher
refresh low-frequency. HF router model IDs and routing suffixes such as
`:fastest`, `:cheapest`, and `:preferred` are passed through as normal model
names.

#### gemini

Google Gemini can use the OpenAI-compatible Gemini API. Multiple keys are
supported with the same per-key rotation, RPM/RPD limits, cooldown, and probing
logic as other remote providers.

Keep the provider disabled until `GEMINI_API_KEY_*` environment variables are
set. Gemini free quota can be project/account scoped, so use the limits shown in
AI Studio as the source of truth and keep the configured RPM/RPD conservative.
The gateway will still learn from runtime 429 responses and retry hints.

```yaml
  gemini:
    type: "gemini"
    enabled: true
    base_url: "https://generativelanguage.googleapis.com/v1beta/openai"
    keys:
      - value: "${GEMINI_API_KEY_1}"
        tier: free
        rpm_limit: 12
      - value: "${GEMINI_API_KEY_2}"
        tier: free
        rpm_limit: 12
    health_check_model: "gemini-3.5-flash"
    timeout_seconds: 60
```

Useful aliases:

```yaml
models:
  gemini_chat:
    provider: "gemini"
    model: "gemini-3.5-flash"
  gemini_fast:
    provider: "gemini"
    model: "gemini-2.5-flash-lite"
```

`Refresh Models` will replace the guesswork with the concrete model inventory
available to your key. The router also accepts Gemini models discovered from
Google-style `models/gemini-*` names and normalizes them to OpenAI-compatible
model IDs.

#### cloudflare

Cloudflare Workers AI tokens are account-scoped. When multiple tokens belong to
different users/accounts, configure `account_id` per key; the provider-level
`base_url` should normally be the account-neutral Cloudflare API root.

```yaml
  cloudflare:
    type: "cloudflare"
    enabled: true
    base_url: "https://api.cloudflare.com/client/v4"
    keys:
      - value: "${CLOUDFLARE_KEY_1}"
        tier: free
        account_id: "${CLOUDFLARE_ACCOUNT_ID_1}"
      - value: "${CLOUDFLARE_KEY_2}"
        tier: free
        account_id: "${CLOUDFLARE_ACCOUNT_ID_2}"
    health_check_model: "@cf/meta/llama-3.2-3b-instruct"
    timeout_seconds: 30
```

The gateway builds `/accounts/{id}` per request based on the key being used, so
keys from different Cloudflare users remain isolated. Legacy account-specific
base URLs such as `/client/v4/accounts/{id}/ai/v1` are still accepted.

#### ollama

Local Ollama instance (no real API keys needed):

```yaml
  ollama:
    type: "ollama"
    enabled: true
    base_url: "http://localhost:11434"    # Default Ollama port
    keys:
      - "ollama"                          # Placeholder, Ollama doesn't use auth
    health_check_model: "qwen2.5:7b"
    timeout_seconds: 120                  # Longer timeout for local inference
    priority: 100                         # Low priority (fallback)
```

### watcher

Background health check configuration:

```yaml
watcher:
  enabled: true                  # Enable/disable health checks
  startup_check: false           # Run model discovery immediately on startup
  interval_seconds: 7200         # Average background refresh interval
  min_interval_seconds: 7200     # Minimum interval after jitter; keep >= 2h for free quotas
  jitter_percent: 0.5            # Randomize each interval by +/- this fraction
  check_timeout_seconds: 10      # Timeout per individual check
```

Background refresh uses provider model-list endpoints. It does not generate
chat tokens, but it still consumes upstream request quota and can contribute to
RPM limits, so free-key deployments should keep it low-frequency. With the
sample values, each background cycle starts after a random delay but never less
than 2 hours.

### context_compression

Optional RTK compression of large tool outputs before ordinary or adaptive
chat routing, once per request before model fallback. Install RTK separately;
it is not a required runtime dependency.

```yaml
context_compression:
  enabled: false
  command: rtk
  min_message_tokens: 2000
  timeout_seconds: 3
```

Use an absolute executable path if RTK is not on PATH. The gateway uses
the RTK log subcommand for eligible large tool text, with at most eight
invocations per request. JSON values, code-like content and explicitly
protected content are not compressed by the automatic request path.
User, system and assistant messages are unchanged. Failed or ineffective
compression passes through the original content. The timeout applies per
invocation; the outer gateway request deadline still applies.
Reported character savings are not exact tokenizer measurements.

### Quota and cooldown interpretation

The provider's entitlement and the gateway's observed usage are separate.
An absent limit is unknown, not evidence of unlimited usage. Configure
only verified limits and respect shared upstream quota scopes. Do not
derive a daily limit from a minute counter, or convert requests to tokens.
Cloudflare monthly remaining allowance must not be used as an official
daily token cap. Some generic rate-limit header names remain ambiguous;
provider-specific interpretation and provenance for each dimension are
remaining release gates.

A local cooldown is the gateway's next eligible retry time, not a
guarantee that the upstream has restored quota. The diagnostics endpoint
currently exposes timestamps; a live countdown, separate upstream reset
time, and per-axis source labels remain planned.

### adaptive_routing

Adaptive routing is opt-in and does not change the existing `/v1` routes.

New route namespaces:

```text
POST /auto/v1/chat/completions
GET  /auto/v1/models

POST /agents/{agent}/v1/chat/completions
GET  /agents/{agent}/v1/models

POST /{provider_name}/v1/chat/completions
GET  /{provider_name}/v1/models

POST /provider-groups/{group}/v1/chat/completions
GET  /provider-groups/{group}/v1/models
```

Diagnostic and learning endpoints:

```text
GET /admin/routing/adaptive?model=auto&q=fix%20rust%20panic
GET /admin/routing/adaptive?agent=coding_agent&q=stack%20trace
GET /admin/routing/adaptive?provider=openrouter&q=hello
GET /admin/routing/adaptive?group=free_cloud&q=tool%20call
GET /admin/routing/routes
GET /admin/routing/groups

GET /admin/metadata/tasks?days=7
GET /admin/metadata/capabilities
```

The routing diagnostic endpoint returns the inferred task kinds, candidate
models, score breakdown, and selected candidate without exposing API keys.
The routes endpoint returns every visible adaptive route prefix, including
`/auto/v1`, `/agents/{agent}/v1`, `/{provider}/v1`, and
`/provider-groups/{group}/v1`. The groups endpoint returns visible provider
groups, their route prefixes, attached agents, provider health, available key
counts, and model counts. Task and capability metadata are learned from adaptive
non-streaming requests.

Use `/auto/v1/chat/completions` with `model: "auto"` when you want the gateway
to choose and fail over across free provider/model/key candidates. Use
`/{provider}/v1/chat/completions` to force one provider while still selecting
among that provider's eligible keys and models.

Provider names used as route prefixes must not collide with reserved gateway
namespaces: `v1`, `auto`, `agents`, `provider-groups`, `admin`, `health`,
`status`, or `metrics`.

```yaml
adaptive_routing:
  enabled: false
  mode: "observe"       # observe | assist | auto
  allow_paid: false
  candidate_limit: 20
  learning_window_days: 7
  hard_override_on_capability_mismatch: true
  auto_models:
    coding-auto:
      task: "coding"
    document-auto:
      task: "document"
  agent_profiles:
    coding_agent:
      default_auto_model: "coding-auto"
      preferred_tasks: ["coding", "tools", "reasoning"]
      provider_groups: ["coding"]
  routing_groups:
    coding:
      providers: ["openrouter", "nvidia"]
    free-cloud:
      providers: ["openrouter", "github", "nvidia", "gemini", "groq", "huggingface", "cloudflare"]
```

The first implementation supports non-streaming adaptive chat selection. Streaming
requests should continue using `/v1` until adaptive stream replay semantics are
explicitly implemented.

### state

Persistence configuration:

```yaml
state:
  save_interval_seconds: 30      # Auto-save interval
  state_file: "state.json"       # Key state persistence file
  models_cache_file: "models.cache"  # Model discovery cache
```

### cors

CORS configuration for HTTP responses:

```yaml
cors:
  allowed_origins:
    - "*"                         # Wildcard allows all origins
  allowed_methods:
    - "GET"
    - "POST"
    - "OPTIONS"
  allowed_headers:
    - "Authorization"
    - "Content-Type"
    - "X-Request-Id"
    - "X-Agent-Name"
```

## Key Status Transitions

```
                  ┌──────────────────────────┐
                  │                          │
    ┌───────┐     │     ┌─────────────┐      │
    │       │─────│────▶│  Available  │◀─────│──── Cooldown expires
    │       │ 429 │     └──────┬──────┘      │     (fail_count reset)
    │       │     │            │              │
    │       │     │     ┌──────▼──────┐      │
    │       │     │     │ RateLimited │      │
    │       │     │     │ (cooldown)  │──────┘
    │       │     │     └─────────────┘
    │       │     │
    │       │401 │     ┌─────────────┐
    │       │403 │     │  Disabled   │
    │       │─────│────▶│ (permanent)│
    │       │     │     └─────────────┘
    │       │     │
    │       │ 5xx │     ┌─────────────┐
    │       │timeout    │  Cooldown   │──────▶ Available
    │       │─────│────▶│ (temporary) │
    └───────┘     │     └─────────────┘
                  │
            (fail_count++)
            (threshold reached)
```

## Minimal Configuration

The simplest working configuration:

```yaml
server:
  host: "127.0.0.1"
  port: 9000
  log_level: "info"

routing:
  strategy: "least_failed"
  fail_threshold: 3
  cooldown_seconds: 600
  auto_discover: true

fallback:
  - "ollama"

providers:
  ollama:
    type: "ollama"
    enabled: true
    base_url: "http://localhost:11434"
    keys:
      - "ollama"
```

This configuration uses only Ollama locally with no external providers.

### Request-wide retry budget

For ordinary and adaptive chat, all actual upstream dispatches share one
pre-commit attempt counter and deadline across candidates. When routing.retry
is present, attempts is the total number of dispatches (including the initial
attempt; zero is treated as one), and max_total_time_seconds caps the server
request timeout (zero keeps the server timeout). Without that section, the
limit is eight dispatches and the server request timeout. Adaptive routing
also applies its own shorter budget. Stream opening and first usable event
share a maximum 30-second candidate interval, bounded by remaining total time.
Already committed streams continue under the existing stall policy. A global
deadline is not upstream failure evidence. Other endpoint types are not yet
covered by this shared budget.

### Optional RTK cache and process protection

```yaml
context_compression:
  enabled: true
  command: rtk
  cache_enabled: true
```

The opt-in cache matches exact input and executable setting, is limited to
8 MiB/128 entries and 512 KiB per entry, and expires entries after five
minutes on cache access. It is RAM only and never included in SQLite or
logs. Disable caching on shared/sensitive gateways; restarting clears it.
Two RTK processes may run concurrently across the service; contention passes
through original text rather than waiting. Temporary files use exclusive
creation, Unix mode 0600, and best-effort cleanup on cancellation. Only
successful shorter results are cached. Statistics distinguish cache hits,
process starts and busy skips; character savings are not billing tokens.

### In-flight token admission

Chat admission now reserves estimated input tokens and an explicit output
ceiling (if present), atomically with request and concurrency counters. A
known TPM/TPD cap checks settled plus outstanding estimates; an unknown cap
never blocks by invented token limits. On completion, existing observed or
estimated consumption is booked and the in-flight reservation is released.
The estimate is deliberately conservative, can reject a large max_tokens
request even if it would generate less, and does not include exact provider
tokenization. In-flight reservations are memory-only; unknown consumption
on cancellation or process exit is not yet crash-reconciled. Non-chat and
external usage may not be covered. The admin endpoint exposes
pending_estimated_tokens separately from settled counters.


### OpenRouter free-only requests

Agent Harbor accepts `openrouter/free` and explicit `publisher/model:free`
IDs for OpenRouter inference. Configure it as `type: openai_compatible`.
The rule applies to a provider named
`openrouter` and to provider base URLs on `openrouter.ai`. For a custom
OpenRouter proxy, use the provider name `openrouter` so the rule also applies.
The inventory may still show paid entries for administration. The inference
catalog and adaptive candidates exclude them. Linking a model alias or
marking a key Free does not override the inference check.

The adapter rejects upstream model fallback lists, presets, request plugins,
hosted tools, and non-text output options on this route. Client-side function
tools remain available. In OpenRouter, verify that the workspace has no enabled
default preset, routing override, or enforced billable plugin for the key.
Use OpenRouter Activity to verify historical model and cost records.


### 模型费用准入

普通推理与管理探测会在发送请求前核对实际渠道和模型。目录中已有正价记录的模型会被拒绝。自动路由只有在显式设置 `allow_paid: true` 且使用手工标记为付费的 Key 时，才允许走已知收费模型。OpenRouter 仍使用上节的免费模型规则。

对不提供可信价格的渠道，可在 `routing.confirmed_free_models` 中填写已确认免费的模型 ID。一个渠道出现在此表后，只允许表内精确模型 ID，空数组表示暂停该渠道的全部推理。模型放行名单仍须独立满足。未配置此项的渠道保留原有未知价格路由行为，未知价格不能当作零费用证据。

```yaml
routing:
  confirmed_free_models:
    modelscope: ["your-confirmed-model-id"]
```

## Agent task telemetry

For all Chat Completions calls belonging to one task, send the same optional
`X-Task-Id` (1–128 ASCII letters, digits, dots, underscores or hyphens).
Generate a fresh opaque UUID per task. The gateway logs the task/request ID
pair and returns `X-Request-Id` for correlated requests.

After the task ends, POST JSON to `/v1/task-results` using the inference
credential and the same task header. Example body:
`{"outcome":"completed","elapsed_ms":18340}`. Outcomes are `completed`,
`failed`, and `cancelled`. Measure elapsed time on the agent from task start
through final outcome, including tools and retries. A valid report returns
HTTP 204 and emits an INFO event with stage `agent_task_result`. Group by
task ID when analyzing repeated submissions. Track tasks without a report
as unknown and report their proportion alongside completion rates.
