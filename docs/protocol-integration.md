# Protocol integration (experimental)

The Gemini Developer API adapter reuses GProxy's MIT-licensed gproxy-protocol
at revision 18ab4e2aafa47cc8da42193faee69edbc3babca7. No GProxy engine, database,
credential or transport code is used. Existing Responses/Anthropic adapters
continue using llm-bridge-core while the replacement codec is validated.

Use /v1/responses, /v1/messages, /v1beta/models/{model}:generateContent and
/v1beta/models/{model}:streamGenerateContent?alt=sse. Prefix /auto,
/agents/{agent}, /provider-groups/{group}, or /{provider} for adaptive routing.
All use Harbor inference credentials. Gemini accepts x-goog-api-key; Anthropic
accepts x-api-key. Standard Bearer auth remains supported.

Gemini Developer API mode only; no Google OAuth, Code Assist, Live API,
server-side conversations, native upstream Gemini transport or hosted tool
execution is claimed. Streaming requires alt=sse. Cross-protocol features not
representable by Chat Completions may be omitted by the upstream codec;
diagnostic field names are logged without request bodies.

Before release: resolve and commit Cargo.lock, restore strict locked CI checks,
validate real Gemini CLI/Codex/Claude Code clients, tool history and stream
termination. Do not merge this experimental branch until those gates pass.

Runtime validation now runs independent protocol, catalogue/routing, startup and reload suites. Explicit custom model aliases are tested without requiring an advertised model list. Catalogue and free-tier assertions remain mandatory. Token-count endpoints are local estimates, marked by x-harbor-token-count: estimated.
