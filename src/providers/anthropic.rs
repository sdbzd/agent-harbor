//! Anthropic Messages API 渠道（原生协议，非 OpenAI 兼容）。
//!
//! 网关内部与所有客户端都以 OpenAI 格式通信，所以这一层负责双向翻译：
//! - 请求：OpenAI messages/tools → Anthropic messages/system/tools
//!   （system 提升为顶层参数；tool 结果转 tool_result 块；同角色消息合并）
//! - 响应：Anthropic content 块 → OpenAI choices/message/tool_calls
//! - 流式：Anthropic SSE 事件 → OpenAI `chat.completion.chunk` 帧
//!
//! 为什么必须自己做流式翻译：路由层（router/stream.rs）按 OpenAI 帧做首块
//! 校验与 tool_calls 参数累积，客户端（Hermes 等）也只认 OpenAI SSE。直接透传
//! Anthropic 的 `event: content_block_delta` 会让两侧同时失效。
use async_trait::async_trait;
use bytes::Bytes;

use crate::config::ProviderConfig;
use crate::error::{GatewayError, GatewayResult, parse_retry_after_value};
use crate::models::ChatCompletionRequest;
use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
use crate::providers::{send_stream_request, streaming_client};

/// Anthropic API 版本头（Messages API 的必填项，缺了直接 400）。
const ANTHROPIC_VERSION: &str = "2023-06-01";
/// 未指定 max_tokens 时的缺省值（Anthropic 要求必填）。
const DEFAULT_MAX_TOKENS: u32 = 4096;

/// Anthropic provider（api.anthropic.com）。
#[derive(Debug)]
pub struct AnthropicProvider {
    name: String,
    base_url: String,
    health_check_model: String,
    timeout_seconds: u64,
    priority: u32,
    /// 凭据头名，缺省 `x-api-key`（Anthropic 原生约定，非 Bearer）。
    auth_header: String,
}

impl AnthropicProvider {
    pub fn new(name: &str, config: &ProviderConfig) -> Self {
        Self {
            name: name.to_string(),
            base_url: config.base_url.trim_end_matches('/').to_string(),
            health_check_model: if config.health_check_model.is_empty() {
                "claude-3-5-haiku-latest".into()
            } else {
                config.health_check_model.clone()
            },
            timeout_seconds: config.timeout_seconds,
            priority: config.priority,
            auth_header: config
                .auth_header
                .clone()
                .unwrap_or_else(|| "x-api-key".to_string()),
        }
    }

    fn endpoint(&self, path: &str) -> String {
        format!("{}/{}", self.base_url, path.trim_start_matches('/'))
    }

    fn auth(&self, req: reqwest::RequestBuilder, api_key: &str) -> reqwest::RequestBuilder {
        req.header(self.auth_header.as_str(), api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
    }

    /// Convert OpenAI-format request to Anthropic Messages API format.
    fn convert_request(&self, request: &ChatCompletionRequest) -> serde_json::Value {
        let mut messages: Vec<serde_json::Value> = Vec::new();
        // 多个 system 消息（客户端常这么拼）合并成顶层 system 参数。
        let mut system_parts: Vec<String> = Vec::new();

        for msg in &request.messages {
            match msg.role.as_str() {
                "system" => {
                    if let Some(text) = content_to_text(&msg.content) {
                        if !text.is_empty() {
                            system_parts.push(text);
                        }
                    }
                }
                "assistant" => {
                    let mut blocks: Vec<serde_json::Value> = Vec::new();
                    if let Some(text) = content_to_text(&msg.content) {
                        if !text.is_empty() {
                            blocks.push(serde_json::json!({"type": "text", "text": text}));
                        }
                    }
                    if let Some(calls) = msg.tool_calls.as_ref().and_then(|v| v.as_array()) {
                        for call in calls {
                            let id = call
                                .get("id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("toolu_unknown")
                                .to_string();
                            let name = call
                                .get("function")
                                .and_then(|f| f.get("name"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("unknown")
                                .to_string();
                            // OpenAI 的 arguments 是 JSON 字符串，Anthropic 的 input 是对象。
                            let input = call
                                .get("function")
                                .and_then(|f| f.get("arguments"))
                                .and_then(|v| v.as_str())
                                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                                .unwrap_or_else(|| serde_json::json!({}));
                            blocks.push(serde_json::json!({
                                "type": "tool_use",
                                "id": id,
                                "name": name,
                                "input": input,
                            }));
                        }
                    }
                    if !blocks.is_empty() {
                        push_message(&mut messages, "assistant", blocks);
                    }
                }
                // OpenAI 工具结果（role=tool）→ Anthropic user + tool_result 块。
                "tool" => {
                    let tool_use_id = msg
                        .tool_call_id
                        .clone()
                        .unwrap_or_else(|| "toolu_unknown".to_string());
                    let text = content_to_text(&msg.content).unwrap_or_default();
                    push_message(
                        &mut messages,
                        "user",
                        vec![serde_json::json!({
                            "type": "tool_result",
                            "tool_use_id": tool_use_id,
                            "content": text,
                        })],
                    );
                }
                _ => {
                    // user 以及其他自定义角色按 user 处理。
                    let blocks = content_to_anthropic_blocks(&msg.content);
                    if !blocks.is_empty() {
                        push_message(&mut messages, "user", blocks);
                    }
                }
            }
        }

        let mut body = serde_json::json!({
            "model": request.model,
            "messages": messages,
            "max_tokens": request.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
        });

        if !system_parts.is_empty() {
            body["system"] = serde_json::Value::String(system_parts.join("\n\n"));
        }
        // Anthropic 的 temperature 上限是 1.0，超出直接 400。
        if let Some(temp) = request.temperature {
            body["temperature"] = serde_json::json!(temp.clamp(0.0, 1.0));
        }
        if let Some(top_p) = request.top_p {
            body["top_p"] = serde_json::json!(top_p.clamp(0.0, 1.0));
        }
        if let Some(stop) = &request.stop {
            body["stop_sequences"] = match stop {
                crate::models::StopToken::Single(s) => serde_json::json!([s]),
                crate::models::StopToken::Multiple(v) => serde_json::json!(v),
            };
        }
        if request.stream == Some(true) {
            body["stream"] = serde_json::Value::Bool(true);
        }

        // 工具：OpenAI `{type:"function",function:{name,description,parameters}}`
        // → Anthropic `{name,description,input_schema}`。
        if let Some(tools) = request.extra.get("tools").and_then(|v| v.as_array()) {
            let converted: Vec<serde_json::Value> = tools
                .iter()
                .filter_map(|tool| {
                    let function = tool.get("function")?;
                    let name = function.get("name")?.as_str()?.to_string();
                    let mut out = serde_json::json!({
                        "name": name,
                        "input_schema": function
                            .get("parameters")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({"type": "object"})),
                    });
                    if let Some(desc) = function.get("description").and_then(|v| v.as_str()) {
                        out["description"] = serde_json::Value::String(desc.to_string());
                    }
                    Some(out)
                })
                .collect();
            if !converted.is_empty() {
                body["tools"] = serde_json::Value::Array(converted);
                if let Some(choice) = request.extra.get("tool_choice") {
                    body["tool_choice"] = map_tool_choice(choice);
                }
            }
        }

        // 其余 OpenAI 扩展字段（response_format/n/seed/penalties 等）Anthropic
        // 不认，严格校验会 400——这里不转发，避免把 400 伪装成健康。
        body
    }
}

/// 合并相邻同角色消息：Anthropic 要求 user/assistant 交替。
fn push_message(messages: &mut Vec<serde_json::Value>, role: &str, blocks: Vec<serde_json::Value>) {
    if let Some(last) = messages.last_mut() {
        if last.get("role").and_then(|v| v.as_str()) == Some(role) {
            if let Some(content) = last.get_mut("content").and_then(|v| v.as_array_mut()) {
                content.extend(blocks);
                return;
            }
        }
    }
    messages.push(serde_json::json!({"role": role, "content": blocks}));
}

/// OpenAI tool_choice → Anthropic tool_choice。
fn map_tool_choice(choice: &serde_json::Value) -> serde_json::Value {
    match choice {
        serde_json::Value::String(s) => match s.as_str() {
            "auto" => serde_json::json!({"type": "auto"}),
            "required" => serde_json::json!({"type": "any"}),
            "none" => serde_json::json!({"type": "none"}),
            _ => serde_json::json!({"type": "auto"}),
        },
        serde_json::Value::Object(obj) => {
            if let Some(name) = obj
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(|v| v.as_str())
            {
                serde_json::json!({"type": "tool", "name": name})
            } else {
                serde_json::json!({"type": "auto"})
            }
        }
        _ => serde_json::json!({"type": "auto"}),
    }
}

/// 提取消息的纯文本（字符串或 text 块拼接）。
fn content_to_text(content: &serde_json::Value) -> Option<String> {
    if let Some(text) = content.as_str() {
        return Some(text.to_string());
    }
    let parts: Vec<String> = content
        .as_array()?
        .iter()
        .filter(|part| part.get("type").and_then(|t| t.as_str()) == Some("text"))
        .filter_map(|part| part.get("text").and_then(|t| t.as_str()).map(str::to_string))
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

/// OpenAI content（字符串或 text/image_url 数组）→ Anthropic content 块。
fn content_to_anthropic_blocks(content: &serde_json::Value) -> Vec<serde_json::Value> {
    if let Some(text) = content.as_str() {
        return vec![serde_json::json!({"type": "text", "text": text})];
    }
    let Some(parts) = content.as_array() else {
        return Vec::new();
    };
    parts
        .iter()
        .filter_map(|part| match part.get("type").and_then(|t| t.as_str()) {
            Some("text") => part
                .get("text")
                .and_then(|t| t.as_str())
                .map(|text| serde_json::json!({"type": "text", "text": text})),
            Some("image_url") => {
                let url = part
                    .get("image_url")
                    .and_then(|u| u.get("url"))
                    .and_then(|u| u.as_str())?;
                // data:image/png;base64,.... → base64 source；http(s) → url source。
                if let Some(rest) = url.strip_prefix("data:") {
                    let mut split = rest.splitn(2, ',');
                    let media_type = split.next().unwrap_or("image/png");
                    let media_type = media_type.trim_end_matches(";base64");
                    let data = split.next().unwrap_or_default();
                    Some(serde_json::json!({
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": media_type,
                            "data": data,
                        }
                    }))
                } else {
                    Some(serde_json::json!({
                        "type": "image",
                        "source": {"type": "url", "url": url}
                    }))
                }
            }
            _ => None,
        })
        .collect()
}

#[async_trait]
impl Provider for AnthropicProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn base_url(&self) -> &str {
        &self.base_url
    }

    fn health_check_model(&self) -> &str {
        &self.health_check_model
    }

    fn timeout_seconds(&self) -> u64 {
        self.timeout_seconds
    }

    fn priority(&self) -> u32 {
        self.priority
    }

    async fn list_models(
        &self,
        api_key: &str,
        _account_id: Option<&str>,
    ) -> GatewayResult<Vec<String>> {
        // Anthropic 的 /v1/models 分页（after_id），一页最多 1000。
        let client = reqwest::Client::new();
        let mut models = Vec::new();
        let mut after_id: Option<String> = None;
        loop {
            let mut url = format!("{}?limit=1000", self.endpoint("models"));
            if let Some(after) = after_id.as_ref() {
                url.push_str(&format!("&after_id={after}"));
            }
            let resp = self
                .auth(client.get(&url), api_key)
                .timeout(std::time::Duration::from_secs(self.timeout_seconds))
                .send()
                .await?;

            let status = resp.status().as_u16();
            if !resp.status().is_success() {
                let retry_after = retry_after_seconds(resp.headers());
                let body = resp.text().await.unwrap_or_default();
                return Err(GatewayError::http_error(status, body, retry_after));
            }

            let json: serde_json::Value = resp.json().await?;
            if let Some(arr) = json.get("data").and_then(|v| v.as_array()) {
                for item in arr {
                    if let Some(id) = item.get("id").and_then(|v| v.as_str()) {
                        models.push(id.to_string());
                    }
                }
            }
            let has_more = json
                .get("has_more")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let last_id = json
                .get("last_id")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            match (has_more, last_id) {
                (true, Some(id)) => after_id = Some(id),
                _ => break,
            }
        }
        Ok(models)
    }

    async fn chat(
        &self,
        api_key: &str,
        request: ChatCompletionRequest,
    ) -> GatewayResult<ChatResponse> {
        let body = self.convert_request(&request);
        let client = reqwest::Client::new();
        let resp = self
            .auth(client.post(self.endpoint("messages")), api_key)
            .header("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .json(&body)
            .send()
            .await?;

        let status = resp.status().as_u16();
        let is_success = resp.status().is_success();
        let retry_after = retry_after_seconds(resp.headers());
        let body: serde_json::Value = resp.json().await?;
        if !is_success {
            let msg = body
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(|m| m.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| body.to_string());
            return Err(GatewayError::http_error(status, msg, retry_after));
        }

        let converted = convert_response(&body, &request.model);
        Ok(ChatResponse::new(converted, status, None))
    }

    async fn chat_stream(
        &self,
        api_key: &str,
        request: ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        let mut body = self.convert_request(&request);
        body["stream"] = serde_json::Value::Bool(true);

        let client = streaming_client(self.timeout_seconds)?;
        let resp = send_stream_request(
            self.auth(client.post(self.endpoint("messages")), api_key)
                .header("Content-Type", "application/json")
                .header("Accept-Encoding", "identity")
                .json(&body),
            self.timeout_seconds,
        )
        .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let retry_after = retry_after_seconds(resp.headers());
            let body = resp.text().await.unwrap_or_default();
            return Err(GatewayError::http_error(status, body, retry_after));
        }

        // Anthropic SSE → OpenAI chunk 帧。逐事件翻译：
        //   message_start        → role 帧 + 记录 input_tokens
        //   content_block_start  → tool_use 时发 tool_calls 帧（带 id/name）
        //   content_block_delta  → text_delta 发 content；input_json_delta 发 arguments 片段
        //   message_delta        → 记 stop_reason / output_tokens
        //   message_stop         → finish_reason 帧 + usage 帧 + [DONE]
        let model = request.model.clone();
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, GatewayError>>(256);

        tokio::spawn(async move {
            use futures::StreamExt;
            let mut upstream = resp.bytes_stream();
            let chunk_id = format!("chatcmpl-{}", uuid::Uuid::new_v4());
            let created = chrono::Utc::now().timestamp();

            let mut buffer: Vec<u8> = Vec::new();
            let mut tool_index_by_block: std::collections::HashMap<u64, i64> =
                std::collections::HashMap::new();
            let mut next_tool_index: i64 = 0;
            let mut sent_role = false;
            let mut finish_reason: Option<String> = None;
            let mut input_tokens: u64 = 0;
            let mut output_tokens: u64 = 0;

            while let Some(item) = tokio::select! {
                _ = tx.closed() => return,
                item = upstream.next() => item,
            } {
                let bytes = match item {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        let _ = tx
                            .send(Err(GatewayError::UpstreamError(e.to_string())))
                            .await;
                        return;
                    }
                };
                buffer.extend_from_slice(&bytes);

                // 按行切分；保留最后一个不完整行等下一块。Anthropic 的 data
                // 每帧单行 JSON，行级处理比按空行分帧更稳（跨块边界安全）。
                while let Some(pos) = buffer.iter().position(|b| *b == b'\n') {
                    let line_bytes: Vec<u8> = buffer.drain(..=pos).collect();
                    let line = String::from_utf8_lossy(&line_bytes);
                    let line = line.trim_end_matches(['\r', '\n']);
                    let Some(payload) = line.strip_prefix("data:") else {
                        // event: / 空行 / 注释行直接跳过
                        continue;
                    };
                    let payload = payload.trim();
                    if payload.is_empty() || payload == "[DONE]" {
                        continue;
                    }
                    let Ok(event) = serde_json::from_str::<serde_json::Value>(payload) else {
                        continue;
                    };

                    match event.get("type").and_then(|t| t.as_str()).unwrap_or("") {
                        "message_start" => {
                            input_tokens = event
                                .get("message")
                                .and_then(|m| m.get("usage"))
                                .and_then(|u| u.get("input_tokens"))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0);
                            if !sent_role {
                                sent_role = true;
                                let chunk = chunk_frame(
                                    &chunk_id,
                                    created,
                                    &model,
                                    serde_json::json!({"role": "assistant", "content": ""}),
                                    None,
                                    None,
                                );
                                if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                                    return;
                                }
                            }
                        }
                        "content_block_start" => {
                            let block = event.get("content_block");
                            let block_index =
                                event.get("index").and_then(|v| v.as_u64()).unwrap_or(0);
                            if block.and_then(|b| b.get("type")).and_then(|t| t.as_str())
                                == Some("tool_use")
                            {
                                let tool_index = next_tool_index;
                                next_tool_index += 1;
                                tool_index_by_block.insert(block_index, tool_index);
                                let id = block
                                    .and_then(|b| b.get("id"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("toolu_unknown");
                                let name = block
                                    .and_then(|b| b.get("name"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("unknown");
                                let chunk = chunk_frame(
                                    &chunk_id,
                                    created,
                                    &model,
                                    serde_json::json!({
                                        "tool_calls": [{
                                            "index": tool_index,
                                            "id": id,
                                            "type": "function",
                                            "function": {"name": name, "arguments": ""}
                                        }]
                                    }),
                                    None,
                                    None,
                                );
                                if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                                    return;
                                }
                            }
                        }
                        "content_block_delta" => {
                            let block_index =
                                event.get("index").and_then(|v| v.as_u64()).unwrap_or(0);
                            let delta = event.get("delta");
                            match delta.and_then(|d| d.get("type")).and_then(|t| t.as_str()) {
                                Some("text_delta") => {
                                    if let Some(text) = delta
                                        .and_then(|d| d.get("text"))
                                        .and_then(|t| t.as_str())
                                    {
                                        let chunk = chunk_frame(
                                            &chunk_id,
                                            created,
                                            &model,
                                            serde_json::json!({"content": text}),
                                            None,
                                            None,
                                        );
                                        if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                Some("input_json_delta") => {
                                    if let Some(fragment) = delta
                                        .and_then(|d| d.get("partial_json"))
                                        .and_then(|t| t.as_str())
                                    {
                                        let tool_index = tool_index_by_block
                                            .get(&block_index)
                                            .copied()
                                            .unwrap_or(0);
                                        let chunk = chunk_frame(
                                            &chunk_id,
                                            created,
                                            &model,
                                            serde_json::json!({
                                                "tool_calls": [{
                                                    "index": tool_index,
                                                    "function": {"arguments": fragment}
                                                }]
                                            }),
                                            None,
                                            None,
                                        );
                                        if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                                // thinking_delta：思考内容不进 OpenAI content
                                // （客户端会当正文展示，与「假健康」同源）。
                                _ => {}
                            }
                        }
                        "message_delta" => {
                            if let Some(reason) = event
                                .get("delta")
                                .and_then(|d| d.get("stop_reason"))
                                .and_then(|v| v.as_str())
                            {
                                finish_reason = Some(reason.to_string());
                            }
                            if let Some(tokens) = event
                                .get("usage")
                                .and_then(|u| u.get("output_tokens"))
                                .and_then(|v| v.as_u64())
                            {
                                output_tokens = tokens;
                            }
                        }
                        "error" => {
                            let msg = event
                                .get("error")
                                .and_then(|e| e.get("message"))
                                .and_then(|m| m.as_str())
                                .unwrap_or("upstream error event")
                                .to_string();
                            let _ = tx.send(Err(GatewayError::UpstreamError(msg))).await;
                            return;
                        }
                        "message_stop" => {
                            let mapped = map_finish_reason(finish_reason.as_deref());
                            let final_chunk = chunk_frame(
                                &chunk_id,
                                created,
                                &model,
                                serde_json::json!({}),
                                Some(mapped),
                                None,
                            );
                            let usage_chunk = chunk_frame(
                                &chunk_id,
                                created,
                                &model,
                                serde_json::json!({}),
                                None,
                                Some(serde_json::json!({
                                    "prompt_tokens": input_tokens,
                                    "completion_tokens": output_tokens,
                                    "total_tokens": input_tokens + output_tokens,
                                })),
                            );
                            let done = format!("{final_chunk}{usage_chunk}data: [DONE]\n\n");
                            let _ = tx.send(Ok(Bytes::from(done))).await;
                            return;
                        }
                        _ => {}
                    }
                }
            }

            // An incomplete native stream must not look like a normal finish.
            let _ = tx.send(Err(GatewayError::UpstreamError(
                "Anthropic stream ended before message_stop".into(),
            ))).await;
        });

        Ok(Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }

    async fn health_check(&self, api_key: &str) -> GatewayResult<u64> {
        let start = std::time::Instant::now();
        let models = self.list_models(api_key, None).await?;
        let elapsed = start.elapsed().as_millis() as u64;
        if models.is_empty() {
            return Err(GatewayError::UpstreamError(
                "No models returned from Anthropic".into(),
            ));
        }
        Ok(elapsed)
    }
}

fn retry_after_seconds(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_retry_after_value)
}

/// Anthropic stop_reason → OpenAI finish_reason。
fn map_finish_reason(reason: Option<&str>) -> &'static str {
    match reason {
        Some("max_tokens") => "length",
        Some("tool_use") => "tool_calls",
        Some("stop_sequence") | Some("end_turn") | None => "stop",
        Some("refusal") => "content_filter",
        _ => "stop",
    }
}

/// 生成一个 OpenAI `chat.completion.chunk` SSE 帧。
fn chunk_frame(
    id: &str,
    created: i64,
    model: &str,
    delta: serde_json::Value,
    finish_reason: Option<&str>,
    usage: Option<serde_json::Value>,
) -> String {
    let choices = if finish_reason.is_none() && usage.is_some() {
        // 纯 usage 帧：OpenAI include_usage 语义 = choices 为空数组。
        Vec::new()
    } else {
        vec![serde_json::json!({
            "index": 0,
            "delta": delta,
            "finish_reason": finish_reason,
        })]
    };

    let mut frame = serde_json::json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": choices,
    });
    if let Some(usage) = usage {
        frame["usage"] = usage;
    }
    format!("data: {}\n\n", frame)
}

/// Anthropic message 响应 → OpenAI chat.completion 响应。
fn convert_response(body: &serde_json::Value, requested_model: &str) -> serde_json::Value {
    let mut text_parts: Vec<String> = Vec::new();
    let mut tool_calls: Vec<serde_json::Value> = Vec::new();

    if let Some(blocks) = body.get("content").and_then(|v| v.as_array()) {
        for block in blocks {
            match block.get("type").and_then(|t| t.as_str()) {
                Some("text") => {
                    if let Some(text) = block.get("text").and_then(|t| t.as_str()) {
                        text_parts.push(text.to_string());
                    }
                }
                Some("tool_use") => {
                    tool_calls.push(serde_json::json!({
                        "id": block.get("id").and_then(|v| v.as_str()).unwrap_or("toolu_unknown"),
                        "type": "function",
                        "function": {
                            "name": block.get("name").and_then(|v| v.as_str()).unwrap_or("unknown"),
                            "arguments": block
                                .get("input")
                                .map(|input| input.to_string())
                                .unwrap_or_else(|| "{}".to_string()),
                        }
                    }));
                }
                _ => {}
            }
        }
    }

    let mut message = serde_json::json!({
        "role": "assistant",
        "content": text_parts.join(""),
    });
    if !tool_calls.is_empty() {
        message["tool_calls"] = serde_json::Value::Array(tool_calls);
    }

    let usage = body.get("usage").map(|u| {
        let input = u.get("input_tokens").and_then(|v| v.as_u64()).unwrap_or(0);
        let output = u.get("output_tokens").and_then(|v| v.as_u64()).unwrap_or(0);
        // 缓存读/写也属于真实 prompt 消耗，计入 prompt_tokens 才不低估账本。
        let cache_read = u
            .get("cache_read_input_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let cache_write = u
            .get("cache_creation_input_tokens")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let prompt = input + cache_read + cache_write;
        serde_json::json!({
            "prompt_tokens": prompt,
            "completion_tokens": output,
            "total_tokens": prompt + output,
        })
    });

    let stop_reason = body.get("stop_reason").and_then(|v| v.as_str());
    let finish_reason = if stop_reason == Some("tool_use") {
        "tool_calls"
    } else {
        map_finish_reason(stop_reason)
    };

    serde_json::json!({
        "id": body
            .get("id")
            .and_then(|v| v.as_str())
            .map(|id| id.replace("msg_", "chatcmpl-"))
            .unwrap_or_else(|| format!("chatcmpl-{}", uuid::Uuid::new_v4())),
        "object": "chat.completion",
        "created": chrono::Utc::now().timestamp(),
        "model": body
            .get("model")
            .and_then(|v| v.as_str())
            .unwrap_or(requested_model),
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason,
        }],
        "usage": usage,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{KeyTier, ProviderType};

    fn provider() -> AnthropicProvider {
        let config = ProviderConfig {
            provider_type: ProviderType::Anthropic,
            enabled: true,
            base_url: "https://api.anthropic.com/v1".into(),
            key_tier: Some(KeyTier::Paid),
            key_rpm_limit: None,
            proxy_url: None,
            keys: vec![],
            disabled_keys: vec![],
            health_check_model: String::new(),
            timeout_seconds: 30,
            priority: 0,
            auth_header: None,
            strip_reasoning_content: false,
            strip_extra_fields: vec![],
            request_stream_usage: None,
        };
        AnthropicProvider::new("anthropic", &config)
    }

    fn request(messages: serde_json::Value) -> ChatCompletionRequest {
        serde_json::from_value(serde_json::json!({
            "model": "claude-sonnet-4-5",
            "messages": messages,
            "max_tokens": 100,
        }))
        .expect("request")
    }

    #[test]
    fn system_message_becomes_top_level_parameter() {
        let req = request(serde_json::json!([
            {"role": "system", "content": "be brief"},
            {"role": "user", "content": "hi"}
        ]));
        let body = provider().convert_request(&req);
        assert_eq!(body["system"], "be brief");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0]["role"], "user");
        assert_eq!(messages[0]["content"][0]["type"], "text");
    }

    #[test]
    fn tool_result_and_tool_call_are_translated() {
        let req = request(serde_json::json!([
            {"role": "user", "content": "weather?"},
            {"role": "assistant", "content": null, "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": {"name": "get_weather", "arguments": "{\"city\":\"SH\"}"}
            }]},
            {"role": "tool", "tool_call_id": "call_1", "content": "sunny"}
        ]));
        let body = provider().convert_request(&req);
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages[1]["content"][0]["type"], "tool_use");
        assert_eq!(messages[1]["content"][0]["input"]["city"], "SH");
        // tool 结果与前面 user 合并成一条（Anthropic 要求交替）
        assert_eq!(messages[2]["role"], "user");
        assert_eq!(messages[2]["content"][0]["type"], "tool_result");
        assert_eq!(messages[2]["content"][0]["tool_use_id"], "call_1");
    }

    #[test]
    fn openai_tools_become_anthropic_tools() {
        let mut req = request(serde_json::json!([{"role": "user", "content": "x"}]));
        req.extra.insert(
            "tools".into(),
            serde_json::json!([{"type": "function", "function": {
                "name": "lookup", "description": "d",
                "parameters": {"type": "object", "properties": {"q": {"type": "string"}}}
            }}]),
        );
        req.extra
            .insert("tool_choice".into(), serde_json::json!("required"));
        let body = provider().convert_request(&req);
        assert_eq!(body["tools"][0]["name"], "lookup");
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
        assert_eq!(body["tool_choice"]["type"], "any");
    }

    #[test]
    fn response_text_and_tool_use_are_converted() {
        let body = serde_json::json!({
            "id": "msg_123", "model": "claude-sonnet-4-5",
            "content": [
                {"type": "text", "text": "let me check"},
                {"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {"q": "x"}}
            ],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_input_tokens": 3}
        });
        let out = convert_response(&body, "claude-sonnet-4-5");
        assert_eq!(out["choices"][0]["message"]["content"], "let me check");
        assert_eq!(out["choices"][0]["finish_reason"], "tool_calls");
        assert_eq!(
            out["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup"
        );
        assert_eq!(out["usage"]["prompt_tokens"], 13);
        assert_eq!(out["usage"]["completion_tokens"], 5);
        assert_eq!(out["id"], "chatcmpl-123");
    }

    #[test]
    fn synthesized_nonstream_zero_usage_is_not_raw_quota_evidence() {
        // Both upstream token axes are absent; conversion currently uses
        // placeholder zeroes for compatibility. The Standard empty-response
        // path must not use those placeholders to release a quota reservation.
        let normalized = convert_response(&serde_json::json!({
            "content": [], "usage": {}
        }), "claude-sonnet-4-5");
        assert_eq!(normalized["usage"]["prompt_tokens"], 0);
        assert_eq!(normalized["usage"]["completion_tokens"], 0);
        assert!(!provider().nonstream_chat_usage_is_raw());
    }

    #[test]
    fn chunk_frame_marks_tool_delta() {
        let frame = chunk_frame(
            "chatcmpl-x",
            1,
            "claude",
            serde_json::json!({"tool_calls": [{"index": 0, "function": {"arguments": "{}"}}]}),
            None,
            None,
        );
        assert!(frame.starts_with("data: "));
        assert!(frame.contains("\"tool_calls\""));
        assert!(frame.ends_with("\n\n"));
    }
}