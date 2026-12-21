use crate::budget::{ERROR_PREVIEW, ERROR_PREVIEW_TIMEOUT, MAX_CALL_NAME, MAX_RESPONSE};
use crate::harness::Harness;
use crate::manifest::ModelParams;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;

fn null_vec<'de, D, T>(d: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(d)?.unwrap_or_default())
}

fn append_bounded(
    target: &mut String,
    fragment: &str,
    limit: usize,
    label: &str,
) -> Result<(), String> {
    if fragment.len() > limit.saturating_sub(target.len()) {
        return Err(format!("{label} exceeds limit"));
    }
    target.push_str(fragment);
    Ok(())
}

#[derive(Debug, Default)]
pub struct ModelDelta {
    pub content: String,
    pub reasoning: String,
}

#[derive(Deserialize, Default)]
pub struct Message {
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default, deserialize_with = "null_vec")]
    pub tool_calls: Vec<ToolCall>,
    #[serde(default)]
    pub reasoning: String,
    #[serde(default)]
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub refusal: Option<String>,
}

#[derive(Deserialize)]
pub struct ToolCall {
    pub function: Function,
}

#[derive(Deserialize)]
pub struct Function {
    pub name: String,
    #[serde(default)]
    pub arguments: String,
}

#[cfg(test)]
pub fn request_body(h: &Harness, messages: Vec<Value>, schemas: &[Value]) -> Value {
    request_body_with_params(&h.model, &h.params, messages, schemas)
}

pub fn request_body_with_params(
    id: &str,
    params: &ModelParams,
    messages: Vec<Value>,
    schemas: &[Value],
) -> Value {
    let mut body = json!({
        "model": id,
        "tools": schemas,
        "tool_choice": if schemas.is_empty() { "none" } else { "auto" },
        "stream": params.stream.unwrap_or(true),
        "temperature": params.temperature.unwrap_or(0.0)
    });
    body["messages"] = Value::Array(messages);
    if let Some(seed) = params.seed {
        body["seed"] = json!(seed);
    }
    if let Some(top_p) = params.top_p {
        body["top_p"] = json!(top_p);
    }
    if let Some(frequency_penalty) = params.frequency_penalty {
        body["frequency_penalty"] = json!(frequency_penalty);
    }
    if let Some(max_tokens) = params.max_tokens {
        body["max_tokens"] = json!(max_tokens);
    }
    if let Some(reasoning) = params.reasoning {
        body["enable_thinking"] = json!(reasoning);
    }
    body
}

#[cfg(test)]
pub async fn call_model(
    http: &reqwest::Client,
    h: &Harness,
    body: impl Into<reqwest::Body>,
    on_delta: Option<mpsc::Sender<ModelDelta>>,
) -> Result<Message, String> {
    call_model_at(http, &h.endpoint, h, body, on_delta).await
}

pub async fn call_model_at(
    http: &reqwest::Client,
    endpoint: &str,
    h: &Harness,
    body: impl Into<reqwest::Body>,
    on_delta: Option<mpsc::Sender<ModelDelta>>,
) -> Result<Message, String> {
    let mut resp = http
        .post(endpoint)
        .bearer_auth(&h.key)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|e| {
            if e.is_connect() {
                format!("model connection: {e}")
            } else {
                e.to_string()
            }
        })?;
    let status = resp.status();
    if !status.is_success() {
        // Allow four UTF-8 bytes per character and a leading BOM.
        let limit = ERROR_PREVIEW * 4 + 3;
        let mut prefix = Vec::new();
        let read = tokio::time::timeout(ERROR_PREVIEW_TIMEOUT, async {
            while prefix.len() < limit {
                let Some(chunk) = resp.chunk().await? else {
                    break;
                };
                prefix.extend_from_slice(&chunk[..chunk.len().min(limit - prefix.len())]);
                let text = prefix.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&prefix);
                if std::str::from_utf8(text)
                    .is_ok_and(|text| text.chars().nth(ERROR_PREVIEW - 1).is_some())
                {
                    break;
                }
            }
            Ok::<(), reqwest::Error>(())
        })
        .await;
        let body = String::from_utf8_lossy(prefix.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&prefix));
        let preview: String = body.chars().take(ERROR_PREVIEW).collect();
        return Err(if !preview.trim().is_empty() {
            format!("{status}: {preview}")
        } else {
            match read {
                Ok(Err(error)) => format!("{status}: could not read error body: {error}"),
                _ => status.to_string(),
            }
        });
    }
    if !h.params.stream.unwrap_or(true) {
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
            if chunk.len() > MAX_RESPONSE.saturating_sub(bytes.len()) {
                return Err("model response exceeds limit".into());
            }
            bytes.extend_from_slice(&chunk);
        }
        let response: Value =
            serde_json::from_slice(&bytes).map_err(|e| format!("model response: {e}"))?;
        let choice = response
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
            .ok_or("model response has no choices")?;
        let message = choice
            .get("message")
            .ok_or("model response has no message")?;
        let content = message
            .get("content")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let reasoning = ["reasoning_content", "reasoning", "thinking"]
            .iter()
            .find_map(|key| message.get(key).and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned();
        let refusal = message
            .get("refusal")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut tool_calls = Vec::new();
        if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
            if calls.len() > crate::budget::MAX_CALLS {
                return Err("too many tool calls".into());
            }
            for call in calls {
                let function = call.get("function").ok_or("tool call missing function")?;
                tool_calls.push(ToolCall {
                    function: Function {
                        name: function
                            .get("name")
                            .and_then(Value::as_str)
                            .ok_or("tool call missing name")?
                            .to_owned(),
                        arguments: function
                            .get("arguments")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    },
                });
            }
        }
        let finish_reason = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(tx) = on_delta {
            tx.send(ModelDelta {
                content: content.clone().unwrap_or_default(),
                reasoning: reasoning.clone(),
            })
            .await
            .map_err(|_| "trace writer closed")?;
        }
        return Ok(Message {
            content,
            tool_calls,
            reasoning,
            finish_reason,
            refusal,
        });
    }
    let mut pending = Vec::new();
    let mut content_bytes = 0;
    let mut reasoning = String::new();
    let mut refusal: Option<String> = None;
    let mut finish_reason: Option<String> = None;
    let mut tool_argument_bytes = 0usize;
    let mut calls: std::collections::BTreeMap<u64, Function> = std::collections::BTreeMap::new();
    let mut done = false;
    loop {
        // Reserve before reading so cancellation cannot discard parsed text
        // while waiting for the writer to make room.
        let slot = match &on_delta {
            Some(tx) => Some(tx.reserve().await.map_err(|_| "trace writer closed")?),
            None => None,
        };
        let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? else {
            break;
        };
        if chunk.len() > MAX_RESPONSE.saturating_sub(pending.len()) {
            return Err("model response exceeds limit".into());
        }
        // The retained prefix has already been checked for newlines.
        let mut scan = pending.len();
        pending.extend_from_slice(&chunk);
        let mut cursor = 0;
        let mut text_chunk = String::new();
        let mut reasoning_chunk = String::new();
        // Flush text already parsed even if a later event in this read fails.
        let parsed = (|| -> Result<(), String> {
            while let Some(pos) = pending[scan..].iter().position(|b| *b == b'\n') {
                let end = scan + pos + 1;
                scan = end;
                let line = std::str::from_utf8(&pending[cursor..end])
                    .map_err(|e| format!("stream UTF-8: {e}"))?
                    .trim();
                cursor = end;
                let Some(data) = line.strip_prefix("data:").map(str::trim) else {
                    continue;
                };
                if data == "[DONE]" {
                    done = true;
                    break;
                }
                let event: Value =
                    serde_json::from_str(data).map_err(|e| format!("stream parse: {e}"))?;
                if let Some(error) = event.get("error") {
                    return Err(format!("model stream: {error}"));
                }
                let Some(choice) = event
                    .get("choices")
                    .and_then(Value::as_array)
                    .and_then(|v| v.first())
                else {
                    continue;
                };
                if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                    finish_reason = Some(fr.to_owned());
                }
                let Some(delta) = choice.get("delta") else {
                    continue;
                };
                if let Some(text) = delta.get("content").and_then(Value::as_str) {
                    if text.len() > MAX_RESPONSE - content_bytes {
                        return Err("model response exceeds limit".into());
                    }
                    content_bytes += text.len();
                    if slot.is_some() {
                        text_chunk.push_str(text);
                    }
                }
                // Reasoning is provider specific; accept the common spellings and
                // keep it out of the model context (provider contract).
                for key in ["reasoning_content", "reasoning", "thinking"] {
                    if let Some(text) = delta.get(key).and_then(Value::as_str) {
                        append_bounded(&mut reasoning, text, MAX_RESPONSE, "model reasoning")?;
                        reasoning_chunk.push_str(text);
                    }
                }
                if let Some(r) = delta.get("refusal").and_then(Value::as_str) {
                    append_bounded(
                        refusal.get_or_insert_with(String::new),
                        r,
                        MAX_RESPONSE,
                        "model refusal",
                    )?;
                }
                if let Some(parts) = delta.get("tool_calls").and_then(Value::as_array) {
                    for part in parts {
                        let index = part
                            .get("index")
                            .and_then(Value::as_u64)
                            .ok_or("tool call missing index")?;
                        if index >= crate::budget::MAX_CALLS as u64 {
                            return Err("too many tool calls".into());
                        }
                        let function = calls.entry(index).or_insert_with(|| Function {
                            name: String::new(),
                            arguments: String::new(),
                        });
                        if let Some(f) = part.get("function") {
                            if let Some(s) = f.get("name").and_then(Value::as_str) {
                                function.name.push_str(s);
                            }
                            if let Some(s) = f.get("arguments").and_then(Value::as_str) {
                                if s.len() > MAX_RESPONSE.saturating_sub(tool_argument_bytes) {
                                    return Err("tool call exceeds limit".into());
                                }
                                tool_argument_bytes += s.len();
                                function.arguments.push_str(s);
                            }
                            if function.name.len() > MAX_CALL_NAME {
                                return Err("tool call exceeds limit".into());
                            }
                        }
                    }
                }
            }
            Ok(())
        })();
        if (!text_chunk.is_empty() || !reasoning_chunk.is_empty())
            && let Some(slot) = slot
        {
            slot.send(ModelDelta {
                content: text_chunk,
                reasoning: reasoning_chunk,
            });
        }
        parsed?;
        if done {
            break;
        }
        pending.drain(..cursor);
    }
    if !done && finish_reason.is_none() {
        return Err("model stream ended before [DONE]".into());
    }
    Ok(Message {
        content: None,
        reasoning,
        finish_reason,
        refusal,
        tool_calls: calls
            .into_values()
            .map(|function| ToolCall { function })
            .collect(),
    })
}

#[cfg(test)]
mod params_tests {
    use super::*;
    use crate::harness::Harness;
    use crate::manifest::ModelParams;
    use std::collections::HashMap;

    fn harness(endpoint: String, params: ModelParams) -> Harness {
        Harness {
            dir: Default::default(),
            endpoint,
            model: "m".into(),
            key: String::new(),
            params,
            loop_normalization: true,
            budget: Default::default(),
            start: "s".into(),
            stages: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn provider_error_preview_does_not_wait_for_end_of_body() {
        use axum::{Router, body::Body, http::StatusCode, routing::post};
        crate::install_ring_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/{size}",
            post(
                |axum::extract::Path(size): axum::extract::Path<String>| async move {
                    let chunks = async_stream::stream! {
                        let text = if size == "full" {
                            "\u{feff}".to_owned() + &"😀".repeat(ERROR_PREVIEW) + "not included"
                        } else {
                            "upstream unavailable".to_owned()
                        };
                        yield Ok::<_, std::convert::Infallible>(text);
                        std::future::pending::<()>().await;
                    };
                    (StatusCode::BAD_GATEWAY, Body::from_stream(chunks))
                },
            ),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        for (size, expected) in [
            ("full", "😀".repeat(ERROR_PREVIEW)),
            ("short", "upstream unavailable".into()),
        ] {
            let h = harness(format!("{endpoint}{size}"), ModelParams::default());
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                call_model_at(&client, &h.endpoint, &h, "{}", None),
            )
            .await;
            match result.unwrap() {
                Err(error) => assert_eq!(error, format!("502 Bad Gateway: {expected}")),
                Ok(_) => panic!("expected a provider error"),
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn fragmented_sse_preserves_utf8_and_text_before_error() -> anyhow::Result<()> {
        use axum::{Router, body::Body, routing::post};
        crate::install_ring_provider();
        let app = Router::new().route(
                "/",
                post(|| async {
                    Body::from_stream(async_stream::stream! {
                        for part in [
                            &b"data: {\"choices\":[{\"delta\":{\"content\":\"\xe7"[..],
                            &b"\x95"[..],
                            &b"\x8c\"}}]}\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"!\"}}]}\n\ndata: "[..],
                            &b"{\"error\":\"closed\"}\n\n"[..],
                        ] {
                            yield Ok::<_, std::convert::Infallible>(part);
                        }
                    })
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let h = harness(
            format!("http://{}/", listener.local_addr()?),
            ModelParams::default(),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let client = reqwest::Client::builder().no_proxy().build()?;
        let (tx, mut rx) = mpsc::channel::<ModelDelta>(1);
        let collect = async {
            let mut text = String::new();
            while let Some(delta) = rx.recv().await {
                text.push_str(&delta.content);
            }
            text
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            tokio::join!(call_model(&client, &h, "{}", Some(tx)), collect)
        })
        .await;
        server.abort();
        let (reply, emitted) = result?;
        assert!(matches!(reply, Err(error) if error == "model stream: \"closed\""));
        assert_eq!(emitted, "界!");

        Ok(())
    }

    #[tokio::test]
    async fn minimal_manifest_sends_temperature_zero() {
        crate::install_ring_provider();
        let (endpoint, captured) = crate::netmock::mock_model("data: [DONE]\n\n").await;
        let h = harness(endpoint, ModelParams::default());
        let client = reqwest::Client::new();
        let request = serde_json::to_vec(&request_body(&h, vec![], &[])).unwrap();
        let _ = call_model(&client, &h, request, None).await.unwrap();
        let body = captured.await.unwrap();
        assert_eq!(body["temperature"].as_f64(), Some(0.0));
        assert_eq!(body["stream"].as_bool(), Some(true));
        assert!(body.get("seed").is_none());
        assert!(body.get("top_p").is_none());
        assert!(body.get("frequency_penalty").is_none());
        assert!(body.get("max_tokens").is_none());
        assert!(body.get("enable_thinking").is_none());
    }

    #[tokio::test]
    async fn reasoning_manifest_controls_request() -> anyhow::Result<()> {
        use std::io::Write;

        crate::install_ring_provider();
        let client = reqwest::Client::new();

        for enabled in [None, Some(false), Some(true)] {
            let (endpoint, captured) = crate::netmock::mock_model("data: [DONE]\n\n").await;
            let url = endpoint.trim_end_matches("/chat/completions");
            let path = std::env::temp_dir().join(format!(
                "uzda-reasoning-{}-{}.yaml",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_nanos()
            ));
            let mut file = std::fs::File::create_new(&path)?;
            let compiled = (|| -> anyhow::Result<Harness> {
                if let Some(enabled) = enabled {
                    writeln!(
                        file,
                        "models: [{{name: default, url: {url}, params: {{reasoning: {enabled}}}}}]"
                    )?;
                } else {
                    writeln!(file, "models: [{{name: default, url: {url}}}]")?;
                }
                crate::harness::compile(&path)
            })();
            std::fs::remove_file(path)?;
            let h = compiled?;
            let request =
                serde_json::to_vec(&request_body(&h, vec![], &[])).map_err(anyhow::Error::msg)?;
            call_model(&client, &h, request, None)
                .await
                .map_err(anyhow::Error::msg)?;
            assert_eq!(
                captured.await?.get("enable_thinking").cloned(),
                enabled.map(Value::Bool)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn non_streaming_response_parses_tool_calls() {
        use axum::{Json, Router, routing::post};
        crate::install_ring_provider();
        let app = Router::new().route(
            "/",
            post(|Json(request): Json<Value>| async move {
                assert_eq!(request["stream"], false);
                Json(json!({
                    "choices": [{
                        "message": {
                            "content": "I will inspect this document.",
                            "tool_calls": [{
                                "function": {
                                    "name": "read_document",
                                    "arguments": r#"{"path":"sample.docx"}"#
                                }
                            }]
                        },
                        "finish_reason": "tool_calls"
                    }]
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let h = harness(
            endpoint,
            ModelParams {
                stream: Some(false),
                ..ModelParams::default()
            },
        );
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let request = serde_json::to_vec(&request_body(&h, vec![], &[])).unwrap();
        let result = call_model(&client, &h, request, Some(tx)).await.unwrap();
        let emitted = rx.recv().await.unwrap();
        server.abort();
        assert_eq!(emitted.content, "I will inspect this document.");
        assert_eq!(result.tool_calls.len(), 1);
        assert_eq!(result.tool_calls[0].function.name, "read_document");
        assert_eq!(
            result.tool_calls[0].function.arguments,
            r#"{"path":"sample.docx"}"#
        );
        assert_eq!(result.finish_reason.as_deref(), Some("tool_calls"));
    }

    #[tokio::test]
    async fn explicit_params_are_forwarded() {
        crate::install_ring_provider();
        let (endpoint, captured) = crate::netmock::mock_model("data: [DONE]\n\n").await;
        let h = harness(
            endpoint,
            ModelParams {
                temperature: Some(0.7),
                seed: Some(42),
                top_p: Some(0.9),
                frequency_penalty: Some(0.4),
                max_tokens: Some(256),
                reasoning: None,
                stream: Some(true),
            },
        );
        let client = reqwest::Client::new();
        let request = serde_json::to_vec(&request_body(&h, vec![], &[])).unwrap();
        let _ = call_model(&client, &h, request, None).await.unwrap();
        let body = captured.await.unwrap();
        assert_eq!(body["temperature"].as_f64(), Some(0.7));
        assert_eq!(body["seed"].as_i64(), Some(42));
        assert_eq!(body["top_p"].as_f64(), Some(0.9));
        assert_eq!(body["frequency_penalty"].as_f64(), Some(0.4));
        assert_eq!(body["max_tokens"].as_u64(), Some(256));
        assert_eq!(body["stream"].as_bool(), Some(true));
    }
}
