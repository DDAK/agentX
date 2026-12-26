//! OpenAI Chat Completions over OMP stdio or an explicitly configured HTTP endpoint.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use futures_util::StreamExt;
use reqwest::{Client, Url};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tracing::{debug, instrument};

use crate::errors::{AgentError, Result};

// ── wire types ────────────────────────────────────────────────────────────────

/// A single message in the conversation history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub role: MessageRole,
    pub content: MessageContent,
    /// Present on tool-call messages produced by the assistant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    /// Present on tool-result messages we send back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Present on tool-result messages we send back.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

impl Message {
    /// Construct a plain user message.
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: MessageRole::User,
            content: MessageContent::Text(text.into()),
            tool_calls: None,
            tool_call_id: None,
            name: None,
        }
    }

    /// Construct a plain assistant message (text only).
    pub fn assistant(text: impl Into<String>) -> Self {
        Self {
            role: MessageRole::Assistant,
            content: MessageContent::Text(text.into()),
            tool_calls: None,
            tool_call_id: None,
            name: None,
        }
    }

    /// Construct a tool-result message to feed back to the model.
    pub fn tool_result(tool_call_id: impl Into<String>, result: impl Into<String>) -> Self {
        Self {
            role: MessageRole::Tool,
            content: MessageContent::Text(result.into()),
            tool_calls: None,
            tool_call_id: Some(tool_call_id.into()),
            name: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MessageRole {
    System,
    User,
    Assistant,
    Tool,
}

/// Message content — either plain text or a structured array of parts.
/// Most responses are plain text; we keep the array variant for completeness.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MessageContent {
    Text(String),
    Parts(Vec<ContentPart>),
}

impl MessageContent {
    /// Extract inner text regardless of variant.
    #[allow(dead_code)]
    pub fn as_text(&self) -> &str {
        match self {
            Self::Text(t) => t,
            Self::Parts(parts) => parts
                .first()
                .and_then(|p| match p {
                    ContentPart::Text { text } => Some(text.as_str()),
                })
                .unwrap_or(""),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    Text { text: String },
}

/// A tool-call request emitted by the model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String, // always "function"
    pub function: FunctionCall,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionCall {
    pub name: String,
    /// Raw JSON string — we let each tool unmarshal its own input.
    pub arguments: String,
}

// ── tool definition (sent to the model) ──────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDefinitionParam {
    #[serde(rename = "type")]
    pub kind: String, // always "function"
    pub function: FunctionDefinition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionDefinition {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value, // JSON Schema object
}

// ── request / response ────────────────────────────────────────────────────────

#[derive(Debug, Serialize)]
struct ChatRequest<'a> {
    model: &'a str,
    messages: &'a [Message],
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<&'a [ToolDefinitionParam]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<&'static str>,
    max_tokens: u32,
    temperature: f32,
    /// When true, the gateway streams the response as SSE `data:` chunks.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    stream: bool,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct AssistantMessage {
    pub role: String,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub tool_calls: Option<Vec<ToolCall>>,
}

// ── streaming chunk types ─────────────────────────────────────────────────────
//
// In stream mode the gateway emits SSE frames `data: {chunk}` where each chunk
// carries a partial `delta`.  Text arrives token-by-token in `delta.content`;
// tool calls arrive incrementally, keyed by `index`, with `function.arguments`
// fragments that must be concatenated.

#[derive(Debug, Deserialize)]
struct ChatChunk {
    #[serde(default)]
    choices: Vec<ChunkChoice>,
    error: Option<StreamError>,
}

#[derive(Debug, Deserialize)]
struct StreamError {
    message: String,
}

#[derive(Debug, Deserialize)]
struct ChunkChoice {
    delta: Delta,
}

#[derive(Debug, Deserialize)]
struct Delta {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<ToolCallDelta>>,
}

#[derive(Debug, Deserialize)]
struct ToolCallDelta {
    index: usize,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    function: Option<FunctionDelta>,
}

#[derive(Debug, Deserialize)]
struct FunctionDelta {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

// ── client ────────────────────────────────────────────────────────────────────

const OMP_BASE_URL: &str = "omp://local";
const OMP_MODEL: &str = "litellm/unified/grok-4.7";
const CHAT_PATH: &str = "/chat/completions";
const OMP_CHAT_PATH: &str = "/v1/chat/completions";
const CHAT_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_OMP_FRAME: u64 = 32 * 1024 * 1024;

/// Configuration for the chat completions client.
#[derive(Debug, Clone)]
pub struct LiteLlmConfig {
    /// `omp://local` or an HTTP base URL such as `http://litellm:4000`.
    pub base_url: String,
    /// Bearer for a configured HTTP gateway; OMP resolves its own credentials.
    pub api_key: String,
    pub default_model: String,
    pub max_tokens: u32,
    pub temperature: f32,
}

impl LiteLlmConfig {
    /// Select OMP by default, or use an explicitly configured LiteLLM or Ollama endpoint.
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|key| match std::env::var(key) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => {
                Err(AgentError::Config(format!("{key} must be valid UTF-8")))
            }
        })
    }

    fn from_lookup(var: impl Fn(&str) -> Result<Option<String>>) -> Result<Self> {
        let omp = || (OMP_BASE_URL.to_owned(), String::new(), OMP_MODEL.to_owned());
        let (base_url, api_key, default_model) = match var("AGENTX_GATEWAY")?.as_deref() {
            Some("omp") => omp(),
            Some("ollama") => {
                let raw =
                    var("OLLAMA_BASE_URL")?.unwrap_or_else(|| "http://127.0.0.1:11434".into());
                let mut base = http_base(&raw, "OLLAMA_BASE_URL")?;
                if !base.ends_with("/v1") {
                    base.push_str("/v1");
                }
                let model = var("AGENT_MODEL")?.unwrap_or_else(|| "qwen4:latest".into());
                (base, String::new(), model)
            }
            None => match var("LITELLM_BASE_URL")?.as_deref() {
                None | Some(OMP_BASE_URL) => omp(),
                Some(url) => (
                    http_base(url, "LITELLM_BASE_URL")?,
                    var("LITELLM_API_KEY")?.unwrap_or_default(),
                    var("AGENT_MODEL")?.unwrap_or_else(|| "claude-3-7-sonnet-20250219".into()),
                ),
            },
            Some(_) => return Err(AgentError::Config("AGENTX_GATEWAY must be omp or ollama".into())),
        };
        if default_model.trim().is_empty() {
            return Err(AgentError::Config("AGENT_MODEL must not be empty".into()));
        }
        Ok(Self {
            base_url,
            api_key,
            default_model,
            max_tokens: var("AGENT_MAX_TOKENS")?
                .and_then(|v| v.parse().ok())
                .unwrap_or(8192),
            temperature: var("AGENT_TEMPERATURE")?
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0),
        })
    }
}

fn http_base(raw: &str, env_key: &str) -> Result<String> {
    let url = Url::parse(raw.trim())
        .ok()
        .filter(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
        .ok_or_else(|| {
            AgentError::Config(format!(
                "{env_key} must be an HTTP(S) base URL without credentials, query, or fragment"
            ))
        })?;
    Ok(url.as_str().trim_end_matches('/').into())
}

#[derive(Debug, Clone)]
pub struct LiteLlmClient {
    http: Option<Client>,
    config: LiteLlmConfig,
}

impl LiteLlmClient {
    pub fn new(config: LiteLlmConfig) -> Self {
        let http = (config.base_url != OMP_BASE_URL).then(|| {
            let mut builder = Client::builder()
                .timeout(CHAT_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none());
            if Url::parse(&config.base_url).ok().is_some_and(|url| {
                url.host_str().is_some_and(|host| {
                    host == "localhost"
                        || host
                            .trim_matches(['[', ']'])
                            .parse::<IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                })
            }) {
                builder = builder.no_proxy();
            }
            builder.build().expect("failed to build HTTP client")
        });
        Self { http, config }
    }

    /// Invoke `on_text` for each SSE text delta. HTTP delivers frames live;
    /// OMP stdio delivers the same frames together when the upstream stream ends.
    #[instrument(skip(self, messages, tools, on_text), fields(model = %self.config.default_model))]
    pub async fn chat_stream(
        &self,
        messages: &[Message],
        tools: Option<&[ToolDefinitionParam]>,
        mut on_text: impl FnMut(&str),
    ) -> Result<AssistantMessage> {
        let body = ChatRequest {
            model: &self.config.default_model,
            messages,
            tools,
            tool_choice: tools.filter(|t| !t.is_empty()).map(|_| "auto"),
            max_tokens: self.config.max_tokens,
            temperature: self.config.temperature,
            stream: true,
        };
        debug!(messages = messages.len(), "sending streaming chat request");

        let mut acc = StreamAccumulator::default();
        if let Some(http) = &self.http {
            let url = format!("{}{CHAT_PATH}", self.config.base_url.trim_end_matches('/'));
            let req = http.post(url);
            let req = if self.config.api_key.is_empty() {
                req
            } else {
                req.bearer_auth(&self.config.api_key)
            };
            let resp = req
                .json(&body)
                .send()
                .await
                .context("HTTP request to chat gateway failed")
                .map_err(|e| AgentError::Inference(e.to_string()))?;
            if !resp.status().is_success() {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AgentError::Inference(format!(
                    "HTTP chat gateway returned {status}: {text}"
                )));
            }
            let mut stream = resp.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk
                    .context("error reading streaming response body")
                    .map_err(|e| AgentError::Inference(e.to_string()))?;
                if acc.feed(&chunk, &mut on_text)? {
                    break;
                }
            }
        } else {
            let sse = tokio::time::timeout(CHAT_TIMEOUT, omp_chat(&body))
                .await
                .map_err(|_| AgentError::Inference("OMP auth gateway timed out".into()))?
                .map_err(|e| AgentError::Inference(format!("OMP auth gateway: {e:#}")))?;
            if !acc.feed(sse.as_bytes(), &mut on_text)? {
                return Err(AgentError::Inference(
                    "OMP auth gateway returned an incomplete stream".into(),
                ));
            }
        }
        Ok(acc.finish())
    }
}

#[derive(Serialize)]
struct OmpRequest<'a> {
    id: u64,
    path: &'static str,
    body: &'a ChatRequest<'a>,
}

#[derive(Deserialize)]
struct OmpReady {
    ready: bool,
}

#[derive(Deserialize)]
struct OmpResponse {
    id: u64,
    status: u16,
    body: serde_json::Value,
    encoding: Option<String>,
}

async fn omp_chat(body: &ChatRequest<'_>) -> anyhow::Result<String> {
    anyhow::ensure!(body.model == OMP_MODEL, "only {OMP_MODEL} is allowed");
    // OMP 19.8 also discovers ambient extensions in stdio despite the flag.
    // Keep repository config/hooks out of its cwd and suppress configured
    // extension paths and cross-model retries; the user's OMP home is trusted.
    let dir = tempfile::tempdir()?;
    let cwd = tokio::fs::canonicalize(dir.path()).await?;
    let overlay = "gateway.yml";
    tokio::fs::write(
        cwd.join(overlay),
        "extensions: []\nretry:\n  modelFallback: false\n",
    )
    .await?;
    // stdio has no per-request cancel message. One child per completion lets
    // dropping a request cancel its worker without affecting concurrent calls.
    let mut child = Command::new("omp")
        .args(["auth-gateway", "stdio", "--no-extensions"])
        .current_dir(&cwd)
        .env("PWD", &cwd)
        .env("PI_CONFIG_FILES", overlay)
        .env_remove("LITELLM_BASE_URL")
        .env_remove("LITELLM_API_KEY")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("could not start `omp auth-gateway stdio`; check that omp is installed")?;
    let stdin = child.stdin.take().expect("OMP stdin is piped");
    let stdout = child.stdout.take().expect("OMP stdout is piped");
    let sse = omp_exchange(stdin, BufReader::new(stdout), body).await?;
    let status = child.wait().await?;
    anyhow::ensure!(status.success(), "child failed: {status}");
    Ok(sse)
}

async fn omp_exchange(
    mut stdin: impl AsyncWrite + Unpin,
    mut stdout: impl AsyncBufRead + Unpin,
    body: &ChatRequest<'_>,
) -> anyhow::Result<String> {
    let ready: OmpReady = omp_frame(&mut stdout)
        .await
        .context("waiting for readiness")?;
    anyhow::ensure!(ready.ready, "child did not become ready");
    let mut request = serde_json::to_vec(&OmpRequest {
        id: 1,
        path: OMP_CHAT_PATH,
        body,
    })?;
    request.push(b'\n');
    stdin.write_all(&request).await?;
    drop(stdin);

    let response: OmpResponse = omp_frame(&mut stdout).await.context("reading completion")?;
    anyhow::ensure!(response.id == 1, "mismatched completion response ID");
    if !(200..300).contains(&response.status) {
        let detail = response
            .body
            .pointer("/error/message")
            .or_else(|| response.body.get("message"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("completion failed");
        anyhow::bail!("returned {}: {detail}", response.status);
    }
    anyhow::ensure!(response.encoding.is_none(), "unexpected completion encoding");
    match response.body {
        serde_json::Value::String(sse) => Ok(sse),
        _ => anyhow::bail!("expected a streamed completion"),
    }
}

async fn omp_frame<T: DeserializeOwned>(stdout: &mut (impl AsyncBufRead + Unpin)) -> anyhow::Result<T> {
    let mut line = Vec::new();
    stdout
        .take(MAX_OMP_FRAME + 1)
        .read_until(b'\n', &mut line)
        .await?;
    anyhow::ensure!(
        line.len() as u64 <= MAX_OMP_FRAME,
        "stdio frame exceeds 32 MiB"
    );
    anyhow::ensure!(
        line.ends_with(b"\n"),
        "child closed its output before sending a frame"
    );
    serde_json::from_slice(&line).context("invalid stdio frame")
}

/// Reassembles OpenAI-style SSE chat deltas shared by both transports.
#[derive(Default)]
struct StreamAccumulator {
    partial: Vec<u8>,
    content: String,
    tool_acc: BTreeMap<usize, (String, String, String)>, // (id, name, args)
}

impl StreamAccumulator {
    /// Buffer only an incomplete line, including any partial UTF-8 character.
    /// Return true on the stream's `[DONE]` marker.
    fn feed(&mut self, bytes: &[u8], on_text: &mut impl FnMut(&str)) -> Result<bool> {
        for part in bytes.split_inclusive(|&b| b == b'\n') {
            if !part.ends_with(b"\n") {
                self.partial.extend_from_slice(part);
                break;
            }
            let done = if self.partial.is_empty() {
                self.line(part, on_text)?
            } else {
                let mut line = std::mem::take(&mut self.partial);
                line.extend_from_slice(part);
                let done = self.line(&line, on_text)?;
                line.clear();
                self.partial = line;
                done
            };
            if done {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn line(&mut self, line: &[u8], on_text: &mut impl FnMut(&str)) -> Result<bool> {
        let Some(data) = line.strip_prefix(b"data:") else {
            return Ok(false);
        };
        if data.trim_ascii() == b"[DONE]" {
            return Ok(true);
        }
        let Ok(chunk) = serde_json::from_slice::<ChatChunk>(data) else {
            return Ok(false);
        };
        if let Some(error) = chunk.error {
            return Err(AgentError::Inference(error.message));
        }
        let Some(choice) = chunk.choices.into_iter().next() else {
            return Ok(false);
        };
        if let Some(text) = choice.delta.content.filter(|text| !text.is_empty()) {
            on_text(&text);
            self.content.push_str(&text);
        }
        for tc in choice.delta.tool_calls.into_iter().flatten() {
            let slot = self.tool_acc.entry(tc.index).or_default();
            if let Some(id) = tc.id {
                slot.0 = id;
            }
            if let Some(FunctionDelta { name, arguments }) = tc.function {
                if let Some(name) = name {
                    slot.1 = name;
                }
                if let Some(args) = arguments {
                    slot.2.push_str(&args);
                }
            }
        }
        Ok(false)
    }

    fn finish(self) -> AssistantMessage {
        let tool_calls: Vec<ToolCall> = self
            .tool_acc
            .into_values()
            .filter(|(_, name, _)| !name.is_empty())
            .map(|(id, name, arguments)| ToolCall {
                id,
                kind: "function".into(),
                function: FunctionCall { name, arguments },
            })
            .collect();

        AssistantMessage {
            role: "assistant".into(),
            content: (!self.content.is_empty()).then_some(self.content),
            tool_calls: (!tool_calls.is_empty()).then_some(tool_calls),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(env: &[(&str, &str)]) -> Result<LiteLlmConfig> {
        LiteLlmConfig::from_lookup(|key| {
            Ok(env
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_owned()))
        })
    }

    #[test]
    fn defaults_to_grok_and_can_override_a_dotenv_endpoint() {
        let default = config(&[]).unwrap();
        assert_eq!(default.base_url, "omp://local");
        assert_eq!(default.default_model, "litellm/unified/grok-4.7");
        let forced = config(&[
            ("AGENTX_GATEWAY", "omp"),
            ("LITELLM_BASE_URL", "https://example.test"),
            ("LITELLM_API_KEY", "http-key"),
            ("AGENT_MODEL", "other-model"),
        ])
        .unwrap();
        assert_eq!(forced.base_url, default.base_url);
        assert_eq!(forced.default_model, default.default_model);
        assert!(forced.api_key.is_empty());
    }

    #[test]
    fn honors_explicit_endpoints_without_cross_provider_fallback() {
        let litellm = config(&[
            ("LITELLM_BASE_URL", "https://example.test/prefix/v1/"),
            ("LITELLM_API_KEY", "http-key"),
            ("AGENT_MODEL", "configured-model"),
        ])
        .unwrap();
        assert_eq!(litellm.base_url, "https://example.test/prefix/v1");
        assert_eq!(litellm.api_key, "http-key");
        assert_eq!(litellm.default_model, "configured-model");

        let ollama = config(&[
            ("AGENTX_GATEWAY", "ollama"),
            ("LITELLM_BASE_URL", "https://example.test"),
            ("LITELLM_API_KEY", "http-key"),
        ])
        .unwrap();
        assert_eq!(ollama.base_url, "http://127.0.0.1:11434/v1");
        assert_eq!(ollama.default_model, "qwen4:latest");
        assert!(ollama.api_key.is_empty());

        let custom = config(&[
            ("AGENTX_GATEWAY", "ollama"),
            ("OLLAMA_BASE_URL", "http://127.0.0.1:1111/v1/"),
            ("AGENT_MODEL", "qwen-custom"),
        ])
        .unwrap();
        assert_eq!(custom.base_url, "http://127.0.0.1:1111/v1");
        assert_eq!(custom.default_model, "qwen-custom");
        assert!(config(&[("LITELLM_BASE_URL", "")]).is_err());
        assert!(config(&[("AGENTX_GATEWAY", "auto")]).is_err());
    }

    #[tokio::test]
    async fn decodes_buffered_omp_stream_and_preserves_protocol_errors() {
        let chat = ChatRequest {
            model: OMP_MODEL,
            messages: &[Message::user("synthetic request")],
            tools: None,
            tool_choice: None,
            max_tokens: 8,
            temperature: 0.0,
            stream: true,
        };
        let (writer, server_input) = tokio::io::duplex(4096);
        let stream = "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\ndata: [DONE]\n\n";
        let reply = format!(
            "{{\"ready\":true}}\n{}\n",
            serde_json::json!({"id":1,"status":200,"body":stream})
        );
        let sse = omp_exchange(writer, reply.as_bytes(), &chat)
            .await
            .unwrap();
        let mut wire_request = String::new();
        BufReader::new(server_input)
            .read_line(&mut wire_request)
            .await
            .unwrap();
        let request: serde_json::Value = serde_json::from_str(&wire_request).unwrap();
        assert_eq!(request["path"], "/v1/chat/completions");
        assert_eq!(request["body"]["model"], OMP_MODEL);
        assert_eq!(request["body"]["stream"], true);
        let mut acc = StreamAccumulator::default();
        assert!(acc.feed(sse.as_bytes(), &mut |_| {}).unwrap());
        assert_eq!(acc.finish().content.as_deref(), Some("OK"));

        let bad = b"{\"ready\":true}\n{\"id\":1,\"status\":429,\"body\":{\"error\":{\"message\":\"rate limited\"}}}\n";
        let err = omp_exchange(tokio::io::sink(), bad.as_slice(), &chat)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "returned 429: rate limited");
    }

    #[test]
    fn preserves_unicode_split_over_chunks_and_surfaces_sse_errors() {
        let line = "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\r\n\r\n";
        let split = line.find('好').unwrap() + 1;
        let mut text = String::new();
        let mut sink = |s: &str| text.push_str(s);
        let mut acc = StreamAccumulator::default();
        acc.feed(&line.as_bytes()[..split], &mut sink).unwrap();
        acc.feed(&line.as_bytes()[split..], &mut sink).unwrap();
        let error = acc.feed(
            b"data: {\"error\":{\"message\":\"provider error\"}}\n\n",
            &mut sink,
        );
        assert!(matches!(error, Err(AgentError::Inference(msg)) if msg == "provider error"));
        assert_eq!(text, "你好");
    }

    #[tokio::test]
    #[ignore = "requires an authorized OMP Grok 4.7 account and makes one billed completion"]
    async fn live_omp_grok() {
        let mut cfg = config(&[]).unwrap();
        cfg.max_tokens = 8;
        let mut text = String::new();
        let reply = LiteLlmClient::new(cfg)
            .chat_stream(&[Message::user("Reply with exactly OK.")], None, |s| {
                text.push_str(s)
            })
            .await
            .unwrap();
        assert_eq!(text.trim(), "OK");
        assert_eq!(reply.content.as_deref(), Some(text.as_str()));
    }

    #[test]
    fn accumulates_split_frames_and_tool_args() {
        let mut acc = StreamAccumulator::default();
        let mut text = String::new();
        let mut sink = |s: &str| text.push_str(s);

        // Stream split mid-frame across chunk boundaries, with a tool call whose
        // JSON arguments arrive in fragments and a trailing keep-alive + [DONE].
        let chunks = [
            "data: {\"choices\":[{\"delta\":{\"content\":\"Hel",
            "lo\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"p\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"x\\\"}\"}}]}}]}\n\n",
            ": keep-alive\n\ndata: [DONE]\n\n",
        ];
        for c in chunks {
            acc.feed(c.as_bytes(), &mut sink).unwrap();
        }

        assert_eq!(text, "Hello world");
        let msg = acc.finish();
        assert_eq!(msg.content.as_deref(), Some("Hello world"));
        let tcs = msg.tool_calls.expect("tool calls");
        assert_eq!(tcs.len(), 1);
        assert_eq!(tcs[0].id, "call_1");
        assert_eq!(tcs[0].function.name, "read");
        assert_eq!(tcs[0].function.arguments, r#"{"p":"x"}"#);
    }
}
