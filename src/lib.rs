//! Uzda: a minimal runtime. Manifest -> model -> trace. One binary, stateless by default.
#![forbid(unsafe_code)]

/// A poisoned lock means a panic elsewhere, not corrupt data: the maps stay consistent.
fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Test-only one-shot model endpoint. Accepts a single request, captures its JSON
/// body, and replies with the given SSE payload so model-boundary behaviour can be
/// exercised without a network service.
#[cfg(test)]
mod netmock {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    pub async fn mock_model(
        sse: &'static str,
    ) -> (String, tokio::task::JoinHandle<serde_json::Value>) {
        let (endpoint, raw) = mock_model_raw(sse).await;
        let parsed =
            tokio::spawn(async move { serde_json::from_slice(&raw.await.unwrap()).unwrap() });
        (endpoint, parsed)
    }

    pub async fn mock_model_raw(sse: &'static str) -> (String, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut data = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                let n = sock.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
                if let Some(end) = find(&data, b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
                    let clen = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if data.len() >= end + 4 + clen {
                        break;
                    }
                }
            }
            let body =
                find(&data, b"\r\n\r\n").map_or_else(Vec::new, |end| data[end + 4..].to_vec());
            let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";
            let _ = sock.write_all(head.as_bytes()).await;
            if !sse.is_empty() {
                let chunk = format!("{:x}\r\n{}\r\n", sse.len(), sse);
                let _ = sock.write_all(chunk.as_bytes()).await;
            }
            let _ = sock.write_all(b"0\r\n\r\n").await;
            let _ = sock.flush().await;
            body
        });
        (format!("http://{addr}/v1/chat/completions"), handle)
    }

    fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
        hay.windows(needle.len()).position(|w| w == needle)
    }
}

// ===== Runtime budgets =====
//
// Every hard limit lives here so the blast radius of one number is visible in
// one place. Each constant notes what it protects against.
mod budget {
    use std::time::Duration;

    /// Bytes of tool output kept in the trace. Protects the trace from a chatty command.
    pub const MAX_OUTPUT: usize = 32 * 1024;
    /// Combined live bytes per process. Bounds terminal output without limiting it to the trace prefix.
    pub const LIVE_CAP: usize = 8 * 1024 * 1024;
    /// Bytes per live chunk and maximum buffered fragment of a parallel output line.
    pub const LIVE_CHUNK: usize = 8 * 1024;
    /// Pending terminal events. Applies backpressure when stderr is slow.
    pub const LIVE_QUEUE: usize = 32;
    /// Tool calls executed per reply. Bounds fan-out from one model message.
    pub const MAX_CALLS: usize = 16;
    /// Bytes accepted for one query or injected message. Bounds request memory.
    pub const MAX_QUERY: usize = 64 * 1024;
    /// Bytes of a trace file. Guards against an unbounded trace on disk.
    pub const MAX_TRACE: u64 = 8 * 1024 * 1024;
    /// Total bytes read through manifest include tags; bounds nested and repeated imports.
    pub const MAX_INCLUDES: u64 = 8 * 1024 * 1024;
    /// Concurrent tool processes. Bounds external load from parallel calls.
    pub const TOOL_SLOTS: usize = 8;
    /// Frames kept for SSE replay. Bounds per-session memory.
    pub const REPLAY: usize = 256;
    /// Messages a live session accepts before rejecting new ones. Bounds memory
    /// and keeps backpressure visible to participants as a 429.
    pub const INBOX: usize = 64;
    /// Characters of reconstructed context before percent trimming. Bounds prompt size.
    pub const CONTEXT_CHARS: usize = 128 * 1024;
    /// Attempts to allocate a fresh trace id. Bounds collision retries.
    pub const ID_TRIES: usize = 64;
    /// Wall-clock budget for one model request. Bounds a hung stream.
    pub const MODEL_TIMEOUT: Duration = Duration::from_secs(120);
    /// Traces listing cache TTL. Bounds directory scans on a busy listing endpoint.
    pub const LISTING_TTL: Duration = Duration::from_secs(2);
    /// Bytes of one model response body and of accumulated tool-call arguments.
    /// Guards memory against a runaway or hostile stream.
    pub const MAX_RESPONSE: usize = 1024 * 1024;
    /// Bytes of a tool call name. Guards the schema and trace maps from absurd names.
    pub const MAX_CALL_NAME: usize = 1024;
    /// Characters kept from a provider's HTTP error body for diagnostics.
    pub const ERROR_PREVIEW: usize = 500;
    /// Total time to read diagnostic text after receiving an HTTP error status.
    pub const ERROR_PREVIEW_TIMEOUT: Duration = Duration::from_millis(250);
    /// Bytes of a skill instruction file. Guards against loading a huge file into context.
    pub const MAX_SKILL: u64 = 1024 * 1024;
    /// Longest stage name; leaves room for the reserved transfer_to_ prefix.
    pub const STAGE_NAME: usize = 52;
    /// Turns kept by the brief history mode. Keeps a short rolling window.
    pub const BRIEF_TURNS: usize = 10;
    /// Longest manifest name (stage, tool, skill) in bytes.
    /// Keeps ids readable and traceable.
    pub const NAME: usize = 64;
    /// Consecutive model failures before the turn gives up. Bounds a retry storm.
    pub const MAX_ERRORS: u32 = 3;
    /// Base delay between model retries in milliseconds, multiplied by the attempt.
    /// Bounds busy looping.
    pub const BACKOFF_MS: u64 = 400;
    /// Consecutive empty replies before answering with no_answer. Bounds empty loops.
    pub const MAX_STALLS: u32 = 2;
    /// Characters of a finish reason kept in the trace. Keeps the note short.
    pub const REASON: usize = 200;
    /// Traces returned by the listing endpoint. Bounds the response and scan cost.
    pub const TRACES: usize = 100;
    /// Concurrent model streams. One keeps provider load and cost predictable.
    pub const MODEL_SLOTS: usize = 1;
    /// TCP/TLS connect timeout for the model client. Bounds connection hangs.
    pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
    /// Inline YAML scalar width. Keeps long trace messages off the header line.
    pub const TRACE_INLINE_CHARS: usize = 100;
    /// Maximum recursive matcher states for one pattern validation. Bounds pathological work.
    pub const PATTERN_STEPS: usize = 100_000;
}

// ===== Errors: one vocabulary for the whole HTTP boundary =====
mod fail {
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};

    #[derive(Debug)]
    pub enum Error {
        BadRequest(String),
        Unauthorized,
        Forbidden,
        NotFound,
        Conflict,
        TooLarge,
        InboxFull,
        Invalid(String),
        Io(std::io::Error),
    }

    pub type Result<T> = std::result::Result<T, Error>;

    impl From<std::io::Error> for Error {
        fn from(e: std::io::Error) -> Self {
            Self::Io(e)
        }
    }

    impl IntoResponse for Error {
        fn into_response(self) -> Response {
            let (status, message) = match self {
                Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
                Self::Unauthorized => (StatusCode::UNAUTHORIZED, "token required".to_string()),
                Self::Forbidden => (StatusCode::FORBIDDEN, "host not allowed".to_string()),
                Self::NotFound => (StatusCode::NOT_FOUND, "not found".to_string()),
                Self::Conflict => (
                    StatusCode::CONFLICT,
                    "session is already active".to_string(),
                ),
                Self::TooLarge => (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "payload too large".to_string(),
                ),
                Self::InboxFull => (
                    StatusCode::TOO_MANY_REQUESTS,
                    "message queue full".to_string(),
                ),
                Self::Invalid(m) => (StatusCode::UNPROCESSABLE_ENTITY, m),
                Self::Io(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    (StatusCode::NOT_FOUND, "not found".to_string())
                }
                Self::Io(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            };
            (status, message).into_response()
        }
    }
}

// ===== YAML emission =====
mod yaml {
    fn plain_ok(s: &str) -> bool {
        if s.is_empty() || s.trim() != s || s.contains('\n') {
            return false;
        }
        if s.chars().any(|c| c.is_control() || block_control(c)) {
            return false;
        }
        if s.starts_with([
            '-', '?', ':', ',', '[', ']', '{', '}', '#', '&', '*', '!', '|', '>', '\'', '"', '%',
            '@', '`', '.', '=',
        ]) {
            return false;
        }
        if s.contains(": ") || s.ends_with(':') || s.contains(" #") {
            return false;
        }
        if s.as_bytes()
            .windows(2)
            .any(|w| w[0] == b':' && w[1].is_ascii_digit())
        {
            return false;
        }
        let low = s.to_ascii_lowercase();
        if matches!(
            low.as_str(),
            "true"
                | "false"
                | "null"
                | "yes"
                | "no"
                | "on"
                | "off"
                | "y"
                | "n"
                | "~"
                | ".inf"
                | "-.inf"
                | ".nan"
        ) {
            return false;
        }
        if low.starts_with("0x") || low.starts_with("0o") || low.starts_with("0b") {
            return false;
        }
        if s.parse::<f64>().is_ok() || s.chars().all(|c| c.is_ascii_digit() || c == '_') {
            return false;
        }
        true
    }

    pub fn quote(s: &str) -> String {
        let j = serde_json::to_string(s).expect("a string always serializes");
        escape_separators(&j)
    }

    pub fn escape_separators(j: &str) -> String {
        let special = |c: char| {
            matches!(
                c,
                '\u{7f}'
                    ..='\u{9f}' | '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
            )
        };
        if !j.chars().any(special) {
            return j.to_owned();
        }
        let mut out = String::with_capacity(j.len());
        for c in j.chars() {
            if special(c) {
                out.push_str(&format!("\\u{:04x}", c as u32));
            } else {
                out.push(c);
            }
        }
        out
    }

    pub fn block_control(c: char) -> bool {
        (c.is_control() && !matches!(c, '\n' | '\t'))
            || matches!(
                c,
                '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
            )
    }

    pub fn key(s: &str) -> std::borrow::Cow<'_, str> {
        if s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            && plain_ok(s)
        {
            s.into()
        } else {
            quote(s).into()
        }
    }

    pub fn scalar(s: &str, indent: usize) -> String {
        let long = s.len() > crate::budget::TRACE_INLINE_CHARS
            && s.chars().nth(crate::budget::TRACE_INLINE_CHARS).is_some();
        if !long && plain_ok(s) {
            return s.to_owned();
        }
        if (long || s.contains('\n'))
            && !s.chars().any(block_control)
            && s.bytes().any(|b| b != b'\n')
        {
            let (head, body) = match s.strip_suffix('\n') {
                Some(b) if b.ends_with('\n') => ("|+", b),
                Some(b) => ("|", b),
                None => ("|-", s),
            };
            let pad = " ".repeat(indent);
            let mut out = head.to_owned();
            if s.starts_with([' ', '\t', '\n']) {
                // Trace keys are indented two columns less than their block contents.
                out.push('2');
            }
            for line in body.split('\n') {
                out.push('\n');
                out.push_str(&pad);
                out.push_str(line);
            }
            out
        } else {
            quote(s)
        }
    }
}

// ===== File includes =====
mod include {
    use anyhow::{Context, bail};
    use serde::de::DeserializeOwned;
    use serde_saphyr::{IncludeResolveError, InputSource, ResolvedInclude, options};
    use std::fs::File;
    use std::io::Read;
    use std::path::{Component, Path};

    pub fn read(path: &Path, limit: u64) -> anyhow::Result<String> {
        let load = || -> anyhow::Result<String> {
            if !path.metadata()?.is_file() {
                bail!("not a regular file");
            }
            let mut text = String::new();
            File::open(path)?
                .take(limit + 1)
                .read_to_string(&mut text)?;
            if text.len() as u64 > limit {
                bail!("file exceeds {limit} bytes");
            }
            Ok(text)
        };
        load().with_context(|| path.display().to_string())
    }

    pub fn file_ref(root: &Path, spec: &str) -> anyhow::Result<std::path::PathBuf> {
        target(root, root, spec, "!file")
    }

    fn target(
        root: &Path,
        dir: &Path,
        spec: &str,
        tag: &str,
    ) -> anyhow::Result<std::path::PathBuf> {
        let relative = Path::new(spec);
        if relative.as_os_str().is_empty()
            || relative
                .components()
                .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
        {
            bail!("{tag} requires a relative path without '..': {spec:?}");
        }
        let root = root
            .canonicalize()
            .with_context(|| format!("{tag} {spec:?}: root directory"))?;
        let path = dir
            .join(relative)
            .canonicalize()
            .with_context(|| format!("{tag} {spec:?}"))?;
        if !path.starts_with(&root) {
            bail!("{tag} target is outside the root: {spec:?}");
        }
        if !path.is_file() {
            bail!("{tag} target is not a regular file: {spec:?}");
        }
        Ok(path)
    }

    pub fn parse_manifest<T: DeserializeOwned>(
        text: &str,
        root: &Path,
        file: &Path,
    ) -> anyhow::Result<T> {
        // The YAML library's strict tag mode rejects application tags before Serde can decode !file.
        parse_with(text, root, Some(file), crate::budget::MAX_INCLUDES, false)
    }

    pub fn parse<T: DeserializeOwned>(text: &str, root: &Path, file: &Path) -> anyhow::Result<T> {
        parse_with(text, root, Some(file), crate::budget::MAX_INCLUDES, true)
    }

    #[cfg(unix)]
    pub fn chat(text: &str, root: &Path) -> anyhow::Result<String> {
        parse_with(text, root, None, crate::budget::MAX_QUERY as u64, true)
    }

    fn parse_with<T: DeserializeOwned>(
        text: &str,
        root: &Path,
        file: Option<&Path>,
        mut remaining: u64,
        reject_unsupported_tags: bool,
    ) -> anyhow::Result<T> {
        let root = root.to_owned();
        let file = file.map(Path::to_owned);
        let opts = options! { reject_unsupported_tags: reject_unsupported_tags }
            .with_include_resolver(move |req| {
                let mut resolve = || -> anyhow::Result<ResolvedInclude> {
                    let from = req.from_id.map(Path::new).or(file.as_deref());
                    let dir = from.and_then(Path::parent).unwrap_or(&root);
                    let path = target(&root, dir, req.spec, "!include")?;
                    if file.as_ref() == Some(&path) {
                        bail!("cyclic !include: {}", path.display());
                    }
                    let text = read(&path, remaining)?;
                    remaining -= text.len() as u64;
                    let is_yaml = matches!(
                        path.extension().and_then(|s| s.to_str()),
                        Some("yaml" | "yml")
                    );
                    let text = if file.is_some() && is_yaml {
                        text
                    } else {
                        crate::yaml::quote(&text)
                    };
                    let id = path.to_str().context("!include path is not UTF-8")?;
                    Ok(ResolvedInclude::new(id, id, InputSource::Text(text)))
                };
                resolve().map_err(|e| IncludeResolveError::Message(format!("{e:#}")))
            });
        Ok(serde_saphyr::from_str_with_options(text, opts)?)
    }
}

// ===== Manifest =====
pub mod manifest {
    use crate::budget::NAME;
    use anyhow::bail;
    use serde::Deserialize;
    use std::collections::HashMap;
    use std::time::Duration;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Manifest {
        #[serde(default)]
        pub model: Option<Model>,
        #[serde(default)]
        pub prompts: Vec<PromptDef>,
        #[serde(default)]
        pub messages: Vec<MessageDef>,
        #[serde(default)]
        pub skills: Vec<SkillDef>,
        #[serde(default)]
        pub cmds: Vec<ToolDef>,
        #[serde(default)]
        pub url: Option<String>,
        #[serde(default)]
        pub models: Vec<ModelProfile>,
        #[serde(default)]
        pub stages: Vec<StageDef>,
        #[serde(default)]
        pub budget: Limits,
        #[serde(default)]
        pub params: Option<ParamsSpec>,
    }

    #[derive(Default, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct Model {
        #[serde(default)]
        pub url: String,
        #[serde(default = "default_name")]
        pub name: String,
        #[serde(default)]
        pub reasoning: Option<bool>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ModelProfile {
        pub name: String,
        #[serde(default = "default_name")]
        pub id: String,
        pub params: Option<ParamsSpec>,
    }

    /// Generation parameters. Every field is optional; `temperature` defaults to
    /// 0.0 at request time for reproducible runs on small models.
    #[derive(Clone, Default, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ModelParams {
        #[serde(default)]
        pub temperature: Option<f64>,
        #[serde(default)]
        pub seed: Option<i64>,
        #[serde(default)]
        pub top_p: Option<f64>,
        #[serde(default)]
        pub max_tokens: Option<u64>,
        #[serde(default)]
        pub reasoning: Option<bool>,
    }

    impl ModelParams {
        pub fn over(self, base: &Self) -> Self {
            Self {
                temperature: self.temperature.or(base.temperature),
                seed: self.seed.or(base.seed),
                top_p: self.top_p.or(base.top_p),
                max_tokens: self.max_tokens.or(base.max_tokens),
                reasoning: self.reasoning.or(base.reasoning),
            }
        }
    }

    /// A reference is resolved when loading a harness, not when parsing the manifest.
    pub struct FileRef {
        path: String,
        confined: bool,
    }

    impl FileRef {
        fn tagged(path: String) -> Self {
            Self {
                path,
                confined: true,
            }
        }

        fn legacy(path: String) -> Self {
            Self {
                path,
                confined: false,
            }
        }

        pub fn legacy_path(&self) -> Option<&str> {
            (!self.confined).then_some(self.path.as_str())
        }

        pub fn resolve(&self, root: &std::path::Path) -> anyhow::Result<std::path::PathBuf> {
            crate::include::file_ref(root, &self.path)
        }
    }

    impl From<&str> for FileRef {
        fn from(path: &str) -> Self {
            Self::legacy(path.into())
        }
    }

    #[derive(Deserialize)]
    enum FileTag {
        #[serde(rename = "file")]
        File(String),
    }

    impl<'de> Deserialize<'de> for FileRef {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum Repr {
                Tagged(FileTag),
                Legacy(String),
            }
            Ok(match Repr::deserialize(d)? {
                Repr::Tagged(FileTag::File(path)) => Self::tagged(path),
                Repr::Legacy(path) => Self::legacy(path),
            })
        }
    }

    // Keep references as paths until the harness is loaded.
    pub enum ParamsSpec {
        Inline(ModelParams),
        File(FileRef),
    }

    impl<'de> Deserialize<'de> for ParamsSpec {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            #[serde(untagged, deny_unknown_fields)]
            enum Repr {
                Inline(ModelParams),
                Legacy { path: String },
                Tagged(FileTag),
            }
            Ok(match Repr::deserialize(d)? {
                Repr::Tagged(FileTag::File(path)) => Self::File(FileRef::tagged(path)),
                Repr::Legacy { path } => Self::File(FileRef::legacy(path)),
                Repr::Inline(params) => Self::Inline(params),
            })
        }
    }

    fn default_name() -> String {
        "default".to_string()
    }

    pub struct PromptDef {
        pub name: String,
        pub path: Option<FileRef>,
        pub text: Option<String>,
        pub policy: String,
    }

    impl<'de> Deserialize<'de> for PromptDef {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum Text {
                File(FileTag),
                Inline(String),
            }
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Fields {
                name: String,
                path: Option<String>,
                #[serde(alias = "val")]
                text: Option<Text>,
                #[serde(default = "pin")]
                policy: String,
            }
            let f = Fields::deserialize(d)?;
            let (path, text) = match (f.path, f.text) {
                (Some(path), None) => (Some(FileRef::legacy(path)), None),
                (None, Some(Text::File(FileTag::File(path)))) => {
                    (Some(FileRef::tagged(path)), None)
                }
                (None, Some(Text::Inline(text))) => (None, Some(text)),
                _ => {
                    return Err(serde::de::Error::custom(
                        "specify exactly one of path or text",
                    ));
                }
            };
            Ok(Self {
                name: f.name,
                path,
                text,
                policy: f.policy,
            })
        }
    }

    fn pin() -> String {
        "pin".to_string()
    }

    pub struct MessageDef {
        pub name: String,
        pub source: MessageSource,
    }

    pub enum MessageSource {
        File(FileRef),
        Inline(Vec<crate::trace::StoredEntry>),
    }

    impl<'de> Deserialize<'de> for MessageDef {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            #[derive(Deserialize)]
            #[serde(untagged, deny_unknown_fields)]
            enum Repr {
                File { name: String, path: String },
                Value { name: String, val: Source },
            }
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum Source {
                Tagged(FileTag),
                Inline(Vec<crate::trace::StoredEntry>),
            }
            let (name, source) = match Repr::deserialize(d)? {
                Repr::File { name, path } => (name, MessageSource::File(FileRef::legacy(path))),
                Repr::Value {
                    name,
                    val: Source::Inline(records),
                } => (name, MessageSource::Inline(records)),
                Repr::Value {
                    name,
                    val: Source::Tagged(FileTag::File(path)),
                } => (name, MessageSource::File(FileRef::tagged(path))),
            };
            Ok(Self { name, source })
        }
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct SkillDef {
        #[serde(default)]
        pub name: String,
        pub instr: FileRef,
        #[serde(default)]
        pub desc: String,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct ToolDef {
        #[serde(default)]
        pub name: String,
        pub run: String,
        #[serde(default, deserialize_with = "argv_template")]
        pub argv: Option<Vec<String>>,
        #[serde(default)]
        pub desc: String,
        #[serde(default = "default_timeout", deserialize_with = "de_timeout")]
        pub timeout: Duration,
        #[serde(default)]
        pub schema: Option<FileRef>,
        #[serde(default)]
        pub shell: bool,
        #[serde(default)]
        pub uid: Option<u32>,
        #[serde(default)]
        pub gid: Option<u32>,
    }

    fn default_timeout() -> Duration {
        Duration::from_secs(30)
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum TimeoutRepr {
        Secs(u64),
        Text(String),
    }

    fn de_timeout<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let text = match TimeoutRepr::deserialize(d)? {
            TimeoutRepr::Secs(n) => return Ok(Duration::from_secs(n)),
            TimeoutRepr::Text(s) => s,
        };
        parse_dur(&text).map_err(serde::de::Error::custom)
    }

    fn parse_dur(s: &str) -> Result<Duration, String> {
        let s = s.trim();
        let (num, mul) = if let Some(n) = s.strip_suffix("ms") {
            (n, 1)
        } else if let Some(n) = s.strip_suffix('s') {
            (n, 1000)
        } else if let Some(n) = s.strip_suffix('m') {
            (n, 60_000)
        } else {
            (s, 1000)
        };
        num.trim()
            .parse::<u64>()
            .ok()
            .and_then(|n| n.checked_mul(mul))
            .map(Duration::from_millis)
            .ok_or_else(|| format!("invalid duration \"{s}\""))
    }

    #[derive(Clone, Copy, Default, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum Kind {
        #[default]
        #[serde(rename = "string")]
        Str,
        Number,
        Integer,
        Boolean,
    }

    impl Kind {
        pub fn label(self) -> &'static str {
            match self {
                Self::Str => "string",
                Self::Number => "number",
                Self::Integer => "integer",
                Self::Boolean => "boolean",
            }
        }

        pub fn matches(self, v: &serde_json::Value) -> bool {
            match self {
                Self::Str => v.is_string(),
                Self::Number => v.is_number(),
                Self::Integer => v.as_i64().is_some() || v.as_u64().is_some(),
                Self::Boolean => v.is_boolean(),
            }
        }
    }

    #[derive(Clone)]
    pub struct Param {
        pub name: String,
        pub desc: String,
        pub kind: Kind,
        pub required: bool,
        pub default: Option<serde_json::Value>,
        pub enum_values: Option<Vec<serde_json::Value>>,
        pub pattern: Option<String>,
        pub max_length: Option<usize>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    pub struct ObjectSchema {
        #[serde(rename = "type")]
        object: ObjectType,
        properties: std::collections::BTreeMap<String, Property>,
        #[serde(default)]
        required: Vec<String>,
        additional_properties: bool,
        #[serde(rename = "$schema")]
        dialect: Option<String>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum ObjectType {
        Object,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, rename_all = "camelCase")]
    struct Property {
        #[serde(rename = "type")]
        kind: Kind,
        #[serde(default)]
        description: String,
        default: Option<serde_json::Value>,
        #[serde(rename = "enum")]
        enum_values: Option<Vec<serde_json::Value>>,
        pattern: Option<String>,
        max_length: Option<usize>,
    }

    impl ObjectSchema {
        pub fn into_params(self) -> anyhow::Result<Vec<Param>> {
            let ObjectType::Object = self.object;
            if self
                .dialect
                .as_deref()
                .is_some_and(|d| d != "https://json-schema.org/draft/2020-12/schema")
            {
                bail!("unsupported JSON Schema dialect");
            }
            if self.additional_properties {
                bail!("additionalProperties must be false");
            }
            let mut required = std::collections::HashSet::new();
            for name in &self.required {
                if !self.properties.contains_key(name) || !required.insert(name.as_str()) {
                    bail!("required: unknown or duplicate property {name:?}");
                }
            }
            Ok(self
                .properties
                .into_iter()
                .map(|(name, p)| Param {
                    required: required.contains(name.as_str()),
                    name,
                    desc: p.description,
                    kind: p.kind,
                    default: p.default,
                    enum_values: p.enum_values,
                    pattern: p.pattern,
                    max_length: p.max_length,
                })
                .collect())
        }
    }

    fn argv_template<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Option<Vec<String>>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Template {
            Line(String),
            Tokens(Vec<String>),
        }
        Option::<Template>::deserialize(d)?
            .map(|template| match template {
                Template::Line(line) => {
                    crate::argv::split_args(&line).map_err(serde::de::Error::custom)
                }
                Template::Tokens(tokens) => Ok(tokens),
            })
            .transpose()
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct StageDef {
        #[serde(default)]
        pub name: String,
        pub desc: String,
        #[serde(default)]
        pub prompt: Vec<String>,
        #[serde(default)]
        pub calls: Vec<String>,
        #[serde(default)]
        pub skills: Vec<String>,
        #[serde(default)]
        pub next: Vec<String>,
        #[serde(default)]
        pub history: Option<HistorySpec>,
        #[serde(default)]
        pub params: Option<ParamsSpec>,
        #[serde(default)]
        pub model: Option<String>,
        #[serde(default = "default_finish")]
        pub finish: bool,
    }

    fn default_finish() -> bool {
        false
    }

    #[derive(Deserialize)]
    #[serde(untagged, deny_unknown_fields)]
    pub enum HistorySpec {
        Alias(String),
        Policy {
            #[serde(default)]
            r#use: Option<FileRef>,
            #[serde(default)]
            mode: Option<String>,
            #[serde(default)]
            turns: Option<usize>,
            #[serde(default)]
            percent: Option<usize>,
        },
    }

    #[derive(Deserialize, Clone, Copy)]
    #[serde(deny_unknown_fields)]
    pub struct Limits {
        #[serde(default = "default_turns")]
        pub turns: u64,
        #[serde(default)]
        pub time: Option<u64>,
    }

    fn default_turns() -> u64 {
        30
    }

    impl Default for Limits {
        fn default() -> Self {
            Self {
                turns: default_turns(),
                time: None,
            }
        }
    }

    pub fn valid_name(n: &str) -> bool {
        !n.is_empty()
            && n.len() <= NAME
            && n.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    }

    pub fn uniq<'a, T>(
        items: &'a [T],
        name: impl Fn(&'a T) -> &'a str,
        section: &str,
    ) -> anyhow::Result<HashMap<&'a str, &'a T>> {
        let mut map = HashMap::new();
        for it in items {
            let n = name(it);
            if !valid_name(n) {
                bail!("{section}: name \"{n}\" must be ascii letters, digits, _ or - (1..{NAME})");
            }
            if map.insert(n, it).is_some() {
                bail!("{section}: duplicate name \"{n}\"");
            }
        }
        Ok(map)
    }

    pub fn refs<V>(names: &[String], known: &HashMap<&str, V>, field: &str) -> anyhow::Result<()> {
        for n in names {
            if !known.contains_key(n.as_str()) {
                bail!("{field}: unknown name \"{n}\"");
            }
        }
        Ok(())
    }
}

// ===== Trace =====
pub mod trace {
    use crate::budget::{ID_TRIES, MAX_TRACE};
    use crate::fail::{self, Error};
    use crate::yaml;
    use serde::{Deserialize, Serialize};
    use std::path::PathBuf;
    use tokio::fs::OpenOptions;
    use tokio::io::AsyncWriteExt;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum Entry {
        User(UserText),
        Model(String),
        Reasoning(String),
        Call(CallRecord),
        Result(ResultRecord),
        System(String),
        Stage(String),
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    pub enum CallRecord {
        Structured {
            name: String,
            args: serde_json::Value,
        },
        Legacy(String),
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    pub enum ResultRecord {
        Structured {
            name: String,
            ok: bool,
            output: String,
        },
        Legacy(String),
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub(super) enum StoredTool {
        Call(CallRecord),
        Result(ResultRecord),
    }

    #[derive(Deserialize)]
    #[serde(untagged, deny_unknown_fields)]
    pub(super) enum StoredEntry {
        Tool {
            tool: CompletedTool,
        },
        KeyedTool {
            tool: NamedTool,
        },
        Split {
            #[serde(alias = "tool")]
            tools: StoredTool,
        },
        Legacy(Entry),
    }

    #[derive(Deserialize)]
    pub(super) struct CompletedTool {
        name: String,
        #[serde(flatten)]
        result: ToolOutcome,
    }

    #[derive(Deserialize)]
    pub(super) struct NamedTool {
        #[serde(flatten)]
        tools: std::collections::BTreeMap<String, ToolOutcome>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ToolOutcome {
        args: serde_json::Value,
        ok: bool,
        output: String,
        #[serde(default)]
        batch: Option<usize>,
    }

    pub fn command_text(args: &serde_json::Value) -> Option<&str> {
        let map = args.as_object()?;
        if map.len() == 1 {
            map.get("args")?.as_str()
        } else {
            None
        }
    }

    pub fn tool_yaml(
        name: &str,
        args: &serde_json::Value,
        ok: bool,
        output: &str,
        batch: usize,
    ) -> String {
        use std::fmt::Write as _;
        // Keep malformed string arguments distinct from valid command input.
        let (mut record, pad) = if args.is_string() {
            (
                format!("- tool:\n    name: {}\n", yaml::quote(name)),
                "    ",
            )
        } else {
            (format!("- tool:\n    {}:\n", yaml::key(name)), "      ")
        };
        let args = command_text(args).map_or_else(
            || yaml::escape_separators(&args.to_string()),
            |text| yaml::scalar(text, pad.len() + 2),
        );
        let _ = writeln!(record, "{pad}args: {args}\n{pad}ok: {ok}");
        if batch > 1 {
            let _ = writeln!(record, "{pad}batch: {batch}");
        }
        let _ = writeln!(
            record,
            "{pad}output: {}",
            yaml::scalar(output, pad.len() + 2)
        );
        record
    }

    pub fn parse_records(text: &str) -> Result<Vec<Entry>, String> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let mut records = Vec::new();
        let mut offset: usize = 0;
        let mut start: usize = 0;
        let mut body = None;
        for line in text.split_inclusive('\n') {
            if let Some(at) = body
                && line.starts_with("- ")
            {
                records.push(StoredEntry::Legacy(streamed_model(
                    &text[at..offset.saturating_sub(1).max(at)],
                )));
                body = None;
                start = offset;
            }
            if model_header(line) {
                parse_chunk(&text[start..offset], &mut records)?;
                body = Some(offset + line.len());
            }
            offset += line.len();
        }
        if let Some(at) = body {
            records.push(StoredEntry::Legacy(streamed_model(&text[at..])));
        } else {
            parse_chunk(&text[start..], &mut records)?;
        }
        decode_records(records)
    }

    fn parse_chunk(text: &str, records: &mut Vec<StoredEntry>) -> Result<(), String> {
        if text.trim().is_empty() {
            return Ok(());
        }
        let mut parsed: Vec<StoredEntry> = serde_saphyr::from_str_with_options(
            text,
            serde_saphyr::options! { reject_unsupported_tags: true },
        )
        .map_err(|e| e.to_string())?;
        records.append(&mut parsed);
        Ok(())
    }

    pub(super) fn decode_records(records: Vec<StoredEntry>) -> Result<Vec<Entry>, String> {
        let mut entries = Vec::new();
        let mut results = Vec::new();
        let mut remaining = 0;
        for record in records {
            let tool = match record {
                StoredEntry::Tool { tool } => Some(tool),
                StoredEntry::KeyedTool { tool } => {
                    let mut tools = tool.tools.into_iter();
                    let (name, result) = tools.next().ok_or("missing tool name")?;
                    if tools.next().is_some() {
                        return Err("a tool record must contain exactly one name".into());
                    }
                    let mut result = result;
                    if let serde_json::Value::String(text) = result.args {
                        result.args = serde_json::json!({"args": text});
                    }
                    Some(CompletedTool { name, result })
                }
                StoredEntry::Split { tools } => {
                    remaining = 0;
                    entries.append(&mut results);
                    entries.push(match tools {
                        StoredTool::Call(call) => Entry::Call(call),
                        StoredTool::Result(result) => Entry::Result(result),
                    });
                    None
                }
                StoredEntry::Legacy(entry) => {
                    remaining = 0;
                    entries.append(&mut results);
                    entries.push(entry);
                    None
                }
            };
            if let Some(CompletedTool { name, result }) = tool {
                if let Some(batch) = result.batch {
                    if batch < 2 || remaining != 0 {
                        return Err("invalid tool batch".into());
                    }
                    remaining = batch;
                }
                entries.push(Entry::Call(CallRecord::Structured {
                    name: name.clone(),
                    args: result.args,
                }));
                results.push(Entry::Result(ResultRecord::Structured {
                    name,
                    ok: result.ok,
                    output: result.output,
                }));
                remaining = remaining.saturating_sub(1);
                if remaining == 0 {
                    entries.append(&mut results);
                }
            }
        }
        // A crash can leave only the first complete records of the final batch.
        entries.append(&mut results);
        Ok(entries)
    }

    #[cfg(test)]
    fn interrupted(entries: &[Entry]) -> Vec<Entry> {
        use std::collections::{HashMap, VecDeque};
        let mut active = vec![false; entries.len()];
        let mut stack = Vec::new();
        let mut named: HashMap<&str, VecDeque<usize>> = HashMap::new();
        for (i, entry) in entries.iter().enumerate() {
            match entry {
                Entry::Call(call) => {
                    active[i] = true;
                    stack.push(i);
                    if let CallRecord::Structured { name, .. } = call {
                        named.entry(name).or_default().push_back(i);
                    }
                }
                Entry::Result(ResultRecord::Legacy(_)) => {
                    while stack.last().is_some_and(|&i| !active[i]) {
                        stack.pop();
                    }
                    if let Some(i) = stack.pop() {
                        active[i] = false;
                    }
                }
                Entry::Result(ResultRecord::Structured { name, .. }) => {
                    if let Some(queue) = named.get_mut(name.as_str()) {
                        while let Some(i) = queue.pop_front() {
                            if active[i] {
                                active[i] = false;
                                break;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        active
            .into_iter()
            .enumerate()
            .filter(|(_, active)| *active)
            .map(|(i, _)| match &entries[i] {
                Entry::Call(CallRecord::Structured { name, .. }) => {
                    Entry::Result(ResultRecord::Structured {
                        name: name.clone(),
                        ok: false,
                        output: "interrupted".into(),
                    })
                }
                _ => Entry::Result(ResultRecord::Legacy("interrupted".into())),
            })
            .collect()
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(untagged)]
    pub enum UserText {
        Plain(String),
        From { from: String, text: String },
    }

    impl Entry {
        pub fn text(&self) -> std::borrow::Cow<'_, str> {
            use std::borrow::Cow;
            match self {
                Self::User(UserText::Plain(t))
                | Self::User(UserText::From { text: t, .. })
                | Self::Model(t)
                | Self::Reasoning(t)
                | Self::System(t)
                | Self::Stage(t)
                | Self::Call(CallRecord::Legacy(t))
                | Self::Result(ResultRecord::Legacy(t))
                | Self::Result(ResultRecord::Structured { output: t, .. }) => Cow::Borrowed(t),
                Self::Call(CallRecord::Structured { name, args }) => {
                    Cow::Owned(format!("{name}({args})"))
                }
            }
        }

        pub fn yaml(&self) -> String {
            match self {
                Self::User(UserText::Plain(t)) => format!("- user: {}", yaml::scalar(t, 4)),
                Self::User(UserText::From { from, text }) => {
                    format!(
                        "- user:\n    from: {}\n    text: {}",
                        yaml::scalar(from, 6),
                        yaml::scalar(text, 6)
                    )
                }
                Self::Model(t) => {
                    // A standalone record has no streaming separator to remove.
                    format!("- model: {}", yaml::quote(t))
                }
                Self::Reasoning(t) => format!("- reasoning: {}", yaml::scalar(t, 4)),
                Self::Call(CallRecord::Legacy(t)) => {
                    format!("- tool:\n    call: {}", yaml::scalar(t, 6))
                }
                Self::Result(ResultRecord::Legacy(t)) => {
                    format!("- tool:\n    result: {}", yaml::scalar(t, 6))
                }
                Self::Call(CallRecord::Structured { name, args }) => {
                    let args = yaml::escape_separators(&args.to_string());
                    format!(
                        "- tool:\n    call:\n      name: {}\n      args: {args}",
                        yaml::quote(name)
                    )
                }
                Self::Result(ResultRecord::Structured { name, ok, output }) => {
                    format!(
                        "- tool:\n    result:\n      name: {}\n      ok: {}\n      output: {}",
                        yaml::scalar(name, 8),
                        ok,
                        yaml::scalar(output, 8)
                    )
                }
                Self::System(t) => format!("- system: {}", yaml::scalar(t, 4)),
                Self::Stage(t) => format!("- stage: {}", yaml::scalar(t, 4)),
            }
        }
    }

    #[derive(Clone, Copy)]
    pub struct Palette(pub bool);

    impl Palette {
        #[cfg(test)]
        pub fn write(
            self,
            entry: &Entry,
            record: &str,
            mut out: impl std::io::Write,
        ) -> std::io::Result<()> {
            let (key, color) = match entry {
                Entry::User(_) => ("- user:", "36"),
                Entry::Model(_) => ("- model:", "32"),
                Entry::Call(_) | Entry::Result(_) => ("- tool:", "33"),
                Entry::System(_) => ("- system:", "35"),
                Entry::Stage(_) => ("- stage:", "35"),
                Entry::Reasoning(_) => ("- reasoning:", "35"),
            };
            if self.0
                && let Some(body) = record.strip_prefix(key)
            {
                self.label(key, color, &mut out)?;
                out.write_all(body.as_bytes())
            } else {
                out.write_all(record.as_bytes())
            }
        }

        pub fn tools(self, records: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
            if !self.0 {
                return out.write_all(records.as_bytes());
            }
            for line in records.split_inclusive('\n') {
                if let Some(body) = line.strip_prefix("- tool:") {
                    self.label("- tool:", "33", &mut out)?;
                    out.write_all(body.as_bytes())?;
                } else {
                    out.write_all(line.as_bytes())?;
                }
            }
            Ok(())
        }

        pub fn label(
            self,
            key: &str,
            color: &str,
            mut out: impl std::io::Write,
        ) -> std::io::Result<()> {
            if self.0 {
                write!(out, "\x1b[{color}m{key}\x1b[0m")
            } else {
                out.write_all(key.as_bytes())
            }
        }

        /// Writes a YAML record while styling its role and Markdown message body.
        /// The underlying YAML text is unchanged except for terminal ANSI bytes.
        pub fn yaml_record(
            self,
            entry: &Entry,
            record: &str,
            mut out: impl std::io::Write,
        ) -> std::io::Result<()> {
            let key = match entry {
                Entry::User(_) => "- user:",
                Entry::Model(_) => "- model:",
                Entry::Reasoning(_) => "- reasoning:",
                Entry::Call(_) | Entry::Result(_) => "- tool:",
                Entry::System(_) => "- system:",
                Entry::Stage(_) => "- stage:",
            };
            let records = record.trim_start_matches('\n');
            let Some(body) = records.strip_prefix(key) else {
                return out.write_all(record.as_bytes());
            };
            out.write_all(&record.as_bytes()[..record.len() - records.len()])?;
            let color = match entry {
                Entry::User(_) => "36",
                Entry::Model(_) => "32",
                Entry::Reasoning(_) | Entry::System(_) | Entry::Stage(_) => "35",
                Entry::Call(_) | Entry::Result(_) => "33",
            };
            self.label(key, color, &mut out)?;
            if self.0
                && matches!(
                    entry,
                    Entry::User(_) | Entry::Model(_) | Entry::Reasoning(_)
                )
            {
                markdown_body(body, &mut out)
            } else {
                out.write_all(body.as_bytes())
            }
        }
    }

    fn markdown_body(body: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
        let mut fence = 0;
        for line in body.split_inclusive('\n') {
            let trimmed = line.trim_start();
            let ticks = trimmed.bytes().take_while(|&b| b == b'`').count();
            if fence != 0 || ticks >= 3 {
                out.write_all(line.as_bytes())?;
                if fence == 0 {
                    fence = ticks;
                } else if ticks >= fence && trimmed[ticks..].trim().is_empty() {
                    fence = 0;
                }
            } else {
                markdown_line(line, &mut out)?;
            }
        }
        Ok(())
    }

    // A terminal view of common Markdown spans. Keep the source characters so
    // cursor positions and the unstyled transcript stay identical.
    pub fn markdown_line(mut text: &str, mut out: impl std::io::Write) -> std::io::Result<()> {
        let body = text.trim_start();
        let hashes = body.bytes().take_while(|&b| b == b'#').count();
        if (1..=6).contains(&hashes) && body[hashes..].starts_with(' ') {
            return write!(out, "\x1b[1;36m{text}\x1b[0m");
        }
        while let Some(i) = text.find(['*', '`']) {
            out.write_all(&text.as_bytes()[..i])?;
            text = &text[i..];
            let (mark, style) = if text.starts_with('`') {
                ("`", "33")
            } else if text.starts_with("**") {
                ("**", "1")
            } else {
                ("*", "3")
            };
            let rest = &text[mark.len()..];
            if let Some(end) = rest.find(mark).filter(|&n| n != 0) {
                let len = mark.len() * 2 + end;
                write!(out, "\x1b[{style}m{}\x1b[0m", &text[..len])?;
                text = &text[len..];
            } else {
                out.write_all(mark.as_bytes())?;
                text = rest;
            }
        }
        out.write_all(text.as_bytes())
    }

    #[cfg(test)]
    pub fn render(
        entries: &[Entry],
        markdown: bool,
        palette: Palette,
        mut out: impl std::io::Write,
    ) -> std::io::Result<()> {
        let mut i = 0;
        while i < entries.len() {
            let start = i;
            if matches!(entries[i], Entry::Call(CallRecord::Structured { .. })) {
                let batch = entries[i..]
                    .iter()
                    .take_while(|entry| matches!(entry, Entry::Call(CallRecord::Structured { .. })))
                    .count();
                let (calls, rest) = entries[i..].split_at(batch);
                if let Some(results) = rest.get(..batch)
                    && calls.iter().zip(results).all(|(call, result)| matches!((call, result),
                        (Entry::Call(CallRecord::Structured { name, .. }), Entry::Result(ResultRecord::Structured { name: result_name, .. })) if name == result_name))
                {
                    for (index, (call, result)) in calls.iter().zip(results).enumerate() {
                        if let (Entry::Call(CallRecord::Structured { name, args }), Entry::Result(ResultRecord::Structured { ok, output, .. })) = (call, result) {
                            let line = tool_yaml(name, args, *ok, output, if index == 0 { batch } else { 0 });
                            if markdown {
                                palette.label("## Tool", "1;33", &mut out)?;
                                writeln!(out, "\n")?;
                                for row in line.lines() {
                                    writeln!(out, "    {row}")?;
                                }
                                writeln!(out)?;
                            } else {
                                palette.tools(&line, &mut out)?;
                            }
                        }
                    }
                    i += 2 * batch;
                    continue;
                }
                i += batch;
            } else {
                i += 1;
            }
            for entry in &entries[start..i] {
                if !markdown {
                    palette.write(entry, &entry.yaml(), &mut out)?;
                    writeln!(out)?;
                    continue;
                }
                let (role, style) = match entry {
                    Entry::User(_) => ("User", "1;36"),
                    Entry::Model(_) => ("Model", "1;32"),
                    Entry::Call(_) | Entry::Result(_) => ("Tools", "1;33"),
                    Entry::System(_) => ("System", "1;35"),
                    Entry::Stage(_) => ("Stage", "1;35"),
                    Entry::Reasoning(_) => ("Reasoning", "1;35"),
                };
                palette.label(&format!("## {role}"), style, &mut out)?;
                writeln!(out, "\n")?;
                match entry {
                    Entry::User(UserText::Plain(text))
                    | Entry::Model(text)
                    | Entry::Reasoning(text)
                        if !text
                            .chars()
                            .any(|c| c.is_control() && !matches!(c, '\n' | '\t')) =>
                    {
                        if palette.0 {
                            markdown_body(text, &mut out)?;
                        } else {
                            out.write_all(text.as_bytes())?;
                        }
                        writeln!(out)?;
                    }
                    _ => {
                        for line in entry.yaml().split('\n') {
                            writeln!(out, "    {line}")?;
                        }
                    }
                }
                writeln!(out)?;
            }
        }
        out.flush()
    }

    #[cfg(test)]
    mod record_tests {
        use super::*;
        use serde_json::json;

        fn call(name: &str, args: serde_json::Value) -> Entry {
            Entry::Call(CallRecord::Structured {
                name: name.into(),
                args,
            })
        }
        fn result(name: &str) -> Entry {
            Entry::Result(ResultRecord::Structured {
                name: name.into(),
                ok: true,
                output: "ok".into(),
            })
        }
        #[tokio::test]
        async fn streamed_scalar_preserves_each_flushed_prefix_and_following_record()
        -> anyhow::Result<()> {
            let path = std::env::temp_dir();
            let mut trace = Trace::create_in(&path)
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let path = path.join(format!("{}.yaml", trace.id));
            let result = async {
                let mut writer = ModelScalar::default();
                let mut expected = String::new();
                for fragment in [
                    "\n",
                    "  He",
                    "llo 世界",
                    "\\u0000",
                    "\r\n\n",
                    "- user: not a record",
                    "\n",
                ] {
                    writer.append(&mut trace, fragment).await?;
                    expected.push_str(fragment);
                    let raw = tokio::fs::read_to_string(&path).await?;
                    let decoded: Vec<serde_json::Value> = serde_saphyr::from_str(&raw)?;
                    if expected.starts_with("\n  He") {
                        assert!(
                            decoded[0]["model"]
                                .as_str()
                                .is_some_and(|s| s.starts_with("\n  He"))
                        );
                    }
                    assert!(!raw.contains(r"\u0020"));
                    assert_eq!(
                        parse_records(&raw),
                        Ok(vec![Entry::Model(expected.clone())])
                    );
                }
                let user = Entry::User(UserText::Plain("next".into()));
                trace.push(user.clone()).await?;
                let raw = tokio::fs::read_to_string(&path).await?;
                assert_eq!(parse_records(&raw), Ok(vec![Entry::Model(expected), user]));
                Ok::<(), anyhow::Error>(())
            }
            .await;
            tokio::fs::remove_file(path).await?;
            result
        }

        #[test]
        fn transfer_requires_a_result_after_the_call() {
            let transfer = "transfer_to_next";
            let mut entries = vec![result(transfer), call(transfer, json!({}))];
            assert_eq!(stage(&entries, "first", |_| true), "first");
            entries.push(result(transfer));
            assert_eq!(stage(&entries, "first", |_| true), "next");
        }

        #[test]
        fn structured_and_legacy_roundtrip() {
            let entries = vec![
                call(
                    "read,}]",
                    json!({"path":"a #", "nested":[1, true, null, {"quoted":"\"\n\r\u{2028}\u{2029}\u{0085}\0", "number":"0123", "trailing":"x\n\n"}]}),
                ),
                call("bad", json!("{invalid")),
                Entry::Result(ResultRecord::Structured {
                    name: "read,}]".into(),
                    ok: true,
                    output: "first\nsecond\n\n".into(),
                }),
                Entry::Call(CallRecord::Legacy("old()".into())),
                Entry::Result(ResultRecord::Legacy("done".into())),
            ];
            let text = entries
                .iter()
                .map(|e| format!("{}\n", e.yaml()))
                .collect::<String>();
            assert_eq!(parse_records(&text).unwrap(), entries);
            assert_eq!(
                parse_records("- call: old()\n- result: done\n").unwrap(),
                entries[3..]
            );
            assert!(parse_records("- call: [broken").is_err());
        }
        #[test]
        fn tool_blocks_round_trip_as_standard_yaml_in_batch_order() -> std::io::Result<()> {
            let entries = vec![
                call("run", json!({"args": "ls"})),
                call("run", json!({"args": "pwd"})),
                Entry::Result(ResultRecord::Structured {
                    name: "run".into(),
                    ok: true,
                    output: "first\nsecond\n".into(),
                }),
                result("run"),
            ];
            let mut out = Vec::new();
            render(&entries, false, Palette(false), &mut out)?;
            let out = String::from_utf8_lossy(&out);
            assert!(out.starts_with(concat!(
                "- tool:\n    run:\n      args: ls\n",
                "      ok: true\n      batch: 2\n      output: |\n        first\n        second\n"
            )));
            let raw: Vec<serde_json::Value> =
                serde_saphyr::from_str(&out).map_err(std::io::Error::other)?;
            assert_eq!(raw.len(), 2);
            assert_eq!(raw[0]["tool"]["run"]["output"], "first\nsecond\n");
            assert_eq!(parse_records(&out), Ok(entries));
            assert_eq!(
                parse_records("- tool: {name: print, args: {}, ok: true, output: hi}\n"),
                parse_records("- tool: {print: {args: {}, ok: true, output: hi}}\n")
            );
            assert_eq!(
                parse_records("- tools: {call: old()}\n- tools: {result: done}\n"),
                parse_records("- call: old()\n- result: done\n")
            );
            Ok(())
        }

        #[test]
        fn command_args_round_trip_without_nested_args() -> anyhow::Result<()> {
            let command = "  printf one\nprintf two";
            let args = json!({"args": command});
            let line = tool_yaml("run", &args, true, "ok", 0);
            let raw: Vec<serde_json::Value> = serde_saphyr::from_str(&line)?;
            assert_eq!(raw[0]["tool"]["run"]["args"], command);
            assert_eq!(
                parse_records(&line),
                Ok(vec![call("run", args), result("run")])
            );
            let invalid = json!("invalid arguments");
            let line = tool_yaml("run", &invalid, false, "invalid", 0);
            assert_eq!(
                parse_records(&line).map(|entries| entries[0].clone()),
                Ok(call("run", invalid))
            );
            Ok(())
        }

        #[test]
        fn pairing_name_order_and_nearest_legacy() {
            let entries = vec![
                call("a", json!({})),
                call("b", json!({})),
                call("a", json!({})),
                result("a"),
                Entry::Result(ResultRecord::Legacy("legacy".into())),
                result("missing"),
            ];
            assert_eq!(
                interrupted(&entries),
                vec![Entry::Result(ResultRecord::Structured {
                    name: "b".into(),
                    ok: false,
                    output: "interrupted".into()
                })]
            );
        }
        #[test]
        fn markdown_view_styles_spans_without_changing_the_trace() -> std::io::Result<()> {
            let entry = Entry::Model("# Heading\n**bold** and *italic* with `code`".into());
            let mut plain = Vec::new();
            render(
                std::slice::from_ref(&entry),
                true,
                Palette(false),
                &mut plain,
            )?;
            assert_eq!(
                plain,
                b"## Model\n\n# Heading\n**bold** and *italic* with `code`\n\n"
            );
            let mut styled = Vec::new();
            render(
                std::slice::from_ref(&entry),
                true,
                Palette(true),
                &mut styled,
            )?;
            let styled = String::from_utf8_lossy(&styled);
            for span in [
                "\x1b[1;36m# Heading",
                "\x1b[1m**bold**",
                "\x1b[3m*italic*",
                "\x1b[33m`code`",
            ] {
                assert!(styled.contains(span), "missing style for {span:?}");
            }
            let mut yaml = Vec::new();
            render(
                std::slice::from_ref(&entry),
                false,
                Palette(false),
                &mut yaml,
            )?;
            assert_eq!(yaml, format!("{}\n", entry.yaml()).as_bytes());
            Ok(())
        }

        #[test]
        fn literal_blocks_preserve_indent_and_chomping() {
            let ordinary = yaml::scalar("one\ntwo\n", 4);
            let parsed: Vec<String> = serde_saphyr::from_str(&format!("- {ordinary}\n"))
                .expect("literal block scalar must be valid YAML");
            assert_eq!(parsed, ["one\ntwo\n"]);
            for (text, header) in [
                ("one\ntwo", "|-"),
                ("one\ntwo\n", "|"),
                ("one\ntwo\n\n", "|+"),
                ("  one\n two\n", "|2"),
                ("\n\tindented", "|-2"),
                ("  \\u0041\n\n", "|+2"),
            ] {
                let entry = Entry::Reasoning(text.into());
                let encoded = format!("{}\n- system: next\n", entry.yaml());
                assert!(encoded.starts_with(&format!("- reasoning: {header}\n")));
                let ordinary: Vec<Entry> = serde_saphyr::from_str(&encoded).unwrap();
                assert_eq!(ordinary[0], entry, "{encoded}");
                assert_eq!(
                    parse_records(&encoded),
                    Ok(vec![entry, Entry::System("next".into())]),
                    "{encoded}"
                );
            }
        }

        #[test]
        fn hash_at_end_is_not_plain() {
            let encoded = yaml::scalar("a #", 4);
            let parsed: Vec<String> = serde_saphyr::from_str(&format!("- {encoded}\n")).unwrap();
            assert_eq!(parsed, ["a #"]);
        }

        #[test]
        fn view_never_synthesises_interrupted_for_a_live_call() {
            let entries = vec![call("slow", json!({"path": "x"}))];
            let text = format!("{}\n", entries[0].yaml());
            let path = std::env::temp_dir().join(format!(
                "uzda-view-{}-{}.yaml",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            std::fs::write(&path, &text).unwrap();
            let (got, _, _) = read_file(&path, "view").unwrap();
            let _ = std::fs::remove_file(&path);
            assert_eq!(got, entries);
            assert!(!got.iter().any(|e| matches!(e, Entry::Result(_))));
        }
    }

    pub fn valid_id(id: &str) -> bool {
        id.len() == 8
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }

    #[derive(Deserialize)]
    #[serde(try_from = "String")]
    pub struct TraceId(pub String);

    impl TryFrom<String> for TraceId {
        type Error = String;

        fn try_from(s: String) -> Result<Self, String> {
            if valid_id(&s) {
                Ok(Self(s))
            } else {
                Err("id: expected 8 hex chars".to_string())
            }
        }
    }

    fn fresh_id() -> String {
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        use std::time::{SystemTime, UNIX_EPOCH};
        let mut h = RandomState::new().build_hasher();
        h.write_u128(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        );
        format!("{:08x}", h.finish() as u32)
    }

    pub fn traces_dir() -> std::io::Result<PathBuf> {
        // Additive override for process runners. HOME remains unchanged because
        // providers and tools may legitimately depend on the user's home.
        if let Some(dir) = std::env::var_os("UZDA_TRACE_DIR") {
            return Ok(PathBuf::from(dir));
        }
        let home = std::env::var("HOME")
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::NotFound, "HOME is not set"))?;
        Ok(PathBuf::from(home).join(".uzda").join("traces"))
    }

    pub fn trace_path(id: &str) -> fail::Result<PathBuf> {
        Ok(traces_dir()?.join(format!("{id}.yaml")))
    }

    async fn read_raw_entries(id: &str) -> fail::Result<(Vec<Entry>, u64, bool)> {
        let path = trace_path(id)?;
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || read_file(&path, &id))
            .await
            .map_err(|e| Error::Io(std::io::Error::other(format!("trace reader: {e}"))))?
    }

    /// Read a trace file from disk without synthesising anything. Used by the
    /// trace viewer: a call without a recorded result stays unmatched.
    fn read_file(path: &std::path::Path, id: &str) -> fail::Result<(Vec<Entry>, u64, bool)> {
        use std::io::Read;
        let file = std::fs::File::open(path)?;
        let mut bytes = Vec::new();
        file.take(MAX_TRACE + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_TRACE {
            return Err(Error::TooLarge);
        }
        let text =
            String::from_utf8(bytes).map_err(|e| Error::Invalid(format!("trace {id}: {e}")))?;
        let entries =
            parse_records(&text).map_err(|e| Error::Invalid(format!("trace {id}: {e}")))?;
        let open = text
            .lines()
            .rev()
            .find(|line| line.starts_with("- "))
            .is_some_and(model_header);
        Ok((
            entries,
            text.len() as u64,
            open || (!text.is_empty() && !text.ends_with('\n')),
        ))
    }

    pub async fn read_entries(id: &str) -> fail::Result<Vec<Entry>> {
        Ok(read_raw_entries(id).await?.0)
    }

    pub struct Trace {
        pub id: String,
        pub file: tokio::fs::File,
        pub entries: Vec<Entry>,
        pub(crate) len: u64,

        pub broken: bool,
        pub(crate) open_scalar: bool,
    }

    // The separator belongs to the following record, not to model text.
    const MODEL_HEADER: &str = "- model: |2\n";

    fn model_header(line: &str) -> bool {
        matches!(
            line.trim_end(),
            "- model: |2" | "- model: |" | "- model: | # uzda-stream"
        )
    }

    #[derive(Default)]
    pub struct ModelScalar {
        open: bool,
        line_start: bool,
        buffer: String,
    }

    impl ModelScalar {
        pub async fn append(&mut self, trace: &mut Trace, text: &str) -> std::io::Result<&str> {
            use std::fmt::Write as _;
            self.buffer.clear();
            if text.is_empty() {
                return Ok(&self.buffer);
            }
            if !self.open {
                self.buffer.push_str(MODEL_HEADER);
                self.line_start = true;
                self.open = true;
                if trace.open_scalar {
                    self.buffer.insert(0, '\n');
                }
                trace.open_scalar = true;
            }
            for c in text.chars() {
                if self.line_start && c != '\n' {
                    self.buffer.push_str("    ");
                }
                if c == '\\' {
                    self.buffer.push_str("\\\\");
                } else if yaml::block_control(c) {
                    let _ = write!(self.buffer, "\\u{:04x}", c as u32);
                } else {
                    self.buffer.push(c);
                }
                self.line_start = c == '\n';
            }
            trace.write(&self.buffer).await?;
            Ok(&self.buffer)
        }
    }

    fn streamed_model(body: &str) -> Entry {
        let mut text = String::with_capacity(body.len());
        for line in body.split_inclusive('\n') {
            let mut rest = line.strip_prefix("    ").unwrap_or(line);
            while let Some(i) = rest.find('\\') {
                text.push_str(&rest[..i]);
                let escape = &rest[i + 1..];
                if let Some(tail) = escape.strip_prefix('\\') {
                    text.push('\\');
                    rest = tail;
                } else if let Some(hex) = escape.strip_prefix('u').and_then(|x| x.get(..4))
                    && let Ok(code) = u32::from_str_radix(hex, 16)
                    && let Some(c) = char::from_u32(code)
                {
                    text.push(c);
                    rest = &escape[5..];
                } else {
                    // A write can stop inside an escape at EOF. Keep that suffix literal.
                    rest = &rest[i..];
                    break;
                }
            }
            text.push_str(rest);
        }
        Entry::Model(text)
    }

    impl Trace {
        pub async fn create() -> fail::Result<Trace> {
            let dir = traces_dir()?;
            let mut builder = tokio::fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            builder.mode(0o700);
            builder.create(&dir).await?;
            Self::create_in(&dir).await
        }

        async fn create_in(dir: &std::path::Path) -> fail::Result<Trace> {
            for _ in 0..ID_TRIES {
                let id = fresh_id();
                let path = dir.join(format!("{id}.yaml"));
                let mut options = OpenOptions::new();
                options.write(true).create_new(true);
                #[cfg(unix)]
                options.mode(0o600);
                match options.open(&path).await {
                    Ok(file) => {
                        return Ok(Trace {
                            id,
                            file,
                            entries: Vec::new(),
                            len: 0,
                            broken: false,
                            open_scalar: false,
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "cannot allocate a trace id",
            )
            .into())
        }

        pub async fn open(id: String) -> fail::Result<Trace> {
            let (entries, len, open_scalar) = read_raw_entries(&id).await?;
            let file = OpenOptions::new()
                .append(true)
                .open(trace_path(&id)?)
                .await?;
            Ok(Trace {
                id,
                file,
                entries,
                len,
                open_scalar,
                broken: false,
            })
        }

        pub async fn push(&mut self, e: Entry) -> std::io::Result<String> {
            let line = format!("{}\n", e.yaml());
            let line = self.append(line).await?;
            self.entries.push(e);
            Ok(line)
        }

        pub(super) async fn append(&mut self, mut line: String) -> std::io::Result<String> {
            if self.open_scalar {
                line.insert(0, '\n');
            }
            self.write(&line).await?;
            self.open_scalar = false;
            Ok(line)
        }

        async fn write(&mut self, line: &str) -> std::io::Result<()> {
            let bytes = line.len() as u64;
            if self.len.saturating_add(bytes) > MAX_TRACE {
                return Err(std::io::Error::other("trace size limit exceeded"));
            }
            self.file.write_all(line.as_bytes()).await?;
            self.file.flush().await?;
            self.len = self.len.saturating_add(bytes);
            Ok(())
        }
    }

    pub fn stage(entries: &[Entry], start: &str, exists: impl Fn(&str) -> bool) -> String {
        let mut stage = start;
        let mut pending = std::collections::HashMap::<&str, usize>::new();
        for entry in entries {
            match entry {
                Entry::Stage(name) if exists(name) => stage = name,
                Entry::Call(CallRecord::Structured { name, .. })
                    if name.starts_with("transfer_to_") =>
                {
                    *pending.entry(name).or_default() += 1;
                }
                Entry::Result(ResultRecord::Structured { name, ok, .. }) => {
                    if let Some(count) = pending.get_mut(name.as_str()).filter(|n| **n > 0) {
                        *count -= 1;
                        if let Some(target) = name.strip_prefix("transfer_to_")
                            && *ok
                            && exists(target)
                        {
                            stage = target;
                        }
                    }
                }
                Entry::User(_) | Entry::Model(_) => pending.clear(),
                _ => {}
            }
        }
        stage.to_owned()
    }
}

// ===== Harness =====
pub mod harness {
    use crate::budget::{BRIEF_TURNS, CONTEXT_CHARS, REASON, STAGE_NAME};
    use crate::manifest::{
        HistorySpec, Manifest, MessageSource, ModelParams, ObjectSchema, Param, ParamsSpec,
        StageDef, refs, uniq, valid_name,
    };
    use crate::trace::Entry;
    use anyhow::{Context, bail};
    use serde_json::{Map, Value, json};
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    pub struct Harness {
        pub dir: PathBuf,
        pub endpoint: String,
        pub model: String,
        pub key: String,
        #[allow(dead_code)]
        pub params: ModelParams,
        pub budget: crate::manifest::Limits,
        pub start: String,
        pub stages: HashMap<String, Stage>,
    }

    pub struct Stage {
        pub system: String,
        pub schemas: Vec<Value>,
        pub tools: HashMap<String, Tool>,
        pub skills: HashMap<String, PathBuf>,
        pub next: Vec<String>,
        pub history: History,
        pub model: Option<String>,
        pub params: ModelParams,
    }

    #[derive(Clone)]
    pub struct Tool {
        pub run: Vec<String>,
        pub timeout: Duration,
        pub shell: bool,
        pub params: Option<Vec<Param>>,
        pub argv: Option<Vec<String>>,
        pub uid: Option<u32>,
        pub gid: Option<u32>,
    }

    #[derive(Default)]
    pub struct History {
        base: Vec<Entry>,
        replace: bool,
        turns: Option<usize>,
        percent: Option<usize>,
        since_user: bool,
    }

    pub struct HistoryWindow<'a> {
        base: &'a [Entry],
        live: &'a [Entry],
        available: usize,
    }

    impl<'a> HistoryWindow<'a> {
        pub fn iter(&self) -> impl Iterator<Item = &'a Entry> + Clone {
            self.base.iter().chain(self.live)
        }
    }

    impl History {
        pub fn metadata(&self, window: &HistoryWindow<'_>) -> Value {
            let kept = window.base.len() + window.live.len();
            json!({
                "mode": if self.replace { "replace" } else { "overlay" },
                "turns": self.turns,
                "percent": self.percent,
                "since_user": self.since_user,
                "kept": kept,
                "dropped": window.available - kept,
            })
        }

        pub fn window<'a>(&'a self, live: &'a [Entry]) -> HistoryWindow<'a> {
            let live = if self.replace { &[][..] } else { live };
            let available = self.base.len() + live.len();
            let mut kept = self.turns.unwrap_or(available).min(available);
            if self.percent.is_some() || self.since_user {
                let mut suffix = self.base.iter().chain(live).rev().peekable();
                let cap = self.percent.map(|p| CONTEXT_CHARS * p / 100);
                let mut used = 0;
                let mut found_user = false;
                let mut accepted = 0;
                while accepted < kept {
                    let Some(&entry) = suffix.peek() else { break };
                    if let Some(cap) = cap {
                        let len = entry.text().chars().count();
                        if accepted != 0 && used + len > cap {
                            break;
                        }
                        used += len;
                    }
                    suffix.next();
                    accepted += 1;
                    if self.since_user && matches!(entry, Entry::User(_)) {
                        found_user = true;
                        break;
                    }
                }
                kept = accepted;
                // A user outside the size/window cut still qualifies this suffix.
                if self.since_user && !found_user && !suffix.any(|e| matches!(e, Entry::User(_))) {
                    kept = 0;
                }
            }
            let start = available - kept;
            HistoryWindow {
                base: &self.base[start.min(self.base.len())..],
                live: &live[start.saturating_sub(self.base.len())..],
                available,
            }
        }
    }

    const ARGS_HINT: &str = "Command line arguments as a single string, like in a terminal. Quotes preserve spaces; * and variables are not expanded.";
    const SHELL_HINT: &str =
        "A shell command line. Pipes, globs and redirects are interpreted by the shell.";
    const ANSWER_RULE: &str = "Send the final answer as plain text.";
    const FACTS_RULE: &str = "Report only what tools actually returned; never invent output.";

    pub fn compile(path: &Path) -> anyhow::Result<Harness> {
        let file = std::fs::canonicalize(path).with_context(|| path.display().to_string())?;
        let dir = file
            .parent()
            .context("manifest has no parent directory")?
            .to_path_buf();
        let text = crate::include::read(&file, crate::budget::MAX_INCLUDES)?;
        let m = crate::include::parse_manifest(&text, &dir, &file)
            .with_context(|| file.display().to_string())?;
        build(m, dir).with_context(|| file.display().to_string())
    }

    fn build(m: Manifest, dir: PathBuf) -> anyhow::Result<Harness> {
        let (url, fallback_id, legacy_reasoning) = match (&m.url, &m.model) {
            (Some(url), None) => (url.as_str(), "default", None),
            (None, Some(model)) if m.models.is_empty() => {
                (model.url.as_str(), model.name.as_str(), model.reasoning)
            }
            (None, _) => bail!("url: missing provider base URL"),
            _ => bail!("url: cannot combine with legacy model section"),
        };
        let url = reqwest::Url::parse(url).context("url")?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            bail!("url: expected an HTTP(S) base URL without a query or fragment");
        }
        if fallback_id.trim().is_empty() {
            bail!("model.name: must not be empty");
        }
        let prompts = uniq(&m.prompts, |p| p.name.as_str(), "prompts")?;
        uniq(&m.messages, |x| x.name.as_str(), "messages")?;
        let skills = uniq(&m.skills, |s| s.name.as_str(), "skills")?;
        let tools = uniq(&m.cmds, |t| t.name.as_str(), "cmds")?;
        let stage_index = uniq(&m.stages, |s| s.name.as_str(), "stages")?;
        for n in stage_index.keys() {
            if n.len() > STAGE_NAME {
                bail!(
                    "stages: name \"{n}\" exceeds {STAGE_NAME} chars (transfer_to_ prefix is reserved)"
                );
            }
        }
        for p in &m.prompts {
            if p.policy != "pin" {
                bail!("prompts[{}].policy: only pin is supported", p.name);
            }
        }
        for n in tools.keys().chain(skills.keys()) {
            if n.starts_with("transfer_to_") || *n == "finish" {
                bail!("name \"{n}\" is reserved");
            }
        }
        for n in tools.keys() {
            if skills.contains_key(n) {
                bail!("name \"{n}\" is used by both a tool and a skill");
            }
        }

        let mut prompt_text = HashMap::new();
        for (n, p) in &prompts {
            let text = match (&p.path, &p.text) {
                (Some(path), None) => path
                    .resolve(&dir)
                    .and_then(|path| crate::include::read(&path, crate::budget::MAX_INCLUDES))
                    .with_context(|| format!("prompts[{n}].path"))?,
                (None, Some(text)) => text.clone(),
                _ => bail!("prompts[{n}]: specify exactly one of path or text"),
            };
            prompt_text.insert(*n, text);
        }
        let mut message_entries = HashMap::new();
        for x in m.messages {
            let entries = match x.source {
                MessageSource::File(path) => path.resolve(&dir).and_then(|p| load_entries(&p)),
                MessageSource::Inline(records) => {
                    crate::trace::decode_records(records).map_err(anyhow::Error::msg)
                }
            }
            .with_context(|| format!("messages[{}]", x.name))?;
            message_entries.insert(x.name, entries);
        }
        let mut skill_paths = HashMap::new();
        for (n, s) in &skills {
            let p = s
                .instr
                .resolve(&dir)
                .with_context(|| format!("skills[{n}].instr"))?;
            if !p.is_file() {
                bail!("skills[{n}].instr: file not found {}", p.display());
            }
            skill_paths.insert(*n, p);
        }
        #[cfg(not(unix))]
        for (n, t) in &tools {
            if t.uid.is_some() || t.gid.is_some() {
                bail!("cmds[{n}]: uid and gid are only supported on Unix");
            }
        }
        let mut tool_defs = HashMap::new();
        for (n, t) in &tools {
            let run = crate::argv::split_args(&t.run)
                .map_err(|error| anyhow::anyhow!("cmds[{n}].run: {error}"))?;
            if run.first().is_none_or(String::is_empty) {
                bail!("cmds[{n}].run: empty command");
            }
            if t.shell && t.schema.is_some() {
                bail!("cmds[{n}]: shell and schema are mutually exclusive");
            }
            let params = t
                .schema
                .as_ref()
                .map(|rel| {
                    let path = rel
                        .resolve(&dir)
                        .with_context(|| format!("cmds[{n}].schema"))?;
                    load_tool_schema(&path, n)
                })
                .transpose()?;
            if params.is_none() && t.argv.is_some() {
                // Without a schema the only interpreted hole is {args}, filled with
                // the model's single argument string. Every other {..} stays literal
                // (e.g. shell or Python braces). Typed {param} holes need a schema.
                bail!("cmds[{n}]: argv requires a schema");
            }
            let mut argv = t.argv.clone();
            let mut run = run;
            if let Some(params) = &params {
                if placeholders(&run[0]).next().is_some() {
                    bail!("cmds[{n}].run: executable cannot contain placeholders");
                }
                let inline = run[1..]
                    .iter()
                    .any(|token| placeholders(token).next().is_some());
                if inline && argv.is_some() {
                    bail!("cmds[{n}]: put placeholders in run or argv, not both");
                }
                if inline {
                    argv = Some(run.split_off(1));
                }
                for name in argv.iter().flatten().flat_map(|token| placeholders(token)) {
                    if !params.iter().any(|param| param.name == name) {
                        bail!("cmds[{n}]: unknown parameter {{{name}}} in run or argv");
                    }
                }
            }
            tool_defs.insert(
                (*n).to_owned(),
                Tool {
                    run,
                    timeout: t.timeout,
                    shell: t.shell,
                    params,
                    argv,
                    uid: t.uid,
                    gid: t.gid,
                },
            );
        }
        for sd in &m.stages {
            refs(&sd.prompt, &prompts, &format!("stages[{}].prompt", sd.name))?;
            refs(&sd.calls, &tools, &format!("stages[{}].calls", sd.name))?;
            refs(&sd.skills, &skills, &format!("stages[{}].skills", sd.name))?;
            refs(&sd.next, &stage_index, &format!("stages[{}].next", sd.name))?;
        }

        let synth;
        let list: &[StageDef] = if m.stages.is_empty() {
            synth = StageDef {
                name: "default".to_string(),
                desc: "Single stage.".to_string(),
                prompt: m.prompts.iter().map(|p| p.name.clone()).collect(),
                calls: m.cmds.iter().map(|t| t.name.clone()).collect(),
                skills: m.skills.iter().map(|s| s.name.clone()).collect(),
                next: Vec::new(),
                history: None,
                model: None,
                params: None,
                finish: false,
            };
            std::slice::from_ref(&synth)
        } else {
            &m.stages
        };

        let mut defaults = load_params(m.params.as_ref(), &dir, "params")?;
        defaults.reasoning = defaults.reasoning.or(legacy_reasoning);
        uniq(&m.models, |p| p.name.as_str(), "models")?;
        let mut profiles = HashMap::new();
        for profile in &m.models {
            if profile.id.trim().is_empty() {
                bail!("models[{}].id: must not be empty", profile.name);
            }
            let label = format!("models[{}].params", profile.name);
            let params = load_params(profile.params.as_ref(), &dir, &label)?;
            profiles.insert(
                profile.name.as_str(),
                (profile.id.as_str(), params.over(&defaults)),
            );
        }
        let (default_id, default_params) = m
            .models
            .first()
            .map(|p| {
                let (id, params) = &profiles[p.name.as_str()];
                (*id, params)
            })
            .unwrap_or((fallback_id, &defaults));

        let mut stages = HashMap::new();
        for sd in list {
            let mut parts: Vec<String> = sd
                .prompt
                .iter()
                .map(|n| prompt_text[n.as_str()].clone())
                .collect();
            parts.push(format!("Current stage: {}. {}", sd.name, sd.desc));
            parts.push(if sd.finish {
                format!("{ANSWER_RULE} Use finish only to signal completion with a short note.")
            } else {
                ANSWER_RULE.to_string()
            });
            if !sd.calls.is_empty() {
                parts.push(FACTS_RULE.to_string());
            }
            let mut schemas = Vec::new();
            for n in &sd.calls {
                let def = tools[n.as_str()];
                let desc = format!("{}\nCommand: {}.", def.desc, def.run);
                schemas.push(schema(n, &desc, tool_params(&tool_defs[n.as_str()])));
            }
            for n in &sd.skills {
                schemas.push(schema(
                    n,
                    &skills[n.as_str()].desc,
                    json!({"type": "object", "properties": {}, "additionalProperties": false}),
                ));
            }
            for n in &sd.next {
                schemas.push(schema(
                    &format!("transfer_to_{n}"),
                    &stage_index[n.as_str()].desc,
                    json!({"type": "object", "properties": {}, "additionalProperties": false}),
                ));
            }

            if sd.finish {
                schemas.push(schema(
                    "finish",
                    "Signal completion with an optional short note.",
                    json!({"type": "object", "properties": {"reason": {"type": "string", "maxLength": REASON}}, "additionalProperties": false}),
                ));
            }

            let history = resolve_history(&sd.history, &message_entries, &dir, &sd.name)?;
            let (id, base) = if let Some(name) = &sd.model {
                let (id, params) = profiles.get(name.as_str()).with_context(|| {
                    format!("stages[{}].model: unknown profile {name:?}", sd.name)
                })?;
                (*id, params)
            } else {
                (default_id, default_params)
            };
            let label = format!("stages[{}].params", sd.name);
            let params = load_params(sd.params.as_ref(), &dir, &label)?.over(base);
            let stage = Stage {
                system: parts.join("\n\n"),
                schemas,
                tools: sd
                    .calls
                    .iter()
                    .map(|n| (n.clone(), tool_defs[n.as_str()].clone()))
                    .collect(),
                skills: sd
                    .skills
                    .iter()
                    .map(|n| (n.clone(), skill_paths[n.as_str()].clone()))
                    .collect(),
                next: sd.next.clone(),
                history,
                model: Some(id.to_owned()),
                params,
            };
            stages.insert(sd.name.clone(), stage);
        }

        Ok(Harness {
            dir,
            endpoint: format!("{}/chat/completions", url.as_str().trim_end_matches('/')),
            model: default_id.to_owned(),
            key: std::env::var("UZDA_API_KEY").unwrap_or_default(),
            params: default_params.clone(),
            budget: m.budget,
            start: list[0].name.clone(),
            stages,
        })
    }

    fn schema(name: &str, desc: &str, params: Value) -> Value {
        let strict = params.get("additionalProperties") == Some(&json!(false))
            && params
                .get("required")
                .and_then(Value::as_array)
                .is_some_and(|required| {
                    params
                        .get("properties")
                        .and_then(Value::as_object)
                        .is_some_and(|properties| {
                            required.len() == properties.len()
                                && properties
                                    .keys()
                                    .all(|key| required.iter().any(|v| v.as_str() == Some(key)))
                        })
                })
            && params
                .get("properties")
                .and_then(Value::as_object)
                .is_some_and(|properties| {
                    properties.values().all(|property| {
                        property.as_object().is_some_and(|fields| {
                            fields.len() == 1
                                && matches!(
                                    fields.get("type").and_then(Value::as_str),
                                    Some("string" | "integer" | "number" | "boolean" | "null")
                                )
                        })
                    })
                });
        let mut function = json!({"name": name, "description": desc, "parameters": params});
        if strict {
            function["strict"] = json!(true);
        }
        json!({"type": "function", "function": function})
    }

    fn load_params(
        spec: Option<&ParamsSpec>,
        dir: &Path,
        label: &str,
    ) -> anyhow::Result<ModelParams> {
        let load = || -> anyhow::Result<_> {
            let params = match spec {
                None => ModelParams::default(),
                Some(ParamsSpec::Inline(params)) => params.clone(),
                Some(ParamsSpec::File(path)) => {
                    let file = path.resolve(dir)?;
                    let text = crate::include::read(&file, crate::budget::MAX_INCLUDES)?;
                    let root = file
                        .parent()
                        .context("params file has no parent directory")?;
                    crate::include::parse(&text, root, &file)
                        .with_context(|| file.display().to_string())?
                }
            };
            validate_params(&params)?;
            Ok(params)
        };
        load().with_context(|| label.to_owned())
    }

    fn validate_params(p: &ModelParams) -> anyhow::Result<()> {
        if let Some(t) = p.temperature
            && !(0.0..=2.0).contains(&t)
        {
            bail!("params.temperature: must be 0.0..=2.0");
        }
        if let Some(v) = p.top_p
            && !(0.0..=1.0).contains(&v)
        {
            bail!("params.top_p: must be 0.0..=1.0");
        }
        if let Some(m) = p.max_tokens
            && m == 0
        {
            bail!("params.max_tokens: must be at least 1");
        }
        Ok(())
    }

    fn tool_params(t: &Tool) -> Value {
        let Some(params) = &t.params else {
            let hint = if t.shell { SHELL_HINT } else { ARGS_HINT };
            return json!({
                "type": "object",
                "properties": {"args": {"type": "string", "description": hint}},
                "additionalProperties": false
            });
        };
        let mut props = Map::new();
        let mut required = Vec::new();
        for p in params {
            let mut spec = json!({"type": p.kind.label()});
            if !p.desc.is_empty() {
                spec["description"] = json!(p.desc);
            }
            if let Some(d) = &p.default {
                spec["default"] = d.clone();
            }
            if let Some(e) = &p.enum_values {
                spec["enum"] = json!(e);
            }
            if let Some(pat) = &p.pattern {
                spec["pattern"] = json!(pat);
            }
            if let Some(m) = p.max_length {
                spec["maxLength"] = json!(m);
            }
            props.insert(p.name.clone(), spec);
            if p.required && p.default.is_none() {
                required.push(p.name.clone());
            }
        }
        json!({"type": "object", "properties": props, "required": required, "additionalProperties": false})
    }

    fn load_tool_schema(p: &Path, tool: &str) -> anyhow::Result<Vec<Param>> {
        let at = || format!("cmds[{tool}].schema: {}", p.display());
        let file = p.canonicalize().with_context(at)?;
        let text = crate::include::read(&file, crate::budget::MAX_INCLUDES).with_context(at)?;
        let root = file.parent().context("schema has no parent directory")?;
        let schema: ObjectSchema = crate::include::parse(&text, root, &file).with_context(at)?;
        let params = schema.into_params().with_context(at)?;
        for param in &params {
            if !valid_name(&param.name) {
                bail!(
                    "cmds[{tool}].schema: params[{}].name: ascii letters, digits, _ or - only",
                    param.name
                );
            }

            if let Some(d) = &param.default
                && !param.kind.matches(d)
            {
                bail!(
                    "cmds[{tool}].schema: params[{}].default: expected {}",
                    param.name,
                    param.kind.label()
                );
            }
            if let Some(vals) = &param.enum_values {
                if vals.is_empty() || vals.iter().any(|v| !param.kind.matches(v)) {
                    bail!(
                        "cmds[{tool}].schema: params[{}].enum: expected a non-empty list of {} values",
                        param.name,
                        param.kind.label()
                    );
                }
                if let Some(default) = &param.default
                    && !vals.contains(default)
                {
                    bail!(
                        "cmds[{tool}].schema: params[{}].default: not in enum",
                        param.name
                    );
                }
            }
            if !matches!(param.kind, crate::manifest::Kind::Str)
                && (param.pattern.is_some() || param.max_length.is_some())
            {
                bail!(
                    "cmds[{tool}].schema: params[{}]: pattern and maxLength require type string",
                    param.name
                );
            }
            if let (Some(max), Some(default)) = (
                param.max_length,
                param.default.as_ref().and_then(Value::as_str),
            ) && default.chars().count() > max
            {
                bail!(
                    "cmds[{tool}].schema: params[{}].default: exceeds maxLength {max}",
                    param.name
                );
            }
            if let Some(pat) = &param.pattern {
                let pattern = crate::pattern::compile(pat).map_err(|e| {
                    anyhow::anyhow!("cmds[{tool}].schema: params[{}].pattern: {e}", param.name)
                })?;
                if let Some(default) = param.default.as_ref().and_then(Value::as_str)
                    && !pattern.is_match(default).unwrap_or(false)
                {
                    bail!(
                        "cmds[{tool}].schema: params[{}].default: does not match pattern",
                        param.name
                    );
                }
            }
        }
        Ok(params)
    }

    pub(crate) fn placeholders(t: &str) -> impl Iterator<Item = &str> {
        let mut rest = t;
        std::iter::from_fn(move || {
            let (name, tail) = rest.split_once('{')?.1.split_once('}')?;
            rest = tail;
            Some(name)
        })
        .filter(|name| valid_name(name))
    }

    fn resolve_history(
        spec: &Option<HistorySpec>,
        messages: &HashMap<String, Vec<Entry>>,
        dir: &Path,
        stage: &str,
    ) -> anyhow::Result<History> {
        let field = format!("stages[{stage}].history");
        let mut h = History::default();
        let Some(spec) = spec else { return Ok(h) };
        let (source, mode, turns, percent) = match spec {
            HistorySpec::Alias(a) => match a.as_str() {
                "full" => (None, None, None, None),
                "brief" => (None, None, Some(BRIEF_TURNS), None),
                "none" => {
                    h.since_user = true;
                    (None, None, None, None)
                }
                _ => bail!("{field}: unknown mode \"{a}\""),
            },
            HistorySpec::Policy {
                r#use,
                mode,
                turns,
                percent,
            } => (r#use.as_ref(), mode.as_deref(), *turns, *percent),
        };
        if let Some(p) = percent
            && !(1..=100).contains(&p)
        {
            bail!("{field}.percent: must be 1..100");
        }
        match mode.unwrap_or("overlay") {
            "overlay" => {}
            "replace" => h.replace = true,
            other => bail!("{field}.mode: unknown mode \"{other}\""),
        }
        if h.replace && source.is_none() {
            bail!("{field}.mode: replace requires use");
        }
        h.turns = turns;
        h.percent = percent;
        if let Some(u) = source {
            h.base = match u.legacy_path().and_then(|name| messages.get(name)) {
                Some(entries) => entries.clone(),
                None => u
                    .resolve(dir)
                    .and_then(|path| load_entries(&path))
                    .with_context(|| format!("{field}.use"))?,
            };
            if h.replace && h.base.is_empty() {
                bail!("{field}.use: empty history for replace");
            }
        }
        Ok(h)
    }

    fn load_entries(p: &Path) -> anyhow::Result<Vec<Entry>> {
        let file = p.canonicalize().with_context(|| p.display().to_string())?;
        let text = crate::include::read(&file, crate::budget::MAX_TRACE)?;
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let root = file.parent().context("history has no parent directory")?;
        let records =
            crate::include::parse(&text, root, &file).with_context(|| p.display().to_string())?;
        crate::trace::decode_records(records)
            .map_err(anyhow::Error::msg)
            .with_context(|| p.display().to_string())
    }
    #[cfg(test)]
    mod history_tests {
        use super::*;
        use crate::trace::UserText;

        #[test]
        fn manifest_defaults_and_named_overrides() -> anyhow::Result<()> {
            let minimal = build(
                serde_saphyr::from_str("model:\n  url: http://localhost/v1\n")?,
                PathBuf::new(),
            )?;
            assert_eq!(minimal.start, "default");
            assert_eq!(minimal.model, "default");
            assert_eq!(minimal.params.reasoning, None);
            assert!(minimal.params.temperature.is_none());
            assert_eq!(minimal.budget.turns, 30);
            assert_eq!(minimal.budget.time, None);
            let default = &minimal.stages["default"];
            assert_eq!(default.schemas.len(), 0);
            assert!(
                default.tools.is_empty() && default.skills.is_empty() && default.next.is_empty()
            );

            let h = build(
                serde_saphyr::from_str(
                    "model: {url: 'https://localhost/v1/', name: local, reasoning: false}\nparams: {temperature: 1.5, top_p: 0.5, seed: -2, max_tokens: 32}\nprompts:\n  - {name: z, text: First prompt.}\n  - {name: a, text: Second prompt., policy: pin}\ncmds:\n  - {name: z, run: 'printf hello'}\n  - {name: a, run: sh, timeout: 500ms, shell: true}\nbudget: {turns: 4, time: 12}\n",
                )?,
                PathBuf::new(),
            )?;
            let stage = &h.stages[&h.start];
            assert!(stage.system.starts_with("First prompt.\n\nSecond prompt."));
            assert_eq!(stage.schemas[0]["function"]["name"], "z");
            assert_eq!(stage.schemas[1]["function"]["name"], "a");
            let plain = &stage.tools["z"];
            assert_eq!(plain.run, ["printf", "hello"]);
            assert_eq!(plain.timeout, Duration::from_secs(30));
            assert!(!plain.shell && plain.params.is_none() && plain.argv.is_none());
            assert!(plain.uid.is_none() && plain.gid.is_none());
            assert!(stage.tools["a"].shell);
            assert_eq!(stage.tools["a"].timeout, Duration::from_millis(500));
            assert_eq!(h.endpoint, "https://localhost/v1/chat/completions");
            assert_eq!(h.model, "local");
            assert_eq!(h.params.reasoning, Some(false));
            assert_eq!(h.params.temperature, Some(1.5));
            assert_eq!(h.params.top_p, Some(0.5));
            assert_eq!(h.params.seed, Some(-2));
            assert_eq!(h.params.max_tokens, Some(32));
            assert_eq!(h.budget.turns, 4);
            assert_eq!(h.budget.time, Some(12));
            Ok(())
        }

        #[test]
        fn manifest_rejects_bad_fields_and_references() {
            for (extra, expected) in [
                ("  reasoningg: false\n", "reasoningg"),
                ("params: {path: params.yaml, seed: 1}\n", "params"),
                ("params: {top_p: 1.1}\n", "params.top_p"),
                ("  params: {temperature: 0}\n", "unknown field `params`"),
                (
                    "messages: [{name: missing, path: no-such-source.yaml}]\n",
                    "messages[missing]",
                ),
                (
                    "messages: [{name: broken, val: [{user: [bad]}]}]\n",
                    "messages",
                ),
                (
                    "messages: [{name: empty, val: []}]\nstages: [{name: first, desc: text, history: {use: empty, mode: replace}}]\n",
                    "empty history for replace",
                ),
                ("cmds: {one: {run: cat, name: two}}\n", "sequence"),
                (
                    "cmds:\n  - {name: one, run: cat}\n  - {name: one, run: printf}\n",
                    "duplicate",
                ),
                (
                    "prompts: [{name: p, text: Text, policy: unknown}]\n",
                    "prompts[p].policy",
                ),
                (
                    "skills: [{name: s, instr: no-such-skill.md}]\n",
                    "skills[s].instr",
                ),
                ("cmds: [{name: t, run: ' '}]\n", "cmds[t].run"),
                (
                    "cmds: [{name: t, run: sh, shell: true, schema: args.yaml}]\n",
                    "mutually exclusive",
                ),
                (
                    "stages: [{name: a, desc: Here, next: [missing]}]\n",
                    "stages[a].next",
                ),
                (
                    "stages: [{name: a, desc: Here, history: {percent: 101}}]\n",
                    "stages[a].history.percent",
                ),
                ("budget: {time: forever}\n", "time"),
            ] {
                let manifest = format!("model:\n  url: http://localhost/v1\n{extra}");
                let result = serde_saphyr::from_str(&manifest)
                    .map_err(anyhow::Error::from)
                    .and_then(|m| build(m, PathBuf::new()));
                assert!(
                    result
                        .err()
                        .is_some_and(|e| format!("{e:#}").to_lowercase().contains(expected)),
                    "expected {expected}: {manifest}"
                );
            }
        }

        #[test]
        fn none_keeps_latest_user_and_following_entries() {
            let history = resolve_history(
                &Some(HistorySpec::Alias("none".into())),
                &HashMap::new(),
                Path::new("."),
                "test",
            )
            .unwrap();
            let entries = vec![
                Entry::User(UserText::Plain("old".into())),
                Entry::Model("old answer".into()),
                Entry::User(UserText::Plain("new".into())),
                Entry::System("done: turn_limit".into()),
            ];
            let texts: Vec<_> = history.window(&entries).iter().map(|e| e.text()).collect();
            assert_eq!(texts, ["new", "done: turn_limit"]);
            assert!(history.window(&entries[1..2]).iter().next().is_none());
        }

        #[test]
        fn borrowed_window_matches_previous_selection_and_counts() {
            let records = [
                Entry::User(UserText::Plain("first".into())),
                Entry::Model("я".repeat(CONTEXT_CHARS / 100)),
                Entry::User(UserText::Plain("second".into())),
                Entry::Model("界".repeat(CONTEXT_CHARS / 100 + 1)),
                Entry::Model(String::new()),
            ];
            for split in 0..=records.len() {
                for end in split..=records.len() {
                    for replace in [false, true] {
                        for since_user in [false, true] {
                            for turns in [None, Some(0), Some(1), Some(3), Some(9)] {
                                for percent in [None, Some(0), Some(1), Some(100)] {
                                    let h = History {
                                        base: records[..split].to_vec(),
                                        replace,
                                        turns,
                                        percent,
                                        since_user,
                                    };
                                    let live = &records[split..end];
                                    let all: Vec<_> = h
                                        .base
                                        .iter()
                                        .chain(if replace { &[][..] } else { live })
                                        .collect();
                                    // Apply the original policy in three separate cuts.
                                    let mut expected = all.clone();
                                    if since_user {
                                        expected = match expected
                                            .iter()
                                            .rposition(|e| matches!(e, Entry::User(_)))
                                        {
                                            Some(i) => expected.split_off(i),
                                            None => Vec::new(),
                                        };
                                    }
                                    if let Some(n) = turns {
                                        expected =
                                            expected.split_off(expected.len().saturating_sub(n));
                                    }
                                    if let Some(p) = percent {
                                        let cap = CONTEXT_CHARS * p / 100;
                                        let (mut start, mut used) = (expected.len(), 0);
                                        for e in expected.iter().rev() {
                                            let len = e.text().chars().count();
                                            if start < expected.len() && used + len > cap {
                                                break;
                                            }
                                            used += len;
                                            start -= 1;
                                        }
                                        expected = expected.split_off(start);
                                    }
                                    let window = h.window(live);
                                    assert_eq!(window.iter().collect::<Vec<_>>(), expected);
                                    let meta = h.metadata(&window);
                                    assert_eq!(meta["kept"], expected.len());
                                    assert_eq!(meta["dropped"], all.len() - expected.len());
                                }
                            }
                        }
                    }
                }
            }
        }

        #[test]
        fn percent_counts_unicode_characters_not_bytes() {
            let history = History {
                percent: Some(1),
                ..Default::default()
            };
            let entries = vec![Entry::Model("я".repeat(600)), Entry::Model("я".repeat(600))];
            assert_eq!(history.window(&entries).iter().count(), 2);
        }
    }

    #[cfg(test)]
    mod schema_tests {
        use super::*;
        use crate::manifest::{Limits, Model, PromptDef, SkillDef, ToolDef};

        #[test]
        fn finish_can_be_omitted_from_a_text_only_stage() -> anyhow::Result<()> {
            let manifest: Manifest = serde_saphyr::from_str(
                "model:\n  url: http://localhost/v1\nstages:\n  - name: text\n    desc: Text only.\n  - name: normal\n    desc: Explicit finish.\n    finish: true\n",
            )?;
            let harness = build(manifest, PathBuf::new())?;
            assert!(harness.stages["text"].schemas.is_empty());
            assert!(!harness.stages["text"].system.contains("Use finish"));
            assert_eq!(
                harness.stages["normal"].schemas[0]["function"]["name"],
                "finish"
            );
            Ok(())
        }

        #[test]
        fn every_generated_object_schema_forbids_extra_keys() {
            let dir = std::env::temp_dir().join(format!(
                "uzda-schema-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("p.md"), "You are a test.").unwrap();
            std::fs::write(dir.join("s.md"), "Do the thing.").unwrap();
            let manifest = Manifest {
                model: Some(Model {
                    url: "http://127.0.0.1:1/v1".into(),
                    name: "m".into(),
                    reasoning: None,
                }),
                url: None,
                models: vec![],
                prompts: vec![PromptDef {
                    name: "p".into(),
                    path: Some("p.md".into()),
                    text: None,
                    policy: "pin".into(),
                }],
                messages: vec![],
                skills: vec![SkillDef {
                    name: "s".into(),
                    instr: "s.md".into(),
                    desc: "skill".into(),
                }],
                cmds: vec![ToolDef {
                    name: "t".into(),
                    run: "echo hi".into(),
                    argv: None,
                    desc: "tool".into(),
                    timeout: Duration::from_secs(30),
                    schema: None,
                    shell: false,
                    uid: None,
                    gid: None,
                }],
                params: None,
                stages: vec![
                    StageDef {
                        name: "a".into(),
                        desc: "A".into(),
                        prompt: vec!["p".into()],
                        calls: vec!["t".into()],
                        skills: vec!["s".into()],
                        next: vec!["b".into()],
                        history: None,
                        model: None,
                        params: None,
                        finish: true,
                    },
                    StageDef {
                        name: "b".into(),
                        desc: "B".into(),
                        prompt: vec!["p".into()],
                        calls: vec![],
                        skills: vec![],
                        next: vec![],
                        history: None,
                        model: None,
                        params: None,
                        finish: true,
                    },
                ],
                budget: Limits::default(),
            };
            let h = build(manifest, dir.clone()).unwrap();
            for stage in h.stages.values() {
                for schema in &stage.schemas {
                    let params = &schema["function"]["parameters"];
                    assert_eq!(params["type"], json!("object"));
                    assert_eq!(
                        params["additionalProperties"],
                        json!(false),
                        "schema {:?} must forbid extra keys",
                        schema["function"]["name"]
                    );
                    let strict = schema["function"].get("strict").and_then(Value::as_bool);
                    let properties = params["properties"].as_object().expect("properties");
                    let required = params.get("required").and_then(Value::as_array);
                    let eligible = required.is_some_and(|required| {
                        properties.values().all(|property| {
                            property.as_object().is_some_and(|fields| {
                                fields.len() == 1 && fields.contains_key("type")
                            })
                        }) && required.len() == properties.len()
                    });
                    assert_eq!(strict, eligible.then_some(true));
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

// ===== argv =====
mod argv {
    use serde_json::{Map, Value};
    use std::str::Chars;

    pub fn val_str(v: &Value) -> String {
        v.as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| v.to_string())
    }

    pub fn args_line(args: &Map<String, Value>) -> Result<String, String> {
        let v = if let Some(v) = args.get("args") {
            Some(v)
        } else if args.len() == 1 {
            args.values().next()
        } else if args.is_empty() {
            None
        } else {
            return Err("expected args: a single argument string".to_string());
        };
        match v {
            None => Ok(String::new()),
            Some(Value::String(s)) => Ok(s.clone()),
            Some(v @ (Value::Number(_) | Value::Bool(_))) => Ok(v.to_string()),
            Some(_) => Err("args: expected a string".to_string()),
        }
    }

    fn quoted(it: &mut Chars<'_>, delim: char) -> Result<String, String> {
        let mut out = String::new();
        while let Some(c) = it.next() {
            if c == delim {
                return Ok(out);
            }
            if c == '\\' && delim == '"' {
                match it.next() {
                    Some(e @ ('"' | '\\')) => out.push(e),
                    Some(e) => {
                        out.push('\\');
                        out.push(e);
                    }
                    None => break,
                }
            } else {
                out.push(c);
            }
        }
        Err(format!("unterminated {delim} quote in args"))
    }

    pub fn split_args(s: &str) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        let mut cur = String::new();
        let mut has = false;
        let mut it = s.chars();
        while let Some(c) = it.next() {
            match c {
                ' ' | '\t' | '\n' | '\r' => {
                    if has {
                        out.push(std::mem::take(&mut cur));
                        has = false;
                    }
                }
                '\'' | '"' => {
                    has = true;
                    cur.push_str(&quoted(&mut it, c)?);
                }
                '\\' => {
                    has = true;
                    cur.push(
                        it.next()
                            .ok_or_else(|| "trailing backslash in args".to_string())?,
                    );
                }
                c => {
                    has = true;
                    cur.push(c);
                }
            }
        }
        if has {
            out.push(cur);
        }
        Ok(out)
    }
}

// ===== pattern: a small regex subset for parameter validation =====
//
// JSON-schema `pattern` needs a matcher and no new crates are allowed. This
// supports the common subset: literals, `.`, character classes, escapes
// (`\d \D \w \W \s \S`), `^`/`$` anchors and `? * + {m} {m,} {m,n}`. Groups
// and alternation are rejected at compile time so an unsupported pattern fails
// loudly instead of matching incorrectly.
mod pattern {
    enum ClassItem {
        Char(char),
        Range(char, char),
        Digit,
        Word,
        Space,
    }

    enum Atom {
        Any,
        Literal(char),
        Digit,
        NotDigit,
        Word,
        NotWord,
        Space,
        NotSpace,
        Class { neg: bool, items: Vec<ClassItem> },
    }

    fn is_word(c: char) -> bool {
        c.is_alphanumeric() || c == '_'
    }

    impl Atom {
        fn matches(&self, c: char) -> bool {
            match self {
                Self::Any => true,
                Self::Literal(x) => c == *x,
                Self::Digit => c.is_ascii_digit(),
                Self::NotDigit => !c.is_ascii_digit(),
                Self::Word => is_word(c),
                Self::NotWord => !is_word(c),
                Self::Space => c.is_whitespace(),
                Self::NotSpace => !c.is_whitespace(),
                Self::Class { neg, items } => {
                    let hit = items.iter().any(|it| match it {
                        ClassItem::Char(x) => c == *x,
                        ClassItem::Range(a, b) => *a <= c && c <= *b,
                        ClassItem::Digit => c.is_ascii_digit(),
                        ClassItem::Word => is_word(c),
                        ClassItem::Space => c.is_whitespace(),
                    });
                    if *neg { !hit } else { hit }
                }
            }
        }
    }

    struct Piece {
        atom: Atom,
        min: usize,
        max: Option<usize>,
    }

    pub struct Regex {
        pieces: Vec<Piece>,
        anchored_start: bool,
        anchored_end: bool,
    }

    impl Regex {
        pub fn is_match(&self, s: &str) -> Result<bool, String> {
            let chars: Vec<char> = s.chars().collect();
            let mut steps = 0;
            let matched = if self.anchored_start {
                self.run(&chars, 0, 0, &mut steps)
            } else {
                (0..=chars.len()).any(|p| self.run(&chars, 0, p, &mut steps))
            };
            if steps > crate::budget::PATTERN_STEPS {
                Err("pattern matching step limit exceeded".to_string())
            } else {
                Ok(matched)
            }
        }

        fn run(&self, chars: &[char], pi: usize, pos: usize, steps: &mut usize) -> bool {
            *steps = steps.saturating_add(1);
            if *steps > crate::budget::PATTERN_STEPS {
                return false;
            }
            if pi == self.pieces.len() {
                return if self.anchored_end {
                    pos == chars.len()
                } else {
                    true
                };
            }
            let piece = &self.pieces[pi];
            let remaining = chars.len() - pos;
            let hi = piece.max.unwrap_or(remaining).min(remaining);
            if hi < piece.min {
                return false;
            }
            let mut count = hi;
            loop {
                let mut p = pos;
                let mut ok = true;
                for _ in 0..count {
                    if !piece.atom.matches(chars[p]) {
                        ok = false;
                        break;
                    }
                    p += 1;
                }
                if ok && self.run(chars, pi + 1, p, steps) {
                    return true;
                }
                if count == piece.min {
                    break;
                }
                count -= 1;
            }
            false
        }
    }

    pub fn compile(text: &str) -> Result<Regex, String> {
        let cs: Vec<char> = text.chars().collect();
        let mut i = 0;
        let mut anchored_start = false;
        if cs.first() == Some(&'^') {
            anchored_start = true;
            i = 1;
        }
        let mut pieces = Vec::new();
        let mut anchored_end = false;
        while i < cs.len() {
            let c = cs[i];
            if matches!(c, '(' | ')' | '|') {
                return Err(format!(
                    "pattern: groups and alternation are not supported in {text:?}"
                ));
            }
            if c == '$' && i + 1 == cs.len() {
                anchored_end = true;
                i += 1;
                continue;
            }
            let atom = match c {
                '.' => {
                    i += 1;
                    Atom::Any
                }
                '\\' => {
                    i += 1;
                    escape(&cs, &mut i, text)?
                }
                '[' => parse_class(&cs, &mut i, text)?,
                '*' | '+' | '?' | '{' | '}' => {
                    return Err(format!("pattern: unexpected {c:?} in {text:?}"));
                }
                _ => {
                    i += 1;
                    Atom::Literal(c)
                }
            };
            let (min, max) = parse_quant(&cs, &mut i, text)?;
            pieces.push(Piece { atom, min, max });
        }
        Ok(Regex {
            pieces,
            anchored_start,
            anchored_end,
        })
    }

    fn escape(cs: &[char], i: &mut usize, text: &str) -> Result<Atom, String> {
        let Some(&c) = cs.get(*i) else {
            return Err(format!("pattern: trailing backslash in {text:?}"));
        };
        *i += 1;
        Ok(match c {
            'd' => Atom::Digit,
            'D' => Atom::NotDigit,
            'w' => Atom::Word,
            'W' => Atom::NotWord,
            's' => Atom::Space,
            'S' => Atom::NotSpace,
            'n' => Atom::Literal('\n'),
            't' => Atom::Literal('\t'),
            'r' => Atom::Literal('\r'),
            other => Atom::Literal(other),
        })
    }

    fn parse_class(cs: &[char], i: &mut usize, text: &str) -> Result<Atom, String> {
        *i += 1;
        let mut neg = false;
        if cs.get(*i) == Some(&'^') {
            neg = true;
            *i += 1;
        }
        let mut items = Vec::new();
        let mut first = true;
        loop {
            let Some(&c) = cs.get(*i) else {
                return Err(format!("pattern: unterminated class in {text:?}"));
            };
            if c == ']' && !first {
                *i += 1;
                break;
            }
            first = false;
            let item = if c == '\\' {
                *i += 1;
                let Some(&e) = cs.get(*i) else {
                    return Err(format!("pattern: trailing backslash in class in {text:?}"));
                };
                *i += 1;
                match e {
                    'd' => ClassItem::Digit,
                    'w' => ClassItem::Word,
                    's' => ClassItem::Space,
                    'n' => ClassItem::Char('\n'),
                    't' => ClassItem::Char('\t'),
                    'r' => ClassItem::Char('\r'),
                    other => ClassItem::Char(other),
                }
            } else {
                *i += 1;
                if cs.get(*i) == Some(&'-') && cs.get(*i + 1).is_some_and(|&n| n != ']') {
                    *i += 1;
                    let Some(&hi) = cs.get(*i) else {
                        return Err(format!("pattern: unterminated range in {text:?}"));
                    };
                    *i += 1;
                    ClassItem::Range(c, hi)
                } else {
                    ClassItem::Char(c)
                }
            };
            items.push(item);
        }
        Ok(Atom::Class { neg, items })
    }

    fn parse_quant(
        cs: &[char],
        i: &mut usize,
        text: &str,
    ) -> Result<(usize, Option<usize>), String> {
        match cs.get(*i) {
            Some('*') => {
                *i += 1;
                Ok((0, None))
            }
            Some('+') => {
                *i += 1;
                Ok((1, None))
            }
            Some('?') => {
                *i += 1;
                Ok((0, Some(1)))
            }
            Some('{') => {
                *i += 1;
                let min = parse_num(cs, i, text)?;
                if cs.get(*i) == Some(&',') {
                    *i += 1;
                    if cs.get(*i) == Some(&'}') {
                        *i += 1;
                        Ok((min, None))
                    } else {
                        let max = parse_num(cs, i, text)?;
                        if cs.get(*i) != Some(&'}') {
                            return Err(format!("pattern: expected '}}' in {text:?}"));
                        }
                        *i += 1;
                        if max < min {
                            return Err(format!("pattern: bad repetition range in {text:?}"));
                        }
                        Ok((min, Some(max)))
                    }
                } else {
                    if cs.get(*i) != Some(&'}') {
                        return Err(format!("pattern: expected '}}' in {text:?}"));
                    }
                    *i += 1;
                    Ok((min, Some(min)))
                }
            }
            _ => Ok((1, Some(1))),
        }
    }

    fn parse_num(cs: &[char], i: &mut usize, text: &str) -> Result<usize, String> {
        let start = *i;
        while cs.get(*i).is_some_and(|c| c.is_ascii_digit()) {
            *i += 1;
        }
        if start == *i {
            return Err(format!("pattern: expected a number in {text:?}"));
        }
        cs[start..*i]
            .iter()
            .collect::<String>()
            .parse()
            .map_err(|_| format!("pattern: number too large in {text:?}"))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn m(pattern: &str, s: &str) -> bool {
            compile(pattern).unwrap().is_match(s).unwrap()
        }

        #[test]
        fn common_subset_matches() {
            assert!(m("^[a-z]+$", "abc"));
            assert!(!m("^[a-z]+$", "abc1"));
            assert!(m("^\\d{3}$", "123"));
            assert!(!m("^\\d{3}$", "12"));
            assert!(m("a.c", "abc"));
            assert!(m("^[^0-9]+$", "abc"));
            assert!(m("colou?r", "color"));
            assert!(m("colou?r", "colour"));
            assert!(m("^a{2,3}$", "aaa"));
            assert!(!m("^a{2,3}$", "aaaa"));
            assert!(m("\\w+", "x_y9"));
        }

        #[test]
        fn unsupported_constructs_are_rejected() {
            assert!(compile("(a|b)").is_err());
            assert!(compile("a|").is_err());
            assert!(compile("[abc").is_err());
        }
    }
}

// ===== exec =====
mod exec {
    use crate::budget::{LIVE_CAP, LIVE_CHUNK, MAX_OUTPUT, MAX_SKILL};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;

    pub enum LiveEvent {
        Start {
            id: usize,
            name: String,
            argv: Vec<String>,
            parallel: bool,
        },
        Bytes {
            id: usize,
            stream: usize,
            bytes: Vec<u8>,
        },
        End {
            id: usize,
            status: String,
            elapsed: std::time::Duration,
        },
        Detail(String),
    }

    #[derive(Clone)]
    pub struct Live {
        pub tx: mpsc::Sender<LiveEvent>,
        pub id: usize,
        pub parallel: bool,
    }

    impl Live {
        async fn send(&self, event: LiveEvent) {
            let _ = self.tx.send(event).await;
        }
    }
    use crate::harness::{Harness, Tool};
    use crate::model::ToolCall;
    use serde_json::{Map, Value};
    use std::path::Path;
    use std::process::Stdio;
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;
    use tokio::process::Command;
    use tokio::sync::Semaphore;

    #[derive(Clone)]
    pub struct Call {
        pub name: String,
        pub args: Map<String, Value>,
        pub trace_args: Value,
        pub err: Option<String>,
    }

    impl Call {
        pub fn parse(tc: ToolCall) -> Call {
            let (trace_args, args, err) =
                match serde_json::from_str::<Value>(&tc.function.arguments) {
                    Ok(Value::Object(m)) => (Value::Object(m.clone()), m, None),
                    Ok(value) => (
                        value,
                        Map::new(),
                        Some("arguments: expected an object".to_owned()),
                    ),
                    Err(e) => (
                        Value::String(tc.function.arguments),
                        Map::new(),
                        Some(format!("arguments: {e}")),
                    ),
                };
            Call {
                name: tc.function.name,
                args,
                trace_args,
                err,
            }
        }
    }

    pub struct Outcome {
        pub text: String,
        pub ok: bool,
    }

    impl Outcome {
        pub fn err(text: String) -> Outcome {
            Outcome { text, ok: false }
        }

        pub fn ok(text: String) -> Outcome {
            Outcome { text, ok: true }
        }
    }

    pub struct Output {
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        code: Option<i32>,
        ok: bool,
        cut: bool,
        truncated: bool,
    }

    impl Output {
        fn render(self) -> String {
            let out = String::from_utf8_lossy(&self.stdout);
            let err = String::from_utf8_lossy(&self.stderr);
            let mut text = if self.ok && !self.cut {
                let stdout = out.into_owned();
                if err.trim().is_empty() {
                    stdout
                } else if stdout.is_empty() {
                    err.trim().to_owned()
                } else {
                    format!("{stdout}\n{}", err.trim())
                }
            } else {
                let mut body = err.trim().to_owned();
                let tail = out.trim();
                if !tail.is_empty() {
                    if !body.is_empty() {
                        body.push('\n');
                    }
                    body.push_str(tail);
                }
                if body.is_empty() {
                    body = "(empty)".to_string();
                }
                match self.code {
                    Some(code) => format!("exit {code}: {body}"),
                    None => format!("killed: {body}"),
                }
            };
            if self.cut {
                text.push_str("\n...[output limit reached, process killed]");
            }
            if text.is_empty() {
                text = "(empty)".to_string();
            }
            if text.len() > MAX_OUTPUT {
                let mut end = MAX_OUTPUT;
                while !text.is_char_boundary(end) {
                    end -= 1;
                }
                text.truncate(end);
            }
            if self.truncated {
                let marker = "\n...[truncated]";
                let mut end = text.len().min(MAX_OUTPUT - marker.len());
                while !text.is_char_boundary(end) {
                    end -= 1;
                }
                text.truncate(end);
                text.push_str(marker);
            }
            text
        }
    }

    async fn drain<R: tokio::io::AsyncRead + Unpin>(src: Option<R>, cap: u64) -> Vec<u8> {
        let mut buf = Vec::new();
        if let Some(r) = src {
            let _ = r.take(cap).read_to_end(&mut buf).await;
        }
        buf
    }

    async fn drain_live<R: tokio::io::AsyncRead + Unpin>(
        src: Option<R>,
        live: &Live,
        stream: usize,
        total: &AtomicUsize,
    ) -> Result<Vec<u8>, String> {
        let mut prefix = Vec::new();
        if let Some(mut r) = src {
            let mut chunk = [0; LIVE_CHUNK];
            loop {
                let n = r
                    .read(&mut chunk)
                    .await
                    .map_err(|e| format!("read output: {e}"))?;
                if n == 0 {
                    break;
                }
                let previous = total.fetch_add(n, Ordering::Relaxed);
                let keep = n.min((MAX_OUTPUT + 1).saturating_sub(prefix.len()));
                prefix.extend_from_slice(&chunk[..keep]);
                let show = n.min(LIVE_CAP.saturating_sub(previous));
                if show != 0 {
                    live.send(LiveEvent::Bytes {
                        id: live.id,
                        stream,
                        bytes: chunk[..show].to_vec(),
                    })
                    .await;
                }
                if show < n {
                    return Err("live output limit exceeded; process stopped".into());
                }
            }
        }
        Ok(prefix)
    }

    async fn capture(
        mut cmd: Command,
        limit: std::time::Duration,
        live: Option<&Live>,
    ) -> Result<Output, String> {
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().map_err(|e| format!("spawn: {e}"))?;
        let out = child.stdout.take();
        let err = child.stderr.take();
        let cap = (MAX_OUTPUT + 1) as u64;
        let job = async move {
            let (stdout, stderr) = if let Some(live) = live {
                let total = AtomicUsize::new(0);
                tokio::try_join!(
                    drain_live(out, live, 0, &total),
                    drain_live(err, live, 1, &total)
                )?
            } else {
                tokio::join!(drain(out, cap), drain(err, cap))
            };
            let cut = live.is_none() && (stdout.len() > MAX_OUTPUT || stderr.len() > MAX_OUTPUT);
            let truncated = live.is_some() && stdout.len() + stderr.len() > MAX_OUTPUT;
            if cut {
                let _ = child.start_kill();
            }
            let status = child.wait().await.map_err(|e| format!("wait: {e}"))?;
            Ok::<_, String>(Output {
                stdout,
                stderr,
                code: status.code(),
                ok: status.success(),
                cut,
                truncated,
            })
        };
        match tokio::time::timeout(limit, job).await {
            Ok(res) => res,
            Err(_) => Err(format!("timeout {}s", limit.as_secs())),
        }
    }

    fn apply_ids(cmd: &mut Command, uid: Option<u32>, gid: Option<u32>) {
        #[cfg(unix)]
        {
            if let Some(g) = gid {
                cmd.gid(g);
            }
            if let Some(u) = uid {
                cmd.uid(u);
            }
        }
        #[cfg(not(unix))]
        {
            let _ = (cmd, uid, gid);
        }
    }

    fn scrub_secrets(cmd: &mut Command) {
        cmd.env_remove("UZDA_API_KEY").env_remove("UZDA_TOKEN");
    }

    #[cfg(all(test, unix))]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn tool_environment_excludes_service_secrets() {
            let mut cmd = Command::new("sh");
            cmd.args(["-c", "printf '%s:%s:%s' \"${UZDA_API_KEY-unset}\" \"${UZDA_TOKEN-unset}\" \"${OTHER_VALUE-unset}\""])
                .env("UZDA_API_KEY", "secret")
                .env("UZDA_TOKEN", "secret")
                .env("OTHER_VALUE", "available");
            scrub_secrets(&mut cmd);
            let out = capture(cmd, std::time::Duration::from_secs(2), None)
                .await
                .unwrap();
            assert_eq!(out.render(), "unset:unset:available");
        }

        #[tokio::test]
        async fn skill_metadata_rejects_oversized_files() {
            let path = std::env::temp_dir().join(format!(
                "uzda-skill-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            let file = tokio::fs::File::create(&path).await.unwrap();
            file.set_len(MAX_SKILL + 1).await.unwrap();
            drop(file);
            assert_eq!(
                read_skill(&path).await.unwrap_err(),
                "skill instruction exceeds 1 MiB"
            );
            tokio::fs::remove_file(path).await.unwrap();
        }

        #[tokio::test]
        async fn live_bytes_arrive_before_process_ends() {
            let (tx, mut rx) = mpsc::channel(crate::budget::LIVE_QUEUE);
            let live = Live {
                tx,
                id: 0,
                parallel: false,
            };
            let mut cmd = Command::new("sh");
            cmd.args(["-c", "printf 'hello\\n'; exec sleep 30"]);
            let job = tokio::spawn(async move {
                capture(cmd, std::time::Duration::from_secs(30), Some(&live)).await
            });
            let event = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(event, LiveEvent::Bytes { bytes, .. } if bytes == b"hello\n"));
            assert!(!job.is_finished());
            job.abort();
            let _ = job.await;
        }

        #[tokio::test]
        async fn live_mode_does_not_kill_on_max_output() {
            let (tx, mut rx) = mpsc::channel(crate::budget::LIVE_QUEUE);
            let live = Live {
                tx,
                id: 0,
                parallel: false,
            };
            let mut cmd = Command::new("head");
            let count = MAX_OUTPUT + 1;
            cmd.args(["-c", &count.to_string(), "/dev/zero"]);
            let job = tokio::spawn(async move {
                capture(cmd, std::time::Duration::from_secs(3), Some(&live)).await
            });
            let mut received = 0;
            while let Some(event) = rx.recv().await {
                if let LiveEvent::Bytes { bytes, .. } = event {
                    received += bytes.len();
                }
            }
            let output = job.await.unwrap().unwrap();
            assert!(output.ok && !output.cut);
            assert_eq!(received, count);
            let trace = output.render();
            assert!(trace.len() <= MAX_OUTPUT);
            assert!(trace.ends_with("...[truncated]"));
        }

        #[tokio::test]
        async fn bash_pipeline_uses_exit_status_not_stderr() {
            let tool = Tool {
                run: vec!["bash".into()],
                timeout: std::time::Duration::from_secs(2),
                shell: true,
                params: None,
                argv: None,
                uid: None,
                gid: None,
            };
            for (script, ok) in [
                ("(printf failure >&2; false) | true", false),
                ("printf warning >&2; true", true),
            ] {
                let call = Call::parse(ToolCall {
                    function: crate::model::Function {
                        name: "run".into(),
                        arguments: serde_json::json!({"args": script}).to_string(),
                    },
                });
                let result = run_tool(Path::new("."), &tool, &call, None).await;
                assert_eq!(result.ok, ok, "{}", result.text);
                assert!(result.text.contains(if ok { "warning" } else { "failure" }));
            }
        }

        #[tokio::test]
        async fn tool_timeout_is_bounded() {
            let mut cmd = Command::new("sleep");
            cmd.arg("10");
            let started = std::time::Instant::now();
            assert!(
                capture(cmd, std::time::Duration::from_millis(50), None)
                    .await
                    .is_err()
            );
            assert!(started.elapsed() < std::time::Duration::from_secs(2));
        }
    }

    async fn run_tool(dir: &Path, t: &Tool, call: &Call, live: Option<&Live>) -> Outcome {
        let argv = match t.argv(&call.args) {
            Ok(argv) => argv,
            Err(e) => return Outcome::err(e),
        };
        let mut cmd = Command::new(&argv[0]);
        cmd.args(&argv[1..]).current_dir(dir);
        scrub_secrets(&mut cmd);
        apply_ids(&mut cmd, t.uid, t.gid);
        if let Some(live) = live {
            live.send(LiveEvent::Start {
                id: live.id,
                name: call.name.clone(),
                argv,
                parallel: live.parallel,
            })
            .await;
        }
        let start = std::time::Instant::now();
        let captured = capture(cmd, t.timeout, live).await;
        if let Some(live) = live {
            let status = match &captured {
                Ok(out) => out
                    .code
                    .map_or_else(|| "terminated".into(), |code| format!("exit {code}")),
                Err(e) => e.clone(),
            };
            live.send(LiveEvent::End {
                id: live.id,
                status,
                elapsed: start.elapsed(),
            })
            .await;
        }
        match captured {
            Ok(out) => {
                let ok = out.ok && !out.cut;
                Outcome {
                    text: out.render(),
                    ok,
                }
            }
            Err(e) => Outcome::err(e),
        }
    }

    pub async fn read_skill(path: &Path) -> Result<String, String> {
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|e| format!("instruction: {e}"))?;
        let metadata = file
            .metadata()
            .await
            .map_err(|e| format!("instruction: {e}"))?;
        if metadata.len() > MAX_SKILL {
            return Err("skill instruction exceeds 1 MiB".to_string());
        }
        let mut bytes = Vec::new();
        file.take(MAX_SKILL + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|e| format!("instruction: {e}"))?;
        if bytes.len() as u64 > MAX_SKILL {
            return Err("skill instruction exceeds 1 MiB".to_string());
        }
        let text = String::from_utf8(bytes).map_err(|e| format!("instruction: {e}"))?;
        if text.trim().is_empty() {
            return Err("skill instruction is empty".to_string());
        }
        Ok(text)
    }

    pub async fn execute(
        tool_gate: Arc<Semaphore>,
        h: Arc<Harness>,
        stage: String,
        call: Call,
        live: Option<Live>,
    ) -> Outcome {
        if let Some(e) = call.err {
            return Outcome::err(e);
        }
        let Some(st) = h.stages.get(&stage) else {
            return Outcome::err(format!("unknown stage: {stage}"));
        };
        if let Some(t) = st.tools.get(&call.name) {
            let Ok(_permit) = tool_gate.acquire().await else {
                return Outcome::err("tool queue closed".to_string());
            };
            return run_tool(&h.dir, t, &call, live.as_ref()).await;
        }
        if let Some(instr) = st.skills.get(&call.name) {
            if !call.args.is_empty() {
                return Outcome::err("skill does not accept arguments".to_string());
            }
            return match read_skill(instr).await {
                Ok(_) => Outcome::ok(format!("skill activated: {}", call.name)),
                Err(e) => Outcome::err(e),
            };
        }
        if let Some(target) = call.name.strip_prefix("transfer_to_") {
            return if st.next.iter().any(|n| n == target) {
                Outcome::ok("stage changed".to_string())
            } else {
                Outcome::err(format!("transition not allowed: {target}"))
            };
        }
        Outcome::err(format!("unknown call: {}", call.name))
    }
}

// ===== model =====
mod model {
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
            "stream": true,
            "temperature": params.temperature.unwrap_or(0.0)
        });
        body["messages"] = Value::Array(messages);
        if let Some(seed) = params.seed {
            body["seed"] = json!(seed);
        }
        if let Some(top_p) = params.top_p {
            body["top_p"] = json!(top_p);
        }
        if let Some(max_tokens) = params.max_tokens {
            body["max_tokens"] = json!(max_tokens);
        }
        if let Some(reasoning) = params.reasoning {
            body["enable_thinking"] = json!(reasoning);
        }
        body
    }

    pub async fn call_model(
        http: &reqwest::Client,
        h: &Harness,
        body: impl Into<reqwest::Body>,
        on_delta: Option<mpsc::Sender<String>>,
    ) -> Result<Message, String> {
        let mut resp = http
            .post(&h.endpoint)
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
            let body =
                String::from_utf8_lossy(prefix.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&prefix));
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
        let mut pending = Vec::new();
        let mut content_bytes = 0;
        let mut reasoning = String::new();
        let mut refusal: Option<String> = None;
        let mut finish_reason: Option<String> = None;
        let mut tool_argument_bytes = 0usize;
        let mut calls: std::collections::BTreeMap<u64, Function> =
            std::collections::BTreeMap::new();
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
            if !text_chunk.is_empty()
                && let Some(slot) = slot
            {
                slot.send(text_chunk);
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
                budget: Default::default(),
                start: "s".into(),
                stages: HashMap::new(),
            }
        }

        #[tokio::test]
        async fn provider_error_preview_does_not_wait_for_end_of_body() {
            use axum::{Router, body::Body, http::StatusCode, routing::post};
            let _ = rustls::crypto::ring::default_provider().install_default();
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
                    call_model(&client, &h, "{}", None),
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
            let _ = rustls::crypto::ring::default_provider().install_default();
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
            let (tx, mut rx) = mpsc::channel::<String>(1);
            let collect = async {
                let mut text = String::new();
                while let Some(delta) = rx.recv().await {
                    text.push_str(&delta);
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
            let _ = rustls::crypto::ring::default_provider().install_default();
            let (endpoint, captured) = crate::netmock::mock_model("data: [DONE]\n\n").await;
            let h = harness(endpoint, ModelParams::default());
            let client = reqwest::Client::new();
            let request = serde_json::to_vec(&request_body(&h, vec![], &[])).unwrap();
            let _ = call_model(&client, &h, request, None).await.unwrap();
            let body = captured.await.unwrap();
            assert_eq!(body["temperature"].as_f64(), Some(0.0));
            assert!(body.get("seed").is_none());
            assert!(body.get("top_p").is_none());
            assert!(body.get("max_tokens").is_none());
            assert!(body.get("enable_thinking").is_none());
        }

        #[tokio::test]
        async fn reasoning_manifest_controls_request() -> anyhow::Result<()> {
            use std::io::Write;

            let _ = rustls::crypto::ring::default_provider().install_default();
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
                    writeln!(file, "model:\n  url: {url}")?;
                    if let Some(enabled) = enabled {
                        writeln!(file, "  reasoning: {enabled}")?;
                    }
                    crate::harness::compile(&path)
                })();
                std::fs::remove_file(path)?;
                let h = compiled?;
                let request = serde_json::to_vec(&request_body(&h, vec![], &[]))
                    .map_err(anyhow::Error::msg)?;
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
        async fn explicit_params_are_forwarded() {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let (endpoint, captured) = crate::netmock::mock_model("data: [DONE]\n\n").await;
            let h = harness(
                endpoint,
                ModelParams {
                    temperature: Some(0.7),
                    seed: Some(42),
                    top_p: Some(0.9),
                    max_tokens: Some(256),
                    reasoning: None,
                },
            );
            let client = reqwest::Client::new();
            let request = serde_json::to_vec(&request_body(&h, vec![], &[])).unwrap();
            let _ = call_model(&client, &h, request, None).await.unwrap();
            let body = captured.await.unwrap();
            assert_eq!(body["temperature"].as_f64(), Some(0.7));
            assert_eq!(body["seed"].as_i64(), Some(42));
            assert_eq!(body["top_p"].as_f64(), Some(0.9));
            assert_eq!(body["max_tokens"].as_u64(), Some(256));
        }
    }
}

// ===== session =====
mod session {
    use crate::budget::{
        BACKOFF_MS, INBOX, MAX_CALLS, MAX_ERRORS, MAX_STALLS, MODEL_TIMEOUT, REASON,
    };
    use crate::exec::{self, Call};
    use crate::harness::{Harness, Stage};
    use crate::model::{self, Message};
    use crate::trace::{self, CallRecord, Entry, ResultRecord, Trace, UserText};
    use serde_json::{Value, json};
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    use tokio::sync::{Semaphore, broadcast, mpsc, watch};

    pub struct Inbox {
        pub from: Option<String>,
        pub text: String,
    }

    // A resumed trace gets a fresh channel, but its clients may keep the old cursor.
    fn next_event_id(now: u64) -> u64 {
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        static LAST: AtomicU64 = AtomicU64::new(0);
        let mut last = LAST.load(Relaxed);
        loop {
            let next = now.max(last.saturating_add(1));
            match LAST.compare_exchange_weak(last, next, Relaxed, Relaxed) {
                Ok(_) => return next,
                Err(actual) => last = actual,
            }
        }
    }

    pub struct Frame {
        pub seq: u64,
        pub kind: String,
        pub body: String,
    }

    impl Frame {
        pub fn reload() -> Arc<Frame> {
            Arc::new(Frame {
                seq: 0,
                kind: "lagged".to_string(),
                body: "{\"reload\":true}".to_string(),
            })
        }
    }

    #[derive(Default)]
    struct Replay {
        frames: VecDeque<Arc<Frame>>,
        evicted_through: u64,
    }

    pub struct Channel {
        tx: broadcast::Sender<Arc<Frame>>,
        replay: Mutex<Replay>,
    }

    impl Channel {
        pub fn new() -> Arc<Channel> {
            let (tx, _) = broadcast::channel(crate::budget::REPLAY);
            Arc::new(Channel {
                tx,
                replay: Mutex::new(Replay::default()),
            })
        }

        pub fn push(&self, frame: Frame) {
            let frame = Arc::new(frame);
            let mut replay = crate::lock(&self.replay);
            if replay.frames.len() == crate::budget::REPLAY
                && let Some(old) = replay.frames.pop_front()
            {
                replay.evicted_through = old.seq;
            }
            replay.frames.push_back(Arc::clone(&frame));
            let _ = self.tx.send(frame);
        }

        pub fn subscribe(&self) -> broadcast::Receiver<Arc<Frame>> {
            self.tx.subscribe()
        }

        pub fn snapshot(&self, since: u64) -> Vec<Arc<Frame>> {
            let replay = crate::lock(&self.replay);
            let gap = since < replay.evicted_through;
            let mut out = if gap {
                vec![Frame::reload()]
            } else {
                Vec::new()
            };
            out.extend(
                replay
                    .frames
                    .iter()
                    .filter(|f| f.seq > since || f.kind == "done")
                    .cloned(),
            );
            out
        }
    }

    #[derive(Clone)]
    pub struct Stop(watch::Sender<bool>);

    impl Stop {
        pub fn cancel(&self) {
            let _ = self.0.send(true);
        }
    }

    #[derive(Clone)]
    pub struct Stopped(watch::Receiver<bool>);

    impl Stopped {
        pub fn is_set(&self) -> bool {
            *self.0.borrow()
        }

        pub async fn wait(&mut self) {
            let _ = self.0.wait_for(|s| *s).await;
        }
    }

    fn stop_pair() -> (Stop, Stopped) {
        let (tx, rx) = watch::channel(false);
        (Stop(tx), Stopped(rx))
    }

    pub struct Handle {
        pub inbox: mpsc::Sender<Inbox>,
        pub stop: Stop,
        pub channel: Arc<Channel>,
    }

    pub type Registry = Arc<Mutex<HashMap<String, Handle>>>;

    struct LiveGuard {
        live: Registry,
        id: String,
    }

    impl Drop for LiveGuard {
        fn drop(&mut self) {
            crate::lock(&self.live).remove(&self.id);
        }
    }

    #[derive(Clone, Copy)]
    pub enum End {
        Answer,
        Finish,
        TurnLimit(u64),
        TimeLimit(u64),
        Stopped,
        ModelDown,
        Refused,
        Truncated,
        Filtered,
        NoAnswer,
        TraceError,
    }

    impl End {
        pub fn tag(self) -> &'static str {
            match self {
                Self::Answer => "answer",
                Self::Finish => "finish",
                Self::TurnLimit(_) => "turn_limit",
                Self::TimeLimit(_) => "time_limit",
                Self::Stopped => "stopped",
                Self::ModelDown => "model_down",
                Self::Refused => "refused",
                Self::Truncated => "truncated",
                Self::Filtered => "content_filter",
                Self::NoAnswer => "no_answer",
                Self::TraceError => "trace_error",
            }
        }

        pub fn message(self) -> String {
            match self {
                Self::TurnLimit(n) => format!("turn limit ({n})"),
                Self::TimeLimit(s) => format!("time limit ({s}s)"),
                other => other.tag().replace('_', " "),
            }
        }
    }

    #[derive(Clone)]
    pub struct Rig {
        pub http: reqwest::Client,
        pub model_gate: Arc<Semaphore>,
        pub tool_gate: Arc<Semaphore>,
        pub live: Registry,
    }

    pub struct RunResult {
        pub end: End,
        pub turns: u64,
        pub answer: Option<String>,
        pub message: String,
        pub text_output: std::io::Result<()>,
    }

    pub enum Transcript<'a> {
        Begin,
        Waiting,
        ToolPending,
        ModelChunk { yaml: &'a str, text: &'a str },
        Reset,
        Tools(&'a str),
        Record(&'a Entry, &'a str),
    }

    pub type TranscriptSink = Box<dyn FnMut(Transcript<'_>) -> std::io::Result<()> + Send>;

    pub struct Terminal {
        pub tools: Option<mpsc::Sender<exec::LiveEvent>>,
        pub verbose: bool,
        pub text: Option<TextStream>,
        pub transcript: Option<TranscriptSink>,
    }

    #[derive(Default)]
    pub struct TextStream {
        text: String,
        closed: Option<std::io::Error>,
    }

    impl TextStream {
        fn append(&mut self, text: &str, _out: impl std::io::Write) {
            if self.closed.is_none() {
                self.text.push_str(text);
            }
        }

        fn finish(mut self, mut out: impl std::io::Write, commit: bool) -> std::io::Result<()> {
            if !commit {
                return Ok(());
            }
            if !self.text.is_empty() && !self.text.ends_with('\n') {
                self.text.push('\n');
            }
            if let Err(error) = out
                .write_all(self.text.as_bytes())
                .and_then(|()| out.flush())
            {
                self.closed = Some(error);
            }
            match self.closed {
                Some(e) if e.kind() != std::io::ErrorKind::BrokenPipe => Err(e),
                _ => Ok(()),
            }
        }
    }

    #[cfg(test)]
    #[test]
    fn text_stream_preserves_fragments_and_adds_only_missing_newline() {
        let mut bytes = Vec::new();
        let mut stream = TextStream::default();
        stream.append("При", &mut bytes);
        assert!(bytes.is_empty());
        stream.append("вет\n", &mut bytes);
        stream.finish(&mut bytes, true).unwrap();
        assert_eq!(bytes, "Привет\n".as_bytes());

        let mut bytes = Vec::new();
        let mut stream = TextStream::default();
        stream.append("hello", &mut bytes);
        stream.finish(&mut bytes, true).unwrap();
        assert_eq!(bytes, b"hello\n");
    }

    #[derive(Clone, Default)]
    pub struct RequestSnapshot(Arc<Mutex<Option<axum::body::Bytes>>>);

    impl RequestSnapshot {
        pub fn bytes(&self) -> Option<axum::body::Bytes> {
            crate::lock(&self.0).clone()
        }
    }

    struct OutputPort {
        request_snapshot: Option<RequestSnapshot>,
        terminal: Option<Terminal>,
        channel: Arc<Channel>,
        transcript_error: Option<std::io::Error>,
        trace_id: String,
    }

    pub struct Session {
        output: OutputPort,
        rig: Rig,
        answer: Option<String>,
        failure: Option<String>,
        harness: Arc<Harness>,
        pub trace: Trace,
        stage: String,
        turns: u64,
        deadline: Option<Instant>,
        hitch: Option<String>,
        query: String,
        inbox: mpsc::Receiver<Inbox>,
        stop: Stopped,
        stalls: u32,
        errors: u32,
        _guard: LiveGuard,
    }

    impl Session {
        pub fn new(
            rig: Rig,
            harness: Arc<Harness>,
            trace: Trace,
            query: String,
            hitch: Option<String>,
        ) -> crate::fail::Result<Session> {
            let channel = Channel::new();
            let (inbox_tx, inbox) = mpsc::channel(INBOX);
            let (stop, stopped) = stop_pair();
            let stage = trace::stage(&trace.entries, &harness.start, |name| {
                harness.stages.contains_key(name)
            });
            let deadline = harness
                .budget
                .time
                .and_then(|s| Instant::now().checked_add(Duration::from_secs(s)));
            {
                let mut live = crate::lock(&rig.live);
                match live.entry(trace.id.clone()) {
                    std::collections::hash_map::Entry::Occupied(_) => {
                        return Err(crate::fail::Error::Conflict);
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(Handle {
                            inbox: inbox_tx,
                            stop,
                            channel: channel.clone(),
                        });
                    }
                }
            }
            let guard = LiveGuard {
                live: rig.live.clone(),
                id: trace.id.clone(),
            };
            Ok(Session {
                output: OutputPort {
                    request_snapshot: None,
                    terminal: None,
                    channel,
                    transcript_error: None,
                    trace_id: trace.id.clone(),
                },
                rig,
                answer: None,
                failure: None,
                harness,
                trace,
                stage,
                turns: 0,
                deadline,
                hitch,
                query,
                inbox,
                stop: stopped,
                stalls: 0,
                errors: 0,
                _guard: guard,
            })
        }

        pub fn with_request_snapshot(mut self, snapshot: RequestSnapshot) -> Self {
            self.output.request_snapshot = Some(snapshot);
            self
        }

        pub fn with_terminal(mut self, terminal: Terminal) -> Self {
            self.output.terminal = Some(terminal);
            self
        }

        pub fn stop_handle(&self) -> Option<Stop> {
            crate::lock(&self.rig.live)
                .get(&self.trace.id)
                .map(|handle| handle.stop.clone())
        }

        pub fn channel(&self) -> Arc<Channel> {
            self.output.channel.clone()
        }

        fn emit(&self, kind: &str, body: Value) {
            self.output.emit(kind, body);
        }

        fn transcript(&mut self, event: Transcript<'_>) {
            self.output.transcript(event);
        }

        fn tool_details(&self) -> Option<&mpsc::Sender<exec::LiveEvent>> {
            self.output
                .terminal
                .as_ref()
                .filter(|terminal| terminal.verbose)?
                .tools
                .as_ref()
        }

        async fn emit_call(&mut self, call: &Call) {
            if self.output.terminal.is_none() {
                let args = trace::command_text(&call.trace_args)
                    .map_or_else(|| call.trace_args.clone(), |text| json!(text));
                self.emit("call", json!({"name": call.name, "args": args}));
            } else if let Some(tx) = self.tool_details() {
                let line = format!("call: {}", crate::yaml::quote(&call.name));
                let _ = tx.send(exec::LiveEvent::Detail(line)).await;
            }
        }

        async fn emit_result(&mut self, name: &str, output: &str, ok: bool) {
            if self.output.terminal.is_none() {
                self.emit(
                    "result",
                    json!({"name": name, "output": output, "success": ok}),
                );
            } else if let Some(tx) = self.tool_details() {
                let status = if ok { "ok" } else { "failed" };
                let line = format!("result: {} · {status}", crate::yaml::quote(name));
                let _ = tx.send(exec::LiveEvent::Detail(line)).await;
            }
        }
    }

    impl OutputPort {
        fn emit(&self, kind: &str, body: Value) {
            if self.terminal.is_some() {
                return;
            }
            if matches!(kind, "session_start" | "done" | "error" | "call" | "result") {
                eprintln!(
                    "[{}] {} {}",
                    self.trace_id,
                    kind,
                    match kind {
                        "call" => format!("name={}", body["name"]),
                        "result" => format!("name={} ok={}", body["name"], body["success"]),
                        _ => body.to_string(),
                    }
                );
            }
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            self.channel.push(Frame {
                seq: next_event_id(now),
                kind: kind.to_string(),
                body: body.to_string(),
            });
        }

        fn transcript(&mut self, event: Transcript<'_>) {
            if self.transcript_error.is_none()
                && let Some(sink) = self
                    .terminal
                    .as_mut()
                    .and_then(|terminal| terminal.transcript.as_mut())
            {
                self.transcript_error = sink(event).err();
            }
        }

        fn snapshot(&self, body: axum::body::Bytes) {
            if let Some(snapshot) = &self.request_snapshot {
                *crate::lock(&snapshot.0) = Some(body);
            }
        }

        fn is_chat(&self) -> bool {
            self.terminal
                .as_ref()
                .is_some_and(|terminal| terminal.transcript.is_some())
        }

        fn text_stream(&mut self) -> Option<&mut TextStream> {
            self.terminal
                .as_mut()
                .and_then(|terminal| terminal.text.as_mut())
        }
    }

    impl Session {
        async fn record(&mut self, e: Entry) {
            if self.trace.broken {
                return;
            }
            match self.trace.push(e).await {
                Ok(line) => {
                    if let Some(entry) = self.trace.entries.last() {
                        self.output.transcript(Transcript::Record(entry, &line));
                    }
                }
                Err(err) => {
                    self.trace.broken = true;
                    self.emit("error", json!({"message": format!("trace: {err}")}));
                }
            }
        }

        async fn record_tools(&mut self, calls: &[Call], results: Vec<ResultRecord>) {
            if self.trace.broken || calls.is_empty() {
                return;
            }
            let mut lines = String::new();
            for (index, (call, result)) in calls.iter().zip(&results).enumerate() {
                if let ResultRecord::Structured { ok, output, .. } = result {
                    lines.push_str(&trace::tool_yaml(
                        &call.name,
                        &call.trace_args,
                        *ok,
                        output,
                        if index == 0 { calls.len() } else { 0 },
                    ));
                }
            }
            let lines = match self.trace.append(lines).await {
                Ok(lines) => lines,
                Err(err) => {
                    self.trace.broken = true;
                    self.emit("error", json!({"message": format!("trace: {err}")}));
                    return;
                }
            };
            self.trace.entries.extend(calls.iter().map(|call| {
                Entry::Call(CallRecord::Structured {
                    name: call.name.clone(),
                    args: call.trace_args.clone(),
                })
            }));
            self.trace
                .entries
                .extend(results.into_iter().map(Entry::Result));
            self.transcript(Transcript::Tools(&lines));
        }

        fn is_chat(&self) -> bool {
            self.output.is_chat()
        }

        fn user_entry(&self, from: Option<String>, text: String) -> Entry {
            if let Some(h) = &self.hitch {
                Entry::User(UserText::From {
                    from: from.unwrap_or_else(|| h.clone()),
                    text,
                })
            } else if let Some(from) = from {
                Entry::User(UserText::From { from, text })
            } else {
                Entry::User(UserText::Plain(text))
            }
        }

        fn exhausted(&self) -> Option<End> {
            if self.trace.broken {
                return Some(End::TraceError);
            }
            if self.stop.is_set() {
                return Some(End::Stopped);
            }
            if self.turns >= self.harness.budget.turns {
                return Some(End::TurnLimit(self.harness.budget.turns));
            }
            if self.deadline.is_some_and(|d| Instant::now() >= d) {
                return Some(End::TimeLimit(self.harness.budget.time.unwrap_or_default()));
            }
            None
        }

        fn fail(&mut self, message: String) {
            let provider_failure = message.starts_with("model error:");
            self.failure = Some(message.clone());
            if provider_failure {
                let detail = message.trim_start_matches("model error: ");
                let (code, summary) = if detail.starts_with("model connection:") {
                    (
                        "model_connection",
                        "Could not connect to the configured model endpoint.",
                    )
                } else if detail == "timeout" || detail == "partial response: timeout" {
                    ("model_timeout", "The model request timed out.")
                } else {
                    (
                        "model_error",
                        "The model provider could not complete this request.",
                    )
                };
                self.emit(
                    "error",
                    json!({"code": code, "message": summary, "detail": detail}),
                );
            } else {
                self.emit("error", json!({"message": message}));
            }
        }

        async fn drain_inbox(&mut self) {
            while !self.trace.broken {
                let Ok(m) = self.inbox.try_recv() else { break };
                let entry = self.user_entry(m.from, m.text);
                self.record(entry).await;
                if self.trace.broken || self.output.terminal.is_some() {
                    continue;
                }
                let body = match self.trace.entries.last() {
                    Some(Entry::User(UserText::Plain(text))) => json!({"from": null, "text": text}),
                    Some(Entry::User(UserText::From { from, text })) => {
                        json!({"from": from, "text": text})
                    }
                    _ => continue,
                };
                self.emit("user", body);
            }
        }

        pub async fn run(self) -> RunResult {
            self.run_with_trace().await.0
        }

        pub async fn run_with_trace(mut self) -> (RunResult, Trace) {
            self.emit("session_start", json!({"trace_id": self.trace.id}));
            let query = std::mem::take(&mut self.query);
            let user = self.user_entry(None, query);
            self.record(user).await;
            let end = match self.exhausted() {
                Some(end) => end,
                None => self.cycle().await,
            };
            self.inbox.close();
            self.drain_inbox().await;
            let end = if self.trace.broken {
                End::TraceError
            } else {
                end
            };
            self.emit("done", json!({"reason": end.tag()}));
            let ok = matches!(end, End::Answer | End::Finish);
            let result = RunResult {
                end,
                turns: self.turns,
                answer: self.answer.filter(|_| ok),
                text_output: self.output.transcript_error.take().map_or_else(
                    || {
                        self.output
                            .terminal
                            .take()
                            .and_then(|t| t.text)
                            .map_or(Ok(()), |text| text.finish(std::io::stdout().lock(), ok))
                    },
                    Err,
                ),
                message: match end {
                    End::ModelDown
                    | End::Truncated
                    | End::Filtered
                    | End::Refused
                    | End::NoAnswer => self.failure.unwrap_or_else(|| end.message()),
                    _ => end.message(),
                },
            };
            (result, self.trace)
        }

        fn retryable_model_error(error: &str) -> bool {
            error.starts_with("model connection: ") || error.starts_with("model stream: ")
        }

        async fn cycle(&mut self) -> End {
            let h = self.harness.clone();
            let mut first_model_error = None;
            loop {
                if let Some(end) = self.exhausted() {
                    return end;
                }
                self.drain_inbox().await;
                if let Some(end) = self.exhausted() {
                    return end;
                }
                let st = &h.stages[&self.stage];
                let Projection { request, skill, .. } =
                    match project_request(&h, st, &self.trace.entries).await {
                        Ok(request) => request,
                        Err(error) => {
                            self.fail(error);
                            return End::NoAnswer;
                        }
                    };
                let planning = skill.is_some();
                let limit = self
                    .deadline
                    .map(|d| d.saturating_duration_since(Instant::now()))
                    .unwrap_or(MODEL_TIMEOUT)
                    .min(MODEL_TIMEOUT);
                self.turns += 1;
                let reply = self.ask(&h, request, limit, planning).await;
                if self.trace.broken {
                    return End::TraceError;
                }
                let message = match reply {
                    Ok(m) => {
                        self.errors = 0;
                        m
                    }
                    Err(e) => {
                        if e == "stopped" || self.stop.is_set() {
                            return End::Stopped;
                        }
                        if self.deadline.is_some_and(|d| Instant::now() >= d) {
                            return End::TimeLimit(self.harness.budget.time.unwrap_or_default());
                        }
                        self.errors += 1;
                        if first_model_error.is_none() && Self::retryable_model_error(&e) {
                            first_model_error = Some(e.clone());
                        }
                        if self.output.terminal.is_none() {
                            eprintln!(
                                "[{}] model attempt {} failed: {}",
                                self.trace.id, self.errors, e
                            );
                        }
                        let terminal_error = e.starts_with("response truncated")
                            || e.starts_with("response filtered")
                            || !Self::retryable_model_error(&e)
                            || self.errors >= MAX_ERRORS;
                        if terminal_error {
                            let end = if e.starts_with("response truncated") {
                                End::Truncated
                            } else if e.starts_with("response filtered") {
                                End::Filtered
                            } else {
                                End::ModelDown
                            };
                            let detail = first_model_error.as_deref().unwrap_or(&e);
                            let message = if matches!(end, End::Truncated | End::Filtered) {
                                e.clone()
                            } else {
                                format!("model error: {detail}")
                            };
                            if matches!(end, End::Truncated) {
                                self.record(Entry::System(message.clone())).await;
                            }
                            self.fail(message);
                            return end;
                        }
                        self.transcript(Transcript::Waiting);
                        let mut stopped = self.stop.clone();
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(BACKOFF_MS * self.errors as u64)) => {},
                            _ = stopped.wait() => return End::Stopped,
                            _ = async {
                                match self.deadline {
                                    Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                                    None => std::future::pending::<()>().await,
                                }
                            } => return End::TimeLimit(self.harness.budget.time.unwrap_or_default()),
                        }
                        continue;
                    }
                };
                if let Some(refusal) = &message.refusal {
                    let note = format!("model refused: {refusal}");
                    self.record(Entry::System(note.clone())).await;
                    self.fail(note);
                    return End::Refused;
                }
                if planning {
                    let plan = message.content.unwrap_or_default();
                    if !message.tool_calls.is_empty() {
                        self.fail("skill planning response included tool calls".to_string());
                        return End::NoAnswer;
                    }
                    if plan.trim().is_empty() {
                        self.stalls += 1;
                        self.fail(
                            "skill planning requires a non-empty text response without tool calls"
                                .to_string(),
                        );
                        if self.stalls >= MAX_STALLS {
                            return End::NoAnswer;
                        }
                        continue;
                    }
                    if self.trace.broken {
                        return End::TraceError;
                    }
                    self.stalls = 0;
                    continue;
                }
                if let Some(end) = self.handle_reply(message).await {
                    return end;
                }
            }
        }

        async fn handle_reply(&mut self, message: Message) -> Option<End> {
            let text = message.content.unwrap_or_default();
            let has_text = !text.trim().is_empty();
            if message.tool_calls.is_empty() {
                if !has_text {
                    self.stalls += 1;
                    if !matches!(self.trace.entries.last(), Some(Entry::System(s)) if s == "empty model reply")
                    {
                        self.record(Entry::System("empty model reply".to_string()))
                            .await;
                    }
                    self.fail("empty model reply".to_string());
                    return if self.stalls >= MAX_STALLS {
                        Some(End::NoAnswer)
                    } else {
                        None
                    };
                }
                self.answer = Some(text);
                return Some(End::Answer);
            }
            self.stalls = 0;
            let calls: Vec<Call> = message.tool_calls.into_iter().map(Call::parse).collect();
            let skills = &self.harness.stages[&self.stage].skills;
            let finish_at = calls.iter().position(|c| c.name == "finish");
            if finish_at.is_none()
                && calls.len() > 1
                && calls.iter().any(|c| skills.contains_key(&c.name))
            {
                let mut results = Vec::with_capacity(calls.len());
                for c in &calls {
                    self.emit_call(c).await;
                    let output = "skill must be called alone; no calls were executed";
                    results.push(ResultRecord::Structured {
                        name: c.name.clone(),
                        ok: false,
                        output: output.into(),
                    });
                    self.emit_result(&c.name, output, false).await;
                }
                self.record_tools(&calls, results).await;
                self.fail("skill must be called alone; no calls were executed".to_string());
                return None;
            }

            if let Some(i) = finish_at {
                let mut results = Vec::with_capacity(calls.len());
                for (index, c) in calls.iter().enumerate() {
                    self.emit_call(c).await;
                    let result = if index != i {
                        "ignored: finish in same reply".to_string()
                    } else if let Some(err) = &c.err {
                        err.clone()
                    } else if !has_text {
                        "Provide the final answer as text; do not call finish without an answer."
                            .to_string()
                    } else {
                        c.args
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("done")
                            .chars()
                            .take(REASON)
                            .collect()
                    };
                    let ok = index == i && has_text && c.err.is_none();
                    self.emit_result(&c.name, &result, ok).await;
                    results.push(ResultRecord::Structured {
                        name: c.name.clone(),
                        ok,
                        output: result,
                    });
                }
                self.record_tools(&calls, results).await;
                if !has_text || calls[i].err.is_some() {
                    self.fail(
                        "finish requires a text answer; asking the model to continue".to_string(),
                    );
                    return None;
                }
                self.answer = Some(text);
                return Some(End::Finish);
            }
            self.run_calls(calls).await;
            None
        }

        async fn run_calls(&mut self, calls: Vec<Call>) {
            if !calls.is_empty() {
                self.transcript(Transcript::ToolPending);
            }
            let h = self.harness.clone();
            let mut transfer_seen = false;
            let mut jobs = Vec::with_capacity(calls.len());
            for (index, c) in calls.iter().enumerate() {
                self.emit_call(c).await;
                let ignored = c.name.starts_with("transfer_to_")
                    && std::mem::replace(&mut transfer_seen, true);
                let gate = self.rig.tool_gate.clone();
                let harness = h.clone();
                let stage = self.stage.clone();
                let call = c.clone();
                let trace_broken = self.trace.broken;
                let live = self
                    .output
                    .terminal
                    .as_ref()
                    .and_then(|terminal| terminal.tools.as_ref())
                    .map(|tx| exec::Live {
                        tx: tx.clone(),
                        id: index,
                        parallel: calls.len() > 1,
                    });
                jobs.push(tokio::spawn(async move {
                    if trace_broken {
                        exec::Outcome::err("interrupted: trace error".to_string())
                    } else if index >= MAX_CALLS {
                        exec::Outcome::err(format!("ignored: call limit {MAX_CALLS}"))
                    } else if ignored {
                        exec::Outcome::err("ignored: one transition per reply".to_string())
                    } else {
                        exec::execute(gate, harness, stage, call, live).await
                    }
                }));
            }
            let mut results = Vec::with_capacity(calls.len());
            let mut stopped = self.stop.clone();
            let mut interrupted: Option<&str> = None;
            for (index, c) in calls.iter().enumerate() {
                if self.trace.broken && interrupted.is_none() {
                    interrupted = Some("interrupted: trace error");
                }
                let result = if jobs[index].is_finished() {
                    // A call that finished before the stop signal keeps its real
                    // output; do not let the biased stop branch shadow it.
                    Some((&mut jobs[index]).await)
                } else if interrupted.is_none() {
                    tokio::select! {
                        biased;
                        result = &mut jobs[index] => Some(result),
                        _ = stopped.wait() => { interrupted = Some("interrupted: stop requested"); None },
                        _ = async {
                            match self.deadline {
                                Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                                None => std::future::pending::<()>().await,
                            }
                        } => { interrupted = Some("interrupted: time limit"); None },
                    }
                } else {
                    None
                };
                let result = match result {
                    Some(result) => result,
                    None => {
                        for job in &mut jobs[index..] {
                            if !job.is_finished() {
                                job.abort();
                            }
                        }
                        (&mut jobs[index]).await
                    }
                };
                let out = result.unwrap_or_else(|e| {
                    if e.is_cancelled() {
                        exec::Outcome::err(interrupted.unwrap_or("interrupted").to_string())
                    } else {
                        exec::Outcome::err(format!("execution: {e}"))
                    }
                });
                self.emit_result(&c.name, &out.text, out.ok).await;
                results.push(ResultRecord::Structured {
                    name: c.name.clone(),
                    ok: out.ok,
                    output: out.text,
                });
            }
            let start = self.trace.entries.len();
            self.record_tools(&calls, results).await;
            if self.trace.broken {
                return;
            }
            let next_stage = trace::stage(&self.trace.entries[start..], &self.stage, |name| {
                h.stages.contains_key(name)
            });
            if next_stage != self.stage {
                self.stage = next_stage;
            }
        }

        async fn ask(
            &mut self,
            h: &Harness,
            request: Value,
            limit: Duration,
            planning: bool,
        ) -> Result<Message, String> {
            let expires = tokio::time::Instant::now() + limit;
            let gate = self.rig.model_gate.clone();
            let mut stopped = self.stop.clone();
            let permit = match gate.try_acquire() {
                Ok(p) => p,
                Err(_) => {
                    self.transcript(Transcript::Waiting);
                    tokio::select! {
                        p = gate.acquire() => p.map_err(|_| "queue closed".to_owned())?,
                        _ = stopped.wait() => return Err("stopped".to_string()),
                        _ = tokio::time::sleep_until(expires) => return Err("timeout".to_string()),
                    }
                }
            };
            if self.stop.is_set() {
                return Err("stopped".to_string());
            }
            let http = self.rig.http.clone();
            self.transcript(Transcript::Begin);
            let body = axum::body::Bytes::from(
                serde_json::to_vec(&request).map_err(|error| format!("model request: {error}"))?,
            );
            self.output.snapshot(body.clone());
            let (tx, mut rx) = mpsc::channel::<String>(1);
            let network = async {
                let call = model::call_model(&http, h, body, Some(tx));
                tokio::select! {
                    r = tokio::time::timeout_at(expires, call) => r.unwrap_or_else(|_| Err("timeout".into())),
                    _ = stopped.wait() => Err("stopped".into()),
                }
            };
            let consume = async {
                let mut scalar = trace::ModelScalar::default();
                let mut observed = String::new();
                while let Some(text) = rx.recv().await {
                    let line = match scalar.append(&mut self.trace, &text).await {
                        Ok(line) => line,
                        Err(error) => {
                            self.trace.broken = true;
                            self.emit("error", json!({"message": format!("trace: {error}")}));
                            break;
                        }
                    };
                    observed.push_str(&text);
                    if self.is_chat() {
                        self.transcript(Transcript::ModelChunk {
                            yaml: line,
                            text: &text,
                        });
                    } else if !planning {
                        if let Some(output) = self.output.text_stream() {
                            output.append(&text, std::io::stdout().lock());
                        } else {
                            self.emit("delta", json!({"content": text}));
                        }
                    }
                }
                let recorded = !observed.is_empty();
                if recorded {
                    self.trace.entries.push(Entry::Model(observed));
                }
                recorded
            };
            let (out, recorded) = tokio::join!(network, consume);
            drop(permit);
            if self.trace.broken {
                return Err("trace write failed".into());
            }
            match out {
                Ok(mut m) => {
                    if recorded && let Some(Entry::Model(text)) = self.trace.entries.last() {
                        m.content = Some(text.clone());
                    }
                    if !m.reasoning.is_empty() {
                        // Reasoning is real model generation: keep it in the trace
                        // but never feed it back into the model context.
                        self.record(Entry::Reasoning(std::mem::take(&mut m.reasoning)))
                            .await;
                    }
                    match m.finish_reason.as_deref() {
                        Some("length") => {
                            Err("response truncated: raise params.max_tokens".to_string())
                        }
                        Some("content_filter") => {
                            Err("response filtered: content_filter".to_string())
                        }
                        _ => Ok(m),
                    }
                }
                Err(e) => {
                    if recorded {
                        Err(format!("partial response: {e}"))
                    } else {
                        Err(e)
                    }
                }
            }
        }
    }

    enum ModelNote<'a> {
        EmptyReply,
        Diagnostic(&'a str),
    }

    impl<'a> ModelNote<'a> {
        fn from_system(text: &'a str) -> Option<Self> {
            if text == "empty model reply" {
                Some(Self::EmptyReply)
            } else if text.starts_with("model refused: ") || text.starts_with("response truncated:")
            {
                Some(Self::Diagnostic(text))
            } else {
                None
            }
        }

        fn text(&self) -> &str {
            match self {
                Self::EmptyReply => {
                    "Your previous reply was empty. Respond with text or an available tool call."
                }
                Self::Diagnostic(text) => text,
            }
        }
    }

    fn pending_skill<'a>(stage: &Stage, entries: &'a [Entry]) -> Option<&'a str> {
        if stage.skills.is_empty() {
            return None;
        }
        for (index, entry) in entries.iter().enumerate().rev() {
            match entry {
                Entry::Model(text) if !text.trim().is_empty() => return None,
                Entry::System(text) if text.starts_with("model refused: ") => return None,
                Entry::Result(ResultRecord::Structured {
                    name,
                    ok: true,
                    output,
                }) if stage.skills.contains_key(name)
                    && output.strip_prefix("skill activated: ") == Some(name.as_str())
                    && index.checked_sub(1).is_some_and(|prev| {
                        matches!(&entries[prev],
                        Entry::Call(CallRecord::Structured { name: call, .. }) if call == name)
                    }) =>
                {
                    return Some(name);
                }
                _ => {}
            }
        }
        None
    }

    pub struct Projection<'a> {
        pub request: Value,
        pub skill: Option<&'a str>,
        pub history: crate::harness::HistoryWindow<'a>,
    }

    pub async fn project_request<'a>(
        harness: &Harness,
        stage: &'a Stage,
        entries: &'a [Entry],
    ) -> Result<Projection<'a>, String> {
        let skill = pending_skill(stage, entries);
        let instruction = if let Some(name) = skill {
            let text = exec::read_skill(&stage.skills[name])
                .await
                .map_err(|e| format!("skill {name}: {e}"))?;
            Some((name.to_owned(), text))
        } else {
            None
        };
        let history = stage.history.window(entries);
        let messages = build_selected_context(&history, stage, instruction.as_ref());
        let schemas = if skill.is_some() {
            &[][..]
        } else {
            &stage.schemas
        };
        Ok(Projection {
            request: model::request_body_with_params(
                stage.model.as_deref().unwrap_or(&harness.model),
                &stage.params,
                messages,
                schemas,
            ),
            skill,
            history,
        })
    }

    #[cfg(test)]
    fn build_context(
        entries: &[Entry],
        st: &Stage,
        skill: Option<&(String, String)>,
    ) -> Vec<Value> {
        build_selected_context(&st.history.window(entries), st, skill)
    }

    fn build_selected_context(
        window: &crate::harness::HistoryWindow<'_>,
        st: &Stage,
        skill: Option<&(String, String)>,
    ) -> Vec<Value> {
        let mut system = st.system.clone();
        if let Some((name, instr)) = skill {
            system.push_str(&format!("\n\nSkill {name} (planning turn only):\n{instr}\n\nWrite a concise actionable plan for yourself based on this skill and the current task. Do not answer the user or call tools in this turn."));
        }
        let planning = skill.is_some();
        let mut entries = window
            .iter()
            .filter(|entry| match entry {
                Entry::Stage(_) | Entry::Reasoning(_) => false,
                Entry::System(text) => ModelNote::from_system(text).is_some(),
                _ => true,
            })
            .enumerate()
            .peekable();
        let mut b = ContextBuilder::new();
        b.out.push(json!({"role": "system", "content": system}));
        while let Some((_, entry)) = entries.peek().copied() {
            if !planning
                && matches!(
                    entry,
                    Entry::Model(_) | Entry::Call(CallRecord::Structured { .. })
                )
            {
                let mut calls = entries.clone();
                let text = if let Entry::Model(text) = entry {
                    calls.next();
                    Some(text.as_str())
                } else {
                    None
                };
                if calls
                    .peek()
                    .is_some_and(|(_, e)| structured_call(e).is_some())
                {
                    let mut results = calls.clone();
                    let mut count = 0;
                    while results
                        .next_if(|(_, e)| structured_call(e).is_some())
                        .is_some()
                    {
                        count += 1;
                    }
                    let mut tail = results.clone();
                    let valid = calls.clone().take(count).all(|(_, call)| {
                        tail.next().is_some_and(|(_, result)| {
                            structured_call(call).map(|(name, _)| name)
                                == structured_result(result).map(|(name, _)| name)
                        })
                    }) && !tail
                        .peek()
                        .is_some_and(|(_, e)| structured_result(e).is_some());
                    if valid {
                        b.flush();
                        b.tool_turn(calls.take(count).zip(results), count, text);
                        entries = tail;
                    } else {
                        // Consume the whole invalid call run so no suffix becomes native.
                        if let Some(text) = text {
                            b.text("assistant", text);
                        }
                        for (_, call) in calls.take(count) {
                            b.text("assistant", &call.text());
                        }
                        entries = results;
                    }
                    continue;
                }
            }
            entries.next();
            match entry {
                Entry::Stage(_) | Entry::Reasoning(_) => {}
                Entry::User(_) | Entry::Result(_) => b.text("user", &entry.text()),
                Entry::System(text) => {
                    if let Some(note) = ModelNote::from_system(text) {
                        b.text("user", note.text());
                    }
                }
                Entry::Model(text) => b.text("assistant", text),
                Entry::Call(_) => b.text("assistant", &entry.text()),
            }
        }
        b.flush();
        b.out
    }

    /// Accumulates consecutive same-role text into one message, flushing before a
    /// tool turn so native calls stay separate from prose.
    struct ContextBuilder {
        out: Vec<Value>,
        buf: String,
        role: &'static str,
    }

    impl ContextBuilder {
        fn new() -> Self {
            Self {
                out: Vec::new(),
                buf: String::new(),
                role: "",
            }
        }

        fn flush(&mut self) {
            if !self.buf.is_empty() {
                self.out
                    .push(json!({"role": self.role, "content": std::mem::take(&mut self.buf)}));
            }
        }

        fn text(&mut self, role: &'static str, t: &str) {
            if self.role != role {
                self.flush();
                self.role = role;
            }
            if !self.buf.is_empty() {
                self.buf.push_str("\n\n");
            }
            self.buf.push_str(t);
        }
    }

    fn structured_call(e: &Entry) -> Option<(&str, &Value)> {
        match e {
            Entry::Call(CallRecord::Structured { name, args }) => Some((name, args)),
            _ => None,
        }
    }

    fn structured_result(e: &Entry) -> Option<(&str, &str)> {
        match e {
            Entry::Result(ResultRecord::Structured { name, output, .. }) => Some((name, output)),
            _ => None,
        }
    }

    impl ContextBuilder {
        fn tool_turn<'a>(
            &mut self,
            pairs: impl Iterator<Item = ((usize, &'a Entry), (usize, &'a Entry))>,
            count: usize,
            text: Option<&str>,
        ) {
            let assistant = self.out.len();
            self.out.push(Value::Null);
            let mut calls = Vec::with_capacity(count);
            for ((index, call), (_, result)) in pairs {
                if let (Some((name, args)), Some((_, output))) =
                    (structured_call(call), structured_result(result))
                {
                    let id = format!("call_{index}");
                    calls.push(json!({
                        "id": id,
                        "type": "function",
                        "function": {"name": name, "arguments": args.to_string()}
                    }));
                    self.out
                        .push(json!({"role": "tool", "tool_call_id": id, "content": output}));
                }
            }
            self.out[assistant] =
                json!({"role": "assistant", "content": text, "tool_calls": calls});
        }
    }

    #[cfg(test)]
    mod behavior_tests {
        use super::*;
        use crate::harness::History;
        use crate::model::{Function, ToolCall};

        async fn session() -> Session {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let path = std::env::temp_dir().join(format!(
                "uzda-behavior-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
                .unwrap();
            let _ = std::fs::remove_file(path);
            let stage = |next| Stage {
                system: String::new(),
                schemas: vec![],
                tools: HashMap::new(),
                skills: HashMap::new(),
                next,
                history: History::default(),
                model: None,
                params: Default::default(),
            };
            let harness = Arc::new(Harness {
                dir: Default::default(),
                endpoint: String::new(),
                model: String::new(),
                key: String::new(),
                params: Default::default(),
                budget: Default::default(),
                start: "a".into(),
                stages: HashMap::from([
                    ("a".into(), stage(vec!["b".into(), "c".into()])),
                    ("b".into(), stage(vec![])),
                    ("c".into(), stage(vec![])),
                ]),
            });
            let rig = Rig {
                http: reqwest::Client::new(),
                model_gate: Arc::new(Semaphore::new(1)),
                tool_gate: Arc::new(Semaphore::new(1)),
                live: Arc::new(Mutex::new(HashMap::new())),
            };
            Session::new(
                rig,
                harness,
                Trace {
                    id: "test".into(),
                    file,
                    entries: vec![],
                    len: 0,
                    broken: false,
                    open_scalar: false,
                },
                String::new(),
                None,
            )
            .ok()
            .unwrap()
        }

        fn call(name: &str) -> ToolCall {
            ToolCall {
                function: Function {
                    name: name.into(),
                    arguments: "{}".into(),
                },
            }
        }

        #[tokio::test]
        async fn empty_nudge_is_single_trace_entry_and_merged_in_context() {
            let mut s = session().await;
            s.record(Entry::User(UserText::Plain("question".into())))
                .await;
            assert!(
                s.handle_reply(Message {
                    content: None,
                    tool_calls: vec![],
                    ..Default::default()
                })
                .await
                .is_none()
            );
            let h = s.harness.clone();
            let messages = build_context(&s.trace.entries, &h.stages["a"], None);
            assert_eq!(messages.len(), 2);
            assert_eq!(
                messages[1]["content"],
                "question\n\nYour previous reply was empty. Respond with text or an available tool call."
            );
            assert!(matches!(
                s.handle_reply(Message {
                    content: None,
                    tool_calls: vec![],
                    ..Default::default()
                })
                .await,
                Some(End::NoAnswer)
            ));
            assert_eq!(
                s.trace
                    .entries
                    .iter()
                    .filter(|e| matches!(e, Entry::System(t) if t == "empty model reply"))
                    .count(),
                1
            );
        }

        #[tokio::test]
        async fn context_is_read_only_even_with_a_live_trace() -> anyhow::Result<()> {
            let mut s = session().await;
            s.record(Entry::User(UserText::Plain("question".into())))
                .await;
            let stage = &s.harness.stages["a"];
            let entries = s.trace.entries.clone();
            let len = s.trace.file.metadata().await?.len();
            let live = crate::lock(&s.rig.live).len();
            let first = build_context(&entries, stage, None);
            assert_eq!(first, build_context(&s.trace.entries, stage, None));
            assert_eq!(first[1]["content"], "question");
            assert_eq!(s.trace.entries, entries);
            assert_eq!(s.trace.file.metadata().await?.len(), len);
            assert_eq!(crate::lock(&s.rig.live).len(), live);
            Ok(())
        }

        #[test]
        fn tool_groups_ignore_lifecycle_notes_and_degrade_at_history_boundary() -> anyhow::Result<()>
        {
            let dir = ManifestFixture::new()?;
            dir.write("manifest.yaml", "model: {url: 'http://localhost/v1'}\nstages: [{name: full, desc: Full}, {name: brief, desc: Brief, history: brief}]\n")?;
            let h = crate::harness::compile(&dir.0.join("manifest.yaml"))?;
            let entries = vec![
                Entry::System("start".into()),
                Entry::Call(CallRecord::Structured {
                    name: "a".into(),
                    args: json!({}),
                }),
                Entry::System("done: old".into()),
                Entry::Call(CallRecord::Structured {
                    name: "b".into(),
                    args: json!({}),
                }),
                Entry::Stage("brief".into()),
                Entry::Result(ResultRecord::Structured {
                    name: "a".into(),
                    ok: true,
                    output: "first".into(),
                }),
                Entry::Result(ResultRecord::Structured {
                    name: "b".into(),
                    ok: true,
                    output: "second".into(),
                }),
            ];
            let full = build_context(&entries, &h.stages["full"], None);
            let calls = full[1]["tool_calls"]
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("missing native calls"))?;
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0]["id"], "call_0");
            assert_eq!(calls[1]["id"], "call_1");
            for (call, result) in calls.iter().zip(&full[2..]) {
                assert_eq!(result["role"], "tool");
                assert_eq!(call["id"], result["tool_call_id"]);
            }
            assert_eq!(full.len(), 4);
            let mut clipped = entries;
            clipped.extend((0..6).map(|i| Entry::User(UserText::Plain(format!("message {i}")))));
            let brief = build_context(&clipped, &h.stages["brief"], None);
            assert!(brief.iter().all(|message| message.get("tool_calls").is_none() && message["role"] != "tool"));
            assert!(brief.iter().any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .is_some_and(|text| text.contains("first") && text.contains("second"))
            }));
            Ok(())
        }

        #[tokio::test]
        async fn incomplete_tool_batch_cannot_project_a_valid_looking_suffix() {
            let s = session().await;
            let entries = [
                Entry::Model("Checking.".into()),
                Entry::Call(CallRecord::Structured {
                    name: "a".into(),
                    args: json!({}),
                }),
                Entry::Call(CallRecord::Structured {
                    name: "b".into(),
                    args: json!({}),
                }),
                Entry::Result(ResultRecord::Structured {
                    name: "b".into(),
                    ok: true,
                    output: "second".into(),
                }),
            ];
            let context = build_context(&entries, &s.harness.stages["a"], None);
            assert_eq!(context.len(), 3);
            assert_eq!(
                context[1],
                json!({"role": "assistant", "content": "Checking.\n\na({})\n\nb({})"})
            );
            assert_eq!(context[2], json!({"role": "user", "content": "second"}));
            let mut extra = entries[2..].to_vec();
            extra.push(entries[3].clone());
            let context = build_context(&extra, &s.harness.stages["a"], None);
            assert!(context.iter().all(|message| message.get("tool_calls").is_none() && message["role"] != "tool"));
        }

        #[tokio::test]
        async fn snapshot_matches_provider_request_bytes() -> anyhow::Result<()> {
            let fixture = ManifestFixture::new()?;
            for replace in [false, true] {
                let (endpoint, received) = crate::netmock::mock_model_raw("data: [DONE]\n\n").await;
                let mode = if replace { "replace" } else { "overlay" };
                fixture.write("request.yaml", &format!(
                    "model: {{url: {}}}\nmessages:\n  - name: demo\n    val: [{{user: example}}]\nstages:\n  - name: main\n    desc: Main.\n    history: {{use: demo, mode: {mode}}}\n",
                    endpoint.trim_end_matches("/chat/completions")
                ))?;
                let harness = crate::harness::compile(&fixture.0.join("request.yaml"))?;
                let mut session = session().await;
                let snapshot = RequestSnapshot::default();
                session = session.with_request_snapshot(snapshot.clone());
                let entries = [
                    Entry::User(UserText::Plain("live question".into())),
                    Entry::Call(CallRecord::Structured {
                        name: "read".into(),
                        args: json!({}),
                    }),
                    Entry::Result(ResultRecord::Structured {
                        name: "read".into(),
                        ok: true,
                        output: "live result".into(),
                    }),
                ];
                let projection = project_request(&harness, &harness.stages["main"], &entries)
                    .await
                    .map_err(anyhow::Error::msg)?;
                let messages = projection.request["messages"].as_array().unwrap();
                assert_eq!(
                    messages.iter().any(|m| m.get("tool_calls").is_some()),
                    !replace
                );
                assert_eq!(messages.iter().any(|m| m["role"] == "tool"), !replace);
                assert_eq!(messages.iter().any(|m| m["content"] == "example"), replace);
                let expected = serde_json::to_vec(&projection.request)?;
                session
                    .ask(&harness, projection.request, Duration::from_secs(3), false)
                    .await
                    .map_err(anyhow::Error::msg)?;
                assert_eq!(received.await?, expected);
                assert_eq!(snapshot.bytes().as_deref(), Some(expected.as_slice()));
                assert!(session.trace.entries.is_empty());
            }
            Ok(())
        }

        #[tokio::test]
        async fn http_dump_reproduces_planning_request_at_trace_prefix() -> anyhow::Result<()> {
            use axum::{Router, routing::get};

            let fixture = ManifestFixture::new()?;
            let (endpoint, received) = crate::netmock::mock_model_raw(concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"A concrete plan.\"}}]}\n\n",
                "data: [DONE]\n\n"
            ))
            .await;
            fixture.write("manifest.yaml", &format!(
                "model: {{url: {}}}\nskills:\n  - name: review\n    instr: !file review.md\nbudget: {{turns: 1}}\n",
                endpoint.trim_end_matches("/chat/completions")
            ))?;
            fixture.write(
                "review.md",
                "Inspect the evidence before drawing conclusions.",
            )?;
            let manifest = fixture.0.join("manifest.yaml");
            let harness = Arc::new(crate::harness::compile(&manifest)?);
            let trace = Trace::create()
                .await
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let id = trace.id.clone();
            struct RemoveTrace(std::path::PathBuf);
            impl Drop for RemoveTrace {
                fn drop(&mut self) {
                    let _ = std::fs::remove_file(&self.0);
                }
            }
            let trace_file =
                RemoveTrace(trace::trace_path(&id).map_err(|e| anyhow::anyhow!("{e:?}"))?);
            let mut s = Session::new(
                session().await.rig.clone(),
                harness.clone(),
                trace,
                "Review this.".into(),
                None,
            )
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            let user = Entry::User(UserText::Plain("Review this.".into()));
            s.record(user).await;
            s.handle_reply(Message {
                tool_calls: vec![call("review")],
                ..Default::default()
            })
            .await;
            let at = s.trace.entries.len();
            assert_eq!(at, 3);
            assert!(matches!(s.cycle().await, End::TurnLimit(1)));
            let sent = received.await?;
            let before = tokio::fs::read(&trace_file.0).await?;
            assert!(!String::from_utf8_lossy(&before).contains("Inspect the evidence"));

            let app = crate::api::App::build(&manifest, harness)?;
            let router = Router::new()
                .route("/dump/{id}", get(crate::api::dump))
                .with_state(app);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/dump/{id}", listener.local_addr()?);
            let server = tokio::spawn(async move { axum::serve(listener, router).await });
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()?;
            let result = async {
                let historical: Value = client
                    .get(format!("{url}?at={at}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                assert_eq!(historical["meta"]["planning_skill"], "review");
                assert_eq!(serde_json::to_vec(&historical["request"])?, sent);
                let latest: Value = client
                    .get(&url)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                assert!(latest["meta"]["planning_skill"].is_null());
                assert_eq!(latest["request"]["tool_choice"], "auto");
                assert_eq!(tokio::fs::read(&trace_file.0).await?, before);
                Ok::<(), anyhow::Error>(())
            }
            .await;
            server.abort();
            result
        }

        #[tokio::test]
        async fn planning_refusal_is_not_recorded_as_a_plan() -> anyhow::Result<()> {
            let (endpoint, request) = crate::netmock::mock_model(
                "data: {\"choices\":[{\"delta\":{\"content\":\"not a plan\",\"refusal\":\"declined\"}}]}\n\ndata: [DONE]\n\n",
            ).await;
            let mut s = session().await;
            Arc::get_mut(&mut s.harness)
                .ok_or_else(|| anyhow::anyhow!("shared test harness"))?
                .endpoint = endpoint;
            let fixture = ManifestFixture::new()?;
            fixture.write("review.md", "Plan a review.")?;
            Arc::get_mut(&mut s.harness)
                .ok_or_else(|| anyhow::anyhow!("shared test harness"))?
                .stages
                .get_mut(&s.stage)
                .ok_or_else(|| anyhow::anyhow!("missing test stage"))?
                .skills
                .insert("review".into(), fixture.0.join("review.md"));
            s.handle_reply(Message {
                tool_calls: vec![call("review")],
                ..Default::default()
            })
            .await;
            assert!(matches!(s.cycle().await, End::Refused));
            assert_eq!(
                s.trace.entries[2..],
                [
                    Entry::Model("not a plan".into()),
                    Entry::System("model refused: declined".into())
                ]
            );
            let request = request.await?;
            assert!(
                request["messages"][0]["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("planning turn only"))
            );
            Ok(())
        }

        #[tokio::test]
        async fn special_calls_emit_one_result_each() {
            let mut s = session().await;
            s.handle_reply(Message {
                content: Some("answer".into()),
                tool_calls: vec![call("x"), call("finish"), call("y")],
                ..Default::default()
            })
            .await;
            let frames = s.channel().snapshot(0);
            let kinds: Vec<_> = frames
                .iter()
                .filter(|f| f.kind == "call" || f.kind == "result")
                .map(|f| f.kind.as_str())
                .collect();
            assert_eq!(
                kinds,
                ["call", "result", "call", "result", "call", "result"]
            );
            let records: Vec<_> = s
                .trace
                .entries
                .iter()
                .filter(|e| matches!(e, Entry::Call(_) | Entry::Result(_)))
                .collect();
            assert_eq!(records.len(), 6);
        }

        #[tokio::test]
        async fn excess_calls_get_results_and_inbox_preserves_sender() {
            let mut s = session().await;
            let tx = crate::lock(&s.rig.live).get("test").unwrap().inbox.clone();
            tx.try_send(Inbox {
                from: Some("alice".into()),
                text: "hello".into(),
            })
            .unwrap();
            s.drain_inbox().await;
            assert!(
                matches!(&s.trace.entries[0], Entry::User(UserText::From { from, text }) if from == "alice" && text == "hello")
            );
            let calls = (0..MAX_CALLS + 1)
                .map(|_| Call::parse(call("unknown")))
                .collect();
            s.run_calls(calls).await;
            let frames = s.channel().snapshot(0);
            assert_eq!(
                frames.iter().filter(|f| f.kind == "call").count(),
                MAX_CALLS + 1
            );
            assert_eq!(
                frames.iter().filter(|f| f.kind == "result").count(),
                MAX_CALLS + 1
            );
            assert!(s.trace.entries.iter().any(|e| matches!(e, Entry::Result(ResultRecord::Structured { output, .. }) if output.contains("call limit"))));
        }

        #[tokio::test]
        async fn inbox_write_failure_does_not_publish_user_event() {
            let mut s = session().await;
            s.trace.len = crate::budget::MAX_TRACE;
            let tx = crate::lock(&s.rig.live).get("test").unwrap().inbox.clone();
            tx.try_send(Inbox {
                from: None,
                text: "not recorded".into(),
            })
            .unwrap();
            s.drain_inbox().await;
            assert!(s.trace.broken);
            assert!(s.trace.entries.is_empty());
            let frames = s.channel().snapshot(0);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].kind, "error");
        }

        #[tokio::test]
        async fn new_turn_events_are_newer_than_previous_turn_cursor() {
            let first = session().await;
            first.emit("done", json!({}));
            let previous = first.channel().snapshot(0)[0].seq;
            drop(first);
            let second = session().await;
            second.emit("session_start", json!({}));
            let replay = second.channel().snapshot(previous);
            assert_eq!(replay.len(), 1);
            assert_eq!(replay[0].kind, "session_start");
            assert!(replay[0].seq > previous);
        }

        #[test]
        fn replay_gap_only_after_eviction() {
            let ch = Channel::new();
            for seq in 1..=crate::budget::REPLAY as u64 + 1 {
                ch.push(Frame {
                    seq: seq * 10,
                    kind: "test".into(),
                    body: String::new(),
                });
            }
            assert_eq!(ch.snapshot(10)[0].seq, 20);
            assert_eq!(ch.snapshot(5)[0].kind, "lagged");
        }

        #[tokio::test]
        async fn finish_ignores_other_calls_and_transfer_only_occurs_once() {
            let mut s = session().await;
            assert!(matches!(
                s.handle_reply(Message {
                    content: Some("answer".into()),
                    tool_calls: vec![call("transfer_to_b"), call("finish"), call("transfer_to_c")],
                    ..Default::default()
                })
                .await,
                Some(End::Finish)
            ));
            assert_eq!(s.stage, "a");
            assert_eq!(
                s.trace
                    .entries
                    .iter()
                    .filter(
                        |e| matches!(e, Entry::Result(crate::trace::ResultRecord::Structured { output, .. }) if output == "ignored: finish in same reply")
                    )
                    .count(),
                2
            );
            s.run_calls(vec![
                Call::parse(call("transfer_to_b")),
                Call::parse(call("transfer_to_c")),
            ])
            .await;
            assert_eq!(s.stage, "b");
            assert!(s.trace.entries.iter().any(
                |e| matches!(e, Entry::Result(crate::trace::ResultRecord::Structured { output, .. }) if output == "ignored: one transition per reply")
            ));
        }

        struct ManifestFixture(std::path::PathBuf);

        impl ManifestFixture {
            fn new() -> anyhow::Result<Self> {
                let path = std::env::temp_dir().join(format!(
                    "uzda-manifest-{}-{}",
                    std::process::id(),
                    SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
                ));
                std::fs::create_dir(&path)?;
                Ok(Self(path.canonicalize()?))
            }

            fn write(&self, path: &str, text: &str) -> std::io::Result<()> {
                std::fs::write(self.0.join(path), text)
            }
        }

        impl Drop for ManifestFixture {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        #[test]
        fn file_refs_reload_without_rewriting_manifest() -> anyhow::Result<()> {
            let dir = ManifestFixture::new()?;
            let manifest = concat!(
                "model: {url: 'http://localhost/v1'}\nparams: !file params.yaml\n",
                "prompts: [{name: base, text: !file 'base prompt.yaml'}]\n"
            );
            let path = dir.0.join("manifest.yaml");
            dir.write("manifest.yaml", manifest)?;
            // Prompt refs read raw text even if the filename ends in .yaml.
            dir.write(
                "base prompt.yaml",
                "first: [literal text\n!include not-read.txt\n",
            )?;
            dir.write("params.yaml", "max_tokens: 32\n")?;
            let first = crate::harness::compile(&path)?;
            assert!(
                first.stages["default"]
                    .system
                    .starts_with("first: [literal text\n!include not-read.txt")
            );
            assert_eq!(first.params.max_tokens, Some(32));

            dir.write("base prompt.yaml", "second prompt\n")?;
            dir.write("params.yaml", "max_tokens: 64\n")?;
            let reloaded = crate::harness::compile(&path)?;
            assert!(
                reloaded.stages["default"]
                    .system
                    .starts_with("second prompt")
            );
            assert_eq!(reloaded.params.max_tokens, Some(64));
            assert_eq!(first.params.max_tokens, Some(32));
            assert_eq!(std::fs::read(path)?, manifest.as_bytes());
            Ok(())
        }

        #[test]
        fn file_refs_reject_invalid_targets() -> anyhow::Result<()> {
            use anyhow::Context;

            let dir = ManifestFixture::new()?;
            let outside = ManifestFixture::new()?;
            outside.write("outside.txt", "outside")?;
            let assert_rejected = |spec: &str, expected: &str| -> anyhow::Result<()> {
                let path = crate::yaml::quote(spec);
                for reference in [format!("text: !file {path}"), format!("path: {path}")] {
                    dir.write(
                        "manifest.yaml",
                        &format!("model: {{url: 'http://localhost/v1'}}\nprompts: [{{name: base, {reference}}}]\n"),
                    )?;
                    let error = crate::harness::compile(&dir.0.join("manifest.yaml"))
                        .err()
                        .context("invalid reference was accepted")?;
                    let error = format!("{error:#}");
                    assert!(
                        error.contains(expected) && error.contains("prompts[base].path"),
                        "{error}"
                    );
                }
                Ok(())
            };
            assert_rejected("../outside.txt", "relative path without '..'")?;
            assert_rejected(
                outside
                    .0
                    .join("outside.txt")
                    .to_str()
                    .context("non-UTF-8 test path")?,
                "relative path without '..'",
            )?;
            assert_rejected(".", "not a regular file")?;
            #[cfg(unix)]
            {
                std::os::unix::fs::symlink(
                    outside.0.join("outside.txt"),
                    dir.0.join("escape.txt"),
                )?;
                assert_rejected("escape.txt", "outside the root")?;
            }
            for record in ["- user: !file outside.txt\n", "- user: !unknown text\n"] {
                assert!(crate::trace::parse_records(record).is_err());
                dir.write("history.yaml", record)?;
                dir.write(
                    "manifest.yaml",
                    "model: {url: 'http://localhost/v1'}\nmessages: [{name: demo, val: !file history.yaml}]\n",
                )?;
                assert!(crate::harness::compile(&dir.0.join("manifest.yaml")).is_err());
            }
            Ok(())
        }

        #[cfg(unix)]
        #[tokio::test]
        async fn chat_reports_tool_wait_before_timeout_without_recording_status()
        -> anyhow::Result<()> {
            let (endpoint, request) = crate::netmock::mock_model(concat!(
                "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,",
                "\"function\":{\"name\":\"pause\",\"arguments\":\"{}\"}}]}}]}\n\n",
                "data: [DONE]\n\n"
            ))
            .await;
            let dir = ManifestFixture::new()?;
            let manifest = format!(
                "model: {{url: {}}}\ncmds: [{{name: pause, run: 'sleep 10', timeout: 50ms}}]\nbudget: {{turns: 1}}\n",
                endpoint.trim_end_matches("/chat/completions")
            );
            dir.write("manifest.yaml", &manifest)?;
            let mut session = session().await;
            session.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
            session.stage.clone_from(&session.harness.start);
            session.query = "?".into();
            let mut events = Vec::new();
            let (tx, mut rx) = mpsc::unbounded_channel();
            let session = session.with_terminal(Terminal {
                tools: None,
                verbose: false,
                text: None,
                transcript: Some(Box::new(move |event| {
                    let event = match event {
                        Transcript::Begin => "model".into(),
                        Transcript::ToolPending => "pending".into(),
                        Transcript::Tools(lines) => lines.to_owned(),
                        _ => return Ok(()),
                    };
                    let _ = tx.send(event);
                    Ok(())
                })),
            });
            let task = tokio::spawn(session.run_with_trace());
            let (result, trace) = tokio::time::timeout(Duration::from_secs(3), task).await??;
            while let Ok(event) = rx.try_recv() {
                events.push(event);
            }
            assert_eq!(events.len(), 3);
            assert_eq!(events[0], "model");
            assert_eq!(events[1], "pending");
            assert!(matches!(result.end, End::TurnLimit(1)));
            assert!(
                matches!(&trace.entries[2], Entry::Result(ResultRecord::Structured { ok: false, output, .. }) if output.starts_with("timeout"))
            );
            assert_eq!(
                crate::trace::parse_records(&events[2]),
                Ok(trace.entries[1..3].to_vec())
            );
            assert_eq!(request.await?["messages"][1]["content"], "?");
            Ok(())
        }

        #[test]
        fn transient_provider_errors_are_retryable_but_protocol_errors_are_not() {
            assert!(Session::retryable_model_error("model connection: refused"));
            assert!(Session::retryable_model_error(
                r#"model stream: {"code":"model_error","message":"temporary"}"#
            ));
            assert!(!Session::retryable_model_error(
                "stream parse: invalid JSON"
            ));
            assert!(!Session::retryable_model_error(
                "model response exceeds limit"
            ));
        }

        #[tokio::test]
        async fn provider_error_is_reported_without_polluting_the_trace() -> anyhow::Result<()> {
            let (endpoint, request) = crate::netmock::mock_model(
                "data: {\"error\":{\"message\":\"provider unavailable\"}}\n\n",
            )
            .await;
            let dir = ManifestFixture::new()?;
            dir.write(
                "manifest.yaml",
                &format!(
                    "model: {{url: {}}}\n",
                    endpoint.trim_end_matches("/chat/completions")
                ),
            )?;
            let mut session = session().await;
            session.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
            session.stage.clone_from(&session.harness.start);
            session.query = "question".into();
            let (result, trace) = session.run_with_trace().await;
            assert!(matches!(result.end, End::ModelDown));
            assert!(result.message.contains("provider unavailable"));
            assert_eq!(
                trace.entries,
                vec![Entry::User(UserText::Plain("question".into()))]
            );
            assert_eq!(request.await?["messages"][1]["content"], "question");
            Ok(())
        }

        #[tokio::test]
        async fn message_sources_reach_the_model_request() -> anyhow::Result<()> {
            let dir = ManifestFixture::new()?;
            let write = |path: &str, text: &str| dir.write(path, text);
            std::fs::create_dir(dir.0.join("nested"))?;
            write("nested/prompt.md", "# Imported prompt\n")?;
            write("nested/prompt.yaml", "text: !include prompt.md\n")?;
            write("params.yaml", "max_tokens: 32\nseed: -7\n")?;
            write(
                "args.yaml",
                "type: object\nadditionalProperties: false\nproperties:\n  label: {type: string, description: Label, default: ok, enum: [ok], pattern: '^ok$', maxLength: 2}\n  count: {type: integer}\n",
            )?;
            #[cfg(unix)]
            {
                assert_eq!(
                    crate::include::chat("!include nested/prompt.md", &dir.0)?,
                    "# Imported prompt\n"
                );
                assert_eq!(
                    crate::include::chat("!include params.yaml", &dir.0)?,
                    "max_tokens: 32\nseed: -7\n"
                );
                assert!(crate::include::chat("!include ../prompt.md", &dir.0).is_err());
                std::os::unix::fs::symlink(std::env::temp_dir(), dir.0.join("escape"))?;
                assert!(
                    crate::include::chat("!include escape", &dir.0)
                        .unwrap_err()
                        .to_string()
                        .contains("outside the root")
                );
                write("large.txt", &"x".repeat(crate::budget::MAX_QUERY + 1))?;
                assert!(
                    crate::include::chat("!include large.txt", &dir.0)
                        .unwrap_err()
                        .to_string()
                        .contains("exceeds")
                );
            }
            write("manifest.yaml", "!include cycle.yaml\n")?;
            write("cycle.yaml", "!include manifest.yaml\n")?;
            let cycle = crate::harness::compile(&dir.0.join("manifest.yaml"));
            assert!(
                cycle
                    .err()
                    .is_some_and(|e| format!("{e:#}").contains("cyclic !include"))
            );
            assert!(crate::trace::parse_records("- user: !include missing.txt\n").is_err());
            write(
                "saved.yaml",
                &format!(
                    "- user: example\n{}{}- call: legacy-call\n- result: legacy-result\n",
                    crate::trace::tool_yaml("print", &json!({"args":"a"}), true, "first", 2),
                    crate::trace::tool_yaml("print", &json!({"args":"b"}), true, "second", 0)
                ),
            )?;
            write("skill.md", "Imported skill instruction.\n")?;
            for (source, history, mode, live) in [
                ("path: saved.yaml", "demo", "overlay", true),
                ("val: !include saved.yaml", "demo", "overlay", true),
                ("val: !file saved.yaml", "demo", "replace", false),
                ("val: !file saved.yaml", "!file saved.yaml", "overlay", true),
            ] {
                let (endpoint, captured) = crate::netmock::mock_model("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").await;
                let url = endpoint.trim_end_matches("/chat/completions");
                write(
                    "manifest.yaml",
                    &format!(
                        "model: {{url: {url}}}\nparams: !file params.yaml\nprompts:\n  - {{name: base, text: !file nested/prompt.md}}\nmessages:\n  - {{name: demo, {source}}}\nskills:\n  - {{name: inspect, instr: !file skill.md}}\ncmds:\n  - {{name: print, run: 'printf {{label}} {{count}}', schema: !file args.yaml}}\nstages:\n  - name: z_first\n    desc: First.\n    prompt: [base]\n    calls: [print]\n    skills: [inspect]\n    history: {{use: {history}, mode: {mode}}}\n  - {{name: a_second, desc: Second.}}\n"
                    ),
                )?;
                let mut s = session().await;
                s.harness = Arc::new(crate::harness::compile(&dir.0.join("manifest.yaml"))?);
                assert_eq!(s.harness.start, "z_first");
                s.stage = s.harness.start.clone();
                s.query = "live question".into();
                assert!(matches!(s.run().await.end, End::Answer));
                let request = tokio::time::timeout(Duration::from_secs(2), captured).await??;
                assert_eq!(request["max_tokens"], 32);
                assert_eq!(request["seed"], -7);
                let properties = &request["tools"][0]["function"]["parameters"]["properties"];
                assert_eq!(
                    properties["label"],
                    json!({"type":"string", "description":"Label", "default":"ok", "enum":["ok"], "pattern":"^ok$", "maxLength":2})
                );
                assert_eq!(properties["count"]["type"], "integer");
                let messages = request["messages"].as_array().unwrap();
                assert!(
                    messages[0]["content"]
                        .as_str()
                        .unwrap()
                        .starts_with("# Imported prompt\n")
                );
                assert_eq!(messages[1]["content"], "example");
                let calls = messages[2]["tool_calls"].as_array().unwrap();
                assert_eq!(calls.len(), 2);
                assert_ne!(calls[0]["id"], calls[1]["id"]);
                for (i, output) in ["first", "second"].into_iter().enumerate() {
                    assert_eq!(messages[3 + i]["role"], "tool");
                    assert_eq!(messages[3 + i]["tool_call_id"], calls[i]["id"]);
                    assert_eq!(messages[3 + i]["content"], output);
                }
                assert_eq!(messages[5]["content"], "legacy-call");
                assert_eq!(
                    messages[6]["content"]
                        .as_str()
                        .unwrap()
                        .contains("live question"),
                    live
                );
            }
            Ok(())
        }

        #[tokio::test]
        async fn partial_generation_is_recorded_when_stop_arrives_mid_stream() {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                if let Ok((mut sock, _)) = listener.accept().await {
                    let mut buf = [0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n";
                    let payload = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n";
                    let chunk = format!("{:x}\r\n{}\r\n", payload.len(), payload);
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(chunk.as_bytes()).await;
                    let _ = sock.flush().await;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            });
            let path = std::env::temp_dir().join(format!(
                "uzda-partial-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
                .unwrap();
            let stage = Stage {
                system: String::new(),
                schemas: vec![],
                tools: HashMap::new(),
                skills: HashMap::new(),
                next: vec![],
                history: History::default(),
                model: None,
                params: Default::default(),
            };
            let harness = Arc::new(Harness {
                dir: Default::default(),
                endpoint: format!("http://{addr}/v1/chat/completions"),
                model: "m".into(),
                key: String::new(),
                params: Default::default(),
                budget: Default::default(),
                start: "a".into(),
                stages: HashMap::from([("a".into(), stage)]),
            });
            let rig = Rig {
                http: reqwest::Client::new(),
                model_gate: Arc::new(Semaphore::new(1)),
                tool_gate: Arc::new(Semaphore::new(1)),
                live: Arc::new(Mutex::new(HashMap::new())),
            };
            let mut session = Session::new(
                rig,
                harness,
                Trace {
                    id: "partial-test".into(),
                    file,
                    entries: vec![],
                    len: 0,
                    broken: false,
                    open_scalar: false,
                },
                String::new(),
                None,
            )
            .ok()
            .unwrap();
            let h = session.harness.clone();
            let messages = vec![json!({"role": "user", "content": "hi"})];
            let res = session
                .ask(
                    &h,
                    model::request_body(&h, messages, &[]),
                    Duration::from_millis(300),
                    false,
                )
                .await;
            server.abort();
            assert!(res.is_err());
            assert!(
                session
                    .trace
                    .entries
                    .iter()
                    .any(|e| matches!(e, Entry::Model(t) if t == "hello")),
                "partial model text must be recorded: {:?}",
                session.trace.entries
            );
            drop(session);
            let _ = tokio::fs::remove_file(path).await;
        }
    }

    #[cfg(all(test, unix))]
    mod cancellation_tests {
        use super::*;
        use crate::harness::{History, Tool};

        #[tokio::test]
        async fn parallel_calls_stop_and_results_remain_ordered() {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let dir = std::env::temp_dir().join(format!(
                "uzda-parallel-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            tokio::fs::create_dir(&dir).await.unwrap();
            let file = tokio::fs::File::create(dir.join("trace")).await.unwrap();
            let tool = |script: &str| Tool {
                run: vec!["sh".into(), "-c".into(), script.into()],
                timeout: Duration::from_secs(20),
                shell: false,
                params: None,
                argv: None,
                uid: None,
                gid: None,
            };
            let stage = Stage {
                system: String::new(),
                schemas: vec![],
                tools: HashMap::from([
                    ("first".into(), tool("touch first; exec sleep 10")),
                    ("second".into(), tool("touch second; exec sleep 10")),
                    ("fast".into(), tool("echo complete")),
                ]),
                skills: HashMap::new(),
                next: vec![],
                history: History::default(),
                model: None,
                params: Default::default(),
            };
            let harness = Arc::new(Harness {
                dir: dir.clone(),
                endpoint: String::new(),
                model: String::new(),
                key: String::new(),
                params: Default::default(),
                budget: Default::default(),
                start: "default".into(),
                stages: HashMap::from([("default".into(), stage)]),
            });
            let live: Registry = Arc::new(Mutex::new(HashMap::new()));
            let rig = Rig {
                http: reqwest::Client::new(),
                model_gate: Arc::new(Semaphore::new(1)),
                tool_gate: Arc::new(Semaphore::new(3)),
                live: live.clone(),
            };
            let trace = Trace {
                id: "parallel-test".into(),
                file,
                entries: vec![],
                len: 0,
                broken: false,
                open_scalar: false,
            };
            let mut session = Session::new(rig, harness, trace, String::new(), None)
                .unwrap_or_else(|_| panic!("session creation failed"));
            let calls = ["first", "second", "fast"]
                .into_iter()
                .map(|name| Call {
                    name: name.into(),
                    args: Default::default(),
                    trace_args: json!({}),
                    err: None,
                })
                .collect();
            let task = tokio::spawn(async move {
                session.run_calls(calls).await;
                session
            });
            tokio::time::timeout(Duration::from_secs(3), async {
                while !dir.join("first").exists() || !dir.join("second").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("both tools must start before either finishes");
            tokio::time::sleep(Duration::from_millis(100)).await;
            crate::lock(&live)
                .get("parallel-test")
                .unwrap()
                .stop
                .cancel();
            let session = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            let results: Vec<_> = session
                .trace
                .entries
                .iter()
                .filter_map(|e| match e {
                    Entry::Result(ResultRecord::Structured { name, ok, output }) => {
                        Some((name.as_str(), *ok, output.as_str()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(results.len(), 3);
            assert_eq!(results[0], ("first", false, "interrupted: stop requested"));
            assert_eq!(results[1], ("second", false, "interrupted: stop requested"));
            assert_eq!(results[2], ("fast", true, "complete\n"));
            drop(session);
            tokio::fs::remove_dir_all(dir).await.unwrap();
        }

        #[tokio::test]
        async fn stop_records_results_for_running_and_queued_calls() {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let path = std::env::temp_dir().join(format!(
                "uzda-stop-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
                .unwrap();
            let trace = Trace {
                id: "stop-test".into(),
                file,
                entries: vec![],
                len: 0,
                broken: false,
                open_scalar: false,
            };
            let tool = Tool {
                run: vec!["sleep".into(), "10".into()],
                timeout: Duration::from_secs(20),
                shell: false,
                params: None,
                argv: None,
                uid: None,
                gid: None,
            };
            let stage = Stage {
                system: String::new(),
                schemas: vec![],
                tools: HashMap::from([("sleep".into(), tool)]),
                skills: HashMap::new(),
                next: vec![],
                history: History::default(),
                model: None,
                params: Default::default(),
            };
            let harness = Arc::new(Harness {
                dir: std::env::current_dir().unwrap(),
                endpoint: String::new(),
                model: String::new(),
                key: String::new(),
                params: Default::default(),
                budget: Default::default(),
                start: "default".into(),
                stages: HashMap::from([("default".into(), stage)]),
            });
            let live: Registry = Arc::new(Mutex::new(HashMap::new()));
            let rig = Rig {
                http: reqwest::Client::new(),
                model_gate: Arc::new(Semaphore::new(1)),
                tool_gate: Arc::new(Semaphore::new(1)),
                live: live.clone(),
            };
            let mut session = Session::new(rig, harness, trace, String::new(), None)
                .unwrap_or_else(|_| panic!("session creation failed"));
            let call = Call {
                name: "sleep".into(),
                args: Default::default(),
                trace_args: json!({}),
                err: None,
            };
            let task = tokio::spawn(async move {
                session.run_calls(vec![call.clone(), call]).await;
                session
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let started = Instant::now();
            crate::lock(&live).get("stop-test").unwrap().stop.cancel();
            let session = tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .expect("stop took too long")
                .unwrap();
            assert!(started.elapsed() < Duration::from_secs(1));
            let results: Vec<_> = session
                .trace
                .entries
                .iter()
                .filter_map(|e| match e {
                    Entry::Result(ResultRecord::Structured { output, .. }) => Some(output.as_str()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                results,
                vec!["interrupted: stop requested", "interrupted: stop requested"]
            );
            drop(session);
            tokio::fs::remove_file(path).await.unwrap();
        }

        #[tokio::test]
        async fn finished_tool_before_stop_keeps_its_output() {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let path = std::env::temp_dir().join(format!(
                "uzda-keep-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ));
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .await
                .unwrap();
            let tool = |script: &str| Tool {
                run: vec!["sh".into(), "-c".into(), script.into()],
                timeout: Duration::from_secs(20),
                shell: false,
                params: None,
                argv: None,
                uid: None,
                gid: None,
            };
            let stage = Stage {
                system: String::new(),
                schemas: vec![],
                tools: HashMap::from([
                    ("slow".into(), tool("exec sleep 10")),
                    ("quick".into(), tool("printf done")),
                ]),
                skills: HashMap::new(),
                next: vec!["next".into()],
                history: History::default(),
                model: None,
                params: Default::default(),
            };
            let harness = Arc::new(Harness {
                dir: std::env::current_dir().unwrap(),
                endpoint: String::new(),
                model: String::new(),
                key: String::new(),
                params: Default::default(),
                budget: Default::default(),
                start: "default".into(),
                stages: HashMap::from([
                    ("default".into(), stage),
                    (
                        "next".into(),
                        Stage {
                            system: String::new(),
                            schemas: vec![],
                            tools: HashMap::new(),
                            skills: HashMap::new(),
                            next: vec![],
                            history: History::default(),
                            model: None,
                            params: Default::default(),
                        },
                    ),
                ]),
            });
            let live: Registry = Arc::new(Mutex::new(HashMap::new()));
            let rig = Rig {
                http: reqwest::Client::new(),
                model_gate: Arc::new(Semaphore::new(1)),
                tool_gate: Arc::new(Semaphore::new(2)),
                live: live.clone(),
            };
            let trace = Trace {
                id: "keep-test".into(),
                file,
                entries: vec![],
                len: 0,
                broken: false,
                open_scalar: false,
            };
            let mut session = Session::new(rig, harness, trace, String::new(), None)
                .unwrap_or_else(|_| panic!("session creation failed"));
            let call = |name: &str| Call {
                name: name.into(),
                args: Default::default(),
                trace_args: json!({}),
                err: None,
            };
            let task = tokio::spawn(async move {
                session
                    .run_calls(vec![call("slow"), call("quick"), call("transfer_to_next")])
                    .await;
                session
            });
            tokio::time::sleep(Duration::from_millis(400)).await;
            crate::lock(&live).get("keep-test").unwrap().stop.cancel();
            let session = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .expect("stop took too long")
                .unwrap();
            let results: Vec<_> = session
                .trace
                .entries
                .iter()
                .filter_map(|e| match e {
                    Entry::Result(ResultRecord::Structured { name, ok, output }) => {
                        Some((name.as_str(), *ok, output.as_str()))
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(results[0], ("slow", false, "interrupted: stop requested"));
            assert_eq!(results[1], ("quick", true, "done"));
            assert_eq!(results[2], ("transfer_to_next", true, "stage changed"));
            let raw = tokio::fs::read_to_string(&path).await.unwrap();
            let replay = trace::parse_records(&raw).unwrap();
            assert_eq!(session.stage, "next");
            assert_eq!(
                session.stage,
                trace::stage(&replay, "default", |name| session
                    .harness
                    .stages
                    .contains_key(name))
            );
            drop(session);
            tokio::fs::remove_file(path).await.unwrap();
        }
    }

    impl crate::harness::Tool {
        pub fn argv(&self, args: &serde_json::Map<String, Value>) -> Result<Vec<String>, String> {
            let mut argv = self.run.clone();
            if self.shell {
                let line = crate::argv::args_line(args)?;
                if line.trim().is_empty() {
                    return Err("shell: empty command line".to_string());
                }
                if argv.first().is_some_and(|program| {
                    std::path::Path::new(program)
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| matches!(name, "bash" | "bash.exe" | "zsh" | "zsh.exe"))
                }) {
                    argv.push("-o".to_string());
                    argv.push("pipefail".to_string());
                }
                argv.push("-c".to_string());
                argv.push(line);
                return Ok(argv);
            }
            match &self.params {
                None => {
                    let line = crate::argv::args_line(args)?;
                    if argv
                        .iter()
                        .skip(1)
                        .any(|token| crate::harness::placeholders(token).any(|name| name == "args"))
                    {
                        // {args} is a hole for the model's raw argument string. A whole
                        // {args} becomes one argv element; embedded {args} substitutes in
                        // place, and the inserted text is never split or re-scanned.
                        let mut tail = Vec::with_capacity(argv.len() - 1);
                        for token in argv.split_off(1) {
                            tail.push(substitute_args(&token, &line));
                        }
                        argv.extend(tail);
                    } else if !line.is_empty() {
                        argv.extend(crate::argv::split_args(&line)?);
                    }
                }
                Some(params) => {
                    for k in args.keys() {
                        if !params.iter().any(|p| &p.name == k) {
                            return Err(format!("unexpected argument \"{k}\""));
                        }
                    }
                    let mut vals = HashMap::new();
                    for p in params {
                        let Some(v) = args.get(&p.name).or(p.default.as_ref()) else {
                            if p.required {
                                return Err(format!("missing required argument \"{}\"", p.name));
                            }
                            continue;
                        };
                        if !p.kind.matches(v) {
                            return Err(format!(
                                "argument \"{}\": expected {}",
                                p.name,
                                p.kind.label()
                            ));
                        }
                        let text = crate::argv::val_str(v);
                        if let Some(list) = &p.enum_values
                            && !list.contains(v)
                        {
                            let allowed: Vec<String> =
                                list.iter().map(crate::argv::val_str).collect();
                            return Err(format!(
                                "argument \"{}\": expected one of [{}], got \"{}\"",
                                p.name,
                                allowed.join(", "),
                                text
                            ));
                        }
                        if let Some(max) = p.max_length
                            && text.chars().count() > max
                        {
                            return Err(format!(
                                "argument \"{}\": exceeds maxLength {max}",
                                p.name
                            ));
                        }
                        if let Some(pat) = &p.pattern
                            && !crate::pattern::compile(pat)
                                .is_ok_and(|r| r.is_match(&text).unwrap_or(false))
                        {
                            return Err(format!(
                                "argument \"{}\": does not match pattern \"{}\"",
                                p.name, pat
                            ));
                        }
                        vals.insert(p.name.clone(), text);
                    }
                    match &self.argv {
                        Some(tmpl) => argv.extend(expand(tmpl, params, &vals)),
                        None => {
                            argv.extend(params.iter().filter_map(|p| vals.get(&p.name).cloned()))
                        }
                    }
                }
            }
            Ok(argv)
        }
    }

    fn expand(
        tmpl: &[String],
        params: &[crate::manifest::Param],
        vals: &HashMap<String, String>,
    ) -> Vec<String> {
        let mut out = Vec::with_capacity(tmpl.len());
        let mut tokens = tmpl.iter().peekable();
        while let Some(token) = tokens.next() {
            // A standalone option immediately preceding a missing value is omitted with it.
            if token.len() > 1
                && token.starts_with('-')
                && !token.contains(['{', '}', '='])
                && tokens
                    .peek()
                    .and_then(|next| whole_param(next, params))
                    .is_some_and(|name| !vals.contains_key(name))
            {
                tokens.next();
            } else if let Some(value) = expand_one(token, params, vals) {
                out.push(value);
            }
        }
        out
    }

    fn whole_param<'a>(token: &'a str, params: &[crate::manifest::Param]) -> Option<&'a str> {
        token
            .strip_prefix('{')?
            .strip_suffix('}')
            .filter(|name| params.iter().any(|p| p.name == *name))
    }

    /// Replace `{args}` in a single token with the model's argument string. A whole
    /// `{args}` token becomes exactly that string; embedded occurrences substitute
    /// inline. Inserted text is never split into words or scanned for more holes.
    fn substitute_args(token: &str, value: &str) -> String {
        if token == "{args}" {
            return value.to_string();
        }
        if !token.contains("{args}") {
            return token.to_string();
        }
        token.replace("{args}", value)
    }

    /// Substitute `{name}` tokens in one pass. Inserted values are never scanned
    /// again, so a value that contains `{other}` stays a literal.
    fn expand_one(
        t: &str,
        params: &[crate::manifest::Param],
        vals: &HashMap<String, String>,
    ) -> Option<String> {
        if let Some(name) = whole_param(t, params) {
            return vals.get(name).cloned();
        }
        let mut out = String::with_capacity(t.len());
        let mut rest = t;
        while let Some(open) = rest.find('{') {
            out.push_str(&rest[..open]);
            let after = &rest[open + 1..];
            match after.find('}') {
                Some(close) => {
                    let name = &after[..close];
                    if let Some(p) = params.iter().find(|p| p.name == name) {
                        out.push_str(vals.get(&p.name).map(String::as_str).unwrap_or(""));
                    } else {
                        out.push('{');
                        out.push_str(name);
                        out.push('}');
                    }
                    rest = &after[close + 1..];
                }
                None => {
                    out.push_str(&rest[open..]);
                    rest = "";
                }
            }
        }
        out.push_str(rest);
        Some(out)
    }

    #[cfg(test)]
    mod expand_tests {
        use super::*;
        use crate::manifest::{Kind, Param};
        use serde_json::json;

        fn param(name: &str) -> Param {
            Param {
                name: name.into(),
                desc: String::new(),
                kind: Kind::Str,
                required: false,
                default: None,
                enum_values: None,
                pattern: None,
                max_length: None,
            }
        }

        #[test]
        fn inserted_value_is_not_rescanned() {
            let params = [param("a"), param("b")];
            let vals = HashMap::from([
                ("a".to_string(), "{b}".to_string()),
                ("b".to_string(), "X".to_string()),
            ]);
            assert_eq!(
                expand(&["pre-{a}-post".to_string()], &params, &vals),
                vec!["pre-{b}-post".to_string()]
            );
            assert_eq!(
                expand(&["{a}".to_string()], &params, &vals),
                vec!["{b}".to_string()]
            );
        }

        #[test]
        fn missing_whole_argument_is_omitted() {
            assert!(expand(&["{opt}".into()], &[param("opt")], &HashMap::new()).is_empty());
        }

        #[test]
        fn missing_embedded_argument_substitutes_empty_text() {
            assert_eq!(
                expand(
                    &["prefix-{opt}-suffix".into()],
                    &[param("opt")],
                    &HashMap::new()
                ),
                ["prefix--suffix"]
            );
        }

        #[test]
        fn missing_option_value_also_omits_its_flag() {
            let template = ["--limit".into(), "{limit}".into()];
            let params = [param("limit")];
            assert!(expand(&template, &params, &HashMap::new()).is_empty());
            assert_eq!(
                expand(
                    &template,
                    &params,
                    &HashMap::from([("limit".into(), "".into())])
                ),
                ["--limit", ""]
            );
        }

        #[test]
        fn args_hole_fills_single_string_without_a_schema() -> anyhow::Result<()> {
            let tool = crate::harness::Tool {
                run: vec![
                    "python3".into(),
                    "-c".into(),
                    "print({words}, sys.argv[1])".into(),
                    "{args}".into(),
                ],
                timeout: Duration::from_secs(5),
                shell: false,
                params: None,
                argv: None,
                uid: None,
                gid: None,
            };
            let args = serde_json::Map::from_iter([("args".into(), json!("a b; {x}"))]);
            // The whole {args} token becomes exactly the raw string, braces included;
            // braces that are not {args} stay literal and nothing is re-split.
            assert_eq!(
                tool.argv(&args).map_err(anyhow::Error::msg)?,
                ["python3", "-c", "print({words}, sys.argv[1])", "a b; {x}"]
            );
            let empty = serde_json::Map::new();
            assert_eq!(
                tool.argv(&empty).map_err(anyhow::Error::msg)?,
                ["python3", "-c", "print({words}, sys.argv[1])", ""]
            );
            Ok(())
        }

        #[test]
        fn argv_line_is_tokenized_before_expansion() -> anyhow::Result<()> {
            let cmd: crate::manifest::ToolDef = serde_saphyr::from_str(
                "run: echo\nargv: >-\n  --limit {limit} 'prefix {text}' {text}\n",
            )?;
            let mut tool = tool_with(param("text"));
            tool.params = Some(vec![param("text"), param("limit")]);
            tool.argv = cmd.argv;
            let args = serde_json::Map::from_iter([("text".into(), json!("a b; {limit}"))]);
            assert_eq!(
                tool.argv(&args).map_err(anyhow::Error::msg)?,
                ["echo", "prefix a b; {limit}", "a b; {limit}"]
            );
            assert!(
                serde_saphyr::from_str::<crate::manifest::ObjectSchema>(
                    "type: object\nadditionalProperties: false\nproperties: {}\nargv: ['{text}']\n"
                )
                .is_err()
            );
            Ok(())
        }

        fn tool_with(p: Param) -> crate::harness::Tool {
            crate::harness::Tool {
                run: vec!["echo".into()],
                timeout: Duration::from_secs(5),
                shell: false,
                params: Some(vec![p]),
                argv: None,
                uid: None,
                gid: None,
            }
        }

        #[test]
        fn value_outside_enum_names_field_and_list() {
            let mut p = param("mode");
            p.required = true;
            p.enum_values = Some(vec![json!("a"), json!("b")]);
            let tool = tool_with(p);
            let mut args = serde_json::Map::new();
            args.insert("mode".into(), json!("c"));
            let err = tool.argv(&args).unwrap_err();
            assert!(err.contains("mode"), "{err}");
            assert!(err.contains('a') && err.contains('b'), "{err}");
            // A value inside the enum passes.
            args.insert("mode".into(), json!("a"));
            assert!(tool.argv(&args).is_ok());
        }

        #[test]
        fn pattern_and_max_length_are_enforced() {
            let mut p = param("name");
            p.required = true;
            p.pattern = Some("^[a-z]+$".into());
            p.max_length = Some(4);
            let tool = tool_with(p);
            let mut args = serde_json::Map::new();
            args.insert("name".into(), json!("ABC"));
            assert!(tool.argv(&args).unwrap_err().contains("pattern"));
            args.insert("name".into(), json!("toolong"));
            assert!(tool.argv(&args).unwrap_err().contains("maxLength"));
            args.insert("name".into(), json!("ok"));
            assert!(tool.argv(&args).is_ok());
        }
    }
}

// ===== api =====
mod api {
    use crate::budget::{CONNECT_TIMEOUT, LISTING_TTL, MAX_QUERY, MODEL_SLOTS, TRACES};
    use crate::fail::{self, Error};
    use crate::harness::{self, Harness};
    use crate::session::{Channel, Frame, Inbox, Rig, Session};
    use crate::trace::{self, Trace, TraceId};
    use async_stream::stream;
    use axum::{
        Json,
        extract::{Path as UrlPath, Query, Request, State},
        http::{HeaderMap, HeaderValue, StatusCode},
        middleware::Next,
        response::{
            IntoResponse, Response,
            sse::{Event as SseEvent, KeepAlive, Sse},
        },
    };
    use serde::Deserialize;
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::ops::Deref;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::{Instant, UNIX_EPOCH};
    use tokio::sync::broadcast::error::RecvError;
    use tokio::sync::{Semaphore, watch};
    use tokio_stream::Stream;

    pub struct Listing {
        at: Instant,
        body: Value,
    }

    pub struct Core {
        rig: Rig,
        starting: Mutex<std::collections::HashSet<String>>,
        pub shutdown: watch::Sender<bool>,
        pub default: String,
        pub root: PathBuf,
        pub token: Option<String>,
        pub origin: Option<String>,
        pub harnesses: Mutex<HashMap<String, Arc<Harness>>>,
        pub listing: Mutex<Option<Listing>>,
    }

    #[derive(Clone)]
    pub struct App(Arc<Core>);

    impl App {
        pub fn build(path: &std::path::Path, harness: Arc<Harness>) -> anyhow::Result<Self> {
            let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            })
            .with_no_client_auth();
            let http = reqwest::Client::builder()
                .tls_backend_preconfigured(tls)
                .connect_timeout(CONNECT_TIMEOUT)
                .build()?;
            let key = path.display().to_string();
            let root = harness.dir.clone();
            Ok(Self(Arc::new(Core {
                rig: Rig {
                    http,
                    model_gate: Arc::new(Semaphore::new(MODEL_SLOTS)),
                    tool_gate: Arc::new(Semaphore::new(crate::budget::TOOL_SLOTS)),
                    live: Arc::new(Mutex::new(HashMap::new())),
                },
                starting: Mutex::new(std::collections::HashSet::new()),
                shutdown: watch::channel(false).0,
                default: key.clone(),
                root,
                token: std::env::var("UZDA_TOKEN").ok().filter(|s| !s.is_empty()),
                origin: std::env::var("UZDA_CORS_ORIGIN")
                    .ok()
                    .filter(|s| !s.is_empty()),
                harnesses: Mutex::new(HashMap::from([(key, harness)])),
                listing: Mutex::new(None),
            })))
        }

        pub fn request_shutdown(&self) {
            self.shutdown.send_replace(true);
            for handle in crate::lock(&self.rig.live).values() {
                handle.stop.cancel();
            }
        }

        pub async fn wait_for_sessions(&self) {
            while !crate::lock(&self.rig.live).is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        async fn harness(&self, path: Option<&str>) -> Result<Arc<Harness>, String> {
            let key = match path {
                None => self.default.clone(),
                Some(p) => {
                    let abs = tokio::fs::canonicalize(p)
                        .await
                        .map_err(|e| format!("{p}: {e}"))?;
                    if !abs.starts_with(&self.root) {
                        return Err("harness must live inside the manifest directory".to_string());
                    }
                    abs.display().to_string()
                }
            };
            if let Some(h) = crate::lock(&self.harnesses).get(&key) {
                return Ok(h.clone());
            }
            let k = key.clone();
            let h = tokio::task::spawn_blocking(move || harness::compile(std::path::Path::new(&k)))
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| format!("{e:#}"))?;
            let h = Arc::new(h);
            crate::lock(&self.harnesses).insert(key, h.clone());
            Ok(h)
        }
    }

    impl Deref for App {
        type Target = Core;

        fn deref(&self) -> &Core {
            &self.0
        }
    }

    #[derive(Deserialize)]
    pub struct RunReq {
        query: String,
        #[serde(default)]
        harness: Option<String>,
        #[serde(default)]
        hitch: Option<String>,
    }

    #[derive(Deserialize)]
    pub struct Since {
        #[serde(default)]
        since: u64,
    }

    #[derive(Deserialize)]
    pub struct Tail {
        #[serde(default)]
        tail: Option<usize>,
    }

    #[derive(Deserialize)]
    pub struct DumpQuery {
        at: Option<usize>,
        harness: Option<String>,
    }

    #[derive(Deserialize)]
    pub struct SayReq {
        trace_id: String,
        text: String,
        #[serde(default)]
        from: Option<String>,
    }

    fn to_sse(f: &Frame) -> SseEvent {
        let event = SseEvent::default().event(&f.kind).data(&f.body);
        if f.seq == 0 {
            event
        } else {
            event.id(f.seq.to_string())
        }
    }

    fn frames(
        replay: Vec<Arc<Frame>>,
        mut rx: tokio::sync::broadcast::Receiver<Arc<Frame>>,
        since: u64,
        mut shutdown: watch::Receiver<bool>,
    ) -> impl Stream<Item = Result<SseEvent, Infallible>> {
        stream! {
            let mut last = since;
            for f in replay {
                if *shutdown.borrow() { return; }
                if f.seq == 0 || f.seq > last {
                    last = last.max(f.seq);
                    yield Ok(to_sse(&f));
                }
                if f.kind == "done" { return; }
            }
            loop {
                let next = tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|requested| *requested) => return,
                    next = rx.recv() => next,
                };
                let frame = match next {
                    Ok(f) if f.seq > last => { last = f.seq; f }
                    Ok(f) if f.kind == "done" => return,
                    Ok(_) => continue,
                    Err(RecvError::Lagged(_)) => Frame::reload(),
                    Err(RecvError::Closed) => break,
                };
                let done = frame.kind == "done";
                yield Ok(to_sse(&frame));
                if done { break; }
            }
        }
    }

    fn sse(channel: Arc<Channel>, since: u64, shutdown: watch::Receiver<bool>) -> Response {
        let rx = channel.subscribe();
        let replay = channel.snapshot(since);
        Sse::new(frames(replay, rx, since, shutdown))
            .keep_alive(
                KeepAlive::new()
                    .interval(std::time::Duration::from_secs(5))
                    .text(""),
            )
            .into_response()
    }

    struct ResumeGuard<'a> {
        starting: &'a Mutex<std::collections::HashSet<String>>,
        id: &'a str,
    }

    impl<'a> ResumeGuard<'a> {
        fn acquire(app: &'a App, id: &'a str) -> fail::Result<Self> {
            let live = crate::lock(&app.rig.live);
            if live.contains_key(id) || !crate::lock(&app.starting).insert(id.to_owned()) {
                return Err(Error::Conflict);
            }
            Ok(Self {
                starting: &app.starting,
                id,
            })
        }
    }

    impl Drop for ResumeGuard<'_> {
        fn drop(&mut self) {
            crate::lock(self.starting).remove(self.id);
        }
    }

    async fn spawn(app: App, id: Option<String>, req: RunReq) -> fail::Result<Response> {
        if req.query.len() > MAX_QUERY {
            return Err(Error::TooLarge);
        }
        let reservation = id
            .as_deref()
            .map(|id| ResumeGuard::acquire(&app, id))
            .transpose()?;
        let (harness, trace) = if let Some(id) = &id {
            tokio::try_join!(
                async {
                    app.harness(req.harness.as_deref())
                        .await
                        .map_err(Error::BadRequest)
                },
                Trace::open(id.clone()),
            )?
        } else {
            let harness = app
                .harness(req.harness.as_deref())
                .await
                .map_err(Error::BadRequest)?;
            (harness, Trace::create().await?)
        };
        let id = trace.id.clone();
        let session = Session::new(app.rig.clone(), harness, trace, req.query, req.hitch)?;
        drop(reservation);
        let channel = session.channel();
        if *app.shutdown.borrow()
            && let Some(handle) = crate::lock(&app.rig.live).get(&id)
        {
            handle.stop.cancel();
        }
        tokio::spawn(session.run());
        Ok(sse(channel, 0, app.shutdown.subscribe()))
    }

    pub async fn run(State(app): State<App>, Json(req): Json<RunReq>) -> fail::Result<Response> {
        spawn(app, None, req).await
    }

    pub async fn resume(
        State(app): State<App>,
        UrlPath(id): UrlPath<TraceId>,
        Json(req): Json<RunReq>,
    ) -> fail::Result<Response> {
        spawn(app, Some(id.0), req).await
    }

    pub async fn say(
        State(app): State<App>,
        Json(req): Json<SayReq>,
    ) -> fail::Result<&'static str> {
        if req.text.len() > MAX_QUERY {
            return Err(Error::TooLarge);
        }
        let inbox = crate::lock(&app.rig.live)
            .get(&req.trace_id)
            .map(|h| h.inbox.clone());
        let tx = inbox.ok_or(Error::NotFound)?;
        match tx.try_send(Inbox {
            from: req.from,
            text: req.text,
        }) {
            Ok(()) => Ok("queued"),
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => Err(Error::InboxFull),
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => Err(Error::NotFound),
        }
    }

    pub async fn stop(
        State(app): State<App>,
        UrlPath(id): UrlPath<TraceId>,
    ) -> fail::Result<&'static str> {
        let live = crate::lock(&app.rig.live);
        let handle = live.get(&id.0).ok_or(Error::NotFound)?;
        handle.stop.cancel();
        Ok("stop requested")
    }

    pub async fn events(
        State(app): State<App>,
        UrlPath(id): UrlPath<TraceId>,
        Query(q): Query<Since>,
    ) -> fail::Result<Response> {
        let channel = crate::lock(&app.rig.live)
            .get(&id.0)
            .map(|h| h.channel.clone())
            .ok_or(Error::NotFound)?;
        Ok(sse(channel, q.since, app.shutdown.subscribe()))
    }

    pub async fn sessions(State(app): State<App>) -> Json<Value> {
        let ids: Vec<String> = crate::lock(&app.rig.live).keys().cloned().collect();
        Json(json!({"active": ids}))
    }

    pub async fn traces(State(app): State<App>) -> Json<Value> {
        if let Some(c) = crate::lock(&app.listing).as_ref()
            && c.at.elapsed() < LISTING_TTL
        {
            return Json(c.body.clone());
        }
        let mut rows: Vec<(u64, String)> = Vec::new();
        if let Ok(dir) = trace::traces_dir()
            && let Ok(mut rd) = tokio::fs::read_dir(&dir).await
        {
            while let Ok(Some(e)) = rd.next_entry().await {
                let name = e.file_name().to_string_lossy().to_string();
                if let Some(id) = name.strip_suffix(".yaml")
                    && trace::valid_id(id)
                {
                    let ts = e
                        .metadata()
                        .await
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_secs())
                        .unwrap_or(0);
                    rows.push((ts, id.to_owned()));
                }
            }
        }
        rows.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
        rows.truncate(TRACES);
        let body = json!(
            rows.iter()
                .map(|(ts, id)| json!({"id": id, "ts": ts}))
                .collect::<Vec<_>>()
        );
        *crate::lock(&app.listing) = Some(Listing {
            at: Instant::now(),
            body: body.clone(),
        });
        Json(body)
    }

    pub async fn trace_view(
        UrlPath(id): UrlPath<TraceId>,
        Query(q): Query<Tail>,
    ) -> fail::Result<Json<Value>> {
        let mut entries = trace::read_entries(&id.0).await?;
        if let Some(n) = q.tail
            && entries.len() > n
        {
            entries = entries.split_off(entries.len() - n);
        }
        Ok(Json(json!({"id": id.0, "entries": entries})))
    }

    pub async fn dump(
        State(app): State<App>,
        UrlPath(id): UrlPath<TraceId>,
        Query(q): Query<DumpQuery>,
    ) -> fail::Result<Json<Value>> {
        let (harness, entries) = tokio::join!(
            app.harness(q.harness.as_deref()),
            trace::read_entries(&id.0)
        );
        let harness = harness.map_err(Error::BadRequest)?;
        let mut entries = entries?;
        if let Some(at) = q.at {
            if at > entries.len() {
                return Err(Error::BadRequest(format!(
                    "at {at} exceeds the trace length ({})",
                    entries.len()
                )));
            }
            entries.truncate(at);
        }
        let stage = trace::stage(&entries, &harness.start, |name| {
            harness.stages.contains_key(name)
        });
        let selected = harness
            .stages
            .get(&stage)
            .ok_or_else(|| Error::BadRequest(format!("unknown stage: {stage}")))?;
        let projection = crate::session::project_request(&harness, selected, &entries)
            .await
            .map_err(Error::BadRequest)?;
        let meta = json!({
            "trace": id.0,
            "at": entries.len(),
            "stage": stage,
            "planning_skill": projection.skill,
            "history": selected.history.metadata(&projection.history),
            "budget": crate::budget::CONTEXT_CHARS,
        });
        Ok(Json(Value::Object(serde_json::Map::from_iter([
            ("request".into(), projection.request),
            ("meta".into(), meta),
        ]))))
    }

    pub async fn mathjax(
        State(app): State<App>,
        UrlPath(path): UrlPath<String>,
    ) -> fail::Result<Response> {
        let root = app.root.join("assets/mathjax-3.2.2");
        let file = root.join(&path);
        let file = tokio::fs::canonicalize(&file)
            .await
            .map_err(|_| Error::NotFound)?;
        if !file.starts_with(&root) || !file.is_file() {
            return Err(Error::NotFound);
        }
        let bytes = tokio::fs::read(&file).await.map_err(|_| Error::NotFound)?;
        let content_type = if path.ends_with(".js") {
            "application/javascript"
        } else if path.ends_with(".woff") || path.ends_with(".woff2") {
            "font/woff"
        } else if path.ends_with(".css") {
            "text/css"
        } else if path.ends_with(".json") {
            "application/json"
        } else {
            "application/octet-stream"
        };
        Ok((
            [
                ("content-type", content_type),
                ("cache-control", "public, max-age=31536000, immutable"),
            ],
            bytes,
        )
            .into_response())
    }

    pub async fn ui(State(app): State<App>) -> fail::Result<Response> {
        let html = tokio::fs::read_to_string(app.root.join("ui.html"))
            .await
            .map_err(|_| Error::NotFound)?;
        Ok(([("content-type", "text/html; charset=utf-8")], html).into_response())
    }

    pub async fn sedlo() -> impl IntoResponse {
        (
            [("content-type", "text/html; charset=utf-8")],
            include_str!("../assets/sedlo.html"),
        )
    }

    fn host_allowed(host: &str) -> bool {
        let name = match host.strip_prefix('[') {
            Some(rest) => rest.split(']').next().unwrap_or(""),
            None => host.split(':').next().unwrap_or(""),
        };
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        matches!(name.as_str(), "127.0.0.1" | "localhost" | "::1")
    }

    fn local_origin(origin: &str) -> bool {
        if origin == "null" {
            return true;
        }
        let Ok(url) = reqwest::Url::parse(origin) else {
            return false;
        };
        matches!(url.scheme(), "http" | "https")
            && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
            && url.origin().ascii_serialization() == origin
    }

    #[cfg(test)]
    mod resume_tests {
        use super::*;

        #[tokio::test]
        async fn resume_reservation_is_private_and_released_on_drop_and_load_error() {
            let path =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/chat/harness.yaml");
            let harness = Arc::new(harness::compile(&path).unwrap());
            let app = App::build(&path, harness).unwrap();
            let trace = Trace::create().await.unwrap();
            let id = trace.id.clone();
            let trace_path = trace::trace_path(&id).unwrap();
            drop(trace);
            let reservation = ResumeGuard::acquire(&app, &id).unwrap();
            assert!(crate::lock(&app.rig.live).is_empty());
            assert!(matches!(
                ResumeGuard::acquire(&app, &id),
                Err(Error::Conflict)
            ));
            drop(reservation);
            tokio::fs::remove_file(trace_path).await.unwrap();
            let req = RunReq {
                query: "resume".into(),
                harness: None,
                hitch: None,
            };
            assert!(spawn(app.clone(), Some(id.clone()), req).await.is_err());
            assert!(ResumeGuard::acquire(&app, &id).is_ok());
        }
    }

    #[cfg(test)]
    mod sse_tests {
        use super::*;

        fn push(channel: &Channel, seq: u64, kind: &str) {
            channel.push(Frame {
                seq,
                kind: kind.into(),
                body: "{}".into(),
            });
        }

        async fn wire(response: Response) -> String {
            let bytes = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                axum::body::to_bytes(response.into_body(), 1024 * 1024),
            )
            .await
            .unwrap()
            .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        }

        #[tokio::test]
        async fn reload_frame_has_no_resume_cursor_even_from_zero() {
            let channel = Channel::new();
            let end = crate::budget::REPLAY as u64 + 1;
            for seq in 1..end {
                push(&channel, seq, "delta");
            }
            push(&channel, end, "done");
            let (_shutdown, rx) = watch::channel(false);
            let text = wire(sse(channel, 0, rx)).await;
            let notice = text.split("\n\n").next().unwrap();
            assert!(notice.contains("event: lagged"));
            assert!(!notice.contains("id:"));
            assert!(text.contains(&format!("id: {end}\n")));
        }

        #[tokio::test]
        async fn already_seen_done_closes_stream_with_live_sender() {
            let channel = Channel::new();
            push(&channel, 1, "done");
            let (_shutdown, rx) = watch::channel(false);
            assert!(wire(sse(channel.clone(), 1, rx)).await.is_empty());
        }

        #[test]
        fn replay_and_subscribers_share_one_frame() {
            let channel = Channel::new();
            let mut first = channel.subscribe();
            let mut second = channel.subscribe();
            push(&channel, 1, "delta");
            let replay = channel.snapshot(0);
            assert!(Arc::ptr_eq(&replay[0], &first.try_recv().unwrap()));
            assert!(Arc::ptr_eq(&replay[0], &second.try_recv().unwrap()));
        }

        #[tokio::test]
        async fn replay_and_live_overlap_is_sent_once() {
            let channel = Channel::new();
            let rx = channel.subscribe();
            push(&channel, 1, "delta");
            let replay = channel.snapshot(0);
            push(&channel, 2, "done");
            let (_shutdown, stop) = watch::channel(false);
            let text = wire(Sse::new(frames(replay, rx, 0, stop)).into_response()).await;
            assert_eq!(text.matches("event: delta").count(), 1);
            assert_eq!(text.matches("event: done").count(), 1);
        }
    }

    #[cfg(test)]
    mod inbox_tests {
        use super::*;
        use tokio_stream::StreamExt;

        #[tokio::test]
        async fn bounded_inbox_rejects_overflow_and_closes() {
            let (tx, mut rx) = tokio::sync::mpsc::channel(64);
            for i in 0..64 {
                assert!(
                    tx.try_send(Inbox {
                        from: None,
                        text: i.to_string(),
                    })
                    .is_ok()
                );
            }
            assert!(matches!(
                tx.try_send(Inbox {
                    from: None,
                    text: "overflow".into()
                }),
                Err(tokio::sync::mpsc::error::TrySendError::Full(_))
            ));
            rx.close();
            assert!(matches!(
                tx.try_send(Inbox {
                    from: None,
                    text: "late".into()
                }),
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_))
            ));
            for i in 0..64 {
                assert_eq!(rx.recv().await.unwrap().text, i.to_string());
            }
            assert!(rx.recv().await.is_none());
        }

        #[tokio::test]
        async fn sse_ends_after_done_even_if_sender_is_alive() {
            let channel = Channel::new();
            let rx = channel.subscribe();
            channel.push(Frame {
                seq: 1,
                kind: "done".into(),
                body: "{}".into(),
            });
            let (_shutdown, shutdown) = watch::channel(false);
            let output = frames(Vec::new(), rx, 0, shutdown);
            tokio::pin!(output);
            assert!(output.next().await.is_some());
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(1), output.next())
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    fn allow_origin(h: &mut HeaderMap, origin: &str) {
        if let Ok(v) = origin.parse() {
            h.insert("access-control-allow-origin", v);
        }
        h.insert("vary", HeaderValue::from_static("origin"));
        h.insert(
            "access-control-allow-methods",
            HeaderValue::from_static("GET, POST, OPTIONS"),
        );
        h.insert(
            "access-control-allow-headers",
            HeaderValue::from_static("content-type, authorization, last-event-id"),
        );
    }

    pub async fn guard(State(app): State<App>, req: Request, next: Next) -> Response {
        let host = req
            .headers()
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !host_allowed(host) {
            return Error::Forbidden.into_response();
        }

        let origin = req
            .headers()
            .get("origin")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let allowed = match (&app.origin, &origin) {
            (Some(want), Some(got)) if want == "*" || want == got => Some(if want == "*" {
                "*".to_string()
            } else {
                got.clone()
            }),
            (_, Some(got)) if local_origin(got) => Some(got.clone()),
            _ => None,
        };
        if req.method().as_str() == "OPTIONS" {
            let mut res = StatusCode::NO_CONTENT.into_response();
            if let Some(o) = &allowed {
                allow_origin(res.headers_mut(), o);
            }
            return res;
        }
        if req.uri().path().starts_with("/assets/mathjax-3.2.2/") {
            return next.run(req).await;
        }
        if let Some(tok) = &app.token {
            let got = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if got != format!("Bearer {tok}") {
                return Error::Unauthorized.into_response();
            }
        }
        let mut res = next.run(req).await;
        if let Some(o) = &allowed {
            allow_origin(res.headers_mut(), o);
        }
        res
    }
    #[cfg(test)]
    mod cors_tests {
        use super::{host_allowed, local_origin};

        #[test]
        fn host_check_ignores_case() {
            assert!(host_allowed("LOCALHOST:8080"));
            assert!(host_allowed("LocalHost"));
            assert!(host_allowed("LOCALHOST."));
            assert!(host_allowed("127.0.0.1:9000"));
            assert!(!host_allowed("example.com"));
        }

        #[test]
        fn local_origins_only() {
            for origin in [
                "null",
                "http://localhost:3000",
                "http://127.0.0.1:8080",
                "http://[::1]:3000",
            ] {
                assert!(local_origin(origin), "{origin}");
            }
            for origin in [
                "https://localhost.evil.example",
                "http://127.0.0.1.evil.example",
                "https://example.com",
                "http://localhost/path",
            ] {
                assert!(!local_origin(origin), "{origin}");
            }
        }
    }
}

// ===== cli =====
mod cli {
    use std::env;
    use std::path::PathBuf;

    pub enum Command {
        Serve(PathBuf),
        Run {
            manifest: Option<PathBuf>,
            query: Vec<String>,
            json: bool,
            verbose: bool,
            quiet: bool,
        },
        Chat {
            manifest: Option<PathBuf>,
            resume: Option<crate::trace::TraceId>,
            initial: Option<String>,
            no_color: bool,
            text: bool,
        },
        Validate(Option<PathBuf>),
        Help,
    }

    pub fn parse() -> Result<Command, String> {
        parse_args(env::args().skip(1))
    }

    fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Command, String> {
        let Some(command) = args.next() else {
            return Err(help());
        };
        if command == "-h" || command == "--help" {
            return Ok(Command::Help);
        }
        if command == "serve" {
            return args
                .next()
                .map(PathBuf::from)
                .map(Command::Serve)
                .ok_or_else(|| "serve requires a manifest".to_string());
        }
        if command == "validate" {
            let path = args.next();
            if matches!(path.as_deref(), Some("-h" | "--help")) {
                return Ok(Command::Help);
            }
            if args.next().is_some() {
                return Err("usage: uzda validate [MANIFEST]".into());
            }
            return Ok(Command::Validate(path.map(PathBuf::from)));
        }

        let chat = command == "chat";
        if command != "run" && !chat {
            return Err(format!("unknown command: {command}"));
        }
        let mut manifest = None;
        let mut query = Vec::new();
        let mut initial = None;
        let mut json = false;
        let mut verbose = false;
        let mut quiet = false;
        let mut no_color = false;
        let mut text = false;
        let mut resume = None;
        let mut positional = false;
        while let Some(arg) = args.next() {
            if !positional && arg == "--" {
                positional = true;
                continue;
            }
            if !positional && (arg == "-h" || arg == "--help") {
                return Ok(Command::Help);
            }
            if !positional && (arg == "-j" || arg == "--json") {
                json = true;
                continue;
            }
            if !positional && (arg == "-v" || arg == "--verbose") {
                verbose = true;
                continue;
            }
            if !positional && (arg == "-q" || arg == "--quiet") {
                quiet = true;
                continue;
            }
            if !positional && (arg == "-m" || arg == "--manifest") {
                manifest = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "manifest path required".to_string())?,
                ));
                continue;
            }
            if !positional && arg == "--query" {
                if initial.is_some() {
                    return Err("--query may only be specified once".into());
                }
                initial = Some(
                    args.next()
                        .ok_or_else(|| "--query requires text".to_string())?,
                );
                continue;
            }
            if !positional && arg == "--no-color" {
                if !chat {
                    return Err("--no-color is only available for chat".into());
                }
                no_color = true;
                continue;
            }
            if chat && !positional && arg == "--resume" {
                if resume.is_some() {
                    return Err("--resume may only be specified once".into());
                }
                resume = Some(crate::trace::TraceId::try_from(
                    args.next().ok_or_else(|| "trace id required".to_string())?,
                )?);
                continue;
            }
            if chat && !positional && arg == "--text" {
                text = true;
                continue;
            }
            query.push(arg);
        }
        if chat {
            if json || query.len() > usize::from(manifest.is_none()) {
                return Err(
                    "usage: uzda chat [MANIFEST] [--resume TRACE_ID] [--text] [--no-color]".into(),
                );
            }
            return Ok(Command::Chat {
                manifest: manifest.or_else(|| query.pop().map(PathBuf::from)),
                resume,
                initial,
                no_color,
                text,
            });
        }
        if let Some(initial) = initial {
            if manifest.is_none() && query.len() == 1 {
                manifest = query.pop().map(PathBuf::from);
            }
            if !query.is_empty() {
                return Err("usage: uzda run [MANIFEST] --query TEXT".into());
            }
            if initial.trim().is_empty() {
                return Err("--query must not be empty".into());
            }
            query.push(initial);
        } else if manifest.is_none()
            && query
                .first()
                .is_some_and(|s| s.ends_with(".yaml") || s.ends_with(".yml") || s.contains('/'))
        {
            manifest = Some(PathBuf::from(query.remove(0)));
        }
        Ok(Command::Run {
            manifest,
            query,
            json,
            verbose,
            quiet,
        })
    }

    #[cfg(test)]
    #[test]
    fn chat_and_run_parse_as_separate_commands() -> Result<(), String> {
        let parse = |args: &[&str]| parse_args(args.iter().map(|arg| (*arg).to_owned()));
        assert!(
            matches!(parse(&["chat", "--no-color", "-m", "examples/chat/harness.yaml"])?, Command::Chat { manifest: Some(path), no_color: true, .. } if path == std::path::Path::new("examples/chat/harness.yaml"))
        );
        assert!(matches!(parse(&["run"])?, Command::Run { query, .. } if query.is_empty()));
        assert!(
            matches!(parse(&["run", "--json", "-"])?, Command::Run { query, json: true, .. } if query == ["-"])
        );
        assert!(matches!(
            parse(&["chat", "examples/chat/harness.yaml", "--query", "Hello"] )?,
            Command::Chat { manifest: Some(path), initial: Some(query), .. }
                if path == std::path::Path::new("examples/chat/harness.yaml") && query == "Hello"
        ));
        assert!(matches!(
            parse(&["run", "examples/chat/harness.yaml", "--query", "Hello"] )?,
            Command::Run { manifest: Some(path), query, .. }
                if path == std::path::Path::new("examples/chat/harness.yaml") && query == ["Hello"]
        ));
        assert!(parse(&["chat", "--json"]).is_err());
        assert!(parse(&["run", "--no-color"]).is_err());
        Ok(())
    }

    pub fn help() -> String {
        "Usage:\n  uzda run [MANIFEST] [--query TEXT]\n  uzda chat [MANIFEST] [--query TEXT] [--resume TRACE_ID] [--text] [--no-color]\n  uzda validate [MANIFEST]\n  uzda serve MANIFEST\n\nRun reads stdin when --query is omitted with piped input, or set to '-'.\nRun options:\n  -q, --quiet    Hide tool output; keep fatal errors\n  -v, --verbose  Also show stage, call and result events\n  -j, --json     Write the run summary as JSON\nChat options:\n  --no-color     Disable chat colors and Markdown styling\n  --text         Render the reply as plain text\n  --resume ID    Continue an existing trace\n\nHTTP dump: GET /dump/{trace_id}?at=N\nChat dump: !dump [PATH]\n".to_string()
    }

    pub async fn terminal_turn(
        session: crate::session::Session,
        verbose: bool,
        quiet: bool,
        text: Option<crate::session::TextStream>,
    ) -> Result<(crate::session::RunResult, crate::trace::Trace), tokio::task::JoinError> {
        let (tx, rx) = tokio::sync::mpsc::channel(crate::budget::LIVE_QUEUE);
        let session = session.with_terminal(crate::session::Terminal {
            tools: Some(tx),
            verbose: verbose && !quiet,
            text,
            transcript: None,
        });
        let (turn, rendered) = tokio::join!(session.run_with_trace(), render_tools(rx, quiet));
        rendered?;
        Ok(turn)
    }

    pub fn use_color(no_color: bool) -> bool {
        !no_color
            && env::var_os("NO_COLOR").is_none()
            && env::var_os("TERM").as_deref() != Some(std::ffi::OsStr::new("dumb"))
    }

    #[cfg(unix)]
    pub mod chat {
        use crate::budget::{LIVE_QUEUE, MAX_QUERY};
        use crate::session::{End, RequestSnapshot, Rig, Session, Terminal, Transcript};
        use crate::trace::{Entry, Palette, Trace};
        use std::collections::VecDeque;
        use std::io::{self, Read, Write};
        use std::process::{Command, Stdio};
        use std::sync::{Arc, Mutex};
        use tokio::signal::unix::{SignalKind, signal};
        use tokio::sync::mpsc;

        const HELP: &str = "Alt+Enter inserts a newline · Enter submits the draft\nDuring a reply: Enter queues, a second Enter makes it next and requests a stop\nLeft/Right moves · Ctrl+Left/Right jumps by word\nShift extends selection · Home/End moves to either end · Up/Down recalls input\nCtrl+A selects all · Alt+C copies · Ctrl+X cuts · Ctrl+Y pastes · Ctrl+U clears\nCtrl+G cancels the turn · Ctrl+C exits at the prompt\n!include PATH sends a file as text (relative to the manifest)\n!dump PATH writes the most recent model request to a new file\n/new starts over · /trace shows the ID · /help shows these keys\n";

        const CHUNK: usize = 256;

        fn stty(args: &[&str]) -> io::Result<String> {
            let output = Command::new("stty")
                .args(args)
                .stdin(Stdio::inherit())
                .output()?;
            if !output.status.success() {
                return Err(io::Error::other(format!(
                    "stty: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )));
            }
            String::from_utf8(output.stdout).map_err(io::Error::other)
        }

        struct Tty(String);

        impl Tty {
            fn enter() -> io::Result<Self> {
                let tty = Self(stty(&["-g"])?.trim().to_owned());
                stty(&[
                    "-icanon", "-echo", "-ixon", "icrnl", "isig", "opost", "onlcr", "min", "1",
                    "time", "0",
                ])?;
                Ok(tty)
            }
        }

        impl Drop for Tty {
            fn drop(&mut self) {
                let _ = stty(&[&self.0]);
            }
        }

        struct BracketedPaste;

        impl BracketedPaste {
            fn enable() -> io::Result<Self> {
                let guard = Self;
                crate::write_output(io::stderr().lock(), b"\x1b[?2004h")?;
                Ok(guard)
            }
        }

        impl Drop for BracketedPaste {
            fn drop(&mut self) {
                let _ = crate::write_output(io::stderr().lock(), b"\x1b[?2004l");
            }
        }

        #[derive(Clone, Copy)]
        struct Size {
            rows: usize,
            columns: usize,
        }

        impl Size {
            fn read() -> Self {
                let size = stty(&["size"]).unwrap_or_default();
                let mut dimensions = size
                    .split_whitespace()
                    .map_while(|n| n.parse::<usize>().ok());
                Self {
                    rows: dimensions.next().filter(|&n| n != 0).unwrap_or(24),
                    columns: dimensions.next().filter(|&n| n != 0).unwrap_or(80),
                }
            }

            fn position(self, label: &str, text: &str) -> (usize, usize) {
                let mut row = 0;
                let mut col = 0;
                for c in label.chars().chain(text.chars()) {
                    if c == '\n' {
                        row += 1;
                        col = 0;
                        continue;
                    }
                    let width = cells(c).min(self.columns);
                    if width != 0 && col + width > self.columns {
                        row += 1;
                        col = 0;
                    }
                    col += width;
                }
                (row, col.min(self.columns - 1))
            }
        }

        const INPUT_HISTORY: usize = 64;

        #[derive(Default)]
        struct Draft {
            text: String,
            cursor: usize,
            anchor: Option<usize>,

            history: std::collections::VecDeque<String>,
            recall: Option<(usize, String)>,
            clipboard: String,
        }

        impl Draft {
            fn selection(&self) -> Option<std::ops::Range<usize>> {
                let a = self.anchor.filter(|&a| a != self.cursor)?;
                Some(a.min(self.cursor)..a.max(self.cursor))
            }

            fn replace(&mut self, range: std::ops::Range<usize>, text: &str) {
                if self.text.len() - range.len() + text.len() <= MAX_QUERY {
                    self.cursor = range.start + text.len();
                    self.text.replace_range(range, text);
                    self.anchor = None;
                }
            }

            fn insert(&mut self, text: &str) {
                let range = self.selection().unwrap_or(self.cursor..self.cursor);
                self.replace(range, text);
            }

            fn boundary(&self, right: bool, word: bool) -> usize {
                fn word_char(c: char) -> bool {
                    c.is_alphanumeric() || c == '_'
                }
                if right {
                    let mut chars = self.text[self.cursor..].chars().peekable();
                    let mut pos = self.cursor;
                    for c in chars.by_ref().take(if word { 0 } else { 1 }) {
                        pos += c.len_utf8();
                    }
                    if word {
                        for class in [false, true] {
                            while let Some(&c) = chars.peek().filter(|&&c| word_char(c) == class) {
                                pos += c.len_utf8();
                                chars.next();
                            }
                        }
                    }
                    pos
                } else {
                    let mut chars = self.text[..self.cursor].char_indices().rev().peekable();
                    if !word {
                        return chars.next().map_or(self.cursor, |(i, _)| i);
                    }
                    let mut pos = self.cursor;
                    for class in [false, true] {
                        while let Some(&(i, _)) =
                            chars.peek().filter(|&&(_, c)| word_char(c) == class)
                        {
                            pos = i;
                            chars.next();
                        }
                    }
                    pos
                }
            }

            fn move_to(&mut self, pos: usize, extend: bool) {
                if extend {
                    self.anchor.get_or_insert(self.cursor);
                } else {
                    self.anchor = None;
                }
                self.cursor = pos;
            }

            fn step(&mut self, right: bool, word: bool, extend: bool) {
                let pos = match self.selection().filter(|_| !extend && !word) {
                    Some(range) if right => range.end,
                    Some(range) => range.start,
                    None => self.boundary(right, word),
                };
                self.move_to(pos, extend);
            }

            fn delete(&mut self, right: bool, word: bool) {
                let range = self.selection().unwrap_or_else(|| {
                    let end = self.boundary(right, word);
                    end.min(self.cursor)..end.max(self.cursor)
                });
                self.replace(range, "");
            }

            fn recall(&mut self, older: bool) {
                let len = self.history.len();
                let position = self.recall.as_ref().map_or(len, |(i, _)| *i);
                let next = if older {
                    position.saturating_sub(1)
                } else {
                    (position + 1).min(len)
                };
                if position == next {
                    return;
                }
                if let Some(line) = self.history.get(next) {
                    let original = self
                        .recall
                        .take()
                        .map_or_else(|| std::mem::take(&mut self.text), |(_, text)| text);
                    self.recall = Some((next, original));
                    self.text.clone_from(line);
                } else if let Some((_, original)) = self.recall.take() {
                    self.text = original;
                }
                self.cursor = self.text.len();
                self.anchor = None;
            }

            fn take(&mut self) -> String {
                self.cursor = 0;
                self.anchor = None;
                self.recall = None;
                let text = std::mem::take(&mut self.text);
                if !text.trim().is_empty() && self.history.back() != Some(&text) {
                    if self.history.len() == INPUT_HISTORY {
                        self.history.pop_front();
                    }
                    self.history.push_back(text.clone());
                }
                text
            }
        }

        // Approximate the terminal's cell count without a terminal dependency.
        fn cells(c: char) -> usize {
            match c {
                '\u{0300}'..='\u{036f}' | '\u{200c}'..='\u{200d}' | '\u{fe00}'..='\u{fe0f}' => 0,
                '\u{1100}'..='\u{115f}'
                | '\u{2e80}'..='\u{a4cf}'
                | '\u{ac00}'..='\u{d7a3}'
                | '\u{f900}'..='\u{faff}'
                | '\u{fe10}'..='\u{fe19}'
                | '\u{fe30}'..='\u{fe6f}'
                | '\u{ff01}'..='\u{ff60}'
                | '\u{ffe0}'..='\u{ffe6}'
                | '\u{1f300}'..='\u{1faff}'
                | '\u{20000}'..='\u{3fffd}' => 2,
                _ => 1,
            }
        }

        #[derive(Default)]
        struct Decoder {
            utf8: [u8; 4],
            len: usize,
            escape: Vec<u8>,
            paste: bool,
        }

        impl Draft {
            fn copy_selection(&mut self) -> Option<String> {
                let text = self.text[self.selection()?].to_owned();
                self.clipboard.clone_from(&text);
                Some(text)
            }
        }

        impl Decoder {
            fn sequence(&mut self, draft: &mut Draft) {
                let seq = self.escape.get(2..).unwrap_or_default();
                let Some((&end, args)) = seq.split_last() else {
                    return;
                };
                if end == b'~' && args == b"200" {
                    self.paste = true;
                    return;
                }
                if end == b'~' && args == b"201" {
                    self.paste = false;
                    return;
                }
                if self.paste {
                    return;
                }
                if matches!(
                    (end, args),
                    (b'u', b"13;3" | b"13;3:1") | (b'~', b"27;3;13")
                ) {
                    draft.insert("\n");
                    return;
                }
                let (code, mods) = args
                    .iter()
                    .position(|&b| b == b';')
                    .map_or((args, &b"1"[..]), |i| (&args[..i], &args[i + 1..]));
                let bits = match mods {
                    [n @ b'1'..=b'8'] => n - b'1',
                    _ => return,
                };
                let shift = bits & 1 != 0;
                let word = bits & 6 != 0;
                match (end, code) {
                    (b'D' | b'C', _) => draft.step(end == b'C', word, shift),
                    (b'H', _) | (b'~', b"1" | b"7") => draft.move_to(0, shift),
                    (b'F', _) | (b'~', b"4" | b"8") => draft.move_to(draft.text.len(), shift),
                    (b'~', b"3") => draft.delete(true, word),
                    (b'A' | b'B', _) if bits == 0 => draft.recall(end == b'A'),
                    _ => {}
                }
            }

            fn feed(&mut self, draft: &mut Draft, byte: u8) -> Key {
                if byte == 27 {
                    self.escape.clear();
                    self.escape.push(byte);
                    self.len = 0;
                    return Key::None;
                }
                if !self.escape.is_empty() {
                    self.escape.push(byte);
                    if self.escape.len() == 2 {
                        if matches!(byte, b'[' | b'O') {
                            return Key::None;
                        }
                        self.escape.clear();
                        if !self.paste {
                            match byte {
                                b'\r' | b'\n' => draft.insert("\n"),
                                b'b' | b'f' => draft.step(byte == b'f', true, false),
                                b'c' => {
                                    if let Some(text) = draft.copy_selection() {
                                        return Key::Copy(text);
                                    }
                                }
                                127 => draft.delete(false, true),
                                _ => {}
                            }
                        }
                        return Key::Edit;
                    }
                    if (0x40..=0x7e).contains(&byte) {
                        self.sequence(draft);
                        self.escape.clear();
                        return Key::Edit;
                    }
                    if !(0x20..=0x3f).contains(&byte) || self.escape.len() >= 32 {
                        self.escape.clear();
                    } else {
                        return Key::None;
                    }
                }
                if byte.is_ascii_control() {
                    self.len = 0;
                    if self.paste {
                        if matches!(byte, b'\r' | b'\n' | b'\t') {
                            draft.insert(" ");
                            return Key::Edit;
                        }
                        return Key::None;
                    }
                    match byte {
                        b'\r' | b'\n' => return Key::Submit,
                        7 => return Key::Cancel,
                        4 if draft.text.is_empty() => return Key::Eof,
                        1 => {
                            draft.anchor = Some(0);
                            draft.cursor = draft.text.len();
                        }
                        5 => draft.move_to(draft.text.len(), false),
                        2 | 6 => draft.step(byte == 6, false, false),
                        8 | 127 => draft.delete(false, false),
                        4 => draft.delete(true, false),
                        23 => draft.delete(false, true),
                        21 => draft.replace(0..draft.text.len(), ""),
                        11 => draft.replace(draft.cursor..draft.text.len(), ""),
                        24 => {
                            if let Some(range) = draft.selection() {
                                let text = draft.text[range.clone()].to_owned();
                                draft.clipboard.clone_from(&text);
                                draft.replace(range, "");
                                return Key::Cut(text);
                            }
                        }
                        25 => {
                            if !draft.clipboard.is_empty() {
                                let text = std::mem::take(&mut draft.clipboard);
                                draft.insert(&text);
                                draft.clipboard = text;
                            }
                        }
                        _ => return Key::None,
                    }
                    return Key::Edit;
                }
                if self.len > 0 && !(0x80..=0xbf).contains(&byte) {
                    self.len = 0;
                }
                self.utf8[self.len] = byte;
                self.len += 1;
                match std::str::from_utf8(&self.utf8[..self.len]) {
                    Ok(text) => {
                        self.len = 0;
                        if !text
                            .chars()
                            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
                        {
                            draft.insert(text);
                            return Key::Edit;
                        }
                    }
                    Err(e) if e.error_len().is_none() && self.len < self.utf8.len() => {}
                    Err(_) => self.len = 0,
                }
                Key::None
            }
        }

        #[derive(Default)]
        struct LiveReply {
            waiting: bool,
            open: bool,
            star: bool,
            span: Option<&'static str>,
            fence: usize,
            prefix: Option<(usize, bool)>,
            column: usize,
        }

        impl LiveReply {
            fn begin(&mut self, palette: Palette, out: &mut Vec<u8>) -> io::Result<()> {
                if !self.waiting && !self.open {
                    palette.label("  model:", "1;32", &mut *out)?;
                    self.waiting = true;
                    self.column = "  model:".len();
                }
                Ok(())
            }

            fn append(
                &mut self,
                mut text: &str,
                palette: Palette,
                columns: usize,
                yaml: bool,
                out: &mut Vec<u8>,
            ) -> io::Result<()> {
                if text.is_empty() {
                    return Ok(());
                }
                if !self.open {
                    if std::mem::take(&mut self.waiting) {
                        out.write_all(b"\r\x1b[K")?;
                    }
                    self.open = true;
                    self.prefix = Some((0, false));
                    self.column = 0;
                    if !yaml {
                        palette.label("- model:", "1;32", &mut *out)?;
                        out.push(b'\n');
                    } else if let Some((header, rest)) = text.split_once('\n')
                        && let Some(suffix) = header.strip_prefix("- model:")
                    {
                        palette.label("- model:", "1;32", &mut *out)?;
                        out.write_all(suffix.as_bytes())?;
                        out.push(b'\n');
                        text = rest;
                    }
                }
                if palette.0 {
                    let style = match self.span {
                        Some("**") => "97;1",
                        Some("*") => "97;3",
                        Some("`") => "33",
                        _ => "97",
                    };
                    write!(out, "\x1b[{style}m")?;
                }
                let start = out.len();
                let mut from = 0;
                for (i, c) in text
                    .char_indices()
                    .filter(|(_, c)| crate::yaml::block_control(*c))
                {
                    self.markdown(&text[from..i], palette, out)?;
                    self.flush_star(out)?;
                    write!(out, "\\u{:04x}", c as u32)?;
                    from = i + c.len_utf8();
                }
                self.markdown(&text[from..], palette, out)?;
                if yaml {
                    // A persisted fragment must be visible even when it ends in a delimiter.
                    self.flush_star(out)?;
                }
                let rendered = std::str::from_utf8(&out[start..]).map_err(io::Error::other)?;
                let mut chars = rendered.split('\x1b').enumerate().flat_map(|(i, part)| {
                    if i == 0 {
                        part
                    } else {
                        part.split_once('m').map_or("", |(_, text)| text)
                    }
                    .chars()
                });
                // Cursor positioning cancels the terminal's pending wrap at the right edge.
                let first = chars.next();
                let wrap = self.column == columns && first.is_some_and(|c| c != '\n');
                if wrap {
                    self.column = 0;
                }
                for c in first.into_iter().chain(chars) {
                    if c == '\n' {
                        self.column = 0;
                    } else if c == '\t' {
                        self.column = (self.column / 8 * 8 + 8).min(columns - 1);
                    } else {
                        let width = cells(c).min(columns);
                        if width != 0 && self.column + width > columns {
                            self.column = 0;
                        }
                        self.column += width;
                    }
                }
                if wrap {
                    out.splice(start..start, *b"\x1b[E");
                }
                if palette.0 {
                    out.extend_from_slice(b"\x1b[0m");
                }
                Ok(())
            }

            fn markdown(
                &mut self,
                body: &str,
                palette: Palette,
                out: &mut Vec<u8>,
            ) -> io::Result<()> {
                if !palette.0 {
                    return out.write_all(body.as_bytes());
                }
                for line in body.split_inclusive('\n') {
                    let mut rest = line.strip_suffix('\n').unwrap_or(line);
                    if let Some((mut ticks, padding)) = self.prefix {
                        let original = rest;
                        if ticks == 0 {
                            rest = rest.trim_start_matches([' ', '\t']);
                        }
                        if !padding {
                            let count = rest.bytes().take_while(|&b| b == b'`').count();
                            ticks += count;
                            rest = &rest[count..];
                        }
                        out.write_all(&original.as_bytes()[..original.len() - rest.len()])?;
                        if rest.is_empty() || (self.fence != 0 && rest.trim().is_empty()) {
                            self.prefix = Some((ticks, padding || !rest.is_empty()));
                        } else {
                            self.prefix = None;
                            if self.fence == 0 && ticks >= 3 {
                                self.fence = ticks;
                            } else if self.fence == 0 && ticks == 1 {
                                self.span = Some("`");
                                out.write_all(b"\x1b[0;33m")?;
                            }
                        }
                    }
                    if self.fence == 0 {
                        self.inline(rest, out)?;
                    } else {
                        out.write_all(rest.as_bytes())?;
                    }
                    if line.ends_with('\n') {
                        if let Some((ticks, _)) = self.prefix
                            && ticks >= 3
                            && ticks >= self.fence
                        {
                            self.fence = if self.fence == 0 { ticks } else { 0 };
                        }
                        self.flush_star(out)?;
                        if self.span.take().is_some() {
                            out.write_all(b"\x1b[0;97m")?;
                        }
                        self.prefix = Some((0, false));
                        out.push(b'\n');
                    }
                }
                Ok(())
            }

            fn inline(&mut self, body: &str, out: &mut Vec<u8>) -> io::Result<()> {
                let mut start = 0;
                for (i, mark) in body.match_indices(['*', '`']) {
                    if i != start {
                        self.flush_star(out)?;
                        out.write_all(&body.as_bytes()[start..i])?;
                    }
                    if mark == "*" && self.span != Some("`") {
                        if std::mem::take(&mut self.star) {
                            self.delimiter("**", "97;1", out)?;
                        } else {
                            self.star = true;
                        }
                    } else if mark == "`" {
                        self.flush_star(out)?;
                        self.delimiter("`", "33", out)?;
                    } else {
                        out.write_all(b"*")?;
                    }
                    start = i + 1;
                }
                if start < body.len() {
                    self.flush_star(out)?;
                    out.write_all(&body.as_bytes()[start..])?;
                }
                Ok(())
            }

            fn delimiter(
                &mut self,
                marker: &'static str,
                style: &str,
                out: &mut Vec<u8>,
            ) -> io::Result<()> {
                if self.span == Some(marker) {
                    write!(out, "{marker}\x1b[0;97m")?;
                    self.span = None;
                } else if self.span.is_none() {
                    write!(out, "\x1b[0;{style}m{marker}")?;
                    self.span = Some(marker);
                } else {
                    out.write_all(marker.as_bytes())?;
                }
                Ok(())
            }

            fn flush_star(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
                if std::mem::take(&mut self.star) {
                    self.delimiter("*", "97;3", out)?;
                }
                Ok(())
            }

            fn finish(&mut self, yaml: bool, out: &mut Vec<u8>) -> io::Result<()> {
                if std::mem::take(&mut self.waiting) {
                    out.write_all(b"\r\x1b[K")?;
                    self.column = 0;
                }
                if std::mem::take(&mut self.open) {
                    if self.star {
                        self.flush_star(out)?;
                        self.column = self.column.max(1);
                    }
                    if self.span.take().is_some() {
                        out.write_all(b"\x1b[0m")?;
                    }
                    self.fence = 0;
                    if std::mem::take(&mut self.column) != 0 && !yaml {
                        out.write_all(b"\n")?;
                    }
                }

                Ok(())
            }
        }

        struct Screen {
            palette: Palette,
            size: Size,
            draft: Draft,
            queue: Queue,
            yaml: bool,
            live_terminal: bool,
            status: String,
            separator_displayed: bool,
            reply: LiveReply,
            prompt_row: Option<usize>,
            frame: Vec<u8>,
        }

        impl Screen {
            fn new(color: bool, size: Size) -> Self {
                Self {
                    palette: Palette(color),
                    size,
                    draft: Draft::default(),
                    queue: Queue::default(),
                    yaml: true,
                    live_terminal: false,
                    status: String::new(),
                    separator_displayed: false,
                    reply: LiveReply::default(),
                    prompt_row: None,
                    frame: Vec::new(),
                }
            }

            fn erase_prompt(&mut self) -> io::Result<()> {
                if let Some(row) = self.prompt_row.take() {
                    if row != 0 {
                        write!(self.frame, "\x1b[{row}A")?;
                    }
                    self.frame.write_all(b"\r\x1b[J")?;
                }
                Ok(())
            }

            const USER: &str = "user: ";

            fn pending_rows(&self, draft_rows: usize) -> usize {
                if self.size.columns <= Self::USER.len() {
                    return 0;
                }
                self.queue.messages.len().min(
                    self.size
                        .rows
                        .saturating_sub(draft_rows.saturating_add(2 + self.status_rows())),
                )
            }

            fn status_rows(&self) -> usize {
                usize::from(!self.status.is_empty() && self.size.rows > 2 && self.size.columns > 1)
            }

            fn prompt(&mut self) -> io::Result<()> {
                let status_rows = self.status_rows();
                if status_rows != 0 {
                    let (status, clipped) = preview_line(&self.status, self.size.columns - 1);
                    self.palette.label(status, "2", &mut self.frame)?;
                    if clipped {
                        self.frame.extend_from_slice("…".as_bytes());
                    }
                    self.frame.push(b'\n');
                }
                let draft = &self.draft;
                let (row, column) = self.size.position(Self::USER, &draft.text[..draft.cursor]);
                let (end_row, _) = self.size.position(Self::USER, &draft.text);
                let pending = self.pending_rows(end_row);
                let hidden = self.queue.messages.len() > pending;
                // Leave room for the reply and caret even when the queue is full.
                let shown = pending - usize::from(hidden && pending > 1);
                for message in self.queue.messages.iter().take(shown) {
                    let bold = self.palette.0 && message.next;
                    if bold {
                        self.frame.extend_from_slice(b"\x1b[1m");
                    }
                    self.frame.extend_from_slice(Self::USER.as_bytes());
                    let width = self.size.columns.saturating_sub(Self::USER.len());
                    let (preview, clipped) = preview_line(&message.text, width);
                    self.frame.extend_from_slice(preview.as_bytes());
                    if clipped && width != 0 {
                        self.frame.extend_from_slice("…".as_bytes());
                    }
                    if bold {
                        self.frame.extend_from_slice(b"\x1b[0m");
                    }
                    self.frame.push(b'\n');
                }
                if shown < pending {
                    writeln!(self.frame, "… +{}", self.queue.messages.len() - shown)?;
                }
                let selection = draft.selection().unwrap_or(0..0);
                self.palette.label(Self::USER, "36", &mut self.frame)?;
                self.palette
                    .label(&draft.text[..selection.start], "97", &mut self.frame)?;
                if !selection.is_empty() {
                    let style = if self.palette.0 { "7;97" } else { "7" };
                    write!(
                        self.frame,
                        "\x1b[{style}m{}\x1b[0m",
                        &draft.text[selection.clone()]
                    )?;
                }
                self.palette
                    .label(&draft.text[selection.end..], "97", &mut self.frame)?;

                // The terminal wraps the draft. Width is only needed to return to the caret.
                if draft.cursor != draft.text.len() {
                    let up = (end_row - row).min(self.size.rows.saturating_sub(1));
                    if up != 0 {
                        write!(self.frame, "\x1b[{up}A")?;
                    }
                    write!(self.frame, "\x1b[{}G", column + 1)?;
                }
                self.prompt_row = Some(
                    (status_rows + pending + end_row)
                        .min(self.size.rows.saturating_sub(1))
                        .saturating_sub((end_row - row).min(self.size.rows.saturating_sub(1))),
                );
                Ok(())
            }

            fn flush(&self, mut out: impl Write) -> io::Result<()> {
                if self.frame.is_empty() {
                    return Ok(());
                }
                out.write_all(&self.frame)?;
                out.flush()
            }

            fn update(&mut self, event: Transcript<'_>, out: impl Write) -> io::Result<()> {
                self.frame.clear();
                if self.live_terminal {
                    self.update_live(event)?;
                    return self.flush(out);
                }
                match event {
                    Transcript::Begin | Transcript::Waiting | Transcript::ToolPending => {
                        return Ok(());
                    }
                    Transcript::ModelChunk { yaml, .. } => {
                        self.frame.extend_from_slice(yaml.as_bytes())
                    }
                    Transcript::Reset => {
                        self.erase_prompt()?;
                        self.prompt()?;
                    }
                    Transcript::Tools(lines) => self.frame.extend_from_slice(lines.as_bytes()),
                    Transcript::Record(_, line) => self.frame.extend_from_slice(line.as_bytes()),
                }
                self.flush(out)
            }

            fn update_live(&mut self, event: Transcript<'_>) -> io::Result<()> {
                match event {
                    Transcript::Begin if self.reply.waiting || self.reply.open => {
                        return Ok(());
                    }

                    Transcript::Reset
                        if !self.reply.waiting
                            && (self.yaml || !self.reply.open)
                            && self.status.is_empty()
                            && self.prompt_row.is_some() =>
                    {
                        return Ok(());
                    }

                    _ => {}
                }
                let prompt_below_reply = self.prompt_row.is_some() && self.reply.column != 0;
                self.erase_prompt()?;
                if prompt_below_reply {
                    write!(
                        self.frame,
                        "\x1b[A\x1b[{}G",
                        self.reply.column.saturating_add(1).min(self.size.columns)
                    )?;
                }
                self.status.clear();
                match event {
                    Transcript::Begin => {
                        self.reply.begin(self.palette, &mut self.frame)?;
                    }
                    Transcript::Waiting => {}
                    Transcript::ToolPending => {
                        if !self.yaml || self.reply.waiting {
                            self.reply.finish(self.yaml, &mut self.frame)?;
                        }
                    }
                    Transcript::ModelChunk { yaml, text } => self.reply.append(
                        if self.yaml { yaml } else { text },
                        self.palette,
                        self.size.columns,
                        self.yaml,
                        &mut self.frame,
                    )?,
                    Transcript::Reset => {
                        if !self.yaml || self.reply.waiting {
                            self.reply.finish(self.yaml, &mut self.frame)?;
                        }
                    }
                    Transcript::Tools(lines) => {
                        self.reply.finish(self.yaml, &mut self.frame)?;
                        let lines = if std::mem::take(&mut self.separator_displayed) {
                            lines.strip_prefix('\n').unwrap_or(lines)
                        } else {
                            lines
                        };
                        self.palette.tools(lines, &mut self.frame)?;
                    }
                    Transcript::Record(entry, line) => {
                        self.reply.finish(self.yaml, &mut self.frame)?;
                        let line = if std::mem::take(&mut self.separator_displayed) {
                            line.strip_prefix('\n').unwrap_or(line)
                        } else {
                            line
                        };
                        self.palette.yaml_record(entry, line, &mut self.frame)?;
                        if matches!(entry, Entry::User(_)) {
                            self.reply.begin(self.palette, &mut self.frame)?;
                        }
                    }
                }
                if self.reply.column != 0 {
                    self.frame.push(b'\n');
                }
                self.prompt()
            }

            fn resize(&mut self, size: Size) -> io::Result<()> {
                self.reply.column = self.reply.column.min(size.columns);
                let previous = self.size;
                self.size = size;
                if let Some(old_row) = self.prompt_row {
                    let text = &self.draft.text[..self.draft.cursor];
                    let old_draft_row = previous.position(Self::USER, text).0;
                    let pending = old_row.saturating_sub(old_draft_row);
                    self.prompt_row = Some(
                        (pending + size.position(Self::USER, text).0)
                            .min(size.rows.saturating_sub(1)),
                    );
                    self.input()?;
                }
                Ok(())
            }

            fn input(&mut self) -> io::Result<()> {
                if self.prompt_row.is_none() {
                    return Ok(());
                }
                self.frame.clear();
                self.erase_prompt()?;
                self.prompt()?;
                self.flush(io::stderr().lock())
            }

            fn notice(&mut self, text: &str) -> io::Result<()> {
                self.frame.clear();
                self.erase_prompt()?;
                if self.live_terminal && self.yaml && self.reply.open && !text.is_empty() {
                    // The prompt already sits on a fresh line. Do not spend the
                    // trace's separator a second time after an idle notice.
                    self.separator_displayed = self.reply.column != 0;
                    self.reply.finish(true, &mut self.frame)?;
                }
                self.frame.write_all(text.as_bytes())?;
                self.prompt()?;
                self.flush(io::stderr().lock())
            }

            fn new_conversation(&mut self) {
                self.reply = LiveReply::default();
                self.status.clear();
                self.separator_displayed = false;
            }
        }

        fn copy_to_terminal(text: &str, mut out: impl Write) -> io::Result<()> {
            let encoded = base64(text.as_bytes());
            write!(out, "\x1b]52;c;{encoded}\x07")?;
            out.flush()
        }

        fn base64(bytes: &[u8]) -> String {
            const TABLE: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
            for chunk in bytes.chunks(3) {
                let a = chunk[0] as usize;
                let b = chunk.get(1).copied().unwrap_or(0) as usize;
                let c = chunk.get(2).copied().unwrap_or(0) as usize;
                out.push(TABLE[a >> 2] as char);
                out.push(TABLE[((a & 3) << 4) | (b >> 4)] as char);
                out.push(if chunk.len() > 1 {
                    TABLE[((b & 15) << 2) | (c >> 6)] as char
                } else {
                    '='
                });
                out.push(if chunk.len() > 2 {
                    TABLE[c & 63] as char
                } else {
                    '='
                });
            }
            out
        }

        type Bytes = ([u8; CHUNK], usize);

        struct Input {
            rx: mpsc::Receiver<io::Result<Bytes>>,
            chunk: [u8; CHUNK],
            rest: std::ops::Range<usize>,
            decoder: Decoder,
        }

        #[derive(Debug, PartialEq, Eq)]
        enum Key {
            None,
            Edit,
            Copy(String),
            Cut(String),
            Submit,
            Cancel,
            Eof,
        }

        impl Input {
            fn start() -> io::Result<Self> {
                let (tx, rx) = mpsc::channel(LIVE_QUEUE);
                std::thread::Builder::new()
                    .name("chat-input".into())
                    .spawn(move || {
                        let mut stdin = io::stdin().lock();
                        loop {
                            let mut chunk = [0; CHUNK];
                            let result = match stdin.read(&mut chunk) {
                                Ok(0) => break,
                                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                                other => other.map(|len| (chunk, len)),
                            };
                            let failed = result.is_err();
                            if tx.blocking_send(result).is_err() || failed {
                                break;
                            }
                        }
                    })?;
                Ok(Self {
                    rx,
                    chunk: [0; CHUNK],
                    rest: 0..0,
                    decoder: Decoder::default(),
                })
            }

            async fn next(&mut self, screen: &Mutex<Screen>) -> io::Result<(Key, bool)> {
                if self.rest.is_empty() {
                    let Some(chunk) = self.rx.recv().await else {
                        return Ok((Key::Eof, false));
                    };
                    let (bytes, len) = chunk?;
                    self.chunk = bytes;
                    self.rest = 0..len;
                }
                let mut screen = crate::lock(screen);
                let mut changed = false;
                let mut key = Key::None;
                for i in self.rest.by_ref() {
                    match self.decoder.feed(&mut screen.draft, self.chunk[i]) {
                        Key::None => {}
                        Key::Edit => changed = true,
                        action => {
                            changed |= matches!(action, Key::Cut(_));
                            key = action;
                            break;
                        }
                    }
                }
                if changed {
                    screen.input()?;
                }
                Ok((key, changed))
            }
        }

        fn preview_line(text: &str, width: usize) -> (&str, bool) {
            let mut used = 0;
            let mut before_ellipsis = 0;
            for (i, c) in text.char_indices() {
                if c.is_control() || crate::yaml::block_control(c) || used + cells(c) > width {
                    return (&text[..before_ellipsis], true);
                }
                used += cells(c);
                if used < width {
                    before_ellipsis = i + c.len_utf8();
                }
            }
            (text, false)
        }

        struct Pending {
            text: String,
            next: bool,
        }

        #[derive(Default)]
        struct Queue {
            messages: VecDeque<Pending>,
            can_promote: bool,
        }

        #[derive(Debug, PartialEq, Eq)]
        enum Enqueue {
            Unchanged,
            Queued,
            Next,
            Full,
        }

        impl Queue {
            fn reset_repeat(&mut self) {
                self.can_promote = false;
            }

            fn submit(&mut self, draft: &mut Draft) -> Enqueue {
                let can_promote = std::mem::take(&mut self.can_promote);
                if !draft.text.trim().is_empty() {
                    if self.messages.len() >= crate::budget::INBOX {
                        return Enqueue::Full;
                    }
                    self.messages.push_back(Pending {
                        text: draft.take(),
                        next: false,
                    });
                    self.can_promote = true;
                    return Enqueue::Queued;
                }
                if !draft.text.is_empty() {
                    return Enqueue::Unchanged;
                }
                if can_promote && let Some(mut message) = self.messages.pop_back() {
                    message.next = true;
                    self.messages.push_front(message);
                    return Enqueue::Next;
                }
                Enqueue::Unchanged
            }

            fn pop(&mut self) -> Option<String> {
                self.reset_repeat();
                self.messages.pop_front().map(|message| message.text)
            }
        }

        fn dump_command(text: &str) -> Option<&str> {
            let rest = text.trim().strip_prefix("!dump")?;
            (rest.is_empty() || rest.starts_with(char::is_whitespace)).then(|| rest.trim())
        }

        async fn dump(snapshot: &RequestSnapshot, path: &str) -> String {
            let Some(bytes) = snapshot.bytes() else {
                return "No model request yet.\n".into();
            };
            write_dump(&bytes, path).await
        }

        async fn reconstruct_request(
            harness: &crate::harness::Harness,
            entries: &[Entry],
        ) -> Result<Vec<u8>, String> {
            let stage = crate::trace::stage(entries, &harness.start, |name| {
                harness.stages.contains_key(name)
            });
            let stage = harness
                .stages
                .get(&stage)
                .ok_or_else(|| format!("unknown stage: {stage}"))?;
            let projection = crate::session::project_request(harness, stage, entries).await?;
            serde_json::to_vec(&projection.request).map_err(|error| error.to_string())
        }

        async fn write_dump(bytes: &[u8], path: &str) -> String {
            if path.is_empty() {
                return format!("{}\n", String::from_utf8_lossy(bytes));
            }
            // Do not truncate an existing trace, manifest, or unrelated file.
            let result = async {
                use tokio::io::AsyncWriteExt as _;
                let mut options = tokio::fs::OpenOptions::new();
                options.write(true).create_new(true).mode(0o600);
                let mut file = options.open(path).await?;
                file.write_all(bytes).await?;
                file.flush().await
            }
            .await;
            match result {
                Ok(()) => "Model request written.\n".into(),
                Err(error) => format!("!dump: {error}\n"),
            }
        }

        pub async fn run(
            rig: Rig,
            harness: Arc<crate::harness::Harness>,
            mut trace: Option<Trace>,
            mut initial: Option<String>,
            color: bool,
            text: bool,
        ) -> anyhow::Result<i32> {
            let mut interrupt = signal(SignalKind::interrupt())?;
            let mut terminate = signal(SignalKind::terminate())?;
            let mut resize = signal(SignalKind::window_change())?;
            let _tty = Tty::enter()?;
            let _paste = BracketedPaste::enable()?;
            let mut input = Input::start()?;
            let mut screen = Screen::new(color, Size::read());
            screen.yaml = !text;
            screen.live_terminal = std::io::IsTerminal::is_terminal(&io::stdout());
            let screen = Arc::new(Mutex::new(screen));
            let resize_screen = || crate::lock(&screen).resize(Size::read());
            crate::lock(&screen).notice("")?;
            let result = async {
                let mut snapshot = RequestSnapshot::default();
                loop {
                    let queued = initial.take().or_else(|| crate::lock(&screen).queue.pop());
                    let query = if let Some(query) = queued {
                        query
                    } else {
                        let (key, _) = tokio::select! {
                            _ = interrupt.recv() => return Ok(130),
                            _ = terminate.recv() => return Ok(143),
                            _ = resize.recv() => { resize_screen()?; continue; }
                            key = input.next(&screen) => key?,
                        };
                        match key {
                            Key::Eof => return Ok(0),
                            Key::Copy(text) | Key::Cut(text) => {
                                copy_to_terminal(&text, io::stderr().lock())?;
                                continue;
                            }
                            Key::Submit => crate::lock(&screen).draft.take(),
                            _ => continue,
                        }
                    };
                    let notice = |text: &str| crate::lock(&screen).notice(text);
                    if let Some(path) = dump_command(&query) {
                        let report = if snapshot.bytes().is_none() {
                            match &trace {
                                Some(trace) => match reconstruct_request(&harness, &trace.entries).await {
                                    Ok(bytes) => write_dump(&bytes, path).await,
                                    Err(error) => format!("!dump: {error}\n"),
                                },
                                None => dump(&snapshot, path).await,
                            }
                        } else {
                            dump(&snapshot, path).await
                        };
                        notice(&report)?;
                        continue;
                    }
                    match query.trim() {
                        "" => {
                            crate::lock(&screen).input()?;
                            continue;
                        }
                        "/help" => {
                            notice(HELP)?;
                            continue;
                        }
                        "/new" => {
                            trace = None;
                            snapshot = RequestSnapshot::default();
                            crate::lock(&screen).new_conversation();
                            notice("New conversation.\n")?;
                            continue;
                        }
                        "/trace" => {
                            match &trace {
                                Some(trace) => notice(&format!("Trace: {}\n", trace.id))?,
                                None => notice("No trace yet.\n")?,
                            }
                            continue;
                        }
                        _ => {}
                    }
                    let query = if query
                        .trim_start()
                        .strip_prefix("!include")
                        .is_some_and(|tail| {
                            tail.starts_with(char::is_whitespace) || tail.is_empty()
                        }) {
                        match crate::include::chat(query.trim(), &harness.dir) {
                            Ok(text) if !text.trim().is_empty() && text.len() <= MAX_QUERY => text,
                            Ok(_) => {
                                notice("!include: message is empty or too large\n")?;
                                continue;
                            }
                            Err(e) => {
                                notice(&format!("!include: {e}\n"))?;
                                continue;
                            }
                        }
                    } else {
                        query
                    };
                    crate::lock(&screen).input()?;
                    if trace.as_ref().is_some_and(|trace| trace.broken) {
                        notice("Trace is unavailable; use /new to continue.\n")?;
                        continue;
                    }
                    let current = match trace.take() {
                        Some(trace) => trace,
                        None => Trace::create()
                            .await
                            .map_err(|e| anyhow::anyhow!("trace: {e:?}"))?,
                    };
                    let session = Session::new(rig.clone(), harness.clone(), current, query, None)
                        .map_err(|e| anyhow::anyhow!("session: {e:?}"))?;
                    let stop = crate::lock(&rig.live)
                        .get(&session.trace.id)
                        .map(|handle| handle.stop.clone())
                        .ok_or_else(|| io::Error::other("chat turn not registered"))?;
                    let view = Arc::clone(&screen);
                    let session = session.with_request_snapshot(snapshot.clone()).with_terminal(Terminal {
                        tools: None,
                        verbose: false,
                        text: None,
                        transcript: Some(Box::new(move |event| {
                            let mut screen = crate::lock(&view);
                            if !screen.live_terminal
                                && matches!(event, Transcript::Record(Entry::User(_), _))
                            {
                                screen.frame.clear();
                                screen.erase_prompt()?;
                                screen.flush(io::stderr().lock())?;
                            }
                            let restore_prompt = !screen.live_terminal && matches!(event, Transcript::Record(Entry::User(_), _));
                            screen.update(event, io::stdout().lock())?;
                            if restore_prompt { screen.notice("")?; }
                            Ok(())
                        })),
                    });
                    let turn = session.run_with_trace();
                    tokio::pin!(turn);
                    let mut exit = None;
                    let (dump_tx, mut dump_rx) = mpsc::channel::<String>(1);
                    let mut dump_task = None::<tokio::task::JoinHandle<()>>;
                    let mut dump_report = None;
                    let (result, current) = loop {
                        tokio::select! {
                            result = &mut turn => break result,
                            _ = interrupt.recv() => { crate::lock(&screen).queue.reset_repeat(); stop.cancel(); }
                            _ = terminate.recv() => { exit = Some(143); stop.cancel(); }
                            _ = resize.recv() => resize_screen()?,
                            Some(report) = dump_rx.recv(), if dump_task.is_some() => {
                                dump_task = None;
                                dump_report = Some(report);
                            }
                            key = input.next(&screen), if exit.is_none() => {
                                let (key, edited) = key?;
                                let mut view = crate::lock(&screen);
                                if edited {
                                    view.queue.reset_repeat();
                                }
                                match key {
                                    Key::Cancel => { view.queue.reset_repeat(); stop.cancel(); }
                                    Key::Copy(text) | Key::Cut(text) => {
                                        copy_to_terminal(&text, io::stderr().lock())?;
                                    }
                                    Key::Eof => { exit = Some(0); stop.cancel(); }
                                    Key::Submit => {
                                        if let Some(path) = dump_command(&view.draft.text).map(str::to_owned) {
                                            view.draft.take();
                                            view.queue.reset_repeat();
                                            if !path.is_empty() && dump_task.is_none() {
                                                let snapshot = snapshot.clone();
                                                let tx = dump_tx.clone();
                                                dump_task = Some(tokio::spawn(async move {
                                                    let _ = tx.send(dump(&snapshot, &path).await).await;
                                                }));
                                                view.input()?;
                                            } else {
                                                dump_report = Some("During generation, use !dump PATH (one write at a time).\n".into());
                                                view.input()?;
                                            }
                                            continue;
                                        }
                                        let Screen { queue, draft, .. } = &mut *view;
                                        match queue.submit(draft) {
                                            Enqueue::Queued => view.input()?,
                                            Enqueue::Next => {
                                                stop.cancel();
                                                view.input()?;
                                            }
                                            Enqueue::Full => crate::write_output(io::stderr().lock(), b"\x07")?,
                                            Enqueue::Unchanged => {}
                                        }
                                    }
                                    Key::None | Key::Edit => {}
                                }
                            },
                        }
                    };
                    if let Some(task) = dump_task {
                        task.await?;
                        if let Ok(report) = dump_rx.try_recv() {
                            dump_report = Some(report);
                        }
                    }
                    result.text_output?;
                    {
                        let mut view = crate::lock(&screen);
                        view.update(Transcript::Reset, io::stderr().lock())?;
                    }
                    if let Some(report) = dump_report {
                        notice(&report)?;
                    }
                    if let Some(code) = exit {
                        return Ok(code);
                    }
                    trace = Some(current);
                    if matches!(result.end, End::TraceError) {
                        notice("Trace is unavailable; use /new to continue.\n")?;
                    } else if matches!(result.end, End::ModelDown) {
                        notice(&format!("{}\n", crate::pretty_model_error(&result.message)))?;
                    }
                }
            }
            .await;
            let mut screen = crate::lock(&screen);
            screen.frame.clear();
            let cleanup = screen
                .erase_prompt()
                .and_then(|()| screen.flush(io::stderr().lock()));
            result.and_then(|code| {
                cleanup?;
                Ok(code)
            })
        }
        #[cfg(test)]
        mod tests {
            use super::*;

            #[test]
            fn modified_enter_inserts_newline_without_submitting() {
                for sequence in [
                    &b"\x1b\r"[..],
                    b"\x1b\n",
                    b"\x1b[13;3u",
                    b"\x1b[13;3:1u",
                    b"\x1b[27;3;13~",
                ] {
                    let mut decoder = Decoder::default();
                    let mut draft = Draft::default();
                    draft.insert("first");
                    for &byte in sequence {
                        assert!(matches!(
                            decoder.feed(&mut draft, byte),
                            Key::None | Key::Edit
                        ));
                    }
                    draft.insert("second");
                    assert_eq!(decoder.feed(&mut draft, b'\r'), Key::Submit);
                    assert_eq!(draft.take(), "first\nsecond");
                }
            }

            #[tokio::test]
            async fn input_reports_edits_in_same_chunk_as_submit() -> anyhow::Result<()> {
                let (tx, rx) = mpsc::channel(1);
                let mut chunk = [0; CHUNK];
                chunk[..5].copy_from_slice(b"x\x7f\r\r\r");
                tx.send(Ok((chunk, 5))).await?;
                let mut input = Input {
                    rx,
                    chunk: [0; CHUNK],
                    rest: 0..0,
                    decoder: Decoder::default(),
                };
                let screen = Mutex::new(Screen::new(
                    false,
                    Size {
                        rows: 24,
                        columns: 80,
                    },
                ));
                assert_eq!(input.next(&screen).await?, (Key::Submit, true));
                assert!(crate::lock(&screen).draft.text.is_empty());
                assert_eq!(input.next(&screen).await?, (Key::Submit, false));
                assert_eq!(input.next(&screen).await?, (Key::Submit, false));
                Ok(())
            }

            #[test]
            fn second_enter_promotes_without_duplicating_messages() {
                let mut queue = Queue::default();
                let mut draft = Draft::default();
                draft.insert("older");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                draft.insert("first\nsecond");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                assert_eq!(queue.submit(&mut draft), Enqueue::Next);
                assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
                assert_eq!(queue.pop().as_deref(), Some("first\nsecond"));
                assert_eq!(queue.pop().as_deref(), Some("older"));
                assert_eq!(queue.pop(), None);
            }

            #[test]
            fn promotion_does_not_survive_edit_or_dequeue() {
                let mut queue = Queue::default();
                let mut draft = Draft::default();
                draft.insert("first");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                assert_eq!(queue.submit(&mut draft), Enqueue::Next);
                assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
                draft.insert("second");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                queue.reset_repeat();
                assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
                draft.insert("third");
                assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                assert_eq!(queue.pop().as_deref(), Some("first"));
                assert_eq!(queue.submit(&mut draft), Enqueue::Unchanged);
            }

            #[test]
            fn full_queue_preserves_the_draft() {
                let mut queue = Queue::default();
                let mut draft = Draft::default();
                for _ in 0..crate::budget::INBOX {
                    draft.insert("queued");
                    assert_eq!(queue.submit(&mut draft), Enqueue::Queued);
                }
                draft.insert("unsent");
                assert_eq!(queue.submit(&mut draft), Enqueue::Full);
                assert_eq!(draft.text, "unsent");
            }

            #[test]
            fn live_reply_keeps_ordered_queue_and_caret_below_it() -> io::Result<()> {
                let mut screen = Screen::new(
                    true,
                    Size {
                        rows: 24,
                        columns: 80,
                    },
                );
                screen.live_terminal = true;
                screen.draft.insert("ordinary");
                assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Queued);
                screen.draft.insert("priority\nsecond line");
                assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Queued);
                assert_eq!(screen.queue.submit(&mut screen.draft), Enqueue::Next);
                screen.draft.insert("draft");
                let mut out = Vec::new();
                screen.update(Transcript::Begin, &mut out)?;
                assert_eq!(screen.prompt_row, Some(2));
                out.clear();
                screen.update(
                    Transcript::ModelChunk {
                        yaml: "- model: |\n    reply",
                        text: "reply",
                    },
                    &mut out,
                )?;
                let frame = String::from_utf8_lossy(&out);
                assert!(frame.starts_with("\x1b[2A\r\x1b[J"));
                assert!(frame.contains("reply"));
                assert!(
                    frame.contains("\x1b[1muser: priority…\x1b[0m\nuser: ordinary\n\x1b[36muser: ")
                );
                assert!(frame.ends_with("\x1b[97mdraft\x1b[0m"));
                assert_eq!(screen.queue.pop().as_deref(), Some("priority\nsecond line"));
                screen.frame.clear();
                screen.erase_prompt()?;
                screen.prompt()?;
                let frame = String::from_utf8_lossy(&screen.frame);
                assert!(!frame.contains("priority"));
                assert!(frame.contains("user: ordinary"));
                assert_eq!(screen.prompt_row, Some(1));
                Ok(())
            }

            #[test]
            fn pending_preview_reserves_a_cell_for_ellipsis() {
                assert_eq!(preview_line("abcd", 4), ("abcd", false));
                assert_eq!(preview_line("abcd\ne", 4), ("abc", true));
                assert_eq!(preview_line("界界!", 4), ("界", true));
            }

            #[test]
            fn live_yaml_styling_preserves_every_fragment() -> io::Result<()> {
                let mut reply = LiveReply::default();
                let mut out = Vec::new();
                let mut expected = String::new();
                for fragment in [
                    "- model: |\n    Some *",
                    "*bold*",
                    "* and `code`\n    \"quoted\"",
                    "\n",
                ] {
                    reply.append(fragment, Palette(true), 80, true, &mut out)?;
                    expected.push_str(fragment);
                    let styled = std::str::from_utf8(&out).map_err(io::Error::other)?;
                    let mut parts = styled.split('\x1b');
                    let plain: String = parts
                        .next()
                        .into_iter()
                        .chain(parts.filter_map(|part| part.split_once('m').map(|(_, text)| text)))
                        .collect();
                    assert_eq!(plain, expected);
                }
                Ok(())
            }

            #[test]
            fn live_code_fence_preserves_split_delimiters_and_multiplication() -> io::Result<()> {
                let mut reply = LiveReply::default();
                let mut out = Vec::new();
                let body = "    ```python\n    if op == '*':\n        return x * y\n    ```  \n";
                reply.append("- model: |2\n", Palette(true), 120, true, &mut out)?;
                for c in body.chars() {
                    reply.append(
                        c.encode_utf8(&mut [0; 4]),
                        Palette(true),
                        120,
                        true,
                        &mut out,
                    )?;
                }
                let styled = std::str::from_utf8(&out).map_err(io::Error::other)?;
                assert!(!styled.contains("\x1b[0;97;3m"));
                let plain: String = styled
                    .split('\x1b')
                    .enumerate()
                    .map(|(i, part)| {
                        if i == 0 {
                            part
                        } else {
                            part.split_once('m').map_or("", |(_, text)| text)
                        }
                    })
                    .collect();
                assert_eq!(plain, format!("- model: |2\n{body}"));
                assert_eq!(reply.fence, 0);
                out.clear();
                reply.append("    **Done**", Palette(true), 120, true, &mut out)?;
                assert!(String::from_utf8_lossy(&out).contains("\x1b[0;97;1m**Done**"));
                Ok(())
            }

            #[test]
            fn tool_only_reply_replaces_waiting_label() -> io::Result<()> {
                let mut screen = Screen::new(
                    false,
                    Size {
                        rows: 24,
                        columns: 80,
                    },
                );
                screen.yaml = true;
                screen.live_terminal = true;
                let mut out = Vec::new();
                screen.update(Transcript::Begin, &mut out)?;
                assert_eq!(out, b"  model:\nuser: ");
                out.clear();
                screen.update(Transcript::ToolPending, &mut out)?;
                assert_eq!(out, b"\r\x1b[J\x1b[A\x1b[9G\r\x1b[Kuser: ");
                out.clear();
                let tool =
                    crate::trace::tool_yaml("print", &serde_json::json!({}), true, "hi\nbye\n", 0);
                screen.update(Transcript::Tools(&tool), &mut out)?;
                assert_eq!(out, format!("\r\x1b[J{tool}user: ").as_bytes());
                out.clear();
                screen.update(Transcript::Begin, &mut out)?;
                assert!(out.ends_with(b"  model:\nuser: "));
                Ok(())
            }

            #[test]
            fn live_yaml_appends_at_terminal_wrap_without_inserting_yaml_newline() -> io::Result<()>
            {
                let mut screen = Screen::new(
                    false,
                    Size {
                        rows: 4,
                        columns: 12,
                    },
                );
                screen.live_terminal = true;
                let mut out = Vec::new();
                screen.update(Transcript::Begin, &mut out)?;
                assert_eq!(out, b"  model:\nuser: ");
                out.clear();
                screen.update(
                    Transcript::ModelChunk {
                        yaml: "- model: |\n    12345678",
                        text: "12345678",
                    },
                    &mut out,
                )?;
                assert!(out.ends_with(b"- model: |\n    12345678\nuser: "));
                out.clear();
                screen.update(
                    Transcript::ModelChunk {
                        yaml: "9",
                        text: "9",
                    },
                    &mut out,
                )?;
                assert!(out.ends_with(b"\x1b[E9\nuser: "));
                out.clear();
                screen.update(Transcript::Reset, &mut out)?;
                assert!(out.is_empty());
                let user = Entry::User(crate::trace::UserText::Plain("next".into()));
                screen.update(Transcript::Record(&user, "\n- user: next\n"), &mut out)?;
                assert!(out.ends_with(b"\n- user: next\n  model:\nuser: "));
                Ok(())
            }

            #[tokio::test]
            async fn interrupted_chat_reopens_trace_and_dumps_resumed_request() -> anyhow::Result<()>
            {
                use crate::trace::{TraceId, UserText};
                use axum::extract::{Path, Query, State};
                use serde_json::Value;
                use std::time::Duration;

                struct Remove(std::path::PathBuf);
                impl Drop for Remove {
                    fn drop(&mut self) {
                        let _ = std::fs::remove_file(&self.0);
                    }
                }

                let rig = crate::make_rig().map_err(|e| anyhow::anyhow!("{e}"))?;
                let trace = Trace::create()
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                let id = trace.id.clone();
                let trace_file =
                    Remove(crate::trace::trace_path(&id).map_err(|e| anyhow::anyhow!("{e:?}"))?);
                let manifest = Remove(trace_file.0.with_extension("manifest.yaml"));
                let dump_file = Remove(trace_file.0.with_extension("request.json"));
                let (endpoint, first) = crate::netmock::mock_model_raw(concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"  partial\\n世界\\\\\"}}]}\n\n",
                    "data: [DONE]\n\n"
                ))
                .await;
                let configure = |endpoint: &str| -> anyhow::Result<_> {
                    std::fs::write(
                        &manifest.0,
                        format!(
                            "model: {{url: {}}}\n",
                            endpoint.trim_end_matches("/chat/completions")
                        ),
                    )?;
                    Ok(Arc::new(crate::harness::compile(&manifest.0)?))
                };
                let output = Arc::new(Mutex::new(Vec::new()));
                let terminal = |stop: Option<crate::session::Stop>| {
                    let output = output.clone();
                    let mut screen = Screen::new(
                        true,
                        Size {
                            rows: 24,
                            columns: 80,
                        },
                    );
                    Terminal {
                        tools: None,
                        verbose: false,
                        text: None,
                        transcript: Some(Box::new(move |event| {
                            let started = matches!(event, Transcript::ModelChunk { .. });
                            screen.update(event, &mut *crate::lock(&output))?;
                            if started && let Some(stop) = &stop {
                                stop.cancel();
                            }
                            Ok(())
                        })),
                    }
                };
                let harness = configure(&endpoint)?;
                let session =
                    Session::new(rig.clone(), harness, trace, "first\nquestion".into(), None)
                        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                let stop = crate::lock(&rig.live)[&id].stop.clone();
                let (result, trace) = tokio::time::timeout(
                    Duration::from_secs(3),
                    session.with_terminal(terminal(Some(stop))).run_with_trace(),
                )
                .await?;
                drop(trace);
                assert!(matches!(result.end, End::Stopped | End::Answer));
                first.await?;
                let before = tokio::fs::read(&trace_file.0).await?;
                assert_eq!(*crate::lock(&output), before);

                let (endpoint, second) = crate::netmock::mock_model_raw(concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"next\",\"reasoning_content\":\"reason\"}}]}\n\n",
                    "data: [DONE]\n\n"
                )).await;
                let harness = configure(&endpoint)?;
                let trace = Trace::open(id.clone())
                    .await
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                assert_eq!(
                    trace.entries,
                    vec![
                        Entry::User(UserText::Plain("first\nquestion".into())),
                        Entry::Model("  partial\n世界\\".into()),
                    ]
                );
                let mut entries = trace.entries.clone();
                entries.push(Entry::User(UserText::Plain("continue".into())));
                let expected = reconstruct_request(&harness, &entries)
                    .await
                    .map_err(anyhow::Error::msg)?;
                let snapshot = RequestSnapshot::default();
                let session = Session::new(rig, harness.clone(), trace, "continue".into(), None)
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                let (result, trace) = tokio::time::timeout(
                    Duration::from_secs(3),
                    session
                        .with_terminal(terminal(None))
                        .with_request_snapshot(snapshot.clone())
                        .run_with_trace(),
                )
                .await?;
                assert!(matches!(result.end, End::Answer));
                assert_eq!(second.await?, expected);
                assert_eq!(
                    dump(
                        &snapshot,
                        dump_file
                            .0
                            .to_str()
                            .ok_or_else(|| anyhow::anyhow!("invalid dump path"))?
                    )
                    .await,
                    "Model request written.\n"
                );
                assert_eq!(tokio::fs::read(&dump_file.0).await?, expected);
                let stored = tokio::fs::read_to_string(&trace_file.0).await?;
                assert_eq!(*crate::lock(&output), stored.as_bytes());
                assert_eq!(crate::trace::parse_records(&stored), Ok(trace.entries));

                let app = crate::api::App::build(&manifest.0, harness)?;
                let query = serde_json::from_value(serde_json::json!({"at": entries.len()}))?;
                let axum::Json(historical) =
                    crate::api::dump(State(app), Path(TraceId(id)), Query(query))
                        .await
                        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                assert_eq!(serde_json::to_vec(&historical["request"])?, expected);
                let request: Value = serde_json::from_slice(&expected)?;
                assert!(
                    request["messages"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|message| {
                            message["role"] == "assistant"
                                && message["content"] == "  partial\n世界\\"
                        })
                );
                assert_eq!(tokio::fs::read_to_string(&trace_file.0).await?, stored);
                Ok(())
            }

            #[test]
            fn copy_keeps_selection_and_cut_updates_the_draft() -> io::Result<()> {
                let mut draft = Draft::default();
                let mut decoder = Decoder::default();
                draft.insert("я");
                decoder.feed(&mut draft, 1);
                assert_eq!(decoder.feed(&mut draft, 27), Key::None);
                assert_eq!(decoder.feed(&mut draft, b'c'), Key::Copy("я".into()));
                assert_eq!(draft.selection(), Some(0..2));
                assert_eq!(draft.text, "я");
                let mut out = Vec::new();
                copy_to_terminal(&draft.clipboard, &mut out)?;
                assert_eq!(out, b"\x1b]52;c;0Y8=\x07");
                assert_eq!(decoder.feed(&mut draft, 24), Key::Cut("я".into()));
                assert!(draft.text.is_empty());
                decoder.feed(&mut draft, 25);
                assert_eq!(draft.text, "я");
                Ok(())
            }

            #[test]
            fn editor_handles_utf8_backspace_and_arrow_keys() {
                let mut draft = Draft::default();
                let mut decoder = Decoder::default();
                for byte in "aя界\x7f\x1b[Db".bytes() {
                    decoder.feed(&mut draft, byte);
                }
                assert_eq!(draft.take(), "abя");
                assert!(draft.text.is_empty());
            }

            #[test]
            fn word_selection_and_replacement_use_utf8_boundaries() {
                let mut draft = Draft::default();
                let mut decoder = Decoder::default();
                for byte in "one два three\x1b[1;5D\x1b[1;6D".bytes() {
                    decoder.feed(&mut draft, byte);
                }
                assert_eq!(draft.selection().map(|r| &draft.text[r]), Some("два "));
                for byte in "界 \x1b[F\x1b[1;2D\x18\x19".bytes() {
                    decoder.feed(&mut draft, byte);
                }
                assert_eq!(draft.take(), "one 界 three");
            }

            #[test]
            fn history_restores_draft_and_paste_does_not_submit() {
                let mut draft = Draft::default();
                let mut decoder = Decoder::default();
                draft.insert("previous");
                assert_eq!(draft.take(), "previous");
                for byte in b"draft\x1b[A" {
                    decoder.feed(&mut draft, *byte);
                }
                assert_eq!(draft.text, "previous");
                for byte in b"\x1b[B\x1b[200~ first\nsecond\x1b[201~" {
                    assert!(!matches!(decoder.feed(&mut draft, *byte), Key::Submit));
                }
                assert_eq!(draft.take(), "draft first second");
            }

            #[test]
            fn prompt_keeps_the_caret_and_selection_visible() -> io::Result<()> {
                let mut screen = Screen::new(
                    false,
                    Size {
                        rows: 24,
                        columns: 13,
                    },
                );
                screen.draft.insert("0123456789");
                screen.prompt()?;
                assert_eq!(screen.frame, b"user: 0123456789");
                assert_eq!(screen.prompt_row, Some(1));
                screen.draft.step(false, false, true);
                screen.frame.clear();
                screen.prompt()?;
                assert_eq!(screen.frame, b"user: 012345678\x1b[7m9\x1b[0m\x1b[3G");
                Ok(())
            }

            #[tokio::test]
            async fn cancel_key_leaves_draft_intact() -> io::Result<()> {
                let (_tx, rx) = mpsc::channel(1);
                let mut bytes = [0; CHUNK];
                bytes[0] = 7;
                let mut input = Input {
                    rx,
                    chunk: bytes,
                    rest: 0..1,
                    decoder: Decoder::default(),
                };
                let screen = Mutex::new(Screen::new(
                    false,
                    Size {
                        rows: 24,
                        columns: 80,
                    },
                ));
                crate::lock(&screen).draft.insert("keep me");
                assert_eq!(input.next(&screen).await?, (Key::Cancel, false));
                assert_eq!(crate::lock(&screen).draft.text, "keep me");
                Ok(())
            }
        }
    }

    #[derive(Default)]
    struct ToolRenderer {
        calls: std::collections::HashMap<usize, ToolOutput>,
    }

    #[derive(Default)]
    struct ToolOutput {
        prefix: String,
        pending: [Vec<u8>; 2],
        needs_newline: bool,
    }

    impl ToolOutput {
        fn line(prefix: &str, bytes: &[u8], out: &mut impl std::io::Write) -> std::io::Result<()> {
            out.write_all(prefix.as_bytes())?;
            out.write_all(bytes)?;
            if !bytes.ends_with(b"\n") {
                out.write_all(b"\n")?;
            }
            Ok(())
        }

        fn finish(&mut self, out: &mut impl std::io::Write) -> std::io::Result<()> {
            if self.needs_newline {
                out.write_all(b"\n")?;
            }
            for partial in &mut self.pending {
                if !partial.is_empty() {
                    Self::line(&self.prefix, partial, out)?;
                    partial.clear();
                }
            }
            Ok(())
        }
    }

    impl ToolRenderer {
        fn event(
            &mut self,
            event: crate::exec::LiveEvent,
            out: &mut impl std::io::Write,
        ) -> std::io::Result<()> {
            use crate::exec::LiveEvent;
            match event {
                LiveEvent::Detail(line) => {
                    // A cancelled tool may not have sent its closing event.
                    for call in self.calls.values_mut() {
                        if std::mem::take(&mut call.needs_newline) {
                            out.write_all(b"\n")?;
                        }
                    }
                    writeln!(out, "{line}")?;
                }
                LiveEvent::Start {
                    id,
                    name,
                    argv,
                    parallel,
                } => {
                    let prefix = if parallel {
                        format!("[{name}] ")
                    } else {
                        String::new()
                    };
                    let command = argv
                        .iter()
                        .map(|arg| {
                            if !arg.is_empty()
                                && arg
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b"_./-+:=@".contains(&b))
                            {
                                arg.clone()
                            } else {
                                format!("{arg:?}")
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(" ");
                    writeln!(out, "{prefix}▸ {command}")?;
                    self.calls.insert(
                        id,
                        ToolOutput {
                            prefix,
                            ..Default::default()
                        },
                    );
                }
                LiveEvent::Bytes { id, stream, bytes } => {
                    if let Some(call) = self.calls.get_mut(&id) {
                        if call.prefix.is_empty() {
                            out.write_all(&bytes)?;
                            call.needs_newline = !bytes.ends_with(b"\n");
                        } else if let Some(pending) = call.pending.get_mut(stream) {
                            for part in bytes.split_inclusive(|&b| b == b'\n') {
                                pending.extend_from_slice(part);
                                if pending.ends_with(b"\n")
                                    || pending.len() >= crate::budget::LIVE_CHUNK
                                {
                                    ToolOutput::line(&call.prefix, pending, out)?;
                                    pending.clear();
                                }
                            }
                        }
                    }
                }
                LiveEvent::End {
                    id,
                    status,
                    elapsed,
                } => {
                    if let Some(mut call) = self.calls.remove(&id) {
                        call.finish(out)?;
                        writeln!(
                            out,
                            "{}◂ {status} · {:.1}s",
                            call.prefix,
                            elapsed.as_secs_f64()
                        )?;
                    }
                }
            }
            out.flush()
        }
    }

    #[cfg(test)]
    #[test]
    fn parallel_calls_dont_interleave() {
        use crate::exec::LiveEvent;
        let mut renderer = ToolRenderer::default();
        let mut output = Vec::new();
        for (id, name) in [(0, "first"), (1, "second")] {
            renderer
                .event(
                    LiveEvent::Start {
                        id,
                        name: name.into(),
                        argv: vec!["echo".into(), "a b".into()],
                        parallel: true,
                    },
                    &mut output,
                )
                .unwrap();
        }
        for (id, stream, bytes) in [
            (0, 0, "hel"),
            (0, 1, "warning\n"),
            (1, 0, "other\n"),
            (0, 0, "lo\n"),
        ] {
            renderer
                .event(
                    LiveEvent::Bytes {
                        id,
                        stream,
                        bytes: bytes.as_bytes().into(),
                    },
                    &mut output,
                )
                .unwrap();
        }
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "[first] ▸ echo \"a b\"\n[second] ▸ echo \"a b\"\n[first] warning\n[second] other\n[first] hello\n"
        );
    }

    pub async fn render_tools(
        mut rx: tokio::sync::mpsc::Receiver<crate::exec::LiveEvent>,
        quiet: bool,
    ) -> Result<(), tokio::task::JoinError> {
        if quiet {
            while rx.recv().await.is_some() {}
        } else if let Some(first) = rx.recv().await {
            // Do not start a blocking renderer for text-only replies.
            tokio::task::spawn_blocking(move || {
                let mut renderer = ToolRenderer::default();
                let stderr = std::io::stderr();
                for event in std::iter::once(first).chain(std::iter::from_fn(|| rx.blocking_recv()))
                {
                    if renderer.event(event, &mut stderr.lock()).is_err() {
                        return;
                    }
                }
                let mut out = stderr.lock();
                for call in renderer.calls.values_mut() {
                    let _ = call.finish(&mut out);
                }
            })
            .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    mod benchmark_tests {
        use super::*;
        use std::time::Instant;

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "requires release binaries; see README"]
        async fn benchmark_run_pipeline() -> anyhow::Result<()> {
            use axum::{Json, Router, routing::post};
            use serde_json::{Value, json};
            use std::{
                path::{Path, PathBuf},
                process::Stdio,
                time::Duration,
            };
            use tokio::{io::AsyncWriteExt, process::Command};

            fn event(delta: Value) -> String {
                format!("data: {}\n\n", json!({"choices": [{"delta": delta}]}))
            }
            async fn reply(Json(request): Json<Value>) -> impl axum::response::IntoResponse {
                let messages = request["messages"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let query = messages
                    .iter()
                    .find(|m| m["role"] == "user")
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or_default()
                    .trim();
                let mut payload = match query {
                    "stream" => event(json!({"content": "x"})).repeat(2048),
                    "tool" if !messages.iter().any(|m| m["role"] == "tool") => event(json!({
                        "tool_calls": [{"index": 0, "function": {"name": "print", "arguments": "{}"}}]
                    })),
                    _ => event(json!({"content": "hello"})),
                };
                payload.push_str("data: [DONE]\n\n");
                ([("content-type", "text/event-stream")], payload)
            }

            let binaries = std::env::var_os("UZDA_BENCH_BEFORE")
                .into_iter()
                .chain([std::env::var_os("UZDA_BENCH_BIN")
                    .unwrap_or_else(|| "target/release/uzda".into())])
                .map(std::fs::canonicalize)
                .collect::<std::io::Result<Vec<PathBuf>>>()?;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let app = Router::new().route("/v1/chat/completions", post(reply));
            let server = tokio::spawn(async move { axum::serve(listener, app).await });

            struct Scratch(PathBuf);
            impl Drop for Scratch {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let dir = std::env::temp_dir().join(format!("uzda-bench-{}", std::process::id()));
            std::fs::create_dir(&dir)?;
            let dir = Scratch(dir);
            std::fs::write(
                dir.0.join("harness.yaml"),
                format!(
                    "model:\n  url: http://{address}/v1\n  name: benchmark\ncmds:\n  - name: print\n    run: printf tool-output\n    desc: Print a fixed string.\n"
                ),
            )?;
            async fn sample(
                dir: &Path,
                binary: &Path,
                query: &str,
                flags: &[&str],
            ) -> anyhow::Result<Duration> {
                let start = Instant::now();
                let mut child = Command::new(binary)
                    .arg("run")
                    .args(flags)
                    .current_dir(dir)
                    .env("HOME", dir)
                    .kill_on_drop(true)
                    .env("NO_PROXY", "127.0.0.1")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()?;
                let result = tokio::time::timeout(Duration::from_secs(5), async {
                    let mut stdin = child
                        .stdin
                        .take()
                        .ok_or_else(|| std::io::Error::other("missing stdin"))?;
                    stdin.write_all(query.as_bytes()).await?;
                    stdin.write_all(b"\n").await?;
                    drop(stdin);
                    child.wait_with_output().await
                })
                .await??;
                let elapsed = start.elapsed();
                anyhow::ensure!(
                    result.status.success(),
                    "{}: {}",
                    result.status,
                    String::from_utf8_lossy(&result.stderr)
                );
                let expected = if query == "stream" {
                    format!("{}\n", "x".repeat(2048))
                } else {
                    "hello\n".into()
                };
                anyhow::ensure!(
                    result.stdout == expected.as_bytes(),
                    "unexpected stdout for {query}"
                );
                if query == "tool" && !flags.contains(&"--quiet") {
                    let stderr = String::from_utf8_lossy(&result.stderr);
                    anyhow::ensure!(
                        stderr.lines().any(|line| line == "tool-output"),
                        "missing tool output in stderr: {stderr:?}"
                    );
                    if flags.contains(&"--verbose") {
                        anyhow::ensure!(
                            stderr.contains("call: \"print\"")
                                && stderr.contains("result: \"print\" · ok"),
                            "missing verbose tool details: {stderr:?}"
                        );
                    }
                } else {
                    anyhow::ensure!(result.stderr.is_empty(), "unexpected stderr for {query}");
                }
                Ok(elapsed)
            }
            for (query, flags) in [
                ("short", &[][..]),
                ("stream", &[]),
                ("tool", &[]),
                ("tool", &["--quiet"][..]),
                ("tool", &["--verbose"][..]),
            ] {
                let mut samples = vec![Vec::new(); binaries.len()];
                for round in 0..35 {
                    for offset in 0..binaries.len() {
                        let i = (round + offset) % binaries.len();
                        let elapsed = sample(&dir.0, &binaries[i], query, flags).await?;
                        if round >= 5 {
                            samples[i].push(elapsed);
                        }
                    }
                }
                for (binary, mut times) in binaries.iter().zip(samples) {
                    times.sort_unstable();
                    let ms = |i: usize| times[i].as_secs_f64() * 1_000.0;
                    eprintln!(
                        "{query} {flags:?} {}: p50={:.2} ms p95={:.2} ms (n={})",
                        binary.display(),
                        (ms(14) + ms(15)) / 2.0,
                        ms(28),
                        times.len()
                    );
                }
            }
            server.abort();
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "real provider; run with UZDA_E2E=1 cargo test --release --ignored real_provider_tool_trace"]
        async fn real_provider_tool_trace() -> anyhow::Result<()> {
            use crate::trace::{CallRecord, Entry, ResultRecord, UserText, parse_records};
            use std::{fs, path::PathBuf, process::Stdio, time::Duration};
            use tokio::process::Command;

            if std::env::var("UZDA_E2E").as_deref() != Ok("1") {
                eprintln!("skipped: set UZDA_E2E=1 to run against the configured provider");
                return Ok(());
            }
            let binary = std::env::var_os("UZDA_E2E_BIN")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("target/release/uzda"));
            anyhow::ensure!(
                binary.is_file(),
                "release binary not found: {}",
                binary.display()
            );

            let root = std::env::temp_dir().join(format!("uzda-real-e2e-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(root.join("schemas"))?;
            struct Cleanup(PathBuf);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    let _ = fs::remove_dir_all(&self.0);
                }
            }
            let _cleanup = Cleanup(root.clone());
            let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            fs::copy(
                source.join("examples/research/harness.yaml"),
                root.join("harness.yaml"),
            )?;
            let child = Command::new(binary)
                .args(["run", "harness.yaml", "--query", "Count the word error in this text: error warning error. Use the tool and report the count."])
                .current_dir(&root)
                .env("HOME", &root)
                .env("NO_PROXY", "127.0.0.1,localhost")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            let output =
                tokio::time::timeout(Duration::from_secs(120), child.wait_with_output()).await??;
            anyhow::ensure!(
                output.status.success(),
                "real run failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            anyhow::ensure!(
                String::from_utf8_lossy(&output.stdout).contains('2'),
                "unexpected answer: {}",
                String::from_utf8_lossy(&output.stdout)
            );

            let traces = fs::read_dir(root.join(".uzda/traces"))?.collect::<Result<Vec<_>, _>>()?;
            anyhow::ensure!(
                traces.len() == 1,
                "expected one trace, found {}",
                traces.len()
            );
            let text = fs::read_to_string(traces[0].path())?;
            let entries = parse_records(&text).map_err(|e| anyhow::anyhow!(e))?;
            anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::User(UserText::Plain(text)) if text.contains("Count the word error"))), "trace lacks the user request");
            anyhow::ensure!(
                entries
                    .iter()
                    .any(|entry| matches!(entry, Entry::Call(CallRecord::Structured { name, .. }) if name == "count_terms")),
                "trace lacks the count_terms call: {text}"
            );
            anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Result(ResultRecord::Structured { ok: true, output, .. }) if output.trim() == "2")), "trace lacks a successful count_terms result: {text}");
            anyhow::ensure!(
                entries
                    .iter()
                    .any(|entry| matches!(entry, Entry::Model(answer) if answer.contains("2"))),
                "trace lacks the final model answer: {text}"
            );
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "long real provider session; run with UZDA_E2E=1"]
        async fn real_provider_builds_and_tests_rust_project() -> anyhow::Result<()> {
            use crate::trace::{CallRecord, Entry, ResultRecord, UserText, parse_records};
            use std::{fs, path::PathBuf, process::Stdio, time::Duration};
            use tokio::process::Command;

            if std::env::var("UZDA_E2E").as_deref() != Ok("1") {
                eprintln!("skipped: set UZDA_E2E=1 to run the long real-provider session");
                return Ok(());
            }
            let binary = std::env::var_os("UZDA_E2E_BIN")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("target/release/uzda"));
            anyhow::ensure!(
                binary.is_file(),
                "release binary not found: {}",
                binary.display()
            );

            let root = std::env::temp_dir().join(format!("uzda-rust-e2e-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(root.join("schemas"))?;
            struct Cleanup(PathBuf);
            impl Drop for Cleanup {
                fn drop(&mut self) {
                    let _ = fs::remove_dir_all(&self.0);
                }
            }
            let _cleanup = Cleanup(root.clone());
            let schema = |name: &str, body: &str| -> anyhow::Result<()> {
                let lines = body.lines().collect::<Vec<_>>();
                let indent = lines
                    .iter()
                    .skip(1)
                    .filter(|line| !line.trim().is_empty())
                    .map(|line| line.len() - line.trim_start().len())
                    .min()
                    .unwrap_or(0);
                let normalized = lines
                    .iter()
                    .enumerate()
                    .map(|(index, line)| {
                        if index == 0 {
                            (*line).to_owned()
                        } else {
                            line.get(indent..).unwrap_or("").to_owned()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                fs::write(root.join("schemas").join(name), normalized)?;
                Ok(())
            };
            schema(
                "write.json",
                r#"$schema: https://json-schema.org/draft/2020-12/schema
                type: object
                additionalProperties: false
                required: [path, content]
                properties:
                  path: {type: string, enum: [Cargo.toml, src/lib.rs, src/main.rs, tests/cli.rs]}
                  content: {type: string, maxLength: 20000}
            "#,
            )?;
            schema(
                "manifest.json",
                r#"$schema: https://json-schema.org/draft/2020-12/schema
                type: object
                additionalProperties: false
                required: [manifest]
                properties:
                  manifest: {type: string, pattern: "^project/Cargo.toml$"}
            "#,
            )?;
            let helper = r#"import pathlib, sys

root = pathlib.Path('.')
command, relative = sys.argv[1], sys.argv[2]
path = (root / relative).resolve()
if not relative.startswith('project/'):
    relative = 'project/' + relative
path = (root / relative).resolve()
if root.resolve() not in path.parents and path != root.resolve():
    raise SystemExit('path escapes workspace')
if command == 'write':
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(sys.argv[3], encoding='utf-8')
    print(f'wrote {relative}')
else:
    raise SystemExit('unknown command')
"#;
            fs::write(root.join("e2e_tools.py"), helper)?;
            fs::write(
                root.join("harness.yaml"),
                r#"url: http://localhost:9931/v1
models:
  - name: default
    id: default
    params: {temperature: 0, reasoning: false}
cmds:
  - name: write_file
    run: python3 e2e_tools.py write {path} {content}
    desc: Write one project file in the workspace. Use this to create or repair Rust source.
    schema: !file schemas/write.json
    timeout: 10s
  - name: cargo_check
    run: sh -c 'cd project && cargo check'
    desc: Run cargo check for the generated project and report compiler diagnostics.
    schema: null
    timeout: 60s
  - name: cargo_test
    run: sh -c 'cd project && cargo test'
    desc: Run the generated project's tests. This is the final acceptance check.
    schema: null
    timeout: 60s
prompts:
  - name: build
    text: |
      You are operating a real Rust workspace through tools. Build a small useful Rust CLI project named rust-e2e in project/.
      The program reads one line from stdin, counts whitespace-separated words, and prints exactly `words: N`.
      Implement count_words(text: &str) -> usize as `text.split_whitespace().count()`. No third-party crates.
      Files to create with write_file, passing path and content, one call per file:
      - project/Cargo.toml with [package] name = "rust-e2e", edition = "2021", and both a lib and a bin.
      - project/src/lib.rs: pub fn count_words(text: &str) -> usize { text.split_whitespace().count() }
      - project/src/main.rs: read stdin with std::io::read_to_string(std::io::stdin()).unwrap_or_default(), call count_words, print "words: {n}".
      - project/tests/cli.rs: #[test] fn test_count_words() that asserts count_words("hello there world") == 3.
      Then run cargo_check. If it reports an error, read the diagnostics and repair files with write_file.
      When cargo_check succeeds, run cargo_test and repair any failing test. cargo_test must exit 0.
      Do not claim success from your own reasoning; rely on the cargo_test result. Keep it minimal and dependency-free.
stages:
  - name: build
    desc: Build and verify a Rust CLI in the workspace.
    model: default
    prompt: [build]
    calls: [write_file, cargo_check, cargo_test]
    history: {percent: 30}
    finish: true
budget: {turns: 30, time: 300}
"#,
            )?;
            let query = "Create and verify the Rust CLI now. Use all required tools and keep iterating on failures.";
            let child = Command::new(binary)
                .args(["run", "harness.yaml", "--query", query])
                .current_dir(&root)
                .env("HOME", &root)
                .env("NO_PROXY", "127.0.0.1,localhost")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            let output =
                tokio::time::timeout(Duration::from_secs(360), child.wait_with_output()).await??;
            anyhow::ensure!(
                output.status.success(),
                "long run failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let project = root.join("project");
            anyhow::ensure!(
                project.join("Cargo.toml").is_file(),
                "Cargo.toml was not created"
            );
            anyhow::ensure!(
                project.join("src/lib.rs").is_file(),
                "lib.rs was not created"
            );
            anyhow::ensure!(
                project.join("src/main.rs").is_file(),
                "main.rs was not created"
            );
            anyhow::ensure!(
                project.join("tests/cli.rs").is_file(),
                "integration test was not created"
            );
            let check = Command::new("cargo")
                .args(["test", "--manifest-path", "project/Cargo.toml"])
                .current_dir(&root)
                .output()
                .await?;
            anyhow::ensure!(
                check.status.success(),
                "generated project fails independently: {}",
                String::from_utf8_lossy(&check.stderr)
            );
            let run = Command::new("cargo")
                .args(["run", "--quiet", "--manifest-path", "project/Cargo.toml"])
                .current_dir(&root)
                .env("UZDA_E2E_INPUT", "hello world")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?;
            let mut run = run;
            if let Some(mut stdin) = run.stdin.take() {
                use tokio::io::AsyncWriteExt;
                stdin.write_all(b"hello world\\n").await?;
            }
            let run = run.wait_with_output().await?;
            anyhow::ensure!(
                run.status.success() && String::from_utf8_lossy(&run.stdout).trim() == "words: 2",
                "generated binary produced unexpected output: {}\\nstderr: {}",
                String::from_utf8_lossy(&run.stdout),
                String::from_utf8_lossy(&run.stderr)
            );

            let traces = fs::read_dir(root.join(".uzda/traces"))?.collect::<Result<Vec<_>, _>>()?;
            anyhow::ensure!(
                traces.len() == 1,
                "expected one long-session trace, found {}",
                traces.len()
            );
            let text = fs::read_to_string(traces[0].path())?;
            let entries = parse_records(&text).map_err(|e| anyhow::anyhow!(e))?;
            let calls = entries
                .iter()
                .filter_map(|entry| match entry {
                    Entry::Call(CallRecord::Structured { name, .. }) => Some(name.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            anyhow::ensure!(
                calls.contains(&"write_file"),
                "long session never wrote a file: {text}"
            );
            anyhow::ensure!(
                calls.contains(&"cargo_check"),
                "long session never ran cargo check: {text}"
            );
            anyhow::ensure!(
                calls.contains(&"cargo_test"),
                "long session never ran cargo test: {text}"
            );
            anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Result(ResultRecord::Structured { name, ok: true, output, .. }) if name == "cargo_test" && output.contains("test result: ok"))), "trace lacks successful cargo_test output: {text}");
            anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::Model(answer) if answer.to_ascii_lowercase().contains("cargo_test") || answer.to_ascii_lowercase().contains("created"))), "trace lacks a final model summary: {text}");
            anyhow::ensure!(entries.iter().any(|entry| matches!(entry, Entry::User(UserText::Plain(text)) if text.contains("Create and verify the Rust CLI"))), "trace lacks the initial request");
            Ok(())
        }

        #[test]
        #[ignore = "manual release benchmark"]
        fn benchmark_terminal_renderer() {
            let started = Instant::now();
            let mut renderer = ToolRenderer::default();
            let mut sink = std::io::sink();
            for id in 0..10_000 {
                renderer
                    .event(
                        crate::exec::LiveEvent::Start {
                            id,
                            name: "run".into(),
                            argv: vec!["printf".into(), "hello world".into()],
                            parallel: true,
                        },
                        &mut sink,
                    )
                    .unwrap();
                renderer
                    .event(
                        crate::exec::LiveEvent::Bytes {
                            id,
                            stream: 0,
                            bytes: b"hello\n".to_vec(),
                        },
                        &mut sink,
                    )
                    .unwrap();
                renderer
                    .event(
                        crate::exec::LiveEvent::End {
                            id,
                            status: "exit 0".into(),
                            elapsed: std::time::Duration::from_millis(1),
                        },
                        &mut sink,
                    )
                    .unwrap();
            }
            eprintln!("terminal_renderer: 10000 calls in {:?}", started.elapsed());
        }
    }
}

pub fn run_cli_entry() -> Result<(), Box<dyn std::error::Error>> {
    match cli::parse() {
        Ok(cli::Command::Help) => {
            write_stdout(cli::help().as_bytes())?;
            Ok(())
        }
        Ok(cli::Command::Serve(path)) => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(serve(path)),
        Ok(cli::Command::Validate(path)) => {
            match manifest(path).and_then(|path| {
                harness::compile(&path)
                    .map_err(|e| -> Box<dyn std::error::Error> { format!("{e:#}").into() })?;
                Ok(path)
            }) {
                Ok(path) => write_stdout(format!("{}: valid\n", path.display()).as_bytes())?,
                Err(e) => exit_with_error(2, &e.to_string()),
            }
            Ok(())
        }
        Ok(cli::Command::Run {
            manifest,
            query,
            json,
            verbose,
            quiet,
        }) => local_runtime()?.block_on(run_cli(manifest, query, json, verbose, quiet)),
        Ok(cli::Command::Chat {
            manifest,
            resume,
            initial,
            no_color,
            text,
        }) => local_runtime()?.block_on(chat_cli(manifest, resume, initial, no_color, text)),

        Err(e) => exit_with_error(2, &e),
    }
}

fn local_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

fn exit_with_error(code: i32, message: &str) -> ! {
    use std::io::Write;
    let _ = writeln!(std::io::stderr().lock(), "{message}");
    std::process::exit(code)
}

fn write_output(mut out: impl std::io::Write, bytes: &[u8]) -> std::io::Result<()> {
    match out.write_all(bytes).and_then(|()| out.flush()) {
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        result => result,
    }
}

fn write_stdout(bytes: &[u8]) -> std::io::Result<()> {
    write_output(std::io::stdout().lock(), bytes)
}

pub fn validate_manifest(path: &std::path::Path) -> anyhow::Result<()> {
    harness::compile(path).map(|_| ())
}

fn manifest(
    path: Option<std::path::PathBuf>,
) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    let path = match path {
        Some(path) => path,
        None => ["uzda.yaml", "Uzda.yaml", "harness.yaml"]
            .iter()
            .map(std::path::PathBuf::from)
            .find(|p| p.is_file())
            .ok_or("manifest not found in current directory")?,
    };
    Ok(std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?)
}

fn make_rig() -> Result<session::Rig, Box<dyn std::error::Error>> {
    use std::sync::{Arc, Mutex};
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_root_certificates(rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    })
    .with_no_client_auth();
    Ok(session::Rig {
        http: reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .connect_timeout(budget::CONNECT_TIMEOUT)
            .build()?,
        model_gate: Arc::new(tokio::sync::Semaphore::new(budget::MODEL_SLOTS)),
        tool_gate: Arc::new(tokio::sync::Semaphore::new(budget::TOOL_SLOTS)),
        live: Arc::new(Mutex::new(std::collections::HashMap::new())),
    })
}

fn pretty_model_error(message: &str) -> String {
    let detail = message.strip_prefix("model error: ").unwrap_or(message);
    let detail = detail.strip_prefix("partial response: ").unwrap_or(detail);
    if let Some(raw) = detail.strip_prefix("model stream: ")
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(raw)
    {
        let error = value.get("error").unwrap_or(&value);
        let text = error.get("message").and_then(serde_json::Value::as_str);
        let code = error.get("code").and_then(serde_json::Value::as_str);
        if let Some(text) = text {
            return match code {
                Some(code) => format!("Model error ({code}): {text}"),
                None => format!("Model error: {text}"),
            };
        }
    }
    if detail == "timeout" || detail == "partial response: timeout" {
        return "Model error: request timed out".into();
    }
    if let Some(detail) = detail.strip_prefix("model connection: ") {
        return format!("Model connection error: {detail}");
    }
    format!("Model error: {detail}")
}

pub mod engine {
    use anyhow::{Context, Result};
    use std::path::Path;
    use std::sync::Arc;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Status {
        Ok,
        Failed,
    }

    pub struct Run {
        pub trace_id: String,
        pub trace: crate::trace::Trace,
        pub status: Status,
        pub answer: Option<String>,
        pub turns: u64,
        pub message: String,
    }

    pub async fn run(manifest: &Path, query: impl Into<String>) -> Result<Run> {
        let harness = Arc::new(crate::harness::compile(manifest).context("compile harness")?);
        let trace = crate::trace::Trace::create()
            .await
            .map_err(|e| anyhow::anyhow!("create trace: {e:?}"))?;
        let trace_id = trace.id.clone();
        let rig = crate::make_rig().map_err(|e| anyhow::anyhow!("create rig: {e}"))?;
        let session = crate::session::Session::new(rig, harness, trace, query.into(), None)
            .map_err(|e| anyhow::anyhow!("create session: {e:?}"))?;
        let (result, trace) = session.run_with_trace().await;
        let status = if matches!(
            result.end,
            crate::session::End::Answer | crate::session::End::Finish
        ) {
            Status::Ok
        } else {
            Status::Failed
        };
        Ok(Run {
            trace_id,
            trace,
            status,
            answer: result.answer,
            turns: result.turns,
            message: result.message,
        })
    }
}

async fn chat_cli(
    manifest_path: Option<std::path::PathBuf>,
    resume: Option<trace::TraceId>,
    initial: Option<String>,
    no_color: bool,
    text: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::IsTerminal;
    if !std::io::stdin().is_terminal()
        || !std::io::stderr().is_terminal()
        || (text && !std::io::stdout().is_terminal())
    {
        exit_with_error(2, "chat requires a terminal; use run for piped input");
    }
    let path = manifest(manifest_path).unwrap_or_else(|e| exit_with_error(2, &e.to_string()));
    let harness = std::sync::Arc::new(
        harness::compile(&path).unwrap_or_else(|e| exit_with_error(2, &format!("{e:#}"))),
    );
    let color = cli::use_color(no_color);
    #[cfg(unix)]
    {
        let trace = match resume {
            Some(id) => Some(
                trace::Trace::open(id.0)
                    .await
                    .map_err(|e| anyhow::anyhow!("trace: {e:?}"))?,
            ),
            None => None,
        };
        let code = cli::chat::run(make_rig()?, harness, trace, initial, color, text).await?;
        if code != 0 {
            std::process::exit(code);
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (harness, resume, initial, color, text);
        Err("chat requires a Unix terminal".into())
    }
}

async fn run_cli(
    manifest_path: Option<std::path::PathBuf>,
    words: Vec<String>,
    json: bool,
    verbose: bool,
    quiet: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::{IsTerminal, Read};
    let path = manifest(manifest_path).unwrap_or_else(|e| exit_with_error(2, &e.to_string()));
    let stdin_tty = std::io::stdin().is_terminal();
    let mut query = words.join(" ");
    if query == "-" || (query.is_empty() && !stdin_tty) {
        let mut input = Vec::new();
        std::io::stdin()
            .lock()
            .take((budget::MAX_QUERY + 1) as u64)
            .read_to_end(&mut input)?;
        if input.len() > budget::MAX_QUERY {
            exit_with_error(2, "query is too large");
        }
        query =
            String::from_utf8(input).unwrap_or_else(|_| exit_with_error(2, "query is not UTF-8"));
    }
    if query.trim().is_empty() || query.len() > budget::MAX_QUERY {
        exit_with_error(2, "query is empty or too large");
    }
    let harness = std::sync::Arc::new(
        harness::compile(&path).unwrap_or_else(|e| exit_with_error(2, &format!("{e:#}"))),
    );
    let trace = trace::Trace::create()
        .await
        .map_err(|e| format!("trace: {e:?}"))?;
    let id = trace.id.clone();
    let session = session::Session::new(make_rig()?, harness, trace, query, None)
        .map_err(|e| format!("session: {e:?}"))?;
    let stop = session
        .stop_handle()
        .ok_or_else(|| "run is not registered".to_string())?;
    let text = (!json).then(session::TextStream::default);
    let turn = cli::terminal_turn(session, verbose, quiet, text);
    #[cfg(unix)]
    let (result, signal_code) = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::pin!(turn);
        tokio::select! {
            result = &mut turn => (result?.0, None),
            _ = interrupt.recv() => {
                stop.cancel();
                (turn.await?.0, Some(130))
            }
            _ = terminate.recv() => {
                stop.cancel();
                (turn.await?.0, Some(143))
            }
        }
    };
    #[cfg(not(unix))]
    let (result, signal_code) = (turn.await?.0, None);
    result.text_output?;
    use session::End;
    let code = signal_code.unwrap_or(match result.end {
        End::Answer | End::Finish => 0,
        End::ModelDown | End::TraceError => 1,
        End::Stopped => 130,
        _ => 3,
    });
    if json {
        write_stdout(
            format!(
                "{}\n",
                serde_json::json!({
                    "ok": code == 0, "trace_id": id, "reason": result.end.tag(),
                    "turns": result.turns, "steps": result.turns, "answer": result.answer,
                    "message": result.message, "tokens": serde_json::Value::Null
                })
            )
            .as_bytes(),
        )?;
    }
    if code != 0 {
        exit_with_error(code, &result.message);
    }
    Ok(())
}

async fn serve(path: std::path::PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        Router, middleware,
        routing::{get, post},
    };
    let path = std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let harness = std::sync::Arc::new(harness::compile(&path)?);
    let app = api::App::build(&path, harness)?;
    let router = Router::new()
        .route("/", get(api::ui))
        .route("/sedlo.html", get(api::sedlo))
        .route("/assets/mathjax-3.2.2/{*path}", get(api::mathjax))
        .route("/health", get(|| async { "ok" }))
        .route("/sessions", get(api::sessions))
        .route("/traces", get(api::traces))
        .route("/trace/{id}", get(api::trace_view))
        .route("/dump/{id}", get(api::dump))
        .route("/events/{id}", get(api::events))
        .route("/run", post(api::run))
        .route("/run/{id}", post(api::resume))
        .route("/say", post(api::say))
        .route("/stop/{id}", post(api::stop))
        .layer(middleware::from_fn_with_state(app.clone(), api::guard))
        .with_state(app.clone());
    let addr = std::env::var("UZDA_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    println!("uzda -> {addr}");
    let shutdown = app.clone();
    axum::serve(listener, router).with_graceful_shutdown(async move {
        #[cfg(unix)] let signal = tokio::select! { result = tokio::signal::ctrl_c() => result, _ = term.recv() => Ok(()) };
        #[cfg(not(unix))] let signal = tokio::signal::ctrl_c().await;
        if let Err(e) = signal { eprintln!("shutdown signal: {e}"); }
        shutdown.request_shutdown();
    }).await?;
    app.wait_for_sessions().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::argv;
    use crate::trace::{Entry, UserText};

    #[test]
    fn closed_output_pipe_is_not_an_error() {
        struct Closed;
        impl std::io::Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert!(super::write_output(Closed, b"answer\n").is_ok());
    }

    fn round_trip(entries: &[Entry]) {
        let doc: String = entries.iter().map(|e| format!("{}\n", e.yaml())).collect();
        let back = crate::trace::parse_records(&doc).expect("emitted trace must parse");
        assert_eq!(back.len(), entries.len());
        for (a, b) in entries.iter().zip(&back) {
            assert_eq!(a.text(), b.text());
        }
    }

    #[test]
    fn trace_survives_hostile_text() {
        let nasty = [
            "", "123", "yes", "12:30", "http://x", "=", "-l", "a\n\n", "a\nb\n", "a\n\x00b",
            "\u{7f}", "\u{2028}", " lead", "trail ", "a #b", "a: b",
        ];
        let entries: Vec<Entry> = nasty
            .iter()
            .map(|s| Entry::Result(crate::trace::ResultRecord::Legacy(s.to_string())))
            .collect();
        round_trip(&entries);
    }

    #[test]
    fn hitch_entries_round_trip() {
        round_trip(&[Entry::User(UserText::From {
            from: "ops".to_string(),
            text: "check\nthe config".to_string(),
        })]);
    }

    #[test]
    fn argv_matches_shell_quoting() {
        let cases: &[(&str, &[&str])] = &[
            ("", &[]),
            ("-r -n", &["-r", "-n"]),
            ("\"my file.txt\"", &["my file.txt"]),
            ("'a b' c", &["a b", "c"]),
            ("a\"\"b", &["ab"]),
            ("\"\"", &[""]),
            ("x\\ y", &["x y"]),
            ("\"a\\\"b\"", &["a\"b"]),
        ];
        for (line, want) in cases {
            let got = argv::split_args(line).expect("well-formed line");
            assert_eq!(got, *want, "line: {line:?}");
        }
        for bad in ["'open", "\"open", "trailing\\"] {
            assert!(argv::split_args(bad).is_err(), "must reject {bad:?}");
        }
    }

    #[tokio::test]
    async fn resume_ignores_attempted_transfers() {
        use crate::harness::{Harness, History, Stage};
        use crate::trace::Trace;
        use std::collections::HashMap;
        let stage = || Stage {
            system: String::new(),
            schemas: Vec::new(),
            tools: HashMap::new(),
            skills: HashMap::new(),
            next: Vec::new(),
            history: History::default(),
            model: None,
            params: Default::default(),
        };
        let harness = Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            budget: Default::default(),
            start: "plan".into(),
            stages: HashMap::from([("plan".into(), stage()), ("execute".into(), stage())]),
        };
        let file = tokio::fs::File::open("Cargo.toml")
            .await
            .expect("open fixture");
        let mut trace = Trace {
            id: String::new(),
            file,
            entries: vec![Entry::Call(crate::trace::CallRecord::Legacy(
                "transfer_to_execute()".into(),
            ))],
            len: 0,
            broken: false,
            open_scalar: false,
        };
        assert_eq!(
            crate::trace::stage(&trace.entries, &harness.start, |name| harness
                .stages
                .contains_key(name)),
            "plan"
        );
        trace.entries.push(Entry::Stage("execute".into()));
        assert_eq!(
            crate::trace::stage(&trace.entries, &harness.start, |name| harness
                .stages
                .contains_key(name)),
            "execute"
        );
        round_trip(&trace.entries);
    }

    #[tokio::test]
    async fn skills_require_empty_arguments_and_valid_instruction() {
        use crate::exec::{self, Call};
        use crate::harness::{Harness, History, Stage};
        use std::{collections::HashMap, sync::Arc};
        let stage = Stage {
            system: String::new(),
            schemas: Vec::new(),
            tools: HashMap::new(),
            skills: HashMap::from([("review".into(), "examples/chat/harness.yaml".into())]),
            next: Vec::new(),
            history: History::default(),
            model: None,
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            budget: Default::default(),
            start: "default".into(),
            stages: HashMap::from([("default".into(), stage)]),
        });
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let call = Call {
            name: "review".into(),
            args: serde_json::Map::new(),
            trace_args: serde_json::json!({}),
            err: None,
        };
        let result =
            exec::execute(gate.clone(), harness.clone(), "default".into(), call, None).await;
        assert!(result.ok);
        assert_eq!(result.text, "skill activated: review");
        let call = Call {
            name: "review".into(),
            args: serde_json::Map::from_iter([("extra".into(), serde_json::json!(1))]),
            trace_args: serde_json::json!({"extra": 1}),
            err: None,
        };
        let result = exec::execute(gate, harness, "default".into(), call, None).await;
        assert!(!result.ok);
    }

    #[test]
    fn non_scalar_args_are_never_a_silent_noop() {
        let mut args = serde_json::Map::new();
        args.insert("args".to_string(), serde_json::json!(["-l"]));
        assert!(argv::args_line(&args).is_err());
        let empty = serde_json::Map::new();
        assert_eq!(argv::args_line(&empty).unwrap(), "");
    }
}
