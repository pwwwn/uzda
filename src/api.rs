use crate::budget::{CONNECT_TIMEOUT, LISTING_TTL, MAX_QUERY, MODEL_SLOTS, TRACES};
use crate::fail::{self, Error};
use crate::harness::{self, Harness};
use crate::session::{Channel, Frame, Inbox, Rig, Session};
use crate::trace::{self, Trace, TraceId};
use async_stream::stream;
use axum::{
    Json,
    body::Body,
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
use tokio_stream::{Stream, StreamExt};

pub struct Listing {
    at: Instant,
    body: Value,
}

pub struct Core {
    rig: Rig,
    starting: Mutex<std::collections::HashSet<String>>,
    pub shutdown: watch::Sender<bool>,
    pub default: Option<String>,
    pub root: PathBuf,
    pub token: Option<String>,
    pub origin: Option<String>,
    registry: HashMap<String, PathBuf>,
    strict_registry: bool,
    pub harnesses: Mutex<HashMap<String, Arc<Harness>>>,
    pub listing: Mutex<Option<Listing>>,
}

#[derive(Clone)]
pub struct App(Arc<Core>);

impl App {
    pub fn build(path: &std::path::Path, harness: Arc<Harness>) -> anyhow::Result<Self> {
        let path = std::fs::canonicalize(path)?;
        let name = path
            .file_stem()
            .and_then(std::ffi::OsStr::to_str)
            .ok_or_else(|| anyhow::anyhow!("harness manifest needs a UTF-8 file name"))?
            .to_owned();
        Self::build_registered(
            harness.dir.clone(),
            Some(name.clone()),
            vec![(name, path, harness)],
            false,
        )
    }

    pub fn build_router(root: &std::path::Path) -> anyhow::Result<Self> {
        Self::build_router_mode(root, false)
    }

    pub fn build_mcp_router(root: &std::path::Path) -> anyhow::Result<Self> {
        Self::build_router_mode(root, true)
    }

    fn build_router_mode(
        root: &std::path::Path,
        allow_missing_provider: bool,
    ) -> anyhow::Result<Self> {
        let root = std::fs::canonicalize(root)?;
        anyhow::ensure!(root.is_dir(), "harness router root must be a directory");
        let mut paths = std::fs::read_dir(&root)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension()
                    .and_then(std::ffi::OsStr::to_str)
                    .is_some_and(|extension| matches!(extension, "yaml" | "yml"))
            })
            .collect::<Vec<_>>();
        paths.sort();
        anyhow::ensure!(
            !paths.is_empty(),
            "no YAML harness manifests in {}",
            root.display()
        );
        let mut registered = Vec::with_capacity(paths.len());
        let mut names = std::collections::HashSet::new();
        for path in paths {
            let path = std::fs::canonicalize(path)?;
            anyhow::ensure!(
                path.starts_with(&root),
                "harness manifest symlink escapes router root"
            );
            let name = path
                .file_stem()
                .and_then(std::ffi::OsStr::to_str)
                .ok_or_else(|| anyhow::anyhow!("harness manifest needs a UTF-8 file name"))?
                .to_owned();
            anyhow::ensure!(names.insert(name.clone()), "duplicate harness name: {name}");
            let harness = Arc::new(if allow_missing_provider {
                harness::compile_for_mcp(&path)?
            } else {
                harness::compile(&path)?
            });
            registered.push((name, path, harness));
        }
        Self::build_registered(root, None, registered, true)
    }

    #[allow(deprecated)]
    fn build_registered(
        root: PathBuf,
        default: Option<String>,
        registered: Vec<(String, PathBuf, Arc<Harness>)>,
        strict_registry: bool,
    ) -> anyhow::Result<Self> {
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(rustls::RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        })
        .with_no_client_auth();
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls.clone())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()?;
        let req_http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut registry = HashMap::new();
        let mut cache = HashMap::new();
        for (name, path, harness) in registered {
            let key = path.display().to_string();
            anyhow::ensure!(
                registry.insert(name.clone(), path).is_none(),
                "duplicate harness name: {name}"
            );
            cache.insert(key, harness);
        }
        if let Some(default) = &default {
            anyhow::ensure!(
                registry.contains_key(default),
                "default harness is not registered"
            );
        }
        Ok(Self(Arc::new(Core {
            rig: Rig {
                http,
                req_http,
                model_gate: Arc::new(Semaphore::new(MODEL_SLOTS)),
                tool_gate: Arc::new(Semaphore::new(crate::budget::TOOL_SLOTS)),
                live: Arc::new(Mutex::new(HashMap::new())),
            },
            starting: Mutex::new(std::collections::HashSet::new()),
            shutdown: watch::channel(false).0,
            default,
            root,
            token: std::env::var("UZDA_TOKEN").ok().filter(|s| !s.is_empty()),
            origin: std::env::var("UZDA_CORS_ORIGIN")
                .ok()
                .filter(|s| !s.is_empty()),
            registry,
            strict_registry,
            harnesses: Mutex::new(cache),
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

    fn manifest_path(&self, name: Option<&str>) -> Result<PathBuf, String> {
        let selected = name
            .or(self.default.as_deref())
            .ok_or_else(|| "harness is required; use GET /harnesses".to_string())?;
        if let Some(path) = self.registry.get(selected) {
            return Ok(path.clone());
        }
        if self.strict_registry {
            return Err(format!("unknown harness {selected:?}; use GET /harnesses"));
        }
        let path = std::fs::canonicalize(selected).map_err(|e| format!("{selected}: {e}"))?;
        if !path.starts_with(&self.root) {
            return Err("harness must live inside the manifest directory".to_string());
        }
        Ok(path)
    }

    fn harness_for_trace(&self, path: &str) -> Result<PathBuf, String> {
        let path = PathBuf::from(path);
        if !path.is_absolute() || !path.starts_with(&self.root) {
            return Err("trace harness is outside this router root".to_string());
        }
        if self.registry.values().any(|registered| registered == &path) {
            return Ok(path);
        }
        if !self.strict_registry && path.starts_with(&self.root) {
            return Ok(path);
        }
        Err("trace harness is no longer registered".to_string())
    }

    async fn harness(&self, name: Option<&str>) -> Result<Arc<Harness>, String> {
        let selected = name
            .or(self.default.as_deref())
            .ok_or_else(|| "harness is required; use GET /harnesses".to_string())?;
        let path = if let Some(path) = self.registry.get(selected) {
            path.clone()
        } else {
            let path = std::fs::canonicalize(selected).map_err(|e| format!("{selected}: {e}"))?;
            if self.strict_registry && !self.registry.values().any(|registered| registered == &path)
            {
                return Err("harness must be registered by this router".to_string());
            }
            if !path.starts_with(&self.root) {
                return Err("harness must live inside the manifest directory".to_string());
            }
            path
        };
        let key = path.display().to_string();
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

    async fn execution_harness(&self, name: Option<&str>) -> Result<Arc<Harness>, String> {
        let path = self.manifest_path(name)?;
        let key = path.display().to_string();
        let harness = tokio::task::spawn_blocking(move || {
            harness::compile_for_mcp(std::path::Path::new(&key))
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("{error:#}"))?;
        Ok(Arc::new(harness))
    }

    async fn full_mcp_harness(
        &self,
        name: Option<&str>,
        stage: &str,
    ) -> Result<Arc<Harness>, String> {
        let path = self.manifest_path(name)?;
        let key = path.display().to_string();
        let stage = stage.to_owned();
        let harness = tokio::task::spawn_blocking(move || {
            harness::compile_for_mcp_stage(std::path::Path::new(&key), &stage)
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("{error:#}"))?;
        Ok(Arc::new(harness))
    }

    fn harness_names(&self) -> Vec<String> {
        let mut names = self.registry.keys().cloned().collect::<Vec<_>>();
        names.sort();
        names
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
        let trace = Trace::open(id.clone()).await?;
        let stored = trace.entries.iter().find_map(|entry| match entry {
            trace::Entry::Meta { harness_file, .. } => Some(harness_file.clone()),
            _ => None,
        });
        let path = if let Some(stored) = stored.as_deref() {
            let stored_path = app.harness_for_trace(stored).map_err(Error::BadRequest)?;
            if let Some(requested) = req.harness.as_deref() {
                let requested_path = app
                    .manifest_path(Some(requested))
                    .map_err(Error::BadRequest)?;
                if requested_path != stored_path {
                    return Err(Error::BadRequest(
                        "resume harness must match the trace harness".into(),
                    ));
                }
            }
            Some(stored_path.display().to_string())
        } else {
            req.harness.clone()
        };
        let harness = app
            .harness(path.as_deref())
            .await
            .map_err(Error::BadRequest)?;
        (harness, trace)
    } else {
        let harness = app
            .harness(req.harness.as_deref())
            .await
            .map_err(Error::BadRequest)?;
        let mut trace = Trace::create().await?;
        let path = app
            .manifest_path(req.harness.as_deref())
            .map_err(Error::BadRequest)?;
        trace
            .push(trace::Entry::Meta {
                harness_file: path.display().to_string(),
                schema_version: 2,
            })
            .await?;
        (harness, trace)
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

pub async fn say(State(app): State<App>, Json(req): Json<SayReq>) -> fail::Result<&'static str> {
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

pub async fn harnesses(State(app): State<App>) -> Json<Value> {
    Json(json!({"harnesses": app.harness_names(), "default": app.default}))
}

const MAX_PROXY_BODY: usize = 4 * 1024 * 1024;

fn trace_meta(path: &std::path::Path) -> trace::Entry {
    trace::Entry::Meta {
        harness_file: path.display().to_string(),
        schema_version: 2,
    }
}

fn sanitize_proxy_value(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|key, _| {
                let key = key.to_ascii_lowercase();
                let normalized = key
                    .chars()
                    .filter(char::is_ascii_alphanumeric)
                    .collect::<String>();
                ![
                    "apikey",
                    "authorization",
                    "token",
                    "secret",
                    "password",
                    "credential",
                ]
                .iter()
                .any(|sensitive| normalized.contains(sensitive))
            });
            for value in fields.values_mut() {
                sanitize_proxy_value(value);
            }
        }
        Value::Array(values) => values.iter_mut().for_each(sanitize_proxy_value),
        _ => {}
    }
}

pub fn mcp_router(app: App) -> axum::Router {
    use axum::routing::post;
    axum::Router::new()
        .route("/mcp", post(mcp))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_PROXY_BODY))
        .layer(axum::middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app)
}

#[derive(Clone)]
struct McpSseState {
    app: App,
    sessions: Arc<Mutex<HashMap<String, tokio::sync::mpsc::Sender<Value>>>>,
}

pub fn mcp_sse_router(app: App) -> axum::Router {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/sse", get(mcp_sse))
        .route("/message", post(mcp_sse_message))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_PROXY_BODY))
        .layer(axum::middleware::from_fn_with_state(app.clone(), guard))
        .with_state(McpSseState {
            app,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        })
}

pub fn mcp_streamable_http_router(app: App) -> axum::Router {
    use axum::routing::post;
    axum::Router::new()
        .route("/mcp", post(mcp_streamable_post))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_PROXY_BODY))
        .layer(axum::middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app)
}

fn empty_rpc_params() -> Value {
    json!({})
}

#[derive(Deserialize)]
struct McpRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default = "empty_rpc_params")]
    params: Value,
}

async fn mcp(
    State(app): State<App>,
    headers: HeaderMap,
    Json(request): Json<McpRequest>,
) -> Response {
    dispatch_mcp(&app, &headers, request).await
}

async fn mcp_streamable_post(State(app): State<App>, request: Request) -> Response {
    let mut response = mcp_streamable_post_inner(State(app), request).await;
    response.headers_mut().insert(
        "mcp-protocol-version",
        HeaderValue::from_static(MCP_CURRENT_VERSION),
    );
    response
}

async fn mcp_streamable_post_inner(State(app): State<App>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    if !streamable_origin_allowed(&app, &headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !accepts_streamable_http(&headers) {
        return StatusCode::NOT_ACCEPTABLE.into_response();
    }
    if !is_json_content_type(&headers) {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            None,
            -32600,
            "Content-Type must be application/json",
            None,
        );
    }
    let body = match axum::body::to_bytes(body, MAX_PROXY_BODY).await {
        Ok(body) => body,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    let value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return streamable_error(
                StatusCode::BAD_REQUEST,
                None,
                -32700,
                &format!("parse error: {error}"),
                None,
            );
        }
    };
    let Some(object) = value.as_object() else {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            None,
            -32600,
            "request body must be one JSON-RPC object",
            None,
        );
    };
    let id = object.get("id").cloned();
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !object.get("method").is_some_and(Value::is_string)
        || id.as_ref().is_some_and(|id| {
            id.is_null() || !(id.is_string() || id.as_i64().is_some() || id.as_u64().is_some())
        })
    {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32600,
            "invalid JSON-RPC request",
            None,
        );
    }
    let method = object.get("method").and_then(Value::as_str).unwrap();
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    if !params.is_object() {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32602,
            "params must be an object",
            None,
        );
    }
    let is_notification = id.is_none();
    let Some(meta) = params.get("_meta").and_then(Value::as_object) else {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32602,
            "params._meta is required",
            None,
        );
    };
    let Some(version) = meta
        .get("io.modelcontextprotocol/protocolVersion")
        .and_then(Value::as_str)
    else {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32602,
            "protocolVersion metadata is required",
            None,
        );
    };
    let Some(protocol_header) = headers
        .get("mcp-protocol-version")
        .and_then(|value| value.to_str().ok())
    else {
        return streamable_header_error(
            rpc_error_id(id.clone()),
            "MCP-Protocol-Version is required",
        );
    };
    if protocol_header != version {
        return streamable_header_error(
            rpc_error_id(id.clone()),
            "MCP-Protocol-Version does not match request metadata",
        );
    }
    if version != MCP_CURRENT_VERSION {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32022,
            "Unsupported protocol version",
            Some(json!({"supported":[MCP_CURRENT_VERSION],"requested":version})),
        );
    }
    if !meta
        .get("io.modelcontextprotocol/clientCapabilities")
        .is_some_and(Value::is_object)
        || meta
            .get("io.modelcontextprotocol/clientInfo")
            .is_some_and(|info| {
                !info.is_object()
                    || !info.get("name").is_some_and(Value::is_string)
                    || !info.get("version").is_some_and(Value::is_string)
            })
    {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            rpc_error_id(id.clone()),
            -32602,
            "clientCapabilities must be an object and clientInfo, when present, must contain string name and version",
            None,
        );
    }
    if let Some(method_header) = headers
        .get("mcp-method")
        .and_then(|value| value.to_str().ok())
    {
        if method_header != method {
            return streamable_header_error(
                rpc_error_id(id.clone()),
                "Mcp-Method does not match request body",
            );
        }
    } else if !is_notification {
        return streamable_header_error(rpc_error_id(id.clone()), "Mcp-Method is required");
    }
    if is_notification {
        return StatusCode::ACCEPTED.into_response();
    }
    if method == "tools/call" {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return streamable_error(
                StatusCode::BAD_REQUEST,
                rpc_error_id(id.clone()),
                -32602,
                "tools/call requires name",
                None,
            );
        };
        let Some(name_header) = headers
            .get("mcp-name")
            .and_then(|value| value.to_str().ok())
        else {
            return streamable_header_error(
                rpc_error_id(id.clone()),
                "Mcp-Name is required for tools/call",
            );
        };
        if decode_mcp_header_value(name_header).as_deref() != Some(name) {
            return streamable_header_error(
                rpc_error_id(id.clone()),
                "Mcp-Name does not match request body",
            );
        }
    }
    let request = McpRequest {
        jsonrpc: "2.0".to_owned(),
        id,
        method: method.to_owned(),
        params,
    };
    if method == "tools/call" {
        let app = app.clone();
        let response_id = request.id.clone();
        let stream = stream! {
            let response = streamable_dispatch(&app, request).await;
            let bytes = match axum::body::to_bytes(response.into_body(), MAX_PROXY_BODY).await {
                Ok(bytes) => bytes,
                Err(_) => rpc_internal_error(response_id, "response body unavailable"),
            };
            let message = String::from_utf8_lossy(&bytes);
            yield Ok::<_, Infallible>(SseEvent::default().event("message").data(&*message));
        };
        let mut response = Sse::new(stream)
            .keep_alive(KeepAlive::default())
            .into_response();
        response.headers_mut().insert(
            "mcp-protocol-version",
            HeaderValue::from_static(MCP_CURRENT_VERSION),
        );
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache"),
        );
        response
            .headers_mut()
            .insert("x-accel-buffering", HeaderValue::from_static("no"));
        return response;
    }

    let mut response = streamable_dispatch(&app, request).await;
    response.headers_mut().insert(
        "mcp-protocol-version",
        HeaderValue::from_static(MCP_CURRENT_VERSION),
    );
    response
}

const MCP_CURRENT_VERSION: &str = "2026-07-28";
const MCP_TOOLS_PAGE_SIZE: usize = 100;

fn tools_page_start(cursor: Option<&str>, len: usize) -> Option<usize> {
    match cursor {
        None => Some(0),
        Some(cursor) => cursor
            .strip_prefix("uzda-tools-")
            .and_then(|offset| offset.parse::<usize>().ok())
            .filter(|offset| *offset <= len),
    }
}

fn streamable_error(
    status: StatusCode,
    id: Option<Value>,
    code: i32,
    message: &str,
    data: Option<Value>,
) -> Response {
    let mut error = serde_json::Map::from_iter([
        ("code".to_owned(), json!(code)),
        ("message".to_owned(), json!(message)),
    ]);
    if let Some(data) = data {
        error.insert("data".to_owned(), data);
    }
    let mut response = serde_json::Map::from_iter([
        ("jsonrpc".to_owned(), json!("2.0")),
        ("error".to_owned(), Value::Object(error)),
    ]);
    if let Some(id) = id {
        response.insert("id".to_owned(), id);
    }
    (status, Json(Value::Object(response))).into_response()
}

fn rpc_error_id(id: Option<Value>) -> Option<Value> {
    id.filter(|id| {
        !id.is_null() && (id.is_string() || id.as_i64().is_some() || id.as_u64().is_some())
    })
}

fn rpc_internal_error(id: Option<Value>, message: &str) -> axum::body::Bytes {
    let mut response = json!({
        "jsonrpc":"2.0",
        "error":{"code":-32603,"message":message}
    });
    if let Some(id) = rpc_error_id(id) {
        response["id"] = id;
    }
    axum::body::Bytes::from(serde_json::to_vec(&response).unwrap_or_default())
}

fn streamable_header_error(id: Option<Value>, message: &str) -> Response {
    streamable_error(StatusCode::BAD_REQUEST, id, -32020, message, None)
}

fn decode_mcp_header_value(value: &str) -> Option<String> {
    use base64::Engine;

    let encoded = value
        .strip_prefix("=?base64?")
        .and_then(|value| value.strip_suffix("?="));
    match encoded {
        Some(encoded) => base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok()),
        None => Some(value.to_owned()),
    }
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
}

async fn streamable_dispatch(app: &App, request: McpRequest) -> Response {
    let method = request.method.as_str();
    let mut response = match method {
        "ping" => Json(json!({"jsonrpc":"2.0", "id":request.id, "result":{"resultType":"complete"}})).into_response(),
        "server/discover" => {
            Json(json!({
                "jsonrpc":"2.0",
                "id":request.id,
                "result":{
                    "resultType":"complete",
                    "supportedVersions":[MCP_CURRENT_VERSION],
                    "capabilities":{"tools":{"listChanged":false}},
                    "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"uzda","version":env!("CARGO_PKG_VERSION")}},
                    "ttlMs":3600000,
                    "cacheScope":"public"
                }
            }))
            .into_response()
        }
        "tools/list" => streamable_tools_list(app, &request).await,
        "tools/call" => {
            let id = request.id.clone().unwrap_or(Value::Null);
            match streamable_call(app, &request.params).await {
                Ok(result) => Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response(),
                Err((code, message)) => streamable_error(
                    if code == -32601 { StatusCode::NOT_FOUND } else { StatusCode::OK },
                    Some(id),
                    code,
                    &message,
                    None,
                ),
            }
        }
        _ => {
            let body = json!({
                "jsonrpc":"2.0",
                "id":request.id,
                "error":{"code":-32601,"message":format!("method not found: {method}")}
            });
            (StatusCode::NOT_FOUND, Json(body)).into_response()
        }
    };

    if response.status().is_success() {
        add_modern_result_type(&mut response).await;
    } else {
        normalize_modern_error(&mut response).await;
    }
    response
}

struct TraceCleanup {
    path: PathBuf,
    committed: bool,
}

impl Drop for TraceCleanup {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

async fn streamable_call(app: &App, params: &Value) -> Result<Value, (i32, String)> {
    let harness_name = params.get("harness").and_then(Value::as_str);
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or((-32602, "tools/call requires name".into()))?;
    let args = match params.get("arguments") {
        None | Some(Value::Null) => Default::default(),
        Some(Value::Object(args)) => args.clone(),
        Some(_) => return Err((-32602, "tools/call arguments must be an object".into())),
    };
    if let Some(target) = name.strip_prefix("transfer_to_") {
        let catalog = app
            .harness(harness_name)
            .await
            .map_err(|error| (-32602, error))?;
        if !catalog.stages.values().any(|stage| {
            stage
                .schemas
                .iter()
                .any(|schema| schema["function"]["name"].as_str() == Some(name))
        }) {
            return Err((-32602, format!("unknown stage tool {name:?}")));
        }
        if args.len() != 1 || !args.get("query").is_some_and(Value::is_string) {
            return Err((
                -32602,
                "stage tool requires one string argument: query".into(),
            ));
        }
        let query = args["query"].as_str().unwrap_or_default().to_owned();
        if query.len() > MAX_QUERY {
            return Err((-32602, "query exceeds size limit".into()));
        }
        let (trace_id, answer) = run_stage_tool(app, harness_name, target, query).await?;
        return Ok(json!({
            "content":[{"type":"text","text":answer}],
            "isError":false,
            "_meta":{"trace_id":trace_id}
        }));
    }
    let harness = app
        .execution_harness(harness_name)
        .await
        .map_err(|error| (-32602, error))?;
    let mut candidates = harness
        .stages
        .iter()
        .filter(|(_, stage)| stage.tools.contains_key(name) || stage.reqs.contains_key(name))
        .map(|(stage, _)| stage.as_str())
        .collect::<Vec<_>>();
    candidates.sort_unstable();
    candidates.dedup();
    let [only_stage] = candidates.as_slice() else {
        return Err((
            -32602,
            if candidates.is_empty() {
                format!("unknown tool {name:?}")
            } else {
                format!("tool {name:?} is ambiguous across stages")
            },
        ));
    };
    let stage_name = params
        .get("stage")
        .and_then(Value::as_str)
        .unwrap_or(only_stage);
    if stage_name != *only_stage {
        return Err((
            -32602,
            format!("tool {name:?} is not available in stage {stage_name:?}"),
        ));
    }
    let stage_name = stage_name.to_owned();
    let stage = &harness.stages[&stage_name];
    if let Some(tool) = stage.tools.get(name) {
        if let Some(params) = &tool.params {
            crate::req::validate_args(&args, params)
                .map_err(|error| (-32602, error.to_string()))?;
        } else if !args.is_empty() && !(args.len() == 1 && args.contains_key("args")) {
            return Err((
                -32602,
                "command without a schema accepts only an optional args string".into(),
            ));
        } else if args
            .get("args")
            .is_some_and(|value| !value.is_string() && !value.is_number() && !value.is_boolean())
        {
            return Err((-32602, "args must be a string or scalar".into()));
        }
    } else if let Some(req) = stage.reqs.get(name) {
        crate::req::validate_args(&args, &req.params)
            .map_err(|error| (-32602, error.to_string()))?;
    }
    let manifest = app.manifest_path(harness_name).map_err(|e| (-32000, e))?;
    let mut trace = Trace::create()
        .await
        .map_err(|e| (-32000, format!("{e:?}")))?;
    let mut cleanup = TraceCleanup {
        path: trace::trace_path(&trace.id).map_err(|e| (-32000, format!("{e:?}")))?,
        committed: false,
    };
    trace
        .push(trace_meta(&manifest))
        .await
        .map_err(|e| (-32000, e.to_string()))?;
    let trace_args = Value::Object(args.clone());
    let call = crate::exec::Call {
        name: name.to_owned(),
        args: args.clone(),
        trace_args: Value::Object(args),
        err: None,
    };
    let outcome = crate::exec::execute(
        app.rig.tool_gate.clone(),
        harness,
        app.rig.req_http.clone(),
        stage_name,
        call,
        None,
    )
    .await;
    let record = trace::tool_yaml(name, &trace_args, outcome.status.as_str(), &outcome.text, 0);
    trace
        .append(record)
        .await
        .map_err(|e| (-32000, e.to_string()))?;
    trace.entries.extend([
        trace::Entry::Call(trace::CallRecord::Structured {
            name: name.to_owned(),
            args: trace_args,
        }),
        trace::Entry::Result(trace::ResultRecord::from_status(
            name.to_owned(),
            outcome.status.clone(),
            outcome.text.clone(),
        )),
    ]);
    cleanup.committed = true;
    let is_error = is_transport_error(&outcome.status);
    Ok(json!({
        "content":[{"type":"text","text":outcome.text}],
        "isError":is_error,
        "_meta":{"trace_id":trace.id}
    }))
}

async fn run_stage_tool(
    app: &App,
    harness_name: Option<&str>,
    target: &str,
    query: String,
) -> Result<(String, String), (i32, String)> {
    let manifest = app
        .manifest_path(harness_name)
        .map_err(|error| (-32000, error))?;
    let harness = app
        .full_mcp_harness(harness_name, target)
        .await
        .map_err(|error| (-32000, error))?;
    if !harness.stages.contains_key(target) {
        return Err((-32602, format!("unknown stage {target:?}")));
    }
    let mut trace = Trace::create()
        .await
        .map_err(|error| (-32000, format!("{error:?}")))?;
    trace
        .push(trace_meta(&manifest))
        .await
        .map_err(|error| (-32000, error.to_string()))?;
    trace
        .push(trace::Entry::Stage(target.to_owned()))
        .await
        .map_err(|error| (-32000, error.to_string()))?;
    let id = trace.id.clone();
    let session = Session::new(app.rig.clone(), harness, trace, query, None)
        .map_err(|error| (-32000, format!("{error:?}")))?;
    let (result, trace) = session.run_with_trace().await;
    if !matches!(
        result.end,
        crate::session::End::Answer | crate::session::End::Finish
    ) {
        return Err((
            -32000,
            format!("stage {target:?} failed: {}", result.message),
        ));
    }
    let answer = result.answer.unwrap_or_default();
    drop(trace);
    Ok((id, answer))
}

async fn streamable_tools_list(app: &App, request: &McpRequest) -> Response {
    let selected = request.params.get("harness").and_then(Value::as_str);
    let harness = match app.execution_harness(selected).await {
        Ok(harness) => harness,
        Err(error) => {
            return streamable_error(
                StatusCode::BAD_REQUEST,
                request.id.clone(),
                -32602,
                &error,
                None,
            );
        }
    };
    let mut discovered = std::collections::BTreeMap::new();
    let mut stage_names = harness.stages.keys().collect::<Vec<_>>();
    stage_names.sort();
    for stage_name in stage_names {
        let stage = &harness.stages[stage_name];
        for schema in &stage.schemas {
            let Some(function) = schema.get("function") else {
                continue;
            };
            let Some(name) = function.get("name").and_then(Value::as_str) else {
                continue;
            };
            if name
                .strip_prefix("transfer_to_")
                .is_some_and(|target| harness.stages.contains_key(target))
            {
                discovered.entry(name.to_owned()).or_insert_with(|| json!({
                    "name": name,
                    "description": function.get("description").cloned().unwrap_or(Value::String(String::new())),
                    "inputSchema": function.get("parameters").filter(|schema| schema.is_object()).cloned().unwrap_or(json!({"type":"object"}))
                }));
                continue;
            }
            if !stage.tools.contains_key(name) && !stage.reqs.contains_key(name) {
                continue;
            }
            let executable_stages = harness
                .stages
                .values()
                .filter(|stage| stage.tools.contains_key(name) || stage.reqs.contains_key(name))
                .count();
            if executable_stages != 1 {
                continue;
            }
            discovered.entry(name.to_owned()).or_insert_with(|| json!({
                "name": name,
                "description": function.get("description").cloned().unwrap_or(Value::String(String::new())),
                "inputSchema": function.get("parameters").filter(|schema| schema.is_object()).cloned().unwrap_or(json!({"type":"object"}))
            }));
        }
    }
    let tools = discovered.into_values().collect::<Vec<_>>();
    let cursor = match request.params.get("cursor") {
        None => None,
        Some(Value::String(cursor)) => Some(cursor.as_str()),
        Some(_) => {
            return streamable_error(
                StatusCode::BAD_REQUEST,
                request.id.clone(),
                -32602,
                "tools/list cursor must be a string",
                None,
            );
        }
    };
    let Some(start) = tools_page_start(cursor, tools.len()) else {
        return streamable_error(
            StatusCode::BAD_REQUEST,
            request.id.clone(),
            -32602,
            "invalid tools/list cursor",
            None,
        );
    };
    let end = start.saturating_add(MCP_TOOLS_PAGE_SIZE).min(tools.len());
    let mut result = json!({
        "resultType":"complete",
        "tools":tools[start..end],
        "ttlMs":300000,
        "cacheScope":"public",
        "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"uzda","version":env!("CARGO_PKG_VERSION")}}
    });
    if end < tools.len() {
        result["nextCursor"] = json!(format!("uzda-tools-{end}"));
    }
    Json(json!({"jsonrpc":"2.0", "id":request.id, "result":result})).into_response()
}

async fn add_modern_result_type(response: &mut Response) {
    let body = std::mem::replace(response.body_mut(), Body::empty());
    let Ok(bytes) = axum::body::to_bytes(body, MAX_PROXY_BODY).await else {
        return;
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) else {
        *response = StatusCode::INTERNAL_SERVER_ERROR.into_response();
        return;
    };
    if let Some(result) = value.get_mut("result").and_then(Value::as_object_mut) {
        result
            .entry("resultType")
            .or_insert_with(|| json!("complete"));
        let meta = result.entry("_meta").or_insert_with(|| json!({}));
        if let Some(meta) = meta.as_object_mut() {
            meta.entry("io.modelcontextprotocol/serverInfo")
                .or_insert_with(|| {
                    json!({
                        "name":"uzda",
                        "version":env!("CARGO_PKG_VERSION")
                    })
                });
        }
    }
    *response.body_mut() = Body::from(serde_json::to_vec(&value).unwrap_or_default());
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
}

async fn normalize_modern_error(response: &mut Response) {
    let body = std::mem::replace(response.body_mut(), Body::empty());
    let Ok(bytes) = axum::body::to_bytes(body, MAX_PROXY_BODY).await else {
        return;
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) else {
        *response = StatusCode::INTERNAL_SERVER_ERROR.into_response();
        return;
    };
    if let Some(error) = value.get_mut("error").and_then(Value::as_object_mut)
        && let Some(code) = error.get("code").and_then(Value::as_i64)
        && (-32099..=-32000).contains(&code)
        && !matches!(code, -32022..=-32020)
    {
        error.insert("code".to_owned(), json!(-32603));
    }
    *response.body_mut() = Body::from(serde_json::to_vec(&value).unwrap_or_default());
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
}

struct McpSseSessionGuard {
    sessions: Arc<Mutex<HashMap<String, tokio::sync::mpsc::Sender<Value>>>>,
    id: String,
}

impl Drop for McpSseSessionGuard {
    fn drop(&mut self) {
        self.sessions.lock().unwrap().remove(&self.id);
    }
}

#[derive(Deserialize)]
struct McpSseQuery {
    #[serde(rename = "sessionId")]
    session_id: String,
}

async fn mcp_sse(State(state): State<McpSseState>) -> Response {
    use ring::rand::SecureRandom;
    let mut session_bytes = [0u8; 24];
    if ring::rand::SystemRandom::new()
        .fill(&mut session_bytes)
        .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let session_id = session_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let (tx, mut rx) = tokio::sync::mpsc::channel(32);
    state
        .sessions
        .lock()
        .unwrap()
        .insert(session_id.clone(), tx);
    let _session = McpSseSessionGuard {
        sessions: state.sessions.clone(),
        id: session_id.clone(),
    };
    let stream = async_stream::stream! {
        let _session = _session;
        yield Ok::<_, Infallible>(SseEvent::default()
            .event("endpoint")
            .data(format!("/message?sessionId={session_id}")));
        while let Some(message) = rx.recv().await {
            let Ok(data) = serde_json::to_string(&message) else { continue };
            yield Ok(SseEvent::default().event("message").data(data));
        }
    };
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn mcp_sse_message(
    State(state): State<McpSseState>,
    Query(query): Query<McpSseQuery>,
    headers: HeaderMap,
    Json(request): Json<McpRequest>,
) -> Response {
    let sender = state
        .sessions
        .lock()
        .unwrap()
        .get(&query.session_id)
        .cloned();
    let Some(sender) = sender else {
        return (StatusCode::NOT_FOUND, "unknown MCP session").into_response();
    };
    let notification = request.id.is_none();
    let response = dispatch_mcp(&state.app, &headers, request).await;
    if !notification && response.status() != StatusCode::ACCEPTED {
        let bytes = match axum::body::to_bytes(response.into_body(), MAX_PROXY_BODY).await {
            Ok(bytes) => bytes,
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        let message = match serde_json::from_slice::<Value>(&bytes) {
            Ok(message) => message,
            Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        if sender.send(message).await.is_err() {
            return (StatusCode::NOT_FOUND, "MCP session is closed").into_response();
        }
    }
    StatusCode::ACCEPTED.into_response()
}

fn accepts_streamable_http(headers: &HeaderMap) -> bool {
    let mut json = false;
    let mut event_stream = false;
    let mut found_accept = false;

    for accept in headers.get_all(axum::http::header::ACCEPT) {
        let Ok(accept) = accept.to_str() else {
            continue;
        };
        found_accept = true;
        for item in accept.split(',') {
            let mut parts = item.trim().split(';');
            let media_type = parts.next().unwrap_or("").trim();
            let mut quality = None;
            let mut valid = !media_type.is_empty();
            for parameter in parts {
                let Some((name, value)) = parameter.trim().split_once('=') else {
                    continue;
                };
                if name.trim().eq_ignore_ascii_case("q") {
                    if quality.is_some() {
                        valid = false;
                        break;
                    }
                    quality = Some(value.trim().parse::<f32>());
                }
            }
            let quality = match quality {
                None => 1.0,
                Some(Ok(quality)) => quality,
                Some(Err(_)) => continue,
            };
            if !valid || !quality.is_finite() || quality <= 0.0 || quality > 1.0 {
                continue;
            }
            json |= media_type.eq_ignore_ascii_case("application/json");
            event_stream |= media_type.eq_ignore_ascii_case("text/event-stream");
        }
    }

    found_accept && json && event_stream
}

fn supported_legacy_mcp_version(version: &str) -> bool {
    matches!(
        version,
        "2025-11-25" | "2025-06-18" | "2025-03-26" | "2024-11-05"
    )
}

fn supported_mcp_version(version: &str) -> bool {
    version == MCP_CURRENT_VERSION || supported_legacy_mcp_version(version)
}

async fn dispatch_mcp(app: &App, headers: &HeaderMap, mut request: McpRequest) -> Response {
    if request.id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    if let Some(name) = headers
        .get("x-uzda-harness")
        .and_then(|value| value.to_str().ok())
        && let Some(params) = request.params.as_object_mut()
    {
        params
            .entry("harness")
            .or_insert_with(|| Value::String(name.to_owned()));
    }
    let id = request.id.clone();
    let result = async {
        if request.jsonrpc != "2.0" {
            return Err((-32600, "jsonrpc must be 2.0".to_string()));
        }
        match request.method.as_str() {
            "initialize" => Ok(json!({
                "protocolVersion": request.params.get("protocolVersion").and_then(Value::as_str).filter(|version| supported_legacy_mcp_version(version)).unwrap_or("2025-11-25"),
                "capabilities": {"tools": {"listChanged": false}},
                "serverInfo": {"name": "uzda", "version": env!("CARGO_PKG_VERSION")}
            })),
            "notifications/initialized" => Ok(Value::Null),
            "ping" => Ok(json!({})),
            "tools/list" => {
                let selected = request.params.get("harness").and_then(Value::as_str);
                let harness = app.harness(selected).await.map_err(|e| (-32000, e))?;
                let mut discovered = std::collections::BTreeMap::new();
                let mut stage_names = harness.stages.keys().collect::<Vec<_>>();
                stage_names.sort();
                for stage_name in stage_names {
                    let stage = &harness.stages[stage_name];
                    for schema in &stage.schemas {
                        let Some(function) = schema.get("function") else { continue };
                        let Some(name) = function.get("name").and_then(Value::as_str) else { continue };
                        let is_transfer = name.strip_prefix("transfer_to_").is_some_and(|target| harness.stages.contains_key(target));
                        let executable_stages = harness.stages.values().filter(|candidate| candidate.tools.contains_key(name) || candidate.reqs.contains_key(name)).count();
                        if !is_transfer && executable_stages != 1 {
                            continue;
                        }
                        discovered.entry(name.to_owned()).or_insert_with(|| json!({
                            "name": name,
                            "description": function.get("description").cloned().unwrap_or(Value::String(String::new())),
                            "inputSchema": function.get("parameters").filter(|schema| schema.is_object()).cloned().unwrap_or(json!({"type":"object"}))
                        }));
                    }
                }
                let tools = discovered.into_values().collect::<Vec<_>>();
                let cursor = match request.params.get("cursor") {
                    None => None,
                    Some(Value::String(cursor)) => Some(cursor.as_str()),
                    Some(_) => return Err((-32602, "tools/list cursor must be a string".into())),
                };
                let start = tools_page_start(cursor, tools.len())
                    .ok_or((-32602, "invalid tools/list cursor".into()))?;
                let end = start.saturating_add(MCP_TOOLS_PAGE_SIZE).min(tools.len());
                let mut result = json!({"tools":tools[start..end]});
                if end < tools.len() {
                    result["nextCursor"] = json!(format!("uzda-tools-{end}"));
                }
                Ok(result)
            }
            "tools/call" => streamable_call(app, &request.params).await,
            _ => Err((-32601, format!("method not found: {}", request.method))),
        }
    }.await;
    if id.is_none() {
        return StatusCode::ACCEPTED.into_response();
    }
    let body = match result {
        Ok(result) => json!({"jsonrpc":"2.0", "id":id, "result":result}),
        Err((code, message)) => {
            json!({"jsonrpc":"2.0", "id":id, "error":{"code":code,"message":message}})
        }
    };
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        Json(body),
    )
        .into_response()
}

pub async fn mcp_stdio(app: App) -> anyhow::Result<()> {
    mcp_stdio_io(&app, tokio::io::stdin(), tokio::io::stdout()).await
}

async fn mcp_stdio_io<R, W>(app: &App, input: R, mut output: W) -> anyhow::Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};

    async fn read_line_limited<R: AsyncBufRead + Unpin>(
        reader: &mut R,
    ) -> std::io::Result<Option<Vec<u8>>> {
        let mut line = Vec::new();
        let mut too_large = false;
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return if line.is_empty() && !too_large {
                    Ok(None)
                } else if too_large {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "MCP message exceeds size limit",
                    ))
                } else {
                    Ok(Some(line))
                };
            }
            let newline = available.iter().position(|byte| *byte == b'\n');
            let count = newline.map_or(available.len(), |index| index + 1);
            if !too_large {
                if line.len().saturating_add(count) > MAX_PROXY_BODY {
                    too_large = true;
                    line.clear();
                } else {
                    line.extend_from_slice(&available[..count]);
                }
            }
            reader.consume(count);
            if newline.is_some() {
                return if too_large {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "MCP message exceeds size limit",
                    ))
                } else {
                    Ok(Some(line))
                };
            }
        }
    }

    let mut input = BufReader::new(input);
    loop {
        let line = match read_line_limited(&mut input).await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(error) => {
                write_stdio_error(&mut output, Value::Null, -32700, &error.to_string()).await?;
                continue;
            }
        };
        let value: Value = match serde_json::from_slice(&line) {
            Ok(value) => value,
            Err(error) => {
                write_stdio_error(
                    &mut output,
                    Value::Null,
                    -32700,
                    &format!("parse error: {error}"),
                )
                .await?;
                continue;
            }
        };
        if value.get("id").is_some_and(|id| {
            id.is_null() || !(id.is_string() || id.as_i64().is_some() || id.as_u64().is_some())
        }) {
            write_stdio_error(
                &mut output,
                Value::Null,
                -32600,
                "invalid JSON-RPC request id",
            )
            .await?;
            continue;
        }
        let request = match serde_json::from_value::<McpRequest>(value) {
            Ok(request) => request,
            Err(error) => {
                write_stdio_error(
                    &mut output,
                    Value::Null,
                    -32600,
                    &format!("invalid JSON-RPC request: {error}"),
                )
                .await?;
                continue;
            }
        };
        let Some(response) = modern_stdio_dispatch(app, request).await else {
            continue;
        };
        output.write_all(&serde_json::to_vec(&response)?).await?;
        output.write_all(b"\n").await?;
        output.flush().await?;
    }
    Ok(())
}

async fn modern_stdio_dispatch(app: &App, request: McpRequest) -> Option<Value> {
    let id = rpc_error_id(request.id.clone());
    let error = |code, message: &str| {
        let mut response = json!({
            "jsonrpc":"2.0",
            "error":{"code":code,"message":message}
        });
        if let Some(id) = id.clone() {
            response["id"] = id;
        }
        response
    };

    if request.jsonrpc != "2.0" || (request.id.is_some() && id.is_none()) {
        return Some(error(-32600, "invalid JSON-RPC request"));
    }
    request.id.as_ref()?;
    if !request.params.is_object() {
        return Some(error(-32602, "params must be an object"));
    }

    if let Some(meta) = request.params.get("_meta") {
        let Some(meta) = meta.as_object() else {
            return Some(error(-32602, "params._meta must be an object"));
        };
        let Some(version) = meta
            .get("io.modelcontextprotocol/protocolVersion")
            .and_then(Value::as_str)
        else {
            return Some(error(-32602, "protocolVersion metadata is required"));
        };
        if !supported_mcp_version(version) {
            return Some(json!({
                "jsonrpc":"2.0",
                "id":id,
                "error":{"code":-32022,"message":"Unsupported protocol version","data":{"supported":[MCP_CURRENT_VERSION],"requested":version}}
            }));
        }
        if !meta
            .get("io.modelcontextprotocol/clientCapabilities")
            .is_some_and(Value::is_object)
            || meta
                .get("io.modelcontextprotocol/clientInfo")
                .is_some_and(|info| {
                    !info.is_object()
                        || !info.get("name").is_some_and(Value::is_string)
                        || !info.get("version").is_some_and(Value::is_string)
                })
        {
            return Some(error(
                -32602,
                "clientCapabilities must be an object and clientInfo, when present, must contain string name and version",
            ));
        }
        let response = streamable_dispatch(app, request).await;
        let bytes = match axum::body::to_bytes(response.into_body(), MAX_PROXY_BODY).await {
            Ok(bytes) => bytes,
            Err(_) => return Some(error(-32603, "response body unavailable")),
        };
        return Some(
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| error(-32603, "response body is not valid JSON")),
        );
    }

    let result = match request.method.as_str() {
        "initialize" => {
            let requested = request
                .params
                .get("protocolVersion")
                .and_then(Value::as_str);
            let version = requested
                .filter(|version| supported_mcp_version(version))
                .unwrap_or("2025-11-25");
            json!({
                "protocolVersion":version,
                "capabilities":{"tools":{"listChanged":false}},
                "serverInfo":{"name":"uzda","version":env!("CARGO_PKG_VERSION")}
            })
        }
        "notifications/initialized" => return None,
        "ping" => json!({}),
        "tools/list" => {
            let response = streamable_tools_list(app, &request).await;
            let bytes = match axum::body::to_bytes(response.into_body(), MAX_PROXY_BODY).await {
                Ok(bytes) => bytes,
                Err(_) => return Some(error(-32603, "tools/list response unavailable")),
            };
            let value: Value = match serde_json::from_slice(&bytes) {
                Ok(value) => value,
                Err(_) => return Some(error(-32603, "tools/list response is not valid JSON")),
            };
            if let Some(failure) = value.get("error") {
                let mut response = json!({"jsonrpc":"2.0","error":failure});
                if let Some(id) = id.clone() {
                    response["id"] = id;
                }
                return Some(response);
            }
            value
                .get("result")
                .cloned()
                .unwrap_or_else(|| json!({"tools":[]}))
        }
        "tools/call" => match streamable_call(app, &request.params).await {
            Ok(result) => result,
            Err((code, message)) => return Some(error(code, &message)),
        },
        _ => return Some(error(-32601, "method not found")),
    };

    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}

async fn write_stdio_error<W: tokio::io::AsyncWrite + Unpin>(
    output: &mut W,
    id: Value,
    code: i32,
    message: &str,
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let response = json!({"jsonrpc":"2.0", "id":id, "error":{"code":code,"message":message}});
    output
        .write_all(serde_json::to_string(&response)?.as_bytes())
        .await?;
    output.write_all(b"\n").await?;
    output.flush().await
}

fn is_transport_error(status: &str) -> bool {
    matches!(
        status,
        "warn" | "timeout" | "dns_error" | "not_json" | "redirect_blocked" | "rows_not_array"
    )
}

pub fn passthrough_router(app: App) -> axum::Router {
    use axum::routing::get;
    use axum::routing::post;
    axum::Router::new()
        .route("/v1/chat/completions", post(passthrough))
        .route("/v1/models", get(passthrough_models))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_PROXY_BODY))
        .layer(axum::middleware::from_fn_with_state(app.clone(), guard))
        .with_state(app)
}

async fn passthrough_models(State(app): State<App>, headers: HeaderMap) -> Response {
    let selected = headers
        .get("x-uzda-harness")
        .and_then(|value| value.to_str().ok());
    if let Some(name) = selected {
        let harness = match app.harness(Some(name)).await {
            Ok(harness) => harness,
            Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
        };
        let mut ids = harness
            .stages
            .values()
            .filter_map(|stage| stage.model.clone())
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        return Json(json!({"object":"list", "data":ids.into_iter().map(|id| json!({"id":id,"object":"model","created":0,"owned_by":"uzda"})).collect::<Vec<_>>() })).into_response();
    }
    let mut models = Vec::new();
    for name in app.harness_names() {
        if let Ok(harness) = app.harness(Some(&name)).await {
            for id in harness
                .stages
                .values()
                .filter_map(|stage| stage.model.as_ref())
            {
                models.push(json!({"id":id,"object":"model","created":0,"owned_by":name}));
            }
        }
    }
    models.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    models.dedup_by(|a, b| a["id"] == b["id"] && a["owned_by"] == b["owned_by"]);
    Json(json!({"object":"list", "data":models})).into_response()
}

async fn passthrough(
    State(app): State<App>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if let Some(content_length) = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        && content_length > MAX_PROXY_BODY
    {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    if body.len() > MAX_PROXY_BODY {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let mut request_value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let stream_response = request_value
        .get("stream")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !request_value.is_object() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let harness_name = headers
        .get("x-uzda-harness")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or_else(|| {
            request_value
                .get("harness")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    if let Some(object) = request_value.as_object_mut() {
        object.remove("harness");
    }
    let harness = match app.harness(harness_name.as_deref()).await {
        Ok(harness) => harness,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    let requested_model = request_value.get("model").and_then(Value::as_str);
    let mut stage_names = harness.stages.keys().collect::<Vec<_>>();
    stage_names.sort();
    let stage = requested_model
        .and_then(|model| {
            stage_names.iter().find_map(|name| {
                let stage = &harness.stages[*name];
                (stage.model.as_deref() == Some(model)).then_some(stage)
            })
        })
        .unwrap_or(&harness.stages[&harness.start]);
    let manifest = match app.manifest_path(harness_name.as_deref()) {
        Ok(path) => path,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    let endpoint = stage.endpoint.clone();
    let mut safe_request = request_value.clone();
    sanitize_proxy_value(&mut safe_request);
    let mut trace = match Trace::create().await {
        Ok(trace) => trace,
        Err(error) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("{error:?}")).into_response();
        }
    };
    let serialized_request = safe_request.to_string();
    let trace_request = if serialized_request.len() <= 512 * 1024 {
        safe_request
    } else {
        json!({"truncated": true, "bytes": serialized_request.len()})
    };
    if trace.push(trace_meta(&manifest)).await.is_err()
        || trace
            .push(trace::Entry::ProxyRequest(trace_request))
            .await
            .is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let mut request = app
        .rig
        .req_http
        .post(endpoint)
        .bearer_auth(&harness.key)
        .json(&request_value);
    if let Some(value) = headers.get("accept") {
        request = request.header(axum::http::header::ACCEPT, value);
    } else if stream_response {
        request = request.header(axum::http::header::ACCEPT, "text/event-stream");
    }
    for name in ["openai-organization", "openai-project"] {
        if let Some(value) = headers.get(name) {
            request = request.header(name, value);
        }
    }
    let upstream = match request.send().await {
        Ok(response) => response,
        Err(_error) => {
            let _ = trace
                .push(trace::Entry::ProxyResponse(
                    json!({"error":"upstream connection failed"}),
                ))
                .await;
            return (StatusCode::BAD_GATEWAY, "upstream connection failed").into_response();
        }
    };
    let status = upstream.status();

    let response_headers = upstream.headers().clone();
    let response_is_sse = response_headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    let trace_id = trace.id.clone();
    let stream = async_stream::stream! {
        let mut upstream = upstream.bytes_stream();
        let mut index = 0usize;
        let mut captured = 0usize;
        let mut capture_enabled = true;
        while let Some(chunk) = upstream.next().await {
            match chunk {
                Ok(bytes) => {
                    if capture_enabled && captured < 2 * 1024 * 1024 {
                        let keep = bytes.len().min(2 * 1024 * 1024 - captured);
                        let mut chunk_record = json!({
                            "chunk": index,
                            "bytes_hex": bytes[..keep].iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
                        });
                        if !response_is_sse {
                            chunk_record["data"] = json!(String::from_utf8_lossy(&bytes[..keep]));
                        }
                        if trace.push(trace::Entry::ProxyResponse(chunk_record)).await.is_err() {
                            capture_enabled = false;
                        } else {
                            index += 1;
                        }
                        captured += keep;
                        if keep < bytes.len() {
                            capture_enabled = false;
                            let _ = trace.push(trace::Entry::System("passthrough response capture limit reached".into())).await;
                        }
                    }
                    yield Ok::<_, std::io::Error>(bytes);
                }
                Err(_error) => {
                    if capture_enabled {
                        let _ = trace.push(trace::Entry::ProxyResponse(json!({"error":"upstream stream failed"}))).await;
                    }
                    yield Err(std::io::Error::other("upstream stream failed"));
                    break;
                }
            }
        }
        if capture_enabled {
            let _ = trace.push(trace::Entry::ProxyResponse(json!({"status":status.as_u16(), "complete":true}))).await;
        }
    };
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = status;
    for (name, value) in &response_headers {
        if !matches!(
            name.as_str(),
            "connection"
                | "keep-alive"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "content-length"
        ) {
            response.headers_mut().insert(name, value.clone());
        }
    }
    if let Ok(value) = HeaderValue::from_str(&trace_id) {
        response.headers_mut().insert("x-uzda-trace-id", value);
    }
    response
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
    let harness = entries.iter().find_map(|entry| match entry {
        trace::Entry::Meta { harness_file, .. } => Some(harness_file.clone()),
        _ => None,
    });
    if let Some(n) = q.tail
        && entries.len() > n
    {
        entries = entries.split_off(entries.len() - n);
    }
    Ok(Json(
        json!({"id": id.0, "harness": harness, "entries": entries}),
    ))
}

pub async fn dump(
    State(app): State<App>,
    UrlPath(id): UrlPath<TraceId>,
    Query(q): Query<DumpQuery>,
) -> fail::Result<Json<Value>> {
    let mut entries = trace::read_entries(&id.0).await?;
    let stored = entries.iter().find_map(|entry| match entry {
        trace::Entry::Meta { harness_file, .. } => Some(harness_file.clone()),
        _ => None,
    });
    let selected = if let Some(stored) = stored.as_deref() {
        let stored_path = app.harness_for_trace(stored).map_err(Error::BadRequest)?;
        if let Some(requested) = q.harness.as_deref() {
            let requested_path = app
                .manifest_path(Some(requested))
                .map_err(Error::BadRequest)?;
            if requested_path != stored_path {
                return Err(Error::BadRequest(
                    "dump harness must match the trace harness".into(),
                ));
            }
        }
        Some(stored_path.display().to_string())
    } else {
        q.harness.clone()
    };
    let harness = app
        .harness(selected.as_deref())
        .await
        .map_err(Error::BadRequest)?;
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

pub async fn ui(State(app): State<App>) -> fail::Result<Response> {
    let html = tokio::fs::read_to_string(app.root.join("ui.html"))
        .await
        .map_err(|_| Error::NotFound)?;
    Ok(([("content-type", "text/html; charset=utf-8")], html).into_response())
}

fn host_allowed(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or(""),
        None => host.split(':').next().unwrap_or(""),
    };
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    matches!(name.as_str(), "127.0.0.1" | "localhost" | "::1")
}

fn streamable_origin_allowed(app: &App, headers: &HeaderMap) -> bool {
    let Some(origin) = headers
        .get(axum::http::header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    app.origin
        .as_deref()
        .is_some_and(|allowed| allowed == "*" || allowed == origin)
        || local_origin(origin)
}

fn local_origin(origin: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(origin) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
        && url.origin().ascii_serialization() == origin
}

#[cfg(test)]
mod protocol_mode_tests {
    use super::*;

    #[test]
    fn modern_tools_cursor_is_opaque_and_empty_is_not_end_of_pagination() {
        assert_eq!(tools_page_start(None, 250), Some(0));
        assert_eq!(tools_page_start(Some("uzda-tools-100"), 250), Some(100));
        assert_eq!(tools_page_start(Some("uzda-tools-250"), 250), Some(250));
        assert_eq!(tools_page_start(Some(""), 250), None);
        assert_eq!(tools_page_start(Some("uzda-tools-251"), 250), None);
        assert_eq!(tools_page_start(Some("0"), 250), None);
    }

    #[test]
    fn streamable_accept_requires_both_supported_media_types_with_positive_quality() {
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        assert!(accepts_streamable_http(&headers));

        headers.insert(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/json;q=bogus, text/event-stream"),
        );
        assert!(!accepts_streamable_http(&headers));

        headers.insert(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/json;q=0, text/event-stream"),
        );
        assert!(!accepts_streamable_http(&headers));

        headers.remove(axum::http::header::ACCEPT);
        headers.append(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        headers.append(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        assert!(accepts_streamable_http(&headers));
    }

    #[test]
    fn mcp_error_flag_only_marks_tool_execution_failures() {
        for status in ["1", "404", "500", "200", "0", "ok"] {
            assert!(!is_transport_error(status), "{status} is tool output");
        }
        for status in ["warn", "timeout", "dns_error", "not_json"] {
            assert!(
                is_transport_error(status),
                "{status} is a transport/projection failure"
            );
        }
    }
    use axum::routing::post;

    fn temp_manifest(provider: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "uzda-protocol-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let manifest = dir.join("harness.yaml");
        std::fs::write(&manifest, format!(
            "models:\n  - name: default\n    url: {provider}\n    id: test-model\nstages:\n  - name: work\n    desc: Test stage.\n"
        )).unwrap();
        (dir, manifest)
    }

    async fn response_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn rewrite_modern_request(request: Request, edit: impl FnOnce(&mut Value)) -> Request {
        let (parts, body) = request.into_parts();
        let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
        let mut value: Value = serde_json::from_slice(&bytes).unwrap();
        edit(&mut value);
        Request::from_parts(parts, Body::from(serde_json::to_vec(&value).unwrap()))
    }

    #[test]
    fn mcp_name_header_decodes_sentinel_values_and_rejects_bad_encoding() {
        assert_eq!(
            decode_mcp_header_value("=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?=").as_deref(),
            Some("=?base64?literal?=")
        );
        assert_eq!(decode_mcp_header_value("=?base64?not-valid?="), None);
        assert_eq!(
            decode_mcp_header_value("ordinary-name").as_deref(),
            Some("ordinary-name")
        );
    }

    #[tokio::test]
    async fn mcp_catalog_and_direct_commands_do_not_load_prompts_or_call_models() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "prompts:\n  - name: agent\n    path: missing-prompt.md\ncmds:\n  - name: echo\n    run: echo {args}\nstages:\n  - name: work\n    desc: Direct dispatch test.\n    prompt: [agent]\n    calls: [echo]\n",
        )
        .unwrap();
        let app = App::build_mcp_router(&dir).unwrap();

        let listed = streamable_tools_list(
            &app,
            &McpRequest {
                jsonrpc: "2.0".into(),
                id: Some(json!(1)),
                method: "tools/list".into(),
                params: json!({"harness":"harness"}),
            },
        )
        .await;
        let listed = response_json(listed).await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        assert!(tools.iter().any(|tool| tool["name"] == "echo"));
        assert!(tools.iter().any(|tool| tool["name"] == "transfer_to_work"));

        let called = streamable_call(
            &app,
            &json!({"harness":"harness","name":"echo","arguments":{"args":"direct"}}),
        )
        .await
        .unwrap();
        assert!(
            called["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("direct")
        );
        let id = called["_meta"]["trace_id"].as_str().unwrap();
        let entries = trace::read_entries(id).await.unwrap();
        assert!(
            !entries
                .iter()
                .any(|entry| matches!(entry, trace::Entry::Model(_)))
        );
        tokio::fs::remove_file(trace::trace_path(id).unwrap())
            .await
            .unwrap();

        let stage_call = streamable_call(
            &app,
            &json!({"harness":"harness","name":"transfer_to_work","arguments":{"query":"work"}}),
        )
        .await;
        assert!(stage_call.unwrap_err().1.contains("missing-prompt.md"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn external_stage_tool_runs_only_selected_stage_and_traces_it() {
        crate::install_ring_provider();
        let response =
            "data: {\"choices\":[{\"delta\":{\"content\":\"stage answer\"}}]}\n\ndata: [DONE]\n\n";
        let (endpoint, request) =
            crate::netmock::mock_model_raw(Box::leak(response.to_owned().into_boxed_str())).await;
        let (dir, manifest) = temp_manifest(endpoint.trim_end_matches("/chat/completions"));
        std::fs::write(
            &manifest,
            format!(
                "models:\n  - name: default\n    url: {}\n    id: test-model\nprompts:\n  - name: selected\n    text: selected prompt\n  - name: other\n    path: missing-other.md\nstages:\n  - name: start\n    desc: Start stage.\n    prompt: [other]\n  - name: selected\n    desc: Selected stage.\n    prompt: [selected]\n",
                endpoint.trim_end_matches("/chat/completions")
            ),
        )
        .unwrap();
        let app = App::build_mcp_router(&dir).unwrap();
        let result = streamable_call(
            &app,
            &json!({"harness":"harness","name":"transfer_to_selected","arguments":{"query":"do selected work"}}),
        )
        .await
        .unwrap();
        assert_eq!(result["content"][0]["text"], "stage answer");
        let id = result["_meta"]["trace_id"].as_str().unwrap();
        let entries = trace::read_entries(id).await.unwrap();
        assert!(matches!(entries.get(1), Some(trace::Entry::Stage(stage)) if stage == "selected"));
        assert!(entries.iter().any(
            |entry| matches!(entry, trace::Entry::User(trace::UserText::Plain(text)) if text == "do selected work")
        ));
        let request = request.await.unwrap();
        let request = String::from_utf8_lossy(&request);
        assert!(request.contains("selected prompt"));
        assert!(!request.contains("missing-other.md"));
        tokio::fs::remove_file(trace::trace_path(id).unwrap())
            .await
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn mcp_initialize_tools_list_and_call_create_trace() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(&manifest, "cmds:\n  - name: echo\n    run: echo {args}\nstages:\n  - name: work\n    desc: Test stage.\n    calls: [echo]\n").unwrap();
        let app = App::build_mcp_router(&dir).unwrap();
        let initialized = mcp(
            State(app.clone()),
            HeaderMap::new(),
            Json(McpRequest {
                jsonrpc: "2.0".into(),
                id: Some(json!(1)),
                method: "initialize".into(),
                params: json!({}),
            }),
        )
        .await;
        let initialized = response_json(initialized).await;
        assert_eq!(initialized["result"]["serverInfo"]["name"], "uzda");
        assert!(initialized["result"]["capabilities"]["tools"].is_object());

        let models = passthrough_models(State(app.clone()), HeaderMap::new()).await;
        assert_eq!(response_json(models).await["data"][0]["id"], "default");

        let listed = mcp(
            State(app.clone()),
            HeaderMap::new(),
            Json(McpRequest {
                jsonrpc: "2.0".into(),
                id: Some(json!(2)),
                method: "tools/list".into(),
                params: json!({"harness":"harness"}),
            }),
        )
        .await;
        let listed = response_json(listed).await;
        assert_eq!(listed["result"]["tools"][0]["name"], "echo");

        let called = mcp(
            State(app),
            HeaderMap::new(),
            Json(McpRequest {
                jsonrpc: "2.0".into(),
                id: Some(json!(3)),
                method: "tools/call".into(),
                params: json!({"harness":"harness","name":"echo","arguments":{"args":"hello"}}),
            }),
        )
        .await;
        let called = response_json(called).await;
        let id = called["result"]["_meta"]["trace_id"].as_str().unwrap();
        let entries = trace::read_entries(id).await.unwrap();
        assert!(
            entries
                .iter()
                .any(|entry| matches!(entry, trace::Entry::Result(_)))
        );
        let saved = tokio::fs::read_to_string(trace::trace_path(id).unwrap())
            .await
            .unwrap();
        assert!(
            saved.contains("- tool: echo\n  args: {\"args\":\"hello\"}\n  ok: true\n  output:")
        );
        assert!(entries.iter().any(|entry| matches!(
            entry,
            trace::Entry::Result(trace::ResultRecord::Structured {
                name,
                ok: true,
                output,
            }) if name == "echo" && output.trim() == "hello"
        )));
        tokio::fs::remove_file(trace::trace_path(id).unwrap())
            .await
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn modern_http_request(method: &str, id: Option<Value>, mut params: Value) -> Request {
        let params = params.as_object_mut().unwrap();
        params.insert(
            "_meta".into(),
            json!({
                "io.modelcontextprotocol/protocolVersion": MCP_CURRENT_VERSION,
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": {"name":"test","version":"1"}
            }),
        );
        let mut builder = Request::builder()
            .header(
                axum::http::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .header("mcp-protocol-version", MCP_CURRENT_VERSION)
            .header("mcp-method", method);
        if method == "tools/call" {
            builder = builder.header(
                "mcp-name",
                params.get("name").and_then(Value::as_str).unwrap(),
            );
        }
        let mut message = json!({"jsonrpc":"2.0","method":method,"params":params});
        if let Some(id) = id {
            message["id"] = id;
        }
        builder
            .body(Body::from(serde_json::to_vec(&message).unwrap()))
            .unwrap()
    }

    #[tokio::test]
    async fn streamable_http_uses_stateless_metadata_discovery_and_header_validation() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "stages:\n  - name: work\n    desc: Test stage.\n",
        )
        .unwrap();
        std::fs::write(&manifest, "cmds:\n  - name: echo\n    run: echo {args}\nstages:\n  - name: work\n    desc: Test stage.\n    calls: [echo]\n").unwrap();
        let app = App::build_mcp_router(&dir).unwrap();

        let response = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("server/discover", Some(json!(1)), json!({})),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["mcp-protocol-version"],
            MCP_CURRENT_VERSION
        );
        let payload = response_json(response).await;
        assert_eq!(payload["result"]["resultType"], "complete");
        assert_eq!(
            payload["result"]["supportedVersions"][0],
            MCP_CURRENT_VERSION
        );
        assert!(payload["result"]["capabilities"]["tools"].is_object());

        let listed = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("tools/list", Some(json!(8)), json!({"harness":"harness"})),
        )
        .await;
        let listed = response_json(listed).await;
        assert_eq!(listed["result"]["resultType"], "complete");
        assert_eq!(listed["result"]["tools"][0]["name"], "echo");
        assert!(listed["result"].get("nextCursor").is_none());

        let called = mcp_streamable_post(
            State(app.clone()),
            modern_http_request(
                "tools/call",
                Some(json!(9)),
                json!({"harness":"harness","name":"echo","arguments":{"args":"modern"}}),
            ),
        )
        .await;
        assert_eq!(
            called.headers()[axum::http::header::CONTENT_TYPE],
            "text/event-stream"
        );
        assert_eq!(
            called.headers()["mcp-protocol-version"],
            MCP_CURRENT_VERSION
        );
        let called = axum::body::to_bytes(called.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let event = String::from_utf8(called.to_vec()).unwrap();
        assert!(event.starts_with("event: message\ndata: "));
        let payload = event
            .strip_prefix("event: message\ndata: ")
            .and_then(|value| value.strip_suffix("\n\n"))
            .unwrap();
        let called: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(called["result"]["resultType"], "complete");
        assert!(
            called["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("modern")
        );
        let trace_id = called["result"]["_meta"]["trace_id"].as_str().unwrap();
        tokio::fs::remove_file(trace::trace_path(trace_id).unwrap())
            .await
            .unwrap();

        let ping = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("ping", Some(json!(2)), json!({})),
        )
        .await;
        let ping = response_json(ping).await;
        assert_eq!(ping["result"]["resultType"], "complete");

        let mut invalid_origin = modern_http_request("ping", Some(json!(2)), json!({}));
        invalid_origin.headers_mut().insert(
            axum::http::header::ORIGIN,
            HeaderValue::from_static("https://attacker.example"),
        );
        let rejected = mcp_streamable_post(State(app.clone()), invalid_origin).await;
        assert_eq!(rejected.status(), StatusCode::FORBIDDEN);

        let mut bad_accept = modern_http_request("ping", Some(json!(2)), json!({}));
        bad_accept.headers_mut().insert(
            axum::http::header::ACCEPT,
            HeaderValue::from_static("application/json"),
        );
        let rejected = mcp_streamable_post(State(app.clone()), bad_accept).await;
        assert_eq!(rejected.status(), StatusCode::NOT_ACCEPTABLE);

        let mut unsupported = modern_http_request("ping", Some(json!(3)), json!({}));
        unsupported.headers_mut().insert(
            "mcp-protocol-version",
            HeaderValue::from_static("2099-01-01"),
        );
        let (parts, body) = unsupported.into_parts();
        let mut value: Value =
            serde_json::from_slice(&axum::body::to_bytes(body, 1024).await.unwrap()).unwrap();
        value["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2099-01-01");
        let unsupported =
            Request::from_parts(parts, Body::from(serde_json::to_vec(&value).unwrap()));
        let rejected = mcp_streamable_post(State(app.clone()), unsupported).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        let payload = response_json(rejected).await;
        assert_eq!(payload["error"]["code"], -32022);
        assert_eq!(
            payload["error"]["data"]["supported"][0],
            MCP_CURRENT_VERSION
        );

        let mut missing_metadata_header = modern_http_request("ping", Some(json!(4)), json!({}));
        missing_metadata_header
            .headers_mut()
            .remove("mcp-protocol-version");
        let rejected = mcp_streamable_post(State(app.clone()), missing_metadata_header).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(rejected).await["error"]["code"], -32020);

        let mut bad_content_type = modern_http_request("ping", Some(json!(5)), json!({}));
        bad_content_type.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain"),
        );
        let rejected = mcp_streamable_post(State(app.clone()), bad_content_type).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);

        let mut mismatch = modern_http_request("ping", Some(json!(6)), json!({}));
        mismatch
            .headers_mut()
            .insert("mcp-method", HeaderValue::from_static("tools/list"));
        let rejected = mcp_streamable_post(State(app.clone()), mismatch).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(rejected).await["error"]["code"], -32020);

        let mut missing_metadata_notification =
            modern_http_request("notifications/initialized", None, json!({}));
        missing_metadata_notification
            .headers_mut()
            .remove("mcp-protocol-version");
        let missing_metadata_notification =
            rewrite_modern_request(missing_metadata_notification, |value| {
                value["params"].as_object_mut().unwrap().remove("_meta");
            })
            .await;
        let rejected = mcp_streamable_post(State(app.clone()), missing_metadata_notification).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(rejected).await["error"]["code"], -32602);

        let notification = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("notifications/initialized", None, json!({})),
        )
        .await;
        assert_eq!(notification.status(), StatusCode::ACCEPTED);
        assert_eq!(
            axum::body::to_bytes(notification.into_body(), 64)
                .await
                .unwrap()
                .len(),
            0
        );

        let unknown_notification = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("notifications/not-supported", None, json!({})),
        )
        .await;
        assert_eq!(unknown_notification.status(), StatusCode::ACCEPTED);
        assert_eq!(
            axum::body::to_bytes(unknown_notification.into_body(), 64)
                .await
                .unwrap()
                .len(),
            0
        );

        let unknown = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("not/a_method", Some(json!(5)), json!({})),
        )
        .await;
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        assert_eq!(response_json(unknown).await["error"]["code"], -32601);

        let invalid_arguments = modern_http_request(
            "tools/call",
            Some(json!(6)),
            json!({"harness":"harness","name":"echo","arguments":{"unknown":"value"}}),
        );
        let rejected = mcp_streamable_post(State(app.clone()), invalid_arguments).await;
        let rejected = axum::body::to_bytes(rejected.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let event = String::from_utf8(rejected.to_vec()).unwrap();
        let payload = event
            .strip_prefix("event: message\ndata: ")
            .and_then(|value| value.strip_suffix("\n\n"))
            .unwrap();
        let rejected: Value = serde_json::from_str(payload).unwrap();
        assert_eq!(rejected["error"]["code"], -32602);

        let mut malformed_sentinel = modern_http_request(
            "tools/call",
            Some(json!(7)),
            json!({"harness":"harness","name":"echo","arguments":{"args":"literal"}}),
        );
        malformed_sentinel
            .headers_mut()
            .insert("mcp-name", HeaderValue::from_static("=?base64?not-valid?="));
        let rejected = mcp_streamable_post(State(app.clone()), malformed_sentinel).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(rejected).await["error"]["code"], -32020);

        let skill_manifest = dir.join("skill.yaml");
        std::fs::write(&skill_manifest, "skills:\n  - name: hidden\n    instr: hidden.md\nstages:\n  - name: work\n    desc: Test stage.\n    skills: [hidden]\n").unwrap();
        std::fs::write(dir.join("hidden.md"), "hidden skill").unwrap();
        let app_with_skill = App::build_mcp_router(&dir).unwrap();
        let listed = mcp_streamable_post(
            State(app_with_skill.clone()),
            modern_http_request("tools/list", Some(json!(8)), json!({"harness":"skill"})),
        )
        .await;
        let listed = response_json(listed).await;
        let tools = listed["result"]["tools"].as_array().unwrap();
        assert!(tools.iter().all(|tool| tool["name"] != "hidden"));
        let called = mcp_streamable_post(
            State(app_with_skill),
            modern_http_request(
                "tools/call",
                Some(json!(9)),
                json!({"harness":"skill","name":"hidden"}),
            ),
        )
        .await;
        let called = axum::body::to_bytes(called.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert!(
            String::from_utf8(called.to_vec())
                .unwrap()
                .contains("unknown tool")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn streamable_call_disconnect_cancels_tool_and_removes_partial_trace() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        let marker = dir.join("must-not-exist");
        let contents = String::from(
            "cmds:\n  - name: delayed\n    run: sh -c 'sleep 1; touch must-not-exist'\nstages:\n  - name: work\n    desc: Cancellation test.\n    calls: [delayed]\n",
        );
        std::fs::write(&manifest, contents).unwrap();
        let app = App::build_mcp_router(&dir).unwrap();
        let response = mcp_streamable_post(
            State(app),
            modern_http_request(
                "tools/call",
                Some(json!(42)),
                json!({"harness":"harness","name":"delayed","arguments":{}}),
            ),
        )
        .await;
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/event-stream"
        );
        let mut body = response.into_body().into_data_stream();
        let message_arrived = tokio::time::timeout(std::time::Duration::from_millis(100), async {
            while let Some(Ok(chunk)) = body.next().await {
                if String::from_utf8_lossy(&chunk).contains("event: message") {
                    return true;
                }
            }
            false
        })
        .await;
        assert!(message_arrived.is_err() || !message_arrived.unwrap());
        drop(body);
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        assert!(!marker.exists(), "disconnect must stop the running command");

        let traces = std::fs::read_dir(trace::traces_dir().unwrap()).unwrap();
        for entry in traces.flatten() {
            let file_name = entry.file_name();
            let Some(id) = file_name
                .to_str()
                .and_then(|name| name.strip_suffix(".yaml"))
            else {
                continue;
            };
            let Ok(entries) = trace::read_entries(id).await else {
                continue;
            };
            assert!(!entries.iter().any(|entry| matches!(entry,
                trace::Entry::Meta { harness_file, .. } if harness_file == &manifest.display().to_string()
            )), "cancelled tool call must not leave its partial trace");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn streamable_http_validates_required_metadata_and_json_rpc_ids() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "stages:\n  - name: work\n    desc: Test stage.\n",
        )
        .unwrap();
        let app = App::build_mcp_router(&dir).unwrap();

        let optional_client_info = rewrite_modern_request(
            modern_http_request("server/discover", Some(json!(1)), json!({})),
            |value| {
                value["params"]["_meta"]
                    .as_object_mut()
                    .unwrap()
                    .remove("io.modelcontextprotocol/clientInfo");
            },
        )
        .await;
        let accepted = mcp_streamable_post(State(app.clone()), optional_client_info).await;
        assert_eq!(accepted.status(), StatusCode::OK);
        assert_eq!(
            response_json(accepted).await["result"]["resultType"],
            "complete"
        );

        let missing_capabilities = rewrite_modern_request(
            modern_http_request("server/discover", Some(json!(2)), json!({})),
            |value| {
                value["params"]["_meta"]
                    .as_object_mut()
                    .unwrap()
                    .remove("io.modelcontextprotocol/clientCapabilities");
            },
        )
        .await;
        let rejected = mcp_streamable_post(State(app.clone()), missing_capabilities).await;
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(rejected).await["error"]["code"], -32602);

        let fractional_id = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("server/discover", Some(json!(1.5)), json!({})),
        )
        .await;
        assert_eq!(fractional_id.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(fractional_id).await["error"]["code"], -32600);

        let null_id = mcp_streamable_post(
            State(app),
            modern_http_request("server/discover", Some(Value::Null), json!({})),
        )
        .await;
        assert_eq!(null_id.status(), StatusCode::BAD_REQUEST);
        let null_id = response_json(null_id).await;
        assert_eq!(null_id["error"]["code"], -32600);
        assert!(null_id.get("id").is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn streamable_tools_list_paginates_catalogs_over_one_hundred_tools() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        let mut contents = String::from("cmds:\n");
        for index in 0..101 {
            contents.push_str(&format!(
                "  - name: tool-{index:03}\n    run: echo {index}\n"
            ));
        }
        contents.push_str("stages:\n  - name: work\n    desc: Pagination test.\n    calls:\n");
        for index in 0..101 {
            contents.push_str(&format!("      - tool-{index:03}\n"));
        }
        std::fs::write(&manifest, contents).unwrap();
        let app = App::build_mcp_router(&dir).unwrap();
        let first = mcp_streamable_post(
            State(app.clone()),
            modern_http_request("tools/list", Some(json!(1)), json!({"harness":"harness"})),
        )
        .await;
        let first = response_json(first).await;
        assert_eq!(first["result"]["tools"].as_array().unwrap().len(), 100);
        assert_eq!(first["result"]["cacheScope"], "public");
        let cursor = first["result"]["nextCursor"].as_str().unwrap();
        let second = mcp_streamable_post(
            State(app),
            modern_http_request(
                "tools/list",
                Some(json!(2)),
                json!({"harness":"harness","cursor":cursor}),
            ),
        )
        .await;
        let second = response_json(second).await;
        let tools = second["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], "tool-100");
        assert_eq!(tools[1]["name"], "transfer_to_work");
        assert!(second["result"].get("nextCursor").is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn stdio_uses_standard_mcp_handshake_and_tool_calls() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "cmds:\n  - name: echo\n    run: echo {args}\nstages:\n  - name: work\n    desc: Test stage.\n    calls: [echo]\n",
        )
        .unwrap();
        let harness = Arc::new(crate::harness::compile_for_mcp(&manifest).unwrap());
        let app = App::build(&manifest, harness).unwrap();
        let input = [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"args":"direct"}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"ping","params":{}}),
        ]
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
        let input = format!("{input}\n");
        let (mut input_client, input_server) = tokio::io::duplex(4096);
        let (output_server, mut output_client) = tokio::io::duplex(4096);
        input_client.write_all(input.as_bytes()).await.unwrap();
        input_client.shutdown().await.unwrap();
        drop(input_client);
        mcp_stdio_io(&app, input_server, output_server)
            .await
            .unwrap();
        let mut output = Vec::new();
        output_client.read_to_end(&mut output).await.unwrap();
        let lines = String::from_utf8(output).unwrap();
        let values = lines
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 4);
        assert_eq!(values[0]["id"], 1);
        assert_eq!(values[0]["result"]["protocolVersion"], "2025-11-25");
        assert_eq!(values[0]["result"]["serverInfo"]["name"], "uzda");
        assert_eq!(values[1]["id"], 2);
        assert!(
            values[1]["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == "echo")
        );
        assert_eq!(values[2]["id"], 3);
        assert_eq!(values[2]["result"]["content"][0]["text"], "direct\n");
        assert!(values[2]["result"]["_meta"]["trace_id"].is_string());
        assert_eq!(values[3]["id"], 4);
        assert_eq!(values[3]["result"], json!({}));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn stdio_accepts_modern_discovery_and_metadata_requests() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "stages:\n  - name: work\n    desc: Test stage.\n",
        )
        .unwrap();
        let harness = Arc::new(crate::harness::compile_for_mcp(&manifest).unwrap());
        let app = App::build(&manifest, harness).unwrap();
        let metadata = json!({
            "io.modelcontextprotocol/protocolVersion": MCP_CURRENT_VERSION,
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": {"name":"test","version":"1"}
        });
        let input = [
            json!({"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":metadata}}),
            json!({"jsonrpc":"2.0","id":2,"method":"ping","params":{"_meta":metadata}}),
            json!({"jsonrpc":"2.0","id":3,"method":"initialize","params":{"_meta":metadata}}),
            json!({"jsonrpc":"2.0","id":4,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2099-01-01","io.modelcontextprotocol/clientCapabilities":{}}}}),
        ]
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
        let (mut input_client, input_server) = tokio::io::duplex(4096);
        let (output_server, mut output_client) = tokio::io::duplex(4096);
        input_client
            .write_all(format!("{input}\n").as_bytes())
            .await
            .unwrap();
        input_client.shutdown().await.unwrap();
        mcp_stdio_io(&app, input_server, output_server)
            .await
            .unwrap();
        let mut output = Vec::new();
        output_client.read_to_end(&mut output).await.unwrap();
        let values = String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();

        assert_eq!(values.len(), 4);
        assert_eq!(
            values[0]["result"]["supportedVersions"][0],
            MCP_CURRENT_VERSION
        );
        assert_eq!(values[1]["result"]["resultType"], "complete");
        assert_eq!(values[2]["error"]["code"], -32601);
        assert_eq!(values[3]["error"]["code"], -32022);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn legacy_http_sse_opens_session_and_delivers_json_rpc_response() {
        let (dir, manifest) = temp_manifest("http://127.0.0.1:9/v1");
        std::fs::write(
            &manifest,
            "stages:\n  - name: work\n    desc: Test stage.\n",
        )
        .unwrap();
        let state = McpSseState {
            app: App::build_mcp_router(&dir).unwrap(),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        };
        let response = mcp_sse(State(state.clone())).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/event-stream"
        );
        let mut events = response.into_body().into_data_stream();
        let endpoint = tokio::time::timeout(std::time::Duration::from_secs(1), events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let endpoint = String::from_utf8(endpoint.to_vec()).unwrap();
        assert!(endpoint.starts_with("event: endpoint\ndata: /message?sessionId="));
        let session_id = endpoint
            .strip_prefix("event: endpoint\ndata: /message?sessionId=")
            .and_then(|value| value.strip_suffix("\n\n"))
            .unwrap();
        let accepted = mcp_sse_message(
            State(state.clone()),
            Query(McpSseQuery {
                session_id: session_id.to_owned(),
            }),
            HeaderMap::new(),
            Json(McpRequest {
                jsonrpc: "2.0".into(),
                id: Some(json!(7)),
                method: "ping".into(),
                params: json!({}),
            }),
        )
        .await;
        assert_eq!(accepted.status(), StatusCode::ACCEPTED);
        let message = tokio::time::timeout(std::time::Duration::from_secs(1), events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let message = String::from_utf8(message.to_vec()).unwrap();
        assert!(message.starts_with("event: message\ndata: {\"id\":7"));
        assert!(message.contains("\"result\":{}"));
        drop(events);
        assert!(state.sessions.lock().unwrap().is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn passthrough_streams_provider_bytes_and_records_request_and_response() {
        let provider = axum::Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                (
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n",
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let provider_task =
            tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
        let (dir, manifest) = temp_manifest(&endpoint);
        let app = App::build(&manifest, Arc::new(harness::compile(&manifest).unwrap())).unwrap();
        let response = passthrough(
            State(app),
            HeaderMap::new(),
            axum::body::Bytes::from_static(br#"{"model":"test-model","messages":[{"role":"user","content":"hello"}],"stream":true,"api_key":"do-not-trace"}"#),
        ).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        let id = response.headers()["x-uzda-trace-id"]
            .to_str()
            .unwrap()
            .to_owned();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
        let entries = trace::read_entries(&id).await.unwrap();
        assert!(
            matches!(&entries[1], trace::Entry::ProxyRequest(value) if value.get("api_key").is_none())
        );
        assert!(entries.iter().any(|entry| matches!(entry, trace::Entry::ProxyResponse(value) if value.get("bytes_hex").is_some())));
        tokio::fs::remove_file(trace::trace_path(id.as_str()).unwrap())
            .await
            .unwrap();
        std::fs::remove_dir_all(dir).unwrap();
        provider_task.abort();
    }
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
        HeaderValue::from_static("content-type, authorization, last-event-id, mcp-protocol-version, mcp-method, mcp-name, x-uzda-harness"),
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
    use super::{App, host_allowed, local_origin};

    #[test]
    fn router_registers_only_top_level_yaml_manifests() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!("uzda-router-{}-{nonce}", std::process::id()));
        std::fs::create_dir_all(root.join("nested")).unwrap();
        let source =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/chat/harness.yaml");
        std::fs::copy(source, root.join("alpha.yaml")).unwrap();
        std::fs::copy(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/chat/harness.yaml"),
            root.join("nested/ignored.yaml"),
        )
        .unwrap();
        let app = App::build_router(&root).unwrap();
        assert_eq!(app.harness_names(), ["alpha"]);
        assert!(app.default.is_none());
        let manifest = app.manifest_path(Some("alpha")).unwrap();
        assert_eq!(
            app.harness_for_trace(&manifest.display().to_string())
                .unwrap(),
            manifest
        );
        assert!(app.manifest_path(None).is_err());
        assert!(app.manifest_path(Some("nested/ignored.yaml")).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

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
            "http://localhost:3000",
            "http://127.0.0.1:8080",
            "http://[::1]:3000",
        ] {
            assert!(local_origin(origin), "{origin}");
        }
        for origin in [
            "null",
            "https://localhost.evil.example",
            "http://127.0.0.1.evil.example",
            "https://example.com",
            "http://localhost/path",
        ] {
            assert!(!local_origin(origin), "{origin}");
        }
    }
}
