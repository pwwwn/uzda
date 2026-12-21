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

pub async fn sessions(State(app): State<App>) -> Json<Value> {
    let ids: Vec<String> = crate::lock(&app.rig.live).keys().cloned().collect();
    Json(json!({"active": ids}))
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

#[derive(Deserialize)]
struct McpRequest {
    jsonrpc: String,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

async fn mcp(
    State(app): State<App>,
    headers: HeaderMap,
    Json(mut request): Json<McpRequest>,
) -> Response {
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
                "protocolVersion": request.params.get("protocolVersion").and_then(Value::as_str).unwrap_or("2024-11-05"),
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
                        if !harness.stages.values().any(|candidate| candidate.tools.contains_key(name) || candidate.reqs.contains_key(name) || candidate.skills.contains_key(name)) {
                            continue;
                        }
                        discovered.entry(name.to_owned()).or_insert_with(|| json!({
                            "name": name,
                            "description": function.get("description").cloned().unwrap_or(Value::String(String::new())),
                            "inputSchema": function.get("parameters").cloned().unwrap_or(json!({"type":"object"}))
                        }));
                    }
                }
                Ok(json!({"tools": discovered.into_values().collect::<Vec<_>>() }))
            }
            "tools/call" => mcp_call(&app, &request.params).await,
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

async fn mcp_call(app: &App, params: &Value) -> Result<Value, (i32, String)> {
    let harness_name = params.get("harness").and_then(Value::as_str);
    let harness = app.harness(harness_name).await.map_err(|e| (-32000, e))?;
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or((-32602, "tools/call requires name".into()))?;
    if !harness.stages.values().any(|stage| {
        stage.tools.contains_key(name)
            || stage.reqs.contains_key(name)
            || stage.skills.contains_key(name)
    }) {
        return Err((-32602, format!("unknown tool {name:?}")));
    }
    let args = match params.get("arguments") {
        None | Some(Value::Null) => Default::default(),
        Some(Value::Object(args)) => args.clone(),
        Some(_) => return Err((-32602, "tools/call arguments must be an object".into())),
    };
    let mut stage_names = harness.stages.keys().collect::<Vec<_>>();
    stage_names.sort();
    let default_stage = stage_names
        .into_iter()
        .find(|stage_name| {
            let stage = &harness.stages[*stage_name];
            stage.tools.contains_key(name)
                || stage.reqs.contains_key(name)
                || stage.skills.contains_key(name)
        })
        .cloned()
        .unwrap_or_else(|| harness.start.clone());
    let stage_name = params
        .get("stage")
        .and_then(Value::as_str)
        .unwrap_or(&default_stage)
        .to_owned();
    let manifest = app.manifest_path(harness_name).map_err(|e| (-32000, e))?;
    let mut trace = Trace::create()
        .await
        .map_err(|e| (-32000, format!("{e:?}")))?;
    trace
        .push(trace_meta(&manifest))
        .await
        .map_err(|e| (-32000, e.to_string()))?;
    trace
        .push(trace::Entry::Call(trace::CallRecord::Structured {
            name: name.to_owned(),
            args: Value::Object(args.clone()),
        }))
        .await
        .map_err(|e| (-32000, e.to_string()))?;
    let call = crate::exec::Call {
        name: name.to_owned(),
        args: args.clone(),
        trace_args: Value::Object(args.clone()),
        err: None,
    };
    let outcome = crate::exec::execute(
        app.rig.tool_gate.clone(),
        harness.clone(),
        app.rig.req_http.clone(),
        stage_name,
        call,
        None,
    )
    .await;

    trace
        .push(trace::Entry::Result(trace::ResultRecord::from_status(
            name.to_owned(),
            outcome.status.clone(),
            outcome.text.clone(),
        )))
        .await
        .map_err(|e| (-32000, e.to_string()))?;
    let is_error = matches!(
        outcome.status.as_str(),
        "warn" | "timeout" | "dns_error" | "not_json" | "redirect_blocked" | "rows_not_array"
    ) || outcome
        .status
        .parse::<u16>()
        .is_ok_and(|code| (1..100).contains(&code));
    Ok(
        json!({"content":[{"type":"text","text":outcome.text}], "isError":is_error, "_meta":{"trace_id":trace.id}}),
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
mod protocol_mode_tests {
    use super::*;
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
        tokio::fs::remove_file(trace::trace_path(id).unwrap())
            .await
            .unwrap();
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
