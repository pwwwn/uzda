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
mod netmock;

// ===== Runtime budgets =====
//
// Every hard limit lives here so the blast radius of one number is visible in
// one place. Each constant notes what it protects against.
mod budget;

// ===== Errors: one vocabulary for the whole HTTP boundary =====
mod fail;

// ===== YAML emission =====
mod yaml;

// ===== File includes =====
mod include;

// ===== Manifest =====
mod manifest;
mod req;

// ===== Trace =====
mod trace;

// ===== Harness =====
mod harness;

// ===== argv =====
mod argv;

// ===== pattern: a small regex subset for parameter validation =====
//
// JSON-schema `pattern` needs a matcher and no new crates are allowed. This
// supports the common subset: literals, `.`, character classes, escapes
// (`\d \D \w \W \s \S`), `^`/`$` anchors and `? * + {m} {m,} {m,n}`. Groups
// and alternation are rejected at compile time so an unsupported pattern fails
// loudly instead of matching incorrectly.
mod pattern;

// ===== exec =====
mod exec;

// ===== model =====
mod model;

// ===== session =====
mod loop_detector;
mod session;

// ===== api =====
mod api;

// ===== cli =====
mod cli;

pub fn run_cli_entry() -> Result<(), Box<dyn std::error::Error>> {
    match cli::parse() {
        Ok(cli::Command::Help) => {
            write_stdout(cli::help().as_bytes())?;
            Ok(())
        }
        Ok(cli::Command::Version) => {
            write_stdout(format!("uzda {}\n", env!("CARGO_PKG_VERSION")).as_bytes())?;
            Ok(())
        }
        Ok(cli::Command::Serve { path, mode }) => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(serve(path, mode)),
        Ok(cli::Command::Mcp {
            path,
            transport,
            addr,
        }) => local_runtime()?.block_on(serve_mcp(path, transport, addr)),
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
            script,
            loop_recovery,
        }) => local_runtime()?.block_on(run_cli(
            manifest,
            query,
            json,
            verbose,
            quiet,
            script,
            loop_recovery,
        )),
        Ok(cli::Command::Chat {
            manifest,
            resume,
            initial,
            no_color,
            text,
            loop_recovery,
        }) => local_runtime()?.block_on(chat_cli(
            manifest,
            resume,
            initial,
            no_color,
            text,
            loop_recovery,
        )),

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

#[cfg(test)]
#[allow(deprecated)]
pub(crate) fn install_ring_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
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

#[allow(deprecated)]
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
            .tls_backend_preconfigured(tls.clone())
            .connect_timeout(budget::CONNECT_TIMEOUT)
            .build()?,
        req_http: reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .connect_timeout(budget::CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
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
        run_script(manifest, vec![query.into()]).await
    }

    pub async fn run_with_loop_recovery(manifest: &Path, query: impl Into<String>) -> Result<Run> {
        run_script_with_loop_recovery(manifest, vec![query.into()]).await
    }

    pub async fn run_script(manifest: &Path, turns: Vec<String>) -> Result<Run> {
        run_script_inner(manifest, turns, false).await
    }

    pub async fn run_script_with_loop_recovery(manifest: &Path, turns: Vec<String>) -> Result<Run> {
        run_script_inner(manifest, turns, true).await
    }

    async fn run_script_inner(
        manifest: &Path,
        turns: Vec<String>,
        loop_recovery: bool,
    ) -> Result<Run> {
        anyhow::ensure!(
            !turns.is_empty(),
            "script must contain at least one user turn"
        );
        let harness = Arc::new(crate::harness::compile(manifest).context("compile harness")?);
        let trace = crate::trace::Trace::create()
            .await
            .map_err(|e| anyhow::anyhow!("create trace: {e:?}"))?;
        let trace_id = trace.id.clone();
        let rig = crate::make_rig().map_err(|e| anyhow::anyhow!("create rig: {e}"))?;
        let mut turns = turns.into_iter();
        let first = turns.next().expect("non-empty script checked");
        let mut session = crate::session::Session::new(rig, harness, trace, first, None)
            .map_err(|e| anyhow::anyhow!("create session: {e:?}"))?;
        session = session.with_loop_recovery(loop_recovery);
        let (result, trace) = session.run_script_with_trace(turns.collect()).await;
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
    loop_recovery: bool,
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
        let trace_comment = path
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .unwrap_or("unknown")
            .to_owned();
        let code = cli::chat::run(
            make_rig()?,
            harness,
            trace,
            initial,
            cli::chat::Options {
                color,
                text,
                loop_recovery,
                trace_comment,
            },
        )
        .await?;
        if code != 0 {
            std::process::exit(code);
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (harness, resume, initial, color, text, loop_recovery);
        Err("chat requires a Unix terminal".into())
    }
}

async fn run_cli(
    manifest_path: Option<std::path::PathBuf>,
    words: Vec<String>,
    json: bool,
    verbose: bool,
    quiet: bool,
    script: bool,
    loop_recovery: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::io::{IsTerminal, Read};
    let path = manifest(manifest_path).unwrap_or_else(|e| exit_with_error(2, &e.to_string()));
    let stdin_tty = std::io::stdin().is_terminal();
    let mut query = words.join(" ");
    let mut script_turns = None;
    if script {
        if stdin_tty || !query.is_empty() {
            exit_with_error(
                2,
                "--script requires a JSON array on stdin and no query arguments",
            );
        }
        let mut input = Vec::new();
        std::io::stdin()
            .lock()
            .take((budget::MAX_QUERY + 1) as u64)
            .read_to_end(&mut input)?;
        if input.len() > budget::MAX_QUERY {
            exit_with_error(2, "script input is too large");
        }
        let turns: Vec<String> = serde_json::from_slice(&input).unwrap_or_else(|error| {
            exit_with_error(
                2,
                &format!("script must be a JSON array of strings: {error}"),
            )
        });
        if turns.is_empty()
            || turns
                .iter()
                .any(|turn| turn.trim().is_empty() || turn.len() > budget::MAX_QUERY)
        {
            exit_with_error(
                2,
                "script must contain non-empty user turns within the query limit",
            );
        }
        query = turns[0].clone();
        script_turns = Some(
            turns
                .into_iter()
                .skip(1)
                .collect::<std::collections::VecDeque<_>>(),
        );
    }
    if query == "-" || (query.is_empty() && !stdin_tty && !script) {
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
        .map_err(|e| format!("session: {e:?}"))?
        .with_loop_recovery(loop_recovery);
    let stop = session
        .stop_handle()
        .ok_or_else(|| "run is not registered".to_string())?;
    let text = (!json).then(session::TextStream::default);
    type Turn = std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(session::RunResult, trace::Trace), tokio::task::JoinError>,
                >,
        >,
    >;
    let turn: Turn = if let Some(turns) = script_turns {
        Box::pin(async move {
            Ok(session
                .run_script_with_trace(turns.into_iter().collect())
                .await)
        })
    } else {
        Box::pin(cli::terminal_turn(session, verbose, quiet, text))
    };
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
        End::ModelDown | End::LoopDetected | End::TraceError => 1,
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

async fn serve(
    path: std::path::PathBuf,
    mode: cli::ServeMode,
) -> Result<(), Box<dyn std::error::Error>> {
    use axum::{
        Router, middleware,
        routing::{get, post},
    };
    let path = std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let app = if path.is_dir() {
        api::App::build_router(&path)?
    } else {
        let harness = std::sync::Arc::new(harness::compile(&path)?);
        api::App::build(&path, harness)?
    };
    let router = match mode {
        cli::ServeMode::Api => Router::new()
            .route("/", get(api::ui))
            .route("/health", get(|| async { "ok" }))
            .route("/harnesses", get(api::harnesses))
            .route("/traces", get(api::traces))
            .route("/trace/{id}", get(api::trace_view))
            .route("/dump/{id}", get(api::dump))
            .route("/events/{id}", get(api::events))
            .route("/run", post(api::run))
            .route("/run/{id}", post(api::resume))
            .route("/say", post(api::say))
            .route("/stop/{id}", post(api::stop))
            .layer(middleware::from_fn_with_state(app.clone(), api::guard))
            .with_state(app.clone()),
        cli::ServeMode::Passthrough => api::passthrough_router(app.clone()),
    };
    let addr = std::env::var("UZDA_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let bound = listener.local_addr()?;
    if !bound.ip().is_loopback() {
        return Err(format!("Uzda only binds to a loopback address; refusing {bound}").into());
    }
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

async fn serve_mcp(
    path: std::path::PathBuf,
    transport: cli::McpTransport,
    addr: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let path = std::fs::canonicalize(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let app = if path.is_dir() {
        api::App::build_mcp_router(&path)?
    } else {
        let harness = std::sync::Arc::new(harness::compile_for_mcp(&path)?);
        api::App::build(&path, harness)?
    };
    if transport == cli::McpTransport::Stdio {
        return api::mcp_stdio(app).await.map_err(Into::into);
    }
    let router = match transport {
        cli::McpTransport::Stdio => unreachable!(),
        cli::McpTransport::StreamableHttp => api::mcp_streamable_http_router(app.clone()),
        cli::McpTransport::HttpJsonRpc => api::mcp_router(app.clone()),
        cli::McpTransport::HttpSse => api::mcp_sse_router(app.clone()),
    };
    let addr = addr
        .or_else(|| std::env::var("UZDA_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let bound = listener.local_addr()?;
    if !bound.ip().is_loopback() {
        return Err(format!("Uzda only binds to a loopback address; refusing {bound}").into());
    }
    eprintln!("uzda MCP ({transport:?}) -> {addr}");
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown = app.clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            #[cfg(unix)]
            let signal = tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                _ = term.recv() => Ok(()),
            };
            #[cfg(not(unix))]
            let signal = tokio::signal::ctrl_c().await;
            if let Err(error) = signal {
                eprintln!("shutdown signal: {error}");
            }
            shutdown.request_shutdown();
        })
        .await?;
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
            reqs: HashMap::new(),
            skills: HashMap::new(),
            next: Vec::new(),
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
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
        crate::install_ring_provider();
        use crate::exec::{self, Call};
        use crate::harness::{Harness, History, Stage};
        use std::{collections::HashMap, sync::Arc};
        let stage = Stage {
            system: String::new(),
            schemas: Vec::new(),
            tools: HashMap::new(),
            reqs: HashMap::new(),
            skills: HashMap::from([("review".into(), "Cargo.toml".into())]),
            next: Vec::new(),
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: "default".into(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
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
        let result = exec::execute(
            gate.clone(),
            harness.clone(),
            reqwest::Client::new(),
            "default".into(),
            call,
            None,
        )
        .await;
        assert_eq!(result.status, "ok");
        assert_eq!(result.text, "skill activated: review");
        let call = Call {
            name: "review".into(),
            args: serde_json::Map::from_iter([("extra".into(), serde_json::json!(1))]),
            trace_args: serde_json::json!({"extra": 1}),
            err: None,
        };
        let result = exec::execute(
            gate,
            harness,
            reqwest::Client::new(),
            "default".into(),
            call,
            None,
        )
        .await;
        assert_eq!(result.status, "warn");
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
