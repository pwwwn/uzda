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
        let (trace_args, args, err) = match serde_json::from_str::<Value>(&tc.function.arguments) {
            Ok(Value::Object(m)) => (Value::Object(m.clone()), m, None),
            Ok(value) => (
                serde_json::json!({"raw": value}),
                Map::new(),
                Some("arguments: expected an object".to_owned()),
            ),
            Err(e) => (
                serde_json::json!({"raw": tc.function.arguments}),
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
    pub status: String,
}

impl Outcome {
    pub fn err(text: String) -> Outcome {
        let status = if text.starts_with("timeout ") {
            "timeout"
        } else {
            "warn"
        };
        Outcome {
            text,
            status: status.into(),
        }
    }

    pub fn ok(text: String) -> Outcome {
        Outcome {
            text,
            status: "ok".into(),
        }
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
            if self.code.is_none() {
                format!("killed: {body}")
            } else {
                body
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
    async fn native_http_tool_dispatch_preserves_http_status() {
        use crate::{
            harness::{Harness, History, Stage},
            manifest::{Kind, Param},
        };
        use axum::{Router, http::StatusCode, routing::get};
        use std::{collections::HashMap, sync::Arc};

        crate::install_ring_provider();
        let app = Router::new().route(
            "/lookup",
            get(|| async { (StatusCode::NOT_FOUND, "missing") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/lookup", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let req = crate::req::tests::for_test(
            reqwest::Method::GET,
            endpoint,
            vec![Param {
                name: "query".into(),
                desc: String::new(),
                kind: Kind::Str,
                required: true,
                default: None,
                enum_values: None,
                pattern: None,
                max_length: None,
            }],
        );
        let stage = Stage {
            system: String::new(),
            schemas: vec![],
            tools: HashMap::new(),
            reqs: HashMap::from([("lookup".into(), req)]),
            skills: HashMap::new(),
            next: vec![],
            history: History::default(),
            model: None,
            endpoint: String::new(),
            params: Default::default(),
        };
        let harness = Arc::new(Harness {
            dir: Default::default(),
            endpoint: String::new(),
            model: String::new(),
            key: String::new(),
            params: Default::default(),
            loop_normalization: true,
            budget: Default::default(),
            start: "default".into(),
            stages: HashMap::from([("default".into(), stage)]),
        });
        let call = Call {
            name: "lookup".into(),
            args: Map::from_iter([("query".into(), serde_json::json!("x"))]),
            trace_args: serde_json::json!({"query":"x"}),
            err: None,
        };
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let result = execute(
            Arc::new(Semaphore::new(1)),
            harness,
            client,
            "default".into(),
            call,
            None,
        )
        .await;
        assert_eq!(result.status, "404");
        assert_eq!(result.text, "missing");
        server.abort();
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
        for (script, expected_status) in [
            ("(printf failure >&2; false) | true", "1"),
            ("printf warning >&2; true", "0"),
        ] {
            let call = Call::parse(ToolCall {
                function: crate::model::Function {
                    name: "run".into(),
                    arguments: serde_json::json!({"args": script}).to_string(),
                },
            });
            let result = run_tool(Path::new("."), &tool, &call, None).await;
            assert_eq!(result.status, expected_status, "{}", result.text);
            assert!(result.text.contains(if script.contains("warning") {
                "warning"
            } else {
                "failure"
            }));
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
            let status = if out.cut {
                "warn".into()
            } else {
                out.code
                    .map_or_else(|| "warn".into(), |code| code.to_string())
            };
            Outcome {
                text: out.render(),
                status,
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
    http: reqwest::Client,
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
    if let Some(req) = st.reqs.get(&call.name) {
        let Ok(_permit) = tool_gate.acquire().await else {
            return Outcome::err("tool queue closed".to_string());
        };
        let result = req.execute(&http, &call.args).await;
        return Outcome {
            text: result.output,
            status: result.status,
        };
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
