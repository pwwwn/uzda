//! Process runner for the `uzda run --json` protocol.
//!
//! The child receives the query on stdin.  It is deliberately not put in argv:
//! queries may contain option-looking text and must never become command-line
//! options.  The child is run quietly, while its trace is isolated through
//! `UZDA_TRACE_DIR`; HOME is left untouched because providers and tools use it.
//!
//! The runtime seed is not changed here.  The cache namespace used by callers
//! remains the fixed `v1` namespace; changing it would silently change runtime
//! behavior and reproducibility.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Ok,
    Failed,
    Timeout,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Run {
    pub status: RunStatus,
    pub answer: Option<String>,
    pub steps: Option<u64>,
    pub tokens: Option<u64>,
    pub wall: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Deserialize)]
struct ChildResponse {
    #[serde(default)]
    ok: Option<bool>,
    answer: Option<String>,
    steps: Option<u64>,
    tokens: Option<u64>,
    total_tokens: Option<u64>,
    usage: Option<Usage>,
    reason: Option<String>,
    message: Option<String>,
    trace_id: Option<String>,
}

#[derive(Deserialize)]
struct Usage {
    total_tokens: Option<u64>,
}

fn trace_dir() -> Result<PathBuf> {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = crate::state_dir()?
        .join("traces")
        .join(format!("run-{}-{stamp}", std::process::id()));
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("create trace directory {}", dir.display()))?;
    Ok(dir)
}

/// Run one manifest in an isolated child process and return its JSON summary
/// together with the complete YAML trace. A timeout or SIGINT drops
/// the wait future; `kill_on_drop(true)` then terminates the child.
pub async fn execute(
    uzda: &Path,
    target: &Path,
    input: &str,
    timeout: Duration,
    last_interrupt: &mut Option<Instant>,
) -> Result<(Run, String)> {
    execute_inner(
        uzda,
        target,
        input.as_bytes().to_vec(),
        false,
        timeout,
        last_interrupt,
    )
    .await
}

pub async fn execute_script(
    uzda: &Path,
    target: &Path,
    turns: &[String],
    timeout: Duration,
    last_interrupt: &mut Option<Instant>,
) -> Result<(Run, String)> {
    let input = serde_json::to_vec(turns)?;
    execute_inner(uzda, target, input, true, timeout, last_interrupt).await
}

async fn execute_inner(
    uzda: &Path,
    target: &Path,
    input: Vec<u8>,
    script: bool,
    timeout: Duration,
    last_interrupt: &mut Option<Instant>,
) -> Result<(Run, String)> {
    struct TraceDir(PathBuf);
    impl Drop for TraceDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let cleanup = TraceDir(trace_dir()?);
    let dir = &cleanup.0;
    let started = Instant::now();
    let mut child = Command::new(uzda);
    child.arg("run").arg(target).arg("--json").arg("--quiet");
    if script {
        child.arg("--script");
    }
    child
        .env("UZDA_TRACE_DIR", dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);

    if let Some(key) = std::env::var_os("PROVIDER_API_KEY").filter(|key| !key.is_empty()) {
        child.env("UZDA_API_KEY", key);
    }
    let mut child = child
        .spawn()
        .with_context(|| format!("spawn {}", uzda.display()))?;
    let stdin = child.stdin.take();
    let exchange = async move {
        // Drain output while writing stdin: a child can fill its output pipe
        // before consuming the entire query.
        let write = async {
            if let Some(mut stdin) = stdin {
                stdin.write_all(&input).await.context("write run query")?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let wait = async { child.wait_with_output().await.context("wait for uzda") };
        let (output, written) = tokio::join!(wait, write);
        let output = output?;
        // Preserve the child's diagnostics when it exited before reading stdin.
        if output.status.success() {
            written?;
        }
        Ok::<_, anyhow::Error>(output)
    };
    let output = tokio::select! {
        result = tokio::time::timeout(timeout.saturating_sub(started.elapsed()), exchange) => {
            match result {
                Ok(result) => result?,
                Err(_) => {
                    let wall = started.elapsed().as_secs_f64();
                    let run = Run { status: RunStatus::Timeout, answer: None, steps: None, tokens: None, wall, reason: Some("timeout".into()) };
                    return Ok((run, String::new()));
                }
            }
        }
        _ = tokio::signal::ctrl_c() => {
            let wall = started.elapsed().as_secs_f64();
            let reason = if last_interrupt.replace(Instant::now()).is_some_and(|previous| {
                previous.elapsed() <= Duration::from_secs(1)
            }) {
                "abort"
            } else {
                "interrupted"
            };
            let run = Run { status: RunStatus::Timeout, answer: None, steps: None, tokens: None, wall, reason: Some(reason.into()) };
            return Ok((run, String::new()));
        },
    };

    let wall = started.elapsed().as_secs_f64();
    let stdout = String::from_utf8(output.stdout).context("uzda JSON is not UTF-8")?;
    let child_result: ChildResponse = serde_json::from_str(stdout.trim()).with_context(|| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail: String = stderr.trim().chars().take(2000).collect();
        format!("invalid uzda run summary ({}): {detail}", output.status)
    })?;
    let ok = child_result.ok.unwrap_or(output.status.success());
    let reason = child_result.reason.or(child_result.message);
    let run = Run {
        status: if ok { RunStatus::Ok } else { RunStatus::Failed },
        answer: child_result.answer,
        steps: child_result.steps,
        tokens: child_result
            .tokens
            .or(child_result.total_tokens)
            .or_else(|| child_result.usage.and_then(|usage| usage.total_tokens)),
        wall,
        reason,
    };

    let trace = match child_result.trace_id {
        Some(id) => {
            let path = dir.join(format!("{id}.yaml"));
            std::fs::read_to_string(&path)
                .with_context(|| format!("read trace {}", path.display()))?
        }
        None => String::new(),
    };
    if !output.status.success() && matches!(run.status, RunStatus::Ok) {
        bail!("uzda exited unsuccessfully");
    }
    Ok((run, trace))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_serializes_as_protocol_values() {
        assert_eq!(serde_json::to_string(&RunStatus::Ok).unwrap(), "\"ok\"");
        assert_eq!(
            serde_json::to_string(&RunStatus::Timeout).unwrap(),
            "\"timeout\""
        );
    }
}
