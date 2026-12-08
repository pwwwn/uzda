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
use std::time::Instant;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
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
    #[serde(alias = "turns")]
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
    let dir = std::env::temp_dir().join(format!("uzda-manezh-v1-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&dir)
        .with_context(|| format!("create trace directory {}", dir.display()))?;
    Ok(dir)
}

/// Run one manifest in an isolated child process and return its JSON summary
/// together with the complete YAML trace.  A timeout or SIGINT/SIGTERM drops
/// the wait future; `kill_on_drop(true)` then terminates the child.
pub async fn execute(
    uzda: &Path,
    target: &Path,
    input: &str,
    timeout: Duration,
) -> Result<(Run, String)> {
    let dir = trace_dir()?;
    let started = Instant::now();
    let mut child = Command::new(uzda);
    child
        .arg("run")
        .arg(target)
        .arg("--json")
        .arg("--quiet")
        .env("UZDA_TRACE_DIR", &dir)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);

    let mut child = child
        .spawn()
        .with_context(|| format!("spawn {}", uzda.display()))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(input.as_bytes())
            .await
            .context("write run query")?;
        // Closing stdin tells the child that the complete query is available.
        drop(stdin);
    }

    let output = tokio::select! {
        result = tokio::time::timeout(timeout, child.wait_with_output()) => {
            match result {
                Ok(result) => result.context("wait for uzda")?,
                Err(_) => {
                    let wall = started.elapsed().as_secs_f64();
                    let run = Run { status: RunStatus::Timeout, answer: None, steps: None, tokens: None, wall, reason: Some("timeout".into()) };
                    let _ = std::fs::remove_dir_all(&dir);
                    return Ok((run, String::new()));
                }
            }
        }
        _ = tokio::signal::ctrl_c() => {
            let wall = started.elapsed().as_secs_f64();
            let run = Run { status: RunStatus::Timeout, answer: None, steps: None, tokens: None, wall, reason: Some("interrupted".into()) };
            let _ = std::fs::remove_dir_all(&dir);
            return Ok((run, String::new()));
        },
    };

    let wall = started.elapsed().as_secs_f64();
    let stdout = String::from_utf8(output.stdout).context("uzda JSON is not UTF-8")?;
    let child_result: ChildResponse = serde_json::from_str(stdout.trim())
        .with_context(|| format!("parse uzda --json response: {}", stdout.trim()))?;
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
    let _ = std::fs::remove_dir_all(&dir);
    if !output.status.success() && matches!(run.status, RunStatus::Ok) {
        bail!("uzda exited unsuccessfully");
    }
    Ok((run, trace))
}

/// Execute through the shared Uzda library. This is the default Manezh path;
/// the subprocess runner remains available for process isolation and compatibility.
pub async fn execute_in_process(
    target: &Path,
    input: &str,
    timeout: Duration,
) -> Result<(Run, String)> {
    let started = Instant::now();
    let result = tokio::time::timeout(timeout, uzda::engine::run(target, input.to_owned()))
        .await
        .map_err(|_| anyhow::anyhow!("timeout"))??;
    let trace_path = uzda::trace::trace_path(&result.trace_id)
        .map_err(|e| anyhow::anyhow!("locate trace: {e:?}"))?;
    let trace = tokio::fs::read_to_string(&trace_path)
        .await
        .with_context(|| format!("read trace {}", trace_path.display()))?;
    let run = Run {
        status: match result.status {
            uzda::engine::Status::Ok => RunStatus::Ok,
            uzda::engine::Status::Failed => RunStatus::Failed,
        },
        answer: result.answer,
        steps: Some(result.turns),
        tokens: None,
        wall: started.elapsed().as_secs_f64(),
        reason: (result.status == uzda::engine::Status::Failed).then_some(result.message),
    };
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
