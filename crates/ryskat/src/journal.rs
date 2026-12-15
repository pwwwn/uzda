use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Start {
        ts: String,
        manifest: String,
        target: String,
        datasets: Vec<String>,
    },
    Candidate {
        ts: String,
        id: String,
        parent: Option<String>,
        way: String,
        target_hash: String,
        #[serde(default)]
        change_hash: Option<String>,
    },
    Run {
        ts: String,
        candidate: String,
        task: String,
        seed: u32,
        status: String,
        usage: Usage,
    },
    Score {
        ts: String,
        candidate: String,
        task: String,
        seed: u32,
        metric: String,
        score: f64,
        passed: bool,
    },
    Gate {
        ts: String,
        candidate: String,
        gate: String,
        check: usize,
        ok: bool,
        reason: String,
    },
    Decision {
        ts: String,
        candidate: String,
        action: String,
        actor: String,
        reason: String,
    },
    Best {
        ts: String,
        candidate: String,
        previous: Option<String>,
    },
    BudgetCheck {
        ts: String,
        runs: u64,
        tokens: u64,
        patience: u64,
        action: String,
    },
    HoldoutCheck {
        ts: String,
        candidate: String,
        holdout_score: f64,
        select_score: f64,
        overfitting: String,
    },
    Interrupt {
        ts: String,
        reason: String,
    },
    Resume {
        ts: String,
        from: String,
    },
    Error {
        ts: String,
        candidate: Option<String>,
        task: Option<String>,
        error: String,
    },
    Done {
        ts: String,
        best: Option<String>,
        total_runs: u64,
        total_tokens: Option<u64>,
        total_time: f64,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Usage {
    pub tokens: Option<u64>,
    pub wall: f64,
    pub tool_calls: Option<u64>,
}
pub fn append(path: &Path, event: &Event) -> Result<()> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    let text = serde_saphyr::to_string(event).context("serialize journal event")?;
    let body = text.trim_start_matches("---\n").trim_end();
    let mut lines = body.lines();
    if let Some(first) = lines.next() {
        writeln!(f, "- {first}")?;
        for line in lines {
            writeln!(f, "  {line}")?;
        }
    }
    f.sync_data()?;
    Ok(())
}
pub fn read(path: &Path) -> Result<Vec<Event>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(serde_saphyr::from_str(&std::fs::read_to_string(path)?)?)
}
