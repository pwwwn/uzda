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
        target: String,
        tasks: String,
    },
    Candidate {
        id: String,
        parent: Option<String>,
        way: String,
        target_hash: String,
    },
    Run {
        candidate: String,
        task: String,
        seed: u32,
        status: String,
        usage: Usage,
    },
    Score {
        candidate: String,
        task: String,
        probe: String,
        metrics: std::collections::BTreeMap<String, f64>,
        score: f64,
        passed: bool,
    },
    Gate {
        candidate: String,
        gate: String,
        ok: bool,
        reason: String,
    },
    Decision {
        candidate: String,
        action: String,
        actor: String,
        reason: String,
    },
    Best {
        candidate: String,
        previous: Option<String>,
    },
    Done,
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
    let indented = body
        .lines()
        .enumerate()
        .map(|(i, line)| {
            if i == 0 {
                format!("- {line}")
            } else {
                format!("  {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    writeln!(f, "{indented}")?;
    f.sync_data()?;
    Ok(())
}
pub fn read(path: &Path) -> Result<Vec<Event>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(serde_saphyr::from_str(&std::fs::read_to_string(path)?)?)
}
