use anyhow::Result;
use serde::Serialize;
use std::path::Path;

#[allow(dead_code)]
#[derive(Debug, Serialize)]
#[serde(tag = "event")]
pub enum Event {
    Started { technique: String },
    Planned,
    Prepared { records: usize },
    Engine { command: String, code: Option<i32> },
    Artifact { path: String },
    Failed { message: String },
}

pub fn append(path: &Path, event: &Event) -> Result<()> {
    let mut events: Vec<serde_json::Value> = if path.is_file() {
        serde_saphyr::from_str(&std::fs::read_to_string(path)?)?
    } else {
        Vec::new()
    };
    events.push(serde_json::to_value(event)?);
    std::fs::write(path, serde_saphyr::to_string(&events)?)?;
    Ok(())
}
