use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub target: PathBuf,
    #[serde(default)]
    pub datasets: Vec<Dataset>,
    #[serde(default)]
    pub calcs: Vec<CalcSpec>,
    #[serde(default)]
    pub probes: Vec<Probe>,
    #[serde(default)]
    pub gates: Vec<GateSpec>,
    #[serde(default)]
    pub budget: Budget,
    #[serde(default)]
    pub sweeps: Vec<Sweep>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dataset {
    pub name: String,
    pub path: PathBuf,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub id: String,
    pub input: String,
    #[serde(default)]
    pub expected: Value,
    #[serde(flatten)]
    pub fields: BTreeMap<String, Value>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalcSpec {
    pub name: String,
    pub probe: String,
    #[serde(default)]
    pub field: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    pub name: String,
    pub run: PathBuf,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateSpec {
    pub name: String,
    #[serde(default)]
    pub test: Option<String>,
    #[serde(default)]
    pub on: Option<String>,
    #[serde(default)]
    pub alpha: Option<f64>,
    #[serde(default)]
    pub min_delta: Option<f64>,
    #[serde(default)]
    pub max_lost: Option<u64>,
    #[serde(default)]
    pub max_ratio: Option<f64>,
}
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    #[serde(default)]
    pub runs: Option<u64>,
    #[serde(default)]
    pub tokens: Option<u64>,
    #[serde(default)]
    pub patience: Option<u64>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sweep {
    pub name: String,
    pub at: String,
    pub values: Vec<Value>,
}
impl Plan {
    pub fn load(path: &Path) -> Result<(Self, PathBuf)> {
        let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
        let p: Self = serde_saphyr::from_str(&text)?;
        let root = path.parent().unwrap_or(Path::new(".")).canonicalize()?;
        Ok((p, root))
    }
    pub fn target_path(&self, root: &Path) -> PathBuf {
        root.join(&self.target)
    }
    pub fn tasks(&self, root: &Path) -> Result<Vec<Task>> {
        let mut out = Vec::new();
        for ds in &self.datasets {
            if ds.name != "train" && ds.name != "select" {
                continue;
            }
            let path = root.join(&ds.path);
            let text =
                std::fs::read_to_string(&path).with_context(|| path.display().to_string())?;
            let mut ts: Vec<Task> = serde_saphyr::from_str(&text)?;
            out.append(&mut ts);
        }
        if out.is_empty() {
            bail!("plan has no train/select tasks")
        }
        Ok(out)
    }
}
