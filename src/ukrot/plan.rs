use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub harnesses: Vec<HarnessRef>,
    pub datasets: Vec<Dataset>,
    #[serde(default)]
    pub calcs: Vec<CalcSpec>,
    #[serde(default)]
    pub probes: Vec<Probe>,
    #[serde(default)]
    pub judges: Vec<Judge>,
    #[serde(default)]
    pub smiths: Vec<Smith>,
    #[serde(default)]
    pub sweeps: Vec<Sweep>,
    #[serde(default)]
    pub gates: Vec<Gate>,
    #[serde(default)]
    pub budget: Budget,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessRef {
    pub name: String,
    pub path: PathBuf,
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
    #[serde(skip)]
    pub dataset: String,
    pub input: String,
    #[serde(default)]
    pub expected: Option<Value>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub files: Vec<PathBuf>,
    #[serde(default)]
    pub budget: Option<TaskBudget>,
    #[serde(flatten)]
    pub fields: BTreeMap<String, Value>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskBudget {
    pub tokens: Option<u64>,
    pub wall: Option<f64>,
    pub turns: Option<u64>,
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
pub struct Judge {
    pub name: String,
    pub harness: PathBuf,
    #[serde(default)]
    pub labels: Option<PathBuf>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Smith {
    pub name: String,
    pub harness: PathBuf,
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sweep {
    pub name: String,
    pub patch: BTreeMap<String, String>,
    pub values: Vec<Value>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gate {
    pub name: String,
    pub checks: Vec<Check>,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    #[serde(default)]
    pub test: Option<String>,
    #[serde(default)]
    pub on: Option<String>,
    #[serde(default)]
    pub alpha: Option<f64>,
    #[serde(default)]
    pub min_delta: Option<f64>,
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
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
    #[serde(default)]
    pub wall: Option<f64>,
}
impl Plan {
    pub fn load(path: &Path) -> Result<(Self, PathBuf)> {
        let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
        let plan: Self = serde_saphyr::from_str(&text).context("parse ukrot manifest")?;
        let root = path.parent().unwrap_or(Path::new(".")).canonicalize()?;
        plan.validate(&root)?;
        Ok((plan, root))
    }
    pub fn validate(&self, root: &Path) -> Result<()> {
        if self.harnesses.is_empty() {
            bail!("harnesses must not be empty")
        }
        if self.datasets.is_empty() {
            bail!("datasets must not be empty")
        }
        if !self.harnesses.iter().any(|h| h.name == "base") {
            bail!("harnesses must contain base")
        }
        let mut ids = std::collections::BTreeSet::new();
        for ds in &self.datasets {
            if !ids.insert(&ds.name) {
                bail!("duplicate dataset {}", ds.name)
            }
            if !root.join(&ds.path).is_file() {
                bail!("dataset not found: {}", root.join(&ds.path).display())
            }
        }
        for h in &self.harnesses {
            if !root.join(&h.path).is_file() {
                bail!("harness not found: {}", root.join(&h.path).display())
            }
        }
        if self.budget.runs == Some(0) || self.budget.tokens == Some(0) {
            bail!("budget budget must be positive")
        }
        Ok(())
    }
    pub fn harness_path(&self, root: &Path, name: &str) -> Result<PathBuf> {
        self.harnesses
            .iter()
            .find(|h| h.name == name)
            .map(|h| root.join(&h.path))
            .with_context(|| format!("harness not found: {name}"))
    }
    pub fn tasks<'a>(
        &self,
        root: &Path,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<Task>> {
        let wanted: std::collections::BTreeSet<&str> = names.into_iter().collect();
        let mut out = Vec::new();
        for ds in &self.datasets {
            if !wanted.contains(ds.name.as_str()) {
                continue;
            }
            let text = std::fs::read_to_string(root.join(&ds.path))?;
            let mut tasks: Vec<Task> =
                serde_saphyr::from_str(&text).with_context(|| ds.path.display().to_string())?;
            for task in &mut tasks {
                task.dataset.clone_from(&ds.name);
            }
            out.append(&mut tasks);
        }
        let mut ids = std::collections::BTreeSet::new();
        for t in &out {
            let key = format!("{}/{}", t.dataset, t.id);
            if !ids.insert(key.clone()) {
                bail!("duplicate task {}", key)
            }
        }
        if out.is_empty() {
            bail!("selected datasets contain no tasks")
        }
        Ok(out)
    }
}
