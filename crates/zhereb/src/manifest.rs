use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_saphyr::from_str;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    #[serde(default)]
    pub src: Vec<Source>,
    #[serde(default)]
    pub stages: Vec<Stage>,
    #[serde(default)]
    pub smiths: Vec<Smith>,
    #[serde(default)]
    pub policy: Policy,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub name: String,
    pub path: PathBuf,
    pub schema: Option<Value>,
    pub on_invalid: Option<String>,
    pub pin: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub wall: Option<u64>,
    pub store: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    pub name: String,
    pub from: Vec<String>,
    pub filter: Option<BTreeMap<String, Value>>,
    pub dedup: Option<Vec<String>>,
    pub part: Option<Part>,
    pub take: Option<String>,
    pub pair: Option<Pair>,
    pub format: Option<String>,
    pub exec: Option<String>,
    pub smith: Option<String>,
    pub to: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Smith {
    pub name: String,
    pub harness: PathBuf,
    pub schema: Value,
    #[serde(default = "default_smith_timeout")]
    pub timeout: u64,
}

fn default_smith_timeout() -> u64 {
    120
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Part {
    pub by: String,
    pub salt: String,
    pub ratios: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pair {
    pub by: Vec<String>,
    pub good: BTreeMap<String, Value>,
    pub bad: BTreeMap<String, Value>,
    #[serde(default = "strict_default")]
    pub strict: bool,
}

fn strict_default() -> bool {
    true
}

pub fn load(path: &Path) -> Result<(Manifest, PathBuf)> {
    let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
    let manifest: Manifest = from_str(&text).context("parse zhereb manifest")?;
    let root = path.parent().unwrap_or(Path::new(".")).canonicalize()?;
    validate(&manifest, &root)?;
    Ok((manifest, root))
}

pub fn validate(manifest: &Manifest, root: &Path) -> Result<()> {
    if manifest.src.is_empty() && manifest.stages.is_empty() {
        bail!("manifest must contain src or stages")
    }
    let mut names = BTreeSet::new();
    for source in &manifest.src {
        if source.name.is_empty() || !names.insert(source.name.clone()) {
            bail!("duplicate or empty source name: {}", source.name)
        }
        if source.path.as_os_str().is_empty() {
            bail!("source {} has an empty path", source.name)
        }
        if source.path.is_absolute() {
            bail!(
                "source {} path must be relative to the manifest",
                source.name
            )
        }
        if source
            .on_invalid
            .as_deref()
            .is_some_and(|v| v != "skip" && v != "fail")
        {
            bail!("source {}: on_invalid must be skip or fail", source.name)
        }
        let path = root.join(&source.path);
        if !path.exists() {
            bail!("source {} not found: {}", source.name, path.display())
        }
    }

    let source_names: BTreeSet<_> = manifest.src.iter().map(|s| s.name.as_str()).collect();
    let mut smith_names = BTreeSet::new();
    for smith in &manifest.smiths {
        if smith.name.is_empty() || !smith_names.insert(smith.name.as_str()) {
            bail!("duplicate or empty smith name: {}", smith.name);
        }
        if smith.harness.as_os_str().is_empty() || smith.harness.is_absolute() {
            bail!(
                "smith {}: harness must be a non-empty relative path",
                smith.name
            );
        }
        let harness = root.join(&smith.harness);
        if !harness.is_file() {
            bail!(
                "smith {}: harness not found: {}",
                smith.name,
                harness.display()
            );
        }
        if smith.timeout == 0 {
            bail!("smith {}: timeout must be positive", smith.name);
        }
        validate_schema(&smith.schema)
            .with_context(|| format!("smith {}: invalid schema", smith.name))?;
    }
    let mut stage_names = BTreeSet::new();
    for stage in &manifest.stages {
        if stage.name.is_empty() || !stage_names.insert(stage.name.clone()) {
            bail!("duplicate or empty stage name: {}", stage.name)
        }
        if stage.from.is_empty() {
            bail!("stage {}: from must be a non-empty list", stage.name)
        }
        let operation_count = [
            stage.filter.is_some(),
            stage.dedup.is_some(),
            stage.part.is_some(),
            stage.take.is_some(),
            stage.pair.is_some(),
            stage.format.is_some(),
            stage.exec.is_some(),
            stage.smith.is_some(),
        ]
        .into_iter()
        .filter(|v| *v)
        .count();
        if operation_count != 1 {
            bail!("stage {} must contain exactly one operation", stage.name)
        }
        for input in &stage.from {
            if input.is_empty()
                || (!source_names.contains(input.as_str()) && !stage_names.contains(input))
            {
                // Later stage names are checked below; this keeps forward references legal.
                if !manifest
                    .stages
                    .iter()
                    .any(|candidate| candidate.name == *input)
                {
                    bail!("stage {} references unknown input {}", stage.name, input)
                }
            }
        }
        if let Some(dedup) = &stage.dedup
            && (dedup.is_empty() || dedup.iter().any(String::is_empty))
        {
            bail!("stage {}: dedup keys must be non-empty", stage.name);
        }
        if let Some(take) = &stage.take
            && take.is_empty()
        {
            bail!("stage {}: take must name a bucket", stage.name);
        }
        if let Some(part) = &stage.part {
            if part.ratios.is_empty()
                || part
                    .ratios
                    .values()
                    .any(|ratio| !ratio.is_finite() || *ratio <= 0.0)
            {
                bail!(
                    "stage {}: part ratios must be positive finite numbers",
                    stage.name
                )
            }
            if part.by.is_empty() || part.salt.is_empty() {
                bail!(
                    "stage {}: part.by and part.salt must be non-empty",
                    stage.name
                );
            }
            let sum: f64 = part.ratios.values().sum();
            if (sum - 1.0).abs() > 1e-9 {
                bail!("stage {}: part ratios must sum to 1", stage.name);
            }
        }
        if let Some(smith) = &stage.smith {
            if stage.from.len() != 1 {
                bail!("stage {}: smith requires exactly one input", stage.name);
            }
            if !smith_names.contains(smith.as_str()) {
                bail!("stage {} references unknown smith {smith:?}", stage.name);
            }
        }
        if stage.to.as_ref().is_some_and(|path| path.is_absolute()) {
            bail!("stage {}: to must be relative to the manifest", stage.name)
        }
        if let Some(format) = &stage.format
            && format != "openai"
        {
            bail!("stage {}: unsupported format {}", stage.name, format)
        }
        if stage.pair.as_ref().is_some_and(|pair| pair.by.is_empty()) {
            bail!("stage {}: pair.by must be a non-empty list", stage.name)
        }
    }
    validate_dag(manifest)?;
    let used: BTreeSet<_> = manifest.stages.iter().flat_map(|s| s.from.iter()).collect();
    for stage in &manifest.stages {
        let terminal = !used.contains(&stage.name);
        if terminal != stage.to.is_some() {
            bail!(
                "stage {}: terminal stages require to, intermediate stages must not have to",
                stage.name
            )
        }
    }
    Ok(())
}

fn validate_schema(schema: &Value) -> Result<()> {
    let object = schema
        .as_object()
        .context("schema must be a JSON Schema object")?;
    if object.get("type").and_then(Value::as_str) != Some("object") {
        bail!("schema.type must be object");
    }
    let properties = object
        .get("properties")
        .and_then(Value::as_object)
        .context("schema.properties must be an object")?;
    if object
        .get("additionalProperties")
        .is_some_and(|value| value != false)
    {
        bail!("schema.additionalProperties must be false");
    }
    if let Some(required) = object.get("required") {
        let required = required
            .as_array()
            .context("schema.required must be a list")?;
        let mut seen = BTreeSet::new();
        for name in required {
            let name = name
                .as_str()
                .context("schema.required entries must be strings")?;
            if !properties.contains_key(name) || !seen.insert(name) {
                bail!("schema.required contains an unknown or duplicate property {name:?}");
            }
        }
    }
    for (name, property) in properties {
        let kind = property
            .get("type")
            .and_then(Value::as_str)
            .with_context(|| format!("schema.properties.{name}.type is required"))?;
        if !matches!(
            kind,
            "string" | "number" | "integer" | "boolean" | "array" | "object"
        ) {
            bail!("schema.properties.{name}.type is unsupported: {kind}");
        }
    }
    Ok(())
}

pub fn topological(manifest: &Manifest) -> Result<Vec<String>> {
    validate_dag(manifest)?;

    let mut indegree: BTreeMap<&str, usize> = manifest
        .stages
        .iter()
        .map(|s| (s.name.as_str(), 0))
        .collect();
    let mut outgoing: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for stage in &manifest.stages {
        for input in &stage.from {
            if let Some(value) = indegree.get_mut(input.as_str()) {
                *value += 0;
            }
            if indegree.contains_key(input.as_str()) {
                outgoing.entry(input).or_default().push(&stage.name);
                *indegree.get_mut(stage.name.as_str()).unwrap() += 1;
            }
        }
    }
    let mut queue: VecDeque<&str> = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(name, _)| *name)
        .collect();
    let mut result = Vec::with_capacity(indegree.len());
    while let Some(name) = queue.pop_front() {
        result.push(name.to_owned());
        for next in outgoing.get(name).into_iter().flatten() {
            let degree = indegree.get_mut(next).unwrap();
            *degree -= 1;
            if *degree == 0 {
                queue.push_back(next);
            }
        }
    }
    if result.len() != manifest.stages.len() {
        bail!("stage graph contains a cycle")
    }
    Ok(result)
}

fn validate_dag(manifest: &Manifest) -> Result<()> {
    let names: BTreeSet<_> = manifest.stages.iter().map(|s| s.name.as_str()).collect();
    for stage in &manifest.stages {
        for input in &stage.from {
            if names.contains(input.as_str()) && input == &stage.name {
                bail!("stage {} references itself", stage.name);
            }
        }
    }
    topological_unchecked(manifest, &names)
}

fn topological_unchecked(manifest: &Manifest, names: &BTreeSet<&str>) -> Result<()> {
    let mut indegree: BTreeMap<&str, usize> = names.iter().map(|name| (*name, 0)).collect();
    for stage in &manifest.stages {
        for input in &stage.from {
            if names.contains(input.as_str()) {
                *indegree.get_mut(stage.name.as_str()).unwrap() += 1;
            }
        }
    }
    let mut queue: VecDeque<&str> = indegree
        .iter()
        .filter(|(_, d)| **d == 0)
        .map(|(n, _)| *n)
        .collect();
    let mut count = 0;
    while let Some(name) = queue.pop_front() {
        count += 1;
        for stage in &manifest.stages {
            if stage.from.iter().any(|input| input == name) {
                let d = indegree.get_mut(stage.name.as_str()).unwrap();
                *d -= 1;
                if *d == 0 {
                    queue.push_back(&stage.name);
                }
            }
        }
    }
    if count != names.len() {
        bail!("stage graph contains a cycle")
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn manifest(yaml: &str) -> Manifest {
        from_str(yaml).unwrap()
    }
    #[test]
    fn manifest_validation_table() {
        let cases = [
            (
                "src:\n  - name: runs\n    path: .\nstages:\n  - name: ok\n    from: [runs]\n    filter: {code: 0}\n  - name: train\n    from: [ok]\n    take: train\n    to: train.jsonl\n",
                true,
            ),
            (
                "stages:\n  - name: a\n    from: [b]\n    filter: {}\n  - name: b\n    from: [a]\n    filter: {}\n",
                false,
            ),
            (
                "src:\n  - name: runs\n    path: .\nstages:\n  - name: bad\n    from: [runs]\n    filter: {}\n    format: openai\n",
                false,
            ),
        ];
        for (yaml, expected_ok) in cases {
            let actual_ok = validate(&manifest(yaml), Path::new(".")).is_ok();
            assert_eq!(actual_ok, expected_ok, "unexpected result for {yaml}");
        }
    }

    #[test]
    fn topological_order_is_deterministic() {
        let m = manifest(
            "src:\n  - name: runs\n    path: .\nstages:\n  - name: ok\n    from: [runs]\n    filter: {code: 0}\n  - name: train\n    from: [ok]\n    take: train\n    to: train.jsonl\n",
        );
        validate(&m, Path::new(".")).unwrap();
        assert_eq!(topological(&m).unwrap(), vec!["ok", "train"]);
    }
}
