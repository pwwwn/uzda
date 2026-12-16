#![allow(dead_code)]

use anyhow::{Context, Result, bail};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Arena {
    #[serde(default)]
    harnesses: Vec<HarnessRef>,
    #[serde(default)]
    chats: Vec<ChatRef>,
    #[serde(default)]
    datasets: Vec<DatasetRef>,
    metrics: Vec<Metric>,
    #[serde(default)]
    judges: Vec<Judge>,
    #[serde(default)]
    smiths: Vec<Smith>,
    #[serde(default)]
    probes: Vec<Probe>,
    #[serde(default)]
    traces: Vec<TraceCandidateRef>,
    #[serde(default)]
    select: Option<Select>,
    #[serde(default)]
    stages: Vec<Stage>,
    #[serde(default)]
    sweeps: Vec<Sweep>,
    #[serde(default)]
    policy: Policy,
    #[serde(default)]
    budget: Budget,
}
#[derive(Debug, Deserialize)]
struct HarnessRef {
    name: String,
    harness: PathBuf,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetRef {
    name: String,
    path: PathBuf,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatRef {
    name: String,
    path: PathBuf,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceCandidateRef {
    name: String,
    path: PathBuf,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
struct ReplayRecord {
    task: String,
    #[serde(default)]
    dataset: Option<String>,
    #[serde(default)]
    code: Option<i32>,
    #[serde(default)]
    answer: Option<String>,
    #[serde(default)]
    wall: Option<f64>,
    #[serde(default)]
    tokens: Option<u64>,
    #[serde(default)]
    conversation: Vec<ReplayMessage>,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
struct ReplayMessage {
    role: String,
    content: String,
}
#[derive(Debug, Deserialize)]
struct Task {
    name: String,
    #[serde(default)]
    input: String,
    #[serde(default)]
    turns: Vec<String>,
    #[serde(default)]
    expected: String,
}
#[derive(Debug, Deserialize)]
struct Metric {
    name: String,
    #[serde(default)]
    calc: Option<String>,
    #[serde(default)]
    judge: Option<String>,
    #[serde(default)]
    probe: Option<String>,
    #[serde(default)]
    field: Option<String>,
    #[serde(default)]
    params: BTreeMap<String, Value>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Judge {
    name: String,
    harness: PathBuf,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Smith {
    name: String,
    harness: PathBuf,
    allow: Vec<String>,
    children: usize,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Probe {
    name: String,
    run: Vec<String>,
    fields: BTreeMap<String, String>,
    #[serde(default = "default_probe_timeout")]
    timeout: u64,
    #[serde(default = "default_probe_output_limit")]
    max_output: usize,
}
#[derive(Clone, Debug, Deserialize)]
struct Sweep {
    name: String,
    #[serde(flatten)]
    fields: BTreeMap<String, Vec<Value>>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Select {
    #[serde(default, rename = "_checks")]
    checks: Vec<Check>,
    by: String,
    #[serde(default)]
    tie_break: Vec<String>,
    keep: usize,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stage {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    stage: Option<String>,
    #[serde(default)]
    metrics: Vec<String>,
    #[serde(default, rename = "gates", alias = "_checks")]
    checks: Vec<Check>,
    #[serde(default)]
    by: Option<String>,
    #[serde(default)]
    tie_break: Vec<String>,
    #[serde(default = "one")]
    keep: usize,
    #[serde(default)]
    sweeps: Vec<String>,
    #[serde(default)]
    smith: Option<String>,
    #[serde(default = "one")]
    trials: usize,
}

#[derive(Clone, Debug)]
struct Check {
    name: String,
    metric: String,
    min: Option<f64>,
    max: Option<f64>,
}

impl<'de> Deserialize<'de> for Check {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let map = BTreeMap::<String, Value>::deserialize(deserializer)?;
        if map.len() == 1 {
            let (metric, value) = map.into_iter().next().unwrap();
            let min = value
                .as_f64()
                .ok_or_else(|| serde::de::Error::custom("gate threshold must be a number"))?;
            return Ok(Self {
                name: metric.clone(),
                metric,
                min: Some(min),
                max: None,
            });
        }
        let name = map
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| serde::de::Error::custom("gate must be {metric: threshold}"))?;
        let metric = map
            .get("metric")
            .and_then(Value::as_str)
            .ok_or_else(|| serde::de::Error::custom("gate must declare metric"))?;
        Ok(Self {
            name: name.to_owned(),
            metric: metric.to_owned(),
            min: map.get("min").and_then(Value::as_f64),
            max: map.get("max").and_then(Value::as_f64),
        })
    }
}
#[derive(Clone, Debug, Default, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Budget {
    #[serde(default)]
    runs: Option<usize>,
}

#[derive(Clone, Debug, Default, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sample: Option<usize>,
    #[serde(default)]
    seed: u64,
    #[serde(default)]
    promote: Promote,
}

#[derive(Clone, Debug, Default, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum Promote {
    #[default]
    Never,
    Better,
}
#[derive(Clone)]
struct Candidate {
    id: String,
    display_name: String,
    harness_name: String,
    values: BTreeMap<String, Value>,
    sweep_labels: BTreeMap<String, String>,
    harness: Value,
    replay: Option<BTreeMap<(String, String), ReplayRecord>>,
}
fn yaml<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T> {
    serde_saphyr::from_str(&std::fs::read_to_string(path)?)
        .with_context(|| format!("parse {}", path.display()))
}
fn dump(value: &impl serde::Serialize) -> Result<String> {
    Ok(serde_saphyr::to_string(value)?)
}
struct Dataset {
    name: String,
    tasks: Vec<Task>,
    chat: bool,
}

fn one() -> usize {
    1
}

fn default_probe_timeout() -> u64 {
    30
}
fn default_probe_output_limit() -> usize {
    1024 * 1024
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn load_arena(path: &Path) -> Result<(Arena, PathBuf, Vec<Dataset>)> {
    let arena: Arena = yaml(path)?;
    let root = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let datasets = load_datasets(&arena, &root)?;
    validate_arena(&arena, &root, task_count(&datasets))?;
    validate_replay_sources(&arena, &root, &datasets)?;
    Ok((arena, root, datasets))
}
fn task_count(datasets: &[Dataset]) -> usize {
    datasets.iter().map(|d| d.tasks.len()).sum()
}

fn validate_replay_sources(a: &Arena, root: &Path, datasets: &[Dataset]) -> Result<()> {
    for source in &a.traces {
        let path = root.join(&source.path);
        let records: Vec<ReplayRecord> = yaml(&path)?;
        if records.is_empty() {
            bail!("trace candidate {} is empty", source.name);
        }
        let mut seen = BTreeSet::new();
        for record in records {
            let dataset = record
                .dataset
                .as_deref()
                .or_else(|| (datasets.len() == 1).then(|| datasets[0].name.as_str()))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "{}: each trace record must name its dataset",
                        path.display()
                    )
                })?;
            if !datasets.iter().any(|item| item.name == dataset)
                || !datasets
                    .iter()
                    .find(|item| item.name == dataset)
                    .unwrap()
                    .tasks
                    .iter()
                    .any(|task| task.name == record.task)
                || !seen.insert((dataset.to_owned(), record.task.clone()))
            {
                bail!(
                    "{}: unknown or duplicate dataset/task {dataset}/{}",
                    path.display(),
                    record.task
                );
            }
        }
        let missing: Vec<_> = datasets
            .iter()
            .flat_map(|dataset| {
                dataset
                    .tasks
                    .iter()
                    .filter(|task| !seen.contains(&(dataset.name.clone(), task.name.clone())))
                    .map(|task| format!("{}/{}", dataset.name, task.name))
            })
            .collect();
        if !missing.is_empty() {
            bail!(
                "{}: missing trace records for {}",
                path.display(),
                missing.join(", ")
            );
        }
    }
    Ok(())
}

fn load_datasets(a: &Arena, root: &Path) -> Result<Vec<Dataset>> {
    if a.datasets.is_empty() && a.chats.is_empty() {
        bail!("datasets or chats must not be empty");
    }
    if !a.datasets.is_empty() && !a.chats.is_empty() {
        bail!("configure datasets or chats, not both");
    }
    let refs: Vec<(&str, &Path, bool)> = if a.chats.is_empty() {
        a.datasets
            .iter()
            .map(|d| (d.name.as_str(), d.path.as_path(), false))
            .collect()
    } else {
        a.chats
            .iter()
            .map(|d| (d.name.as_str(), d.path.as_path(), true))
            .collect()
    };
    let mut names = BTreeSet::new();
    refs.into_iter()
        .map(|(name, path, chat)| {
            if !valid_name(name) || !names.insert(name) {
                bail!("invalid or duplicate dataset name {name:?}");
            }
            let mut tasks: Vec<Task> = yaml(&root.join(path))?;
            if tasks.is_empty() {
                bail!("dataset {name} is empty");
            }
            let mut task_names = BTreeSet::new();
            for task in &mut tasks {
                if !valid_name(&task.name) || !task_names.insert(&task.name) {
                    bail!(
                        "dataset {name}: invalid or duplicate task name {:?}",
                        task.name
                    );
                }
                if chat {
                    if task.turns.is_empty() || task.turns.iter().any(|turn| turn.trim().is_empty())
                    {
                        bail!(
                            "chat dataset {name} task {} requires non-empty turns",
                            task.name
                        );
                    }
                } else if task.input.trim().is_empty() {
                    bail!("dataset {name} task {} requires input", task.name);
                }
            }
            Ok(Dataset {
                name: name.to_owned(),
                tasks,
                chat,
            })
        })
        .collect()
}

fn validate_arena(a: &Arena, root: &Path, tasks: usize) -> Result<()> {
    if a.metrics.is_empty() {
        bail!("metrics must not be empty");
    }
    if a.harnesses.is_empty() == a.traces.is_empty() {
        bail!("configure exactly one candidate source: harnesses or traces");
    }
    if !a.chats.is_empty() && !a.datasets.is_empty() {
        bail!("configure datasets or chats, not both");
    }
    if !a.traces.is_empty() && !a.sweeps.is_empty() {
        bail!("sweeps are only supported for harness candidates");
    }
    let mut trace_names = BTreeSet::new();
    for trace in &a.traces {
        if !valid_name(&trace.name) || !trace_names.insert(&trace.name) {
            bail!("invalid or duplicate trace candidate name {:?}", trace.name);
        }
        if !root.join(&trace.path).is_file() {
            bail!("trace file not found: {}", root.join(&trace.path).display());
        }
    }
    let mut harness_names = BTreeSet::new();
    for h in &a.harnesses {
        if !valid_name(&h.name) || !harness_names.insert(&h.name) {
            bail!("invalid or duplicate harness name {:?}", h.name);
        }
        if !root.join(&h.harness).is_file() {
            bail!("harness not found: {}", root.join(&h.harness).display())
        }
    }
    validate_named_harnesses("judge", &a.judges, root)?;
    validate_named_harnesses("smith", &a.smiths, root)?;
    let mut judge_names = BTreeSet::new();
    for judge in &a.judges {
        if !valid_name(&judge.name) || !judge_names.insert(&judge.name) {
            bail!("invalid or duplicate judge name {:?}", judge.name);
        }
    }
    let mut smith_names = BTreeSet::new();
    for smith in &a.smiths {
        if !valid_name(&smith.name)
            || !smith_names.insert(&smith.name)
            || smith.children == 0
            || smith.allow.is_empty()
            || smith.allow.iter().any(|path| {
                !a.harnesses.iter().all(|harness| {
                    yaml(&root.join(&harness.harness))
                        .and_then(|value| sweep::resolve_prompt_text_path(&value, path))
                        .is_ok()
                })
            })
        {
            bail!(
                "invalid smith {:?}: require unique name, positive children, and prompt text allow paths such as prompts[research].text",
                smith.name
            );
        }
    }
    let mut probe_names = BTreeSet::new();
    for probe in &a.probes {
        if !valid_name(&probe.name)
            || !probe_names.insert(&probe.name)
            || probe.run.is_empty()
            || probe.run[0].is_empty()
            || probe.timeout == 0
            || probe.max_output == 0
            || probe.fields.is_empty()
            || probe.fields.values().any(|kind| kind != "number")
        {
            bail!(
                "invalid probe {:?}: require argv, positive limits, and numeric fields",
                probe.name
            );
        }
    }
    let mut metric_names = BTreeSet::new();
    for metric in &a.metrics {
        if metric.name.trim().is_empty() || !metric_names.insert(&metric.name) {
            bail!("duplicate metric {}", metric.name);
        }
        let kind_count = usize::from(metric.calc.is_some())
            + usize::from(metric.judge.is_some())
            + usize::from(metric.probe.is_some());
        if kind_count != 1 {
            bail!(
                "metric {} must declare exactly one of calc, judge, or probe",
                metric.name
            );
        }
        if let Some(calc) = metric.calc.as_deref() {
            if let Some(field) = &metric.field
                && (calc != "exact_normal" || field != "expected")
            {
                bail!(
                    "metric {}: only exact_normal supports field: expected",
                    metric.name
                );
            }
            match calc {
                "length_max" if metric.max_chars().is_none_or(|n| n == 0) => {
                    bail!(
                        "metric {}: length_max requires positive params.max_chars",
                        metric.name
                    )
                }
                "exact_normal" | "single_line" | "length_max" | "tokens" | "wall" => {}
                other => bail!("unknown metric {other}"),
            }
        } else if metric.probe.is_some() && metric.field.as_deref().is_none_or(str::is_empty) {
            bail!("metric {} requires field when using probe", metric.name);
        }
        if let Some(name) = &metric.judge {
            if !judge_names.contains(name) {
                bail!("metric {} references unknown judge {name:?}", metric.name);
            }
            if metric.name != *name {
                bail!("judge metric must use its judge name: {name}");
            }
        }
        if let Some(name) = &metric.probe {
            let probe = a
                .probes
                .iter()
                .find(|probe| probe.name == *name)
                .ok_or_else(|| {
                    anyhow::anyhow!("metric {} references unknown probe {name:?}", metric.name)
                })?;
            if !probe
                .fields
                .contains_key(metric.field.as_deref().expect("validated field"))
            {
                bail!(
                    "metric {} references undeclared field for probe {name:?}",
                    metric.name
                );
            }
        }
    }
    let mut check_names = BTreeSet::new();
    for check in a
        .select
        .as_ref()
        .map_or(&[][..], |select| select.checks.as_slice())
    {
        if check.name.trim().is_empty()
            || !check_names.insert(&check.name)
            || !metric_names.contains(&check.metric)
            || (check.min.is_none() && check.max.is_none())
            || check
                .min
                .into_iter()
                .chain(check.max)
                .any(|n| !n.is_finite())
            || matches!((check.min, check.max), (Some(min), Some(max)) if min > max)
        {
            bail!(
                "invalid select._checks entry {:?}: expected a unique name, declared metric and valid min/max bounds",
                check.name
            );
        }
    }
    if a.policy.sample == Some(0) {
        bail!("policy.sample must be positive when set")
    }
    if a.budget.runs == Some(0) {
        bail!("budget.runs must be positive when set")
    }
    if matches!(a.policy.promote, Promote::Better)
        && a.policy
            .sample
            .is_some_and(|sample| sample <= a.harnesses.len())
    {
        bail!(
            "policy.sample must leave room for at least one candidate beyond the baselines when promote is better"
        )
    }
    if matches!(a.policy.promote, Promote::Better) && !a.traces.is_empty() {
        bail!("policy.promote: better requires harness candidates")
    }
    if matches!(a.policy.promote, Promote::Better)
        && a.policy
            .sample
            .is_some_and(|sample| sample <= a.harnesses.len())
    {
        bail!(
            "policy.sample must leave room for each baseline and at least one candidate when promote is better"
        )
    }
    if let Some(select) = &a.select
        && (select.keep == 0
            || !metric_names.contains(&select.by)
            || select
                .tie_break
                .iter()
                .any(|metric| !metric_names.contains(metric)))
    {
        bail!("select requires declared by/tie_break metrics and positive keep");
    }

    let mut stage_names = BTreeSet::new();
    let sweep_names: BTreeSet<_> = a.sweeps.iter().map(|sweep| sweep.name.as_str()).collect();
    for (index, stage) in a.stages.iter().enumerate() {
        let stage_name = stage.name.as_deref().or(stage.stage.as_deref());
        if stage_name.is_none_or(|name| !valid_name(name) || !stage_names.insert(name))
            || stage.keep == 0
        {
            bail!(
                "stage {} requires a unique valid name and positive keep",
                index + 1
            );
        }
        let configured_metrics = stage_metrics(a, stage);
        let stage_metric_names: Vec<&str> = configured_metrics.iter().map(String::as_str).collect();
        let by = stage
            .by
            .as_deref()
            .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
            .or_else(|| configured_metrics.first().map(String::as_str))
            .or_else(|| a.metrics.first().map(|metric| metric.name.as_str()))
            .ok_or_else(|| {
                anyhow::anyhow!("stage {} requires declared metrics or by", index + 1)
            })?;

        let mut selected_metrics = BTreeSet::new();
        if configured_metrics.iter().any(|metric| {
            !metric_names.contains(metric) || !selected_metrics.insert(metric.as_str())
        }) {
            bail!("stage {} has unknown or duplicate metrics", index + 1);
        }
        if !stage_metric_names.contains(&by)
            || stage
                .tie_break
                .iter()
                .any(|metric| !stage_metric_names.contains(&metric.as_str()))
        {
            bail!(
                "stage {} requires by/tie_break metrics declared for the stage",
                index + 1
            );
        }
        if stage
            .sweeps
            .iter()
            .any(|sweep| !sweep_names.contains(sweep.as_str()))
        {
            bail!("stage {} references an undeclared sweep", index + 1);
        }
        if let Some(smith) = &stage.smith
            && (!smith_names.contains(smith) || index == 0 || !a.traces.is_empty())
        {
            bail!(
                "stage {} smith must name a declared smith after the first stage and requires harness candidates",
                index + 1
            );
        }
        let mut names = BTreeSet::new();
        for check in &stage.checks {
            if check.name.trim().is_empty()
                || !names.insert(&check.name)
                || !stage_metric_names.contains(&check.metric.as_str())
                || (check.min.is_none() && check.max.is_none())
                || check
                    .min
                    .into_iter()
                    .chain(check.max)
                    .any(|n| !n.is_finite())
                || matches!((check.min, check.max), (Some(min), Some(max)) if min > max)
            {
                bail!("invalid check in stage {}", index + 1);
            }
        }
    }
    let base_candidates = if a.traces.is_empty() {
        a.harnesses.len()
    } else {
        a.traces.len()
    };
    let full_count = sweep::candidate_count(&a.sweeps, base_candidates)?;
    let count = if a.policy.sample.is_some() && a.traces.is_empty() {
        a.policy.sample.unwrap().min(full_count)
    } else {
        full_count
    };
    if count == 0 {
        bail!("candidate space must not be empty");
    }
    if max_runs(a, count, tasks).is_none() {
        bail!("tournament run count overflows the supported range");
    }
    if let Some(runs) = a.budget.runs {
        if runs > 10_000 {
            bail!("budget.runs must not exceed 10000 complete passes");
        }
        if !a.stages.iter().any(|stage| stage.smith.is_some()) {
            bail!("budget.runs requires at least one stage with smith");
        }
        if a.policy.sample.is_none() {
            bail!("budget.runs requires policy.sample to bound each complete pass");
        }
        if matches!(a.policy.promote, Promote::Better) {
            bail!("budget.runs cannot be combined with policy.promote: better");
        }
    }

    for stage in &a.stages {
        let sweeps = stage_sweeps(a, stage)?;
        if stage.trials == 0 || sweep::candidate_count(&sweeps, 1)? == 0 {
            bail!("stage trials and sweeps must be non-empty");
        }
    }

    Ok(())
}

fn validate_named_harnesses<T: NamedHarness>(kind: &str, items: &[T], root: &Path) -> Result<()> {
    let mut names = BTreeSet::new();
    for item in items {
        if !valid_name(item.name()) || !names.insert(item.name()) {
            bail!("invalid or duplicate {kind} name {:?}", item.name());
        }
        if !root.join(item.harness()).is_file() {
            bail!(
                "{kind} harness not found: {}",
                root.join(item.harness()).display()
            );
        }
    }
    Ok(())
}
trait NamedHarness {
    fn name(&self) -> &str;
    fn harness(&self) -> &Path;
}
impl NamedHarness for Judge {
    fn name(&self) -> &str {
        &self.name
    }
    fn harness(&self) -> &Path {
        &self.harness
    }
}
impl NamedHarness for Smith {
    fn name(&self) -> &str {
        &self.name
    }
    fn harness(&self) -> &Path {
        &self.harness
    }
}

fn stage_metrics(a: &Arena, stage: &Stage) -> Vec<String> {
    if stage.metrics.is_empty() {
        a.metrics.iter().map(|metric| metric.name.clone()).collect()
    } else {
        stage.metrics.clone()
    }
}

fn stage_sweeps(a: &Arena, stage: &Stage) -> Result<Vec<Sweep>> {
    stage
        .sweeps
        .iter()
        .map(|name| {
            a.sweeps
                .iter()
                .find(|sweep| sweep.name == *name)
                .cloned()
                .with_context(|| format!("unknown sweep {name:?}"))
        })
        .collect()
}

fn max_runs(a: &Arena, mut pool: usize, tasks: usize) -> Option<usize> {
    let mut total = 0usize;
    let stages = effective_stages(a);
    for (index, stage) in stages.iter().enumerate() {
        if index + 1 == stages.len() && matches!(a.policy.promote, Promote::Better) {
            total = total.checked_add(
                a.harnesses
                    .len()
                    .checked_mul(tasks)?
                    .checked_mul(stage.trials)?,
            )?;
        }
        if let Some(name) = &stage.smith {
            let smith = a.smiths.iter().find(|smith| smith.name == *name)?;
            pool = pool.checked_add(pool.checked_mul(smith.children)?)?;
        }
        let sweeps = stage_sweeps(a, stage).ok()?;
        let variants = sweep::candidate_count(&sweeps, 1).ok()?;
        total = total.checked_add(
            pool.checked_mul(tasks)?
                .checked_mul(stage.trials)?
                .checked_mul(variants)?,
        )?;
        pool = pool.min(stage.keep.checked_mul(variants)?);
    }
    Some(total)
}

fn sample_candidates(
    pool: &[usize],
    candidates: &[Box<Candidate>],
    policy: &Policy,
    stage: &str,
) -> Vec<usize> {
    let Some(sample) = policy.sample else {
        return pool.to_vec();
    };
    if sample >= pool.len() {
        return pool.to_vec();
    }
    let mut ranked: Vec<_> = pool
        .iter()
        .copied()
        .map(|index| {
            let key = format!("{}\0{}\0{}", policy.seed, stage, candidates[index].id);
            (hash_bytes(key.as_bytes()), index)
        })
        .collect();
    ranked.sort_by(|left, right| left.0.cmp(&right.0));
    let selected: BTreeSet<_> = ranked
        .into_iter()
        .take(sample)
        .map(|(_, index)| index)
        .collect();
    pool.iter()
        .copied()
        .filter(|index| selected.contains(index))
        .collect()
}

fn sample_mutation_pool(
    parents: &[usize],
    children: &[usize],
    candidates: &[Box<Candidate>],
    policy: &Policy,
    stage: &str,
) -> Vec<usize> {
    let Some(limit) = policy.sample else {
        return parents.iter().chain(children).copied().collect();
    };
    if limit == 0 {
        return Vec::new();
    }

    let reserve_parent = usize::from(limit > 1 && !parents.is_empty());
    let child_limit = limit.saturating_sub(reserve_parent);
    let mut selected = sample_candidates(
        children,
        candidates,
        &Policy {
            sample: Some(child_limit.max(1)),
            seed: policy.seed,
            promote: Promote::Never,
        },
        &format!("{stage}-children"),
    );
    selected.truncate(child_limit);
    let parent_limit = limit.saturating_sub(selected.len());
    selected.extend(sample_candidates(
        parents,
        candidates,
        &Policy {
            sample: Some(parent_limit),
            seed: policy.seed,
            promote: Promote::Never,
        },
        &format!("{stage}-parents"),
    ));
    selected
}

fn effective_stages(a: &Arena) -> Vec<Stage> {
    let mut stages = if !a.stages.is_empty() {
        a.stages.clone()
    } else {
        vec![Stage {
            name: Some("select".into()),
            stage: None,
            metrics: Vec::new(),
            checks: a
                .select
                .as_ref()
                .map_or_else(Vec::new, |select| select.checks.clone()),
            by: a.select.as_ref().map(|select| select.by.clone()),
            tie_break: a
                .select
                .as_ref()
                .map_or_else(Vec::new, |select| select.tie_break.clone()),
            keep: a.select.as_ref().map_or(1, |select| select.keep),
            sweeps: Vec::new(),
            smith: None,
            trials: 1,
        }]
    };

    let passes = a.budget.runs.unwrap_or(1);
    if passes <= 1 {
        return stages;
    }
    let Some(first_mutation) = stages.iter().position(|stage| stage.smith.is_some()) else {
        return stages;
    };
    let cycle = stages[first_mutation..].to_vec();
    for pass in 1..passes {
        for (offset, mut stage) in cycle.iter().cloned().enumerate() {
            let index = first_mutation + offset;
            let label = stage_label(&stage, index).to_owned();
            stage.name = Some(format!("{label}-{}", pass + 1));
            stage.stage = None;
            stages.push(stage);
        }
    }
    stages
}

fn stage_label(stage: &Stage, index: usize) -> &str {
    stage
        .name
        .as_deref()
        .or(stage.stage.as_deref())
        .unwrap_or(if index == 0 { "select" } else { "stage" })
}

fn stage_candidates(a: &Arena, stage: &Stage, ranked: &[Rank]) -> Vec<String> {
    let mut rows: Vec<_> = ranked.iter().filter(|row| row.eligible).collect();
    let by = stage
        .by
        .as_deref()
        .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
        .or_else(|| stage.metrics.first().map(String::as_str))
        .or_else(|| a.metrics.first().map(|metric| metric.name.as_str()))
        .expect("validated stage metric");
    let order: Vec<_> = std::iter::once(&by.to_owned())
        .chain(&stage.tie_break)
        .map(|name| {
            a.metrics
                .iter()
                .find(|metric| metric.name == *name)
                .expect("validated metric")
        })
        .collect();
    rows.sort_by(|left, right| {
        order
            .iter()
            .map(
                |metric| match (left.metrics[&metric.name], right.metrics[&metric.name]) {
                    (Some(left), Some(right)) if metric.is_higher_better() => {
                        right.total_cmp(&left)
                    }
                    (Some(left), Some(right)) => left.total_cmp(&right),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                },
            )
            .find(|ordering| !ordering.is_eq())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    rows.into_iter()
        .take(stage.keep)
        .map(|row| row.name.clone())
        .collect()
}

fn hash_bytes(bytes: &[u8]) -> String {
    let d = digest(&SHA256, bytes);
    d.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}
fn initial_candidate_grid(a: &Arena) -> Result<Vec<usize>> {
    if !a.traces.is_empty() {
        return Ok(vec![a.traces.len()]);
    }
    let mut dimensions = vec![a.harnesses.len()];
    let sweep_dimensions = a
        .sweeps
        .iter()
        .map(|sweep| sweep::candidate_count(std::slice::from_ref(sweep), 1))
        .collect::<Result<Vec<_>>>()?;
    dimensions.extend(sweep_dimensions);
    Ok(dimensions)
}

fn sweep_grid_dimensions(sweeps: &[Sweep]) -> Result<Vec<usize>> {
    sweeps
        .iter()
        .map(|sweep| sweep::candidate_count(std::slice::from_ref(sweep), 1))
        .collect()
}

fn candidate_ordinals(count: usize, sample: Option<usize>, seed: u64, scope: &str) -> Vec<usize> {
    let Some(limit) = sample else {
        return (0..count).collect();
    };
    if limit >= count {
        return (0..count).collect();
    }
    let mut selected = BTreeSet::new();
    for step in 0..limit {
        let upper = count - limit + step + 1;
        let key = format!("{seed}\0{scope}\0{step}");
        let digest = ring::digest::digest(&SHA256, key.as_bytes());
        let mut word = [0; 8];
        word.copy_from_slice(&digest.as_ref()[..8]);
        let draw = (u64::from_be_bytes(word) % upper as u64) as usize;
        selected.insert(if selected.contains(&draw) {
            upper - 1
        } else {
            draw
        });
    }
    selected.into_iter().collect()
}

fn candidates(a: &Arena, root: &Path) -> Result<Vec<Candidate>> {
    let mut candidates = Vec::new();
    if !a.traces.is_empty() {
        for source in &a.traces {
            let path = root.join(&source.path);
            let records: Vec<ReplayRecord> = yaml(&path)?;
            let mut replay = BTreeMap::new();
            for record in records {
                let dataset = record
                    .dataset
                    .clone()
                    .or_else(|| (a.datasets.len() == 1).then(|| a.datasets[0].name.clone()))
                    .unwrap_or_default();
                if replay
                    .insert((dataset, record.task.clone()), record)
                    .is_some()
                {
                    bail!("{} contains duplicate trace task records", path.display());
                }
            }
            candidates.push(Candidate {
                id: source.name.clone(),
                display_name: source.name.clone(),
                harness_name: source.name.clone(),
                values: BTreeMap::new(),
                sweep_labels: BTreeMap::new(),
                harness: Value::Null,
                replay: Some(replay),
            });
        }
        return Ok(candidates);
    }
    let total_sweep_count = sweep::candidate_count(&a.sweeps, 1)?;
    let total_count = a
        .harnesses
        .len()
        .checked_mul(total_sweep_count)
        .context("candidate count overflow")?;
    let selected_ordinals =
        candidate_ordinals(total_count, a.policy.sample, a.policy.seed, "initial");
    let per_harness_ordinals: Vec<Vec<usize>> = (0..a.harnesses.len())
        .map(|harness_index| {
            selected_ordinals
                .iter()
                .filter_map(|ordinal| {
                    (ordinal % a.harnesses.len() == harness_index)
                        .then_some(ordinal / a.harnesses.len())
                })
                .collect()
        })
        .collect();
    let mut indexed_candidates = Vec::new();
    for (harness_index, base) in a.harnesses.iter().enumerate() {
        let path = root.join(&base.harness);
        let harness: Value = yaml(&path)?;
        if !harness.is_object() {
            bail!("harness {} must be a mapping", path.display());
        }
        for smith in &a.smiths {
            for allowed in &smith.allow {
                if sweep::resolve_prompt_text_path(&harness, allowed).is_err() {
                    bail!(
                        "smith {} allow path does not exist in harness {}: {allowed}",
                        smith.name,
                        base.name
                    );
                }
            }
        }
        let ordinals = &per_harness_ordinals[harness_index];
        let variants = sweep::expand_ordinals(&base.name, harness, &a.sweeps, ordinals)
            .with_context(|| format!("expand {}", path.display()))?;
        indexed_candidates.extend(ordinals.iter().copied().zip(variants).map(
            |(sweep_index, candidate)| (sweep_index * a.harnesses.len() + harness_index, candidate),
        ));
    }
    indexed_candidates.sort_by_key(|(ordinal, _)| *ordinal);
    Ok(indexed_candidates
        .into_iter()
        .map(|(_, candidate)| candidate)
        .collect())
}

async fn run_judge(
    uzda: &Path,
    harness: &Path,
    payload: &Value,
    timeout: Duration,
    last_interrupt: &mut Option<std::time::Instant>,
) -> Result<(f64, String, Option<String>)> {
    let input = serde_json::to_string(payload)?;
    let (run, trace) = ryskat::run::execute(uzda, harness, &input, timeout, last_interrupt).await?;
    if run.status != ryskat::run::RunStatus::Ok {
        bail!(
            "judge run failed: {}",
            run.reason.as_deref().unwrap_or("no answer")
        );
    }
    let raw = run.answer.context("judge returned no answer")?;
    let (score, comment) = parse_judge_result(&raw)?;
    let artifact = serde_json::to_string_pretty(
        &serde_json::json!({"score":score,"comment":comment,"raw":raw,"trace":trace}),
    )?;
    Ok((score, artifact, comment))
}

fn parse_judge_result(raw: &str) -> Result<(f64, Option<String>)> {
    let value: Value =
        serde_json::from_str(raw).context("judge answer must be a JSON number or object")?;
    let (score, comment) = if let Some(score) = value.as_f64() {
        (score, None)
    } else {
        let score = value
            .get("score")
            .and_then(Value::as_f64)
            .context("judge object must contain numeric score")?;
        let comment = value
            .get("comment")
            .and_then(Value::as_str)
            .context("judge object must contain string comment")?
            .trim();
        if comment.is_empty() {
            bail!("judge comment must not be empty");
        }
        (score, Some(comment.to_owned()))
    };
    if !score.is_finite() {
        bail!("judge score must be finite");
    }
    Ok((score, comment))
}

async fn run_probe(
    probe: &Probe,
    root: &Path,
    payload: &Value,
    remaining: Duration,
) -> Result<(Value, String, String)> {
    use tokio::io::AsyncReadExt;
    let mut command = Command::new(&probe.run[0]);
    command
        .args(&probe.run[1..])
        .current_dir(root)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .with_context(|| format!("spawn probe {}", probe.name))?;
    let stdin = child.stdin.take();
    let stdout = child.stdout.take().context("probe stdout unavailable")?;
    let stderr = child.stderr.take().context("probe stderr unavailable")?;
    let limit = probe.max_output.saturating_add(1);
    let exchange = async move {
        let write = async {
            if let Some(mut stdin) = stdin {
                stdin
                    .write_all(serde_json::to_string(payload)?.as_bytes())
                    .await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let read_stdout = async {
            let mut bytes = Vec::new();
            stdout.take(limit as u64).read_to_end(&mut bytes).await?;
            Ok::<_, anyhow::Error>(bytes)
        };
        let read_stderr = async {
            let mut bytes = Vec::new();
            stderr.take(limit as u64).read_to_end(&mut bytes).await?;
            Ok::<_, anyhow::Error>(bytes)
        };
        let (written, stdout, stderr) = tokio::try_join!(write, read_stdout, read_stderr)?;
        if stdout.len() > limit.saturating_sub(1) || stderr.len() > limit.saturating_sub(1) {
            let _ = child.kill().await;
            bail!("probe output exceeds configured limit");
        }
        let status = child.wait().await?;
        Ok::<_, anyhow::Error>((status, stdout, stderr, written))
    };
    let (status, stdout, stderr, _) =
        tokio::time::timeout(Duration::from_secs(probe.timeout).min(remaining), exchange)
            .await
            .context("probe timed out")??;
    if stdout.len() > probe.max_output || stderr.len() > probe.max_output {
        bail!("probe output exceeds {} bytes", probe.max_output);
    }
    if !status.success() {
        bail!(
            "probe exited with {status}: {}",
            String::from_utf8_lossy(&stderr)
        );
    }
    let value: Value = serde_json::from_slice(&stdout).context("probe stdout must be JSON")?;
    for (field, kind) in &probe.fields {
        if kind == "number" && value.get(field).and_then(Value::as_f64).is_none() {
            bail!("probe {} missing numeric field {field:?}", probe.name);
        }
    }
    Ok((
        value,
        String::from_utf8(stdout)?,
        String::from_utf8_lossy(&stderr).into_owned(),
    ))
}

fn smith_candidate_id(parent: &str, stage: &str, smith: &str, child_number: usize) -> String {
    format!("{parent}-{stage}-{smith}-{child_number}")
}

async fn run_smith(
    uzda: &Path,
    harness: &Path,
    parent: &Value,
    timeout: Duration,
    last_interrupt: &mut Option<std::time::Instant>,
) -> Result<Option<(Value, String)>> {
    let payload = parent.clone();
    let (run, trace) = ryskat::run::execute(
        uzda,
        harness,
        &serde_json::to_string(&payload)?,
        timeout,
        last_interrupt,
    )
    .await?;
    if run.status != ryskat::run::RunStatus::Ok {
        return Ok(None);
    }
    let Some(answer) = run.answer else {
        return Ok(None);
    };
    Ok(serde_json::from_str(&answer)
        .ok()
        .map(|value| (value, trace)))
}

fn smith_projection(
    parent: &Candidate,
    allow: &[String],
    previous: Option<&Rank>,
    selected: &[(&Candidate, Option<&Rank>)],
    child_number: usize,
) -> Result<Value> {
    let mut fields = serde_json::Map::new();
    for path in allow {
        let pointer = sweep::resolve_prompt_text_path(&parent.harness, path)?;
        let value = parent
            .harness
            .pointer(&pointer)
            .with_context(|| format!("smith allow path does not exist: {path}"))?;
        fields.insert(path.clone(), value.clone());
    }
    let summary = |candidate: &Candidate, rank: Option<&Rank>| {
        serde_json::json!({
            "id": candidate.id,
            "harness": candidate.harness_name,
            "sweeps": candidate.values,
            "sweep_labels": candidate.sweep_labels,
            "evaluation": rank.map(|rank| serde_json::json!({
                "stage": rank.stage,
                "metrics": rank.metrics,
                "checks": rank.checks,
                "eligible": rank.eligible,
            })),
        })
    };
    let comparisons: Vec<_> = selected
        .iter()
        .map(|(candidate, rank)| summary(candidate, *rank))
        .collect();
    const MUTATION_DIRECTIONS: [&str; 6] = [
        "Improve continuity and memory for details established earlier in the conversation.",
        "Make replies more directly responsive and reduce irrelevant follow-up questions.",
        "Remove repeated phrasing and stale conversational loops without adding rigid rules.",
        "Improve natural variation in rhythm while preserving the existing voice.",
        "Handle user corrections more gracefully and avoid repeating a rejected approach.",
        "Improve tone shifts so warmth, humor, curiosity, and playfulness blend naturally.",
    ];
    let direction =
        MUTATION_DIRECTIONS[(child_number.saturating_sub(1)) % MUTATION_DIRECTIONS.len()];
    let judge_feedback = previous
        .map(|rank| rank.judge_feedback.clone())
        .unwrap_or_default();
    Ok(serde_json::json!({
        "parent": summary(parent, previous),
        "selected_candidates": comparisons,
        "judge_feedback": judge_feedback,
        "mutation": {"child_number": child_number, "direction": direction},
        "editable_fields": fields,
        "allow": allow,
        "schema": {"patches": [{"path": "allowed prompt path", "value": "replacement text"}]}
    }))
}

fn apply_smith_patches(parent: &Value, response: &Value, allow: &[String]) -> Result<Value> {
    let patches = response
        .get("patches")
        .and_then(Value::as_array)
        .context("smith response must contain patches array")?;
    if patches.is_empty() {
        bail!("smith response contains no patches");
    }
    let mut child = parent.clone();
    let mut seen = BTreeSet::new();
    for patch in patches {
        let path = patch
            .get("path")
            .and_then(Value::as_str)
            .context("smith patch requires path")?;
        let value = patch.get("value").context("smith patch requires value")?;
        if !allow.iter().any(|allowed| allowed == path) || !seen.insert(path) {
            bail!("smith patch path {path:?} is not uniquely allowlisted");
        }
        let pointer = sweep::resolve_prompt_text_path(&child, path)?;
        let parent = child
            .pointer_mut(&pointer)
            .context("smith patch path does not exist")?;
        *parent = value.clone();
    }
    Ok(child)
}

fn apply_provider_overrides(harness: &mut Value) -> Result<()> {
    let override_value = |name| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let legacy = harness.get("model").is_some() && harness.get("url").is_none();
    if let Some(url) = override_value("PROVIDER_URL") {
        if legacy {
            harness["model"]["url"] = Value::String(url);
        } else {
            harness["url"] = Value::String(url);
        }
    }
    if let Some(model) = override_value("PROVIDER_MODEL") {
        if legacy {
            harness["model"]["name"] = Value::String(model);
        } else if let Some(profile) = harness
            .pointer_mut("/models/0")
            .and_then(Value::as_object_mut)
        {
            profile.insert("id".into(), Value::String(model));
        } else {
            harness["models"] = serde_json::json!([{"name": "default", "id": model}]);
        }
    }
    Ok(())
}

fn uzda_binary() -> PathBuf {
    if let Some(bin) = std::env::var_os("UZDA_BIN").filter(|p| !p.is_empty()) {
        return PathBuf::from(bin);
    }
    if let Ok(exe) = std::env::current_exe() {
        let sibling = exe.with_file_name(format!("uzda{}", std::env::consts::EXE_SUFFIX));
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("uzda")
}
fn run_id() -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}-{n}Z", std::process::id())
}

fn state_dir() -> std::io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("UZDA_STATE_DIR") {
        return Ok(PathBuf::from(path).join("ryskat"));
    }
    if let Some(home) = std::env::var_os("HOME") {
        let path = PathBuf::from(home).join(".uzda");
        if path.is_dir() {
            return Ok(path.join("ryskat"));
        }
    }
    Ok(std::env::current_dir()?.join(".uzda/ryskat"))
}
mod output;
#[path = "mod.rs"]
mod ryskat;
mod sweep;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().unwrap_or_else(|| "help".into());
    let path = PathBuf::from(args.next().unwrap_or_else(|| "ryskat/arena.yaml".into()));
    match cmd.as_str() {
        "validate" => {
            let (a, root, datasets) = load_arena(&path)?;
            let candidates = candidates(&a, &root)?;
            println!(
                "valid: {} candidates, {} tasks",
                candidates.len(),
                task_count(&datasets)
            );
            Ok(())
        }
        "plan" => plan(&path),
        "run" => run(&path),
        "help" | "--help" => {
            println!("ryskat validate|plan|run <arena.yaml>");
            Ok(())
        }
        x => bail!("unknown command {x}"),
    }
}
fn plan(path: &Path) -> Result<()> {
    let (a, root, datasets) = load_arena(path)?;
    let cs = candidates(&a, &root)?;
    println!("candidates:");
    for c in &cs {
        println!("  {}", c.id)
    }
    let full_candidates = if a.traces.is_empty() {
        sweep::candidate_count(&a.sweeps, a.harnesses.len()).expect("validated candidates")
    } else {
        cs.len()
    };
    let full_runs =
        max_runs(&a, full_candidates, task_count(&datasets)).expect("validated run count");
    println!("maximum runs (full candidate space): {full_runs}");
    if let Some(runs) = a.budget.runs {
        println!("improvement budget: {runs} complete passes");
    }
    if let Some(sample) = a.policy.sample {
        println!(
            "policy: sample up to {sample} candidates per stage (seed {})",
            a.policy.seed
        );
    } else {
        println!("policy: evaluate every candidate");
    }

    Ok(())
}
fn run(path: &Path) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run_arena(path))
}

async fn run_arena(path: &Path) -> Result<()> {
    let mut last_interrupt = None;
    let (a, root, datasets) = load_arena(path)?;
    let initial = candidates(&a, &root)?;
    let mut candidates: Vec<Box<Candidate>> = initial.into_iter().map(Box::new).collect();
    for candidate in &mut candidates {
        if candidate.replay.is_none() {
            apply_provider_overrides(&mut candidate.harness)?;
        }
    }
    let rid = run_id();
    let run_root = state_dir()?.join("runs").join(&rid);
    let candidate_root = run_root.join("candidates");
    std::fs::create_dir_all(&candidate_root)?;
    std::fs::write(run_root.join("policy.yaml"), dump(&a.policy)?)?;
    let tools = root.join("tools");
    if tools.is_dir() {
        #[cfg(unix)]
        std::os::unix::fs::symlink(&tools, candidate_root.join("tools"))?;
    }
    let uzda = uzda_binary();
    let mut judge_harnesses = BTreeMap::new();
    for judge in &a.judges {
        let mut harness: Value = yaml(&root.join(&judge.harness))?;
        apply_provider_overrides(&mut harness)?;
        let path = run_root.join("judges").join(format!("{}.yaml", judge.name));
        std::fs::create_dir_all(path.parent().expect("judge path parent"))?;
        std::fs::write(&path, dump(&harness)?)?;
        judge_harnesses.insert(judge.name.clone(), path);
    }
    let mut smith_harnesses = BTreeMap::new();
    for smith in &a.smiths {
        let mut harness: Value = yaml(&root.join(&smith.harness))?;
        apply_provider_overrides(&mut harness)?;
        let path = run_root.join("smiths").join(format!("{}.yaml", smith.name));
        std::fs::create_dir_all(path.parent().expect("smith path parent"))?;
        std::fs::write(&path, dump(&harness)?)?;
        smith_harnesses.insert(smith.name.clone(), path);
    }
    let mut output = output::Output::stdout();
    output.comment(&format!("ryskat: {rid}"))?;
    for candidate in &candidates {
        let candidate = candidate.as_ref();
        let cdir = candidate_root.join(&candidate.id);
        std::fs::create_dir_all(&cdir)?;
        let parent = candidate.id.split('.').next().unwrap_or(&candidate.id);
        let mut origin = serde_json::json!({"id":candidate.id,"parent":parent,"sweeps":candidate.values,"created":rid});
        if candidate.replay.is_none() {
            let harness_path = cdir.join("harness.yaml");
            let hs = dump(&candidate.harness)?;
            std::fs::write(&harness_path, &hs)?;
            origin["harness_hash"] = Value::String(format!("sha256:{}", hash_bytes(hs.as_bytes())));
        }
        std::fs::write(cdir.join("origin.yaml"), dump(&origin)?)?;
    }

    let stages = effective_stages(&a);

    let mut pool: Vec<_> = (0..candidates.len()).collect();
    let mut ranked = BTreeMap::new();
    let mut selected = Vec::new();
    let mut execution_cache: BTreeMap<String, (ryskat::run::Run, String)> = BTreeMap::new();
    let mut judge_cache: BTreeMap<String, (f64, String, Option<String>)> = BTreeMap::new();
    let finished = true;
    let mut skipped_final = false;

    for (index, stage) in stages.iter().enumerate() {
        let name = stage_label(stage, index);
        let last_round = index + 1 == stages.len();
        let stage_sweeps = stage_sweeps(&a, stage)?;
        let mut generated_children = Vec::new();
        let mut mutation_parents = Vec::new();
        if let Some(smith_name) = &stage.smith {
            let smith = a
                .smiths
                .iter()
                .find(|smith| smith.name == *smith_name)
                .expect("validated smith");
            let parent_sampling = Policy {
                sample: a.policy.sample.map(|limit| {
                    if limit > 1 {
                        limit.saturating_sub(1).max(1)
                    } else {
                        limit
                    }
                }),
                seed: a.policy.seed,
                promote: Promote::Never,
            };
            let parents = sample_candidates(&pool, &candidates, &parent_sampling, name);
            mutation_parents = parents.clone();
            pool = parents.clone();
            let mut children = Vec::new();
            let mutation_call_limit =
                a.policy.sample.map_or(
                    usize::MAX,
                    |limit| {
                        if limit > 1 { limit - 1 } else { limit }
                    },
                );
            let mut mutation_attempts = 0usize;
            'parents: for parent_index in parents.iter().copied() {
                for child_number in 0..smith.children {
                    if mutation_attempts >= mutation_call_limit {
                        break 'parents;
                    }
                    mutation_attempts += 1;
                    let parent = candidates[parent_index].as_ref();
                    let comparisons: Vec<_> = parents
                        .iter()
                        .map(|&index| (candidates[index].as_ref(), ranked.get(&index)))
                        .collect();
                    let smith_input = smith_projection(
                        parent,
                        &smith.allow,
                        ranked.get(&parent_index),
                        &comparisons,
                        child_number + 1,
                    )?;
                    let child_id =
                        smith_candidate_id(&parent.id, name, &smith.name, child_number + 1);
                    let child_dir = candidate_root.join(&child_id);
                    std::fs::create_dir_all(&child_dir)?;
                    let (patch_response, smith_trace) = match run_smith(
                        &uzda,
                        smith_harnesses
                            .get(smith_name)
                            .expect("smith harness prepared"),
                        &smith_input,
                        Duration::from_secs(120),
                        &mut last_interrupt,
                    )
                    .await
                    {
                        Ok(Some(response)) => response,
                        Ok(None) => {
                            std::fs::write(
                                child_dir.join("smith.json"),
                                serde_json::to_vec_pretty(
                                    &serde_json::json!({"parent":parent.id,"accepted":false,"reason":"smith returned no valid response"}),
                                )?,
                            )?;
                            continue;
                        }
                        Err(error) => {
                            std::fs::write(
                                child_dir.join("smith.json"),
                                serde_json::to_vec_pretty(
                                    &serde_json::json!({"parent":parent.id,"accepted":false,"reason":format!("{error:#}")}),
                                )?,
                            )?;
                            continue;
                        }
                    };
                    let patched =
                        apply_smith_patches(&parent.harness, &patch_response, &smith.allow);
                    let child_harness = match patched {
                        Ok(harness) => {
                            let harness_path = child_dir.join("harness.yaml");
                            std::fs::write(&harness_path, dump(&harness)?)?;
                            let valid = std::process::Command::new(&uzda)
                                .arg("validate")
                                .arg(&harness_path)
                                .output()
                                .is_ok_and(|output| output.status.success());
                            if !valid {
                                std::fs::write(
                                    child_dir.join("smith.json"),
                                    serde_json::to_vec_pretty(
                                        &serde_json::json!({"parent":parent.id,"accepted":false,"reason":"uzda validate failed","response":patch_response}),
                                    )?,
                                )?;
                                continue;
                            }
                            harness
                        }
                        Err(error) => {
                            std::fs::write(
                                child_dir.join("smith.json"),
                                serde_json::to_vec_pretty(
                                    &serde_json::json!({"parent":parent.id,"accepted":false,"reason":format!("{error:#}"),"response":patch_response}),
                                )?,
                            )?;
                            continue;
                        }
                    };
                    let source = candidates[parent_index].as_ref();
                    let child = Candidate {
                        id: child_id.clone(),
                        display_name: child_id.clone(),
                        harness_name: source.harness_name.clone(),
                        values: source.values.clone(),
                        sweep_labels: source.sweep_labels.clone(),
                        harness: child_harness,
                        replay: None,
                    };
                    let harness_text = dump(&child.harness)?;
                    std::fs::write(
                        child_dir.join("origin.yaml"),
                        dump(
                            &serde_json::json!({"id":child_id,"parent":source.id,"stage":name,"smith":smith.name,"created":rid,"harness_hash":format!("sha256:{}",hash_bytes(harness_text.as_bytes()))}),
                        )?,
                    )?;
                    std::fs::write(
                        child_dir.join("smith.json"),
                        serde_json::to_vec_pretty(
                            &serde_json::json!({"parent":source.id,"accepted":true,"input":smith_input,"response":patch_response,"trace":smith_trace}),
                        )?,
                    )?;
                    candidates.push(Box::new(child));
                    children.push(candidates.len() - 1);
                }
            }
            generated_children = children;
            pool.extend(generated_children.iter().copied());
        }
        let mut stage_grid = if index == 0 {
            if a.policy.sample.is_some() {
                vec![pool.len()]
            } else {
                initial_candidate_grid(&a)?
            }
        } else {
            vec![pool.len()]
        };
        if !stage_sweeps.is_empty() {
            let parent_count = pool.len();
            let parents = std::mem::take(&mut pool);
            stage_grid = vec![parent_count];
            stage_grid.extend(sweep_grid_dimensions(&stage_sweeps)?);
            let mut variants_by_parent = Vec::with_capacity(parents.len());
            for &parent_index in &parents {
                let (parent_display, parent_harness, parent_harness_name) = {
                    let parent = candidates[parent_index].as_ref();
                    (
                        parent.display_name.clone(),
                        parent.harness.clone(),
                        parent.harness_name.clone(),
                    )
                };
                let variant_count = sweep::candidate_count(&stage_sweeps, 1)?;
                let ordinals = candidate_ordinals(
                    variant_count,
                    a.policy.sample,
                    a.policy.seed,
                    &format!("{name}:{parent_display}"),
                );
                let mut variants = sweep::expand_ordinals(
                    &format!("{}-{}", parent_display, name),
                    parent_harness,
                    &stage_sweeps,
                    &ordinals,
                )?;
                for variant in &mut variants {
                    variant.display_name = format!("{}-{}", parent_display, variant.display_name);
                    variant.harness_name = parent_harness_name.clone();
                    let mut labels = candidates[parent_index].sweep_labels.clone();
                    labels.extend(std::mem::take(&mut variant.sweep_labels));
                    variant.sweep_labels = labels;
                }
                variants_by_parent.push(variants);
            }
            for (variant_offset, _) in variants_by_parent[0].iter().enumerate() {
                for (parent_offset, parent_variants) in variants_by_parent.iter().enumerate() {
                    let parent_index = parents[parent_offset];
                    let variant = parent_variants[variant_offset].clone();
                    let parent_id = candidates[parent_index].id.clone();
                    let variant_index = candidates.len();
                    let cdir = candidate_root.join(&variant.id);
                    std::fs::create_dir_all(&cdir)?;
                    let harness_path = cdir.join("harness.yaml");
                    let hs = dump(&variant.harness)?;
                    std::fs::write(&harness_path, &hs)?;
                    std::fs::write(
                        cdir.join("origin.yaml"),
                        dump(&serde_json::json!({
                            "id": variant.id,
                            "parent": parent_id,
                            "stage": name,
                            "sweeps": variant.values,
                            "harness_hash": format!("sha256:{}", hash_bytes(hs.as_bytes())),
                            "created": rid,
                        }))?,
                    )?;
                    candidates.push(Box::new(variant));
                    pool.push(variant_index);
                }
            }
        }
        if last_round && matches!(a.policy.promote, Promote::Better) {
            for base in &a.harnesses {
                let mut harness: Value = yaml(&root.join(&base.harness))?;
                apply_provider_overrides(&mut harness)?;
                let id = format!("baseline-{}", base.name);
                let candidate = Candidate {
                    id: id.clone(),
                    display_name: id.clone(),
                    harness_name: base.name.clone(),
                    values: BTreeMap::new(),
                    sweep_labels: BTreeMap::new(),
                    harness,
                    replay: None,
                };
                let cdir = candidate_root.join(&id);
                std::fs::create_dir_all(&cdir)?;
                let text = dump(&candidate.harness)?;
                std::fs::write(cdir.join("harness.yaml"), &text)?;
                std::fs::write(
                    cdir.join("origin.yaml"),
                    dump(&serde_json::json!({
                        "id": id,
                        "baseline": true,
                        "harness_hash": format!("sha256:{}", hash_bytes(text.as_bytes())),
                        "created": rid,
                    }))?,
                )?;
                candidates.push(Box::new(candidate));
                pool.push(candidates.len() - 1);
            }
            stage_grid = vec![pool.len()];
        }
        if a.policy.sample.is_some() && stage.smith.is_none() {
            let baseline: Vec<_> = pool
                .iter()
                .copied()
                .filter(|&index| candidates[index].id.starts_with("baseline-"))
                .collect();
            let ordinary: Vec<_> = pool
                .iter()
                .copied()
                .filter(|&index| !candidates[index].id.starts_with("baseline-"))
                .collect();
            let sample_policy = Policy {
                sample: a.policy.sample.map(|n| n.saturating_sub(baseline.len())),
                seed: a.policy.seed,
                promote: Promote::Never,
            };
            pool = baseline;
            pool.extend(sample_candidates(
                &ordinary,
                &candidates,
                &sample_policy,
                name,
            ));
        } else if stage.smith.is_some() && a.policy.sample.is_some() {
            pool = sample_mutation_pool(
                &mutation_parents,
                &generated_children,
                &candidates,
                &a.policy,
                name,
            );
        } else if stage.smith.is_none() {
            pool = sample_candidates(&pool, &candidates, &a.policy, name);
        }
        if a.policy.sample.is_some() {
            stage_grid = vec![pool.len()];
        }
        let stage_metric_names = stage_metrics(&a, stage);

        let results = if index == 0 {
            run_root.join("results")
        } else {
            run_root.join("rounds").join(name).join("results")
        };
        let mut round = Vec::new();
        let mut skipped = false;
        let mut table_started = false;
        for &candidate_index in &pool {
            let candidate = candidates[candidate_index].as_ref();
            if !table_started {
                output.begin_stage_table(name, &stage_grid, &stage_metric_names)?;
                table_started = true;
            }
            let harness_path = candidate_root.join(&candidate.id).join("harness.yaml");
            let child_timeout = candidate
                .harness
                .pointer("/budget/time")
                .and_then(Value::as_u64)
                .map(|seconds| Duration::from_secs(seconds.saturating_add(5)))
                .unwrap_or(Duration::from_secs(60));

            let mut trial_aggregates = Vec::new();
            let mut complete = true;
            let mut interrupted = false;

            let progress = std::cell::Cell::new(0);
            let candidate_number = candidate_index + 1;
            let total_work = datasets
                .iter()
                .map(|dataset| dataset.tasks.len())
                .sum::<usize>()
                * stage.trials;
            let dataset_names: Vec<_> = datasets
                .iter()
                .map(|dataset| dataset.name.clone())
                .collect();
            let active_dataset = std::cell::Cell::new(0);
            let mut candidate_judge_feedback = Vec::new();
            let mut candidate_status = vec![format!("harness={}", candidate.harness_name)];
            candidate_status.extend(a.sweeps.iter().filter_map(|sweep| {
                candidate
                    .sweep_labels
                    .get(&sweep.name)
                    .map(|label| format!("{}={label}", sweep.name))
            }));
            output.working(output::WorkProgress {
                candidate_number,
                datasets: &dataset_names,
                active_dataset: &active_dataset,
                done: &progress,
                total: total_work,
                candidate_status: &candidate_status.join("  "),
            }, async {
                for trial in 0..stage.trials {
                    let mut aggregate = vec![Aggregate::default(); a.metrics.len()];
                    for (dataset_index, dataset) in datasets.iter().enumerate() {
                        active_dataset.set(dataset_index);
                        for task in &dataset.tasks {
                            let remaining = Duration::MAX;
                            let begun = std::time::Instant::now();
                            let replay_record = candidate.replay.as_ref().and_then(|records| {
                                records.get(&(dataset.name.clone(), task.name.clone()))
                                    .or_else(|| records.get(&(String::new(), task.name.clone())))
                            });
                            let execution_key = if candidate.replay.is_none() {
                                let key = serde_json::json!({
                                    "harness": candidate.harness,
                                    "dataset": dataset.name,
                                    "task": task.name,
                                    "trial": trial,
                                    "chat": dataset.chat,
                                    "input": task.input,
                                    "turns": task.turns,
                                });
                                Some(hash_bytes(serde_json::to_string(&key)?.as_bytes()))
                            } else {
                                None
                            };
                            let result = if let Some(record) = replay_record {
                                let answer = record.answer.clone().or_else(|| {
                                    record.conversation.iter()
                                        .rev()
                                        .find(|message| message.role == "assistant")
                                        .map(|message| message.content.clone())
                                });
                                let failed = record.code.is_some_and(|code| code != 0) || answer.is_none();
                                Ok((ryskat::run::Run {
                                    status: if failed { ryskat::run::RunStatus::Failed } else { ryskat::run::RunStatus::Ok },
                                    answer,
                                    steps: None,
                                    tokens: record.tokens,
                                    wall: record.wall.unwrap_or(0.0),
                                    reason: failed.then(|| "trace_failed_or_missing_answer".into()),
                                }, dump(record)?))
                            } else if candidate.replay.is_some() {
                                Ok((ryskat::run::Run {
                                    status: ryskat::run::RunStatus::Failed,
                                    answer: None, steps: None, tokens: None, wall: 0.0,
                                    reason: Some("trace_missing_task".into()),
                                }, String::new()))
                            } else if let Some(cached) = execution_key.as_ref().and_then(|key| execution_cache.get(key)) {
                                Ok(cached.clone())
                            } else {
                                let executed = if dataset.chat {
                                    ryskat::run::execute_script(&uzda, &harness_path, &task.turns, child_timeout.min(remaining), &mut last_interrupt).await
                                } else {
                                    ryskat::run::execute(&uzda, &harness_path, &task.input, child_timeout.min(remaining), &mut last_interrupt).await
                                };
                                if let (Some(key), Ok((run, trace))) = (execution_key.as_ref(), &executed)
                                    && run.status == ryskat::run::RunStatus::Ok
                                {
                                    execution_cache.insert(key.clone(), (run.clone(), trace.clone()));
                                }
                                executed
                            };
                            let (usage, trace, error) = match result {
                                Ok((usage, trace)) => {
                                    let error = (usage.status != ryskat::run::RunStatus::Ok)
                                        .then(|| usage.reason.clone().unwrap_or_else(|| "child_failed".into()));
                                    (usage, trace, error)
                                }
                                Err(e) => (ryskat::run::Run {
                                    status: ryskat::run::RunStatus::Failed,
                                    answer: None, steps: None, tokens: None,
                                    wall: begun.elapsed().as_secs_f64(),
                                    reason: Some(format!("{e:#}")),
                                }, String::new(), Some("runner_error".into())),
                            };
                            if error.as_deref() == Some("abort") { bail!("interrupted"); }
                            if error.as_deref() == Some("interrupted") {
                                progress.set(progress.get() + 1);
                                interrupted = true;
                                break;
                            }
                            let mut checks = BTreeMap::new();
                            let mut metric_errors = BTreeMap::new();
                            let mut probe_results: BTreeMap<String, Result<Value, String>> = BTreeMap::new();
                            for (metric, combined) in a.metrics.iter().zip(&mut aggregate) {
                                if !stage_metric_names.contains(&metric.name) {
                                    continue;
                                }
                                let answer = usage.answer.as_deref().filter(|_| error.is_none());
                                let check = if metric.is_check() {
                                    Some(
                                        answer
                                            .and_then(|answer| metric.check(answer, &task.expected))
                                            .unwrap_or(false),
                                    )
                                } else {
                                    answer.and_then(|answer| metric.check(answer, &task.expected))
                                };
                                if metric.is_check() { checks.insert(&metric.name, check); }
                                let value = if let Some(calc) = metric.calc.as_deref() {
                                    match calc {
                                        "tokens" => replay_record.and_then(|record| record.tokens).or(usage.tokens).map(|n| n as f64),
                                        "wall" => replay_record.and_then(|record| record.wall).or_else(|| candidate.replay.is_none().then_some(usage.wall)),
                                        _ => check.map(|value| if value { 1.0 } else { 0.0 }),
                                    }
                                } else if let Some(judge_name) = &metric.judge {
                                    {
                                        let payload = serde_json::json!({
                                            "dataset": dataset.name,
                                            "task": task.name,
                                            "input": task.input,
                                            "turns": task.turns,
                                            "expected": task.expected,
                                            "answer": usage.answer,
                                            "trace": trace,
                                        });
                                        let judge_path = judge_harnesses.get(judge_name).expect("judge harness prepared");
                                        let judge_key = hash_bytes(serde_json::to_string(&serde_json::json!({
                                            "judge_harness": std::fs::read(judge_path)?,
                                            "payload": payload,
                                        }))?.as_bytes());
                                        let scored = if let Some(cached) = judge_cache.get(&judge_key) {
                                            Ok(cached.clone())
                                        } else {
                                            let scored = run_judge(
                                                &uzda,
                                                judge_path,
                                                &payload,
                                                child_timeout.min(remaining),
                                                &mut last_interrupt,
                                            ).await;
                                            if let Ok(value) = &scored {
                                                judge_cache.insert(judge_key, value.clone());
                                            }
                                            scored
                                        };
                                        match scored {
                                            Ok((score, raw, comment)) => {
                                                candidate_judge_feedback.push(serde_json::json!({
                                                    "dataset": dataset.name,
                                                    "task": task.name,
                                                    "score": score,
                                                    "comment": comment,
                                                }));
                                                let dir = results.join(&candidate.id).join(&dataset.name).join(&task.name).join(format!("trial-{}", trial + 1));
                                                std::fs::create_dir_all(&dir)?;
                                                std::fs::write(dir.join(format!("judge-{judge_name}.json")), raw)?;
                                                Some(score)
                                            }
                                            Err(error) => {
                                                metric_errors.insert(metric.name.clone(), format!("{error:#}"));
                                                None
                                            }
                                        }
                                    }
                                } else if let Some(probe_name) = &metric.probe {
                                    if !probe_results.contains_key(probe_name) {
                                        let result = if error.is_some() {
                                            Err("candidate execution failed".to_owned())
                                        } else {
                                            let probe = a.probes.iter().find(|probe| probe.name == *probe_name).expect("validated probe");
                                            let payload = serde_json::json!({"dataset":dataset.name,"task":task.name,"input":task.input,"expected":task.expected,"answer":usage.answer,"trace":trace});
                                            match run_probe(probe, &root, &payload, remaining).await {
                                                Ok((value, stdout, stderr)) => {
                                                    let dir = results.join(&candidate.id).join(&dataset.name).join(&task.name).join(format!("trial-{}", trial + 1));
                                                    std::fs::create_dir_all(&dir)?;
                                                    std::fs::write(dir.join(format!("probe-{probe_name}.json")), stdout)?;
                                                    std::fs::write(dir.join(format!("probe-{probe_name}.stderr")), stderr)?;
                                                    Ok(value)
                                                }
                                                Err(error) => Err(format!("{error:#}")),
                                            }
                                        };
                                        probe_results.insert(probe_name.clone(), result);
                                    }
                                    match probe_results.get(probe_name).expect("probe result cached") {
                                        Ok(value) => {
                                            let field = metric.field.as_deref().expect("validated probe field");
                                            let scalar = value.get(field).and_then(Value::as_f64);
                                            if scalar.is_none() {
                                                metric_errors.insert(metric.name.clone(), format!("probe output missing numeric field {field:?}"));
                                            }
                                            scalar
                                        }
                                        Err(error) => {
                                            metric_errors.insert(metric.name.clone(), error.clone());
                                            None
                                        }
                                    }
                                } else {
                                    None
                                };
                                combined.add(value);
                            }
                            let dir = results.join(&candidate.id).join(&dataset.name).join(&task.name).join(format!("trial-{}", trial + 1));
                            std::fs::create_dir_all(&dir)?;
                            std::fs::write(dir.join("trace.yaml"), trace)?;
                            std::fs::write(dir.join("usage.yaml"), dump(&usage)?)?;
                            if let Some(answer) = &usage.answer { std::fs::write(dir.join("answer.txt"), answer)?; }
                            let record = serde_json::json!({"task":task.name,"dataset":dataset.name,"candidate":candidate.id,"expected":task.expected,"actual":usage.answer,"checks":checks,"metric_errors":metric_errors,"error":error});
                            std::fs::write(dir.join("metric.yaml"), dump(&record)?)?;
                            complete &= error.is_none();
                            progress.set(progress.get() + 1);
                        }
                        if interrupted { break; }
                    }
                    if interrupted { break; }
                    trial_aggregates.push(aggregate);
                }
                Ok::<_, anyhow::Error>(progress.get())
            }).await??;

            let metrics: BTreeMap<_, _> =
                metric_values(&a, &trial_aggregates).into_iter().collect();
            output.append_stage_row(candidate_number, &metrics, &stage_metric_names)?;
            round.push(Rank {
                name: candidate.id.clone(),
                eligible: complete
                    && !interrupted
                    && metrics[stage
                        .by
                        .as_deref()
                        .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
                        .or_else(|| stage_metric_names.first().map(String::as_str))
                        .or_else(|| a.metrics.first().map(|metric| metric.name.as_str()))
                        .expect("validated stage metric")]
                    .is_some(),
                metrics,
                checks: BTreeMap::new(),
                judge_feedback: candidate_judge_feedback,
                stage: name.to_owned(),
            });
            if interrupted {
                skipped = true;
                break;
            }
        }
        if skipped {
            output.comment(&if last_round {
                format!("{name}: skipped; no winner selected")
            } else {
                format!(
                    "{name}: skipped; next round gets the same {} candidates",
                    pool.len()
                )
            })?;
            skipped_final = last_round;
            if !last_round {
                continue;
            }
            break;
        }

        let outcome = {
            for row in &mut round {
                row.checks = stage
                    .checks
                    .iter()
                    .map(|check| {
                        let passed = row.metrics[&check.metric].is_some_and(|value| {
                            check.min.is_none_or(|min| value >= min)
                                && check.max.is_none_or(|max| value <= max)
                        });
                        (check.name.clone(), passed)
                    })
                    .collect();
                row.eligible &= row.checks.values().all(|passed| *passed);
            }
            selected = stage_candidates(&a, stage, &round);
            output::RoundOutcome::Ranked {
                selected: &selected,
                last_round,
            }
        };

        if last_round && matches!(a.policy.promote, Promote::Better) {
            let primary = stage
                .by
                .as_deref()
                .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
                .or_else(|| stage_metric_names.first().map(String::as_str))
                .expect("validated primary metric");
            let baseline_scores: BTreeMap<_, _> = round
                .iter()
                .filter(|row| row.name.starts_with("baseline-"))
                .filter_map(|row| {
                    row.metrics[primary]
                        .map(|score| (row.name.trim_start_matches("baseline-").to_owned(), score))
                })
                .collect();
            let promoted = selected.iter().find_map(|id| {
                let row = round.iter().find(|row| row.name == *id)?;
                if !row.eligible || id.starts_with("baseline-") {
                    return None;
                }
                let candidate = candidates.iter().find(|candidate| candidate.id == *id)?;
                let baseline = *baseline_scores.get(&candidate.harness_name)?;
                let score = row.metrics[primary]?;
                let metric = a.metrics.iter().find(|metric| metric.name == primary)?;
                let better = if metric.is_higher_better() {
                    score > baseline
                } else {
                    score < baseline
                };
                better.then_some((
                    candidate.harness_name.clone(),
                    candidate.harness.clone(),
                    score,
                    baseline,
                ))
            });
            if let Some((harness_name, harness, score, baseline)) = promoted {
                let destination = run_root.join("promoted").join(&harness_name);
                std::fs::create_dir_all(&destination)?;
                std::fs::write(destination.join("harness.yaml"), dump(&harness)?)?;
                std::fs::write(
                    destination.join("promotion.yaml"),
                    dump(&serde_json::json!({
                        "harness": harness_name,
                        "metric": primary,
                        "score": score,
                        "baseline": baseline,
                        "source_modified": false,
                    }))?,
                )?;
                output.comment(&format!(
                    "promoted artifact: {}",
                    destination.join("harness.yaml").display()
                ))?;
            } else {
                output.comment("promotion: no selected candidate beat its evaluated baseline")?;
            }
        }
        output.stage_result(name, outcome)?;
        let winner_headers: Vec<String> = std::iter::once("№".to_owned())
            .chain(a.sweeps.iter().map(|sweep| sweep.name.clone()))
            .collect();
        let winner_rows: Vec<Vec<String>> = selected
            .iter()
            .filter_map(|id| {
                candidates
                    .iter()
                    .position(|candidate| candidate.id == *id)
                    .map(|index| {
                        let candidate = candidates[index].as_ref();
                        std::iter::once((index + 1).to_string())
                            .chain(a.sweeps.iter().map(|sweep| {
                                candidate
                                    .sweep_labels
                                    .get(&sweep.name)
                                    .cloned()
                                    .unwrap_or_else(|| "—".into())
                            }))
                            .collect()
                    })
            })
            .collect();
        output.winners_table(&winner_headers, &winner_rows)?;
        for (&candidate_index, row) in pool.iter().zip(round) {
            ranked.insert(candidate_index, row);
        }

        if selected.is_empty() {
            output.comment(&format!(
                "{name}: no candidate met the selection requirements"
            ))?;
            break;
        }
        // Restore global order for presentation and deterministic ties in the next round.
        pool.retain(|&candidate| selected.iter().any(|id| *id == candidates[candidate].id));
    }
    let ranked: Vec<_> = ranked.into_values().collect();
    let selected = write_reports(&run_root, &a, &rid, &ranked, finished, &selected)?;
    let winner = selected
        .first()
        .and_then(|id| candidates.iter().position(|candidate| candidate.id == *id))
        .map(|index| (index + 1).to_string())
        .unwrap_or_else(|| "none".into());

    output.comment(&format!(
        "winner: {winner}\nreport: {}",
        run_root.join("report.md").display()
    ))?;
    if !finished {
        bail!("arena stopped before completing the tournament");
    }
    if skipped_final {
        bail!("final round skipped");
    }
    if selected.is_empty() {
        bail!("no candidate met the selection requirements");
    }
    Ok(())
}

#[cfg(test)]
mod stage_metric_tests {
    use super::{
        Aggregate, Arena, Budget, Metric, Policy, Promote, Stage, Sweep, initial_candidate_grid,
        metric_values, smith_candidate_id, stage_metrics, sweep_grid_dimensions,
    };
    use serde_json::Value;
    use std::collections::BTreeMap;

    fn stage() -> Stage {
        Stage {
            name: Some("screen".into()),
            stage: None,
            metrics: vec!["exact".into()],
            checks: Vec::new(),
            by: Some("exact".into()),
            tie_break: Vec::new(),
            keep: 1,
            sweeps: Vec::new(),
            smith: None,
            trials: 1,
        }
    }

    #[test]
    fn smith_children_have_unique_ids_across_stages() {
        assert_eq!(
            smith_candidate_id("strict", "generation_1", "improve", 1),
            "strict-generation_1-improve-1"
        );
        assert_ne!(
            smith_candidate_id("strict", "generation_1", "improve", 1),
            smith_candidate_id("strict", "generation_2", "improve", 1)
        );
    }

    #[test]
    fn candidate_grid_uses_harness_sweep_and_trace_dimensions() {
        let sweeps = vec![
            Sweep {
                name: "prompt".into(),
                fields: BTreeMap::from([(
                    "prompts[research].text".into(),
                    vec![Value::Null, Value::Null, Value::Null],
                )]),
            },
            Sweep {
                name: "temperature".into(),
                fields: BTreeMap::from([(
                    "models[default].params.temperature".into(),
                    vec![Value::Null; 5],
                )]),
            },
        ];
        let arena = Arena {
            harnesses: vec![
                super::HarnessRef {
                    name: "a".into(),
                    harness: "a.yaml".into(),
                },
                super::HarnessRef {
                    name: "b".into(),
                    harness: "b.yaml".into(),
                },
            ],
            chats: Vec::new(),
            datasets: Vec::new(),
            metrics: Vec::new(),
            judges: Vec::new(),
            smiths: Vec::new(),
            probes: Vec::new(),
            traces: Vec::new(),
            select: None,
            stages: Vec::new(),
            sweeps,
            policy: Policy::default(),
            budget: Budget::default(),
        };
        assert_eq!(initial_candidate_grid(&arena).unwrap(), vec![2, 3, 5]);
        assert_eq!(
            super::candidate_ordinals(30, Some(12), 42, "initial").len(),
            12
        );
        let reversed: Vec<_> = arena.sweeps.iter().cloned().rev().collect();
        assert_eq!(sweep_grid_dimensions(&reversed).unwrap(), vec![5, 3]);

        let trace_arena = Arena {
            traces: vec![
                super::TraceCandidateRef {
                    name: "a".into(),
                    path: "a.yaml".into(),
                },
                super::TraceCandidateRef {
                    name: "b".into(),
                    path: "b.yaml".into(),
                },
            ],
            ..arena
        };
        assert_eq!(initial_candidate_grid(&trace_arena).unwrap(), vec![2]);
    }

    #[test]
    fn arena_defaults_allow_omitting_everything_but_datasets_and_metrics() {
        let arena: Arena = serde_saphyr::from_str(
            "datasets: [{name: sample, path: tasks.yaml}]\nmetrics: [{name: exact, calc: exact_normal}]\n",
        )
        .unwrap();
        assert!(arena.harnesses.is_empty());
        assert!(arena.chats.is_empty());
        assert!(arena.traces.is_empty());
        assert!(arena.stages.is_empty());
        assert_eq!(arena.policy.sample, None);
        assert_eq!(arena.policy.seed, 0);
        let with_budget: Arena = serde_saphyr::from_str(
            "datasets: [{name: sample, path: tasks.yaml}]\nmetrics: [{name: exact, calc: exact_normal}]\nbudget: {runs: 10}\n",
        )
        .unwrap();
        assert_eq!(with_budget.budget.runs, Some(10));
        let stages = super::effective_stages(&arena);
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].keep, 1);
    }

    #[test]
    fn check_metrics_report_success_rate_across_tasks_and_trials() {
        let exact = Metric {
            name: "exact".into(),
            calc: Some("exact_normal".into()),
            judge: None,
            probe: None,
            field: None,
            params: BTreeMap::new(),
        };
        let wall = Metric {
            name: "wall".into(),
            calc: Some("wall".into()),
            judge: None,
            probe: None,
            field: None,
            params: BTreeMap::new(),
        };
        let trials = vec![
            vec![
                Aggregate {
                    values: vec![1.0, 0.0, 1.0, 0.0],
                },
                Aggregate {
                    values: vec![2.0, 4.0],
                },
            ],
            vec![
                Aggregate {
                    values: vec![1.0, 1.0, 1.0, 0.0],
                },
                Aggregate {
                    values: vec![1.0, 3.0],
                },
            ],
        ];
        let arena = Arena {
            harnesses: Vec::new(),
            chats: Vec::new(),
            datasets: Vec::new(),
            metrics: vec![exact, wall],
            judges: Vec::new(),
            smiths: Vec::new(),
            probes: Vec::new(),
            traces: Vec::new(),
            select: None,
            stages: Vec::new(),
            sweeps: Vec::new(),
            policy: Policy::default(),
            budget: Budget::default(),
        };

        let values: BTreeMap<_, _> = metric_values(&arena, &trials).into_iter().collect();
        assert_eq!(values["exact"], Some(5.0 / 8.0));
        assert_eq!(values["wall"], Some(2.5));
    }

    #[test]
    fn sampled_sweep_ordinals_are_seeded_and_preserve_manifest_order() {
        let first = super::candidate_ordinals(1_000_000, Some(7), 42, "stage-1");
        assert_eq!(first.len(), 7);
        assert!(first.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            first,
            super::candidate_ordinals(1_000_000, Some(7), 42, "stage-1")
        );
        assert_ne!(
            first,
            super::candidate_ordinals(1_000_000, Some(7), 43, "stage-1")
        );
    }

    #[test]
    fn improvement_budget_repeats_the_complete_stage_cycle() {
        let mut baseline = stage();
        baseline.name = Some("baseline".into());
        let mut improve = stage();
        improve.name = Some("improve".into());
        improve.smith = Some("smith".into());
        let arena = Arena {
            stages: vec![baseline, improve],
            budget: Budget { runs: Some(3) },
            policy: Policy {
                sample: Some(1),
                seed: 0,
                promote: Promote::Never,
            },
            ..serde_saphyr::from_str::<Arena>(
                "datasets: [{name: sample, path: tasks.yaml}]\nmetrics: [{name: exact, calc: exact_normal}]\n",
            )
            .unwrap()
        };
        let names: Vec<_> = super::effective_stages(&arena)
            .iter()
            .map(|round| round.name.clone().unwrap())
            .collect();
        assert_eq!(names, ["baseline", "improve", "improve-2", "improve-3"]);
    }

    #[test]
    fn candidate_sampling_is_stable_and_seeded() {
        let candidates: Vec<Box<super::Candidate>> = (0..12)
            .map(|index| {
                Box::new(super::Candidate {
                    id: format!("candidate-{index}"),
                    display_name: format!("candidate-{index}"),
                    harness_name: "base".into(),
                    values: BTreeMap::new(),
                    sweep_labels: BTreeMap::new(),
                    harness: Value::Null,
                    replay: None,
                })
            })
            .collect();
        let pool: Vec<_> = (0..candidates.len()).collect();
        let policy = Policy {
            sample: Some(4),
            seed: 17,
            promote: Promote::Never,
        };
        let first = super::sample_candidates(&pool, &candidates, &policy, "screen");
        assert_eq!(first.len(), 4);
        assert_eq!(
            first,
            super::sample_candidates(&pool, &candidates, &policy, "screen")
        );
        assert_ne!(
            first,
            super::sample_candidates(
                &pool,
                &candidates,
                &Policy {
                    sample: Some(4),
                    seed: 18,
                    promote: Promote::Never,
                },
                "screen"
            )
        );
        assert_eq!(
            pool,
            super::sample_candidates(&pool, &candidates, &Policy::default(), "screen")
        );

        let parents = vec![0, 1];
        let children = vec![2, 3, 4, 5];
        let selected =
            super::sample_mutation_pool(&parents, &children, &candidates, &policy, "mutate");
        assert_eq!(selected.len(), 4);
        assert!(selected.iter().any(|index| children.contains(index)));
        assert!(selected.iter().any(|index| parents.contains(index)));

        let child_only = super::sample_mutation_pool(
            &parents,
            &children,
            &candidates,
            &Policy {
                sample: Some(1),
                seed: 17,
                promote: Promote::Never,
            },
            "mutate",
        );
        assert_eq!(child_only.len(), 1);
        assert!(child_only.iter().all(|index| children.contains(index)));
    }

    #[test]
    fn judge_accepts_any_finite_json_number() {
        for raw in ["-12.5", "0", "1", "1e100"] {
            assert!(super::parse_judge_result(raw).is_ok(), "{raw}");
        }
        assert_eq!(
            super::parse_judge_result(r#"{"score":8,"comment":"good"}"#).unwrap(),
            (8.0, Some("good".into()))
        );
        for raw in [
            "\"1\"",
            "true",
            "null",
            "[]",
            "{}",
            "NaN",
            r#"{"score":"8","comment":"bad"}"#,
            r#"{"score":8,"comment":"  "}"#,
        ] {
            assert!(super::parse_judge_result(raw).is_err(), "{raw}");
        }
    }

    #[test]
    fn stage_metrics_only_selects_declared_metrics() {
        let arena = Arena {
            harnesses: Vec::new(),
            chats: Vec::new(),
            datasets: Vec::new(),
            metrics: vec![
                Metric {
                    name: "exact".into(),
                    calc: Some("exact_normal".into()),
                    judge: None,
                    probe: None,
                    field: None,
                    params: BTreeMap::new(),
                },
                Metric {
                    name: "wall".into(),
                    calc: Some("wall".into()),
                    judge: None,
                    probe: None,
                    field: None,
                    params: BTreeMap::new(),
                },
            ],
            judges: Vec::new(),
            smiths: Vec::new(),
            probes: Vec::new(),
            traces: Vec::new(),
            select: None,
            stages: Vec::new(),
            sweeps: Vec::new(),
            policy: Policy::default(),
            budget: Budget::default(),
        };
        assert_eq!(stage_metrics(&arena, &stage()), vec!["exact"]);
        let mut default_stage = stage();
        default_stage.metrics.clear();
        assert_eq!(stage_metrics(&arena, &default_stage), vec!["exact", "wall"]);
    }
}

#[derive(Default, Clone)]
struct Aggregate {
    values: Vec<f64>,
}

impl Aggregate {
    fn add(&mut self, value: Option<f64>) {
        if let Some(value) = value {
            self.values.push(value);
        }
    }

    fn median(&self) -> Option<f64> {
        median(&self.values)
    }
}

fn median(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    if values.len().is_multiple_of(2) {
        Some((values[middle - 1] + values[middle]) / 2.0)
    } else {
        Some(values[middle])
    }
}

fn metric_values(a: &Arena, trials: &[Vec<Aggregate>]) -> Vec<(String, Option<f64>)> {
    a.metrics
        .iter()
        .enumerate()
        .map(|(index, metric)| {
            let value = if metric.is_check() || metric.judge.is_some() {
                let values: Vec<_> = trials
                    .iter()
                    .filter_map(|trial| trial.get(index))
                    .flat_map(|aggregate| aggregate.values.iter().copied())
                    .filter(|value| value.is_finite())
                    .collect();
                mean(&values)
            } else {
                let values: Vec<_> = trials
                    .iter()
                    .filter_map(|trial| {
                        let aggregate = trial.get(index)?;
                        aggregate.median()
                    })
                    .filter(|value| value.is_finite())
                    .collect();
                median(&values)
            };
            (metric.name.clone(), value)
        })
        .collect()
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        None
    } else {
        Some(values.iter().sum::<f64>() / values.len() as f64)
    }
}

impl Metric {
    fn is_higher_better(&self) -> bool {
        self.is_check() || self.judge.is_some()
    }
    fn is_check(&self) -> bool {
        matches!(
            self.calc.as_deref(),
            Some("exact_normal" | "single_line" | "length_max")
        )
    }
    fn max_chars(&self) -> Option<u64> {
        self.params.get("max_chars").and_then(Value::as_u64)
    }
    fn check(&self, answer: &str, expected: &str) -> Option<bool> {
        match self.calc.as_deref() {
            Some("exact_normal") => Some(normalize(answer) == normalize(expected)),
            Some("single_line") => Some(single_line(answer)),
            Some("length_max") => Some(
                self.max_chars()
                    .is_some_and(|max| answer.trim().chars().count() as u64 <= max),
            ),
            _ => None,
        }
    }
}

fn single_line(answer: &str) -> bool {
    let answer = answer.trim();
    if answer.is_empty()
        || answer
            .chars()
            .any(|c| matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'))
    {
        return false;
    }
    let lower = answer.to_lowercase();
    !["answer"].iter().any(|prefix| {
        lower.strip_prefix(prefix).is_some_and(|rest| {
            rest.chars()
                .next()
                .is_none_or(|c| !c.is_alphanumeric() && c != '_')
        })
    })
}

fn normalize(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}
#[derive(Clone, serde::Serialize)]
struct Rank {
    name: String,
    metrics: BTreeMap<String, Option<f64>>,
    checks: BTreeMap<String, bool>,
    #[serde(default)]
    judge_feedback: Vec<Value>,
    eligible: bool,
    stage: String,
}

fn write_reports(
    root: &Path,
    a: &Arena,
    rid: &str,
    ranked: &[Rank],
    complete: bool,
    selected: &[String],
) -> Result<Vec<String>> {
    use std::fmt::Write as _;
    let selected_refs: Vec<_> = selected
        .iter()
        .filter(|_| complete)
        .filter_map(|id| {
            ranked
                .iter()
                .find(|row| row.name == *id)
                .map(|row| row.name.clone())
        })
        .collect();
    let winner = selected_refs.first().cloned();
    let best = serde_json::json!({"run_id":rid,"winner":winner,"selected":selected_refs,"candidates":ranked});
    std::fs::write(root.join("best.yaml"), dump(&best)?)?;
    let mut md = format!(
        "# Ryskat run\n\n- Run: `{rid}`\n- Effective provider configuration: `candidates/<candidate>/harness.yaml`\n\n## Latest round per candidate\n\n| Candidate | Round "
    );
    for metric in &a.metrics {
        write!(md, "| {} ", markdown_cell(&metric.name))?;
    }
    let checks: Vec<_> = effective_stages(a)
        .into_iter()
        .flat_map(|stage| stage.checks)
        .collect();
    for check in &checks {
        write!(md, "| {} ", markdown_cell(&check.name))?;
    }
    md.push_str("| Selection |\n|---|");
    md.push_str(&"---:|".repeat(a.metrics.len() + checks.len() + 2));
    md.push('\n');
    for row in ranked {
        write!(md, "| {} | {} ", row.name, row.stage)?;
        for metric in &a.metrics {
            write!(
                md,
                "| {} ",
                row.metrics[&metric.name].map_or_else(|| "—".into(), |v| format!("{v:.4}"))
            )?;
        }
        for check in &checks {
            write!(
                md,
                "| {} ",
                row.checks
                    .get(&check.name)
                    .map_or("—", |passed| if *passed { "true" } else { "false" })
            )?;
        }
        let outcome = if selected.iter().any(|candidate| candidate == &row.name) {
            "selected"
        } else if row.eligible {
            "not selected"
        } else {
            "rejected"
        };
        writeln!(md, "| {outcome} |")?;
    }
    writeln!(
        md,
        "\n## Winner\n\n`{}`",
        winner.as_deref().unwrap_or("none")
    )?;
    let mut judge_files = Vec::new();
    collect_judge_files(root, root, &mut judge_files)?;
    if !judge_files.is_empty() {
        md.push_str("\n## Judge comments\n\n");
        for path in judge_files {
            let Ok(value) = serde_json::from_slice::<Value>(&std::fs::read(&path)?) else {
                continue;
            };
            let Some(comment) = value.get("comment").and_then(Value::as_str) else {
                continue;
            };
            let relative = path.strip_prefix(root).unwrap_or(&path).display();
            let score = value
                .get("score")
                .and_then(Value::as_f64)
                .map(|score| format!(" (score: {score})"))
                .unwrap_or_default();
            writeln!(
                md,
                "- `{}`{} — {}",
                markdown_cell(&relative.to_string()),
                score,
                markdown_cell(comment)
            )?;
        }
    }
    std::fs::write(root.join("report.md"), md)?;
    Ok(selected_refs)
}

fn collect_judge_files(root: &Path, current: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(current)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            if path != root.join("judges") && path != root.join("smiths") {
                collect_judge_files(root, &path, files)?;
            }
        } else if entry.file_name().to_string_lossy().starts_with("judge-")
            && path.extension().is_some_and(|ext| ext == "json")
        {
            files.push(path);
        }
    }
    files.sort();
    Ok(())
}

fn markdown_cell(name: &str) -> String {
    name.replace('|', "\\|").replace(['\n', '\r'], " ")
}
