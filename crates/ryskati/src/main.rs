#![allow(dead_code)]

use anyhow::{Context, Result, bail};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Arena {
    harnesses: Vec<HarnessRef>,
    datasets: Vec<DatasetRef>,
    metrics: Vec<Metric>,
    #[serde(default)]
    select: Option<Select>,
    #[serde(default)]
    stages: Vec<Stage>,
    #[serde(default)]
    sweeps: Vec<Sweep>,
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
struct Task {
    name: String,
    input: String,
    expected: String,
}
#[derive(Debug, Deserialize)]
struct Metric {
    name: String,
    calc: String,
    #[serde(default)]
    field: Option<String>,
    #[serde(default)]
    params: BTreeMap<String, Value>,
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
    keep: usize,
    #[serde(default)]
    sweeps: Vec<String>,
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
#[derive(Debug, Deserialize)]
struct Budget {
    runs: usize,
    wall: f64,
}
#[derive(Clone)]
struct Candidate {
    id: String,
    display_name: String,
    values: BTreeMap<String, Value>,
    sweep_labels: BTreeMap<String, String>,
    harness: Value,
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
}

fn one() -> usize {
    1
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
    Ok((arena, root, datasets))
}
fn task_count(datasets: &[Dataset]) -> usize {
    datasets.iter().map(|d| d.tasks.len()).sum()
}

fn load_datasets(a: &Arena, root: &Path) -> Result<Vec<Dataset>> {
    if a.datasets.is_empty() {
        bail!("datasets must not be empty");
    }
    let mut names = BTreeSet::new();
    a.datasets
        .iter()
        .map(|d| {
            if !valid_name(&d.name) || !names.insert(&d.name) {
                bail!("invalid or duplicate dataset name {:?}", d.name);
            }
            let tasks: Vec<Task> = yaml(&root.join(&d.path))?;
            if tasks.is_empty() {
                bail!("dataset {} is empty", d.name);
            }
            let mut task_names = BTreeSet::new();
            for task in &tasks {
                if !valid_name(&task.name) || !task_names.insert(&task.name) {
                    bail!(
                        "dataset {}: invalid or duplicate task name {:?}",
                        d.name,
                        task.name
                    );
                }
            }
            Ok(Dataset {
                name: d.name.clone(),
                tasks,
            })
        })
        .collect()
}

fn validate_arena(a: &Arena, root: &Path, tasks: usize) -> Result<()> {
    if a.harnesses.is_empty() {
        bail!("harnesses must not be empty");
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
    let mut metric_names = BTreeSet::new();
    for metric in &a.metrics {
        if metric.name.trim().is_empty() || !metric_names.insert(&metric.name) {
            bail!("duplicate metric {}", metric.name);
        }
        if let Some(field) = &metric.field
            && (metric.calc != "exact_normal" || field != "expected")
        {
            bail!(
                "metric {}: only exact_normal supports field: expected",
                metric.name
            );
        }
        match metric.calc.as_str() {
            "length_max" if metric.max_chars().is_none_or(|n| n == 0) => {
                bail!(
                    "metric {}: length_max requires positive params.max_chars",
                    metric.name
                )
            }
            "exact_normal" | "single_line" | "length_max" | "tokens" | "wall" => {}
            other => bail!("unknown metric {other}"),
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
    if a.budget.runs == 0
        || Duration::try_from_secs_f64(a.budget.wall).map_or(true, |wall| wall.is_zero())
    {
        bail!("budget must be finite and positive")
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
    if a.stages.is_empty() && a.select.is_none() {
        bail!("stages must not be empty");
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
        let stage_metrics: Vec<&str> = if stage.metrics.is_empty() {
            metric_names.iter().map(|metric| metric.as_str()).collect()
        } else {
            if stage
                .metrics
                .iter()
                .any(|metric| !metric_names.contains(metric))
            {
                bail!("stage {} references an undeclared metric", index + 1);
            }
            stage.metrics.iter().map(String::as_str).collect()
        };
        let by = stage
            .by
            .as_deref()
            .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
            .or_else(|| stage.metrics.first().map(String::as_str))
            .ok_or_else(|| anyhow::anyhow!("stage {} requires metrics or by", index + 1))?;
        if !stage_metrics.contains(&by)
            || stage
                .tie_break
                .iter()
                .any(|metric| !stage_metrics.contains(&metric.as_str()))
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
        let mut names = BTreeSet::new();
        for check in &stage.checks {
            if check.name.trim().is_empty()
                || !names.insert(&check.name)
                || !stage_metrics.contains(&check.metric.as_str())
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
    let count = sweep::candidate_count(&a.sweeps, a.harnesses.len())?;
    if count == 0 || max_runs(a, count, tasks).is_none_or(|n| n > a.budget.runs) {
        bail!("maximum tournament run count exceeds budget.runs");
    }
    for stage in &a.stages {
        let sweeps = stage_sweeps(a, stage)?;
        if stage.trials == 0 || sweep::candidate_count(&sweeps, 1)? == 0 {
            bail!("stage trials and sweeps must be non-empty");
        }
    }
    Ok(())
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
    for stage in effective_stages(a) {
        let sweeps = stage_sweeps(a, &stage).ok()?;
        let variants = sweep::candidate_count(&sweeps, 1).ok()?;
        total = total.checked_add(
            pool.checked_mul(tasks)?
                .checked_mul(stage.trials)?
                .checked_mul(variants)?,
        )?;
        pool = pool.min(stage.keep * variants);
    }
    Some(total)
}

fn effective_stages(a: &Arena) -> Vec<Stage> {
    if !a.stages.is_empty() {
        return a.stages.clone();
    }
    vec![Stage {
        name: Some("select".into()),
        stage: None,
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
        metrics: Vec::new(),
        sweeps: Vec::new(),
        trials: 1,
    }]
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
                    (Some(left), Some(right)) if metric.is_check() => right.total_cmp(&left),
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
fn candidates(a: &Arena, root: &Path) -> Result<Vec<Candidate>> {
    let mut candidates = Vec::new();
    for base in &a.harnesses {
        let path = root.join(&base.harness);
        let harness: Value = yaml(&path)?;
        if !harness.is_object() {
            bail!("harness {} must be a mapping", path.display());
        }
        candidates.extend(
            sweep::expand(&base.name, harness, &a.sweeps)
                .with_context(|| format!("expand {}", path.display()))?,
        );
    }
    Ok(candidates)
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
        return Ok(PathBuf::from(path).join("ryskati"));
    }
    if let Some(home) = std::env::var_os("HOME") {
        let path = PathBuf::from(home).join(".uzda");
        if path.is_dir() {
            return Ok(path.join("ryskati"));
        }
    }
    Ok(std::env::current_dir()?.join(".uzda/ryskati"))
}
mod output;
#[path = "mod.rs"]
mod ryskati;
mod sweep;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().unwrap_or_else(|| "help".into());
    let path = PathBuf::from(args.next().unwrap_or_else(|| "ryskati/arena.yaml".into()));
    match cmd.as_str() {
        "validate" => {
            let (a, root, datasets) = load_arena(&path)?;
            let cs = candidates(&a, &root)?;
            println!(
                "valid: {} candidates, {} tasks",
                cs.len(),
                task_count(&datasets)
            );
            Ok(())
        }
        "plan" => plan(&path),
        "run" => run(&path),
        "help" | "--help" => {
            println!("ryskati validate|plan|run <arena.yaml>");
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
    println!(
        "runs: up to {}",
        max_runs(&a, cs.len(), task_count(&datasets)).expect("validated run count")
    );
    println!("budget: runs={}, wall={}s", a.budget.runs, a.budget.wall);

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
        apply_provider_overrides(&mut candidate.harness)?;
    }
    let rid = run_id();
    let run_root = state_dir()?.join("runs").join(&rid);
    let candidate_root = run_root.join("candidates");
    std::fs::create_dir_all(&candidate_root)?;
    let tools = root.join("tools");
    if tools.is_dir() {
        #[cfg(unix)]
        std::os::unix::fs::symlink(&tools, candidate_root.join("tools"))?;
    }
    let wall = Duration::try_from_secs_f64(a.budget.wall)?;
    let uzda = uzda_binary();

    let mut output = output::Output::stdout();
    output.comment(&format!("ryskati: {rid}\nbudget: {}s wall", a.budget.wall))?;

    let start = std::time::Instant::now();
    for candidate in &candidates {
        let candidate = candidate.as_ref();
        let cdir = candidate_root.join(&candidate.id);
        std::fs::create_dir_all(&cdir)?;
        let harness_path = cdir.join("harness.yaml");
        let hs = dump(&candidate.harness)?;
        std::fs::write(&harness_path, &hs)?;
        let parent = candidate.id.split('.').next().unwrap_or(&candidate.id);
        let origin = serde_json::json!({"id":candidate.id,"parent":parent,"sweeps":candidate.values,"harness_hash":format!("sha256:{}",hash_bytes(hs.as_bytes())),"created":rid});
        std::fs::write(cdir.join("origin.yaml"), dump(&origin)?)?;
    }

    let stages = effective_stages(&a);
    let metric_names: Vec<_> = a.metrics.iter().map(|metric| metric.name.clone()).collect();
    let mut pool: Vec<_> = (0..candidates.len()).collect();
    let mut ranked = BTreeMap::new();
    let mut selected = Vec::new();
    let mut done = 0;
    let mut finished = true;
    let mut skipped_final = false;

    for (index, stage) in stages.iter().enumerate() {
        let name = stage_label(stage, index);
        let last_round = index + 1 == stages.len();
        let stage_sweeps = stage_sweeps(&a, stage)?;
        if !stage_sweeps.is_empty() {
            let parents = std::mem::take(&mut pool);
            for parent_index in parents {
                let (parent_name, parent_display, parent_harness, parent_id) = {
                    let parent = candidates[parent_index].as_ref();
                    (
                        parent.display_name.clone(),
                        parent.display_name.clone(),
                        parent.harness.clone(),
                        parent.id.clone(),
                    )
                };
                let variants = sweep::expand(
                    &format!("{}-{}", parent_display, name),
                    parent_harness,
                    &stage_sweeps,
                )?;
                for mut variant in variants {
                    variant.display_name = format!("{}-{}", parent_name, variant.display_name);
                    let mut labels = candidates[parent_index].sweep_labels.clone();
                    labels.extend(variant.sweep_labels);
                    variant.sweep_labels = labels;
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
        let stage_metric_names: Vec<String> = if stage.metrics.is_empty() {
            metric_names.clone()
        } else {
            stage.metrics.clone()
        };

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
                output.begin_stage_table(name, &stage_metric_names)?;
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
            let mut exhausted = false;
            let progress = std::cell::Cell::new(0);
            let status = std::cell::RefCell::new(String::new());
            let label = format!("{name} / №{}", candidate_index + 1);
            let total_work = task_count(&datasets) * stage.trials;
            output.working_from(&label, &progress, 0, total_work, &status, async {
                for trial in 0..stage.trials {
                    let mut aggregate = vec![Aggregate::default(); a.metrics.len()];
                    for dataset in &datasets {
                        for task in &dataset.tasks {
                            let remaining = wall.saturating_sub(start.elapsed());
                            if remaining.is_zero() || done + progress.get() >= a.budget.runs {
                                exhausted = true;
                                break;
                            }
                            *status.borrow_mut() = format!("{} / {} / trial {}", dataset.name, task.name, trial + 1);
                            let begun = std::time::Instant::now();
                            let result = ryskati::run::execute(&uzda, &harness_path, &task.input, child_timeout.min(remaining), &mut last_interrupt).await;
                            let (usage, trace, error) = match result {
                                Ok((usage, trace)) => {
                                    let error = (usage.status != ryskati::run::RunStatus::Ok)
                                        .then(|| usage.reason.clone().unwrap_or_else(|| "child_failed".into()));
                                    (usage, trace, error)
                                }
                                Err(e) => (ryskati::run::Run {
                                    status: ryskati::run::RunStatus::Failed,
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
                            for (metric, combined) in a.metrics.iter().zip(&mut aggregate) {
                                let answer = usage.answer.as_deref().filter(|_| error.is_none());
                                let check = answer.and_then(|answer| metric.check(answer, &task.expected));
                                if metric.is_check() { checks.insert(&metric.name, check); }
                                let value = match metric.calc.as_str() {
                                    "tokens" => usage.tokens.map(|n| n as f64),
                                    "wall" => Some(usage.wall),
                                    _ => check.map(|value| if value { 1.0 } else { 0.0 }),
                                };
                                combined.add(value);
                            }
                            let dir = results.join(&candidate.id).join(&dataset.name).join(&task.name).join(format!("trial-{}", trial + 1));
                            std::fs::create_dir_all(&dir)?;
                            std::fs::write(dir.join("trace.yaml"), trace)?;
                            std::fs::write(dir.join("usage.yaml"), dump(&usage)?)?;
                            if let Some(answer) = &usage.answer { std::fs::write(dir.join("answer.txt"), answer)?; }
                            let record = serde_json::json!({"task":task.name,"dataset":dataset.name,"candidate":candidate.id,"expected":task.expected,"actual":usage.answer,"checks":checks,"error":error});
                            std::fs::write(dir.join("metric.yaml"), dump(&record)?)?;
                            complete &= error.is_none();
                            progress.set(progress.get() + 1);
                            let compact = a.metrics.iter().zip(&aggregate)
                                .filter_map(|(metric, value)| value.median().map(|value| format!("{} {}", output::short_metric(&metric.name), output::format_metric(value))))
                                .collect::<Vec<_>>().join("  ");
                            *status.borrow_mut() = format!("{} / {} / run {}  {}", dataset.name, task.name, trial + 1, compact);
                        }
                        if interrupted || exhausted { break; }
                    }
                    if interrupted || exhausted { break; }
                    trial_aggregates.push(aggregate);
                }
                Ok::<_, anyhow::Error>(progress.get())
            }).await??;
            done += progress.get();
            let metrics: BTreeMap<_, _> =
                metric_values(&a, &trial_aggregates).into_iter().collect();
            let candidate_number = candidate_index + 1;
            output.append_stage_row(candidate_number, &metrics, &stage_metric_names)?;
            round.push(Rank {
                name: candidate.id.clone(),
                eligible: complete
                    && !interrupted
                    && metrics[stage
                        .by
                        .as_deref()
                        .or_else(|| stage.checks.first().map(|check| check.metric.as_str()))
                        .or_else(|| stage.metrics.first().map(String::as_str))
                        .expect("validated stage metric")]
                    .is_some(),
                metrics,
                checks: BTreeMap::new(),
                stage: name.to_owned(),
            });
            if interrupted {
                skipped = true;
                break;
            }
            if exhausted || start.elapsed() >= wall {
                finished = false;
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
        if !finished {
            output.comment(&format!("{name}: arena budget reached; no selection"))?;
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
        if !selected.is_empty() {
            let winners: Vec<_> = selected
                .iter()
                .filter_map(|id| {
                    candidates
                        .iter()
                        .enumerate()
                        .find(|(_, candidate)| candidate.id == *id)
                })
                .map(|(index, candidate)| {
                    (
                        index + 1,
                        candidate
                            .id
                            .split('.')
                            .next()
                            .unwrap_or(candidate.display_name.as_str()),
                        &candidate.sweep_labels,
                    )
                })
                .collect();
            output.stage_winners(&winners)?;
        }
        output.stage_result(name, outcome)?;
        for (&candidate_index, row) in pool.iter().zip(round) {
            ranked.insert(candidate_index, row);
        }
        if !finished {
            selected.clear();
            break;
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
    let selected_numbers: Vec<String> = selected
        .iter()
        .filter_map(|id| candidates.iter().position(|candidate| candidate.id == *id))
        .map(|index| (index + 1).to_string())
        .collect();
    let winner = selected_numbers
        .first()
        .map(String::as_str)
        .unwrap_or("none");

    output.comment(&format!(
        "winner: {winner}\nreport: {}",
        run_root.join("report.md").display()
    ))?;
    if !finished {
        bail!("arena stopped before completing the run budget");
    }
    if skipped_final {
        bail!("final round skipped");
    }
    if selected.is_empty() {
        bail!("no candidate met the selection requirements");
    }
    Ok(())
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
            let values: Vec<_> = trials
                .iter()
                .filter_map(|trial| {
                    let aggregate = trial.get(index)?;
                    aggregate.median()
                })
                .filter(|value| value.is_finite())
                .collect();
            (metric.name.clone(), median(&values))
        })
        .collect()
}

impl Metric {
    fn is_check(&self) -> bool {
        matches!(
            self.calc.as_str(),
            "exact_normal" | "single_line" | "length_max"
        )
    }
    fn max_chars(&self) -> Option<u64> {
        self.params.get("max_chars").and_then(Value::as_u64)
    }
    fn check(&self, answer: &str, expected: &str) -> Option<bool> {
        match self.calc.as_str() {
            "exact_normal" => Some(normalize(answer) == normalize(expected)),
            "single_line" => Some(single_line(answer)),
            "length_max" => Some(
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
    !["ответ", "answer"].iter().any(|prefix| {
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
        "# Ryskati run\n\n- Run: `{rid}`\n- Effective provider configuration: `candidates/<candidate>/harness.yaml`\n\n## Latest round per candidate\n\n| Candidate | Round "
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
    std::fs::write(root.join("report.md"), md)?;
    Ok(selected_refs)
}

fn markdown_cell(name: &str) -> String {
    name.replace('|', "\\|").replace(['\n', '\r'], " ")
}
