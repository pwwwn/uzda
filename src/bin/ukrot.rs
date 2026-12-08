#[path = "../ukrot/mod.rs"]
mod ukrot;
use anyhow::{Context, Result, bail};
use std::path::{Path, PathBuf};
use ukrot::{
    journal::{Event, Usage},
    lock::Lock,
    plan::Plan,
};
fn ts() -> String {
    format!("{:?}", std::time::SystemTime::now())
}
fn main() -> Result<()> {
    let mut a = std::env::args().skip(1);
    let cmd = a.next().unwrap_or_else(|| "help".into());
    match cmd.as_str() {
        "run" => run(a
            .next()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("ukrot.yaml"))),
        "grow" => bail!("grow is not implemented in this contract migration; use ukrot run"),
        "resume" => run(a
            .next()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("ukrot.yaml"))),
        "show" => show(
            a.next()
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("ukrot.yaml")),
        ),
        "reindex" => {
            let p = workspace(a.next().map(PathBuf::from).as_deref())?;
            println!("reindexed {} events", ukrot::index::reindex(&p)?);
            Ok(())
        }
        "validate" => {
            Plan::load(
                &a.next()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("ukrot.yaml")),
            )?;
            println!("valid");
            Ok(())
        }
        "help" | "--help" | "-h" => {
            println!("ukrot run|grow|show|resume|reindex|validate [ukrot.yaml]");
            Ok(())
        }
        x => bail!("unknown command {x}"),
    }
}
fn workspace(plan: Option<&Path>) -> Result<PathBuf> {
    let p = plan.unwrap_or(Path::new("ukrot.yaml"));
    Ok(p.parent().unwrap_or(Path::new(".")).join(".ukrot"))
}
fn run(path: PathBuf) -> Result<()> {
    let (p, root) = Plan::load(&path)?;
    let state = workspace(Some(&path))?;
    std::fs::create_dir_all(&state)?;
    let _lock = Lock::acquire(&state)?;
    let names = p
        .datasets
        .iter()
        .filter(|d| d.name == "train" || d.name == "select")
        .map(|d| d.name.as_str());
    let tasks = p.tasks(&root, names)?;
    let harness = p.harness_path(&root, "base")?;
    let journal = state.join("journal.yaml");
    ukrot::journal::append(
        &journal,
        &Event::Start {
            ts: ts(),
            manifest: path.display().to_string(),
            target: harness.display().to_string(),
            datasets: vec!["train".into(), "select".into()],
        },
    )?;
    let candidate_hash = hash_file(&harness)?;
    ukrot::journal::append(
        &journal,
        &Event::Candidate {
            ts: ts(),
            id: "baseline".into(),
            parent: None,
            way: "baseline".into(),
            target_hash: candidate_hash.clone(),
            change_hash: None,
        },
    )?;
    let subprocess =
        std::env::var_os("MANEZH_EXECUTOR").as_deref() == Some(std::ffi::OsStr::new("subprocess"));
    let uzda_bin = std::env::var_os("UZDA_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("uzda"));
    uzda::validate_manifest(&harness).context("validate candidate harness")?;
    let mut total_tokens: Option<u64> = Some(0);
    let mut passed_tasks = 0u64;
    let mut total_tasks = 0u64;
    let versions = state.join("versions").join("baseline");
    std::fs::create_dir_all(&versions)?;
    std::fs::write(
        versions.join("version.yaml"),
        format!(
            "name: baseline\nparent: null\nchange: initial harness\nstatus: measured\ncreated: {}\n",
            ts()
        ),
    )?;
    for t in tasks {
        total_tasks += 1;
        let task_key = format!("{}/{}", t.dataset, t.id);
        let key = ukrot::cache::job_key(&candidate_hash, "train+select", &task_key, &t.input, 1);
        ukrot::cache::validate_key(&key)?;
        let dir = key.dir(&state.join("jobs"));
        let cached = dir.join("trace.yaml").is_file() && dir.join("usage.yaml").is_file();
        let timeout = std::time::Duration::from_secs(
            t.budget.as_ref().and_then(|b| b.wall).unwrap_or(300.0) as u64,
        );
        let (r, trace) = if cached {
            let r: ukrot::run::Run =
                serde_saphyr::from_str(&std::fs::read_to_string(dir.join("usage.yaml"))?)?;
            let trace = std::fs::read_to_string(dir.join("trace.yaml"))?;
            (r, trace)
        } else {
            let (r, trace) = if subprocess {
                tokio_runtime(ukrot::run::execute(&uzda_bin, &harness, &t.input, timeout))?
            } else {
                tokio_runtime(ukrot::run::execute_in_process(&harness, &t.input, timeout))?
            };
            let temp = state
                .join("jobs")
                .join(format!(".{}.tmp-{}", key.0, std::process::id()));
            std::fs::create_dir_all(temp.join("verdicts"))?;
            std::fs::write(temp.join("trace.yaml"), &trace)?;
            std::fs::write(temp.join("usage.yaml"), serde_saphyr::to_string(&r)?)?;
            ukrot::cache::commit_dir(&temp, &dir)?;
            (r, trace)
        };
        std::fs::create_dir_all(dir.join("verdicts"))?;
        if let Some(n) = r.tokens {
            *total_tokens.get_or_insert(0) += n;
        } else {
            total_tokens = None;
        }
        ukrot::journal::append(
            &journal,
            &Event::Run {
                ts: ts(),
                candidate: "baseline".into(),
                task: task_key.clone(),
                seed: 1,
                status: format!("{:?}", r.status),
                usage: Usage {
                    tokens: r.tokens,
                    wall: r.wall,
                    tool_calls: None,
                },
            },
        )?;
        let mut task_passed = None;
        for c in &p.calcs {
            if let Some(score) = ukrot::calc::score(
                &ukrot::calc::Calc {
                    name: c.name.clone(),
                    probe: c.probe.clone(),
                    field: c.field.clone(),
                },
                &t,
                &r,
                &trace,
            )? {
                let passed = score >= 1.0;
                if c.name == "accuracy" || task_passed.is_none() {
                    task_passed = Some(passed);
                }
                let v = ukrot::verdict::Verdict::new(
                    "baseline",
                    &task_key,
                    1,
                    &c.name,
                    score,
                    passed,
                    if passed { "passed" } else { "failed" },
                );
                std::fs::write(
                    dir.join("verdicts").join(format!("{}.yaml", c.name)),
                    serde_saphyr::to_string(&v)?,
                )?;
                ukrot::journal::append(
                    &journal,
                    &Event::Score {
                        ts: ts(),
                        candidate: "baseline".into(),
                        task: task_key.clone(),
                        seed: 1,
                        metric: c.name.clone(),
                        score,
                        passed,
                    },
                )?;
            }
        }
        let passed = task_passed.unwrap_or(matches!(r.status, ukrot::run::RunStatus::Ok));
        if passed {
            passed_tasks += 1;
        }
        if passed {
            println!("✓ {} passed", t.id);
        } else {
            println!("✗ {} failed", t.id);
            if let Some(expected) = t.expected.as_ref() {
                println!("  expected: {}", display_value(expected));
            }
            if let Some(answer) = r.answer.as_deref() {
                println!("  got:      {}", display_text(answer));
            }
        }
    }
    std::fs::write(state.join("best.yaml"), "version: baseline\n")?;
    ukrot::journal::append(
        &journal,
        &Event::Best {
            ts: ts(),
            candidate: "baseline".into(),
            previous: None,
        },
    )?;
    ukrot::journal::append(
        &journal,
        &Event::Done {
            ts: ts(),
            best: Some("baseline".into()),
            total_runs: total_tasks,
            total_tokens,
            total_time: 0.0,
        },
    )?;
    let accuracy = if total_tasks == 0 {
        0.0
    } else {
        passed_tasks as f64 / total_tasks as f64
    };
    println!(
        "\nbaseline\n  accuracy: {accuracy:.2} ({passed_tasks}/{total_tasks})\n  cost: unknown\n"
    );
    Ok(())
}
fn tokio_runtime<F, T>(f: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(f)
}
fn hash_file(p: &Path) -> Result<String> {
    ukrot::hash::file(p)
}

fn display_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn display_text(text: &str) -> String {
    const LIMIT: usize = 240;
    let normalized = text.trim().replace('\n', "\\n");
    if normalized.chars().count() <= LIMIT {
        normalized
    } else {
        let prefix: String = normalized.chars().take(LIMIT).collect();
        format!("{prefix}…")
    }
}
fn show(path: PathBuf) -> Result<()> {
    let state = workspace(Some(&path))?;
    for e in ukrot::journal::read(&state.join("journal.yaml"))? {
        if let ukrot::journal::Event::Score {
            candidate,
            task,
            metric,
            score,
            passed,
            ..
        } = e
        {
            println!(
                "{candidate}\t{task}\t{metric}\t{score:.4}\t{}",
                if passed { "ok" } else { "fail" }
            );
        }
    }
    Ok(())
}
