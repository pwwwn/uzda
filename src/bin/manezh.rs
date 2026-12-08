#[path = "../manezh/mod.rs"]
mod manezh;
use anyhow::{Context, Result, bail};
use manezh::{
    journal::{Event, Usage},
    lock::Lock,
    plan::Plan,
};
use std::path::{Path, PathBuf};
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
            .unwrap_or_else(|| PathBuf::from("manezh.yaml"))),
        "grow" => bail!("grow is not implemented in this contract migration; use manezh run"),
        "resume" => run(a
            .next()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("manezh.yaml"))),
        "show" => show(
            a.next()
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("manezh.yaml")),
        ),
        "reindex" => {
            let p = workspace(a.next().map(PathBuf::from).as_deref())?;
            println!("reindexed {} events", manezh::index::reindex(&p)?);
            Ok(())
        }
        "validate" => {
            Plan::load(
                &a.next()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("manezh.yaml")),
            )?;
            println!("valid");
            Ok(())
        }
        "help" | "--help" | "-h" => {
            println!("manezh run|grow|show|resume|reindex|validate [manezh.yaml]");
            Ok(())
        }
        x => bail!("unknown command {x}"),
    }
}
fn workspace(plan: Option<&Path>) -> Result<PathBuf> {
    let p = plan.unwrap_or(Path::new("manezh.yaml"));
    Ok(p.parent().unwrap_or(Path::new(".")).join(".manezh"))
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
    manezh::journal::append(
        &journal,
        &Event::Start {
            ts: ts(),
            manifest: path.display().to_string(),
            target: harness.display().to_string(),
            datasets: vec!["train".into(), "select".into()],
        },
    )?;
    let candidate_hash = hash_file(&harness)?;
    manezh::journal::append(
        &journal,
        &Event::Candidate {
            ts: ts(),
            id: "c0".into(),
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
    let mut total_tokens = 0;
    for t in tasks {
        let key = manezh::cache::job_key(&candidate_hash, "train+select", &t.id, &t.input, 1);
        manezh::cache::validate_key(&key)?;
        let dir = key.dir(&state.join("jobs"));
        let cached = dir.join("trace.yaml").is_file() && dir.join("usage.yaml").is_file();
        let timeout = std::time::Duration::from_secs(
            t.budget.as_ref().and_then(|b| b.wall).unwrap_or(300.0) as u64,
        );
        let (r, trace) = if cached {
            let r: manezh::run::Run =
                serde_saphyr::from_str(&std::fs::read_to_string(dir.join("usage.yaml"))?)?;
            let trace = std::fs::read_to_string(dir.join("trace.yaml"))?;
            (r, trace)
        } else {
            let (r, trace) = if subprocess {
                tokio_runtime(manezh::run::execute(&uzda_bin, &harness, &t.input, timeout))?
            } else {
                tokio_runtime(manezh::run::execute_in_process(&harness, &t.input, timeout))?
            };
            let temp = state
                .join("jobs")
                .join(format!(".{}.tmp-{}", key.0, std::process::id()));
            std::fs::create_dir_all(temp.join("verdicts"))?;
            std::fs::write(temp.join("trace.yaml"), &trace)?;
            std::fs::write(temp.join("usage.yaml"), serde_saphyr::to_string(&r)?)?;
            manezh::cache::commit_dir(&temp, &dir)?;
            (r, trace)
        };
        std::fs::create_dir_all(dir.join("verdicts"))?;
        if let Some(n) = r.tokens {
            total_tokens += n;
        }
        manezh::journal::append(
            &journal,
            &Event::Run {
                ts: ts(),
                candidate: "c0".into(),
                task: t.id.clone(),
                seed: 1,
                status: format!("{:?}", r.status),
                usage: Usage {
                    tokens: r.tokens,
                    wall: r.wall,
                    tool_calls: None,
                },
            },
        )?;
        for c in &p.calcs {
            if let Some(score) = manezh::calc::score(
                &manezh::calc::Calc {
                    name: c.name.clone(),
                    probe: c.probe.clone(),
                    field: c.field.clone(),
                },
                &t,
                &r,
                &trace,
            )? {
                let passed = score >= 1.0;
                let v = manezh::verdict::Verdict::new(
                    "c0",
                    &t.id,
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
                manezh::journal::append(
                    &journal,
                    &Event::Score {
                        ts: ts(),
                        candidate: "c0".into(),
                        task: t.id.clone(),
                        seed: 1,
                        metric: c.name.clone(),
                        score,
                        passed,
                    },
                )?;
            }
        }
    }
    std::fs::write(state.join("best.yaml"), "candidate: c0\n")?;
    manezh::journal::append(
        &journal,
        &Event::Best {
            ts: ts(),
            candidate: "c0".into(),
            previous: None,
        },
    )?;
    manezh::journal::append(
        &journal,
        &Event::Done {
            ts: ts(),
            best: Some("c0".into()),
            total_runs: 1,
            total_tokens,
            total_time: 0.0,
        },
    )?;
    println!("baseline c0 complete");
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
    manezh::hash::file(p)
}
fn show(path: PathBuf) -> Result<()> {
    let state = workspace(Some(&path))?;
    for e in manezh::journal::read(&state.join("journal.yaml"))? {
        if let manezh::journal::Event::Score {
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
