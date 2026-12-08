#[path = "../manezh/mod.rs"]
mod manezh;
use anyhow::{Context, Result, bail};
use manezh::{
    journal::{Event, Usage},
    lock::Lock,
    plan::Plan,
};
use std::path::{Path, PathBuf};
fn main() -> Result<()> {
    let mut a = std::env::args().skip(1);
    let cmd = a.next().unwrap_or_else(|| "help".into());
    match cmd.as_str() {
        "run" => run(a
            .next()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("manezh.yaml"))),
        "grow" => bail!(
            "grow is reserved for Phase 2 sweeps/smiths; use manezh run for the deterministic baseline"
        ),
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
        "help" | "--help" | "-h" => {
            println!("manezh run|grow|show|resume|reindex [manezh.yaml]");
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
    let journal = state.join("journal.yaml");
    let tasks = p.tasks(&root)?;
    manezh::journal::append(
        &journal,
        &Event::Start {
            ts: format!("{:?}", std::time::SystemTime::now()),
            target: p.target.display().to_string(),
            tasks: tasks.len().to_string(),
        },
    )?;
    manezh::journal::append(
        &journal,
        &Event::Candidate {
            id: "c0".into(),
            parent: None,
            way: "baseline".into(),
            target_hash: hash_file(&p.target_path(&root))?,
        },
    )?;
    let uzda = std::env::var_os("UZDA_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("uzda"));
    for t in tasks {
        let key = format!("c0-{}-1", t.id);
        let dir = state.join("runs").join(&key);
        std::fs::create_dir_all(&dir)?;
        let (r, trace) = tokio_runtime(manezh::run::execute(
            &uzda,
            &p.target_path(&root),
            &t.input,
            std::time::Duration::from_secs(300),
        ))?;
        std::fs::write(dir.join("trace.yaml"), &trace)?;
        std::fs::write(dir.join("score.yaml"), serde_saphyr::to_string(&r)?)?;
        let mut metrics = std::collections::BTreeMap::new();
        for c in &p.calcs {
            if let Some(v) = manezh::calc::score(
                &manezh::calc::Calc {
                    name: c.name.clone(),
                    probe: c.probe.clone(),
                    field: c.field.clone(),
                },
                &t,
                &r,
                &trace,
            )? {
                metrics.insert(c.name.clone(), v);
            }
        }
        let score = metrics.values().copied().next().unwrap_or(0.0);
        manezh::journal::append(
            &journal,
            &Event::Run {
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
        manezh::journal::append(
            &journal,
            &Event::Score {
                candidate: "c0".into(),
                task: t.id,
                probe: "built-in".into(),
                metrics,
                score,
                passed: matches!(r.status, manezh::run::RunStatus::Ok),
            },
        )?;
    }
    std::fs::write(state.join("best.yaml"), "candidate: c0\n")?;
    manezh::journal::append(
        &journal,
        &Event::Best {
            candidate: "c0".into(),
            previous: None,
        },
    )?;
    manezh::journal::append(&journal, &Event::Done)?;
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
    let b = std::fs::read(p).with_context(|| p.display().to_string())?;
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    b.hash(&mut h);
    Ok(format!("hash:{:016x}", h.finish()))
}
fn show(path: PathBuf) -> Result<()> {
    let state = workspace(Some(&path))?;
    for e in manezh::journal::read(&state.join("journal.yaml"))? {
        if let manezh::journal::Event::Score {
            candidate,
            task,
            score,
            passed,
            ..
        } = e
        {
            println!(
                "{candidate}\t{task}\t{score:.4}\t{}",
                if passed { "ok" } else { "fail" }
            );
        }
    }
    Ok(())
}
