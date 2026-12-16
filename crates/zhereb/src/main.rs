mod engine;
mod manifest;
mod smith;

use anyhow::{Context, Result, bail};
use manifest::{Manifest, Stage};
use std::path::PathBuf;

fn main() {
    let code = match run() {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("zhereb: {error:#}");
            4
        }
    };
    std::process::exit(code);
}

fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("plan") => plan(path_arg(args.next())?),
        Some("tree") => tree(path_arg(args.next())?),
        Some("build") => build(path_arg(args.next())?),
        Some("help") | Some("--help") | None => {
            println!(
                "zhereb plan <manifest.yaml>\nzhereb tree <manifest.yaml>\nzhereb build <manifest.yaml>"
            );
            Ok(())
        }
        Some(command) => bail!("unknown command {command}"),
    }
}

fn path_arg(path: Option<String>) -> Result<PathBuf> {
    path.map(PathBuf::from).context("manifest path is required")
}

fn plan(path: PathBuf) -> Result<()> {
    let (manifest, _) = manifest::load(&path)?;
    for name in manifest::topological(&manifest)? {
        println!("{name}");
    }
    Ok(())
}

fn build(path: PathBuf) -> Result<()> {
    let (manifest, root) = manifest::load(&path)?;
    engine::build(&manifest, &root, &path)
}

fn tree(path: PathBuf) -> Result<()> {
    let (manifest, _) = manifest::load(&path)?;
    let order = manifest::topological(&manifest)?;
    for name in order {
        let stage = manifest
            .stages
            .iter()
            .find(|stage| stage.name == name)
            .unwrap();
        let operation = operation(stage);
        let output = stage
            .to
            .as_ref()
            .map(|path| format!(" -> {}", path.display()))
            .unwrap_or_default();
        println!(
            "{name} [{operation}] from [{}]{output}",
            stage.from.join(", ")
        );
    }
    Ok(())
}

fn operation(stage: &Stage) -> &'static str {
    if stage.filter.is_some() {
        "filter"
    } else if stage.dedup.is_some() {
        "dedup"
    } else if stage.part.is_some() {
        "part"
    } else if stage.take.is_some() {
        "take"
    } else if stage.pair.is_some() {
        "pair"
    } else if stage.format.is_some() {
        "format"
    } else if stage.smith.is_some() {
        "smith"
    } else {
        "exec"
    }
}

#[allow(dead_code)]
fn _manifest_type_is_used(_: &Manifest) {}
