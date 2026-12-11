use anyhow::{Context, bail};
use serde::de::DeserializeOwned;
use serde_saphyr::{IncludeResolveError, InputSource, ResolvedInclude, options};
use std::fs::File;
use std::io::Read;
use std::path::{Component, Path};

pub fn read(path: &Path, limit: u64) -> anyhow::Result<String> {
    let load = || -> anyhow::Result<String> {
        if !path.metadata()?.is_file() {
            bail!("not a regular file");
        }
        let mut text = String::new();
        File::open(path)?
            .take(limit + 1)
            .read_to_string(&mut text)?;
        if text.len() as u64 > limit {
            bail!("file exceeds {limit} bytes");
        }
        Ok(text)
    };
    load().with_context(|| path.display().to_string())
}

pub fn file_ref(root: &Path, spec: &str) -> anyhow::Result<std::path::PathBuf> {
    target(root, root, spec, "!file")
}

fn target(root: &Path, dir: &Path, spec: &str, tag: &str) -> anyhow::Result<std::path::PathBuf> {
    let relative = Path::new(spec);
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        bail!("{tag} requires a relative path without '..': {spec:?}");
    }
    let root = root
        .canonicalize()
        .with_context(|| format!("{tag} {spec:?}: root directory"))?;
    let path = dir
        .join(relative)
        .canonicalize()
        .with_context(|| format!("{tag} {spec:?}"))?;
    if !path.starts_with(&root) {
        bail!("{tag} target is outside the root: {spec:?}");
    }
    if !path.is_file() {
        bail!("{tag} target is not a regular file: {spec:?}");
    }
    Ok(path)
}

pub fn parse_manifest<T: DeserializeOwned>(
    text: &str,
    root: &Path,
    file: &Path,
) -> anyhow::Result<T> {
    // The YAML library's strict tag mode rejects application tags before Serde can decode !file.
    parse_with(text, root, Some(file), crate::budget::MAX_INCLUDES, false)
}

pub fn parse<T: DeserializeOwned>(text: &str, root: &Path, file: &Path) -> anyhow::Result<T> {
    parse_with(text, root, Some(file), crate::budget::MAX_INCLUDES, true)
}

#[cfg(unix)]
pub fn chat(text: &str, root: &Path) -> anyhow::Result<String> {
    parse_with(text, root, None, crate::budget::MAX_QUERY as u64, true)
}

fn parse_with<T: DeserializeOwned>(
    text: &str,
    root: &Path,
    file: Option<&Path>,
    mut remaining: u64,
    reject_unsupported_tags: bool,
) -> anyhow::Result<T> {
    let root = root.to_owned();
    let file = file.map(Path::to_owned);
    let opts = options! { reject_unsupported_tags: reject_unsupported_tags }.with_include_resolver(
        move |req| {
            let mut resolve = || -> anyhow::Result<ResolvedInclude> {
                let from = req.from_id.map(Path::new).or(file.as_deref());
                let dir = from.and_then(Path::parent).unwrap_or(&root);
                let path = target(&root, dir, req.spec, "!include")?;
                if file.as_ref() == Some(&path) {
                    bail!("cyclic !include: {}", path.display());
                }
                let text = read(&path, remaining)?;
                remaining -= text.len() as u64;
                let is_yaml = matches!(
                    path.extension().and_then(|s| s.to_str()),
                    Some("yaml" | "yml")
                );
                let text = if file.is_some() && is_yaml {
                    text
                } else {
                    crate::yaml::quote(&text)
                };
                let id = path.to_str().context("!include path is not UTF-8")?;
                Ok(ResolvedInclude::new(id, id, InputSource::Text(text)))
            };
            resolve().map_err(|e| IncludeResolveError::Message(format!("{e:#}")))
        },
    );
    Ok(serde_saphyr::from_str_with_options(text, opts)?)
}
