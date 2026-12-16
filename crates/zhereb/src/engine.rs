use crate::manifest::{Manifest, Stage};
use anyhow::{Context, Result, bail};
use blake3::Hasher;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_saphyr::from_str;
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Lock {
    pub manifest_hash: String,
    pub nodes: BTreeMap<String, NodeLock>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct NodeLock {
    pub derivation_key: String,
    pub content_digest: Option<String>,
    pub status: String,
}
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Exports(pub BTreeMap<String, Export>);
#[derive(Debug, Serialize, Deserialize)]
pub struct Export {
    pub owner: String,
    pub digest: String,
    pub updated_at: String,
}
#[derive(Clone)]
struct Artifact {
    path: PathBuf,
    digest: String,
}

fn uzda_executable() -> PathBuf {
    if let Some(bin) = std::env::var_os("UZDA_BIN").filter(|path| !path.is_empty()) {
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

fn state_dir() -> std::io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("UZDA_STATE_DIR") {
        return Ok(PathBuf::from(path));
    }
    if let Some(home) = std::env::var_os("HOME") {
        let path = PathBuf::from(home).join(".uzda");
        if path.is_dir() {
            return Ok(path);
        }
    }
    Ok(std::env::current_dir()?.join(".uzda"))
}

pub fn build(manifest: &Manifest, root: &Path, manifest_path: &Path) -> Result<()> {
    build_inner(
        manifest,
        root,
        manifest_path,
        &uzda_executable(),
        &state_dir()?,
    )
}

fn build_inner(
    manifest: &Manifest,
    root: &Path,
    manifest_path: &Path,
    uzda: &Path,
    state_root: &Path,
) -> Result<()> {
    let state = state_root.join("zhereb");
    let store = state_root.join("store");
    let manifest_identity = canonical_identity(manifest_path)?;
    let destination_scope = canonical_identity(root)?;
    let build_dir = state.join("build").join(&manifest_identity);
    let lock_path = state
        .join("locks")
        .join(format!("{manifest_identity}.json"));
    let exports_path = state
        .join("exports")
        .join(format!("{destination_scope}.json"));
    fs::create_dir_all(&store)?;
    fs::create_dir_all(&build_dir)?;
    if let Some(parent) = lock_path.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Some(parent) = exports_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut lock: Lock = read_json(&lock_path)?.unwrap_or_default();
    let mut exports: Exports = read_json(&exports_path)?.unwrap_or_default();
    lock.manifest_hash = digest_bytes(&serde_json::to_vec(manifest)?);

    let sources: BTreeMap<_, _> = manifest
        .src
        .iter()
        .map(|s| (s.name.clone(), root.join(&s.path)))
        .collect();
    let mut artifacts = BTreeMap::new();

    for source in &manifest.src {
        let path = root.join(&source.path);

        artifacts.insert(
            source.name.clone(),
            Artifact {
                digest: digest_path(&path)?,
                path,
            },
        );
    }

    for name in crate::manifest::topological(manifest)? {
        let stage = manifest.stages.iter().find(|s| s.name == name).unwrap();
        let smith = stage
            .smith
            .as_ref()
            .and_then(|name| manifest.smiths.iter().find(|smith| smith.name == *name));
        let key = derivation_key(stage, smith, &artifacts, &sources, root, uzda)?;
        let cached = lock
            .nodes
            .get(&name)
            .filter(|n| n.derivation_key == key)
            .and_then(|n| n.content_digest.clone())
            .filter(|d| store.join(strip_digest(d)).exists());
        let digest = if let Some(digest) = cached {
            digest
        } else {
            let sandbox = build_dir.join(strip_digest(&key));
            if sandbox.exists() {
                fs::remove_dir_all(&sandbox)?;
            }
            let out = sandbox.join("out");
            fs::create_dir_all(&out)?;
            let produced_digest = match execute_stage(
                stage, smith, &artifacts, &sources, &out, root, uzda,
            )
            .and_then(|_| {
                let digest = digest_path(&out)?;
                if digest == "blake3:" {
                    bail!("stage {} produced an empty artifact", name);
                }
                publish(&out, &store, &digest)?;
                Ok(digest)
            }) {
                Ok(digest) => digest,
                Err(error) => {
                    let _ = fs::remove_dir_all(&sandbox);
                    return Err(error).with_context(|| format!("build stage {name}"));
                }
            };
            let _ = fs::remove_dir_all(&sandbox);
            produced_digest
        };
        let store_path = store.join(strip_digest(&digest));
        artifacts.insert(
            name.clone(),
            Artifact {
                path: store_path.clone(),
                digest: digest.clone(),
            },
        );
        lock.nodes.insert(
            name.clone(),
            NodeLock {
                derivation_key: key,
                content_digest: Some(digest.clone()),
                status: "fresh".into(),
            },
        );
        if let Some(to) = &stage.to {
            let relative = to.to_string_lossy().to_string();
            let owner = format!("{}#{}", manifest_identity, name);
            if let Some(previous) = exports.0.get(&relative)
                && previous.owner != owner
            {
                bail!(
                    "Export collision: {} is owned by {}",
                    relative,
                    previous.owner
                );
            }
            let target = root.join(to);
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            materialize(&store_path, &target)?;
            exports.0.insert(
                relative,
                Export {
                    owner,
                    digest,
                    updated_at: timestamp(),
                },
            );
        }
    }
    atomic_json(&lock_path, &lock)?;
    atomic_json(&exports_path, &exports)?;
    Ok(())
}

fn derivation_key(
    stage: &Stage,
    smith: Option<&crate::manifest::Smith>,
    artifacts: &BTreeMap<String, Artifact>,
    sources: &BTreeMap<String, PathBuf>,
    root: &Path,
    uzda: &Path,
) -> Result<String> {
    let mut h = Hasher::new();
    h.update(stage.name.as_bytes());
    h.update(serde_json::to_string(stage)?.as_bytes());
    for input in &stage.from {
        let a = artifacts
            .get(input)
            .with_context(|| format!("missing input artifact {input}"))?;
        h.update(input.as_bytes());
        h.update(a.digest.as_bytes());
    }
    if let Some(command) = &stage.exec {
        h.update(command.as_bytes());
        for token in command.split_whitespace() {
            let path = root.join(token);
            if path.is_file() {
                h.update(&fs::read(path)?);
            }
        }
    }
    if let Some(smith) = smith {
        h.update(serde_json::to_string(smith)?.as_bytes());
        let harness = root.join(&smith.harness);
        h.update(digest_path(&harness)?.as_bytes());
        if let Some(parent) = harness.parent() {
            h.update(digest_path(parent)?.as_bytes());
        }
        h.update(uzda.as_os_str().to_string_lossy().as_bytes());
        if uzda.is_file() {
            h.update(digest_path(uzda)?.as_bytes());
        }
    }
    for input in &stage.from {
        if let Some(path) = sources.get(input) {
            h.update(path.to_string_lossy().as_bytes());
        }
    }
    Ok(format!("blake3:{}", h.finalize().to_hex()))
}

fn execute_stage(
    stage: &Stage,
    smith: Option<&crate::manifest::Smith>,
    artifacts: &BTreeMap<String, Artifact>,
    sources: &BTreeMap<String, PathBuf>,
    out: &Path,
    root: &Path,
    uzda: &Path,
) -> Result<()> {
    if let Some(smith) = smith {
        let input = stage.from.first().context("smith stage has no input")?;
        let path = artifacts
            .get(input)
            .map(|artifact| artifact.path.clone())
            .or_else(|| sources.get(input).cloned())
            .with_context(|| format!("missing input {input}"))?;
        let rows = input_files(&path)?
            .into_iter()
            .map(|source| read_records(&source))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten();
        return crate::smith::run(rows, smith, root, out, uzda);
    }
    if let Some(command) = &stage.exec {
        let mut command = command.replace("{out}", &out.to_string_lossy());
        for input in &stage.from {
            let path = artifacts
                .get(input)
                .map(|a| a.path.clone())
                .or_else(|| sources.get(input).cloned())
                .with_context(|| format!("missing input {input}"))?;
            command = command.replace(&format!("{{{input}}}"), &path.to_string_lossy());
        }
        let status = Command::new("sh")
            .arg("-c")
            .arg(command)
            .current_dir(root)
            .status()?;
        if !status.success() {
            bail!("exec failed with {status}");
        }
        return ensure_nonempty(out);
    }
    let input = stage.from.first().context("stage has no input")?;
    let path = artifacts
        .get(input)
        .map(|a| a.path.clone())
        .or_else(|| sources.get(input).cloned())
        .with_context(|| format!("missing input {input}"))?;
    let format = Format::from_stage(stage)?;
    let mut jsonl_writer = if format.jsonl() {
        Some(BufWriter::new(File::create(out.join("data.jsonl"))?))
    } else {
        None
    };
    let mut yaml_rows = Vec::new();
    let mut seen = HashSet::new();
    let mut count = 0usize;
    for source in input_files(&path)? {
        let usage = read_usage(&source)?;
        for mut value in read_records(&source)? {
            if let (Some(object), Some(metadata)) = (
                value.as_object_mut(),
                usage.as_ref().and_then(Value::as_object),
            ) {
                for (key, metadata_value) in metadata {
                    object
                        .entry(key.clone())
                        .or_insert_with(|| metadata_value.clone());
                }
            }
            if stage
                .filter
                .as_ref()
                .is_some_and(|f| !matches_filter(&value, f))
            {
                continue;
            }
            if let Some(keys) = &stage.dedup {
                let key = dedup_key(&value, keys)?;
                if !seen.insert(key) {
                    continue;
                }
            }
            if let Some(part) = &stage.part {
                let bucket = bucket_for(&value, part)?;
                value["bucket"] = Value::String(bucket);
            }
            if let Some(take) = &stage.take {
                if value.get("bucket").and_then(Value::as_str) != Some(take) {
                    continue;
                }
                if let Some(object) = value.as_object_mut() {
                    object.remove("bucket");
                }
            }
            value = format.apply(value);
            if let Some(writer) = jsonl_writer.as_mut() {
                serde_json::to_writer(&mut *writer, &value)?;
                writer.write_all(b"\n")?;
            } else {
                yaml_rows.push(value);
            }
            count += 1;
        }
    }
    if let Some(mut writer) = jsonl_writer {
        writer.flush()?;
    } else {
        let mut writer = BufWriter::new(File::create(out.join("data.yaml"))?);
        writer.write_all(serde_saphyr::to_string(&yaml_rows)?.as_bytes())?;
        writer.write_all(b"\n")?;
        writer.flush()?;
    }
    if count == 0 {
        bail!("stage {} produced an empty artifact", stage.name);
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Format {
    Identity,
    Openai,
}
impl Format {
    fn from_stage(stage: &Stage) -> Result<Self> {
        match stage.format.as_deref() {
            None => Ok(Self::Identity),
            Some("openai") => Ok(Self::Openai),
            Some(other) => bail!("unsupported format: {other}"),
        }
    }
    fn jsonl(self) -> bool {
        matches!(self, Self::Openai)
    }
    fn apply(self, value: Value) -> Value {
        match self {
            Self::Identity => value,
            Self::Openai => openai(&value),
        }
    }
}
fn matches_filter(value: &Value, filter: &BTreeMap<String, Value>) -> bool {
    filter
        .iter()
        .all(|(key, expected)| value.get(key) == Some(expected))
}
fn openai(value: &Value) -> Value {
    if value.get("messages").is_some() {
        value.clone()
    } else {
        serde_json::json!({"messages": value.get("conversation").cloned().unwrap_or(Value::Array(vec![]))})
    }
}
fn dedup_key(value: &Value, fields: &[String]) -> Result<String> {
    let mut bytes = Vec::new();
    for field in fields {
        let field_value = value
            .get(field)
            .with_context(|| format!("dedup field {field} is missing"))?;
        bytes.extend_from_slice(serde_json::to_string(field_value)?.as_bytes());
        bytes.push(0);
    }
    Ok(digest_bytes(&bytes))
}
fn bucket_for(value: &Value, part: &crate::manifest::Part) -> Result<String> {
    let task = value
        .get(&part.by)
        .and_then(Value::as_str)
        .with_context(|| format!("part field {} is missing or not a string", part.by))?;
    let mut hasher = Hasher::new();
    hasher.update(task.as_bytes());
    hasher.update(part.salt.as_bytes());
    let fraction = u64::from_le_bytes(hasher.finalize().as_bytes()[..8].try_into().unwrap()) as f64
        / u64::MAX as f64;
    let mut cumulative = 0.0;
    for (name, ratio) in &part.ratios {
        cumulative += ratio;
        if fraction < cumulative {
            return Ok(name.clone());
        }
    }
    Ok(part.ratios.keys().next_back().cloned().unwrap())
}
fn input_files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        if path
            .extension()
            .is_some_and(|ext| ext == "yaml" || ext == "jsonl")
        {
            return Ok(vec![path.to_owned()]);
        }
        bail!(
            "input file must be a YAML batch or JSONL stream: {}",
            path.display()
        );
    }
    let mut files = Vec::new();
    let mut pending = vec![path.to_owned()];
    while let Some(current) = pending.pop() {
        for entry in fs::read_dir(current)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == "data.yaml" || name == "data.jsonl")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    if files.is_empty() {
        bail!("no data.yaml or data.jsonl batch in {}", path.display());
    }
    Ok(files)
}
fn read_records(path: &Path) -> Result<Vec<Value>> {
    if path.extension().is_some_and(|ext| ext == "yaml") {
        return from_str(&fs::read_to_string(path)?)
            .with_context(|| format!("parse YAML batch {}", path.display()));
    }
    BufReader::new(File::open(path)?)
        .lines()
        .enumerate()
        .filter_map(|(line_number, line)| match line {
            Ok(line) if line.trim().is_empty() => None,
            Ok(line) => Some(
                serde_json::from_str(&line)
                    .with_context(|| format!("parse JSONL {}:{}", path.display(), line_number + 1)),
            ),
            Err(error) => Some(Err(error.into())),
        })
        .collect()
}
fn ensure_nonempty(path: &Path) -> Result<()> {
    let mut files = Vec::new();
    collect_files(path, path, &mut files)?;
    if files.is_empty()
        || files.iter().all(|(_, file)| {
            fs::metadata(file)
                .map(|metadata| metadata.len() == 0)
                .unwrap_or(true)
        })
    {
        bail!("exec produced an empty artifact")
    }
    Ok(())
}
fn digest_bytes(bytes: &[u8]) -> String {
    let mut h = Hasher::new();
    h.update(bytes);
    format!("blake3:{}", h.finalize().to_hex())
}
fn digest_path(path: &Path) -> Result<String> {
    if path.is_file() {
        let file = File::open(path)?;
        let mut reader = BufReader::new(file);
        let mut h = Hasher::new();
        let mut buffer = [0u8; 64 * 1024];
        let mut total = 0usize;
        loop {
            let read = reader.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            total += read;
            h.update(&buffer[..read]);
        }
        return Ok(if total == 0 {
            "blake3:".into()
        } else {
            format!("blake3:{}", h.finalize().to_hex())
        });
    }
    let mut files = Vec::new();
    collect_files(path, path, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        return Ok("blake3:".into());
    }
    let mut h = Hasher::new();
    for (relative, file) in files {
        h.update(relative.to_string_lossy().as_bytes());
        let mut reader = BufReader::new(File::open(file)?);
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let read = reader.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            h.update(&buffer[..read]);
        }
    }
    Ok(format!("blake3:{}", h.finalize().to_hex()))
}
fn collect_files(root: &Path, path: &Path, files: &mut Vec<(PathBuf, PathBuf)>) -> Result<()> {
    let mut pending = vec![path.to_owned()];
    while let Some(current) = pending.pop() {
        let metadata = fs::symlink_metadata(&current)?;
        if metadata.file_type().is_symlink() {
            let target = fs::canonicalize(&current)?;
            let target_metadata = fs::metadata(&target)?;
            if target_metadata.is_file() {
                let name = target.file_name().map(|n| n.to_string_lossy());
                if name.as_deref() != Some(".DS_Store")
                    && !name.as_deref().unwrap_or_default().starts_with(".nfs")
                {
                    files.push((target.strip_prefix(root).unwrap_or(&target).into(), target));
                }
            }
        } else if metadata.is_file() {
            let name = current.file_name().map(|n| n.to_string_lossy());
            if name.as_deref() != Some(".DS_Store")
                && !name.as_deref().unwrap_or_default().starts_with(".nfs")
            {
                files.push((
                    current.strip_prefix(root).unwrap_or(&current).into(),
                    current,
                ));
            }
        } else if metadata.is_dir() {
            for entry in fs::read_dir(current)? {
                pending.push(entry?.path());
            }
        }
    }
    Ok(())
}
fn read_usage(jsonl: &Path) -> Result<Option<Value>> {
    let usage = jsonl.parent().unwrap_or(Path::new(".")).join("usage.yaml");
    if !usage.is_file() {
        return Ok(None);
    }
    Ok(Some(from_str(&fs::read_to_string(usage)?)?))
}
fn publish(out: &Path, store: &Path, digest: &str) -> Result<()> {
    let destination = store.join(strip_digest(digest));
    if destination.exists() {
        return Ok(());
    }
    let temporary = store.join(format!(
        ".tmp-{}-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("worker"),
        strip_digest(digest)
    ));
    if temporary.exists() {
        fs::remove_dir_all(&temporary)?;
    }
    fs::rename(out, &temporary)?;
    fs::rename(temporary, &destination)?;
    make_read_only(&destination)?;
    Ok(())
}
fn make_read_only(path: &Path) -> Result<()> {
    let mut permissions = fs::metadata(path)?.permissions();
    permissions.set_readonly(true);
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            make_read_only(&entry?.path())?;
        }
    }
    fs::set_permissions(path, permissions)?;
    Ok(())
}
fn materialize(source: &Path, target: &Path) -> Result<()> {
    if source.is_dir() {
        let entries = fs::read_dir(source)?.collect::<std::io::Result<Vec<_>>>()?;
        if entries.len() == 1 && entries[0].path().is_file() {
            return materialize(&entries[0].path(), target);
        }
    }
    if target.exists() {
        if target.is_dir() {
            fs::remove_dir_all(target)?;
        } else {
            fs::remove_file(target)?;
        }
    }
    if source.is_dir() {
        copy_dir(source, target)
    } else {
        fs::copy(source, target)?;
        Ok(())
    }
}
fn copy_dir(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let path = entry?.path();
        let dest = target.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &dest)?;
        } else {
            fs::copy(path, dest)?;
        }
    }
    Ok(())
}
fn canonical_identity(path: &Path) -> Result<String> {
    let canonical = fs::canonicalize(path)?;
    Ok(digest_bytes(canonical.to_string_lossy().as_bytes()).replace("blake3:", ""))
}

fn strip_digest(value: &str) -> &str {
    value.strip_prefix("blake3:").unwrap_or(value)
}
fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Option<T>> {
    if path.is_file() {
        Ok(Some(serde_json::from_slice(&fs::read(path)?)?))
    } else {
        Ok(None)
    }
}
fn atomic_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let temp = path.with_extension("tmp");
    fs::write(&temp, serde_json::to_vec_pretty(value)?)?;
    fs::rename(temp, path)?;
    Ok(())
}
fn timestamp() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::Manifest;
    use serde_saphyr::from_str;
    fn temp_root() -> PathBuf {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "zhereb-test-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }
    #[test]
    fn default_etl_output_is_a_flat_yaml_sequence() {
        let root = temp_root();
        fs::write(
            root.join("rows.jsonl"),
            "{\"id\":1,\"text\":\"one\"}\n{\"id\":2,\"text\":\"two\"}\n",
        )
        .unwrap();
        let yaml = "src:\n  - name: rows\n    path: rows.jsonl\nstages:\n  - name: batch\n    from: [rows]\n    filter: {}\n    to: batch.yaml\n";
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build(&manifest, &root, &manifest_path).unwrap();

        let output = fs::read_to_string(root.join("batch.yaml")).unwrap();
        assert!(output.starts_with("- "));
        assert!(!output.contains("---"));
        let rows: Vec<Value> = from_str(&output).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], 1);
        assert_eq!(rows[1]["text"], "two");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn yaml_batch_input_is_loaded_without_sidecar_metadata() {
        let root = temp_root();
        fs::create_dir(root.join("batch")).unwrap();
        fs::write(
            root.join("batch/data.yaml"),
            "- id: 1\n  text: keep\n- id: 2\n  text: also keep\n",
        )
        .unwrap();
        fs::write(root.join("batch/usage.yaml"), "id: 999\n").unwrap();
        fs::write(root.join("batch/native.yaml"), "- id: 3\n").unwrap();
        let yaml = "src:\n  - name: batch\n    path: batch\nstages:\n  - name: copy\n    from: [batch]\n    filter: {}\n    to: copy.yaml\n";
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build(&manifest, &root, &manifest_path).unwrap();

        let rows: Vec<Value> =
            from_str(&fs::read_to_string(root.join("copy.yaml")).unwrap()).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], 1);
        assert_eq!(rows[1]["id"], 2);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn openai_format_retains_streaming_jsonl() {
        let root = temp_root();
        fs::write(
            root.join("rows.jsonl"),
            "{\"conversation\":[{\"role\":\"user\",\"content\":\"hi\"}]}\n",
        )
        .unwrap();
        let yaml = "src:\n  - name: rows\n    path: rows.jsonl\nstages:\n  - name: openai\n    from: [rows]\n    format: openai\n    to: openai.jsonl\n";
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build(&manifest, &root, &manifest_path).unwrap();

        let output = fs::read_to_string(root.join("openai.jsonl")).unwrap();
        assert_eq!(output.lines().count(), 1);
        assert!(output.contains("\"messages\""));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn dedup_part_and_take_preserve_trace_invariants() {
        let root = temp_root();
        let rows = (0..200)
            .map(|index| {
                format!(
                    "{{\"task\":\"task-{}\",\"prompt_hash\":\"p-{}\"}}\n",
                    index % 100,
                    index
                )
            })
            .collect::<String>();
        fs::write(root.join("rows.jsonl"), rows).unwrap();
        let yaml = "src:\n  - name: rows\n    path: rows.jsonl\nstages:\n  - name: clean\n    from: [rows]\n    dedup: [task]\n  - name: split\n    from: [clean]\n    part: {by: task, salt: v1, ratios: {train: 0.8, val: 0.2}}\n  - name: train\n    from: [split]\n    take: train\n    to: train.yaml\n  - name: val\n    from: [split]\n    take: val\n    to: val.yaml\n";
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build(&manifest, &root, &manifest_path).unwrap();
        let train = fs::read_to_string(root.join("train.yaml")).unwrap();
        let val = fs::read_to_string(root.join("val.yaml")).unwrap();
        let train_tasks = serde_saphyr::from_str::<Vec<Value>>(&train)
            .unwrap()
            .into_iter()
            .filter_map(|row| row["task"].as_str().map(str::to_owned))
            .collect::<HashSet<_>>();
        let val_tasks = serde_saphyr::from_str::<Vec<Value>>(&val)
            .unwrap()
            .into_iter()
            .filter_map(|row| row["task"].as_str().map(str::to_owned))
            .collect::<HashSet<_>>();
        assert!(train_tasks.is_disjoint(&val_tasks));
        assert_eq!(train_tasks.len() + val_tasks.len(), 100);
        assert!(!train.contains("bucket"));
        assert!(!val.contains("bucket"));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn part_bucket_is_stable_when_new_tasks_are_added() {
        let first = (0..100)
            .map(|index| {
                let value = serde_json::json!({"task": format!("task-{index}")});
                bucket_for(
                    &value,
                    &crate::manifest::Part {
                        by: "task".into(),
                        salt: "v1".into(),
                        ratios: [("train".into(), 0.8), ("val".into(), 0.2)]
                            .into_iter()
                            .collect(),
                    },
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let second = (0..200)
            .map(|index| {
                let value = serde_json::json!({"task": format!("task-{index}")});
                bucket_for(
                    &value,
                    &crate::manifest::Part {
                        by: "task".into(),
                        salt: "v1".into(),
                        ratios: [("train".into(), 0.8), ("val".into(), 0.2)]
                            .into_iter()
                            .collect(),
                    },
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(&first, &second[..100]);
    }

    #[test]
    fn filtered_content_is_reused_by_downstream_exec() {
        let root = temp_root();
        fs::write(
            root.join("traces.jsonl"),
            "{\"code\":0,\"text\":\"keep\"}\n{\"code\":1,\"text\":\"drop\"}\n",
        )
        .unwrap();
        fs::write(
            root.join("copy.sh"),
            "echo run >> exec-count\ncp \"$1/data.yaml\" \"$2/copy.yaml\"\n",
        )
        .unwrap();
        let yaml = "src:\n  - name: runs\n    path: traces.jsonl\nstages:\n  - name: ok\n    from: [runs]\n    filter: {code: 0}\n  - name: copied\n    from: [ok]\n    exec: sh copy.sh {ok} {out}\n    to: exported\n";
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build(&manifest, &root, &manifest_path).unwrap();
        let lock_path = state_dir().unwrap().join("zhereb/locks").join(format!(
            "{}.json",
            canonical_identity(&manifest_path).unwrap()
        ));
        let first: Lock = read_json(&lock_path).unwrap().unwrap();
        assert_eq!(
            fs::read_to_string(root.join("exec-count"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        let first_digest = first.nodes["ok"].content_digest.clone();
        let first_key = first.nodes["copied"].derivation_key.clone();
        let mut input = fs::OpenOptions::new()
            .append(true)
            .open(root.join("traces.jsonl"))
            .unwrap();
        for _ in 0..10_000 {
            writeln!(input, "{{\"code\":1,\"text\":\"noise\"}}").unwrap();
        }
        build(&manifest, &root, &manifest_path).unwrap();
        let second: Lock = read_json(&lock_path).unwrap().unwrap();
        assert_ne!(
            first.nodes["ok"].derivation_key,
            second.nodes["ok"].derivation_key
        );
        assert_eq!(first_digest, second.nodes["ok"].content_digest);
        assert_eq!(first_key, second.nodes["copied"].derivation_key);
        assert_eq!(
            fs::read_to_string(root.join("exec-count"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        let _ = fs::remove_dir_all(root);
    }

    #[cfg(unix)]
    #[test]
    fn smith_stage_runs_command_and_reuses_cached_provenance_artifact() {
        use std::os::unix::fs::PermissionsExt;

        let root = temp_root();
        let state = root.join("state");
        let output = root.join("training");
        fs::write(
            root.join("rows.jsonl"),
            "{\"prompt\":\"one\"}\n{\"prompt\":\"two\"}\n",
        )
        .unwrap();
        fs::create_dir(root.join("config")).unwrap();
        fs::write(root.join("config/harness.yaml"), "prompt: transform\n").unwrap();
        let uzda = root.join("mock-uzda");
        fs::write(
            &uzda,
            r#"#!/bin/sh
[ "$1" = run ] || exit 90
cat >> "$PWD/received.jsonl"
printf '\n' >> "$PWD/received.jsonl"
echo call >> "$PWD/calls"
mkdir -p "$UZDA_TRACE_DIR"
printf '%s\n' '- user: transform' > "$UZDA_TRACE_DIR/test-run.yaml"
printf '%s\n' '{"ok":true,"answer":"{\"text\":\"done\"}","trace_id":"test-run"}'
"#,
        )
        .unwrap();
        fs::set_permissions(&uzda, fs::Permissions::from_mode(0o755)).unwrap();

        let yaml = r#"
src:
  - name: rows
    path: rows.jsonl
smiths:
  - name: test-smith
    harness: config/harness.yaml
    schema:
      type: object
      properties:
        text: {type: string}
      required: [text]
      additionalProperties: false
stages:
  - name: training
    from: [rows]
    smith: test-smith
    to: training
"#;
        let manifest: Manifest = from_str(yaml).unwrap();
        let manifest_path = root.join("manifest.yaml");
        fs::write(&manifest_path, yaml).unwrap();
        build_inner(&manifest, &root, &manifest_path, &uzda, &state).unwrap();

        let rows = fs::read_to_string(output.join("data.jsonl")).unwrap();
        assert_eq!(rows.lines().count(), 2);
        assert!(rows.lines().all(|line| line == r#"{"text":"done"}"#));
        assert_eq!(
            fs::read_to_string(output.join("provenance.jsonl"))
                .unwrap()
                .lines()
                .count(),
            2
        );
        assert_eq!(
            fs::read_to_string(root.join("calls"))
                .unwrap()
                .lines()
                .count(),
            2
        );
        let requests = fs::read_to_string(root.join("received.jsonl")).unwrap();
        let request: Value = serde_json::from_str(requests.lines().next().unwrap()).unwrap();
        assert_eq!(request["input"]["prompt"], "one");
        assert_eq!(
            request["output_schema"]["properties"]["text"]["type"],
            "string"
        );

        build_inner(&manifest, &root, &manifest_path, &uzda, &state).unwrap();
        assert_eq!(
            fs::read_to_string(root.join("calls"))
                .unwrap()
                .lines()
                .count(),
            2
        );

        fs::write(
            root.join("config/harness.yaml"),
            "prompt: revised transform\n",
        )
        .unwrap();
        build_inner(&manifest, &root, &manifest_path, &uzda, &state).unwrap();
        assert_eq!(
            fs::read_to_string(root.join("calls"))
                .unwrap()
                .lines()
                .count(),
            4
        );
        let _ = fs::remove_dir_all(root);
    }
}
