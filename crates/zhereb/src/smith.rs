use crate::manifest::Smith;
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::Value;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_CHILD_OUTPUT: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct RunSummary {
    ok: bool,
    answer: Option<String>,
    trace_id: Option<String>,
    message: Option<String>,
}

#[derive(serde::Serialize)]
struct Provenance<'a> {
    row: usize,
    input_digest: String,
    trace_id: &'a str,
    trace: String,
}

struct TempDir(PathBuf);

impl TempDir {
    fn create() -> Result<Self> {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "zhereb-smith-{}-{stamp}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir(&path).with_context(|| format!("create {}", path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn run(
    rows: impl IntoIterator<Item = Value>,
    config: &Smith,
    root: &Path,
    out: &Path,
    uzda: &Path,
) -> Result<()> {
    let harness = root.join(&config.harness);
    let trace_dir = out.join("traces");
    fs::create_dir_all(&trace_dir)?;
    let mut data = File::create(out.join("data.jsonl"))?;
    let mut provenance = File::create(out.join("provenance.jsonl"))?;
    let mut count = 0;

    for (index, input) in rows.into_iter().enumerate() {
        let query = serde_json::to_vec(&serde_json::json!({
            "input": input,
            "output_schema": config.schema,
        }))?;
        let input_json = serde_json::to_vec(&input)?;
        let (answer, trace_id, trace) = run_one(
            uzda,
            &harness,
            root,
            &query,
            Duration::from_secs(config.timeout),
        )
        .with_context(|| format!("smith input row {}", index + 1))?;
        let output: Value = serde_json::from_str(&answer)
            .with_context(|| format!("row {}: answer must be one JSON value", index + 1))?;
        validate_output(&config.schema, &output)
            .with_context(|| format!("row {}: answer does not match smith.schema", index + 1))?;

        let trace_name = format!("{:08}-{trace_id}.yaml", index + 1);
        fs::write(trace_dir.join(&trace_name), trace)?;
        serde_json::to_writer(&mut data, &output)?;
        data.write_all(b"\n")?;
        serde_json::to_writer(
            &mut provenance,
            &Provenance {
                row: index + 1,
                input_digest: blake3::hash(&input_json).to_hex().to_string(),
                trace_id: &trace_id,
                trace: format!("traces/{trace_name}"),
            },
        )?;
        provenance.write_all(b"\n")?;
        count += 1;
    }
    if count == 0 {
        bail!("smith produced no rows");
    }
    Ok(())
}

fn run_one(
    uzda: &Path,
    harness: &Path,
    root: &Path,
    input: &[u8],
    timeout: Duration,
) -> Result<(String, String, String)> {
    let temp = TempDir::create()?;
    let input_path = temp.0.join("input.json");
    let stdout_path = temp.0.join("stdout.json");
    let stderr_path = temp.0.join("stderr.log");
    let traces_path = temp.0.join("traces");
    fs::create_dir(&traces_path)?;
    fs::write(&input_path, input)?;

    let mut command = Command::new(uzda);
    command
        .arg("run")
        .arg(harness)
        .arg("--json")
        .arg("--quiet")
        .current_dir(root)
        .env("UZDA_TRACE_DIR", &traces_path)
        .stdin(Stdio::from(File::open(&input_path)?))
        .stdout(Stdio::from(File::create(&stdout_path)?))
        .stderr(Stdio::from(File::create(&stderr_path)?));
    if let Some(key) = std::env::var_os("PROVIDER_API_KEY").filter(|key| !key.is_empty()) {
        command.env("UZDA_API_KEY", key);
    }

    let started = Instant::now();
    let mut child = command
        .spawn()
        .with_context(|| format!("spawn {}", uzda.display()))?;
    let status = loop {
        let output_size = fs::metadata(&stdout_path)?.len() + fs::metadata(&stderr_path)?.len();
        if output_size > MAX_CHILD_OUTPUT {
            let _ = child.kill();
            let _ = child.wait();
            bail!("uzda output exceeded {} bytes", MAX_CHILD_OUTPUT);
        }
        if let Some(status) = child.try_wait()? {
            if !status.success() {
                let stderr = fs::read_to_string(&stderr_path).unwrap_or_default();
                bail!("uzda exited with {status}: {}", excerpt(&stderr));
            }
            break status;
        }
        if started.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            bail!("uzda timed out after {}s", timeout.as_secs());
        }
        thread::sleep(Duration::from_millis(10));
    };

    let stdout = fs::read_to_string(&stdout_path).context("read uzda JSON summary")?;
    let summary: RunSummary = serde_json::from_str(stdout.trim()).with_context(|| {
        let stderr = fs::read_to_string(&stderr_path).unwrap_or_default();
        format!("invalid uzda JSON summary: {}", excerpt(&stderr))
    })?;
    if !summary.ok {
        bail!(
            "uzda run failed{}: {}",
            status
                .code()
                .map(|code| format!(" (exit {code})"))
                .unwrap_or_default(),
            summary.message.as_deref().unwrap_or("no details")
        );
    }
    let answer = summary.answer.context("uzda summary has no answer")?;
    let trace_id = summary.trace_id.context("uzda summary has no trace_id")?;
    if trace_id.is_empty()
        || !trace_id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
    {
        bail!("uzda returned an invalid trace_id");
    }
    let trace_path = traces_path.join(format!("{trace_id}.yaml"));
    let trace = fs::read_to_string(&trace_path)
        .with_context(|| format!("read uzda trace {}", trace_path.display()))?;
    if trace.trim().is_empty() {
        bail!("uzda returned an empty trace");
    }
    Ok((answer, trace_id, trace))
}

fn excerpt(text: &str) -> String {
    let excerpt: String = text.trim().chars().take(1000).collect();
    if excerpt.is_empty() {
        "no diagnostics".into()
    } else {
        excerpt
    }
}

fn validate_output(schema: &Value, output: &Value) -> Result<()> {
    let object = schema.as_object().context("schema must be an object")?;
    match object.get("type").and_then(Value::as_str) {
        Some("object") if output.is_object() => {}
        Some("array") if output.is_array() => {}
        Some("string") if output.is_string() => {}
        Some("number") if output.is_number() => {}
        Some("integer") if output.as_i64().is_some() || output.as_u64().is_some() => {}
        Some("boolean") if output.is_boolean() => {}
        Some("null") if output.is_null() => {}
        Some(kind) => bail!("expected {kind}"),
        None => bail!("schema.type is required"),
    }

    if let Some(properties) = object.get("properties").and_then(Value::as_object) {
        let value = output.as_object().context("expected object")?;
        if let Some(required) = object.get("required").and_then(Value::as_array) {
            for field in required {
                let field = field.as_str().context("required entries must be strings")?;
                if !value.contains_key(field) {
                    bail!("required property {field:?} is missing");
                }
            }
        }
        if object.get("additionalProperties") == Some(&Value::Bool(false))
            && let Some(extra) = value.keys().find(|key| !properties.contains_key(*key))
        {
            bail!("unexpected property {extra:?}");
        }
        for (name, property_schema) in properties {
            if let Some(value) = value.get(name) {
                validate_output(property_schema, value)
                    .with_context(|| format!("property {name:?}"))?;
            }
        }
    }
    if let Some(items) = object.get("items")
        && let Some(values) = output.as_array()
    {
        for (index, value) in values.iter().enumerate() {
            validate_output(items, value).with_context(|| format!("item {index}"))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static SEQUENCE: AtomicUsize = AtomicUsize::new(0);

    fn temp_root() -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "zhereb-smith-test-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn mock_uzda(root: &Path, body: &str) -> PathBuf {
        let path = root.join("mock-uzda");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\n[ \"$1\" = run ] || exit 90\n[ \"$3\" = --json ] || exit 91\n[ \"$4\" = --quiet ] || exit 92\n{body}\n"
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn config(timeout: u64) -> Smith {
        Smith {
            name: "test-smith".into(),
            harness: "harness.yaml".into(),
            schema: serde_json::json!({
                "type": "object",
                "properties": {"text": {"type": "string"}},
                "required": ["text"],
                "additionalProperties": false
            }),
            timeout,
        }
    }

    #[test]
    fn subprocess_writes_schema_valid_data_and_trace_provenance() {
        let root = temp_root();
        fs::write(root.join("harness.yaml"), "model: test\n").unwrap();
        let uzda = mock_uzda(
            &root,
            "cat >/dev/null\nmkdir -p \"$UZDA_TRACE_DIR\"\nprintf '%s\\n' '- user: input' > \"$UZDA_TRACE_DIR/test-run.yaml\"\nprintf '%s\\n' '{\"ok\":true,\"answer\":\"{\\\"text\\\":\\\"done\\\"}\",\"trace_id\":\"test-run\"}'",
        );
        let out = root.join("out");
        fs::create_dir(&out).unwrap();
        run(
            [serde_json::json!({"prompt":"hello"})],
            &config(2),
            &root,
            &out,
            &uzda,
        )
        .unwrap();
        let row: Value =
            serde_json::from_str(fs::read_to_string(out.join("data.jsonl")).unwrap().trim())
                .unwrap();
        assert_eq!(row["text"], "done");
        let metadata: Value = serde_json::from_str(
            fs::read_to_string(out.join("provenance.jsonl"))
                .unwrap()
                .trim(),
        )
        .unwrap();
        assert_eq!(metadata["row"], 1);
        assert_eq!(metadata["trace_id"], "test-run");
        assert!(out.join(metadata["trace"].as_str().unwrap()).is_file());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn rejects_invalid_json_and_schema_mismatch() {
        let root = temp_root();
        fs::write(root.join("harness.yaml"), "model: test\n").unwrap();
        let out = root.join("out");
        fs::create_dir(&out).unwrap();
        let malformed = mock_uzda(
            &root,
            "cat >/dev/null\nprintf '%s\\n' '{\"ok\":true,\"answer\":\"not-json\",\"trace_id\":\"x\"}'",
        );
        assert!(run([serde_json::json!({})], &config(2), &root, &out, &malformed).is_err());
        let invalid = mock_uzda(
            &root,
            "cat >/dev/null\nmkdir -p \"$UZDA_TRACE_DIR\"\nprintf '%s\\n' trace > \"$UZDA_TRACE_DIR/x.yaml\"\nprintf '%s\\n' '{\"ok\":true,\"answer\":\"{\\\"wrong\\\":1}\",\"trace_id\":\"x\"}'",
        );
        assert!(run([serde_json::json!({})], &config(2), &root, &out, &invalid).is_err());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn reports_process_failure_and_timeout() {
        let root = temp_root();
        fs::write(root.join("harness.yaml"), "model: test\n").unwrap();
        let failure = mock_uzda(&root, "cat >/dev/null\necho provider-error >&2\nexit 7");
        let out = root.join("out");
        fs::create_dir(&out).unwrap();
        let error = run([serde_json::json!({})], &config(2), &root, &out, &failure).unwrap_err();
        assert!(format!("{error:#}").contains("provider-error"));

        let timeout = mock_uzda(&root, "cat >/dev/null\nsleep 3");
        let error = run([serde_json::json!({})], &config(1), &root, &out, &timeout).unwrap_err();
        assert!(format!("{error:#}").contains("timed out"));

        let excessive = mock_uzda(&root, "cat >/dev/null\nhead -c 1048577 /dev/zero");
        let error = run([serde_json::json!({})], &config(2), &root, &out, &excessive).unwrap_err();
        assert!(format!("{error:#}").contains("output exceeded"));
        let _ = fs::remove_dir_all(root);
    }
}
