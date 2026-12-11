use crate::manifest::{DataSource, Filter};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub fn convert(root: &Path, sources: &[DataSource], format: &str) -> Result<String> {
    let mut rows = Vec::new();
    for source in sources {
        for trace in trace_files(&root.join(&source.path))? {
            let Some(record) = read_record(&trace, source.where_.as_ref())? else {
                continue;
            };
            if record.messages.is_empty() {
                continue;
            }
            rows.push(format_row(&record.messages, format)?);
        }
    }
    if rows.is_empty() {
        bail!("no usable trace records found")
    }
    Ok(rows.join("\n") + "\n")
}

pub fn dpo_pairs(root: &Path, sources: &[DataSource], pair_by: &[String]) -> Result<String> {
    let mut groups: BTreeMap<String, (Option<String>, Option<String>)> = BTreeMap::new();
    for source in sources {
        for trace in trace_files(&root.join(&source.path))? {
            let Some(record) = read_record(&trace, source.where_.as_ref())? else {
                continue;
            };
            let key = pair_by
                .iter()
                .map(|field| record.meta.get(field).and_then(Value::as_str).unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\u{1f}");
            let prompt = record
                .messages
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("")
                .to_owned();
            let answer = record
                .messages
                .iter()
                .find(|m| m["role"] == "assistant")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("")
                .to_owned();
            let entry = groups.entry(key).or_default();
            if source.name == "good" || source.name == "chosen" {
                entry.0 = Some(format!("{prompt}\u{1f}{answer}"));
            }
            if source.name == "bad" || source.name == "rejected" {
                entry.1 = Some(answer);
            }
        }
    }
    let mut rows = Vec::new();
    for (_, (chosen, rejected)) in groups {
        let Some(chosen) = chosen else { continue };
        let Some(rejected) = rejected else { continue };
        let (prompt, chosen) = chosen.split_once('\u{1f}').unwrap_or(("", chosen.as_str()));
        rows.push(serde_json::to_string(
            &json!({"prompt": prompt, "chosen": chosen, "rejected": rejected}),
        )?);
    }
    if rows.is_empty() {
        bail!("no matched DPO pairs found")
    }
    Ok(rows.join("\n") + "\n")
}

struct Record {
    messages: Vec<Value>,
    meta: Value,
}

fn read_record(trace: &Path, filter: Option<&Filter>) -> Result<Option<Record>> {
    let entries: Vec<Value> = serde_saphyr::from_str(&std::fs::read_to_string(trace)?)
        .with_context(|| format!("parse trace {}", trace.display()))?;
    let usage_path = trace.parent().unwrap_or(Path::new(".")).join("usage.yaml");
    let meta: Value = if usage_path.is_file() {
        serde_saphyr::from_str(&std::fs::read_to_string(usage_path)?)?
    } else {
        Value::Null
    };
    if filter.is_some_and(|f| !matches_filter(&meta, f)) {
        return Ok(None);
    }
    Ok(Some(Record {
        messages: messages(&entries),
        meta,
    }))
}

fn trace_files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        return Ok(vec![path.to_owned()]);
    }
    if !path.is_dir() {
        bail!(
            "trace source is not a file or directory: {}",
            path.display()
        )
    }
    let mut out = Vec::new();
    for entry in std::fs::read_dir(path)? {
        let path = entry?.path();
        if path.is_dir() {
            out.extend(trace_files(&path)?);
        } else if path.file_name().is_some_and(|n| n == "trace.yaml") {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

fn messages(entries: &[Value]) -> Vec<Value> {
    entries
        .iter()
        .filter_map(|entry| {
            let object = entry.as_object()?;
            let (role, content) = if let Some(text) = object.get("user").and_then(Value::as_str) {
                ("user", text)
            } else {
                ("assistant", object.get("model").and_then(Value::as_str)?)
            };
            Some(json!({"role": role, "content": content}))
        })
        .collect()
}

fn format_row(messages: &[Value], format: &str) -> Result<String> {
    let row = match format {
        "messages" => json!({"messages": messages}),
        "sharegpt" => {
            json!({"conversations": messages.iter().map(|m| json!({"from": if m["role"] == "assistant" { "gpt" } else { "human" }, "value": m["content"]})).collect::<Vec<_>>() })
        }
        "pairs" => {
            let user = messages
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let assistant = messages
                .iter()
                .find(|m| m["role"] == "assistant")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            json!({"prompt": user, "chosen": assistant})
        }
        "tabular" => json!({"input": messages}),
        other => bail!("unsupported output format: {other}"),
    };
    Ok(serde_json::to_string(&row)?)
}

fn matches_filter(meta: &Value, filter: &Filter) -> bool {
    if filter
        .code
        .is_some_and(|v| meta.get("code").and_then(Value::as_i64) != Some(v as i64))
    {
        return false;
    }
    if filter
        .task
        .as_ref()
        .is_some_and(|v| meta.get("task").and_then(Value::as_str) != Some(v.as_str()))
    {
        return false;
    }
    if filter
        .prompt_hash
        .as_ref()
        .is_some_and(|v| meta.get("prompt_hash").and_then(Value::as_str) != Some(v.as_str()))
    {
        return false;
    }
    if let Some(range) = &filter.turns {
        let turns = meta.get("turns").and_then(Value::as_u64).unwrap_or(0);
        if range.min.is_some_and(|v| turns < v) || range.max.is_some_and(|v| turns > v) {
            return false;
        }
    }
    true
}
