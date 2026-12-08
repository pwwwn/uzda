use crate::manezh::{plan::Task, run::Run};
use anyhow::{Result, bail};
use serde::Deserialize;
use std::collections::BTreeMap;
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Calc {
    pub name: String,
    pub probe: String,
    #[serde(default)]
    pub field: Option<String>,
}
pub fn score(c: &Calc, t: &Task, r: &Run, trace: &str) -> Result<Option<f64>> {
    let answer = r.answer.as_deref().unwrap_or("");
    let expected = t.expected.as_ref();
    let v = match c.probe.as_str() {
        "exact" => Some((expected.map(expected_text).unwrap_or_default() == answer.trim()).into()),
        "includes" => Some(
            expected
                .is_some_and(|v| {
                    if let Some(a) = v.as_array() {
                        a.iter().all(|x| answer.contains(&expected_text(x)))
                    } else {
                        answer.contains(&expected_text(v))
                    }
                })
                .into(),
        ),
        "regex" => bail!(
            "regex calc is not available until the restricted matcher is exposed as a library"
        ),
        "steps" => r.steps.map(|x| x as f64),
        "tool_calls" => Some(trace.matches("- tool:").count() as f64),
        "repeat_calls" => Some(repeated_calls(trace) as f64),
        "tokens" => r.tokens.map(|x| x as f64),
        "cost" => r.tokens.map(|x| x as f64),
        "wall" => Some(r.wall),
        other => bail!("unknown calc probe {other}"),
    };
    Ok(v)
}
fn expected_text(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Object(o) => o
            .get("value")
            .map(expected_text)
            .unwrap_or_else(|| v.to_string()),
        _ => v.to_string(),
    }
}
fn repeated_calls(s: &str) -> usize {
    let mut counts = BTreeMap::<String, usize>::new();
    for line in s.lines() {
        if let Some(n) = line.trim().strip_prefix("name:") {
            *counts.entry(n.trim().to_owned()).or_default() += 1
        }
    }
    counts.values().map(|n| n.saturating_sub(1)).sum()
}
