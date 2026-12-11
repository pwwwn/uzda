pub mod calc {
    #![allow(dead_code)]

    use crate::ryskati::{plan::Task, run::Run};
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
            "exact" => {
                Some((expected.map(expected_text).unwrap_or_default() == answer.trim()).into())
            }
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
}

#[allow(dead_code)]
pub mod gate {
    use crate::ryskati::plan::Check;
    use anyhow::{Result, bail};
    #[derive(Debug, Clone, PartialEq)]
    pub struct Verdict {
        pub ok: bool,
        pub reason: String,
    }
    pub fn evaluate(g: &Check, pairs: &[(Option<f64>, Option<f64>)]) -> Result<Verdict> {
        let on = g.on.clone().unwrap_or_default();
        match g.test.as_deref().unwrap_or("better") {
            "better" => {
                let min = g.min_delta.unwrap_or(0.0);
                let a: Vec<f64> = pairs.iter().filter_map(|(x, _)| *x).collect();
                let b: Vec<f64> = pairs.iter().filter_map(|(_, x)| *x).collect();
                if a.is_empty() || b.is_empty() {
                    return Ok(Verdict {
                        ok: false,
                        reason: "missing paired samples".into(),
                    });
                }
                let da =
                    b.iter().sum::<f64>() / b.len() as f64 - a.iter().sum::<f64>() / a.len() as f64;
                Ok(Verdict {
                    ok: da >= min,
                    reason: format!("{on} delta={da:.6}, min_delta={min:.6}"),
                })
            }
            "no_regress" => {
                let max = g.max_lost.unwrap_or(0);
                let lost = pairs
                    .iter()
                    .filter(|(a, b)| a.is_some_and(|x| x > 0.0) && b.is_none_or(|x| x <= 0.0))
                    .count() as u64;
                Ok(Verdict {
                    ok: lost <= max,
                    reason: format!("lost={lost}, max_lost={max}"),
                })
            }
            "cost_cap" => {
                let old: Vec<f64> = pairs.iter().filter_map(|(x, _)| *x).collect();
                let new: Vec<f64> = pairs.iter().filter_map(|(_, x)| *x).collect();
                if old.is_empty() || new.is_empty() {
                    return Ok(Verdict {
                        ok: false,
                        reason: "missing cost samples".into(),
                    });
                }
                let ratio = (new.iter().sum::<f64>() / new.len() as f64)
                    / (old.iter().sum::<f64>() / old.len() as f64);
                let cap = g.max_ratio.unwrap_or(1.0);
                Ok(Verdict {
                    ok: ratio <= cap,
                    reason: format!("ratio={ratio:.6}, max_ratio={cap:.6}"),
                })
            }
            other => bail!("unsupported gate test {other}"),
        }
    }
}

pub mod verdict {
    use serde::{Deserialize, Serialize};
    use serde_json::Value;
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
    pub struct Verdict {
        pub candidate: String,
        pub task: String,
        pub seed: u32,
        pub metric: String,
        pub score: f64,
        pub passed: bool,
        pub reason: String,
        #[serde(default)]
        pub details: Value,
    }
    impl Verdict {
        pub fn new(
            candidate: impl Into<String>,
            task: impl Into<String>,
            seed: u32,
            metric: impl Into<String>,
            score: f64,
            passed: bool,
            reason: impl Into<String>,
        ) -> Self {
            Self {
                candidate: candidate.into(),
                task: task.into(),
                seed,
                metric: metric.into(),
                score,
                passed,
                reason: reason.into(),
                details: Value::Object(Default::default()),
            }
        }
    }
}
