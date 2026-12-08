use crate::manezh::plan::GateSpec;
use anyhow::{Result, bail};
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub ok: bool,
    pub reason: String,
}
pub fn evaluate(g: &GateSpec, pairs: &[(Option<f64>, Option<f64>)]) -> Result<Verdict> {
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
