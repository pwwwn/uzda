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
