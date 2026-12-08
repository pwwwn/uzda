use anyhow::{Context, Result, bail};
use ring::digest::{SHA256, digest};
use std::path::{Path, PathBuf};

pub const PROTOCOL_VERSION: &str = "manezh-job-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobKey(pub String);

impl JobKey {
    pub fn from_parts(parts: &[&[u8]]) -> Self {
        let mut bytes = Vec::new();
        for part in parts {
            bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
            bytes.extend_from_slice(part);
        }
        Self(format_hex(digest(&SHA256, &bytes).as_ref()))
    }
    pub fn dir(&self, jobs: &Path) -> PathBuf {
        jobs.join(&self.0[..2]).join(&self.0)
    }
}

pub fn job_key(
    candidate_hash: &str,
    dataset: &str,
    task_id: &str,
    input: &str,
    seed: u32,
) -> JobKey {
    JobKey::from_parts(&[
        PROTOCOL_VERSION.as_bytes(),
        candidate_hash.as_bytes(),
        dataset.as_bytes(),
        task_id.as_bytes(),
        input.as_bytes(),
        &seed.to_be_bytes(),
    ])
}

pub fn commit_dir(temp: &Path, final_dir: &Path) -> Result<()> {
    if final_dir.exists() {
        std::fs::remove_dir_all(temp).with_context(|| temp.display().to_string())?;
        return Ok(());
    }
    let parent = final_dir.parent().context("job directory has no parent")?;
    std::fs::create_dir_all(parent)?;
    std::fs::rename(temp, final_dir).with_context(|| format!("publish {}", final_dir.display()))?;
    Ok(())
}

pub fn validate_key(key: &JobKey) -> Result<()> {
    if key.0.len() != 64 || !key.0.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid job key")
    }
    Ok(())
}

fn format_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 15) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn key_is_stable_and_path_safe() {
        let a = job_key("sha256:a", "train", "../../escape", "x", 1);
        let b = job_key("sha256:a", "train", "../../escape", "x", 1);
        assert_eq!(a, b);
        validate_key(&a).unwrap();
        assert_eq!(a.0.len(), 64);
        assert!(!a.dir(Path::new("jobs")).to_string_lossy().contains(".."));
    }
    #[test]
    fn different_seed_changes_key() {
        assert_ne!(
            job_key("h", "d", "t", "i", 1),
            job_key("h", "d", "t", "i", 2)
        );
    }
}
