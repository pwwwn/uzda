pub mod cache {
    use anyhow::{Context, Result, bail};
    use ring::digest::{SHA256, digest};
    use std::path::{Path, PathBuf};

    pub const PROTOCOL_VERSION: &str = "ryskati-job-v1";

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
        std::fs::rename(temp, final_dir)
            .with_context(|| format!("publish {}", final_dir.display()))?;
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
            let a = job_key("sha256:a", "evaluation", "../../escape", "x", 1);
            let b = job_key("sha256:a", "evaluation", "../../escape", "x", 1);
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
}

pub mod hash {
    use anyhow::{Context, Result};
    use ring::digest::{SHA256, digest};
    use std::path::Path;
    pub fn file(path: &Path) -> Result<String> {
        let bytes = std::fs::read(path).with_context(|| path.display().to_string())?;
        Ok(format!("sha256:{}", hex(digest(&SHA256, &bytes).as_ref())))
    }
    fn hex(bytes: &[u8]) -> String {
        const D: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            out.push(D[(b >> 4) as usize] as char);
            out.push(D[(b & 15) as usize] as char)
        }
        out
    }
    #[cfg(test)]
    mod tests {
        use super::*;
        #[test]
        fn known_digest() {
            let p = std::env::temp_dir().join(format!("ryskati-hash-{}", std::process::id()));
            std::fs::write(&p, b"abc").unwrap();
            assert_eq!(
                file(&p).unwrap(),
                "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
            );
            let _ = std::fs::remove_file(p);
        }
    }
}

pub mod index {
    use crate::ryskati::journal;
    use anyhow::Result;
    use std::path::Path;
    pub fn reindex(root: &Path) -> Result<usize> {
        let events = journal::read(&root.join("journal.yaml"))?;
        std::fs::create_dir_all(root.join("index"))?;
        std::fs::write(
            root.join("index/state.yaml"),
            serde_saphyr::to_string(&events)?,
        )?;
        Ok(events.len())
    }
}

pub mod lock {
    use anyhow::{Result, bail};
    use std::fs::{File, OpenOptions};
    use std::path::{Path, PathBuf};
    pub struct Lock {
        path: PathBuf,
        _file: File,
    }
    impl Lock {
        pub fn acquire(root: &Path) -> Result<Self> {
            let path = root.join("lock");
            let file = match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    bail!("ryskati is already running: {}", path.display())
                }
                Err(e) => return Err(e.into()),
            };
            Ok(Self { path, _file: file })
        }
    }
    impl Drop for Lock {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
