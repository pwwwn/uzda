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
                bail!("manezh is already running: {}", path.display())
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
