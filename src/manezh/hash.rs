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
        let p = std::env::temp_dir().join(format!("manezh-hash-{}", std::process::id()));
        std::fs::write(&p, b"abc").unwrap();
        assert_eq!(
            file(&p).unwrap(),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let _ = std::fs::remove_file(p);
    }
}
