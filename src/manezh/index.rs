use crate::manezh::journal;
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
