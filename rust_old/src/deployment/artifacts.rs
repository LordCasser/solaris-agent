use crate::Result;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

/// Hash the deployed executable/business sources and dependency lockfiles.
pub fn hash_artifacts(paths: &[PathBuf]) -> Result<String> {
    fn visit(path: &Path, hash: &mut Sha256) -> Result<()> {
        if path.is_dir() {
            let mut entries = std::fs::read_dir(path)?
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<std::io::Result<Vec<_>>>()?;
            entries.sort();
            for file in entries {
                visit(&file, hash)?;
            }
        } else {
            let bytes = std::fs::read(path)?;
            hash.update(bytes.len().to_string().as_bytes());
            hash.update(b":");
            hash.update(bytes);
        }
        Ok(())
    }
    let mut hash = Sha256::new();
    for path in paths {
        visit(path, &mut hash)?;
    }
    Ok(format!("{:x}", hash.finalize()))
}
