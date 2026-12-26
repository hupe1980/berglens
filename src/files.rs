//! Finding definition files: models, contracts and products.

use std::path::{Path, PathBuf};

use crate::error::{Error, Result};

/// The files `paths` name, sorted: a file as given, and every file under a directory whose name
/// ends with one of `suffixes` (case-insensitive). Anything that cannot be read is an error: a
/// definition skipped silently is a rule that never runs.
pub(crate) fn collect(paths: &[PathBuf], what: &str, suffixes: &[&str]) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for p in paths {
        let meta = std::fs::metadata(p)
            .map_err(|e| Error::Config(format!("{what} path {}: {e}", p.display())))?;
        if meta.is_dir() {
            walk(p, suffixes, &mut out)?;
        } else {
            out.push(p.clone());
        }
    }
    out.sort();
    Ok(out)
}

fn walk(dir: &Path, suffixes: &[&str], out: &mut Vec<PathBuf>) -> Result<()> {
    let failed = |e: std::io::Error| Error::Config(format!("{}: {e}", dir.display()));
    for entry in std::fs::read_dir(dir).map_err(failed)? {
        let path = entry.map_err(failed)?.path();
        if path.is_dir() {
            walk(&path, suffixes, out)?;
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_ascii_lowercase)
            .is_some_and(|n| suffixes.iter().any(|s| n.ends_with(s)))
        {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_by_suffix_under_directories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("b")).unwrap();
        for f in ["b/x.odcs.yaml", "a.ODCS.YML", "a.ossie.yaml", "notes.md"] {
            std::fs::write(dir.path().join(f), "").unwrap();
        }
        let named = dir.path().join("notes.md");
        let got = collect(
            &[dir.path().into(), named.clone()],
            "contract",
            &[".odcs.yaml", ".odcs.yml"],
        )
        .unwrap();
        assert_eq!(
            got,
            [
                dir.path().join("a.ODCS.YML"),
                dir.path().join("b/x.odcs.yaml"),
                named
            ]
        );
        let e = collect(&[dir.path().join("gone")], "contract", &[]).unwrap_err();
        assert!(e.to_string().starts_with("contract path"), "{e}");
    }
}
