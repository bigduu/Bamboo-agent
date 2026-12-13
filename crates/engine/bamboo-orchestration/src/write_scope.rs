//! Optional coordination for planned writes. A declaration never grants access.
use bamboo_domain::Session;
use std::path::{Component, Path, PathBuf};
pub const BUSY: &str = "write_scope_busy: a declared write overlaps an active Worker. Continue independent work or wait for the writer before retrying.";
pub const KEY: &str = "orchestration.declared_writes";
pub fn validate(paths: &[String]) -> Result<(), &'static str> {
    if !(1..=16).contains(&paths.len())
        || paths.iter().any(|s| {
            s.is_empty()
                || s.len() > 512
                || s.chars().any(char::is_control)
                || s.contains(['\\', ':'])
                || s.split('/').any(|p| p.is_empty() || p == "." || p == "..")
                || Path::new(s)
                    .components()
                    .any(|c| !matches!(c, Component::Normal(_)))
        })
    {
        Err("write_paths requires 1 to 16 relative file or directory paths without traversal")
    } else {
        Ok(())
    }
}
#[derive(Debug)]
pub struct Scope {
    root: PathBuf,
    paths: Vec<PathBuf>,
}
impl Scope {
    pub fn from_session(child: &Session) -> Result<Option<Self>, &'static str> {
        let Some(raw) = child.metadata.get(KEY) else {
            return Ok(None);
        };
        let paths: Vec<String> = serde_json::from_str(raw).map_err(|_| "invalid write_paths")?;
        validate(&paths)?;
        let root = child
            .workspace_path_meta()
            .or_else(|| child.workspace.clone())
            .ok_or("missing workspace")?;
        Self::new(Path::new(&root), &paths).map(Some)
    }
    fn new(root: &Path, paths: &[String]) -> Result<Self, &'static str> {
        if !root.is_absolute() {
            return Err("absolute workspace required");
        }
        let root = root.canonicalize().map_err(|_| "workspace unavailable")?;
        let paths = paths
            .iter()
            .map(|raw| {
                let mut p = root.clone();
                for part in Path::new(raw).components() {
                    p.push(part);
                    match p.symlink_metadata() {
                        Ok(meta) if meta.is_symlink() => {
                            return Err("declare the canonical in-workspace path, not a symlink")
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                        Err(_) => return Err("write scope unavailable"),
                    }
                }
                Ok(if cfg!(any(windows, target_os = "macos")) {
                    PathBuf::from(raw.to_lowercase())
                } else {
                    PathBuf::from(raw)
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { root, paths })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn overlaps(&self, other: &Self) -> bool {
        self.root == other.root
            && self.paths.iter().any(|a| {
                other
                    .paths
                    .iter()
                    .any(|b| a.starts_with(b) || b.starts_with(a))
            })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scoped_prefixes_and_traversal() {
        let root = std::env::current_dir().unwrap();
        let scope = |p: &str| Scope::new(&root, &[p.into()]).unwrap();
        assert!(scope("src").overlaps(&scope("src/main.rs")));
        assert!(!scope("src").overlaps(&scope("src2/main.rs")));
        assert!(
            !scope("src").overlaps(&Scope::new(root.parent().unwrap(), &["src".into()]).unwrap())
        );
        for p in ["../src", "./a", "/tmp", "a/../b", "a\\b", "C:/foo", ""] {
            assert!(validate(&[p.into()]).is_err())
        }
    }
}
