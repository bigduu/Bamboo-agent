//! Evidence for reusing a publication. Missing roots and all directory entries
//! are inputs too. An unreadable, linked or oversized tree uses the usual loader.
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{CandidateKey, CapturedSkill, LoadedSkillRecord, SkillDefinition, SkillId};

pub(super) type Winners = HashMap<CandidateKey, (SkillId, Arc<CapturedSkill>)>;
pub(super) type Reusable = HashMap<CandidateKey, (LoadedSkillRecord, Arc<CapturedSkill>)>;

pub(super) struct Publication {
    pub observed: Arc<Observation>,
    pub migrated: bool,
    pub winners: Winners,
    pub count: usize,
}

#[cfg(target_os = "macos")]
mod native;

pub(super) struct Observation {
    pub inputs: Inputs,
    roots: Vec<PathBuf>,
    #[cfg(target_os = "macos")]
    watch: Option<native::Watch>,
}

impl Observation {
    pub fn roots_match(&self, roots: &[PathBuf]) -> bool {
        self.roots == roots
    }
    pub async fn start(roots: Vec<PathBuf>, plugins: PathBuf) -> Option<Arc<Self>> {
        if !cfg!(unix) {
            return None;
        }
        tokio::task::spawn_blocking(move || {
            let inputs = Inputs::capture(&roots, &plugins)?;
            #[cfg(target_os = "macos")]
            let watch = native::Watch::start(&inputs);
            #[cfg(target_os = "macos")]
            let native = watch.is_some();
            #[cfg(not(target_os = "macos"))]
            let native = false;
            if !native && !inputs.settled() {
                return None;
            }
            // Re-enumerate after installing every watch. Discovery could have
            // raced a directory entry before its watcher was armed.
            if Inputs::capture(&roots, &plugins).as_ref() != Some(&inputs) {
                return None;
            }
            let observed = Self {
                inputs,
                roots,
                #[cfg(target_os = "macos")]
                watch,
            };
            observed.current().then(|| Arc::new(observed))
        })
        .await
        .ok()
        .flatten()
    }
    pub async fn verify(self: &Arc<Self>) -> bool {
        let observed = Arc::clone(self);
        tokio::task::spawn_blocking(move || observed.current())
            .await
            .unwrap_or(false)
    }

    fn current(&self) -> bool {
        #[cfg(target_os = "macos")]
        if let Some(watch) = &self.watch {
            // Missing roots and exchanges above a watched root are checked by pathname.
            return self.roots.iter().all(|path| self.inputs.path_agrees(path))
                && watch.unchanged();
        }
        self.inputs
            .0
            .keys()
            .all(|path| self.inputs.path_agrees(path))
    }
}
// Retain only filesystem identities/digests, never a second copy of file bytes.
#[derive(Default, PartialEq, Eq)]
pub(super) struct Inputs(BTreeMap<PathBuf, Option<Stamp>>);

#[derive(PartialEq, Eq)]
struct Stamp {
    identity: (u64, u64),
    mode: u32,
    len: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
    recent: Option<[u8; 32]>,
}

impl Stamp {
    #[cfg(unix)]
    fn matches(&self, meta: &std::fs::Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;
        self.identity == (meta.dev(), meta.ino())
            && self.mode == meta.mode()
            && self.len == meta.len()
            && self.mtime == (meta.mtime(), meta.mtime_nsec())
            && self.ctime == (meta.ctime(), meta.ctime_nsec())
    }
}
impl Inputs {
    fn settled(&self) -> bool {
        let now = chrono::Utc::now().timestamp();
        self.0
            .values()
            .flatten()
            .all(|s| s.recent.is_none() && s.ctime.1 != 0 && now.saturating_sub(s.ctime.0) > 1)
    }
    #[cfg(unix)]
    fn path_agrees(&self, path: &Path) -> bool {
        match (self.0.get(path), std::fs::symlink_metadata(path)) {
            (Some(Some(stamp)), Ok(meta)) => stamp.matches(&meta),
            (Some(None), Err(error)) => error.kind() == std::io::ErrorKind::NotFound,
            _ => false,
        }
    }
    #[cfg(not(unix))]
    fn path_agrees(&self, _: &Path) -> bool {
        false
    }

    #[cfg(unix)]
    pub(super) fn capture(roots: &[PathBuf], plugins: &Path) -> Option<Self> {
        use std::fs;
        use std::io::ErrorKind;
        use std::os::unix::fs::MetadataExt;
        let mut tree = Self::default();
        let mut remaining = 2 * 1024 * 1024;
        let mut path_bytes = 0usize;
        let now = chrono::Utc::now().timestamp();
        for root in roots {
            let mut pending = vec![root.clone()];
            while let Some(path) = pending.pop() {
                if tree.0.contains_key(&path) {
                    continue;
                }
                path_bytes += path.as_os_str().len();
                if tree.0.len() >= 2048 || path_bytes > 512 * 1024 {
                    return None;
                }
                let meta = match fs::symlink_metadata(&path) {
                    Ok(meta) => meta,
                    Err(error)
                        if error.kind() == ErrorKind::NotFound
                            && (path == *root
                                || path.parent().and_then(Path::parent) == Some(plugins)) =>
                    {
                        tree.0.insert(path, None);
                        continue;
                    }
                    Err(_) => return None,
                };
                if !meta.is_file() && !meta.is_dir() {
                    return None;
                }
                let recent = if meta.is_dir() {
                    // Plugin installation directories may contain whole dependency trees.
                    // The loader reads exactly these three inputs for each plugin.
                    if path.parent() == Some(plugins) {
                        for child in ["skills", "workflows", "plugin.json"] {
                            pending.push(path.join(child));
                        }
                    } else {
                        for entry in fs::read_dir(&path).ok()? {
                            if pending.len() + tree.0.len() >= 2048 {
                                return None;
                            }
                            let entry = entry.ok()?;
                            if super::storage::is_skill_transaction(&entry.file_name()) {
                                continue;
                            }
                            if path == plugins && !entry.file_type().ok()?.is_dir() {
                                continue;
                            }
                            pending.push(entry.path());
                        }
                    }
                    None
                } else if meta.ctime_nsec() == 0 || now.saturating_sub(meta.ctime()) <= 1 {
                    // A same-size rewrite can share this filesystem clock tick.
                    // Compare content until the tick has passed.
                    Some(recent_digest(&path, &meta, &mut remaining)?)
                } else {
                    None
                };
                tree.0.insert(
                    path,
                    Some(Stamp {
                        identity: (meta.dev(), meta.ino()),
                        mode: meta.mode(),
                        len: meta.len(),
                        mtime: (meta.mtime(), meta.mtime_nsec()),
                        ctime: (meta.ctime(), meta.ctime_nsec()),
                        recent,
                    }),
                );
            }
        }
        Some(tree)
    }

    #[cfg(not(unix))]
    pub(super) fn capture(_: &[PathBuf], _: &Path) -> Option<Self> {
        None
    }

    pub(super) fn same_bundle(&self, other: &Self, root: &Path) -> bool {
        fn entries<'a>(
            tree: &'a Inputs,
            root: &'a Path,
        ) -> impl Iterator<Item = (&'a PathBuf, &'a Option<Stamp>)> {
            tree.0
                .range(root.to_path_buf()..)
                .take_while(move |(path, _)| path.starts_with(root))
        }
        self.0.get(root).is_some_and(Option::is_some)
            && entries(self, root).eq(entries(other, root))
    }
}

#[cfg(unix)]
fn recent_digest(
    path: &Path,
    expected: &std::fs::Metadata,
    remaining: &mut usize,
) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let len = usize::try_from(expected.len()).ok()?;
    *remaining = remaining.checked_sub(len)?;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file()
        || (meta.dev(), meta.ino(), meta.len()) != (expected.dev(), expected.ino(), expected.len())
    {
        return None;
    }
    let mut hash = Sha256::new();
    let mut bounded = file.take(expected.len() + 1);
    let mut buf = [0; 8192];
    let mut bytes = 0;
    loop {
        let n = bounded.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
        bytes += n;
    }
    (len == bytes).then(|| hash.finalize().into())
}

impl CandidateKey {
    pub(super) fn reusable_record(
        &self,
        definitions: &HashMap<SkillId, SkillDefinition>,
        id: &str,
        prior: &Inputs,
        now: &Inputs,
    ) -> Option<LoadedSkillRecord> {
        let root = self.file.parent()?;
        if !prior.same_bundle(now, root) {
            return None;
        }
        for ancestor in root.ancestors().skip(1) {
            let physical = |tree: &Inputs| {
                tree.0
                    .get(ancestor)
                    .and_then(Option::as_ref)
                    .map(|s| (s.identity, s.mode))
            };
            if physical(prior) != physical(now) {
                return None;
            }
        }
        Some(LoadedSkillRecord {
            skill: definitions.get(id)?.clone(),
            skill_root: root.to_owned(),
            skill_file: self.file.clone(),
            source: self.source,
            mode: self.mode.clone(),
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{SkillStore, SkillStoreConfig};
    use std::fs;
    use tempfile::tempdir;

    fn write(root: &Path, id: &str, body: &str) {
        let dir = root.join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: {body}\n---\n{body}\n"),
        )
        .unwrap();
    }
    fn capture(store: &SkillStore, id: &str) -> Arc<CapturedSkill> {
        let cache = store.refresh_cache.lock().unwrap();
        cache
            .as_ref()
            .unwrap()
            .winners
            .values()
            .find(|(name, _)| name == id)
            .unwrap()
            .1
            .clone()
    }
    #[tokio::test]
    async fn readers_share_catalog_and_only_recapture_the_edited_instruction() {
        let temp = tempdir().unwrap();
        let root = temp.path().join("skills");
        write(&root, "alpha", "first");
        write(&root, "beta", "other");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: root.clone(),
            ..Default::default()
        });
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.refresh_current().await.unwrap();
        let alpha = capture(&store, "alpha");
        let beta = capture(&store, "beta");
        let before = store
            .refresh_cache
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .observed
            .clone();
        tokio::try_join!(
            store.refresh_current(),
            store.refresh_current(),
            store.refresh_current(),
            store.refresh_current()
        )
        .unwrap();
        assert!(Arc::ptr_eq(
            &before,
            &store
                .refresh_cache
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .observed
        ));
        let file = root.join("alpha/SKILL.md");
        let mtime = fs::metadata(&file).unwrap().modified().unwrap();
        write(&root, "alpha", "later");
        fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.refresh_current().await.unwrap();
        assert_eq!(store.get_skill("alpha").await.unwrap().description, "later");
        assert!(!Arc::ptr_eq(&alpha, &capture(&store, "alpha")));
        assert!(Arc::ptr_eq(&beta, &capture(&store, "beta")));
        fs::remove_dir_all(root.join("alpha")).unwrap();
        write(&root, "gamma", "third");
        store.refresh_current().await.unwrap();
        assert!(store.get_skill("alpha").await.is_err());
        assert_eq!(store.get_skill("gamma").await.unwrap().description, "third");
    }
    #[tokio::test]
    async fn a_rewrite_and_removal_during_partial_refresh_publish_the_surviving_skills() {
        let temp = tempdir().unwrap();
        let root = temp.path().join("skills");
        write(&root, "alpha", "first");
        write(&root, "beta", "other");
        write(&root, "gamma", "removed");
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: root.clone(),
            ..Default::default()
        });
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.refresh_current().await.unwrap();
        write(&root, "alpha", "later");
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        let source = root.clone();
        store.set_source_snapshot_hook(move || {
            write(&source, "beta", "newer");
            fs::remove_file(source.join("gamma/SKILL.md")).unwrap();
        });
        store.refresh_current().await.unwrap();
        assert_eq!(store.get_skill("alpha").await.unwrap().description, "later");
        assert_eq!(store.get_skill("beta").await.unwrap().description, "newer");
        assert!(store.get_skill("gamma").await.is_err());
    }
}
