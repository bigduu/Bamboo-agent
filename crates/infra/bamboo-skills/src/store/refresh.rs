//! Evidence for reusing a publication. Observe the entries discovery can read,
//! including absent roots. Unsupported inputs fall back to the usual loader.
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{
    CandidateKey, CapturedSkill, LoadedSkillRecord, SkillDefinition, SkillId, SkillResult,
    SkillStore,
};

impl SkillStore {
    /// Read every source for an import, even if the last listing is still
    /// cached. Unlike a regular reload, this never migrates legacy workflows.
    pub async fn refresh_listing_without_migration(&self) -> SkillResult<()> {
        let _admission = self.retained_budget.scoped_admission.read().await;
        let _reload = self.reload_lock.lock().await;
        self.load_locked(Some(self)).await.map(|_| ())
    }

    /// A legacy YAML definition without a bundle can acquire one on the
    /// next reload. Reserve its declared ID even if its filename differs.
    pub async fn has_legacy_yaml_workflow(&self, id: &str) -> bool {
        let home = self.skills_dir().parent().unwrap_or_else(|| Path::new(""));
        crate::legacy::diagnose_legacy_yaml_workflows(&home.join("workflows"))
            .await
            .iter()
            .any(|entry| entry.workflow_id.as_deref() == Some(id))
    }
}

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

#[cfg(unix)]
use super::storage::NpmEntry;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum InputKind {
    Skills,
    Plugins,
    Tree,
    #[cfg(unix)]
    Modules,
    #[cfg(unix)]
    Npm(NpmEntry),
    #[cfg(unix)]
    Plugin,
    #[cfg(unix)]
    PluginInput,
}

type Roots = BTreeMap<PathBuf, InputKind>;

pub(super) struct Observation {
    pub inputs: Inputs,
    roots: Roots,
    #[cfg(target_os = "macos")]
    watch: Option<native::Watch>,
}

impl Observation {
    pub fn roots_match(&self, roots: &Roots) -> bool {
        &self.roots == roots
    }
    pub async fn start(roots: Roots) -> Option<Arc<Self>> {
        if !cfg!(unix) {
            return None;
        }
        tokio::task::spawn_blocking(move || {
            let inputs = Inputs::capture(&roots)?;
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
            if Inputs::capture(&roots).as_ref() != Some(&inputs) {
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
            return self.roots.keys().all(|path| self.inputs.path_agrees(path))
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
#[cfg(unix)]
impl InputKind {
    fn enqueue_children(
        self,
        path: &Path,
        pending: &mut Vec<(PathBuf, Self)>,
        observed: usize,
    ) -> Option<()> {
        use std::fs;
        if matches!(self, Self::Plugin | Self::Npm(NpmEntry::Package)) {
            // The package directory observes manifest creation, even when the
            // package is currently an ordinary dependency. Never walk its code.
            if self == Self::Npm(NpmEntry::Package) {
                match fs::symlink_metadata(path.join("plugin.json")) {
                    Ok(meta) if meta.is_file() => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(()),
                    _ => return None,
                }
            }
            for child in ["skills", "workflows", "plugin.json"] {
                pending.push((path.join(child), Self::PluginInput));
            }
            return Some(());
        }
        let mut saw_modules = false;
        for entry in fs::read_dir(path).ok()? {
            if pending.len() + observed >= 2048 {
                return None;
            }
            let entry = entry.ok()?;
            let name = entry.file_name();
            let kind = match self {
                Self::Plugins if name == "node_modules" => {
                    saw_modules = true;
                    Self::Modules
                }
                Self::Plugins | Self::Modules | Self::Npm(NpmEntry::Scope)
                    if !entry.file_type().ok()?.is_dir() =>
                {
                    continue
                }
                Self::Plugins => Self::Plugin,
                Self::Modules => match NpmEntry::classify(&name) {
                    Some(entry) => Self::Npm(entry),
                    None => continue,
                },
                Self::Npm(NpmEntry::Scope) => Self::Npm(NpmEntry::Package),
                // find_skill_files ignores links directly under the discovery
                // root. The parent stamp/watch sees their replacement. Keep
                // links inside bundles on the conservative full-loader path.
                Self::Skills if entry.file_type().ok()?.is_symlink() => continue,
                _ if super::storage::is_skill_transaction(&name) => continue,
                _ => Self::Tree,
            };
            pending.push((entry.path(), kind));
        }
        // Discovery also opens the literal path. A differently spelled alias
        // can be both a direct plugin directory and the npm installation.
        if self == Self::Plugins && !saw_modules {
            match fs::symlink_metadata(path.join("node_modules")) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return None,
            }
        }
        Some(())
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
    pub(super) fn capture(roots: &Roots) -> Option<Self> {
        use std::fs;
        use std::io::ErrorKind;
        use std::os::unix::fs::MetadataExt;
        let mut tree = Self::default();
        let mut remaining = 2 * 1024 * 1024;
        let mut path_bytes = 0usize;
        let now = chrono::Utc::now().timestamp();
        for (root, &kind) in roots {
            let mut pending = vec![(root.clone(), kind)];
            while let Some((path, kind)) = pending.pop() {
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
                            && (path == *root || kind == InputKind::PluginInput) =>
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
                    kind.enqueue_children(&path, &mut pending, tree.0.len())?;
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
    pub(super) fn capture(_: &Roots) -> Option<Self> {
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

    #[tokio::test]
    async fn ignored_sibling_link_reuses_the_catalog_until_replaced_by_a_real_bundle() {
        use std::os::unix::fs::symlink;
        let temp = tempdir().unwrap();
        let root = temp.path().join("skills");
        let external = temp.path().join("library");
        write(&root, "alpha", "existing");
        write(&external, "linked", "outside");
        symlink(external.join("linked"), root.join("linked")).unwrap();
        let store = Arc::new(SkillStore::new(SkillStoreConfig {
            skills_dir: root.clone(),
            ..Default::default()
        }));
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.prepare_current_input_store(None).await.unwrap();
        let observed = || {
            store
                .refresh_cache
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .observed
                .clone()
        };
        let initial = observed();
        store.prepare_current_input_store(None).await.unwrap();
        assert!(Arc::ptr_eq(&initial, &observed()));
        assert!(store.get_skill("linked").await.is_err());

        fs::remove_file(root.join("linked")).unwrap();
        write(&root, "linked", "installed");
        store.prepare_current_input_store(None).await.unwrap();
        assert_eq!(
            store.get_skill("linked").await.unwrap().description,
            "installed"
        );

        // A link inside an ordinary bundle is still an unsupported input.
        symlink(external.join("linked"), root.join("alpha/assets")).unwrap();
        assert!(Inputs::capture(&store.input_roots()).is_none());
    }

    #[tokio::test]
    async fn refresh_tracks_installed_npm_skills_and_manifest_changes() {
        let temp = tempdir().unwrap();
        let root = temp.path().join("skills");
        let modules = temp.path().join("plugins/node_modules");
        let package = modules.join("@scope/example");
        let dependency = modules.join("other");
        write(&package.join("skills"), "scoped-skill", "before");
        write(&dependency.join("skills"), "other-skill", "other");
        fs::write(package.join("plugin.json"), "{}").unwrap();
        // Skip package code and normal dependency contents, even if they
        // include links that would otherwise force a full reload.
        std::os::unix::fs::symlink("nowhere", package.join("unused")).unwrap();
        std::os::unix::fs::symlink("nowhere", dependency.join("skills/unused")).unwrap();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: root,
            ..Default::default()
        });
        #[cfg(not(target_os = "macos"))]
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        store.refresh_current().await.unwrap();
        assert_eq!(
            store.get_skill("scoped-skill").await.unwrap().description,
            "before"
        );
        assert!(store.get_skill("other-skill").await.is_err());
        assert!(store.refresh_cache.lock().unwrap().is_some());
        write(&package.join("skills"), "scoped-skill", "after!");
        store.refresh_current().await.unwrap();
        assert_eq!(
            store.get_skill("scoped-skill").await.unwrap().description,
            "after!"
        );
        fs::remove_file(package.join("plugin.json")).unwrap();
        fs::write(dependency.join("plugin.json"), "{}").unwrap();
        store.refresh_current().await.unwrap();
        assert!(store.get_skill("scoped-skill").await.is_err());
        assert_eq!(
            store.get_skill("other-skill").await.unwrap().description,
            "other"
        );
    }

    #[tokio::test]
    async fn npm_directory_alias_cannot_hide_a_skill_edit() {
        let temp = tempdir().unwrap();
        let plugins = temp.path().join("plugins");
        let package = plugins.join("Node_Modules/example");
        write(&package.join("skills"), "aliased", "before");
        fs::write(package.join("plugin.json"), "{}").unwrap();
        // Discovery opens the literal lowercase path independently of the
        // spelling returned by read_dir on case-insensitive volumes.
        let aliased = plugins.join("node_modules").is_dir();
        let store = SkillStore::new(SkillStoreConfig {
            skills_dir: temp.path().join("skills"),
            ..Default::default()
        });
        store.refresh_current().await.unwrap();
        assert_eq!(store.get_skill("aliased").await.is_ok(), aliased);
        write(&package.join("skills"), "aliased", "after!");
        store.refresh_current().await.unwrap();
        if aliased {
            assert_eq!(
                store.get_skill("aliased").await.unwrap().description,
                "after!"
            );
        } else {
            assert!(store.get_skill("aliased").await.is_err());
        }
    }
}
