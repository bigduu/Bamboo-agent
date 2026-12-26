//! Coalesced Project shared-resource invalidation watcher.

use std::collections::BTreeSet;
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::Duration;

use bamboo_agent_core::AgentEvent;
use bamboo_domain::ProjectId;
use bamboo_engine::events::AccountEventSink;
use bamboo_projects::{ProjectStore, ProjectStoreError};
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;

#[cfg(any(target_os = "macos", all(test, unix)))]
mod macos;

#[cfg(target_os = "macos")]
type PlatformWatcher = macos::Registration;
#[cfg(not(target_os = "macos"))]
type PlatformWatcher = RecommendedWatcher;

type Events = mpsc::UnboundedSender<notify::Result<notify::Event>>;

pub struct ProjectResourceWatcher<W = PlatformWatcher> {
    _watcher: W,
    #[cfg(test)]
    delivered: tokio::sync::broadcast::Sender<notify::Event>,
    task: tokio::task::JoinHandle<()>,
}

impl ProjectResourceWatcher {
    pub fn start(
        store: Arc<ProjectStore>,
        account_sink: Arc<AccountEventSink>,
        debounce: Duration,
    ) -> Result<Self, String> {
        #[cfg(target_os = "macos")]
        return Self::with_source(store, account_sink, debounce, |root, events| {
            macos::Registration::start(root, events, |dir, tx| {
                register::<RecommendedWatcher>(dir, tx, notify::Config::default())
            })
        });
        #[cfg(not(target_os = "macos"))]
        Self::with_source(store, account_sink, debounce, |root, events| {
            register::<RecommendedWatcher>(root, forward(events), notify::Config::default())
        })
    }
}

#[cfg(any(test, not(target_os = "macos")))]
fn forward(tx: Events) -> impl notify::EventHandler {
    move |event| {
        let _ = tx.send(event);
    }
}

fn register<W: Watcher>(
    root: &Path,
    handler: impl notify::EventHandler,
    config: notify::Config,
) -> Result<W, String> {
    let mut watcher = W::new(handler, config).map_err(|error| error.to_string())?;
    watcher
        .watch(root, RecursiveMode::Recursive)
        .map_err(|error| error.to_string())?;
    Ok(watcher)
}

impl<W> ProjectResourceWatcher<W> {
    fn with_source(
        store: Arc<ProjectStore>,
        account_sink: Arc<AccountEventSink>,
        debounce: Duration,
        subscribe: impl FnOnce(&Path, Events) -> Result<W, String>,
    ) -> Result<Self, String> {
        let projects_dir = store.paths().projects_dir();
        std::fs::create_dir_all(&projects_dir).map_err(|error| error.to_string())?;
        let (tx, mut rx) = mpsc::unbounded_channel::<notify::Result<notify::Event>>();
        #[cfg(test)]
        let delivered = tokio::sync::broadcast::Sender::new(64);
        #[cfg(test)]
        let observed = delivered.clone();
        let watcher = subscribe(&projects_dir, tx)?;

        let task = tokio::spawn(async move {
            let collect = |event: notify::Result<notify::Event>,
                           projects: &mut BTreeSet<ProjectId>| {
                #[cfg(test)]
                if let Ok(event) = &event {
                    // Reading the manifest before CAS can emit ACCESS_OPEN on Linux.
                    if !event.kind.is_access() && observed.receiver_count() > 0 {
                        let _ = observed.send(event.clone());
                    }
                }
                collect_projects(&projects_dir, event, projects);
            };
            while let Some(first) = rx.recv().await {
                let mut projects = BTreeSet::new();
                collect(first, &mut projects);
                let delay = tokio::time::sleep(debounce);
                tokio::pin!(delay);
                loop {
                    tokio::select! {
                        _ = &mut delay => break,
                        next = rx.recv() => match next {
                            Some(event) => collect(event, &mut projects),
                            None => return,
                        }
                    }
                }
                for project_id in projects {
                    bump_with_retry(&store, &account_sink, &project_id);
                }
            }
        });
        Ok(Self {
            _watcher: watcher,
            #[cfg(test)]
            delivered,
            task,
        })
    }
}

impl<W> Drop for ProjectResourceWatcher<W> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn collect_projects(
    projects_dir: &Path,
    event: notify::Result<notify::Event>,
    projects: &mut BTreeSet<ProjectId>,
) {
    let Ok(event) = event else {
        tracing::warn!("Project resource watcher received an OS watch error");
        return;
    };
    for path in event.paths {
        if let Some(project_id) = project_for_resource_path(projects_dir, &path) {
            projects.insert(project_id);
        }
    }
}

fn project_for_resource_path(projects_dir: &Path, path: &Path) -> Option<ProjectId> {
    let relative = path.strip_prefix(projects_dir).ok()?;
    let mut components = relative.components();
    let Component::Normal(project_component) = components.next()? else {
        return None;
    };
    let project_id = project_component.to_str()?.parse::<ProjectId>().ok()?;
    let Component::Normal(resource_component) = components.next()? else {
        return None;
    };
    let resource = resource_component.to_str()?;

    // Watch only shared resource namespaces. Manifest/index/state/locks and
    // atomic temporary files are excluded, preventing our own CAS writes from
    // feeding back into another bump.
    let watched = resource == "settings.json"
        || resource == "skills"
        || resource.starts_with("skills-")
        || matches!(resource, "commands" | "memory" | "artifacts");
    if !watched
        || path.components().any(|component| {
            let value = component.as_os_str().to_string_lossy();
            value == "state"
                || value.ends_with(".lock")
                || value.ends_with(".tmp")
                || value.starts_with(".tmp-")
        })
    {
        return None;
    }
    Some(project_id)
}

fn bump_with_retry(store: &ProjectStore, account_sink: &AccountEventSink, project_id: &ProjectId) {
    for _ in 0..8 {
        let current = match store.get(project_id) {
            Ok(project) => project,
            Err(ProjectStoreError::NotFound(_)) => return,
            Err(error) => {
                tracing::warn!(%project_id, %error, "Project resource watcher read failed");
                return;
            }
        };
        match store.bump_resource_revision(project_id, current.revision) {
            Ok(updated) => {
                account_sink.record(
                    None,
                    &AgentEvent::ProjectUpdated {
                        project_id: updated.id.to_string(),
                        revision: updated.revision,
                    },
                );
                return;
            }
            Err(ProjectStoreError::Conflict { .. }) => continue,
            Err(error) => {
                tracing::warn!(%project_id, %error, "Project resource revision bump failed");
                return;
            }
        }
    }
    tracing::warn!(%project_id, "Project resource revision bump exhausted CAS retries");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifier_accepts_resources_and_rejects_self_writes() {
        let root = std::path::PathBuf::from("/data/projects");
        assert_eq!(
            project_for_resource_path(&root, Path::new("/data/projects/project-1/commands/a.md"))
                .map(|id| id.to_string()),
            Some("project-1".to_string())
        );
        assert!(project_for_resource_path(
            &root,
            Path::new("/data/projects/project-1/project.json")
        )
        .is_none());
        assert!(project_for_resource_path(
            &root,
            Path::new("/data/projects/project-1/state/migration.json")
        )
        .is_none());
        assert!(
            project_for_resource_path(&root, Path::new("/data/projects/.registry.lock")).is_none()
        );
    }

    // FSEvents delivery can stall for minutes even in an isolated notify
    // program. On macOS, drive real filesystem scans at the fixture boundaries.
    // Everywhere else exercise the native watcher directly.
    #[cfg(target_os = "macos")]
    type FixtureWatcher = ProjectResourceWatcher<notify::PollWatcher>;
    #[cfg(not(target_os = "macos"))]
    type FixtureWatcher = ProjectResourceWatcher;

    fn start_fixture(
        store: Arc<ProjectStore>,
        sink: Arc<AccountEventSink>,
        debounce: Duration,
    ) -> FixtureWatcher {
        let config = notify::Config::default();
        #[cfg(target_os = "macos")]
        let config = config.with_manual_polling().with_compare_contents(true);
        FixtureWatcher::with_source(store, sink, debounce, |dir, events| {
            register(dir, forward(events), config)
        })
        .unwrap()
    }

    async fn wait_for_delivery(
        _watcher: &FixtureWatcher,
        delivered: &mut tokio::sync::broadcast::Receiver<notify::Event>,
        path: &Path,
    ) {
        #[cfg(target_os = "macos")]
        _watcher._watcher.poll().expect("request filesystem scan");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let event = delivered.recv().await.expect("watcher closed or lagged");
                if event.paths.iter().any(|observed| observed == path) {
                    break;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no filesystem notification for {}", path.display()));
    }

    #[tokio::test]
    async fn external_change_bumps_once_without_self_write_loop() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store.create("Project", None).unwrap();
        let commands = store.paths().project_home(&project.id).join("commands");
        std::fs::create_dir_all(&commands).unwrap();
        let sink = AccountEventSink::new(dir.path().join("events")).unwrap();
        let mut updates = sink.subscribe();
        let watcher = start_fixture(store.clone(), sink, Duration::from_millis(40));
        let mut delivered = watcher.delivered.subscribe();

        let staged = dir.path().join("review.md");
        let target = commands.join("review.md");
        std::fs::write(&staged, "one").unwrap();
        std::fs::rename(staged, &target).unwrap();
        wait_for_delivery(&watcher, &mut delivered, &target).await;
        let update = tokio::time::timeout(Duration::from_millis(800), updates.recv())
            .await
            .expect("external resource notification should publish a revision")
            .expect("project update stream closed or lagged");
        let bumped = store.get(&project.id).unwrap();
        assert_eq!(bumped.resource_revision, project.resource_revision + 1);
        assert_eq!(bumped.revision, project.revision + 1);
        assert!(
            matches!(&update.event, AgentEvent::ProjectUpdated { project_id, revision }
            if project_id == project.id.as_str() && *revision == bumped.revision)
        );

        // Check for feedback after the watcher's own manifest write arrives.
        wait_for_delivery(
            &watcher,
            &mut delivered,
            &store.paths().manifest_path(&project.id),
        )
        .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(180), updates.recv())
                .await
                .is_err()
        );
        let stable = store.get(&project.id).unwrap();
        assert_eq!(stable.resource_revision, bumped.resource_revision);
        assert_eq!(stable.revision, bumped.revision);
    }

    #[tokio::test]
    async fn separated_concurrent_change_batches_are_not_lost() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store.create("Project", None).unwrap();
        let commands = store.paths().project_home(&project.id).join("commands");
        std::fs::create_dir_all(&commands).unwrap();
        let sink = AccountEventSink::new(dir.path().join("events")).unwrap();
        let mut updates = sink.subscribe();
        let watcher = start_fixture(store.clone(), sink, Duration::from_millis(30));
        let mut delivered = watcher.delivered.subscribe();

        // The debounce starts on receipt. Wait for publication before writing
        // again so a delayed watcher cannot coalesce both files into one batch.
        for (step, name) in [(1, "one.md"), (2, "two.md")] {
            // A direct create/write/close can span several OS notifications.
            // Stage outside the watched tree and publish with one rename.
            let staged = dir.path().join(name);
            std::fs::write(&staged, name).unwrap();
            let target = commands.join(name);
            std::fs::rename(staged, &target).unwrap();
            wait_for_delivery(&watcher, &mut delivered, &target).await;
            let update = tokio::time::timeout(Duration::from_secs(1), updates.recv())
                .await
                .unwrap_or_else(|_| panic!("no revision published for {name}"))
                .expect("project update stream closed or lagged");
            let AgentEvent::ProjectUpdated {
                project_id,
                revision,
            } = &update.event
            else {
                panic!("expected a Project update for {name}");
            };
            assert_eq!(project_id, project.id.as_str());
            assert_eq!(*revision, project.revision + step);
            let current = store.get(&project.id).unwrap();
            assert_eq!(current.revision, *revision);
            assert_eq!(current.resource_revision, project.resource_revision + step);
        }
    }
}
