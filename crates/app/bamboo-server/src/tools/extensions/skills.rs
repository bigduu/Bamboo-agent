use super::*;
use bamboo_skills::store::storage::{validate_staged_instruction, SKILL_TRANSACTION_PREFIX};
use std::{fs, io::Write, path::Path};

use crate::plugin_source::{rename_noreplace, BundleSnapshot};

pub(super) struct ManageSkills {
    pub manager: Arc<SkillManager>,
    pub editor: Arc<OnceLock<McpEditor>>,
    pub writes: tokio::sync::Mutex<()>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Resource {
    path: String,
    content: String,
}

fn valid_path(path: &str) -> bool {
    path.len() <= 240
        && path.split('/').all(|part| {
            !part.is_empty()
                && !part.starts_with('.')
                && !part.ends_with('.')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        })
}

pub(crate) const MAX_BUNDLE_BYTES: usize = 512 * 1024;

fn io_error(_: std::io::Error) -> ToolError {
    failed("Skill publication failed. Check the global Skill directory and status before retrying")
}

pub(crate) struct StagedInstruction(tempfile::TempDir);

impl StagedInstruction {
    pub(crate) fn single(root: &Path, id: &str, markdown: String) -> Result<Self, ToolError> {
        Self::prepare(root, id, markdown, Vec::new())
    }

    fn prepare(
        root: &Path,
        id: &str,
        markdown: String,
        resources: Vec<Resource>,
    ) -> Result<Self, ToolError> {
        if !fs::symlink_metadata(root).map_err(io_error)?.is_dir() {
            return Err(failed("Expected an ordinary global Skill directory"));
        }
        if resources.len() > 64
            || resources
                .iter()
                .fold(markdown.len(), |n, r| n.saturating_add(r.content.len()))
                > MAX_BUNDLE_BYTES
        {
            return Err(invalid("Maximum bundle size is 512 KiB and 64 resources"));
        }
        let stage = tempfile::Builder::new()
            .prefix(SKILL_TRANSACTION_PREFIX)
            .tempdir_in(root)
            .map_err(io_error)?;
        for resource in std::iter::once(Resource {
            path: "SKILL.md".into(),
            content: markdown,
        })
        .chain(resources)
        {
            if !valid_path(&resource.path) {
                return Err(invalid("Use plain relative resource paths"));
            }
            let path = stage.path().join(resource.path);
            fs::create_dir_all(path.parent().unwrap()).map_err(io_error)?;
            let mut file = fs::File::create_new(path).map_err(io_error)?;
            file.write_all(resource.content.as_bytes())
                .map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
        }
        validate_staged_instruction(stage.path(), id)
            .map_err(|_| invalid("Invalid instruction bundle. Check SKILL.md and host metadata"))?;
        Ok(Self(stage))
    }

    pub(crate) fn snapshot(&self) -> std::io::Result<BundleSnapshot> {
        BundleSnapshot::capture(self.0.path())
    }

    pub(crate) fn publish(self, destination: &Path) -> std::io::Result<()> {
        rename_noreplace(self.0.path(), destination)?;
        let _ = self.0.keep();
        Ok(())
    }
}

fn publish(
    root: &Path,
    id: &str,
    action: &str,
    markdown: Option<String>,
    resources: Vec<Resource>,
) -> Result<Option<String>, ToolError> {
    let destination = root.join(id);
    let stage = match markdown {
        Some(markdown) => Some(StagedInstruction::prepare(root, id, markdown, resources)?),
        None => {
            if !fs::symlink_metadata(root).map_err(io_error)?.is_dir() {
                return Err(failed("Expected an ordinary global Skill directory"));
            }
            None
        }
    };

    // Never delete user bundles. Retain the old directory outside the valid
    // Skill id namespace and restore on failure without clobbering a new owner.
    let backup = if action != "install" {
        if !fs::symlink_metadata(&destination)
            .map_err(io_error)?
            .is_dir()
            || !fs::symlink_metadata(destination.join("SKILL.md"))
                .map_err(io_error)?
                .is_file()
        {
            return Err(invalid(
                "Only ordinary user-owned Skill bundles can be changed",
            ));
        }
        let name = format!(
            "{SKILL_TRANSACTION_PREFIX}previous-{id}-{}",
            uuid::Uuid::new_v4()
        );
        rename_noreplace(&destination, &root.join(&name)).map_err(io_error)?;
        Some(name)
    } else {
        None
    };
    if let Some(stage) = stage {
        if let Err(error) = stage.publish(&destination) {
            if let Some(name) = &backup {
                rename_noreplace(&root.join(name), &destination).map_err(|_| {
                    failed(&format!(
                        "Concurrent change. Previous bundle retained in {name}"
                    ))
                })?;
            }
            return Err(io_error(error));
        }
    }
    Ok(backup)
}

#[async_trait]
impl Tool for ManageSkills {
    fn name(&self) -> &str {
        "manage_skills"
    }
    fn description(&self) -> &str {
        "Search (list with query), install, update, remove or verify (status) global instruction Skills on this Bamboo Host on explicit user request. Supply reviewed SKILL.md text and optional text resources. Updates replace the entire bundle. For 安装技能, GitHub or local sources see bamboo-manual references/extensions.md."
    }
    fn parameters_schema(&self) -> Value {
        json!({"type":"object","additionalProperties":false,"required":["action"],"properties":{
            "action":{"type":"string","enum":["list","status","install","update","remove"]},
            "query":{"type":"string","description":"Filter list by id, name or description"},
            "id":{"type":"string","description":"Required except for list. Lowercase kebab-case."},
            "markdown":{"type":"string","description":"Full SKILL.md with YAML name and description, required for install/update"},
            "resources":{"type":"array","maxItems":64,"items":{"type":"object","additionalProperties":false,
                "required":["path","content"],"properties":{"path":{"type":"string"},"content":{"type":"string"}}}}
        }})
    }
    fn classify(&self, args: &Value) -> ToolClass {
        classify(args)
    }
    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let (action, id) = check_request(&args, &ctx)?;
        let editor = self.editor.get().ok_or_else(|| failed("Host not ready"))?;
        let store = self.manager.store();
        let _guard = self.writes.lock().await;
        let _policy = match action {
            "list" | "status" => None,
            _ => Some(editor.config_io_lock.lock().await),
        };
        match action {
            "list" | "status" => store.refresh_current().await,
            _ => store.reload().await,
        }
        .map_err(|_| failed("Skill discovery failed"))?;
        let disabled = editor.config.read().await.disabled_skill_ids();
        let fields = args.as_object().ok_or_else(|| invalid("Expected object"))?;
        if action == "list" {
            if fields
                .keys()
                .any(|k| !matches!(k.as_str(), "action" | "query"))
            {
                return Err(invalid("list only takes query"));
            }
            let query = args["query"].as_str().unwrap_or_default().to_lowercase();
            let skills: Vec<_> = store
                .list_skills(None, false)
                .await
                .into_iter()
                .filter(|s| {
                    [&s.id, &s.name, &s.description]
                        .iter()
                        .any(|field| field.to_lowercase().contains(&query))
                })
                .map(|s| json!({"id":s.id,"disabled":disabled.contains(&s.id)}))
                .collect();
            return Ok(completed(json!({"skills":skills})));
        }
        if !id.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        }) {
            return Err(invalid("Expected a lowercase kebab-case Skill id"));
        }
        let writing = matches!(action, "install" | "update");
        if fields.keys().any(|key| {
            !(matches!(key.as_str(), "action" | "id")
                || writing && matches!(key.as_str(), "markdown" | "resources"))
        }) {
            return Err(invalid("Unexpected Skill fields"));
        }
        let root = store.skills_dir().clone();
        let destination = root.join(id);
        let mut backup = None;
        if action != "status" {
            let current = store.get_skill_root(id).await.ok();
            match action {
                "install" if current.is_none() => {}
                "update" | "remove" if current.as_ref()==Some(&destination) => {}
                _ => return Err(invalid("Check action and id. Only existing global user bundles may be updated or removed; install never overwrites")),
            }
            let markdown = if writing {
                Some(
                    args["markdown"]
                        .as_str()
                        .ok_or_else(|| invalid("Missing markdown"))?
                        .to_owned(),
                )
            } else {
                None
            };
            let resources = match args.get("resources") {
                Some(value) => serde_json::from_value(value.clone())
                    .map_err(|_| invalid("Invalid resource list"))?,
                None => vec![],
            };
            let action = action.to_owned();
            let key = id.to_owned();
            backup = tokio::task::spawn_blocking(move || {
                publish(&root, &key, &action, markdown, resources)
            })
            .await
            .map_err(|_| failed("Skill writer interrupted. Check status before retrying"))??;
            store.reload().await.map_err(|_| {
                failed("Disk changed but reload failed. Check status before retrying")
            })?;
        }
        let selected = store.get_skill_root(id).await.ok();
        let global = selected.as_ref() == Some(&destination);
        // A failed refresh can retain the previous root for the same id.
        let valid = store
            .skill_catalog_snapshot()
            .await
            .entries
            .iter()
            .any(|entry| {
                entry.id == id
                    && entry.winner
                    && entry.status == bamboo_skills::WorkflowStatus::Valid
                    && entry.kind == bamboo_skills::WorkflowKind::Instruction
            });
        if (writing && !(global && valid)) || (action == "remove" && global) {
            return Err(failed(
                "Disk changed but catalog verification failed. Check status before retrying",
            ));
        }
        Ok(completed(
            json!({"id":id,"discovered":selected.is_some(),"global_user_bundle":global,"valid":valid,"disabled":disabled.contains(id),"previous_bundle":backup}),
        ))
    }
}
