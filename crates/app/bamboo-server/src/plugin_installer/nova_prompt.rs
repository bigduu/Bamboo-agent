//! Upgrade only a byte-for-byte reviewed Nova preset. Keep the pre-swap
//! defaults in memory, since the live plugin directory changes during install.
use super::{PluginError, PluginResult, ServerPluginInstaller};
use bamboo_plugin::PluginPromptPreset;
use serde_json::Value;
use std::path::{Path, PathBuf};

pub(super) struct PromptChange {
    path: PathBuf,
    before: Vec<u8>,
    after: Vec<u8>,
}

fn changed() -> PluginError {
    PluginError::Registration("Nova desktop prompt differs from the reviewed default".into())
}

// load_store normalizes whitespace and drops duplicates for the UI. Both
// changes would hide edits here. Preserve unrelated rows, ordering and fields.
fn reviewed_row<'a>(store: &'a mut Value, old: &PluginPromptPreset) -> Option<&'a mut Value> {
    let mut matches = store
        .get_mut("prompts")?
        .as_array_mut()?
        .iter_mut()
        .filter(|p| p["id"] == old.id);
    let row = matches.next()?;
    if matches.next().is_some() || old.id != "nova_desktop" {
        return None;
    }
    let mut expected = serde_json::to_value(old).ok()?;
    if old.description.is_none() && row.get("description") == Some(&Value::Null) {
        expected["description"] = Value::Null;
    }
    (*row == expected).then_some(row)
}

impl ServerPluginInstaller {
    pub(crate) fn bind_nova_defaults(&mut self, defaults: Vec<PluginPromptPreset>) {
        self.nova_defaults = defaults;
    }

    pub(crate) async fn nova_defaults_match(
        &self,
        defaults: &[PluginPromptPreset],
    ) -> PluginResult<bool> {
        let [old] = defaults else {
            return Ok(defaults.is_empty());
        };
        let bytes = tokio::fs::read(self.prompt_presets_path()).await?;
        let mut store = serde_json::from_slice(&bytes)?;
        Ok(reviewed_row(&mut store, old).is_some())
    }

    pub(super) async fn prepare_nova_prompt(
        &self,
        incoming: &[PluginPromptPreset],
    ) -> PluginResult<Option<PromptChange>> {
        let (old, new) = match (self.nova_defaults.as_slice(), incoming) {
            ([], []) => return Ok(None),
            ([old], [new]) if old.id == new.id => (old, new),
            _ => return Err(changed()),
        };
        let path = self.prompt_presets_path();
        let before = tokio::fs::read(&path).await?;
        let mut store = serde_json::from_slice(&before)?;
        let row = reviewed_row(&mut store, old).ok_or_else(changed)?;
        if old.name == new.name && old.description == new.description && old.content == new.content
        {
            return Ok(None);
        }
        *row = serde_json::to_value(new)?;
        let after = serde_json::to_vec_pretty(&store)?;
        Ok(Some(PromptChange {
            path,
            before,
            after,
        }))
    }
}

impl PromptChange {
    pub(super) async fn apply(&self) -> PluginResult<()> {
        replace(&self.path, &self.before, &self.after).await
    }

    pub(super) async fn revert(&self) -> PluginResult<()> {
        replace(&self.path, &self.after, &self.before).await
    }
}

// Plugin and HTTP writers share the operation lock. Recheck for external
// edits immediately before atomic replacement, also when rolling back.
async fn replace(path: &Path, expected: &[u8], next: &[u8]) -> PluginResult<()> {
    let tmp = tempfile::NamedTempFile::new_in(path.parent().ok_or_else(changed)?)?;
    tokio::fs::write(tmp.path(), next).await?;
    let metadata = tokio::fs::symlink_metadata(path).await?;
    if !metadata.is_file() || tokio::fs::read(path).await? != expected {
        return Err(changed());
    }
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}
