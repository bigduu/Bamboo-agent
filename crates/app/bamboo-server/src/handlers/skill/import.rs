use actix_web::{http::header, web, HttpRequest, HttpResponse};
use bamboo_agent_core::tools::ToolError;
use bamboo_config::{ConfigStoreError, SectionId, SectionStatus, ToolsSkillsSection};
use bamboo_skills::{
    clone_publication::clone_marker_name, store::parser::parse_instruction_import,
    store::storage::SKILL_TRANSACTION_PREFIX, SkillDefinition, SkillStore, WorkflowKind,
    WorkflowStatus,
};
use serde::Deserialize;
use serde_json::json;
use std::{io::ErrorKind, path::Path};
use tokio::sync::OwnedMutexGuard;

use crate::{
    app_state::{AppState, ConfigSectionMutationError},
    error::error_value,
    handlers::agent::actor_snapshot::host_owner_authorized,
    tools::extensions::skills::{StagedInstruction, MAX_BUNDLE_BYTES},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Preview {
    id: String,
    markdown: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Install {
    id: String,
    markdown: String,
    #[serde(default)]
    enabled: bool,
}

enum Failure {
    Unauthorized,
    Invalid,
    Occupied,
    PolicyChanged,
    Unavailable,
}

fn response(result: Result<SkillDefinition, Failure>) -> HttpResponse {
    let (mut builder, reason) = match result {
        Ok(skill) => {
            return HttpResponse::Ok()
                .insert_header((header::CACHE_CONTROL, "private, no-store"))
                .json(json!({"skill":skill}))
        }
        Err(Failure::Unauthorized) => {
            (HttpResponse::Unauthorized(), "host_authentication_required")
        }
        Err(Failure::Invalid) => (HttpResponse::BadRequest(), "invalid_skill_import"),
        Err(Failure::Occupied) => (HttpResponse::Conflict(), "skill_import_conflict"),
        Err(Failure::PolicyChanged) => (HttpResponse::PreconditionFailed(), "skill_policy_changed"),
        Err(Failure::Unavailable) => (
            HttpResponse::ServiceUnavailable(),
            "skill_import_unavailable",
        ),
    };
    builder.json(json!({"error":error_value(reason)}))
}

async fn validate(
    store: &SkillStore,
    id: &str,
    markdown: &str,
) -> Result<SkillDefinition, Failure> {
    if id.len() > 128 || markdown.len() > MAX_BUNDLE_BYTES {
        return Err(Failure::Invalid);
    }
    let skill = parse_instruction_import(id, markdown).map_err(|_| Failure::Invalid)?;
    store
        .refresh_listing_without_migration()
        .await
        .map_err(|_| Failure::Unavailable)?;
    let (skills, workflows) = store.command_catalog_snapshots().await;
    if skills
        .entries
        .iter()
        .chain(&workflows.entries)
        .any(|entry| entry.id == id)
        || store.has_legacy_yaml_workflow(id).await
    {
        return Err(Failure::Occupied);
    }
    for path in [
        store.skills_dir().join(id),
        store.skills_dir().join(clone_marker_name(id)),
    ] {
        match tokio::fs::symlink_metadata(path).await {
            Ok(_) => return Err(Failure::Occupied),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err(Failure::Unavailable),
        }
    }
    Ok(skill)
}

pub(super) async fn preview(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: Result<web::Json<Preview>, actix_web::Error>,
) -> HttpResponse {
    if !host_owner_authorized(&state, &req).await {
        return response(Err(Failure::Unauthorized));
    }
    let Ok(body) = body else {
        return response(Err(Failure::Invalid));
    };
    response(validate(state.skill_manager.store(), &body.id, &body.markdown).await)
}

pub(super) async fn install(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: Result<web::Json<Install>, actix_web::Error>,
) -> HttpResponse {
    let io = state.config_io_lock.clone().lock_owned().await;
    if !host_owner_authorized(&state, &req).await {
        return response(Err(Failure::Unauthorized));
    }
    let Ok(body) = body else {
        return response(Err(Failure::Invalid));
    };
    response(
        tokio::spawn(install_transaction(state, body.into_inner(), io))
            .await
            .unwrap_or(Err(Failure::Unavailable)),
    )
}

async fn install_transaction(
    state: web::Data<AppState>,
    input: Install,
    io: OwnedMutexGuard<()>,
) -> Result<SkillDefinition, Failure> {
    let store = state.skill_manager.store();
    let Install {
        id,
        markdown,
        enabled,
    } = input;
    let expected = validate(store, &id, &markdown).await?;
    let root = store.skills_dir().clone();
    let destination = root.join(&id);
    let key = id.clone();
    let stage =
        tokio::task::spawn_blocking(move || StagedInstruction::single(&root, &key, markdown))
            .await
            .map_err(|_| Failure::Unavailable)?
            .map_err(|error| match error {
                ToolError::InvalidArguments(_) => Failure::Invalid,
                _ => Failure::Unavailable,
            })?;

    let snapshot = stage.snapshot().map_err(|_| Failure::Unavailable)?;
    let section = SectionId::ToolsSkills;
    let before = state
        .refresh_for_edit_locked(section, &io)
        .await
        .map_err(|_| Failure::Unavailable)?;
    if before.status != SectionStatus::Healthy {
        return Err(Failure::Unavailable);
    }
    let mut settings: ToolsSkillsSection =
        serde_json::from_value(before.data.clone()).map_err(|_| Failure::Unavailable)?;
    let disabled = &mut settings.skills.disabled;
    let was_disabled = disabled.iter().any(|entry| entry.trim() == id);
    if was_disabled != state.config.read().await.disabled_skill_ids().contains(&id) {
        return Err(Failure::PolicyChanged);
    }
    let should_disable = !enabled;
    let committed = if was_disabled != should_disable {
        if enabled {
            disabled.retain(|entry| entry.trim() != id);
        } else {
            disabled.push(id.clone());
        }
        let candidate = serde_json::to_value(settings).map_err(|_| Failure::Unavailable)?;
        Some(
            state
                .put_ordinary_section_locked(section, before.revision, candidate, &io)
                .await
                .map_err(|error| match error {
                    ConfigSectionMutationError::Store(ConfigStoreError::Conflict { .. }) => {
                        Failure::PolicyChanged
                    }
                    _ => Failure::Unavailable,
                })?,
        )
    } else {
        None
    };

    let failure = match stage.publish(&destination) {
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Failure::Occupied,
        Err(_) => Failure::Unavailable,
        Ok(()) => {
            if let Ok(actual) = verify_install(store, &destination, &expected).await {
                return Ok(actual);
            }
            snapshot.retain_if_current(
                &destination,
                SKILL_TRANSACTION_PREFIX.trim_start_matches('.'),
                "Skill catalog verification failed",
            );
            store
                .refresh_listing_without_migration()
                .await
                .map_err(|_| Failure::Unavailable)?;
            if store.get_skill_root(&id).await.ok().as_ref() == Some(&destination) {
                return Err(Failure::Unavailable);
            }
            Failure::Unavailable
        }
    };
    if let Some(committed) = committed {
        state
            .put_ordinary_section_locked(section, committed.revision, before.data, &io)
            .await
            .map_err(|_| Failure::Unavailable)?;
    }
    Err(failure)
}

async fn verify_install(
    store: &SkillStore,
    destination: &Path,
    expected: &SkillDefinition,
) -> Result<SkillDefinition, Failure> {
    let id = &expected.id;
    store
        .refresh_listing_without_migration()
        .await
        .map_err(|_| Failure::Unavailable)?;
    let valid = store
        .skill_catalog_snapshot()
        .await
        .entries
        .iter()
        .any(|entry| {
            &entry.id == id
                && entry.winner
                && entry.shadowed_candidates.is_empty()
                && entry.status == WorkflowStatus::Valid
                && entry.kind == WorkflowKind::Instruction
        });
    let (actual, root) = store
        .get_skill_with_root_for_mode(id, None)
        .await
        .map_err(|_| Failure::Unavailable)?;
    if !valid || &actual != expected || root != destination {
        return Err(Failure::Unavailable);
    }
    Ok(actual)
}
