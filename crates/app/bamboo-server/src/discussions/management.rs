//! Owner-only metadata and retirement. The active map is the admission point
//! shared by owner posts, guest credentials, tools and the delivery worker.
use super::{
    binding_unavailable, bounded, invalid, store::State, summary_for, BindingSummary, Group, Result,
};
use crate::error::AppError;
use crate::AppState;
use bamboo_domain::{ProjectId, ProjectStatus};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Placement {
    project_id: String,
    section_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    revision: u64,
    operation: Operation,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Rename {
        title: String,
    },
    Move {
        placement: Placement,
        project_revision: u64,
    },
    Archive,
    Restore,
    Delete {
        confirm_title: String,
    },
}

impl Operation {
    fn matches(&self, group: &Group, archived: bool) -> bool {
        match self {
            Self::Rename { title } => !archived && title.trim() == group.name,
            Self::Move { placement, .. } => {
                !archived && group.placement.as_ref() == Some(placement)
            }
            Self::Archive => archived,
            Self::Restore => !archived,
            Self::Delete { .. } => false,
        }
    }
}

impl State {
    fn owner_summary(&self, id: Uuid) -> Result<BindingSummary> {
        let primary = self.bindings.get(&id).ok_or_else(binding_unavailable)?;
        let group = self
            .groups
            .get(&id)
            .or_else(|| self.archived.get(&id))
            .ok_or_else(binding_unavailable)?;
        Ok(summary_for(self, primary, group))
    }

    fn change(&mut self, id: Uuid, change: &Change) -> Result<Option<BindingSummary>> {
        if matches!(change.operation, Operation::Delete { .. }) && self.deleted.contains(&id) {
            return Ok(None);
        }
        let archived = self.archived.contains_key(&id);
        let group = self
            .groups
            .get_mut(&id)
            .or_else(|| self.archived.get_mut(&id))
            .ok_or_else(binding_unavailable)?;
        if group.revision != change.revision {
            // A lost response may be retried, but never reapply an old edit over a newer one.
            if change.revision.checked_add(1) == Some(group.revision)
                && change.operation.matches(group, archived)
            {
                return self.owner_summary(id).map(Some);
            }
            return Err(AppError::DiscussionChanged);
        }
        group.revision = group
            .revision
            .checked_add(1)
            .ok_or(AppError::DiscussionChanged)?;
        match &change.operation {
            Operation::Rename { title } if !archived => {
                let title = title.trim();
                bounded(
                    title,
                    160,
                    "Enter a discussion name of up to 160 UTF-8 bytes",
                )?;
                group.name = title.to_owned();
                for binding in self.group_bindings_mut(id) {
                    binding.title = Some(title.to_owned());
                }
            }
            Operation::Move { placement, .. } if !archived => {
                group.placement = Some(placement.clone());
            }
            Operation::Archive if !archived => {
                let mut group = self.groups.remove(&id).ok_or_else(binding_unavailable)?;
                group.guests.cancel_invitations();
                // Already admitted private Inbox work can finish. Do not replay
                // pending starts or old undelivered mentions on restoration.
                for binding in self.group_bindings_mut(id) {
                    binding.delivery_cursor = group.messages.len() as u64;
                    binding.participation_start = None;
                }
                self.archived.insert(id, group);
            }
            Operation::Restore if archived => {
                let group = self.archived.remove(&id).ok_or_else(binding_unavailable)?;
                self.groups.insert(id, group);
            }
            Operation::Delete { confirm_title } if *confirm_title == group.name => {
                self.archived.remove(&id);
                self.groups.remove(&id);
                self.bindings.remove(&id);
                self.local_members.remove(&id);
                // Creation uses operation_id as group ID. Retain only that ID
                // so replaying the original request cannot recreate the group.
                self.deleted.insert(id);
                return Ok(None);
            }
            _ => return Err(AppError::DiscussionChanged),
        }
        self.owner_summary(id).map(Some)
    }
}

pub(super) async fn change(
    app: &AppState,
    id: Uuid,
    change: Change,
) -> Result<Option<BindingSummary>> {
    let service = &app.discussions;
    let _membership = service.membership.lock().await;
    if let Operation::Move { placement, .. } = &change.operation {
        let primary = service.binding(id).await?;
        let root = service.root(&primary.session_id).await?;
        if root.created_at != primary.session_birth
            || root.project_id_meta().as_deref() != Some(&placement.project_id)
        {
            return Err(invalid(
                "Select a Section in the founding Session's Project",
            ));
        }
    }
    let projects = app.project_store.clone();
    service
        .store
        .update(move |state| {
            if let Operation::Move {
                placement,
                project_revision,
            } = &change.operation
            {
                let project_id = ProjectId::parse(&placement.project_id)
                    .map_err(|_| invalid("Invalid Project"))?;
                let project = projects
                    .get(&project_id)
                    .map_err(|_| AppError::DiscussionChanged)?;
                if project.status != ProjectStatus::Active
                    || project.revision != *project_revision
                    || placement.section_id.as_ref().is_some_and(|section| {
                        !project.sidebar.as_ref().is_some_and(|sidebar| {
                            sidebar.sections.iter().any(|s| s.id == *section)
                        })
                    })
                {
                    return Err(AppError::DiscussionChanged);
                }
            }
            state.change(id, &change)
        })
        .await
}

pub(super) async fn archives(app: &AppState) -> Result<Vec<BindingSummary>> {
    app.discussions
        .store
        .read(|state| {
            state
                .archived
                .keys()
                .map(|&id| state.owner_summary(id))
                .collect()
        })
        .await
}
