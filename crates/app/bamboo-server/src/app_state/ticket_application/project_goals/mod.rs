//! One durable objective per Project. Only the owner can authorize checks.
//! A standalone server can recover observation, never dispatch authority.
mod access;
mod bridge;
mod check;
mod commands;
mod evidence;
mod model;
mod monitoring;
mod plan;
mod policy;
mod portfolio;
mod runtime;
mod store;
#[cfg(test)]
mod tests;
mod views;

pub(crate) use commands::{Edit, ReportEdit};
pub(super) use portfolio::Objective;
pub(super) use store::Service;

use super::{project_manager, project_scan::ProjectActivity, TicketApplication};
use crate::app_state::proactive::{self, Error};
use bamboo_domain::{ProjectId, ProjectManifest, Session, SessionConversationFence};
use chrono::{DateTime, Duration, Utc};
use portfolio::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn digest(data: impl Serialize) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(&data).expect("JSON-safe goal keys"),
    ))
}

fn scope(project: &ProjectManifest) -> String {
    digest((&project.id, project.created_at, &project.project_path))
}

#[derive(Clone)]
pub(super) struct DispatchFence {
    identity: Identity,
    expires: DateTime<Utc>,
    stop: CancellationToken,
}

impl DispatchFence {
    pub(super) fn valid(&self) -> bool {
        !self.stop.is_cancelled() && self.expires > Utc::now()
    }

    pub(super) async fn verify(
        &self,
        app: &TicketApplication,
        project: &ProjectManifest,
    ) -> bamboo_tickets::Result<()> {
        if !self.valid()
            || app
                .goal_manager(project, &self.identity, Mode::Manage, false)
                .await
                .is_err()
            || !self.valid()
        {
            return Err(bamboo_tickets::Error::RevisionConflict);
        }
        Ok(())
    }
}
