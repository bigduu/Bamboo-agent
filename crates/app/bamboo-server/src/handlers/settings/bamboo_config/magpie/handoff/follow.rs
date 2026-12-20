//! Only a locally confirmed chat lease can follow a Magpie selection.
//! The Host owns the task, so no settings page needs to be open.
use super::*;
use bamboo_config::{SectionSourceKind, SectionStatus};
use std::{sync::Arc, time::Duration};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FollowPolicy {
    pub(super) origin: String,
    pub(super) preferred: Protocol,
    pub(super) max_output_tokens: Option<u32>,
}

#[derive(PartialEq, Eq)]
pub(super) struct Binding {
    provider: String,
    pub(super) digest: String,
    policy: FollowPolicy,
}

// Require the exact, still-managed default. In particular, a stale receipt
// on another provider is neither authorization nor a reason to skip A→B→A.
pub(super) fn active(config: &Config) -> Option<Binding> {
    let chat = &config.defaults.as_ref()?.chat;
    if !config.features.provider_model_ref || !chat.provider.starts_with(PREFIX) {
        return None;
    }
    let instance = config.provider_instances.get(&chat.provider)?;
    let record = ownership(instance).ok()??;
    let lease = record.chat?;
    let policy = lease.follow?;
    if lease.applied != *chat
        || (lease.owns_runtime_default
            && config.default_provider_instance.as_ref() != Some(&chat.provider))
        || instance.api_key.is_empty()
    {
        return None;
    }
    // Reconstruct the original plan to catch operator edits, including a
    // changed URL, before reusing a gateway credential on the same origin.
    let (id, original) = plan(&ConnectMagpieRequest {
        expected_revision: 0,
        gateway_origin: policy.origin.clone(),
        model: chat.model.clone(),
        protocol: record.protocol,
        routing: record.routing,
        max_output_tokens: instance
            .extra
            .get("max_tokens")
            .and_then(|v| v.as_u64()?.try_into().ok()),
        gateway_key: None,
        use_for_chat: true,
    })
    .ok()?;
    if id != chat.provider || !same_plan(instance, &original) {
        return None;
    }
    Some(Binding {
        provider: id,
        digest: record.reviewed_handoff?,
        policy,
    })
}

impl Binding {
    pub(super) fn next(
        &self,
        config: &Config,
        selection: &Selection,
        revision: u64,
    ) -> Option<ConnectMagpieRequest> {
        if self.policy.origin != selection.gateway || self.digest == selection.digest {
            return None;
        }
        // Translation permission is specific to the reviewed model. Prefer
        // the reviewed protocol when native, otherwise use a native fallback.
        let cap = match (self.policy.max_output_tokens, selection.output_cap) {
            (Some(user), Some(reported)) => Some(user.min(reported)),
            (user, reported) => user.or(reported),
        };
        let protocol = std::iter::once(self.policy.preferred)
            .chain(selection.native_protocols.iter().copied())
            .find(|p| {
                selection.native_protocols.contains(p)
                    && (*p != Protocol::Anthropic || cap.is_some())
            })?;
        let source = config.provider_instances.get(&self.provider)?;
        if ownership(source)
            .ok()??
            .chat?
            .previous
            .is_some_and(|prior| !previous_provider_is_available(config, &prior.provider))
        {
            return None;
        }
        let request = ConnectMagpieRequest {
            expected_revision: revision,
            gateway_origin: selection.gateway.clone(),
            model: selection.model.clone(),
            protocol,
            routing: Routing::ReportedNative,
            max_output_tokens: if protocol == Protocol::Anthropic {
                cap
            } else {
                None
            },
            gateway_key: Some(source.api_key.clone()),
            use_for_chat: true,
        };
        let (id, planned) = plan(&request).ok()?;
        if let Some(existing) = config.provider_instances.get(&id) {
            if ownership(existing).ok()??.chat.is_some() && id != self.provider
                || !same_plan(existing, &planned)
                || existing.api_key != source.api_key
            {
                return None;
            }
        } else if config.is_retired_provider_alias(&id) {
            return None;
        }
        Some(request)
    }
}

pub(super) fn healthy_revision(state: &AppState) -> Option<u64> {
    let snapshot = state
        .config_facade
        .as_ref()?
        .registry()
        .providers
        .snapshot();
    let live = state.config_live_health.read().ok()?;
    (snapshot.status == SectionStatus::Healthy
        && snapshot.source_kind == SectionSourceKind::File
        && live.status == SectionStatus::Healthy
        && live.source_kind == SectionSourceKind::File
        && live.revision == snapshot.revision)
        .then_some(snapshot.revision)
}

pub(super) async fn reconcile(state: &Arc<AppState>, path: &Path) -> Result<bool, AppError> {
    let (binding, request, digest) = {
        let Ok(_io) = state.config_io_lock.try_lock() else {
            return Ok(false);
        };
        let config = state.config.read().await;
        let Some(binding) = active(&config) else {
            return Ok(false);
        };
        let Some(selection) = read_selection(path)? else {
            return Ok(false);
        };
        if selection.digest == binding.digest {
            return Ok(false);
        }
        let Some(revision) = healthy_revision(state) else {
            return Ok(false);
        };
        let Some(request) = binding.next(&config, &selection, revision) else {
            return Ok(false);
        };
        (binding, request, selection.digest)
    };
    if !gateway_is_magpie(&request.gateway_origin).await {
        return Ok(false);
    }
    let path = path.to_owned();
    let weak = Arc::downgrade(state);
    let revision = request.expected_revision;
    let review = ReviewedHandoff {
        digest: digest.clone(),
        follow: Some(binding.policy.clone()),
    };
    // The probe runs outside config_io_lock. Revalidate inside the same
    // serialized revision-checked transaction as an explicit review.
    connect_magpie_guarded(
        web::Data::from(state.clone()),
        request,
        Some(review),
        move |current| {
            let state = weak.upgrade().ok_or(MutationError::MagpieHandoffChanged)?;
            if state.mcp_proxy_shutdown.is_cancelled()
                || healthy_revision(&state) != Some(revision)
                || active(current).as_ref() != Some(&binding)
            {
                return Err(MutationError::MagpieHandoffChanged);
            }
            verify_selection(&path, &digest)
        },
    )
    .await?;
    Ok(true)
}

pub(crate) fn spawn_magpie_follow(state: &Arc<AppState>) {
    let Some(path) = local_selection_path() else {
        return;
    };
    let weak = Arc::downgrade(state);
    let shutdown = state.mcp_proxy_shutdown.clone();
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(1));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = ticks.tick() => {}
            }
            let Some(state) = weak.upgrade() else { break };
            if reconcile(&state, &path).await.is_err() {
                // Keep the last working default. Never log the handoff or key.
                tracing::debug!("Magpie default update deferred");
                ticks.reset_after(Duration::from_secs(5));
            }
        }
    });
}
