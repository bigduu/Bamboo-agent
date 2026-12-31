//! In-memory selection precedes the migration lock. Read section authority
//! and retained references only after recovery and before any staged writes.
use super::*;
use crate::config_store::{invalid_config, invalid_if, RequiredConfig};
use crate::credential_store::PreparedProviderCredentialUpdate;
use bamboo_domain::JsonFields;

pub(super) struct SectionPreflight {
    pub(super) exact_scope: Option<ExactTransactionScope>,
    pub(super) active_section: Option<ActiveExactSection>,
    pub(super) provider_instance_deletion: Option<String>,
}

impl<'a> ExactChanges<'a> {
    pub(super) fn environment(names: &'a BTreeSet<String>, revision: u64) -> Self {
        if names.is_empty() {
            // Historically an empty environment edit carried no section intent.
            Self::Providers {
                provider_intents: names,
                provider_instance_intents: names,
                base: None,
            }
        } else {
            Self::EnvVars(names, revision)
        }
    }

    pub(super) fn scope(self) -> ExactTransactionScope {
        use ExactTransactionScope::*;
        match self {
            // A raw provider request can name the reserved legacy marker, but
            // a Providers revision cannot authorize a ProxyAuth transaction.
            Self::Providers {
                provider_intents,
                provider_instance_intents,
                ..
            } if provider_instance_intents.is_empty()
                && provider_intents.len() == 1
                && provider_intents.contains("__proxy_auth") =>
            {
                ProxyAuth
            }
            Self::Providers { .. } => Providers,
            Self::Mcp(..) => Mcp,
            Self::ProxyAuth(_) => ProxyAuth,
            Self::EnvVars(..) => EnvVars,
            Self::Notifications { .. } => Notifications,
            Self::Cluster(..) => ClusterFabric,
            Self::Connect(..) => Connect,
            Self::Access { .. } => AccessControl,
            Self::Reset(scope, _) => scope,
        }
    }

    fn client_revision(self) -> Option<u64> {
        match self {
            Self::Providers { base, .. } => base
                .filter(|_| self.scope() == ExactTransactionScope::Providers)
                .map(ProviderTransactionBase::revision),
            Self::ProxyAuth(revision)
            | Self::EnvVars(_, revision)
            | Self::Notifications { revision, .. }
            | Self::Cluster(_, revision)
            | Self::Connect(_, revision)
            | Self::Access { revision, .. }
            | Self::Mcp(_, revision)
            | Self::Reset(_, revision) => Some(revision),
        }
    }

    pub(super) fn check_legacy_revision(self, actual: u64) -> ConfigStoreResult<()> {
        if matches!(self, Self::Reset(..))
            || matches!(
                self.scope(),
                ExactTransactionScope::Providers
                    | ExactTransactionScope::Mcp
                    | ExactTransactionScope::ClusterFabric
            )
        {
            return Ok(());
        }
        let expected = self
            .client_revision()
            .required("proxy auth credential revision precondition is required")?;
        if expected != actual {
            return Err(ConfigStoreError::Conflict { expected, actual });
        }
        Ok(())
    }

    pub(super) fn check_section(
        self,
        data_dir: &Path,
        config: &crate::Config,
    ) -> ConfigStoreResult<SectionPreflight> {
        if crate::modular_authority_boundary_present(data_dir)? {
            invalid_if(!crate::has_completed_section_layout_marker(data_dir)?, "modular configuration authority evidence is incomplete; credential mutation is forbidden")?;
            invalid_if(!crate::section_layout_is_active(data_dir)?, "completed modular configuration requires legacy-root reconciliation before credential mutation")?;
        }

        let scope = self.scope();
        let exact_scope = if scope != ExactTransactionScope::Providers
            || crate::section_layout_is_active(data_dir)?
        {
            Some(scope)
        } else {
            None
        };
        let active_section = if let Some(scope) = exact_scope {
            crate::section_layout_is_active(data_dir)?
                .then(|| load_active_exact_section(data_dir, scope))
                .transpose()?
        } else {
            None
        };
        if let (
            Some(section),
            Self::Providers {
                provider_intents,
                provider_instance_intents,
                ..
            },
        ) = (
            active_section
                .as_ref()
                .filter(|_| scope == ExactTransactionScope::Providers),
            self,
        ) {
            let old: Value = serde_json::from_slice(&section.legacy_root)?;
            let guard = |before: &Value, kind: &str, url: Option<&str>| {
                invalid_if(
                    (before["credential_ref"].is_string() || before["api_key_from_env"] == true)
                        && (before["provider_type"]
                            .as_str()
                            .is_some_and(|old| old != kind)
                            || !crate::same_provider_origin(before["base_url"].as_str(), url)),
                    "Changing provider origin requires a new API key",
                )
            };
            for (id, instance) in &config.provider_instances {
                if !provider_instance_intents.contains(id) {
                    guard(
                        &old["provider_instances"][id],
                        &instance.provider_type,
                        instance.base_url.as_deref(),
                    )?;
                }
            }
            let providers = serde_json::to_value(config.providers())?;
            for kind in crate::provider_instance::PROVIDER_ALIASES {
                if !provider_intents.contains(kind) && providers[kind].is_object() {
                    guard(&old[kind], kind, providers[kind]["base_url"].as_str())?;
                }
            }
        }
        let provider_instance_deletion = if let Self::Providers {
            base: Some(ProviderTransactionBase::InstanceDeletion(base)),
            ..
        } = self
        {
            let section = active_section
                .as_ref()
                .filter(|_| exact_scope == Some(ExactTransactionScope::Providers))
                .required("durable Providers section is unavailable")?;
            if section.original != base.original {
                return Err(ConfigStoreError::Conflict {
                    expected: base.revision,
                    actual: section.expected_revision,
                });
            }
            invalid_if(
                !base
                    .providers
                    .provider_instances
                    .contains_key(&base.instance_id)
                    || config.provider_instances.contains_key(&base.instance_id),
                "provider deletion candidate must remove the selected instance",
            )?;
            invalid_if(base.providers.defaults != config.defaults
                || config.default_provider_instance.as_deref() == Some(base.instance_id.as_str())
                || config.defaults.as_ref().is_some_and(|defaults| {
                    !crate::model_default_reference_paths(defaults, &base.instance_id).is_empty()
                }), "provider deletion must preserve model defaults and remove the instance from routing")?;
            Some(base.instance_id.clone())
        } else {
            None
        };

        let client_section_revision = self.client_revision();
        if let Some(section) = active_section.as_ref() {
            if let Some(expected) = client_section_revision {
                if section.expected_revision != expected {
                    return Err(ConfigStoreError::Conflict {
                        expected,
                        actual: section.expected_revision,
                    });
                }
            } else if !matches!(exact_scope, Some(ExactTransactionScope::Providers)) {
                return Err(invalid_config(
                    "owned section revision precondition is required",
                ));
            }
        }

        Ok(SectionPreflight {
            exact_scope,
            active_section,
            provider_instance_deletion,
        })
    }

    pub(super) fn prepare_document(
        self,
        data_dir: &Path,
        config: &mut crate::Config,
        exact_scope: Option<ExactTransactionScope>,
        domain_original: &[u8],
        config_original: &[u8],
    ) -> ConfigStoreResult<(CredentialStore, Option<PreparedProviderCredentialUpdate>)> {
        let scope = self.scope();
        invalid_if(
            matches!(self, Self::Access { .. })
                && access_repair_required_from_document(domain_original)?
                && !config
                    .access_control
                    .as_ref()
                    .is_some_and(|access| access.repair_required),
            "access-control repair state is server-owned and requires an explicit reset",
        )?;

        let provider_source = if exact_scope == Some(ExactTransactionScope::Providers) {
            domain_original
        } else {
            config_original
        };
        let persisted_instance_refs = provider_instance_refs_from_document(provider_source)?;
        let persisted_provider_refs = provider_refs_from_document(provider_source)?;
        let persisted_mcp_refs = if scope == ExactTransactionScope::Mcp {
            mcp_refs_from_document(domain_original)?
        } else {
            BTreeSet::new()
        };
        let persisted_env_refs = env_refs_from_document(domain_original)?;
        let persisted_notification_refs = notification_refs_from_document(domain_original)?;
        let persisted_connect_refs = if scope == ExactTransactionScope::Connect {
            connect_refs_from_document(domain_original)?
        } else {
            BTreeMap::new()
        };
        let persisted_access_refs = if scope == ExactTransactionScope::AccessControl {
            access_refs_from_document(domain_original)?
        } else {
            crate::credential_store::PersistedAccessCredentialRefs::default()
        };
        let persisted_cluster_refs = if scope == ExactTransactionScope::ClusterFabric {
            cluster_node_refs_from_document(domain_original)?
        } else {
            BTreeMap::new()
        };
        let reset_refs = if let Self::Reset(scope, _) = self {
            let mut references = BTreeSet::new();
            match scope {
                ExactTransactionScope::ProxyAuth => {
                    let root: Value = serde_json::from_slice(domain_original)?;
                    let reference = root
                        .str_field("proxy_auth_credential_ref")
                        .map(|value| CredentialRef::parse(value.to_string()))
                        .transpose()?
                        .unwrap_or(credential_ref("proxy", "default", "auth")?);
                    references.insert(reference);
                }
                ExactTransactionScope::EnvVars => {
                    references.extend(persisted_env_refs.values().cloned());
                }
                ExactTransactionScope::Notifications => {
                    references.extend(persisted_notification_refs.values().cloned());
                }
                ExactTransactionScope::Connect => {
                    for (token, app_secret) in persisted_connect_refs.values() {
                        references.extend(token.iter().chain(app_secret.iter()).cloned());
                    }
                }
                ExactTransactionScope::AccessControl => {
                    references.extend(persisted_access_refs.password.iter().cloned());
                    references.extend(persisted_access_refs.devices.values().cloned());
                    references.extend(access_repair_credential_refs()?);
                }
                ExactTransactionScope::ClusterFabric => {
                    for metadata in persisted_cluster_refs.values() {
                        references.extend(metadata.references().cloned());
                    }
                }
                ExactTransactionScope::Providers | ExactTransactionScope::Mcp => {
                    unreachable!(
                        "provider and MCP resets use their runtime-staged exact transactions"
                    )
                }
            }
            references
        } else {
            BTreeSet::new()
        };
        if let Self::EnvVars(env_intents, _) = self {
            for name in env_intents {
                if let Some(reference) = persisted_env_refs.get(name) {
                    ensure_env_ref_exclusive(data_dir, reference.as_str(), name)?;
                }
            }
        }
        if scope == ExactTransactionScope::Notifications {
            for channel in ["ntfy", "bark"] {
                let configured = if channel == "ntfy" {
                    config.notifications.ntfy.configured
                } else {
                    config.notifications.bark.configured
                };
                if !persisted_notification_refs.contains_key(channel)
                    && !matches!(self,Self::Notifications {intents,..} if intents.contains(channel))
                    && !configured
                {
                    continue;
                }
                let reference =
                    persisted_notification_refs
                        .get(channel)
                        .cloned()
                        .unwrap_or(credential_ref(
                            "notification",
                            channel,
                            if channel == "ntfy" {
                                "token"
                            } else {
                                "device_key"
                            },
                        )?);
                ensure_notification_ref_exclusive(data_dir, reference.as_str(), channel)?;
            }
        }
        if let Self::Cluster(node_intents, _) = self {
            let mut refs = BTreeSet::new();
            for node_id in node_intents.keys() {
                refs.insert(crate::cluster_password_credential_ref(node_id)?);
                refs.insert(crate::cluster_private_key_credential_ref(node_id)?);
                refs.insert(crate::cluster_passphrase_credential_ref(node_id)?);
                if let Some(metadata) = persisted_cluster_refs.get(node_id) {
                    refs.extend(metadata.references().cloned());
                }
            }
            ensure_cluster_refs_are_safe(data_dir, &refs, &[])?;
        }
        if scope == ExactTransactionScope::Connect {
            for (id, (token_ref, app_secret_ref)) in &persisted_connect_refs {
                if let Some(reference) = token_ref {
                    ensure_connect_ref_exclusive(data_dir, reference.as_str(), id, "token")?;
                }
                if let Some(reference) = app_secret_ref {
                    ensure_connect_ref_exclusive(data_dir, reference.as_str(), id, "app_secret")?;
                }
            }
        }
        if let Self::Access {
            password: password_intent,
            devices: device_intents,
            ..
        } = self
        {
            if let Some(reference) = persisted_access_refs.password.as_ref() {
                ensure_access_ref_exclusive(data_dir, reference.as_str(), None)?;
            } else if password_intent {
                let reference = crate::config_crypto::access_password_credential_ref()?;
                ensure_access_ref_exclusive(data_dir, reference.as_str(), None)?;
            }
            for device_id in device_intents {
                let reference = persisted_access_refs
                    .devices
                    .get(device_id)
                    .cloned()
                    .map(Ok)
                    .unwrap_or_else(|| {
                        crate::config_crypto::access_device_credential_ref(device_id)
                    })?;
                ensure_access_ref_exclusive(data_dir, reference.as_str(), Some(device_id))?;
            }
        }
        let store = CredentialStore::open(data_dir);
        let prepared = match self {
            Self::Reset(..) => Some(store.prepare_clear_owned_references(config, &reset_refs)?),
            Self::EnvVars(intents, _) => {
                store.prepare_env_var_intents(config, intents, &persisted_env_refs)?
            }
            Self::Notifications { intents, reset, .. } => store.prepare_notification_intents(
                config,
                intents,
                &persisted_notification_refs,
                reset,
            )?,
            Self::Cluster(intents, _) => {
                store.prepare_cluster_node_intents(config, intents, &persisted_cluster_refs)?
            }
            Self::Connect(intents, _) => {
                store.prepare_connect_intents(config, intents, &persisted_connect_refs)?
            }
            Self::Access {
                password, devices, ..
            } => store.prepare_access_control_intents(
                config,
                password,
                devices,
                &persisted_access_refs,
            )?,
            Self::Mcp(intents, _) if intents.is_empty() => {
                Some(store.prepare_clear_owned_references(config, &persisted_mcp_refs)?)
            }
            Self::Mcp(intents, _) => {
                store.prepare_mcp_intents(config, intents, &persisted_mcp_refs)?
            }
            Self::ProxyAuth(_) => store.prepare_provider_api_key_intents(
                config,
                &BTreeSet::from(["__proxy_auth".to_string()]),
                &persisted_provider_refs,
                &BTreeSet::new(),
                &persisted_instance_refs,
            )?,
            Self::Providers {
                provider_intents,
                provider_instance_intents,
                ..
            } => store.prepare_provider_api_key_intents(
                config,
                provider_intents,
                &persisted_provider_refs,
                provider_instance_intents,
                &persisted_instance_refs,
            )?,
        };
        Ok((store, prepared))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_edit_and_a_reserved_marker_keep_their_original_revision_domains() {
        let empty = BTreeSet::new();
        let environment = ExactChanges::environment(&empty, 4);
        assert_eq!(environment.scope(), ExactTransactionScope::Providers);
        assert_eq!(environment.client_revision(), None);

        let marker = BTreeSet::from(["__proxy_auth".to_owned()]);
        let raw = ExactChanges::Providers {
            provider_intents: &marker,
            provider_instance_intents: &empty,
            base: Some(ProviderTransactionBase::Revision(4)),
        };
        assert_eq!(raw.scope(), ExactTransactionScope::ProxyAuth);
        assert_eq!(raw.client_revision(), None);
        assert!(raw.check_legacy_revision(4).is_err());
        assert!(ExactChanges::ProxyAuth(4).check_legacy_revision(4).is_ok());
        assert!(ExactChanges::ProxyAuth(4).check_legacy_revision(3).is_err());
    }
}
