//! In-memory selection precedes the migration lock. Read section authority
//! and retained references only after recovery and before any staged writes.
use super::*;
use crate::config_store::invalid_config;
use crate::credential_store::PreparedProviderCredentialUpdate;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Domains {
    pub(super) proxy_only: bool,
    pub(super) env_only: bool,
    pub(super) notification_only: bool,
    pub(super) cluster_only: bool,
    pub(super) connect_only: bool,
    pub(super) access_only: bool,
    pub(super) mcp_only: bool,
}

impl Domains {
    pub(super) fn config_changed(
        self,
        current: &[u8],
        candidate: &[u8],
    ) -> ConfigStoreResult<bool> {
        use ExactTransactionScope::*;
        let mut changed = false;
        for (enabled, scope) in [
            (self.env_only, EnvVars),
            (self.notification_only, Notifications),
            (self.cluster_only, ClusterFabric),
            (self.connect_only, Connect),
            (self.access_only, AccessControl),
        ] {
            if enabled {
                changed |= scope.legacy_data_changed(current, candidate)?;
            }
        }
        Ok(changed)
    }
}

pub(super) struct SectionPreflight {
    pub(super) exact_scope: Option<ExactTransactionScope>,
    pub(super) active_section: Option<ActiveExactSection>,
    pub(super) provider_instance_deletion: Option<String>,
}

impl ExactChanges<'_> {
    pub(super) fn classify(self) -> ConfigStoreResult<Domains> {
        let Self {
            provider_intents,
            provider_instance_intents,
            env_intents,
            notification_transaction,
            notification_intents,
            cluster_transaction,
            connect_transaction,
            access_transaction,
            reset_scope,
            mcp_transaction,
            ..
        } = self;
        let reset_is = |scope| reset_scope.is_some_and(|(reset, _)| reset == scope);
        let proxy_only = (provider_intents.len() == 1
            && provider_intents.contains("__proxy_auth")
            && provider_instance_intents.is_empty())
            || reset_is(ExactTransactionScope::ProxyAuth);

        let no_providers = provider_intents.is_empty() && provider_instance_intents.is_empty();
        let env_only =
            no_providers && (!env_intents.is_empty() || reset_is(ExactTransactionScope::EnvVars));
        let standalone = no_providers && env_intents.is_empty();
        let cluster = cluster_transaction.is_some();
        let connect = connect_transaction.is_some();
        let access = access_transaction.is_some();
        // A reset may select a domain without a credential intent. Keep
        // notification metadata and the standalone MCP path distinct.
        let selected = [notification_transaction, cluster, connect, access]
            .into_iter()
            .filter(|active| *active)
            .count();
        let exclusive = |active: bool, scope| {
            standalone && ((active && selected == 1) || (selected == 0 && reset_is(scope)))
        };
        let notification_only = exclusive(
            notification_transaction,
            ExactTransactionScope::Notifications,
        );
        let cluster_only = exclusive(cluster, ExactTransactionScope::ClusterFabric);
        let connect_only = exclusive(connect, ExactTransactionScope::Connect);
        let access_only = exclusive(access, ExactTransactionScope::AccessControl);
        let mcp_only = standalone && mcp_transaction.is_some() && selected == 0;
        if !env_intents.is_empty() && !env_only {
            return Err(invalid_config(
                "env credentials must be updated in their own transaction",
            ));
        }
        if !notification_intents.is_empty() && !notification_only {
            return Err(invalid_config(
                "notification credentials must be updated in their own transaction",
            ));
        }
        if cluster_transaction.is_some() && !cluster_only {
            return Err(invalid_config(
                "cluster credentials must be updated in their own transaction",
            ));
        }
        if connect_transaction.is_some() && !connect_only {
            return Err(invalid_config(
                "connect credentials must be updated in their own transaction",
            ));
        }
        if access_transaction.is_some() && !access_only {
            return Err(invalid_config(
                "access-control credentials must be updated in their own transaction",
            ));
        }

        Ok(Domains {
            proxy_only,
            env_only,
            notification_only,
            cluster_only,
            connect_only,
            access_only,
            mcp_only,
        })
    }

    pub(super) fn check_section(
        self,
        data_dir: &Path,
        config: &crate::Config,
        domains: Domains,
    ) -> ConfigStoreResult<SectionPreflight> {
        let Domains {
            proxy_only,
            env_only,
            notification_only,
            cluster_only,
            connect_only,
            access_only,
            mcp_only,
        } = domains;
        let Self {
            provider_intents,
            provider_instance_intents,
            provider_base,
            reset_scope,
            ..
        } = self;
        if crate::modular_authority_boundary_present(data_dir)? {
            if !crate::has_completed_section_layout_marker(data_dir)? {
                return Err(invalid_config("modular configuration authority evidence is incomplete; credential mutation is forbidden"));
            }
            if !crate::section_layout_is_active(data_dir)? {
                return Err(invalid_config("completed modular configuration requires legacy-root reconciliation before credential mutation"));
            }
        }

        let exact_scope = if let Some((scope, _)) = reset_scope {
            Some(scope)
        } else if proxy_only {
            Some(ExactTransactionScope::ProxyAuth)
        } else if env_only {
            Some(ExactTransactionScope::EnvVars)
        } else if notification_only {
            Some(ExactTransactionScope::Notifications)
        } else if connect_only {
            Some(ExactTransactionScope::Connect)
        } else if access_only {
            Some(ExactTransactionScope::AccessControl)
        } else if cluster_only {
            Some(ExactTransactionScope::ClusterFabric)
        } else if mcp_only {
            Some(ExactTransactionScope::Mcp)
        } else if crate::section_layout_is_active(data_dir)? {
            Some(ExactTransactionScope::Providers)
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
        if let Some(section) = active_section
            .as_ref()
            .filter(|_| exact_scope == Some(ExactTransactionScope::Providers))
        {
            let old: Value = serde_json::from_slice(&section.legacy_root)?;
            let guard = |before: &Value, kind: &str, url: Option<&str>| {
                if (before["credential_ref"].is_string() || before["api_key_from_env"] == true)
                    && (before["provider_type"]
                        .as_str()
                        .is_some_and(|old| old != kind)
                        || !crate::same_provider_origin(before["base_url"].as_str(), url))
                {
                    return Err(invalid_config(
                        "Changing provider origin requires a new API key",
                    ));
                }
                Ok(())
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
            for kind in ["openai", "anthropic", "gemini", "bodhi"] {
                if !provider_intents.contains(kind) && providers[kind].is_object() {
                    guard(&old[kind], kind, providers[kind]["base_url"].as_str())?;
                }
            }
        }
        let provider_instance_deletion = if let Some(ProviderTransactionBase::InstanceDeletion(
            base,
        )) = provider_base
        {
            let section = active_section
                .as_ref()
                .filter(|_| exact_scope == Some(ExactTransactionScope::Providers))
                .ok_or_else(|| invalid_config("durable Providers section is unavailable"))?;
            if section.original != base.original {
                return Err(ConfigStoreError::Conflict {
                    expected: base.revision,
                    actual: section.expected_revision,
                });
            }
            if !base
                .providers
                .provider_instances
                .contains_key(&base.instance_id)
                || config.provider_instances.contains_key(&base.instance_id)
            {
                return Err(invalid_config(
                    "provider deletion candidate must remove the selected instance",
                ));
            }
            if base.providers.defaults != config.defaults
                || config.default_provider_instance.as_deref() == Some(base.instance_id.as_str())
                || config.defaults.as_ref().is_some_and(|defaults| {
                    !crate::model_default_reference_paths(defaults, &base.instance_id).is_empty()
                })
            {
                return Err(invalid_config("provider deletion must preserve model defaults and remove the instance from routing"));
            }
            Some(base.instance_id.clone())
        } else {
            None
        };

        let client_section_revision = self.client_revision(exact_scope);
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

    fn client_revision(self, exact_scope: Option<ExactTransactionScope>) -> Option<u64> {
        let Self {
            provider_base,
            mcp_transaction,
            proxy_expected_revision,
            env_expected_revision,
            notification_expected_revision,
            connect_transaction,
            access_transaction,
            cluster_transaction,
            reset_scope,
            ..
        } = self;
        match exact_scope {
            Some(ExactTransactionScope::Providers) => {
                provider_base.map(ProviderTransactionBase::revision)
            }
            Some(ExactTransactionScope::Mcp) => {
                mcp_transaction.map(|(_, expected_revision)| expected_revision)
            }
            Some(ExactTransactionScope::ProxyAuth) => proxy_expected_revision,
            Some(ExactTransactionScope::EnvVars) => env_expected_revision,
            Some(ExactTransactionScope::Notifications) => notification_expected_revision,
            Some(ExactTransactionScope::Connect) => {
                connect_transaction.map(|(_, expected_revision)| expected_revision)
            }
            Some(ExactTransactionScope::AccessControl) => {
                access_transaction.map(|(_, _, expected_revision)| expected_revision)
            }
            Some(ExactTransactionScope::ClusterFabric) => {
                cluster_transaction.map(|(_, expected_revision)| expected_revision)
            }
            None => None,
        }
        .or_else(|| reset_scope.map(|(_, expected_revision)| expected_revision))
    }

    pub(super) fn prepare_document(
        self,
        data_dir: &Path,
        config: &mut crate::Config,
        domains: Domains,
        exact_scope: Option<ExactTransactionScope>,
        domain_original: &[u8],
        config_original: &[u8],
    ) -> ConfigStoreResult<(CredentialStore, Option<PreparedProviderCredentialUpdate>)> {
        let Domains {
            env_only,
            notification_only,
            cluster_only,
            connect_only,
            access_only,
            mcp_only,
            ..
        } = domains;
        let Self {
            reset_scope,
            env_intents,
            notification_intents,
            notification_reset,
            cluster_transaction,
            connect_transaction,
            access_transaction,
            mcp_transaction,
            provider_intents,
            provider_instance_intents,
            ..
        } = self;
        let reset_is = |scope| reset_scope.is_some_and(|(reset, _)| reset == scope);
        if access_only
            && !reset_is(ExactTransactionScope::AccessControl)
            && access_repair_required_from_document(domain_original)?
            && !config
                .access_control
                .as_ref()
                .is_some_and(|access| access.repair_required)
        {
            return Err(invalid_config(
                "access-control repair state is server-owned and requires an explicit reset",
            ));
        }

        let provider_source = if exact_scope == Some(ExactTransactionScope::Providers) {
            domain_original
        } else {
            config_original
        };
        let persisted_instance_refs = provider_instance_refs_from_document(provider_source)?;
        let persisted_provider_refs = provider_refs_from_document(provider_source)?;
        let persisted_mcp_refs = if mcp_only {
            mcp_refs_from_document(domain_original)?
        } else {
            BTreeSet::new()
        };
        let persisted_env_refs = env_refs_from_document(domain_original)?;
        let persisted_notification_refs = notification_refs_from_document(domain_original)?;
        let persisted_connect_refs = if connect_only {
            connect_refs_from_document(domain_original)?
        } else {
            BTreeMap::new()
        };
        let persisted_access_refs = if access_only {
            access_refs_from_document(domain_original)?
        } else {
            crate::credential_store::PersistedAccessCredentialRefs::default()
        };
        let persisted_cluster_refs = if cluster_only {
            cluster_node_refs_from_document(domain_original)?
        } else {
            BTreeMap::new()
        };
        let reset_refs = if let Some((scope, _)) = reset_scope {
            let mut references = BTreeSet::new();
            match scope {
                ExactTransactionScope::ProxyAuth => {
                    let root: Value = serde_json::from_slice(domain_original)?;
                    let reference = root
                        .get("proxy_auth_credential_ref")
                        .and_then(Value::as_str)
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
        if env_only {
            for name in env_intents {
                if let Some(reference) = persisted_env_refs.get(name) {
                    ensure_env_ref_exclusive(data_dir, reference.as_str(), name)?;
                }
            }
        }
        if notification_only {
            for channel in ["ntfy", "bark"] {
                let configured = if channel == "ntfy" {
                    config.notifications.ntfy.configured
                } else {
                    config.notifications.bark.configured
                };
                if !persisted_notification_refs.contains_key(channel)
                    && !notification_intents.contains(channel)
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
        if let Some((node_intents, _)) = cluster_transaction {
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
        if connect_only {
            for (id, (token_ref, app_secret_ref)) in &persisted_connect_refs {
                if let Some(reference) = token_ref {
                    ensure_connect_ref_exclusive(data_dir, reference.as_str(), id, "token")?;
                }
                if let Some(reference) = app_secret_ref {
                    ensure_connect_ref_exclusive(data_dir, reference.as_str(), id, "app_secret")?;
                }
            }
        }
        if let Some((password_intent, device_intents, _)) = access_transaction {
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
        let prepared = if reset_scope.is_some() {
            Some(store.prepare_clear_owned_references(config, &reset_refs)?)
        } else if env_only {
            store.prepare_env_var_intents(config, env_intents, &persisted_env_refs)?
        } else if notification_only {
            store.prepare_notification_intents(
                config,
                notification_intents,
                &persisted_notification_refs,
                notification_reset,
            )?
        } else if let Some((node_intents, _)) = cluster_transaction {
            store.prepare_cluster_node_intents(config, node_intents, &persisted_cluster_refs)?
        } else if let Some((connect_intents, _)) = connect_transaction {
            store.prepare_connect_intents(config, connect_intents, &persisted_connect_refs)?
        } else if let Some((password_intent, device_intents, _)) = access_transaction {
            store.prepare_access_control_intents(
                config,
                password_intent,
                device_intents,
                &persisted_access_refs,
            )?
        } else if let Some((intents, _)) = mcp_transaction {
            if intents.is_empty() {
                Some(store.prepare_clear_owned_references(config, &persisted_mcp_refs)?)
            } else {
                store.prepare_mcp_intents(config, intents, &persisted_mcp_refs)?
            }
        } else {
            store.prepare_provider_api_key_intents(
                config,
                provider_intents,
                &persisted_provider_refs,
                provider_instance_intents,
                &persisted_instance_refs,
            )?
        };

        Ok((store, prepared))
    }
}
