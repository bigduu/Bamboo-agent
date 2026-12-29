//! Read-only consumer checks performed before credential replacement or removal.
//! Each owner masks just its own reference in a temporary JSON value. Files
//! are checked in the original order so the first failure remains actionable.
use super::*;

const OPTIONAL_LEGACY: &[&str] = &[PROVIDERS_FILE, MCP_FILE, BROKER_FILE];

/// An invalid backup or optional primary can be skipped. I/O failures always
/// propagate, even on optional files. Absence and zero-length inputs are benign.
fn scan_history(
    data_dir: &Path,
    optional: &[&str],
    strict: &[&str],
    mut inspect: impl FnMut(&str, Value) -> ConfigStoreResult<()>,
) -> ConfigStoreResult<()> {
    for &name in optional.iter().chain(strict) {
        let primary = data_dir.join(name);
        let paths = std::iter::once(primary).chain(backup_paths(data_dir, name));
        for (index, path) in paths.enumerate() {
            let Some(bytes) = read_optional_target(&path)? else {
                continue;
            };
            if bytes.is_empty() {
                continue;
            }
            match serde_json::from_slice(&bytes) {
                Ok(value) => inspect(name, value)?,
                Err(error) if index == 0 && strict.contains(&name) => return Err(error.into()),
                Err(_) => continue,
            }
        }
    }
    Ok(())
}

/// Provider and MCP documents were visited by the caller. Exclude the owner's
/// section only when that exact section has also been visited.
fn scan_sections(
    data_dir: &Path,
    already_checked: Option<&str>,
    mut inspect: impl FnMut(&str, &[u8]) -> ConfigStoreResult<()>,
) -> ConfigStoreResult<()> {
    for section in &crate::SECTION_DESCRIPTORS {
        let name = section.file_name;
        if section.id == crate::SectionId::Credentials
            || matches!(name, PROVIDERS_FILE | MCP_FILE)
            || Some(name) == already_checked
        {
            continue;
        }
        let bytes = read_target_or_empty(&data_dir.join(name))?;
        if !bytes.is_empty() {
            inspect(name, &bytes)?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Consumer<'a> {
    General,
    Env(&'a str),
    Notification,
}

impl Consumer<'_> {
    fn references(self, value: &Value, expected: &str) -> bool {
        match value {
            Value::Array(items) => items.iter().any(|child| self.references(child, expected)),
            Value::Object(fields) => {
                let owned_env = matches!(self, Self::Env(owner)
                    if fields.get("name").and_then(Value::as_str) == Some(owner)
                        && fields.contains_key("secret"));
                fields.iter().any(|(key, child)| {
                    if owned_env && key == "credential_ref" {
                        return false;
                    }
                    let single = key == "credential_ref" || key.ends_with("_credential_ref");
                    // Notifications also treat a nested value in a singular
                    // credential field as a reference.
                    let nested = key.ends_with("_credential_refs")
                        || (single && matches!(self, Self::Notification));
                    (nested && contains_string_value(child, expected))
                        || (single && child.as_str() == Some(expected))
                        || self.references(child, expected)
                })
            }
            _ => false,
        }
    }
}

pub(super) fn contains_credential_reference(value: &Value, expected: &str) -> bool {
    Consumer::General.references(value, expected)
}

fn reject_shared(owner: &str, shared: bool) -> ConfigStoreResult<()> {
    if shared {
        return Err(ConfigStoreError::Validation(format!(
            "{owner} credential reference is shared by another consumer"
        )));
    }
    Ok(())
}

pub(super) fn ensure_connect_ref_exclusive(
    data_dir: &Path,
    reference: &str,
    platform_id: &str,
    secret_field: &str,
) -> ConfigStoreResult<()> {
    let check =
        |value: &Value| reject_shared("connect", contains_credential_reference(value, reference));
    let key = format!("{secret_field}_credential_ref");
    scan_history(
        data_dir,
        OPTIONAL_LEGACY,
        &[CONFIG_FILE, CONNECT_FILE],
        |_, mut value| {
            visit_objects(&mut value, &|object| {
                if let Some(platforms) = object.get_mut("platforms").and_then(Value::as_array_mut) {
                    for platform in platforms.iter_mut().filter_map(Value::as_object_mut) {
                        if platform.get("id").and_then(Value::as_str) == Some(platform_id)
                            && platform.get(&key).and_then(Value::as_str) == Some(reference)
                        {
                            platform.remove(&key);
                        }
                    }
                }
            });
            check(&value)
        },
    )?;
    // A platform-shaped object elsewhere cannot own a Connect credential.
    scan_sections(data_dir, Some(CONNECT_FILE), |_, bytes| {
        check(&serde_json::from_slice(bytes)?)
    })
}

pub(super) fn ensure_access_ref_exclusive(
    data_dir: &Path,
    reference: &str,
    owner: Option<&str>,
) -> ConfigStoreResult<()> {
    let check = |mut value: Value| {
        visit_objects(&mut value, &|object| {
            if owner.is_none()
                && object.contains_key("password_enabled")
                && object
                    .get("password_credential_ref")
                    .and_then(Value::as_str)
                    == Some(reference)
            {
                object.remove("password_credential_ref");
            }
            if owner.is_some()
                && object.get("device_id").and_then(Value::as_str) == owner
                && object.get("token_credential_ref").and_then(Value::as_str) == Some(reference)
            {
                object.remove("token_credential_ref");
            }
        });
        reject_shared(
            "access-control",
            contains_credential_reference(&value, reference),
        )
    };
    scan_history(
        data_dir,
        OPTIONAL_LEGACY,
        &[CONFIG_FILE, ACCESS_CONTROL_FILE],
        |_, value| check(value),
    )?;
    scan_sections(data_dir, Some(ACCESS_CONTROL_FILE), |_, bytes| {
        check(serde_json::from_slice(bytes)?)
    })
}

fn visit_objects(value: &mut Value, visit: &impl Fn(&mut Map<String, Value>)) {
    match value {
        Value::Object(object) => {
            visit(object);
            for child in object.values_mut() {
                visit_objects(child, visit);
            }
        }
        Value::Array(values) => {
            for child in values {
                visit_objects(child, visit);
            }
        }
        _ => {}
    }
}

fn strip_cluster_credential_metadata(value: &mut Value) {
    if let Some(cluster) = value
        .get_mut("cluster_fabric")
        .and_then(Value::as_object_mut)
    {
        cluster.remove("credential_refs");
    }
}

pub(super) fn ensure_cluster_refs_are_safe(
    data_dir: &Path,
    refs: &BTreeSet<CredentialRef>,
    prospective_documents: &[(&[u8], bool)],
) -> ConfigStoreResult<()> {
    for reference in refs {
        let check = |value: &Value| {
            reject_shared(
                "cluster",
                contains_credential_reference(value, reference.as_str()),
            )
        };
        let check_legacy = |mut value: Value, root: bool| {
            if root {
                strip_cluster_credential_metadata(&mut value);
            }
            check(&value)
        };
        scan_history(data_dir, OPTIONAL_LEGACY, &[CONFIG_FILE], |name, value| {
            check_legacy(value, name == CONFIG_FILE)
        })?;
        for (bytes, config_root) in prospective_documents {
            check_legacy(serde_json::from_slice(bytes)?, *config_root)?;
        }
        scan_sections(data_dir, None, |name, bytes| {
            let mut value: Value = serde_json::from_slice(bytes)?;
            if name == CLUSTER_FABRIC_FILE {
                if let Some(cluster) = section_data_mut(&mut value)?.0.as_object_mut() {
                    cluster.remove("credential_refs");
                }
            }
            check(&value)
        })?;
    }
    Ok(())
}

pub(super) fn ensure_env_ref_exclusive(
    data_dir: &Path,
    reference: &str,
    owner: &str,
) -> ConfigStoreResult<()> {
    let check =
        |value: &Value| reject_shared("env", Consumer::Env(owner).references(value, reference));
    // The root backups are checked only after both live sidecars.
    for name in [CONFIG_FILE, PROVIDERS_FILE, MCP_FILE] {
        let bytes = read_target_or_empty(&data_dir.join(name))?;
        if !bytes.is_empty() {
            check(&serde_json::from_slice(&bytes)?)?;
        }
    }
    for backup in rotating_backups(data_dir, CONFIG_FILE) {
        let (_, bytes) = backup?;
        if let Ok(value) = serde_json::from_slice(&bytes) {
            check(&value)?;
        }
    }
    scan_sections(data_dir, None, |_, bytes| {
        check(&serde_json::from_slice(bytes)?)
    })
}

pub(super) fn ensure_legacy_env_extractions_are_safe(
    data_dir: &Path,
    extracted: &[ExtractedSecret],
    prospective_documents: &[(&[u8], bool)],
) -> ConfigStoreResult<()> {
    for secret in extracted {
        let ExtractedSecretKind::EnvVar(owner) = &secret.kind else {
            continue;
        };
        let reference = secret.credential_ref.as_str();
        ensure_env_ref_exclusive(data_dir, reference, owner)?;
        for (bytes, _) in prospective_documents {
            let value: Value = serde_json::from_slice(bytes)?;
            reject_shared("env", Consumer::Env(owner).references(&value, reference))?;
        }
    }
    Ok(())
}

pub(super) fn notification_document_has_other_consumer(
    bytes: &[u8],
    reference: &str,
    channel: &str,
    config_root: bool,
) -> ConfigStoreResult<bool> {
    if bytes.is_empty() {
        return Ok(false);
    }
    let mut value: Value = serde_json::from_slice(bytes)?;
    if config_root {
        let owner = if value.get("notifications").is_some() {
            Some(&mut value)
        } else {
            value.get_mut("data")
        };
        if let Some(config) = owner
            .and_then(|owner| owner.get_mut("notifications"))
            .and_then(Value::as_object_mut)
            .and_then(|notifications| notifications.get_mut(channel))
            .and_then(Value::as_object_mut)
        {
            if config.get("credential_ref").and_then(Value::as_str) == Some(reference) {
                config.remove("credential_ref");
            }
        }
    }
    Ok(Consumer::Notification.references(&value, reference))
}

fn check_notification(
    bytes: &[u8],
    reference: &str,
    channel: &str,
    root: bool,
) -> ConfigStoreResult<()> {
    reject_shared(
        "notification",
        notification_document_has_other_consumer(bytes, reference, channel, root)?,
    )
}

fn check_notification_primaries(
    data_dir: &Path,
    reference: &str,
    channel: &str,
) -> ConfigStoreResult<()> {
    for name in [PROVIDERS_FILE, MCP_FILE, CONFIG_FILE] {
        let bytes = read_target_or_empty(&data_dir.join(name))?;
        check_notification(&bytes, reference, channel, name == CONFIG_FILE)?;
    }
    Ok(())
}

pub(super) fn ensure_legacy_notification_extractions_are_safe(
    data_dir: &Path,
    extracted: &[ExtractedSecret],
    prospective_documents: &[(&[u8], bool)],
) -> ConfigStoreResult<()> {
    for secret in extracted {
        let ExtractedSecretKind::Notification(channel) = secret.kind else {
            continue;
        };
        let reference = secret.credential_ref.as_str();
        check_notification_primaries(data_dir, reference, channel)?;
        for (bytes, config_root) in prospective_documents {
            check_notification(bytes, reference, channel, *config_root)?;
        }
    }
    Ok(())
}

pub(super) fn ensure_notification_ref_exclusive(
    data_dir: &Path,
    reference: &str,
    channel: &str,
) -> ConfigStoreResult<()> {
    check_notification_primaries(data_dir, reference, channel)?;
    scan_sections(data_dir, None, |name, bytes| {
        check_notification(bytes, reference, channel, name == NOTIFICATIONS_FILE)
    })
}

pub(super) fn ensure_broker_ref_exclusive(
    data_dir: &Path,
    reference: &CredentialRef,
) -> ConfigStoreResult<()> {
    scan_history(
        data_dir,
        &[],
        &[PROVIDERS_FILE, MCP_FILE, CONFIG_FILE],
        |_, value| {
            reject_shared(
                "broker",
                contains_credential_reference(&value, reference.as_str()),
            )
        },
    )?;
    let broker_bytes = read_target_or_empty(&data_dir.join(BROKER_FILE))?;
    if !broker_bytes.is_empty() {
        let mut broker: Value = serde_json::from_slice(&broker_bytes)?;
        if let Some(object) = broker.as_object_mut() {
            object.remove("credential_ref");
        }
        if contains_credential_reference(&broker, reference.as_str()) {
            return Err(ConfigStoreError::Validation(
                "broker credential reference is shared inside broker configuration".to_string(),
            ));
        }
    }
    Ok(())
}

pub(super) fn ensure_no_durable_non_proxy_consumers(
    data_dir: &Path,
    touched_ref: &str,
) -> ConfigStoreResult<()> {
    for name in [CONFIG_FILE, PROVIDERS_FILE, MCP_FILE] {
        let bytes = read_target_or_empty(&data_dir.join(name))?;
        if bytes.is_empty() {
            continue;
        }
        ensure_no_non_proxy_consumers_in_document(&bytes, touched_ref, name == CONFIG_FILE, name)?;
    }
    scan_sections(data_dir, None, |name, bytes| {
        let mut document: Value = serde_json::from_slice(bytes)?;
        if name == CORE_FILE {
            if let Some(core) = section_data_mut(&mut document)?.0.as_object_mut() {
                core.remove("proxy_auth_credential_ref");
            }
        }
        if contains_non_proxy_credential_reference(&document, touched_ref, false) {
            return Err(ConfigStoreError::Validation(
                "proxy auth credential reference has a durable non-proxy consumer".to_string(),
            ));
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_skips_only_invalid_json_in_optional_primaries_or_backups() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let scan = || scan_history(home, OPTIONAL_LEGACY, &[CONFIG_FILE], |_, _| Ok(()));
        std::fs::write(home.join(PROVIDERS_FILE), "{").unwrap();
        std::fs::write(home.join("config.json.bak"), "{").unwrap();
        scan().unwrap();
        std::fs::write(home.join(CONFIG_FILE), "{").unwrap();
        assert!(scan().is_err());
        std::fs::remove_file(home.join(CONFIG_FILE)).unwrap();
        std::fs::create_dir(home.join("mcp.json.bak.2")).unwrap();
        assert!(scan().is_err());
    }

    #[test]
    fn reference_search_respects_nested_notification_values_and_exact_env_ownership() {
        let nested = serde_json::json!({"credential_ref":{"child":"sample"}});
        assert!(Consumer::Notification.references(&nested, "sample"));
        assert!(!Consumer::General.references(&nested, "sample"));
        let mut entry = serde_json::json!({"name":"ONE", "secret":true, "credential_ref":"sample"});
        assert!(!Consumer::Env("ONE").references(&entry, "sample"));
        assert!(Consumer::Env("TWO").references(&entry, "sample"));
        entry["other_credential_ref"] = Value::String("sample".into());
        assert!(Consumer::Env("ONE").references(&entry, "sample"));
    }
}
