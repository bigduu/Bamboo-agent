//! Resolve legacy values against the authority chosen by the caller. A snapshot
//! must stay self-contained even if a concurrent writer changes the live store.

use super::*;
use crate::CredentialSource;

#[derive(Clone, Copy)]
pub(super) enum ExistingCredentials<'a> {
    Live(&'a CredentialStore),
    Snapshot(&'a BTreeMap<CredentialRef, CredentialSource>),
}

impl ExistingCredentials<'_> {
    pub(super) fn user_managed(self, reference: &CredentialRef) -> ConfigStoreResult<bool> {
        let source = match self {
            Self::Live(store) => {
                let status = store.status_unchecked(reference)?;
                status.configured.then_some(status.source)
            }
            Self::Snapshot(sources) => sources.get(reference).copied(),
        };
        Ok(source.is_some_and(|source| source != CredentialSource::Migrated))
    }

    pub(super) fn resolve(
        self,
        extracted: Vec<ExtractedSecret>,
    ) -> ConfigStoreResult<Vec<(CredentialRef, String, u64)>> {
        let mut resolved = Vec::new();
        for secret in extracted {
            if self.user_managed(&secret.credential_ref)? {
                secret.check_user_replacement()?;
                continue;
            }
            resolved.push((
                secret.credential_ref,
                secret.value.into_plaintext()?,
                secret.migration_generation,
            ));
        }
        Ok(resolved)
    }

    pub(super) fn check_proxies(
        self,
        data_dir: &Path,
        extracted: &[ExtractedSecret],
        prospective_documents: &[(&[u8], bool)],
    ) -> ConfigStoreResult<()> {
        for secret in extracted
            .iter()
            .filter(|s| s.kind == ExtractedSecretKind::ProxyAuth)
        {
            let reference = &secret.credential_ref;
            ensure_no_durable_non_proxy_consumers(data_dir, reference.as_str())?;
            for (bytes, config_root) in prospective_documents {
                ensure_no_non_proxy_consumers_in_document(
                    bytes,
                    reference.as_str(),
                    *config_root,
                    "prospective configuration",
                )?;
            }
            if self.user_managed(reference)? {
                return Err(ConfigStoreError::Validation(
                    "legacy proxy auth target credential is already user-managed".to_string(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn check_proxy_backups(self, data_dir: &Path) -> ConfigStoreResult<()> {
        for backup in rotating_backups(data_dir, CONFIG_FILE) {
            let (_, bytes) = backup?;
            let Ok(Value::Object(mut object)) = serde_json::from_slice(&bytes) else {
                continue;
            };
            // Live planning scrubs an authoritative value. Snapshot preflight
            // only verifies the stored reference, even for an empty legacy slot.
            let skip = match self {
                Self::Live(store) => scrub_authoritative_or_tombstoned_proxy_auth(
                    &mut object,
                    store,
                    &BTreeSet::new(),
                )?,
                Self::Snapshot(_) => {
                    let reference = object
                        .get("proxy_auth_credential_ref")
                        .and_then(Value::as_str)
                        .map(|value| CredentialRef::parse(value.to_string()))
                        .transpose()?
                        .unwrap_or(credential_ref("proxy", "default", "auth")?);
                    self.user_managed(&reference)?
                }
            };
            if !skip {
                let mut extracted = Vec::new();
                migrate_proxy_auth(&mut object, &mut extracted, 1)?;
                self.check_proxies(data_dir, &extracted, &[(bytes.as_slice(), true)])?;
            }
        }
        Ok(())
    }
}

impl ExtractedSecret {
    // Most stale legacy copies yield to a user replacement. Importing an
    // environment or recovery value into an occupied slot is a hard conflict.
    fn check_user_replacement(&self) -> ConfigStoreResult<()> {
        let message = match self.kind {
            ExtractedSecretKind::EnvVar(_) => {
                "legacy env credential target is already user-managed"
            }
            ExtractedSecretKind::AccessControlRepair => {
                "access recovery target credential is already user-managed"
            }
            _ => return Ok(()),
        };
        Err(ConfigStoreError::Validation(message.to_owned()))
    }
}

impl LegacySecret {
    /// These four legacy formats report invalid pairs as validation errors.
    /// Provider, MCP and cluster imports distinguish unavailable key material.
    pub(super) fn take_fields(
        object: &mut Map<String, Value>,
        plaintext_key: &str,
        ciphertext_key: &str,
        owner: &str,
    ) -> ConfigStoreResult<Option<Self>> {
        let plaintext = take_nonempty_string(object, plaintext_key)?;
        let ciphertext = take_nonempty_string(object, ciphertext_key)?;
        match (plaintext, ciphertext) {
            (Some(plain), Some(encrypted)) => {
                let decrypted = crate::encryption::decrypt(&encrypted).map_err(|_| {
                    ConfigStoreError::Validation(format!(
                        "legacy {owner} credential could not be decrypted"
                    ))
                })?;
                if plain != decrypted {
                    return Err(ConfigStoreError::Validation(format!(
                        "legacy {owner} credential fields contain conflicting values"
                    )));
                }
                Ok(Some(Self::Plaintext(plain)))
            }
            (Some(value), None) => Ok(Some(Self::Plaintext(value))),
            (None, Some(value)) => Ok(Some(Self::Ciphertext(value))),
            (None, None) => Ok(None),
        }
    }

    fn into_plaintext(self) -> ConfigStoreResult<String> {
        match self {
            Self::Plaintext(value) => Ok(value),
            Self::Ciphertext(value) => crate::encryption::decrypt(&value).map_err(|error| {
                legacy_crypto_store_error(error, || {
                    "legacy credential could not be decrypted for migration".to_string()
                })
            }),
        }
    }
}

/// A new primary can refresh a migrated value. Backups only fill gaps.
/// Resolve each generation together so conflicting peers still fail.
pub(super) fn resolve_compound(
    sources: &BTreeMap<CredentialRef, CredentialSource>,
    primary: Vec<ExtractedSecret>,
    backup_generations: Vec<Vec<ExtractedSecret>>,
) -> ConfigStoreResult<Vec<(CredentialRef, String, u64)>> {
    let mut selected = BTreeMap::new();
    let existing = ExistingCredentials::Snapshot(sources);
    for secret in primary {
        if existing.user_managed(&secret.credential_ref)? {
            secret.check_user_replacement()?;
        } else {
            insert_precedence_secret(&mut selected, secret)?;
        }
    }

    // Newest first. The store, the primary and newer backup generations
    // have already claimed their references when this generation starts.
    for generation in backup_generations {
        let mut current = BTreeMap::new();
        for secret in generation {
            if let Some(source) = sources.get(&secret.credential_ref) {
                if *source != CredentialSource::Migrated {
                    secret.check_user_replacement()?;
                }
            } else if !selected.contains_key(&secret.credential_ref) {
                insert_precedence_secret(&mut current, secret)?;
            }
        }
        selected.extend(current);
    }
    Ok(selected
        .into_iter()
        .map(|(reference, (secret, generation))| (reference, secret, generation))
        .collect())
}

fn insert_precedence_secret(
    selected: &mut BTreeMap<CredentialRef, (String, u64)>,
    secret: ExtractedSecret,
) -> ConfigStoreResult<()> {
    let value = secret.value.into_plaintext()?;
    match selected.get_mut(&secret.credential_ref) {
        Some((existing, generation)) if *existing == value => {
            *generation = (*generation).max(secret.migration_generation);
        }
        Some(_) => {
            return Err(ConfigStoreError::Validation(
                "conflicting legacy credentials share a credential reference".to_string(),
            ));
        }
        None => {
            selected.insert(secret.credential_ref, (value, secret.migration_generation));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(kind: ExtractedSecretKind, value: &str, generation: u64) -> ExtractedSecret {
        ExtractedSecret {
            credential_ref: CredentialRef::parse("sample").unwrap(),
            value: LegacySecret::Plaintext(value.to_owned()),
            migration_generation: generation,
            kind,
        }
    }

    #[test]
    fn mcp_primary_replaces_root_but_only_masks_its_own_servers_in_backups() {
        let authority = FacadeRootSecretAuthority {
            mcp: true,
            mcp_servers: BTreeSet::from(["current".to_owned()]),
            ..Default::default()
        };
        let inputs = || {
            ["current", "backup"]
                .map(|name| sample(ExtractedSecretKind::Mcp(name.to_string()), "v", 1))
                .into_iter()
                .collect::<Vec<_>>()
        };
        let mut root = inputs();
        authority.discard_shadowed(&mut root, SecretDocument::Root);
        assert!(root.is_empty());
        let mut backup = inputs();
        authority.discard_shadowed(&mut backup, SecretDocument::SidecarBackup);
        assert_eq!(backup.len(), 1);
        assert_eq!(backup[0].kind, ExtractedSecretKind::Mcp("backup".into()));
    }

    #[test]
    fn backup_values_agree_within_one_generation_and_ignore_all_older_copies() {
        let inputs = |a, b| {
            vec![
                sample(ExtractedSecretKind::Other, a, 2),
                sample(ExtractedSecretKind::Other, b, 5),
            ]
        };
        let sources = BTreeMap::new();
        let result = resolve_compound(
            &sources,
            Vec::new(),
            vec![inputs("new", "new"), inputs("stale", "older")],
        )
        .unwrap();
        assert_eq!(
            result,
            [(CredentialRef::parse("sample").unwrap(), "new".into(), 5)]
        );
        assert!(resolve_compound(&sources, Vec::new(), vec![inputs("a", "b")]).is_err());
    }

    #[test]
    fn only_a_primary_can_refresh_an_existing_migrated_credential() {
        let key = CredentialRef::parse("sample").unwrap();
        let sources = BTreeMap::from([(key.clone(), CredentialSource::Migrated)]);
        let input = || vec![sample(ExtractedSecretKind::EnvVar("KEY".into()), "new", 2)];

        let primary = resolve_compound(&sources, input(), Vec::new()).unwrap();
        assert_eq!(primary, [(key, "new".into(), 2)]);
        assert_eq!(
            ExistingCredentials::Snapshot(&sources)
                .resolve(input())
                .unwrap(),
            primary
        );
        assert!(resolve_compound(&sources, Vec::new(), vec![input()])
            .unwrap()
            .is_empty());
        let mut conflicting = input();
        conflicting.push(sample(ExtractedSecretKind::Other, "different", 3));
        assert!(resolve_compound(&sources, conflicting, Vec::new()).is_err());
    }
}
