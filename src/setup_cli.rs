//! `bamboo init` / `bamboo doctor` / `bamboo config set` — first-run onboarding.
//!
//! These are local, server-less commands: they read and write configuration
//! under the data dir directly, so a fresh
//! install can configure a provider + API key and self-diagnose **without** the
//! web UI or hand-editing JSON. Provider keys go through the isolated
//! credential store; modular metadata writes retain their read-time section
//! snapshot. Legacy writes stay bound to the layout they read.

use std::collections::BTreeSet;
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use bamboo_config::Config;

/// Providers that `init` / `config set` can configure with a static API key.
const KEYED_PROVIDERS: [&str; 3] = ["anthropic", "openai", "gemini"];

/// All providers the config recognizes, for selecting the *default* provider.
/// This also recognizes the existing Bodhi gateway.
const KNOWN_PROVIDERS: [&str; 4] = ["anthropic", "openai", "gemini", "bodhi"];

/// A reasonable default chat model per provider, matching the ids referenced
/// elsewhere in the repo (README / `docker/config.example.json`). Used only when
/// the user does not pass an explicit model.
fn default_model_for(provider: &str) -> Option<&'static str> {
    match provider {
        "anthropic" => Some("claude-sonnet-4-6"),
        "openai" => Some(bamboo_llm::providers::openai::GPT_6_3_ASTRA),
        "gemini" => Some("gemini-2.0-flash-exp"),
        _ => None,
    }
}

/// Arguments for [`run_init`], mirrored from the `bamboo init` clap variant.
pub struct InitArgs {
    pub data_dir: Option<PathBuf>,
    pub provider: Option<String>,
    pub api_key: Option<String>,
    pub model: Option<String>,
    pub base_url: Option<String>,
    pub force: bool,
    pub non_interactive: bool,
}

fn load_init_config(data_dir: &Path) -> Result<(Config, Option<u64>)> {
    if !bamboo_config::modular_authority_boundary_present(data_dir)? {
        let legacy = Config::from_data_dir_without_env(Some(data_dir.to_path_buf()));
        if !legacy.has_provider_instances() {
            return Ok((legacy, None));
        }
        // A hybrid root can still hold credentials for legacy built-in
        // providers. Use the facade's migration before selecting a new
        // instance, which commits the canonical provider representation.
    }
    let facade = bamboo_config::ConfigFacade::open_or_migrate(data_dir)?;
    let revision = facade.registry().providers.snapshot().revision;
    Ok((facade.effective_config(), Some(revision)))
}

/// `bamboo init` — scaffold/populate `config.json` with a provider + API key.
///
/// Interactive by default (prompts for anything not passed as a flag); with
/// `--non-interactive` (or when stdin is not a TTY) it requires the values as
/// flags instead of prompting, so it is CI-safe.
pub fn run_init(args: InitArgs) -> Result<()> {
    let data_dir = args
        .data_dir
        .clone()
        .unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
    let interactive = !args.non_interactive && std::io::stdin().is_terminal();

    // A setup write starts from the saved settings and their revision.
    let (mut config, providers_revision) = load_init_config(&data_dir)?;

    // 1. Provider.
    let provider = match args.provider {
        Some(p) => normalize_provider(&p)?,
        None if interactive => prompt_provider()?,
        None => bail!(
            "--provider is required in non-interactive mode (one of: {})",
            KEYED_PROVIDERS.join(", ")
        ),
    };

    if config.is_retired_provider_alias(&provider) {
        bail!("provider id '{provider}' is reserved for a retired provider");
    }
    if config
        .provider_instances
        .get(&provider)
        .is_some_and(|instance| instance.provider_type != provider)
    {
        bail!("provider instance '{provider}' uses a different protocol");
    }
    let base_url = args
        .base_url
        .as_deref()
        .map(str::trim)
        .map(|url| {
            bamboo_config::validate_provider_base_url(url).map_err(anyhow::Error::msg)?;
            Ok::<_, anyhow::Error>(url.trim_end_matches('/').to_string())
        })
        .transpose()?;
    let saved = config
        .provider_instances
        .get(&provider)
        .cloned()
        .or_else(|| {
            bamboo_config::synthesize_legacy_instances(&config)
                .into_iter()
                .find_map(|(id, instance)| (id == provider).then_some(instance))
        });
    if saved.as_ref().is_some_and(|instance| !instance.enabled) {
        bail!("provider instance '{provider}' is disabled; enable it in provider settings");
    }
    let saved_endpoint = saved
        .as_ref()
        .and_then(|instance| instance.base_url.as_deref());
    let has_custom_endpoint =
        base_url.is_some() || saved_endpoint.is_some_and(|url| !url.is_empty());
    let saved_model = saved
        .as_ref()
        .and_then(|instance| instance.model.as_deref())
        .map(str::trim)
        .filter(|model| !model.is_empty() && *model != "unknown");
    let model = args
        .model
        .as_deref()
        .or(saved_model)
        .or_else(|| {
            if has_custom_endpoint {
                None
            } else {
                default_model_for(&provider)
            }
        })
        .map(str::trim)
        .filter(|model| !model.is_empty() && *model != "unknown")
        .context("supply the gateway model id with --model")?
        .to_string();

    // 2. Overwrite guard — don't silently clobber an existing key.
    let has_saved_credential = saved.as_ref().is_some_and(|instance| {
        instance.credential_ref.is_some()
            || matches!(
                key_status(Some((
                    &instance.api_key,
                    instance.api_key_encrypted.as_deref()
                ))),
                CredentialStatus::Present
            )
    });
    if has_saved_credential && !args.force {
        if interactive {
            if !prompt_yes_no(
                &format!("Provider '{provider}' already has a saved credential. Overwrite?"),
                false,
            )? {
                println!("Aborted; existing configuration left unchanged.");
                return Ok(());
            }
        } else {
            bail!(
                "provider '{provider}' already has a saved credential. Pass --force to overwrite"
            );
        }
    }

    // 3. API key.
    let api_key = match args.api_key {
        Some(k) => k,
        None if interactive => prompt_api_key(&provider)?,
        None => bail!("--api-key is required in non-interactive mode"),
    };
    let api_key = api_key.trim().to_string();
    if api_key.is_empty() {
        bail!("API key must not be empty");
    }

    // 4. Commit metadata together with the credential.
    config.provider = provider.clone();
    if let Some(defaults) = config.defaults.as_mut() {
        if defaults.chat.provider != provider || defaults.chat.model != model {
            defaults.chat = bamboo_domain::ProviderModelRef::new(provider.clone(), model.clone());
        }
    }
    let mut legacy_intents = BTreeSet::new();
    let mut instance_intents = BTreeSet::new();
    if config.has_provider_instances() {
        let mut instance = match saved {
            Some(instance) => instance,
            None => serde_json::from_value(serde_json::json!({
                "provider_type": provider,
                "api_key_from_env": true,
            }))?,
        };
        instance.api_key.clone_from(&api_key);
        instance.model = Some(model.clone());
        if base_url.is_some() {
            instance.base_url.clone_from(&base_url);
        }
        config.default_provider_instance = Some(provider.clone());
        config.provider_instances.insert(provider.clone(), instance);
        // Persisting an explicit default retires the legacy provider stanzas.
        // Promote the remaining accounts before that durable projection.
        bamboo_config::materialize_legacy_provider_instances(&mut config);
        if !bamboo_config::synthesize_legacy_instances(&config).is_empty() {
            bail!("legacy provider credentials must be recoverable before switching the default");
        }
        instance_intents.insert(provider.clone());
    } else {
        config.default_provider_instance = None;
        configure_provider_credential(&mut config, &provider, &api_key)?;
        set_provider_model(&mut config, &provider, &model)?;
        if let Some(base_url) = base_url.as_ref() {
            set_provider_base_url(&mut config, &provider, base_url)?;
        }
        legacy_intents.insert(provider.clone());
    }
    if let Some(revision) = providers_revision {
        bamboo_config::persist_provider_credential_transaction_at_revision(
            &data_dir,
            &mut config,
            &legacy_intents,
            &instance_intents,
            revision,
        )?;
    } else {
        bamboo_config::persist_provider_instance_credential_transaction(
            &data_dir,
            &mut config,
            &legacy_intents,
            &instance_intents,
        )?;
    }

    // 5. Report + next steps.
    println!("✓ Saved provider settings in {}", data_dir.display());
    println!("  provider = {provider}");
    println!("  model    = {model}");
    if let Some(url) = base_url.as_ref() {
        println!("  base_url = {url}");
    }
    println!("  api_key  = {} (stored encrypted)", mask_secret(&api_key));
    println!();
    println!("Next steps:");
    println!("  bamboo doctor --probe # verify that the model can answer");
    println!("  bamboo -p \"hello\"    # run a one-shot agent");
    println!("  bamboo serve         # start the HTTP server");
    Ok(())
}

/// `bamboo doctor` — diagnose the local install. Returns `Ok(true)` when healthy,
/// `Ok(false)` when a blocking problem was found (caller should exit non-zero).
pub async fn run_doctor(data_dir: Option<PathBuf>) -> Result<bool> {
    run_doctor_with_probe(data_dir, false).await
}

pub async fn run_doctor_with_probe(data_dir: Option<PathBuf>, probe: bool) -> Result<bool> {
    use bamboo_engine::resolved_defaults::{default_chat_model_ref, ModelProbeStatus};

    let data_dir = data_dir.unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
    let config_path = data_dir.join("config.json");
    let mut errors = 0u32;
    let mut warns = 0u32;

    println!("Bamboo doctor — data dir: {}", data_dir.display());
    println!();

    // 1. Config source.
    if config_path.exists() {
        ok(&format!("config.json found ({})", config_path.display()));
    } else if bamboo_config::modular_authority_boundary_present(&data_dir)? {
        info("using modular configuration");
    } else {
        info("using built-in defaults and environment");
    }

    let config = Config::from_data_dir_without_publish(Some(data_dir.clone()));

    // 2. Active provider + credential.
    let provider = config.effective_default_provider();
    if provider.trim().is_empty() {
        err("no default provider set — run `bamboo init`");
        errors += 1;
    } else {
        info(&format!("default provider = {provider}"));
        if config.has_invalid_runtime_provider_base_url(provider) {
            err(&format!(
                "invalid BAMBOO_{}_BASE_URL",
                provider.to_ascii_uppercase()
            ));
            errors += 1;
        }
        if config
            .provider_instances
            .get(provider)
            .is_some_and(|instance| !instance.enabled)
        {
            err(&format!("provider instance '{provider}' is disabled"));
            errors += 1;
        }
        match provider_credential_status(&config, provider) {
            CredentialStatus::Present => ok(&format!("provider '{provider}' has an API key")),
            CredentialStatus::Missing => {
                err(&format!(
                    "provider '{provider}' has no API key — use the provider's runtime environment \
                     or configure its credential with `bamboo init` or provider settings"
                ));
                errors += 1;
            }
            CredentialStatus::Unknown => {
                warn(&format!(
                    "provider '{provider}' is not a recognized keyed provider; cannot verify a credential"
                ));
                warns += 1;
            }
        }
        match default_chat_model_ref(&config) {
            Some(target) => info(&format!("default model = {}", target.model)),
            None => {
                err("no default model configured — set a provider model in settings or with its environment variable");
                errors += 1;
            }
        }
    }

    // 3. Server reachability (informational — not running is normal). Probe the
    // configured bind; a wildcard/empty bind is reached via loopback.
    let port = config.server.port;
    let bind = config.server.bind.trim();
    let host = if bind.is_empty() || bind == "0.0.0.0" || bind == "::" {
        "127.0.0.1"
    } else {
        bind
    };
    let url = format!("http://{host}:{port}/api/v1/health");
    if check_health(&url).await {
        ok(&format!("server reachable at {host}:{port}"));
    } else {
        info(&format!(
            "server not running on {host}:{port} (start it with `bamboo serve`)"
        ));
    }

    if probe && errors == 0 {
        let registry =
            match bamboo_llm::ProviderRegistry::from_config(&config, data_dir.clone()).await {
                Ok(registry) => Some(std::sync::Arc::new(registry)),
                Err(_) => None,
            };
        let result = if let Some(registry) = registry {
            let selected =
                bamboo_engine::resolved_defaults::resolve_default_run_config(&config, &registry);
            bamboo_engine::resolved_defaults::probe_chat_model(&selected).await
        } else {
            ModelProbeStatus::ModelUnavailable
        };
        let failure = match result {
            ModelProbeStatus::Ready => None,
            ModelProbeStatus::AuthenticationFailed => Some("check the API key and model access"),
            ModelProbeStatus::ModelUnavailable => {
                Some("check the provider, model ID, and base URL")
            }
            ModelProbeStatus::TimedOut => Some("check the network and base URL"),
            ModelProbeStatus::RequestFailed => Some("check the provider and model settings"),
        };
        if let Some(hint) = failure {
            err(&format!("model inference verification failed — {hint}"));
            errors += 1;
        } else {
            ok("model responded to a verification request");
        }
    } else if !probe && errors == 0 {
        info("inference check is available with bamboo doctor --probe");
    }

    println!();
    if errors > 0 {
        println!("✗ {errors} problem(s) found.");
        Ok(false)
    } else if warns > 0 {
        println!("✓ Ready ({warns} warning(s)).");
        Ok(true)
    } else {
        println!("✓ All checks passed.");
        Ok(true)
    }
}

/// `bamboo config set <key> <value>` — write a single config value.
///
/// Two classes of keys:
///
/// **Secret-aware keys** (provider keys use the isolated credential store;
/// remaining legacy domains are encrypted by `Config::save_to_dir`):
///   - `provider` (default provider selection; not a secret, kept for
///     backward compatibility)
///   - `providers.<anthropic|openai|gemini>.api_key` (unchanged legacy path)
///   - `providers.bodhi.api_key`
///   - `provider_instances.<id>.api_key` (the instance must already exist)
///   - `notifications.ntfy.token`, `notifications.bark.device_key`
///   - `providers.<anthropic|openai|gemini>.model` (legacy path, not a secret)
///
/// **Everything else** goes through the generic validated dot-path setter
/// ([`bamboo_config::dot_path::apply_dot_path_set`]): the value is parsed as
/// JSON when it parses (numbers/bools/arrays/objects), else taken as a
/// string; the result must deserialize back into the typed `Config` (type
/// mismatches and unknown fields are rejected before anything is written).
/// `proxy_auth.*`, `subagents.broker.*` and all `*_encrypted` keys are
/// refused. With `dry_run` the resulting diff is printed and nothing is
/// saved.
pub fn run_config_set(
    key: &str,
    value: &str,
    data_dir: Option<PathBuf>,
    dry_run: bool,
) -> Result<()> {
    run_config_set_before_persist(key, value, data_dir, dry_run, || {})
}

fn run_config_set_before_persist(
    key: &str,
    value: &str,
    data_dir: Option<PathBuf>,
    dry_run: bool,
    before_persist: impl FnOnce(),
) -> Result<()> {
    let data_dir = data_dir.unwrap_or_else(bamboo_config::paths::resolve_bamboo_dir);
    let parts: Vec<&str> = key.split('.').collect();
    if matches!(parts.as_slice(), ["cluster_fabric", ..]) {
        bail!(
            "cluster_fabric is managed by the dedicated revisioned cluster API and cannot be changed with `bamboo config set`"
        );
    }
    let mut config = Config::from_data_dir_without_env(Some(data_dir.clone()));
    let dedicated_credential_key = matches!(
        parts.as_slice(),
        ["providers", _, "api_key"]
            | ["provider_instances", _, "api_key"]
            | ["notifications", "ntfy", "token"]
            | ["notifications", "bark", "device_key"]
    );
    let source_facade = if !dedicated_credential_key
        && bamboo_config::modular_authority_boundary_present(&data_dir)?
    {
        let facade = bamboo_config::ConfigFacade::open(&data_dir)
            .context("failed to read modular configuration")?;
        // The DTO and its CAS base must come from this same immutable read.
        // A second Config load could observe a different section generation.
        config = facade.effective_config();
        Some(facade)
    } else {
        None
    };
    let mut provider_credential_intents = BTreeSet::new();
    let mut provider_instance_credential_intents = BTreeSet::new();
    let mut notification_credential_intents = BTreeSet::new();

    // `Some(outcome)` = generic dot-path set (validated new config inside);
    // `None` = a dedicated arm mutated `config` in place.
    let outcome = match parts.as_slice() {
        // Selecting the default provider accepts any known provider (incl.
        // the legacy Bodhi gateway), not just the keyed ones.
        ["provider"] => {
            config.provider = normalize_known_provider(value)?;
            None
        }
        // Bodhi's static key is secret-aware too, but is not a keyed provider
        // for `init` — handled before the legacy keyed-provider arm.
        ["providers", "bodhi", "api_key"] => {
            let v = value.trim();
            if v.is_empty() {
                bail!("api_key must not be empty");
            }
            configure_provider_credential(&mut config, "bodhi", v)?;
            provider_credential_intents.insert("bodhi".to_string());
            None
        }
        ["providers", p, "api_key"] => {
            let p = normalize_provider(p)?;
            let v = value.trim();
            if v.is_empty() {
                bail!("api_key must not be empty");
            }
            configure_provider_credential(&mut config, &p, v)?;
            provider_credential_intents.insert(p);
            None
        }
        ["providers", p, "model"] => {
            let p = normalize_provider(p)?;
            let v = value.trim();
            if v.is_empty() {
                bail!("model must not be empty");
            }
            set_provider_model(&mut config, &p, v)?;
            None
        }
        ["provider_instances", id, "api_key"] => {
            let v = value.trim();
            if v.is_empty() {
                bail!("api_key must not be empty");
            }
            let Some(instance) = config.provider_instances.get_mut(*id) else {
                bail!(
                    "provider instance '{id}' not found; create the instance first \
                     (its api_key is then stored encrypted at rest)"
                );
            };
            instance.api_key = v.to_string();
            provider_instance_credential_intents.insert((*id).to_string());
            None
        }
        ["notifications", "ntfy", "token"] => {
            let v = value.trim();
            if v.is_empty() {
                bail!("token must not be empty");
            }
            if bamboo_config::patch::is_masked_api_key(v) {
                bail!("token must not be a mask");
            }
            config.notifications.ntfy.token = Some(v.to_string());
            config.notifications.ntfy.configured = true;
            notification_credential_intents.insert("ntfy".to_string());
            None
        }
        ["notifications", "bark", "device_key"] => {
            let v = value.trim();
            if v.is_empty() {
                bail!("device_key must not be empty");
            }
            if bamboo_config::patch::is_masked_api_key(v) {
                bail!("device_key must not be a mask");
            }
            config.notifications.bark.device_key = Some(v.to_string());
            config.notifications.bark.configured = true;
            notification_credential_intents.insert("bark".to_string());
            None
        }
        // Generic, validated dot-path set for every other key. Secret paths
        // not routed above are refused inside (defense in depth), so a
        // plaintext secret can never be silently dropped or mis-stored.
        _ => {
            let parsed = bamboo_config::dot_path::parse_cli_value(value);
            Some(bamboo_config::dot_path::apply_dot_path_set(
                &config, key, parsed,
            )?)
        }
    };

    let is_secret_key =
        key.ends_with("api_key") || key.ends_with(".token") || key.ends_with(".device_key");
    let shown = if is_secret_key {
        mask_secret(value)
    } else {
        value.to_string()
    };

    if let Some(outcome) = outcome.as_ref() {
        if source_facade.is_some() {
            let changed = bamboo_config::changed_facade_sections(&config, &outcome.config)?;
            if changed.iter().any(|section| {
                matches!(
                    section,
                    bamboo_config::SectionId::Core
                        | bamboo_config::SectionId::Env
                        | bamboo_config::SectionId::Notifications
                        | bamboo_config::SectionId::Connect
                        | bamboo_config::SectionId::AccessControl
                )
            }) {
                bail!(
                    "{key} belongs to a revisioned credential-backed section in the modular layout; \
                     use its dedicated API"
                );
            }
        }
    }

    if dry_run {
        match &outcome {
            Some(out) => print_dry_run_diff(&config, &out.config),
            None => println!(
                "--dry-run: would set {key} = {shown} via the dedicated setter \
                 (secrets are stored encrypted at rest). No changes written."
            ),
        }
        return Ok(());
    }

    before_persist();
    let mut to_save = match outcome {
        Some(out) => out.config,
        None => config,
    };
    if !notification_credential_intents.is_empty() {
        let revision = if bamboo_config::section_layout_is_active(&data_dir)? {
            // The Notifications section is the sole CAS authority in the
            // modular layout. Read it and its credential document coherently,
            // then bind a second strict read to that observed generation so a
            // cross-process winner between reads becomes a conflict.
            let observed = bamboo_config::read_exact_credential_section_snapshot(
                &data_dir,
                bamboo_config::SectionId::Notifications,
                None,
            )
            .context("failed to inspect the Notifications section")?;
            let revision = observed.section.revision;
            let exact = bamboo_config::read_exact_credential_section_snapshot(
                &data_dir,
                bamboo_config::SectionId::Notifications,
                Some(revision),
            )
            .context("failed to establish an exact Notifications mutation base")?;
            exact.install_into(&mut to_save);
            match parts.as_slice() {
                ["notifications", "ntfy", "token"] => {
                    to_save.notifications.ntfy.token = Some(value.trim().to_string());
                    to_save.notifications.ntfy.configured = true;
                }
                ["notifications", "bark", "device_key"] => {
                    to_save.notifications.bark.device_key = Some(value.trim().to_string());
                    to_save.notifications.bark.configured = true;
                }
                _ => unreachable!("notification intent is created only by dedicated CLI keys"),
            }
            revision
        } else {
            bamboo_config::CredentialStore::open(&data_dir).revision()?
        };
        bamboo_config::persist_notification_credential_transaction_at_revision(
            &data_dir,
            &mut to_save,
            &notification_credential_intents,
            revision,
        )?;
    } else if !provider_credential_intents.is_empty()
        || !provider_instance_credential_intents.is_empty()
    {
        bamboo_config::persist_provider_instance_credential_transaction(
            &data_dir,
            &mut to_save,
            &provider_credential_intents,
            &provider_instance_credential_intents,
        )?;
    } else if let Some(source_facade) = source_facade.as_ref() {
        bamboo_config::persist_facade_effective_config_from_snapshot(&to_save, source_facade)
            .context("failed to write configuration section")?;
    } else {
        to_save
            .save_to_legacy_dir(data_dir)
            .context("failed to write config.json")?;
    }
    println!("✓ set {key} = {shown}");
    Ok(())
}

/// Print the prospective `config set` change as a path-level diff.
/// Both sides are serialized with plaintext secrets sanitized (the same
/// clearing `save_to_dir` performs), so the preview never leaks a secret.
fn print_dry_run_diff(current: &Config, updated: &Config) {
    let before = sanitized_config_value(current);
    let after = sanitized_config_value(updated);
    let diff = bamboo_config::dot_path::diff_json(&before, &after);
    if diff.is_empty() {
        println!("--dry-run: no effective change. Nothing would be written.");
        return;
    }
    println!(
        "--dry-run: would apply {} change(s) (secrets omitted):",
        diff.len()
    );
    for (path, old, new) in diff {
        let old = old
            .map(|v| v.to_string())
            .unwrap_or_else(|| "(absent)".to_string());
        let new = new
            .map(|v| v.to_string())
            .unwrap_or_else(|| "(absent)".to_string());
        println!("  {path}: {old} -> {new}");
    }
    println!("No changes written.");
}

/// In-memory serialization with the same plaintext-secret clearing that
/// `save_to_dir` applies before writing (env vars, cluster-fabric SSH
/// secrets; `api_key`/token plaintexts are `skip_serializing` already).
fn sanitized_config_value(config: &Config) -> serde_json::Value {
    let mut c = config.clone();
    c.sanitize_env_vars_for_disk();
    c.sanitize_cluster_fabric_for_disk();
    serde_json::to_value(&c).unwrap_or(serde_json::Value::Null)
}

// ---- provider helpers ----

/// Validate + canonicalize a provider name against the keyed-provider set
/// (providers this CLI can set an API key for).
fn normalize_provider(provider: &str) -> Result<String> {
    let p = provider.trim().to_ascii_lowercase();
    if KEYED_PROVIDERS.contains(&p.as_str()) {
        Ok(p)
    } else {
        bail!(
            "unsupported provider '{provider}' (supported: {})",
            KEYED_PROVIDERS.join(", ")
        )
    }
}

/// Validate + canonicalize a provider name against the full known-provider set
/// (for selecting the default provider, which may be the legacy Bodhi gateway).
fn normalize_known_provider(provider: &str) -> Result<String> {
    let p = provider.trim().to_ascii_lowercase();
    if KNOWN_PROVIDERS.contains(&p.as_str()) {
        Ok(p)
    } else {
        bail!(
            "unknown provider '{provider}' (known: {})",
            KNOWN_PROVIDERS.join(", ")
        )
    }
}

/// Construct an empty provider-config struct via serde (these structs don't
/// derive `Default`; every field is either serde-`default` or `Option`, so an
/// empty JSON object deserializes cleanly).
fn empty_provider<T: serde::de::DeserializeOwned>() -> T {
    serde_json::from_value(serde_json::json!({}))
        .expect("an empty provider config always deserializes")
}

fn set_provider_api_key(config: &mut Config, provider: &str, key: &str) -> Result<()> {
    match provider {
        "anthropic" => {
            config
                .providers_mut()
                .anthropic
                .get_or_insert_with(empty_provider)
                .api_key = key.to_string()
        }
        "openai" => {
            config
                .providers_mut()
                .openai
                .get_or_insert_with(empty_provider)
                .api_key = key.to_string()
        }
        "gemini" => {
            config
                .providers_mut()
                .gemini
                .get_or_insert_with(empty_provider)
                .api_key = key.to_string()
        }
        _ => bail!("unsupported provider '{provider}'"),
    }
    Ok(())
}

fn configure_provider_credential(config: &mut Config, provider: &str, key: &str) -> Result<()> {
    if provider == "bodhi" {
        config
            .providers_mut()
            .bodhi
            .get_or_insert_with(empty_provider)
            .api_key = key.to_string();
    } else {
        set_provider_api_key(config, provider, key)?;
    }
    Ok(())
}

fn set_provider_model(config: &mut Config, provider: &str, model: &str) -> Result<()> {
    let model = Some(model.to_string());
    match provider {
        "anthropic" => {
            config
                .providers_mut()
                .anthropic
                .get_or_insert_with(empty_provider)
                .model = model
        }
        "openai" => {
            config
                .providers_mut()
                .openai
                .get_or_insert_with(empty_provider)
                .model = model
        }
        "gemini" => {
            config
                .providers_mut()
                .gemini
                .get_or_insert_with(empty_provider)
                .model = model
        }
        _ => bail!("unsupported provider '{provider}'"),
    }
    Ok(())
}

fn set_provider_base_url(config: &mut Config, provider: &str, url: &str) -> Result<()> {
    let providers = config.providers_mut();
    let base_url = match provider {
        "anthropic" => {
            &mut providers
                .anthropic
                .get_or_insert_with(empty_provider)
                .base_url
        }
        "openai" => &mut providers.openai.get_or_insert_with(empty_provider).base_url,
        "gemini" => &mut providers.gemini.get_or_insert_with(empty_provider).base_url,
        _ => bail!("unsupported provider '{provider}'"),
    };
    *base_url = Some(url.to_string());
    Ok(())
}

enum CredentialStatus {
    Present,
    Missing,
    Unknown,
}

fn provider_credential_status(config: &Config, provider: &str) -> CredentialStatus {
    if let Some(instance) = config.provider_instances.get(provider) {
        return key_status(Some((
            &instance.api_key,
            instance.api_key_encrypted.as_deref(),
        )));
    }
    match provider {
        "anthropic" => key_status(
            config
                .providers()
                .anthropic
                .as_ref()
                .map(|c| (c.api_key.as_str(), c.api_key_encrypted.as_deref())),
        ),
        "openai" => key_status(
            config
                .providers()
                .openai
                .as_ref()
                .map(|c| (c.api_key.as_str(), c.api_key_encrypted.as_deref())),
        ),
        "gemini" => key_status(
            config
                .providers()
                .gemini
                .as_ref()
                .map(|c| (c.api_key.as_str(), c.api_key_encrypted.as_deref())),
        ),
        "bodhi" => key_status(
            config
                .providers()
                .bodhi
                .as_ref()
                .map(|c| (c.api_key.as_str(), c.api_key_encrypted.as_deref())),
        ),
        _ => CredentialStatus::Unknown,
    }
}

/// A credential is present if either the in-memory plaintext key or the on-disk
/// encrypted key is non-empty.
fn key_status(pair: Option<(&str, Option<&str>)>) -> CredentialStatus {
    match pair {
        Some((plain, enc))
            if !plain.trim().is_empty() || enc.is_some_and(|e| !e.trim().is_empty()) =>
        {
            CredentialStatus::Present
        }
        _ => CredentialStatus::Missing,
    }
}

// ---- health probe ----

async fn check_health(url: &str) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return false;
    };
    matches!(client.get(url).send().await, Ok(r) if r.status().is_success())
}

// ---- prompts / formatting ----

fn prompt_provider() -> Result<String> {
    println!("Select a provider:");
    for (i, p) in KEYED_PROVIDERS.iter().enumerate() {
        println!("  {}) {}", i + 1, p);
    }
    let line = prompt_line("Provider [number or name] (default: anthropic): ")?;
    let line = line.trim();
    if line.is_empty() {
        return Ok("anthropic".to_string());
    }
    if let Ok(n) = line.parse::<usize>() {
        if (1..=KEYED_PROVIDERS.len()).contains(&n) {
            return Ok(KEYED_PROVIDERS[n - 1].to_string());
        }
    }
    normalize_provider(line)
}

fn prompt_api_key(provider: &str) -> Result<String> {
    eprintln!("Note: the key is visible as you type; it is stored encrypted at rest.");
    prompt_line(&format!("Enter the {provider} API key: "))
}

fn prompt_line(prompt: &str) -> Result<String> {
    print!("{prompt}");
    std::io::stdout().flush().ok();
    let mut s = String::new();
    let n = std::io::stdin()
        .read_line(&mut s)
        .context("failed to read from stdin")?;
    if n == 0 {
        bail!("unexpected end of input");
    }
    Ok(s.trim_end_matches(['\n', '\r']).to_string())
}

fn prompt_yes_no(question: &str, default_yes: bool) -> Result<bool> {
    let hint = if default_yes { "[Y/n]" } else { "[y/N]" };
    let ans = prompt_line(&format!("{question} {hint} "))?;
    Ok(match ans.trim().to_ascii_lowercase().as_str() {
        "" => default_yes,
        "y" | "yes" => true,
        _ => false,
    })
}

/// Show a secret as `head…tail (N chars)` so a confirmation line never prints
/// the full key.
fn mask_secret(secret: &str) -> String {
    let s = secret.trim();
    let n = s.chars().count();
    if n <= 6 {
        return "*".repeat(n.max(1));
    }
    let head: String = s.chars().take(3).collect();
    let tail: String = {
        let mut t: Vec<char> = s.chars().rev().take(2).collect();
        t.reverse();
        t.into_iter().collect()
    };
    format!("{head}…{tail} ({n} chars)")
}

fn ok(msg: &str) {
    println!("  ✓ {msg}");
}
fn err(msg: &str) {
    println!("  ✗ {msg}");
}
fn warn(msg: &str) {
    println!("  ! {msg}");
}
fn info(msg: &str) {
    println!("  · {msg}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// A default in-memory config that never touches a real data dir: loading
    /// from a non-existent directory returns defaults without reading or writing
    /// anything on disk.
    fn default_config() -> Config {
        Config::from_data_dir_without_publish(Some(PathBuf::from(
            "/nonexistent-bamboo-setup-cli-test-dir",
        )))
    }

    #[test]
    fn normalize_provider_accepts_keyed_and_rejects_unknown() {
        assert_eq!(normalize_provider("Anthropic").unwrap(), "anthropic");
        assert_eq!(normalize_provider("  openai ").unwrap(), "openai");
        assert!(normalize_provider("copilot").is_err());
        assert!(normalize_provider("nope").is_err());
    }

    #[test]
    fn normalize_known_provider_accepts_legacy_gateway_and_rejects_copilot() {
        assert!(normalize_known_provider("Copilot").is_err());
        assert_eq!(normalize_known_provider("bodhi").unwrap(), "bodhi");
        assert_eq!(normalize_known_provider("anthropic").unwrap(), "anthropic");
        assert!(normalize_known_provider("nope").is_err());
    }

    #[test]
    fn set_key_and_model_preserve_the_other_field() {
        let mut config = default_config();
        set_provider_api_key(&mut config, "anthropic", "sk-ant-xyz").unwrap();
        set_provider_model(&mut config, "anthropic", "claude-x").unwrap();
        let a = config.providers().anthropic.as_ref().unwrap();
        assert_eq!(a.api_key, "sk-ant-xyz");
        assert_eq!(a.model.as_deref(), Some("claude-x"));

        // Setting the model again must not wipe the key.
        set_provider_model(&mut config, "anthropic", "claude-y").unwrap();
        let a = config.providers().anthropic.as_ref().unwrap();
        assert_eq!(a.api_key, "sk-ant-xyz");
        assert_eq!(a.model.as_deref(), Some("claude-y"));
    }

    #[test]
    fn credential_status_reflects_plaintext_and_encrypted() {
        let mut config = default_config();
        assert!(matches!(
            provider_credential_status(&config, "openai"),
            CredentialStatus::Missing
        ));
        set_provider_api_key(&mut config, "openai", "sk-openai").unwrap();
        assert!(matches!(
            provider_credential_status(&config, "openai"),
            CredentialStatus::Present
        ));
        assert!(matches!(
            provider_credential_status(&config, "copilot"),
            CredentialStatus::Unknown
        ));
    }

    #[test]
    fn mask_secret_hides_the_middle() {
        assert_eq!(mask_secret("abc"), "***");
        let m = mask_secret("sk-ant-1234567890");
        assert!(m.starts_with("sk-"));
        assert!(m.ends_with("chars)"));
        assert!(!m.contains("1234567890"));
    }

    #[test]
    fn config_set_conflicts_with_same_section_winner_from_its_read_revision() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x64; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("tools-skills.json");
        let mut winner = Vec::new();

        let error = run_config_set_before_persist(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            false,
            || {
                run_config_set(
                    "skills.disabled",
                    r#"["external-skill"]"#,
                    Some(data_dir.clone()),
                    false,
                )
                .unwrap();
                winner = std::fs::read(&path).unwrap();
            },
        )
        .unwrap_err();

        assert!(format!("{error:#}").contains("revision conflict"));
        assert_eq!(std::fs::read(path).unwrap(), winner);
        let reloaded = bamboo_config::ConfigFacade::open(&data_dir).unwrap();
        assert_eq!(reloaded.registry().tools_skills.snapshot().revision, 1);
        assert!(reloaded.effective_config().tools.disabled.is_empty());
        assert_eq!(
            reloaded.effective_config().skills.disabled,
            ["external-skill"]
        );
    }

    #[test]
    fn config_set_from_legacy_layout_preserves_the_modular_winner() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x6a; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        std::fs::write(
            data_dir.join("config.json"),
            serde_json::to_vec(&serde_json::json!({
                "provider": "openai",
                "provider_instances": {
                    "fixture": {"provider_type": "openai", "model": "fixture-model"}
                },
                "default_provider_instance": "fixture"
            }))
            .unwrap(),
        )
        .unwrap();
        run_config_set(
            "provider_instances.fixture.api_key",
            "synthetic-fixture-key",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();
        assert!(!bamboo_config::modular_authority_boundary_present(&data_dir).unwrap());

        let files = [
            "tools-skills.json",
            "providers.json",
            "model-policy.json",
            "credentials.json",
        ];
        let legacy_root = data_dir.join("config.json");
        let read_legacy_root = || {
            legacy_root
                .try_exists()
                .unwrap()
                .then(|| std::fs::read(&legacy_root).unwrap())
        };
        let mut winner_root = None;
        let mut winner = Vec::new();
        let result = run_config_set_before_persist(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            false,
            || {
                bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
                run_config_set(
                    "skills.disabled",
                    r#"["winner-skill"]"#,
                    Some(data_dir.clone()),
                    false,
                )
                .unwrap();
                winner = files
                    .iter()
                    .map(|name| std::fs::read(data_dir.join(name)).unwrap())
                    .collect();
                winner_root = read_legacy_root();
            },
        );
        assert!(
            read_legacy_root() == winner_root,
            "the legacy root must match the migration winner"
        );

        let reloaded = bamboo_config::ConfigFacade::open(&data_dir)
            .unwrap()
            .effective_config();
        assert_eq!(
            reloaded.skills.disabled,
            ["winner-skill"],
            "CLI result after layout activation was {result:?}",
        );
        assert!(reloaded.tools.disabled.is_empty());
        for (name, expected) in files.into_iter().zip(winner) {
            assert!(
                std::fs::read(data_dir.join(name)).unwrap() == expected,
                "{name}"
            );
        }
        let error = result.expect_err("a save prepared from the legacy layout must stop");
        assert!(format!("{error:#}").contains("configuration layout changed"));
    }

    #[test]
    fn config_set_rejects_a_stale_write_after_a_plain_file_edit() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x68; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("tools-skills.json");
        let mut winner = Vec::new();

        let error = run_config_set_before_persist(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            false,
            || {
                let mut editor: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                editor["skills"]["disabled"] = serde_json::json!(["external-skill"]);
                winner = serde_json::to_vec_pretty(&editor).unwrap();
                std::fs::write(&path, &winner).unwrap();
            },
        )
        .unwrap_err();

        assert!(matches!(
            error.downcast_ref::<bamboo_config::ConfigStoreError>(),
            Some(bamboo_config::ConfigStoreError::Conflict {
                expected: 0,
                actual: 1
            })
        ));
        assert_eq!(std::fs::read(path).unwrap(), winner);
    }

    #[test]
    fn config_set_unavailable_modular_authority_never_falls_back_to_legacy() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x69; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("tools-skills.json");
        let before = std::fs::read(&path).unwrap();
        let marker = data_dir.join(bamboo_config::SECTION_LAYOUT_FILE);
        std::fs::write(&marker, "{ corrupt").unwrap();

        assert!(run_config_set(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            false
        )
        .is_err());

        assert_eq!(std::fs::read(path).unwrap(), before);
        assert_eq!(std::fs::read(marker).unwrap(), b"{ corrupt");
        assert!(!data_dir.join("config.json").exists());
    }

    #[test]
    fn config_set_preserves_unrelated_section_winner() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x65; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("model-policy.json");
        let mut winner = Vec::new();

        run_config_set_before_persist(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            false,
            || {
                run_config_set(
                    "anthropic_model_mapping.mappings",
                    r#"{"sonnet":"external-model"}"#,
                    Some(data_dir.clone()),
                    false,
                )
                .unwrap();
                winner = std::fs::read(&path).unwrap();
            },
        )
        .unwrap();

        assert_eq!(std::fs::read(path).unwrap(), winner);
        let reloaded = bamboo_config::ConfigFacade::open(&data_dir).unwrap();
        assert_eq!(reloaded.registry().model_policy.snapshot().revision, 1);
        assert_eq!(reloaded.registry().tools_skills.snapshot().revision, 1);
        assert_eq!(
            reloaded.effective_config().disabled_tool_references(),
            BTreeSet::from(["bash".to_string()])
        );
    }

    #[test]
    fn config_set_modular_noop_preserves_same_section_winner() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x66; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("tools-skills.json");
        let mut winner = Vec::new();

        run_config_set_before_persist(
            "tools.disabled",
            "[]",
            Some(data_dir.clone()),
            false,
            || {
                run_config_set(
                    "skills.disabled",
                    r#"["external-skill"]"#,
                    Some(data_dir.clone()),
                    false,
                )
                .unwrap();
                winner = std::fs::read(&path).unwrap();
            },
        )
        .unwrap();

        assert_eq!(std::fs::read(path).unwrap(), winner);
        let reloaded = bamboo_config::ConfigFacade::open(&data_dir).unwrap();
        assert_eq!(reloaded.registry().tools_skills.snapshot().revision, 1);
    }

    #[test]
    fn config_set_modular_dry_run_does_not_persist_or_revise_sections() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x67; 32]);
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let path = data_dir.join("tools-skills.json");
        let before = std::fs::read(&path).unwrap();

        run_config_set_before_persist(
            "tools.disabled",
            r#"["bash"]"#,
            Some(data_dir.clone()),
            true,
            || panic!("a dry run must stop before persistence"),
        )
        .unwrap();

        assert_eq!(std::fs::read(path).unwrap(), before);
        let reloaded = bamboo_config::ConfigFacade::open(&data_dir).unwrap();
        assert_eq!(reloaded.registry().tools_skills.snapshot().revision, 0);
        assert!(!data_dir.join("config.json").exists());
    }

    #[test]
    fn config_set_generic_key_round_trips_to_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();

        run_config_set("server.port", "19999", Some(data_dir.clone()), false).unwrap();
        let raw = std::fs::read_to_string(data_dir.join("config.json")).unwrap();
        let root: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(root["server"]["port"], serde_json::json!(19999));

        // Unknown / mistyped keys are rejected without writing.
        assert!(run_config_set("server.prot", "1", Some(data_dir.clone()), false).is_err());
        assert!(
            run_config_set("server.port", "not-a-port", Some(data_dir.clone()), false).is_err()
        );
        let raw_after = std::fs::read_to_string(data_dir.join("config.json")).unwrap();
        let root: serde_json::Value = serde_json::from_str(&raw_after).unwrap();
        assert_eq!(root["server"]["port"], serde_json::json!(19999));
    }

    #[test]
    fn config_set_dry_run_writes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();

        run_config_set("server.port", "12001", Some(data_dir.clone()), true).unwrap();
        assert!(
            !data_dir.join("config.json").exists(),
            "--dry-run must not create/modify config.json"
        );
    }

    #[test]
    fn config_set_api_key_still_encrypted_at_rest() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();

        // Secret-aware arm writes through the isolated credential store.
        run_config_set(
            "providers.anthropic.api_key",
            "sk-ant-setupcli-secret",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();

        let raw = std::fs::read_to_string(data_dir.join("providers.json")).unwrap();
        assert!(
            !raw.contains("sk-ant-setupcli-secret"),
            "plaintext api_key must never reach disk"
        );
        let root: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            root["anthropic"]["credential_ref"],
            "provider.anthropic.api_key"
        );
        assert!(root["anthropic"].get("api_key_encrypted").is_none());
        let credentials = std::fs::read_to_string(data_dir.join("credentials.json")).unwrap();
        assert!(!credentials.contains("sk-ant-setupcli-secret"));

        // A follow-up generic set must keep the stored ciphertext intact.
        run_config_set(
            "providers.anthropic.model",
            "claude-x",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();
        let raw = std::fs::read_to_string(data_dir.join("providers.json")).unwrap();
        assert!(!raw.contains("sk-ant-setupcli-secret"));
        let root: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(root["anthropic"]["model"], "claude-x");
        assert_eq!(
            root["anthropic"]["credential_ref"],
            "provider.anthropic.api_key"
        );
        assert!(root["anthropic"].get("api_key_encrypted").is_none());

        let reloaded = Config::from_data_dir_without_env(Some(data_dir));
        assert_eq!(
            reloaded.providers().anthropic.as_ref().unwrap().api_key,
            "sk-ant-setupcli-secret",
            "the stored key must still decrypt after a generic set"
        );
    }

    #[test]
    fn config_set_notification_secret_uses_isolated_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();

        run_config_set(
            "notifications.ntfy.token",
            "ntfy-setupcli-secret",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();

        let raw = std::fs::read_to_string(data_dir.join("config.json")).unwrap();
        assert!(!raw.contains("ntfy-setupcli-secret"));
        assert!(!raw.contains("token_encrypted"));
        let root: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            root["notifications"]["ntfy"]["credential_ref"],
            "notification.ntfy.token"
        );
        assert_eq!(root["notifications"]["ntfy"]["configured"], true);
        let credentials = std::fs::read_to_string(data_dir.join("credentials.json")).unwrap();
        assert!(!credentials.contains("ntfy-setupcli-secret"));

        run_config_set(
            "notifications.ntfy.topic",
            "alerts",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();
        let reloaded = Config::from_data_dir_without_env(Some(data_dir));
        assert_eq!(reloaded.notifications.ntfy.topic, "alerts");
        assert_eq!(
            reloaded.notifications.ntfy.token.as_deref(),
            Some("ntfy-setupcli-secret")
        );
    }

    #[test]
    fn modular_notification_secret_uses_section_cas_and_preserves_external_metadata() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();
        let facade = bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let mut external = facade.effective_config();
        external.notifications.ntfy.enabled = true;
        external.notifications.ntfy.topic = "external-winner".to_string();
        external.notifications.bark.enabled = true;
        external.notifications.bark.device_key = Some("external-bark-secret".to_string());
        external.notifications.bark.configured = true;
        assert_eq!(
            bamboo_config::persist_notification_credential_transaction_at_revision(
                &data_dir,
                &mut external,
                &BTreeSet::from(["bark".to_string()]),
                0,
            )
            .unwrap(),
            1
        );

        let store = bamboo_config::CredentialStore::open(&data_dir);
        store
            .replace(
                bamboo_config::CredentialRef::parse("custom.cli.first").unwrap(),
                "unrelated-one",
                bamboo_config::CredentialSource::User,
                1,
            )
            .unwrap();
        store
            .replace(
                bamboo_config::CredentialRef::parse("custom.cli.second").unwrap(),
                "unrelated-two",
                bamboo_config::CredentialSource::User,
                2,
            )
            .unwrap();
        assert_eq!(store.revision().unwrap(), 3);

        run_config_set(
            "notifications.ntfy.token",
            "cli-section-cas-secret",
            Some(data_dir.clone()),
            false,
        )
        .unwrap();

        let exact = bamboo_config::read_exact_credential_section_snapshot(
            &data_dir,
            bamboo_config::SectionId::Notifications,
            Some(2),
        )
        .unwrap();
        assert_eq!(exact.credential_health.revision, 4);
        let committed_section = exact.section.clone();
        let mut committed = Config::default();
        exact.install_into(&mut committed);
        assert_eq!(committed.notifications.ntfy.topic, "external-winner");
        assert_eq!(
            committed.notifications.ntfy.token.as_deref(),
            Some("cli-section-cas-secret")
        );
        assert_eq!(
            committed.notifications.bark.device_key.as_deref(),
            Some("external-bark-secret")
        );
        for (reference, secret) in [
            ("custom.cli.first", "unrelated-one"),
            ("custom.cli.second", "unrelated-two"),
        ] {
            assert_eq!(
                store
                    .resolve(&bamboo_config::CredentialRef::parse(reference).unwrap())
                    .unwrap()
                    .unwrap()
                    .expose(),
                secret
            );
        }
        for path in [
            data_dir.join("notifications.json"),
            data_dir.join("credentials.json"),
            data_dir.join("config.json"),
        ] {
            if path.exists() {
                let raw = std::fs::read_to_string(path).unwrap();
                assert!(!raw.contains("cli-section-cas-secret"));
                assert!(!raw.contains("external-bark-secret"));
            }
        }

        let rejected = run_config_set(
            "notifications.ntfy.topic",
            "stale-cli-overwrite",
            Some(data_dir.clone()),
            false,
        );
        assert!(rejected.is_err());
        assert!(rejected.unwrap_err().to_string().contains("dedicated API"));
        let after = bamboo_config::read_exact_credential_section_snapshot(
            &data_dir,
            bamboo_config::SectionId::Notifications,
            None,
        )
        .unwrap();
        assert_eq!(after.section.revision, committed_section.revision);
        assert_eq!(after.section.data, committed_section.data);
    }

    #[test]
    fn modular_generic_cli_rejects_every_exact_credential_section_and_flattened_core_key() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();
        let mut seed = Config::default();
        seed.extra
            .insert("setup".to_string(), serde_json::json!({"completed": false}));
        seed.save_to_dir(data_dir.clone()).unwrap();
        bamboo_config::ConfigFacade::open_or_migrate(&data_dir).unwrap();
        let paths = [
            "core.json",
            "env.json",
            "notifications.json",
            "connect.json",
            "access-control.json",
            "credentials.json",
        ];
        let before = paths
            .iter()
            .map(|name| {
                (
                    *name,
                    std::fs::read(data_dir.join(name)).expect("section exists"),
                )
            })
            .collect::<BTreeMap<_, _>>();

        for (key, value) in [
            ("setup.completed", "true"),
            ("http_proxy", "http://cli-bypass.test:8080"),
            ("env_vars", "[]"),
            ("notifications.ntfy.topic", "cli-bypass"),
            (
                "connect",
                r#"{"platforms":[{"id":"cli-platform","type":"telegram","token_credential_ref":"connect.cli-platform.token","token_configured":true,"app_secret_configured":false,"allow_from":[],"admin_from":[]}]}"#,
            ),
            (
                "access_control",
                r#"{"password_enabled":true,"repair_required":false,"password_credential_ref":"access.root.password_verifier","password_configured":true}"#,
            ),
        ] {
            let error = run_config_set(key, value, Some(data_dir.clone()), false).unwrap_err();
            let message = error.to_string();
            assert!(
                message.contains("dedicated") || message.contains("revisioned env API"),
                "{key}: {message}"
            );
        }
        assert!(run_config_set("setup.completed", "true", Some(data_dir.clone()), true,).is_err());
        for (name, expected) in before {
            assert_eq!(
                std::fs::read(data_dir.join(name)).unwrap(),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn config_set_rejects_secret_paths_it_cannot_protect() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().to_path_buf();
        for (key, value) in [
            ("proxy_auth.username", "alice"),
            ("providers.anthropic.api_key_encrypted", "cipher"),
            ("provider_instances.nope.api_key", "sk-x"),
            (
                "cluster_fabric.nodes",
                r#"[{"id":"cli-bypass","label":"cli-bypass","placement":{"type":"local"}}]"#,
            ),
        ] {
            assert!(
                run_config_set(key, value, Some(data_dir.clone()), false).is_err(),
                "{key} must be refused"
            );
        }
        assert!(!data_dir.join("config.json").exists());

        for key in ["notifications.ntfy.token", "notifications.bark.device_key"] {
            assert!(
                run_config_set(key, "****...****", Some(data_dir.clone()), false).is_err(),
                "{key} must reject masks"
            );
        }
    }
}
