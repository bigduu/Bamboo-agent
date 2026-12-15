use bamboo_llm::Config;
use serde_json::Value;

pub(super) fn redact_provider_entry(name: &str, provider_cfg: &mut Value, config: &Config) {
    let Some(provider_obj) = provider_cfg.as_object_mut() else {
        return;
    };

    provider_obj.remove("credential_ref");
    super::credential_status(
        provider_obj,
        "api_key",
        provider_is_configured(name, config),
    );
}

fn provider_is_configured(name: &str, config: &Config) -> bool {
    match name {
        "openai" => config
            .providers()
            .openai
            .as_ref()
            .is_some_and(|c| !c.api_key.trim().is_empty()),
        "anthropic" => config
            .providers()
            .anthropic
            .as_ref()
            .is_some_and(|c| !c.api_key.trim().is_empty()),
        "gemini" => config
            .providers()
            .gemini
            .as_ref()
            .is_some_and(|c| !c.api_key.trim().is_empty()),
        "bodhi" => config
            .providers()
            .bodhi
            .as_ref()
            .is_some_and(|c| !c.api_key.trim().is_empty()),
        _ => false,
    }
}
