use crate::services::model_mapping::ModelResolution;
use bamboo_config::model_mapping::AnthropicModelMapping;

pub(super) fn resolve_model(mapping: &AnthropicModelMapping, model: &str) -> ModelResolution {
    tracing::info!(
        "Resolving model '{}', available mappings: {:?}",
        model,
        mapping.mappings
    );

    let name = model.to_lowercase();
    let model_type = ["opus", "sonnet", "haiku"]
        .into_iter()
        .find(|key| name.contains(key));
    let resolution = ModelResolution::from_mapping(model, model_type, &mapping.mappings);
    match model_type {
        None => tracing::warn!(
            "No Anthropic model mapping found for '{model}', falling back to default model"
        ),
        Some(key) if resolution.mapped_model.is_empty() => tracing::warn!(
            "No mapping configured for model type '{key}', falling back to default model"
        ),
        Some(key) => tracing::info!(
            "Model '{model}' (type: {key}) mapped to '{}'",
            resolution.mapped_model
        ),
    }
    resolution
}

#[test]
fn keyword_priority_precedes_mapping_availability_and_position() {
    let mut mapping = AnthropicModelMapping::default();
    mapping.mappings.insert("haiku".into(), "light".into());
    mapping.mappings.insert("sonnet".into(), "standard".into());

    for (name, expected) in [("haiku-SONNET", "standard"), ("sonnet-Opus", "")] {
        let resolution = resolve_model(&mapping, name);
        assert_eq!(resolution.response_model, name);
        assert_eq!(resolution.mapped_model, expected);
    }
}
