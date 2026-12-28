use bamboo_config::model_mapping::GeminiModelMapping;

pub use super::model_mapping::ModelResolution;

/// Resolve a Gemini model name to the actual backend model.
pub fn resolve_model(mapping: &GeminiModelMapping, gemini_model: &str) -> ModelResolution {
    tracing::info!(
        "Resolving Gemini model '{}', available mappings: {:?}",
        gemini_model,
        mapping.mappings
    );

    let name = gemini_model.to_lowercase();
    let version_15 = name.contains("1.5");
    let model_type = if name.contains("ultra") {
        Some("ultra")
    } else if name.contains("flash") {
        Some(if version_15 { "flash-1.5" } else { "flash" })
    } else if name.contains("pro") {
        Some(if version_15 { "pro-1.5" } else { "pro" })
    } else {
        None
    };
    let resolution = ModelResolution::from_mapping(gemini_model, model_type, &mapping.mappings);
    match model_type {
        None => tracing::warn!(
            "No Gemini model mapping found for '{gemini_model}', falling back to default model"
        ),
        Some(key) if resolution.mapped_model.is_empty() => tracing::warn!(
            "No mapping configured for model type '{key}', falling back to default model"
        ),
        Some(key) => tracing::info!(
            "Model '{gemini_model}' (type: {key}) mapped to '{}'",
            resolution.mapped_model
        ),
    }
    resolution
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_requested_name_and_uses_only_the_most_specific_mapping() {
        let mut mapping = GeminiModelMapping::default();
        for (key, value) in [
            ("ultra", "u"),
            ("flash-1.5", " f "),
            ("flash", "  "),
            ("pro", "p"),
        ] {
            mapping.mappings.insert(key.into(), value.into());
        }
        for (name, expected) in [
            ("ULTRA-1.5-flash", "u"),
            ("gemini-1.5-Pro-FLASH", " f "),
            ("gemini-1.5-pro", ""),
            ("flash-pro", ""),
            ("gemini-pro", "p"),
            ("unknown", ""),
        ] {
            let resolved = resolve_model(&mapping, name);
            assert_eq!(resolved.mapped_model, expected, "{name}");
            assert_eq!(resolved.response_model, name);
        }
    }
}
