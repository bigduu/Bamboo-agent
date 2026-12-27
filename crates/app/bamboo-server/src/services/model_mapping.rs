use std::collections::HashMap;

#[derive(Clone)]
pub struct ModelResolution {
    pub mapped_model: String,
    pub response_model: String,
}

impl ModelResolution {
    pub(crate) fn from_mapping(
        model: &str,
        model_type: Option<&str>,
        mappings: &HashMap<String, String>,
    ) -> Self {
        let mapped = model_type
            .and_then(|key| mappings.get(key))
            .filter(|value| !value.trim().is_empty());
        Self {
            mapped_model: mapped.cloned().unwrap_or_default(),
            response_model: model.to_owned(),
        }
    }
}
