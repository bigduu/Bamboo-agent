use bamboo_config::keyword_masking::KeywordEntry;
use serde::{Deserialize, Serialize};

/// Response for keyword masking configuration.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct KeywordMaskingResponse {
    pub(super) entries: Vec<KeywordEntry>,
}

impl KeywordMaskingResponse {
    pub(super) fn new(entries: Vec<KeywordEntry>) -> Self {
        Self { entries }
    }
}

/// Validation error for keyword entries.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct ValidationError {
    pub(super) index: usize,
    pub(super) message: String,
}

pub(super) fn map_validation_errors(errors: Vec<(usize, String)>) -> Vec<ValidationError> {
    errors
        .into_iter()
        .map(|(idx, msg)| ValidationError {
            index: idx,
            message: msg,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keyword_masking_response_preserves_entries_on_the_wire() {
        let exact = json!({"pattern": "test", "match_type": "exact", "enabled": true});
        let regex = json!({"pattern": "[0-9]+", "match_type": "regex", "enabled": false});
        for entries in [vec![], vec![exact.clone()], vec![exact, regex]] {
            let wire = json!({"entries": entries});
            let response: KeywordMaskingResponse = serde_json::from_value(wire.clone()).unwrap();
            let rebuilt = KeywordMaskingResponse::new(response.entries);
            assert_eq!(serde_json::to_value(rebuilt).unwrap(), wire);
        }
    }

    #[test]
    fn map_validation_errors_preserves_order() {
        assert!(map_validation_errors(vec![]).is_empty());
        let message = "错误消息 🎯".repeat(100);
        let errors = map_validation_errors(vec![
            (1_000_000, message.clone()),
            (0, String::new()),
            (5, "Duplicate keyword".into()),
        ]);
        let wire = json!([
            {"index": 1_000_000, "message": message},
            {"index": 0, "message": ""},
            {"index": 5, "message": "Duplicate keyword"},
        ]);
        assert_eq!(serde_json::to_value(&errors).unwrap(), wire);
        assert_eq!(
            serde_json::from_value::<Vec<ValidationError>>(wire).unwrap(),
            errors
        );
    }
}
