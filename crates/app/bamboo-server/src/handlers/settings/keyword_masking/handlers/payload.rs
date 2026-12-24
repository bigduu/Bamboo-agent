use crate::handlers::settings::keyword_masking::types::ValidationError;
use serde_json::{json, Value};

pub(super) fn validation_success_payload() -> Value {
    json!({ "valid": true })
}

pub(super) fn validation_error_payload(errors: Vec<ValidationError>) -> Value {
    json!({
        "valid": false,
        "errors": errors
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validation_success_payload() {
        assert_eq!(validation_success_payload(), json!({"valid": true}));
    }

    #[test]
    fn test_validation_error_payload_with_multiple_errors() {
        let errors = [
            ValidationError {
                index: 1,
                message: "Invalid regex".into(),
            },
            ValidationError {
                index: 2,
                message: "Pattern too long".into(),
            },
        ];
        for len in 0..=errors.len() {
            let payload = validation_error_payload(errors[..len].to_vec());
            assert_eq!(payload, json!({"valid": false, "errors": &errors[..len]}));
        }
    }
}
