//! Request-local policy evaluation. Only an explicitly authorized agent round
//! can consume a reverse map. Reports and previews never carry that capability.
use super::{mask_value, Context};
use super::{restore::Table, Activity};
use crate::provider::{current_completion_diagnostics, LLMError};
use bamboo_config::{
    presets::{Action, Category},
    KeywordMaskingConfig, MaskingPreviewError,
};
use ring::{hmac, rand::SystemRandom};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// A new provider instance, including a policy reload, starts a new key lifetime.
#[derive(Default)]
pub(crate) struct ProviderMasking {
    pub(crate) config: KeywordMaskingConfig,
    pub(crate) activity: super::activity::Counters,
    key: Option<hmac::Key>,
}

impl From<KeywordMaskingConfig> for ProviderMasking {
    fn from(config: KeywordMaskingConfig) -> Self {
        let key = config
            .presets_v2
            .as_ref()
            .and_then(|_| hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new()).ok());
        Self {
            config,
            key,
            activity: Default::default(),
        }
    }
}

/// Only the engine can supply the admitted conversation incarnation. Correlation
/// IDs on public provider calls do not grant a shared placeholder scope.
#[derive(Clone)]
pub(crate) struct Conversation {
    scope: [u8; 32],
    response: Arc<Mutex<Option<Arc<Table>>>>,
}

impl Conversation {
    pub(crate) fn new(session: &bamboo_domain::Session) -> Self {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new();
        digest.update(session.created_at.timestamp_micros().to_be_bytes());
        digest.update(session.id.as_bytes());
        Self {
            scope: digest.finalize().into(),
            response: Default::default(),
        }
    }

    pub(super) fn current(&self) -> Option<Arc<Table>> {
        self.response
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn take(&self) -> Option<Arc<Table>> {
        self.response
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

impl std::fmt::Debug for Conversation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Conversation")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Hold {
    SensitiveValue,
    UncheckedMedia,
    UnsupportedDocument,
    Unavailable,
}

pub const MEDIA_HOLD: &str = "Outbound privacy policy held uninspected media before dispatch.";
pub const VISION_HOLD:&str="Outbound privacy policy held the Vision request before dispatch. No description was sent to the main model.";

pub fn is_hold(err: &LLMError) -> bool {
    matches!(err,LLMError::RequestFailed(message) if [Hold::SensitiveValue, Hold::UncheckedMedia,Hold::UnsupportedDocument,Hold::Unavailable].iter().any(|h| h.message()==message))
}

impl Hold {
    fn error(self) -> LLMError {
        if let Some(diagnostics) = current_completion_diagnostics() {
            diagnostics.mark_privacy_held();
        }
        LLMError::RequestFailed(self.message().into())
    }

    fn message(self) -> &'static str {
        match self {
            Self::SensitiveValue => {
                "Outbound privacy policy blocked a matching value before dispatch."
            }
            Self::UncheckedMedia => MEDIA_HOLD,
            Self::UnsupportedDocument => {
                "Outbound privacy policy held unsupported structured content before dispatch."
            }
            Self::Unavailable => {
                "Outbound privacy policy could not be evaluated. Request held locally."
            }
        }
    }
}

#[derive(Default)]
pub struct Report {
    pub counts: BTreeMap<Category, usize>,
    pub replacements: usize,
    pub hold: Option<Hold>,
}

pub struct Preview {
    pub text: Option<String>,
    pub report: Report,
}

pub(super) struct Scan<'a> {
    config: &'a KeywordMaskingConfig,
    key: Option<hmac::Key>,
    preview: bool,
    report: Report,
    activity: Activity,
    table: Option<Table>,
}

impl ProviderMasking {
    pub(crate) fn apply(
        &self,
        body: &mut Value,
        endpoint: &str,
        model: &str,
    ) -> Result<(), LLMError> {
        let conversation = current_completion_diagnostics()
            .filter(|d| d.is_agent_round())
            .and_then(|d| d.masking_conversation);
        // Retries replace the previous candidate even when the new request is held.
        if let Some(scope) = &conversation {
            scope.take();
        }
        if !self.config.active() {
            return Ok(());
        }
        let key = if let Some(presets) = self.config.presets_v2.as_ref() {
            if presets.validate().is_err() {
                return Err(Hold::Unavailable.error());
            }
            let mut scoped = hmac::Context::with_key(
                self.key.as_ref().ok_or_else(|| Hold::Unavailable.error())?,
            );
            for part in [endpoint.as_bytes(), model.as_bytes()] {
                scoped.update(&(part.len() as u64).to_be_bytes());
                scoped.update(part);
            }
            if let Some(scope) = &conversation {
                scoped.update(&scope.scope);
            } else {
                scoped.update(uuid::Uuid::new_v4().as_bytes());
            }
            Some(hmac::Key::new(hmac::HMAC_SHA256, scoped.sign().as_ref()))
        } else {
            None
        };
        let mut scan = Scan {
            config: &self.config,
            preview: false,
            activity: Activity::default(),
            table: conversation
                .as_ref()
                .and_then(|_| Table::new(&self.config, &self.activity, key.as_ref()?)),
            key,
            report: Report::default(),
        };
        mask_value(body, &mut scan, Context::Root);
        if let Some(reason) = scan.report.hold {
            return Err(reason.error());
        }
        if scan.activity.requests != 0 {
            self.activity.add(scan.activity);
            if let Some(scope) = conversation {
                *scope.response.lock().unwrap_or_else(|e| e.into_inner()) =
                    scan.table.map(Arc::new);
            }
        }
        if let Some(p) = &self.config.presets_v2 {
            for (category, count) in scan.report.counts {
                if p.actions.get(&category) == Some(&Action::Warn) {
                    tracing::warn!(?category, count, "Outbound privacy warning");
                }
            }
        }
        Ok(())
    }
}

/// Preview keys are fresh for each request. Preview cannot be used to match
/// a token seen on a model or a different Host.
pub fn preview(config: &KeywordMaskingConfig, text: &str) -> Result<Preview, MaskingPreviewError> {
    if text.len() > 4096 {
        return Err(MaskingPreviewError::TooLarge);
    }
    let key = hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new())
        .map_err(|_| MaskingPreviewError::InvalidRule)?;
    let mut scan = Scan {
        config,
        key: Some(key),
        preview: true,
        activity: Activity::default(),
        table: None,
        report: Report::default(),
    };
    let value = scan.transform(None, text)?;
    Ok(Preview {
        text: scan.report.hold.is_none().then_some(value),
        report: scan.report,
    })
}

impl<'a> Scan<'a> {
    /// Confirm that replay of the *whole* restored value would reproduce the
    /// exact model bytes. Partial probes are unsafe for anchored regexes,
    /// adjacent aliases and context-dependent detectors. No counter updates.
    pub(super) fn verifies(
        config: &'a KeywordMaskingConfig,
        key: &hmac::Key,
        original: &str,
        wire: &str,
    ) -> bool {
        let mut scan = Self {
            config,
            key: Some(key.clone()),
            preview: false,
            table: Table::new(config, &Default::default(), key),
            report: Default::default(),
            activity: Default::default(),
        };
        scan.transform(None, original)
            .is_ok_and(|text| text == wire && !scan.stopped())
    }

    pub(super) fn stopped(&self) -> bool {
        self.report.hold.is_some()
    }
    pub(super) fn unsupported(&mut self, reason: Hold) {
        if self.config.presets_v2.as_ref().is_some_and(|p| p.strict) {
            self.report.hold.get_or_insert(reason);
        }
    }
    pub(super) fn apply_masking(&mut self, text: &str) -> String {
        self.apply_field(None, text)
    }
    pub(super) fn apply_field(&mut self, field: Option<&str>, text: &str) -> String {
        if self.stopped() {
            return text.to_owned();
        }
        self.transform(field, text).unwrap_or_else(|_| {
            self.report.hold = Some(Hold::Unavailable);
            text.to_owned()
        })
    }
    fn transform(
        &mut self,
        field: Option<&str>,
        text: &str,
    ) -> Result<String, MaskingPreviewError> {
        let Some(p) = &self.config.presets_v2 else {
            return if self.preview {
                let manual = self.config.preview_masking(text)?;
                self.report.replacements += manual.replacements;
                Ok(manual.text)
            } else {
                let manual = self.config.legacy_wire_masking(text);
                self.activity.record("MANUAL", manual.replacements);
                Ok(manual.text)
            };
        };
        let findings = p
            .detect_field(field, text)
            .map_err(|_| MaskingPreviewError::InvalidRule)?;
        for (category, count) in findings.counts {
            *self.report.counts.entry(category).or_default() += count;
        }
        if findings.blocked {
            self.report.hold = Some(Hold::SensitiveValue);
            return Ok(String::new());
        }
        let limit = if self.preview {
            16 * 1024
        } else {
            text.len().saturating_add(4 * 1024 * 1024)
        };
        let render = |text: &str,
                      masks: &[bamboo_config::presets::Detection]|
         -> Result<String, MaskingPreviewError> {
            let mut masked = String::new();
            let mut copied = 0;
            for detection in masks {
                let key = self.key.as_ref().ok_or(MaskingPreviewError::InvalidRule)?;
                let label = detection.category.label();
                masked.push_str(&text[copied..detection.range.start]);
                masked.push_str(&alias(key, label, &text[detection.range.clone()]));
                copied = detection.range.end;
                if masked.len() > limit {
                    return Err(MaskingPreviewError::TooLarge);
                }
            }
            masked.push_str(&text[copied..]);
            if masked.len() > limit {
                return Err(MaskingPreviewError::TooLarge);
            }
            Ok(masked)
        };
        let masked = render(text, &findings.masks)?;
        self.report.replacements += findings.masks.len();
        let rules = |value: &str| {
            if self.preview {
                self.config.bounded_masking(value, limit)
            } else {
                self.config.bounded_wire_masking(value, limit)
            }
        };
        let mut output = masked;
        let mut combined = false;
        if !self.config.entries.is_empty() {
            // Keep ordered manual semantics and the existing overlap safeguard.
            let manual = rules(text)?;
            self.report.replacements += manual.replacements;
            if manual.replacements > 0 {
                let one_way = if findings.masks.is_empty() {
                    manual.text
                } else {
                    combined = true;
                    let after_manual = p
                        .detect_field(field, &manual.text)
                        .map_err(|_| MaskingPreviewError::InvalidRule)?;
                    let applied = rules(&output)?.text;
                    if applied != render(&manual.text, &after_manual.masks)? {
                        self.activity.record("MANUAL", 1);
                        return Ok("[MASKED]".to_owned());
                    }
                    applied
                };
                self.activity.record("MANUAL", manual.replacements);
                output = if p.restore_replies && self.table.is_some() {
                    self.manual_aliases(&output, one_way, limit)?
                } else {
                    one_way
                };
            }
        }
        for hit in &findings.masks {
            self.activity.record(hit.category.label(), 1);
            if let Some(table) = &mut self.table {
                let value = &text[hit.range.clone()];
                let token = alias(self.key.as_ref().unwrap(), hit.category.label(), value);
                if !combined || output.contains(&token) {
                    table.insert(token, value, Some(hit.category));
                }
            }
        }
        Ok(output)
    }

    fn manual_aliases(
        &mut self,
        text: &str,
        one_way: String,
        limit: usize,
    ) -> Result<String, MaskingPreviewError> {
        let Some(ranges) = self.config.original_mask_ranges(text) else {
            return Ok(one_way);
        };
        let mut check = String::new();
        let mut result = String::new();
        let mut copied = 0;
        let mut originals = Vec::new();
        for range in ranges {
            let prefix = &text[copied..range.start];
            let value = &text[range.clone()];
            let token = alias(self.key.as_ref().unwrap(), "MANUAL", value);
            check.push_str(prefix);
            check.push_str("[MASKED]");
            result.push_str(prefix);
            result.push_str(&token);
            if result.len() > limit {
                return Ok(one_way);
            }
            originals.push((token, value));
            copied = range.end;
        }
        check.push_str(&text[copied..]);
        result.push_str(&text[copied..]);
        if check != one_way || result.len() > limit {
            return Ok(one_way);
        }
        for (token, value) in originals {
            self.table.as_mut().unwrap().insert(token, value, None);
        }
        Ok(result)
    }
}

fn alias(key: &hmac::Key, label: &str, value: &str) -> String {
    let mut context = hmac::Context::with_key(key);
    context.update(label.as_bytes());
    context.update(&[0]);
    context.update(value.as_bytes());
    let token = hex::encode(&context.sign().as_ref()[..12]);
    format!("[{label}_{token}]")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use bamboo_config::KeywordEntry;
    use bamboo_domain::Session;
    use serde_json::json;

    fn policy() -> KeywordMaskingConfig {
        serde_json::from_value(json!({"presets_v2":{"actions":{"email":"mask","credential_mode":"block","path":"mask","person":"warn"},"strict":true}})).unwrap()
    }

    async fn masked(provider: &ProviderMasking, session: &Session, model: &str) -> String {
        let mut body = json!({"messages":[{"role":"user","content":"demo@example.invalid demo@example.invalid other@example.invalid"}]});
        let diagnostics =
            CompletionDiagnostics::for_agent_round(None).with_masking_conversation(session);
        scope_completion_diagnostics(diagnostics, async {
            provider.apply(&mut body, "chat", model).unwrap()
        })
        .await;
        body["messages"][0]["content"].as_str().unwrap().into()
    }

    #[tokio::test]
    async fn masking_token_scope_is_bound_to_incarnation_route_and_runtime() {
        let p = ProviderMasking::from(policy());
        let session = Session::new("example-session", "demo");
        let first = masked(&p, &session, "demo").await;
        let fields = first.split_whitespace().collect::<Vec<_>>();
        assert_eq!(fields.len(), 3);
        assert!(fields[0].starts_with("[EMAIL_"));
        assert_eq!(fields[0], fields[1]);
        assert_ne!(fields[1], fields[2]);
        assert_eq!(first, masked(&p, &session, "demo").await);
        assert_ne!(first, masked(&p, &session, "other").await);
        let mut other = session.clone();
        other.id = "another".into();
        assert_ne!(first, masked(&p, &other, "demo").await);
        other.id = session.id.clone();
        other.created_at += chrono::Duration::seconds(1);
        assert_ne!(first, masked(&p, &other, "demo").await);
        assert_ne!(
            first,
            masked(&ProviderMasking::from(policy()), &session, "demo").await
        );
        let isolated = || {
            preview(&policy(), "demo@example.invalid")
                .unwrap()
                .text
                .unwrap()
        };
        assert_ne!(fields[0], isolated());
        assert_ne!(isolated(), isolated());
    }

    #[test]
    fn masking_blocks_before_overlapping_rules_and_reports_no_original_values() {
        let mut config = policy();
        config.entries.push(KeywordEntry::exact("password"));
        let check = preview(&config, "password=demo@example.invalid").unwrap();
        assert_eq!(check.report.hold, Some(Hold::SensitiveValue));
        assert!(check.text.is_none());
        assert_eq!(check.report.counts[&Category::Email], 1);
        assert_eq!(check.report.counts[&Category::Credential], 1);
        let check = preview(&config, "姓名：林小青").unwrap();
        assert_eq!(check.report.counts[&Category::Person], 1);
        assert_eq!(check.text.as_deref(), Some("姓名：林小青"));
        config.entries = vec![KeywordEntry::exact("demo@example.invalid internal")];
        let check = preview(&config, "demo@example.invalid internal").unwrap();
        assert_eq!(check.text.as_deref(), Some("[MASKED]"));
    }

    #[test]
    fn masking_credential_fields_in_decoded_and_native_tool_documents() {
        let p = ProviderMasking::from(policy());
        for mut body in [
            json!({"input":[{"type":"function_call","arguments":r#"{"pass\u0077ord":"demo value"}"#}]}),
            json!({"contents":[{"parts":[{"functionCall":{"name":"tool","args":{"nested":{"api_key":"demo value"}}}}]}]}),
            json!({"messages":[{"role":"assistant","content":[{"type":"tool_use","input":{"access-token":"demo value"}}]}]}),
        ] {
            assert!(is_hold(&p.apply(&mut body, "test", "demo").unwrap_err()));
        }
        let mut body = json!({"input":[{"type":"function_call","arguments":r#"{"password":null,"key":"plain"}"#}]});
        p.apply(&mut body, "test", "demo").unwrap();
    }

    #[test]
    fn masking_combined_manual_and_preset_preview_respects_output_budget() {
        let mut config = policy();
        config.entries.push(KeywordEntry::exact("extra"));
        let sample = format!("{} /Users/demo/file.rs extra", "a".repeat(4065));
        let result = preview(&config, &sample).unwrap();
        let text = result.text.unwrap();
        assert!(text.contains("/Users/[PATH_") && text.ends_with("]/file.rs [MASKED]"));
    }

    #[test]
    fn masking_paths_in_tool_documents_and_holding_incomplete_arguments() {
        let p = ProviderMasking::from(policy());
        let mut body = json!({"input":[{"type":"function_call","arguments":r#"{"name":"C:\\Users\\demo_user\\code.rs"}"#}]});
        p.apply(&mut body, "responses", "demo").unwrap();
        let args: Value =
            serde_json::from_str(body["input"][0]["arguments"].as_str().unwrap()).unwrap();
        assert!(args["name"]
            .as_str()
            .unwrap()
            .starts_with(r"C:\Users\[PATH_"));
        assert!(args["name"].as_str().unwrap().ends_with(r"]\code.rs"));
        body["input"][0]["arguments"] = json!("{invalid");
        assert!(is_hold(
            &p.apply(&mut body, "responses", "demo").unwrap_err()
        ));
    }
}
