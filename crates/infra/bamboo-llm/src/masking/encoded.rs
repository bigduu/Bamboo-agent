//! Preserve the lexical representation of JSON carried in a wire string.
//! Only changed string values are re-encoded. A Value round trip would drop
//! duplicate keys, round large numbers and normalize untouched escapes.

use bamboo_config::KeywordMaskingConfig;

/// Fall back to the existing free-text scanner for non-JSON tool output or
/// incomplete arguments. No partially rewritten document escapes on failure.
pub(super) fn mask(text: &mut String, config: &KeywordMaskingConfig) {
    match rewrite(text, config) {
        Ok(Some(updated)) => *text = updated,
        Ok(None) => {}
        Err(_) => *text = config.apply_masking(text),
    }
}

/// Validate the whole document before using the colon after a string token to
/// distinguish keys. IgnoredAny skips nested values without constructing a tree.
fn rewrite(text: &str, config: &KeywordMaskingConfig) -> serde_json::Result<Option<String>> {
    serde_json::from_str::<serde::de::IgnoredAny>(text)?;
    let mut output = String::new();
    let mut copied = 0;
    let mut cursor = 0;
    while let Some(offset) = text[cursor..].find('"') {
        let start = cursor + offset;
        let mut tokens = serde_json::Deserializer::from_str(&text[start..]).into_iter::<String>();
        let value = tokens.next().expect("opening quote starts a JSON token")?;
        cursor = start + tokens.byte_offset();
        if text[cursor..].trim_start().starts_with(':') {
            continue;
        }
        let masked = config.apply_masking(&value);
        if masked != value {
            output.push_str(&text[copied..start]);
            output.push_str(&serde_json::to_string(&masked)?);
            copied = cursor;
        }
    }
    if copied == 0 {
        return Ok(None);
    }
    output.push_str(&text[copied..]);
    Ok(Some(output))
}
