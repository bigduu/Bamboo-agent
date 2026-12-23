//! One accepted agent request owns one short-lived reverse map. Neither the
//! table nor its entries implement Debug or Serialize. Never search old rounds.
use super::{activity::Counters, Activity};
use crate::{
    provider::{CompletionDiagnostics, LLMStream},
    LLMChunk,
};
use bamboo_config::{presets::Category, KeywordMaskingConfig};
use futures::{stream, StreamExt};
use std::{collections::HashMap, sync::Arc};

const MAX_VALUES: usize = 4096;
const MAX_BYTES: usize = 1024 * 1024;
const MAX_ALIAS: usize = 48;

struct Entry {
    original: String,
    category: Option<Category>,
}

pub(super) struct Table {
    values: HashMap<String, Entry>,
    bytes: usize,
    config: KeywordMaskingConfig,
    counters: Counters,
    key: ring::hmac::Key,
}

impl Table {
    pub(super) fn new(
        config: &KeywordMaskingConfig,
        counters: &Counters,
        key: &ring::hmac::Key,
    ) -> Option<Self> {
        let p = config.presets_v2.as_ref()?;
        (p.restore_replies || p.restore_file_paths).then(|| Self {
            values: HashMap::new(),
            bytes: 0,
            config: config.clone(),
            counters: counters.clone(),
            key: key.clone(),
        })
    }

    pub(super) fn insert(&mut self, alias: String, original: &str, category: Option<Category>) {
        let p = self.config.presets_v2.as_ref().unwrap();
        if category == Some(Category::Credential)
            || (!p.restore_replies
                && !matches!(category, Some(Category::Path | Category::Username)))
            || original.is_empty()
            || original.len() > 4096
            || self.values.len() >= MAX_VALUES
            || self.bytes + original.len() > MAX_BYTES
            || self.values.contains_key(&alias)
        {
            return;
        }
        self.bytes += original.len();
        self.values.insert(
            alias,
            Entry {
                original: original.into(),
                category,
            },
        );
    }

    fn verifies(&self, original: &str, wire: &str) -> bool {
        super::Scan::verifies(&self.config, &self.key, original, wire)
    }
}

/// A consumed request's response filter. With no owner opt-in this is a no-op.
#[derive(Default)]
pub struct Restore(Option<Arc<Table>>);

impl CompletionDiagnostics {
    /// Borrow the map for visible text only. The loop takes it for file
    /// arguments once it has the actual tool executor and complete calls.
    pub fn masking_stream(&self, source: LLMStream) -> LLMStream {
        Restore(self.masking_conversation.as_ref().and_then(|s| s.current())).stream(source)
    }

    pub fn take_masking_restore(&self) -> Restore {
        Restore(
            self.masking_conversation
                .as_ref()
                .and_then(|scope| scope.take()),
        )
    }
}

impl Restore {
    pub fn stream(&self, source: LLMStream) -> LLMStream {
        let Some(table) = self.0.as_ref().filter(|t| {
            !t.values.is_empty() && t.config.presets_v2.as_ref().unwrap().restore_replies
        }) else {
            return source;
        };
        let mut decoder = Decoder {
            table: table.clone(),
            pending: String::new(),
            context: String::new(),
            buffering: false,
            passthrough: false,
        };
        let chunks = source.map(Some).chain(stream::once(async { None }));
        Box::pin(chunks.flat_map(move |chunk| {
            let mut output = Vec::with_capacity(2);
            match chunk {
                Some(Ok(LLMChunk::Token(token))) => {
                    let visible = decoder.push(&token, false);
                    output.push(Ok(if visible.is_empty() {
                        LLMChunk::TransportActivity
                    } else {
                        LLMChunk::Token(visible)
                    }));
                }
                other => {
                    if matches!(other, None | Some(Ok(LLMChunk::Done) | Err(_))) {
                        let tail = decoder.push("", true);
                        if !tail.is_empty() {
                            output.push(Ok(LLMChunk::Token(tail)));
                        }
                    }
                    output.extend(other);
                }
            }
            stream::iter(output)
        }))
    }

    /// Run only after all indexed deltas have been assembled and before
    /// validation, permission checks and tool dispatch. Never edit shell text.
    pub fn tool_arguments(&self, name: &str, args: &mut String) {
        let Some(table) = self.0.as_ref().filter(|t| {
            !t.values.is_empty() && t.config.presets_v2.as_ref().unwrap().restore_file_paths
        }) else {
            return;
        };
        let key = match name {
            "Read" | "Edit" | "Write" => "file_path",
            "Glob" => "path",
            _ => return,
        };
        // Borrow the original JSON token. Preserve every other byte, including
        // duplicate unrelated keys, escapes and large numeric literals.
        #[derive(serde::Deserialize)]
        struct Args<'a> {
            #[serde(borrow)]
            file_path: Option<&'a serde_json::value::RawValue>,
            #[serde(borrow)]
            path: Option<&'a serde_json::value::RawValue>,
        }
        if !args.trim_start().starts_with('{') {
            return;
        }
        let Ok(fields) = serde_json::from_str::<Args>(args) else {
            return;
        };
        let Some(raw) = (if key == "file_path" {
            fields.file_path
        } else {
            fields.path
        }) else {
            return;
        };
        let raw = raw.get();
        let Ok(path) = serde_json::from_str::<String>(raw) else {
            return;
        };
        if path.len() > 16384 {
            return;
        }
        let mut result = String::new();
        let mut changed = 0;
        for segment in path.split_inclusive(['/', '\\']) {
            let part = segment.trim_end_matches(['/', '\\']);
            if let Some(entry) = table.values.get(part).filter(|e| {
                matches!(e.category, Some(Category::Path | Category::Username))
                    && !matches!(e.original.as_str(), "." | "..")
                    && !e.original.contains(['/', '\\'])
                    && !e.original.contains(char::is_control)
            }) {
                changed += 1;
                result.push_str(&entry.original);
                result.push_str(&segment[part.len()..]);
            } else {
                result.push_str(segment);
            }
            if result.len() > 16384 || changed > 32 {
                return;
            }
        }
        if changed == 0 || !table.verifies(&result, &path) {
            return;
        }
        let start = raw.as_ptr() as usize - args.as_ptr() as usize;
        let replacement = serde_json::to_string(&result).expect("JSON string");
        args.replace_range(start..start + raw.len(), &replacement);
        table.counters.add(Activity {
            restored_tool_arguments: changed,
            ..Activity::default()
        });
    }
}

struct Decoder {
    table: Arc<Table>,
    pending: String,
    context: String,
    buffering: bool,
    passthrough: bool,
}

impl Decoder {
    // Stream ordinary text immediately. Once a real alias appears, withhold the
    // suffix until it can be checked as a whole. Never block transport events.
    fn push(&mut self, token: &str, final_chunk: bool) -> String {
        if self.passthrough {
            return token.to_owned();
        }
        if self.context.len() + self.pending.len() + token.len() > MAX_BYTES {
            self.passthrough = true;
            let mut out = std::mem::take(&mut self.pending);
            out.push_str(token);
            return out;
        }
        self.pending.push_str(token);
        if final_chunk {
            self.passthrough = true;
            return self
                .finish()
                .unwrap_or_else(|| std::mem::take(&mut self.pending));
        }
        if self.buffering {
            return String::new();
        }
        let mut rest = self.pending.as_str();
        while let Some(at) = rest.find('[') {
            rest = &rest[at..];
            if let Some(alias) = alias_at(rest) {
                if self.table.values.contains_key(alias) {
                    self.buffering = true;
                    break;
                }
            } else if rest.len() < MAX_ALIAS
                && rest[1..]
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                break;
            }
            rest = &rest[1..];
        }
        let retained = if rest.starts_with('[') { rest.len() } else { 0 };
        let visible: String = self
            .pending
            .drain(..self.pending.len() - retained)
            .collect();
        self.context.push_str(&visible);
        visible
    }

    fn finish(&self) -> Option<String> {
        let mut result = self.context.clone();
        let mut rest = self.pending.as_str();
        let mut count = 0;
        while let Some(at) = rest.find('[') {
            result.push_str(&rest[..at]);
            rest = &rest[at..];
            if let Some((alias, entry)) =
                alias_at(rest).and_then(|a| self.table.values.get(a).map(|e| (a, e)))
            {
                result.push_str(&entry.original);
                if result.len() > MAX_BYTES {
                    return None;
                }
                count += 1;
                rest = &rest[alias.len()..];
            } else {
                result.push('[');
                rest = &rest[1..];
            }
        }
        result.push_str(rest);
        // Never inject into a Markdown image, URL, reference or HTML payload.
        if count == 0
            || result.len() > MAX_BYTES
            || result.contains("![")
            || result.contains("](")
            || result.contains("]:")
            || result.contains("//")
            || result.contains('<')
        {
            return None;
        }
        let wire = format!("{}{}", self.context, self.pending);
        if !self.table.verifies(&result, &wire) {
            return None;
        }
        self.table.counters.add(Activity {
            restored_text: count,
            ..Activity::default()
        });
        Some(result.split_off(self.context.len()))
    }
}

fn alias_at(text: &str) -> Option<&str> {
    let end = text
        .as_bytes()
        .iter()
        .take(MAX_ALIAS)
        .position(|&b| b == b']')?;
    Some(&text[..=end])
}

#[cfg(test)]
mod tests;
