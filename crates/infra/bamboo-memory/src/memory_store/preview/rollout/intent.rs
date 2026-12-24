use super::super::MAX_MEMORY_QUERY_CHARS;

/// A trusted host assigns one lane per operation and supplies equivalent names
/// for each role. A nonempty context list requires an explicit context.
///
/// The parser accepts one complete imperative. English uses action, object,
/// for/to/on, purpose, and optionally in/at/during/under plus context.
/// Chinese accepts 导出账本给收货处 or 为收货处导出账本, with 在 plus
/// context before the action. Unsupported or ambiguous phrasing abstains.
///
/// ```
/// use bamboo_memory::memory_store::SkillIntent;
/// let intent = SkillIntent {
///     lane: "shipping",
///     actions: &["export", "导出"],
///     objects: &["ledger", "账本"],
///     purposes: &["receiving", "intake team", "收货处"],
///     contexts: &["staging", "测试环境"],
/// };
/// assert!(intent.matches("Export the ledger for the intake team in staging."));
/// assert!(intent.matches("请在测试环境导出账本给收货处。"));
/// assert!(!intent.matches("Export the ledger for receiving."));
/// ```
pub struct SkillIntent<'a> {
    pub lane: &'a str,
    pub actions: &'a [&'a str],
    pub objects: &'a [&'a str],
    pub purposes: &'a [&'a str],
    pub contexts: &'a [&'a str],
}

fn role<'a>(text: &'a str, aliases: &[&str], spaced: bool) -> Option<&'a str> {
    aliases
        .iter()
        .filter_map(|alias| {
            let rest = text.strip_prefix(&alias.to_lowercase())?;
            if spaced && !rest.is_empty() {
                rest.strip_prefix(' ')
            } else {
                Some(rest)
            }
        })
        .min_by_key(|suffix| suffix.len())
}

fn noun(text: &str) -> &str {
    role(text, &["the", "this", "these"], true).unwrap_or(text)
}

impl SkillIntent<'_> {
    pub fn matches(&self, request: &str) -> bool {
        if request.chars().nth(MAX_MEMORY_QUERY_CHARS).is_some() {
            return false;
        }
        let text = request
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase();
        let text = text.strip_suffix(['.', '。', '!', '！']).unwrap_or(&text);
        if text.split_whitespace().any(|word| {
            matches!(
                word,
                "and" | "or" | "not" | "no" | "never" | "without" | "instead" | "except"
            )
        }) || text.contains(['不', '别', '勿', '或', '和', '与', '、'])
        {
            return false;
        }
        let mut names = std::collections::HashSet::new();
        for aliases in [self.actions, self.objects, self.purposes, self.contexts] {
            for alias in aliases {
                if alias.trim().is_empty() || !names.insert(alias.to_lowercase()) {
                    return false;
                }
            }
        }
        self.english(text) == Some("") || self.chinese(text) == Some("")
    }

    fn english<'a>(&self, text: &'a str) -> Option<&'a str> {
        let text = text.strip_prefix("please ").unwrap_or(text);
        let text = role(text, self.actions, true)?;
        let text = role(noun(text), self.objects, true)?;
        let text = role(text, &["for", "to", "on"], true)?;
        let text = role(noun(text), self.purposes, true)?;
        if self.contexts.is_empty() {
            return Some(match text {
                "today" | "now" => "",
                _ => text,
            });
        }
        let text = role(text, &["in", "at", "under", "during"], true)?;
        role(noun(text), self.contexts, true)
    }

    fn chinese<'a>(&self, text: &'a str) -> Option<&'a str> {
        let mut text = text.strip_prefix('请').unwrap_or(text);
        if !self.contexts.is_empty() {
            text = role(text.strip_prefix('在')?, self.contexts, false)?;
        }
        if let Some(rest) = text.strip_prefix('为') {
            text = role(rest, self.purposes, false)?;
            text = role(text, self.actions, false)?;
            return role(text, self.objects, false);
        }
        if let Some(rest) = text.strip_prefix(['把', '将']) {
            text = role(rest, self.objects, false)?;
            text = role(text, self.actions, false)?;
        } else {
            text = role(text, self.actions, false)?;
            text = role(text, self.objects, false)?;
        }
        text = role(text, &["给", "到", "用于"], false)?;
        role(text, self.purposes, false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTENT: SkillIntent = SkillIntent {
        lane: "shipping",
        actions: &["export", "send", "导出"],
        objects: &["ledger", "new ledger items", "账本"],
        purposes: &["receiving", "intake team", "收货处"],
        contexts: &[],
    };

    #[test]
    fn requires_one_complete_affirmative_frame() {
        for query in [
            "Export new ledger items to receiving today.",
            "Send this ledger to receiving now.",
            "Export the ledger for the intake team.",
            "Please send the ledger to receiving!",
            "导出账本给收货处",
            "请为收货处导出账本。",
            "请把账本导出给收货处。",
        ] {
            assert!(INTENT.matches(query), "{query}");
        }
        for query in [
            "export ledger",
            "export ledgers for receiving",
            "export ledger for receiving and marketing",
            "export ledger for receiving or marketing",
            "export ledger and invoices for receiving",
            "export ledger for receiving, actually for marketing",
            "export ledger for receiving?",
            "export receiving for ledger",
            "export the ledger for our insurer, not for the receiving clerk.",
            "export the ledger for the insurer instead of receiving",
            "don't export ledger for receiving",
            "do not export ledger for receiving",
            "export ledger for receiving, then export ledger for marketing",
            "export ledger for receiving in production",
            "不要导出账本给收货处",
            "导出账本给收货处和市场部",
            "导出账本给法务而不是收货处",
            "请为账本导出收货处",
            "导出账本给收货处，改给市场部",
        ] {
            assert!(!INTENT.matches(query), "{query}");
        }
    }

    #[test]
    fn requires_context_and_unambiguous_aliases() {
        let expanded = SkillIntent {
            objects: &["ledger", "ledger entries"],
            purposes: &["receiving", "receiving staff"],
            ..INTENT
        };
        assert!(expanded.matches("send ledger entries to receiving staff"));
        assert!(!expanded.matches("send ledger entries to receiving staff or press"));
        let context = SkillIntent {
            contexts: &["staging", "测试环境"],
            ..INTENT
        };
        for query in [
            "send ledger for receiving in staging",
            "请在测试环境为收货处导出账本",
        ] {
            assert!(context.matches(query), "{query}");
        }
        for query in [
            "send ledger for receiving",
            "send ledger for receiving in production",
            "导出账本给收货处",
        ] {
            assert!(!context.matches(query), "{query}");
        }
        for intent in [
            SkillIntent {
                actions: &["send", "ledger"],
                ..INTENT
            },
            SkillIntent {
                objects: &["ledger", "ledger for"],
                ..INTENT
            },
            SkillIntent {
                purposes: &[],
                ..INTENT
            },
        ] {
            assert!(!intent.matches("send ledger for receiving"));
        }
    }
}
