//! Shared lexical matching for current-session retrieval. Callers case-fold
//! both inputs before matching and decide which rows may be used.

/// Maximum query width for a single history lookup.
pub const MAX_TERMS: usize = 24;

/// Unique query terms, including adjacent Han pairs.
pub fn terms(query: &str) -> Vec<&str> {
    let mut keys = Vec::new();
    for word in query.split(|c: char| !c.is_alphanumeric() && !"./_#-".contains(c)) {
        let word = word.trim_matches('.');
        if !word.chars().any(char::is_alphanumeric) || keys.contains(&word) {
            continue;
        }
        keys.push(word);
        if keys.len() == MAX_TERMS {
            break;
        }
    }
    // Also handle unsegmented Chinese requests. Keep full words and paths
    // first, then spend the remaining query budget on adjacent Han pairs.
    for run in query.split(|c: char| !matches!(c, '\u{3400}'..='\u{9fff}')) {
        let mut previous = None;
        for (at, c) in run.char_indices() {
            if keys.len() == MAX_TERMS {
                return keys;
            }
            if let Some(start) = previous {
                let pair = &run[start..at + c.len_utf8()];
                if !keys.contains(&pair) {
                    keys.push(pair);
                }
            }
            previous = Some(at);
        }
    }
    keys
}

/// Match a whole identifier or a non-ASCII substring.
pub fn contains(text: &str, term: &str) -> bool {
    if !term.is_ascii() {
        return text.contains(term);
    }
    // A task number must not match a longer task number. Paths and
    // identifiers are kept intact rather than split into common suffixes.
    let boundary = |c: char| !c.is_ascii_alphanumeric() && c != '_';
    text.match_indices(term).any(|(at, _)| {
        text[..at].chars().next_back().is_none_or(boundary)
            && text[at + term.len()..].chars().next().is_none_or(boundary)
    })
}
