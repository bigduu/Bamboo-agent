//! Small, allocation-bounded fuzzy search shared by the session, model, and
//! command pickers. The TUI deliberately keeps this local instead of pulling
//! in another palette dependency: catalogs are small (hundreds of rows), and
//! a deterministic subsequence score is easier to keep selection-stable.

/// Return ranked item indices for `query`.
///
/// Every whitespace-separated query token must be a subsequence of the item's
/// searchable text. Contiguous characters, word boundaries, and early matches
/// rank higher. Empty queries preserve the caller's source order.
pub fn ranked_indices<T>(
    items: &[T],
    query: &str,
    searchable_text: impl FnMut(&T) -> String,
) -> Vec<usize> {
    if query.trim().is_empty() {
        return (0..items.len()).collect();
    }
    let mut ranked = scored_matches(items, query, searchable_text).collect::<Vec<_>>();
    ranked.sort_by(|(left_index, left_score), (right_index, right_score)| {
        right_score
            .cmp(left_score)
            .then_with(|| left_index.cmp(right_index))
    });
    ranked.into_iter().map(|(index, _)| index).collect()
}

/// Keep the catalog's grouping. An empty query must not evaluate the search text.
pub(crate) fn matching_indices<T>(
    items: &[T],
    query: &str,
    searchable_text: impl FnMut(&T) -> String,
) -> Vec<usize> {
    scored_matches(items, query, searchable_text)
        .map(|(index, _)| index)
        .collect()
}

fn scored_matches<'a, T>(
    items: &'a [T],
    query: &str,
    mut searchable_text: impl FnMut(&T) -> String + 'a,
) -> impl Iterator<Item = (usize, i64)> + 'a {
    let tokens = query
        .split_whitespace()
        .map(str::to_lowercase)
        .collect::<Vec<_>>();
    items.iter().enumerate().filter_map(move |(index, item)| {
        if tokens.is_empty() {
            return Some((index, 0));
        }
        let haystack = searchable_text(item).to_lowercase();
        let score = tokens.iter().try_fold(0_i64, |total, token| {
            fuzzy_subsequence_score(&haystack, token).map(|score| total + score)
        })?;
        Some((index, score))
    })
}

/// Restore the first matching visible row, including when identities repeat.
pub(crate) fn selected_index<T, K>(
    items: &[T],
    visible: &[usize],
    previous: Option<K>,
    same: impl Fn(&T, &K) -> bool,
) -> usize {
    let Some(key) = previous else {
        return 0;
    };
    visible
        .iter()
        .position(|&i| items.get(i).is_some_and(|item| same(item, &key)))
        .unwrap_or(0)
}

fn fuzzy_subsequence_score(haystack: &str, needle: &str) -> Option<i64> {
    if needle.is_empty() {
        return Some(0);
    }

    let haystack_chars = haystack.chars().collect::<Vec<_>>();
    let mut cursor = 0_usize;
    let mut previous_match = None;
    let mut score = 0_i64;

    for wanted in needle.chars() {
        let relative = haystack_chars[cursor..]
            .iter()
            .position(|candidate| *candidate == wanted)?;
        let matched = cursor + relative;

        // Prefer compact runs and token starts. The constants are deliberately
        // small; stable source ordering remains the final tie-breaker.
        score += 10;
        if previous_match.is_some_and(|previous| previous + 1 == matched) {
            score += 8;
        }
        if matched == 0
            || haystack_chars
                .get(matched.saturating_sub(1))
                .is_some_and(|ch| !ch.is_alphanumeric())
        {
            score += 6;
        }
        score -= matched.min(64) as i64;

        previous_match = Some(matched);
        cursor = matched + 1;
    }

    Some(score)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_query_preserves_source_order() {
        let items = ["beta", "alpha"];
        assert_eq!(
            ranked_indices(&items, "", |item| (*item).to_string()),
            vec![0, 1]
        );
    }

    #[test]
    fn tokens_match_as_ranked_subsequences() {
        let items = [
            "OpenAI GPT 5.6",
            "Anthropic Claude Sonnet",
            "OpenAI GPT 4.1",
        ];
        assert_eq!(
            ranked_indices(&items, "oa 56", |item| (*item).to_string()),
            vec![0]
        );
        assert_eq!(
            ranked_indices(&items, "gpt", |item| (*item).to_string()),
            vec![0, 2]
        );
    }

    #[test]
    fn matching_is_unicode_and_case_insensitive() {
        let items = ["会话 Alpha", "Session Beta"];
        assert_eq!(
            ranked_indices(&items, "会a", |item| (*item).to_string()),
            vec![0]
        );
    }

    #[test]
    fn grouped_catalog_keeps_the_ranked_match_set_in_source_order() {
        let items = ["G a p T 模型", "gpt model", "镜像 GPT", "GPT", "GLM", "GPT"];
        for query in ["gpt", " g  T ", "镜g", "模型", "none", ""] {
            let mut ranked = ranked_indices(&items, query, |s| s.to_string());
            ranked.sort_unstable();
            assert_eq!(
                matching_indices(&items, query, |s| s.to_string()),
                ranked,
                "{query}"
            );
        }
        let blank = "  \t";
        assert_eq!(
            matching_indices(&items, blank, |_| panic!("blank search")),
            (0..items.len()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn selection_uses_the_first_visible_match_and_falls_back_to_row_zero() {
        let items = ["one", "two", "one"];
        let visible = [1, 2, 0];
        let pick = |key| selected_index(&items, &visible, key, |a, b| a == b);
        assert_eq!(pick(Some("one")), 1);
        assert_eq!(pick(Some("other")), 0);
        assert_eq!(pick(None), 0);
        assert_eq!(selected_index(&items, &[], Some("two"), |a, b| a == b), 0);
    }
}
