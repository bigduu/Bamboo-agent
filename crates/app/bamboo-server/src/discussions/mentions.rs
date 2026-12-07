use std::sync::LazyLock;

use regex::Regex;
use uuid::Uuid;

use super::Member;

// Agent posts can include copyable code and links. Keep their examples out of
// the implicit recipient lookup.
static NON_PROSE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?m)(?P<fence>^[ ]{0,3}(?:`{3,}|~{3,}))(?P<tail>[^\r\n]*)",
        r"|(?P<inline>`+)|^[ \t]{0,3}>[^\n]*|\[[^\n\]]*\]\([^\n)]*\)",
        r"|(?i:https?://|mailto:)[^\s<>()]+",
    ))
    .expect("valid discussion prose exclusions")
});

enum CodeDelimiter {
    Fence { symbol: char, width: usize },
    Inline(usize),
}

pub(super) fn resolve(text: &str, members: &[&Member], author: Uuid) -> Vec<Member> {
    let mut recipients = Vec::new();
    let mut offset = 0;
    let mut code = None;
    for pattern in NON_PROSE.captures_iter(text) {
        let exclusion = pattern.get(0).expect("matched exclusion");
        let fence = pattern
            .name("fence")
            .map(|marker| marker.as_str().trim_start());
        let inline = pattern.name("inline").map(|marker| marker.len());
        if let Some(open) = &code {
            let closed = match *open {
                CodeDelimiter::Fence { symbol, width } => {
                    fence.is_some_and(|marker| marker.starts_with(symbol) && marker.len() >= width)
                        && pattern["tail"].trim().is_empty()
                }
                CodeDelimiter::Inline(width) => inline == Some(width),
            };
            if closed {
                code = None;
                offset = exclusion.end();
            }
            continue;
        }
        resolve_prose(
            &text[offset..exclusion.start()],
            members,
            author,
            &mut recipients,
        );
        offset = exclusion.end();
        code = if let Some(marker) = fence {
            Some(CodeDelimiter::Fence {
                symbol: marker.as_bytes()[0] as char,
                width: marker.len(),
            })
        } else {
            inline.map(CodeDelimiter::Inline)
        };
    }
    if code.is_none() {
        resolve_prose(&text[offset..], members, author, &mut recipients);
    }
    recipients
}

fn resolve_prose(text: &str, members: &[&Member], author: Uuid, recipients: &mut Vec<Member>) {
    for (offset, marker) in text.match_indices(['@', '＠']) {
        if text[..offset].chars().next_back().is_some_and(|before| {
            before.is_ascii_alphanumeric()
                || matches!(
                    before,
                    '.' | '_' | '%' | '+' | '@' | '＠' | '-' | '/' | '\\'
                )
        }) {
            continue;
        }
        let name = &text[offset + marker.len()..];
        let Some(member) = longest_unique_match(name, members, author) else {
            continue;
        };
        if !recipients.iter().any(|saved| saved.id == member.id) {
            recipients.push(member.clone());
        }
    }
}

fn longest_unique_match<'a>(
    text: &str,
    members: &[&'a Member],
    author: Uuid,
) -> Option<&'a Member> {
    let mut longest = 0;
    let mut recipient: Option<&Member> = None;
    for member in members.iter().copied().filter(|member| member.id != author) {
        for alias in [member.name.trim(), member.role.trim()] {
            if alias.is_empty() || alias.len() < longest || !matches_alias(text, alias) {
                continue;
            }
            if alias.len() > longest {
                longest = alias.len();
                recipient = Some(member);
            } else if recipient.is_some_and(|previous| previous.id != member.id) {
                recipient = None;
            }
        }
    }
    recipient
}

fn matches_alias(text: &str, alias: &str) -> bool {
    if !text
        .get(..alias.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(alias))
    {
        return false;
    }
    let mut rest = text[alias.len()..].chars();
    rest.next().is_none_or(|next| {
        !(next.is_alphanumeric()
            || matches!(next, '_' | '@' | '＠' | '-')
            || (matches!(next, '.' | '%' | '+')
                && rest
                    .next()
                    .is_some_and(|following| following.is_ascii_alphanumeric())))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(name: &str, role: &str) -> Member {
        Member {
            id: Uuid::new_v4(),
            name: name.into(),
            role: role.into(),
            guest_kind: None,
        }
    }

    #[test]
    fn resolves_distinct_names_and_roles_in_prose_only() {
        let author = member("Sender", "Host");
        let review = member("Review Agent", "评审");
        let build = member("Build Agent", "Implement");
        let short = member("Review", "QA");
        let other = member("Other", "QA");
        let candidates = [&author, &review, &build, &short, &other];

        let text = "请＠评审、@review agent 和 @IMPLEMENT。 @unknown @QA @Sender";
        let ids: Vec<_> = resolve(text, &candidates, author.id)
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(ids, [review.id, build.id]);

        let examples = "x@Review.example @ReviewExtension https://fixture.local/@Implement \\@Implement [@Review](https://fixture.local/example)\n\n> @Review\n\n`@Review`\n\n```text\n@Implement\n```\n\n~~~\n@Review\n~~~";
        assert!(resolve(examples, &candidates, author.id).is_empty());
        let nested_code = "````markdown\n```\n@Implement\n```\n~~~\n@Review\n````\n\n``example ` @Implement ` example``";
        assert!(resolve(nested_code, &candidates, author.id).is_empty());
        let after_code = format!("{nested_code}\n\n@Implement Please check.");
        assert_eq!(resolve(&after_code, &candidates, author.id)[0].id, build.id);
    }
}
