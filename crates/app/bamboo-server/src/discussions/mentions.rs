use markdown::{mdast::Node, to_mdast, ParseOptions};
use uuid::Uuid;

use super::Member;

pub(super) fn resolve(text: &str, members: &[&Member], author: Uuid) -> Vec<Member> {
    let Ok(tree) = to_mdast(text, &ParseOptions::gfm()) else {
        return Vec::new();
    };
    let mut recipients = Vec::new();
    resolve_node(&tree, text, members, author, &mut recipients);
    recipients
}

fn resolve_node(
    node: &Node,
    text: &str,
    members: &[&Member],
    author: Uuid,
    recipients: &mut Vec<Member>,
) {
    match node {
        Node::Text(prose) => {
            let Some(position) = &prose.position else {
                return;
            };
            // Use the original bytes so a Markdown-escaped @ stays literal.
            let Some(passage) = text.get(position.start.offset..position.end.offset) else {
                return;
            };
            for (offset, marker) in passage.match_indices(['@', '＠']) {
                let before = &text[..position.start.offset + offset];
                if before.chars().next_back().is_some_and(|previous| {
                    previous.is_ascii_alphanumeric()
                        || matches!(
                            previous,
                            '.' | '_' | '%' | '+' | '@' | '＠' | '-' | '/' | '\\'
                        )
                }) {
                    continue;
                }
                let name = &passage[offset + marker.len()..];
                let Some(member) = longest_unique_match(name, members, author) else {
                    continue;
                };
                if !recipients.iter().any(|saved| saved.id == member.id) {
                    recipients.push(member.clone());
                }
            }
        }
        Node::Blockquote(_) | Node::Link(_) | Node::LinkReference(_) => {}
        node => {
            if let Some(children) = node.children() {
                for child in children {
                    resolve_node(child, text, members, author, recipients);
                }
            }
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
        let indented = "Code example:\n\n    @Implement Please check.";
        assert!(resolve(indented, &candidates, author.id).is_empty());
        let reference = "[Example @Review][docs]\n\n[docs]: https://fixture.local/docs";
        assert!(resolve(reference, &candidates, author.id).is_empty());
        let unmatched_backtick = "Use a literal ` here. @Implement Please check.";
        assert_eq!(
            resolve(unmatched_backtick, &candidates, author.id)[0].id,
            build.id
        );
        let nested_code = "````markdown\n```\n@Implement\n```\n~~~\n@Review\n````\n\n``example ` @Implement ` example``";
        assert!(resolve(nested_code, &candidates, author.id).is_empty());
        let after_code = format!("{nested_code}\n\n@Implement Please check.");
        assert_eq!(resolve(&after_code, &candidates, author.id)[0].id, build.id);
    }
}
