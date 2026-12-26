//! Identify a direct, bounded request from the human. Never consult model
//! output, file names, child reports or earlier requests to infer a new plan.
use super::*;
use regex::Regex;
use std::sync::LazyLock;

pub(in crate::session_app::child_session) fn request(session: &Session) -> Option<usize> {
    if !SessionCallerReference::from(session).is_ordinary_root()
        || session.is_project_manager_session()
    {
        return None;
    }
    let i = session
        .messages
        .iter()
        .rposition(bamboo_domain::is_new_user_request)?;
    let m = &session.messages[i];
    if m.metadata
        .as_ref()
        .is_some_and(|m| m["hidden_from_ui"] == true && m.get("session_message").is_none())
    {
        return None;
    }
    team_continuity::confirmed_input(session, m).then_some(i)
}

static INVITE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)^(?:请(?:你|帮我)?|帮我|please\s+)?\s*(?:",
        r"(?:安排|让|派出|派|用|使用|组织|启动|调用|找|分配|需要|委派|请)[^。！？\n0-9零〇一二三四五六七八九十百千万两]{0,32}?",
        r"(?:两|二|2)[ \t]*(?:位|个|名)?[ \t]*(?:独立的?[ \t]*)?(?:成员|子代理|代理|智能体|agents?|sub-?agents?)",
        r"|(?:use|assign|have|run|ask|dispatch|delegate to|launch|start|send)\s+(?:two|2)\s+",
        r"(?:(?:independent|separate|parallel)\s+)?(?:agents?|members?|workers?|sub-?agents?|reviewers?)\b)"
    )).unwrap()
});
static REVIEW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:独立(?:地)?(?:审核|复核|核查|审查|评审|审阅|校验|检查)|",
        r"\bindependent(?:ly)?\s+(?:code\s+)?(?:review|audit|check|verify|verification)\b|",
        r"\b(?:review|audit|check|verify)\s+independently\b)"
    ))
    .unwrap()
});
static AMBIGUOUS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:[?？]|示例|举例|翻译|假如|是否|如果|如需|如何|解释什么|取消|跳过|无需|不用|不必|不要(?:再)?(?:做|安排|进行)?独立|",
        r"不(?:要|用|必|需要|得|做)?[^。，\n]{0,10}(?:审核|复核|审查|审阅|评审|派出|追加|后续)|",
        r"\b(?:example|translate|hypothetical|unless|optional|instead of|explain what)\b|",
        r"\b(?:not|no|don't|never|unless|skip|avoid|without|if)\b[^.,\n]{0,25}\b(?:review|audit|delegate|agent|check|verify|follow)\b)"
    )).unwrap()
});
static FOLLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)追加|后续|再(?:发|交|派|请|让)|\bfollow[ -]?up\b|\bsend .{0,30}back\b")
        .unwrap()
});
static ORIGINAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:原(?:来|先)?(?:的)?|第一位|首位)[^。！\n]{0,20}(?:成员|代理|负责人|agent)|\b(?:original|first|same)\s+(?:worker|agent|owner|member)\b"
    ).unwrap()
});

pub(super) fn infer(text: &str) -> Option<Plan> {
    let text = text.trim();
    if text.len() > 8192 || !INVITE.is_match(text) {
        return None;
    }
    let opening = text.split(['。', '!', '！', '\n', '.']).next()?;
    if opening.len() > 512 || !REVIEW.is_match(opening) || AMBIGUOUS.is_match(text) {
        return None;
    }
    let follow = FOLLOW.is_match(text);
    // Do not guess whom to reuse, or assume extra work from review alone.
    if follow && !ORIGINAL.is_match(text) {
        return None;
    }
    Some(Plan {
        owner: "owner".into(),
        review: "review".into(),
        followup: if follow {
            "followup".into()
        } else {
            String::new()
        },
    })
}

static PARALLEL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)并行(?:派出|安排|启动|委派|分配)|\b(?:in parallel|parallel (?:agents|workers))\b",
    )
    .unwrap()
});
static WAIT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)再等待|然后等待|等两(?:位|人|名)|\b(?:then wait|wait for both|await both)\b")
        .unwrap()
});

static PAIR: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^0-9零〇一二三四五六七八九十百千万两])(?:两|二|2)[ \t]*(?:名|位|个)?[ \t]*(?:独立的?[ \t]*)?(?:成员|子代理|代理|智能体|agents?|sub-?agents?)|\b(?:two|2) (?:(?:independent|parallel) )?(?:agents|workers|members)\b").unwrap()
});

pub(super) fn parallel_input(text: &str) -> bool {
    if text.len() > 8192 || !PAIR.is_match(text) || !PARALLEL.is_match(text) || !WAIT.is_match(text)
    {
        return false;
    }
    let lower = text.to_ascii_lowercase();
    ![
        "示例",
        "翻译",
        "假如",
        "如果",
        "example",
        "translate",
        "never wait",
        "don't delegate",
        "无需并行",
        "不用并行",
        "不要等待",
        "不用等待",
        "无需等待",
        "不要并行",
        "don't wait",
        "do not wait",
        "without waiting",
        "do not delegate",
        "不要委派",
        "不要派出",
        "?",
        "？",
        "~~~",
        "```",
    ]
    .iter()
    .any(|s| lower.contains(s))
}
