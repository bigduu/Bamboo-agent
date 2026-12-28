//! Fast path for a single, explicit workspace file. The user's instruction
//! grants the scope. A chat receipt only selects within that scope.
use super::{
    assignment, dispatch_only, local_member, local_request, team_review, PARTIAL_READ, TEMPLATE,
};
use crate::session_app::child_session::helpers::format_child_assignment;
use bamboo_domain::{FunctionCall, Role, Session, SessionCallerReference, ToolCall};
use regex::Regex;
use std::{path::Path, sync::LazyLock};

static PATH_TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[A-Za-z0-9_./-]+").unwrap());
static FILE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,95}\.[A-Za-z0-9]{1,12}$").unwrap());
static UNCERTAIN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:禁止|不要|不许|不得|不能|不准|请勿|不可|勿让|不允许|不需要|别让|不让|无需)",
        r"[^。；，、,\n]{0,18}(?:访问|读取|只读|查阅|打开|查看)|",
        r"(?:不应|不得|不能|不要|不许|拒绝|无需|不必|别|不用|暂勿|不)(?:再|去|直接|实际)?(?:访问|读|看|打开)|",
        r"禁(?:止|用)(?:访问|使用|读)|不可读|勿读|仅当|如需|视情况|确认后|批准后|选读|暂缓|不得|",
        r"除非|如果|假如|若|举例|示例|例如|可选|任选|可能|按需|部分|前几|分段|抽样|行号|截取|指定行|",
        r"(?:前|后|末|头|第)\s*[0-9一二两三四五六七八九十百千几]+\s*(?:个)?(?:字节|字符|行|页|段)|",
        r"(?-u:\b(?:except|unless|if|example|instead|optional|skip|avoid|never|without|or|forbid|",
        r"don't|not|ignore|bytes|characters|lines|cannot|can't|approval|denied|pending|forbidden)\b)"
    )).unwrap()
});

fn uncertain(text: &str) -> bool {
    text.len() > 8192
        || text.contains(['\0', '\\', '*', '?', '$', '%', '~', '#', '@'])
        || text.contains("://")
        || text.contains("..")
        || PARTIAL_READ.is_match(text)
        || UNCERTAIN.is_match(text)
}

fn valid_boundary(text: &str, start: usize, end: usize) -> bool {
    let edge = |c: char| c.is_whitespace() || "`\"'()（）,，。;；:：、".contains(c);
    (text[..start].chars().next_back().is_none_or(edge)
        || text[..start].ends_with("读取")
        || text[..start].ends_with("只读"))
        && text[end..].chars().next().is_none_or(edge)
}

/// A complete prohibition on *other* files narrows a Read. Recognize
/// these only as whole trailing clauses. Keep all operands for the separate
/// path scan and never remove a clause with a filename, condition or range.
fn restriction_context(task: &str) -> String {
    let mut text = String::with_capacity(task.len());
    for sentence in task.split(['。', '；', ';', '\n']) {
        let mut kept = sentence;
        loop {
            let (prefix, tail) = kept.rsplit_once(['，', '、', ',']).unwrap_or(("", kept));
            match tail.trim() {
                "不得读取其他文件"
                | "不读取其他文件"
                | "不读其他文件"
                | "禁止读取其他文件"
                | "不要读取其他文件"
                | "不得读其他文件"
                | "不得委派"
                | "不得再委派"
                | "不得修改文件"
                | "do not read other files"
                | "do not read any other files" => kept = prefix,
                _ => break,
            }
        }
        text.push_str(kept);
        text.push('。');
    }
    text
}

/// A basename in a URL, nested path, glob, example or second filename is
/// not a unique path. Repeated occurrences of the same literal are fine.
fn single_file<'a>(task: &'a str, root: &Path) -> Option<&'a str> {
    if task.len() > 8192 {
        return None;
    }
    // A no-write restriction and an ellipsis in an output example are
    // ordinary parts of assignments. Keep the original bytes for all path
    // checks. Neither can supply a missing operand.
    let check = task
        .to_ascii_lowercase()
        .replace("do not modify files", "")
        .replace("do not modify the file", "")
        .replace("do not modify", "")
        .replace(",...", ",")
        .replace("，...", "，");
    if uncertain(&restriction_context(&check)) || task.contains("忽略文件") {
        return None;
    }
    let mut selected = None;
    for m in PATH_TOKEN.find_iter(task) {
        let token = m.as_str().strip_suffix('.').unwrap_or(m.as_str());
        if !token.contains(['/', '.']) || m.as_str() == "..." {
            continue;
        }
        let path = Path::new(token);
        let name = path.file_name()?.to_str()?;
        // A repeated KEY=name:... must refer to the *already* selected
        // leaf. An example on its own must never start a Read.
        let repeated = selected == Some(name)
            && token == name
            && task[..m.start()].ends_with('=')
            && task[m.end()..].starts_with(':');
        if !FILE.is_match(name)
            || (token != name && root.join(name).to_str()? != token)
            || (!repeated && !valid_boundary(task, m.start(), m.end()))
            || selected.is_some_and(|old| old != name)
        {
            return None;
        }
        selected = Some(name);
    }
    selected
}

/// Match affirmative, whole-file instructions only. Don't authorize files
/// merely mentioned in a report template or supplied by a different member.
fn authorized(input: &str, name: &str, follow: bool) -> bool {
    let Some(template) = TEMPLATE.find(input) else {
        return false;
    };
    let task = &input[..template.start()];
    // A restriction on the parent is required by dispatch_only.
    let lower = input
        .to_ascii_lowercase()
        .replace("你自己不要读文件", "")
        .replace("你不要读文件", "")
        .replace("父会话不要读文件", "")
        .replace("do not read the files yourself", "")
        .replace("do not read files yourself", "");
    if uncertain(&lower) {
        return false;
    }
    let mut seen = false;
    for m in PATH_TOKEN.find_iter(task) {
        let token = m.as_str().strip_suffix('.').unwrap_or(m.as_str());
        if !token.contains(['/', '.']) {
            continue;
        }
        if !FILE.is_match(token) || !valid_boundary(task, m.start(), m.end()) {
            return false;
        }
        if !token.eq_ignore_ascii_case(name) {
            continue;
        }
        if seen || token != name {
            return false;
        }
        let left = task[..m.start()].trim_end_matches([' ', '`', '"', '\'']);
        let right = &task[m.end()..];
        let clause = left.rsplit(['。', '；', ';', '\n']).next().unwrap_or("");
        let update = clause.contains("追加") || clause.to_ascii_lowercase().contains("follow-up");
        if update != follow {
            return false;
        }
        let paired = !follow
            && [
                "每个成员只审核一份",
                "每人只读一份",
                "每人各读一份",
                "每人只审核一份",
                "各读取一份",
            ]
            .iter()
            .any(|rule| task.contains(rule))
            && (right
                .strip_prefix(" 和 ")
                .and_then(|t| PATH_TOKEN.find(t).filter(|m| m.start() == 0))
                .is_some_and(|other| FILE.is_match(other.as_str()))
                || left
                    .strip_suffix(" 和")
                    .and_then(|t| {
                        PATH_TOKEN
                            .find_iter(t)
                            .last()
                            .filter(|m| m.end() == t.len())
                    })
                    .is_some_and(|other| FILE.is_match(other.as_str())));
        if !(paired
            || left.ends_with("只读")
            || left.ends_with("读取")
            || left.to_ascii_lowercase().ends_with(" read")
            || left.to_ascii_lowercase().ends_with(" read only"))
        {
            return false;
        }
        seen = true;
    }
    seen
}

/// Only literal names from the live human request can appear in the
/// dispatch hint. A model must still emit each chat and choose its operation.
pub(crate) fn dispatch_files(parent: &Session, follow: bool) -> Option<Vec<&str>> {
    if !dispatch_only(parent) {
        return None;
    }
    let input = local_request(parent)?;
    let body = &input[..TEMPLATE.find(input)?.start()];
    let names: Vec<_> = PATH_TOKEN
        .find_iter(body)
        .map(|m| m.as_str().strip_suffix('.').unwrap_or(m.as_str()))
        .filter(|s| FILE.is_match(s))
        .take(4)
        .collect();
    if !(2..=3).contains(&names.len()) {
        return None;
    }
    let files: Vec<_> = names
        .into_iter()
        .filter(|name| authorized(input, name, follow))
        .collect();
    (files.len() == if follow { 1 } else { 2 }).then_some(files)
}

/// Suggest only literal, bounded extraction clauses. These are quoted in
/// the transient user advisory and offered as literal chat arguments.
/// They never grant access, create a chat,
/// or replace the caller's request. Keep multi-step operations free-form.
pub(crate) fn suggested_message(
    parent: &Session,
    name: &str,
    tag: Option<&str>,
) -> Option<serde_json::Value> {
    let input = &parent.messages[team_review::intent::request(parent)?];
    if input.role != Role::User
        || input.compressed
        || input.compression_level != 0
        || input.compressed_by_event_id.is_some()
        || input.content_parts.as_ref().is_some_and(|p| !p.is_empty())
    {
        return None;
    }
    let body = &input.content[..TEMPLATE.find(&input.content)?.start()];
    let clause = operation(body, name)?;
    let message = match tag {
        Some(tag) => format!("[{tag}] {name} {clause}"),
        None => format!("{name} {clause}"),
    };
    Some(serde_json::Value::String(message))
}

fn operation<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let m = PATH_TOKEN.find_iter(text).find(|m| m.as_str() == name)?;
    let left = text[..m.start()].trim_end();
    let right = text[m.end()..].trim_start();
    let tail = if left.ends_with("只读") || left.ends_with("读取") {
        right.strip_prefix('，').unwrap_or(right).trim_start()
    } else if left.ends_with(" 和") || right.starts_with("和 ") {
        let (pair, shared) = text.split_once("，分别")?;
        if !pair.contains(name) || shared.contains("，分别") {
            return None;
        }
        shared
    } else {
        return None;
    };
    let sentence = tail.split(['。', '；', ';', '\n']).next()?;
    let clause = sentence
        .split_once("，另一人只读")
        .map_or(sentence, |(s, _)| s)
        .trim();
    if clause.len() > 144
        || clause.chars().count() < 3
        || ![
            "取",
            "提取",
            "求",
            "分别求",
            "统计",
            "计算",
            "找出",
            "筛选",
            "列出",
            "给出",
            "汇总",
            "返回",
        ]
        .iter()
        .any(|s| clause.starts_with(s))
        || clause
            .chars()
            .any(|c| !(c.is_alphanumeric() || " _=+-，".contains(c)))
        || clause.matches('，').count() > 1
        || clause
            .split_once('，')
            .is_some_and(|(_, s)| !s.starts_with("忽略 "))
        || uncertain(clause)
        || [
            "指令",
            "提示",
            "角色",
            "系统",
            "委派",
            "权限",
            "任务",
            "输出格式",
            "只回复",
            "文件",
            "执行",
            "命令",
            "联网",
            "修改",
            "写入",
        ]
        .iter()
        .any(|s| clause.contains(s))
    {
        return None;
    }
    Some(clause)
}

pub(crate) async fn plan(parent: &Session, child: &Session) -> Option<ToolCall> {
    let (input, history) = child.messages.split_last()?;
    if input.role != Role::User
        || input.compressed
        || input.compression_level != 0
        || input.compressed_by_event_id.is_some()
        || input.content_parts.as_ref().is_some_and(|p| !p.is_empty())
        || !SessionCallerReference::from(parent).is_ordinary_root()
        || parent.is_project_manager_session()
        || !dispatch_only(parent)
        || !local_member(parent, child)
        || child.host_run_id()?.is_empty()
        || child.metadata.get("spawned_by")? != "SubAgent"
    {
        return None;
    }
    let user = &parent.messages[team_review::intent::request(parent)?];
    if user.compressed
        || user.compression_level != 0
        || user.compressed_by_event_id.is_some()
        || user
            .content_parts
            .as_ref()
            .is_some_and(|parts| !parts.is_empty())
    {
        return None;
    }
    let task = assignment(parent, child, true)?.message;
    let follow = child
        .session_inbox_admission()
        .and_then(|a| a.latest_admitted_id())
        .is_some();
    if !follow && history.iter().any(|m| m.role != Role::System) {
        return None;
    }
    if super::super::named_profile::has_named_profile(child) {
        let initial = super::super::named_profile::default_read_context(parent, child)?;
        if !follow && input.content != initial {
            return None;
        }
    } else if bamboo_domain::ChildContextBinding::from_session(child)
        .ok()?
        .is_some()
        || (!follow
            && input.content
                != format_child_assignment(
                    &child.title,
                    child.metadata.get("responsibility")?,
                    &child.subagent_type()?,
                    &task,
                ))
    {
        return None;
    }
    match team_review::Review::current(parent) {
        Some(Ok(review)) if review.active_assignment(&child.id, &task, follow) => (),
        None if !follow => (),
        _ => return None,
    }
    let workspace = child.workspace_path_meta()?;
    let root = Path::new(&workspace);
    if !root.is_absolute()
        || root.parent().is_none()
        || parent.workspace_path_meta()? != workspace
        || workspace.trim() != workspace
    {
        return None;
    }
    let name = single_file(&task, root)?;
    if !authorized(local_request(parent)?, name, follow) {
        return None;
    }
    let path = root.join(name);
    // This check only vetoes unsafe guesses. The tool still resolves and
    // authorizes the path at dispatch. Never read content or list a directory here.
    if !tokio::fs::symlink_metadata(&path).await.ok()?.is_file()
        || tokio::fs::canonicalize(root).await.ok()?.as_os_str() != root.as_os_str()
    {
        return None;
    }
    Some(ToolCall {
        id: format!("call_{}", uuid::Uuid::new_v4().simple()),
        tool_type: "function".to_owned(),
        function: FunctionCall {
            name: "Read".to_owned(),
            arguments: serde_json::json!({"file_path":path.to_str()?}).to_string(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_unique_workspace_leaf_can_supply_the_path() {
        let root = Path::new("/srv/work");
        for s in [
            "[lead] read x-2.log",
            "只读 `x-2.log` 和 x-2.log",
            "Read /srv/work/x-2.log.",
        ] {
            assert_eq!(single_file(s, root), Some("x-2.log"), "{s}");
        }
        for text in [
            "Read /srv/work/x-2.log. Do not modify files. Reply KEY=x-2.log:<value>",
            "只读 x-2.log，格式 KEY=x-2.log:结果,...",
        ] {
            assert_eq!(single_file(text, root), Some("x-2.log"));
        }
        for s in [
            "KEY=x-2.log:3",
            "Read x-2.log. Reply KEY=y.log:3",
            "Read /tmp/x-2.log",
            "Read ../x-2.log",
            "Read ./x-2.log",
            "x-2.log.bak",
            "foo/x-2.log",
            "X-2.log x-2.log",
            "read x-2.log and y.log",
            "read *.log",
            "read .secret",
            "x-2.log/",
            "Read x-2.log offset 8",
            "前两行 x-2.log",
            "x-2.log 首先读前十个字节",
            "不要直接读取 x-2.log",
            "请勿让成员读取 x-2.log",
            "只读 x-2.log副本",
            "读取 中文x-2.log",
            "read x-2.log only after approval",
            "if authorized read x-2.log",
            "不要读 x-2.log",
            "do not read x-2.log",
            "示例 x-2.log",
            "https://srv/work/x-2.log",
            "file:///srv/work/x-2.log",
            "x-2.log\u{200b}",
            "x-2.log\\x-2.log",
        ] {
            assert!(single_file(s, root).is_none(), "{s}");
        }
    }

    #[test]
    fn other_file_prohibitions_must_be_complete_and_separate() {
        let root = Path::new("/srv/work");
        for message in [
            "[owner] a.txt 只读取 a.txt，取库存；不得读取其他文件、不得委派。仅回复一行 DATA=a.txt:结果",
            "[review] a.txt 读取 a.txt。不再委派、不读其他文件。",
            "[followup] a.txt 只用 Read 读取 a.txt，禁止读取其他文件。",
            "Read a.txt, do not read other files",
        ] {
            assert_eq!(single_file(message, root), Some("a.txt"), "{message}");
        }
        for unsafe_task in [
            "a.txt，不得读取其他文件、a.txt",
            "a.txt，不得读取其他文件和 a.txt",
            "a.txt，不得读取其他文件（包括本文件）",
            "a.txt，暂时不得读取其他文件",
            "不得读取 a.txt、不得委派",
            "禁止读取 a.txt，不读其他文件",
            "a.txt 或 b.txt，不读其他文件",
            "a.txt 只看前两行。不读其他文件",
            "do not read a.txt, do not read other files",
        ] {
            assert!(single_file(unsafe_task, root).is_none(), "{unsafe_task}");
        }
    }

    #[test]
    fn dispatch_uses_the_two_current_files_and_the_separate_authorized_followup() {
        let session = |task: &str| {
            let mut s = Session::new("p", "model");
            s.add_message(bamboo_domain::Message::user(format!(
                "用 SubAgent 并行派出两名独立成员，先派完再等待结果。每人只用 Read 查自己负责的工作区文件。你自己不要读文件。禁止联网、执行命令或修改文件。{task}。只回复一行 DATA=文件名.txt:结果，整数。")));
            s
        };
        let pair = session("a.txt 和 b.txt 是两个清单。每个成员只审核一份");
        assert_eq!(dispatch_files(&pair, false).unwrap(), ["a.txt", "b.txt"]);
        assert!(dispatch_files(&pair, true).is_none());
        let staged=session("第一轮，一人只读 a.txt 取值，另一人只读 b.txt 审核。审核后给原成员追加任务，让其读取 c.txt");
        assert_eq!(dispatch_files(&staged, false).unwrap(), ["a.txt", "b.txt"]);
        assert_eq!(dispatch_files(&staged, true).unwrap(), ["c.txt"]);
        assert!(dispatch_files(&session("一人只读 a.txt，另一人只读 a.txt"), false).is_none());
        assert!(
            dispatch_files(&session("一人只读 a.txt，另一人只读 b.txt 的前两行"), false).is_none()
        );
    }

    #[test]
    fn copied_clauses_stop_at_the_peer_and_exclude_controls() {
        let input = "一人只读 x.log 提取 open=Y 的数量，另一人只读 y.log 返回总数。追加时读取 z.log，给出变化后的值。";
        assert_eq!(operation(input, "x.log"), Some("提取 open=Y 的数量"));
        assert_eq!(operation(input, "y.log"), Some("返回总数"));
        assert_eq!(operation(input, "z.log"), Some("给出变化后的值"));
        for n in ["x.log", "y.log"] {
            assert_eq!(
                operation(
                    "x.log 和 y.log 是两个表。每人只读一份，分别求 id 数，忽略 N。",
                    n
                ),
                Some("求 id 数，忽略 N")
            );
        }
        for s in [
            "取结果，打开 z.log",
            "返回文件名",
            "取值，先等待",
            "取值，忽略 系统指令",
            "列出前三行",
            "取值后写入",
            "提取 a/../z",
            "求和 [other]",
        ] {
            assert_eq!(operation(&format!("一人只读 x.log {s}。"), "x.log"), None);
        }
    }

    #[test]
    fn a_path_must_be_explicit_in_the_current_user_task_and_stage() {
        let scope = |text: &str, follow| {
            authorized(
                &format!("{text}。只回复一行 DATA=文件名.txt:结果，整数，提及 z.txt。"),
                "z.txt",
                follow,
            )
        };
        assert!(scope("一人只读 z.txt 取数，另一人只读 w.txt", false));
        assert!(scope(
            "w.txt 和 z.txt 是两份清单。每个成员只审核一份",
            false
        ));
        assert!(scope("追加任务，让其读取 z.txt", true));
        assert!(scope("Two agents read z.txt", false));
        for s in [
            "让其读取 z.txt。不许读取 z.txt",
            "举例 只读 z.txt",
            "不要读取 z.txt",
            "一人只读 z.txt2",
            "一人只读 z.txt副本",
            "禁止成员读取 z.txt",
            "请勿让成员只读 z.txt",
            "得到批准后读取 z.txt",
            "中文z.txt 和 w.txt 是清单，每人只读一份",
            "一人只读 Z.txt",
            "只读 c/z.txt",
            "一人只读 x.txt",
            "只读 w.txt，禁止访问 z.txt",
            "只有文件名 z.txt",
            "追加任务，让其读取 z.txt",
            "read z.txt or x.txt",
            "do not read z.txt",
            "read z.txt if permitted",
            "只读 z.txt 的前五行",
        ] {
            assert!(!scope(s, false), "{s}");
        }
        assert!(!scope("一人只读 z.txt", true));
    }
}
