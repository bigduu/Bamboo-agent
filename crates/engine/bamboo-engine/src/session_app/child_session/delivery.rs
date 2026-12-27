//! Request-scoped compact Read reports. Shape, source and delivery are
//! separate checks. Some explicit two-column operations also get a value check.
mod first_read;
mod tabular;
use super::{
    result_projection::{read_path, SHORT_ANSWER_BYTES},
    team_review,
    terminal_wait::{assignment, review_receipt, ReviewReceipt},
};
use crate::session_app::child_completion_coordinator::admitted_outcome;
use bamboo_domain::{Message, Role, Session, SessionMessageBody};
pub(crate) use first_read::{dispatch_files, plan as first_read, suggested_message};
use regex::Regex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

static TEMPLATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?:^|[\s`])([A-Z][A-Z0-9_]{0,31})=(?:文件名|<filename>|filename)(\.[a-zA-Z0-9]{1,12})?:(?:结果|<result>|<value>)"
    ).unwrap()
});

struct Contract<'a> {
    label: &'a str,
    extension: &'a str,
    spec: &'a str,
    list: bool,
    sort: bool,
}

fn contract(parent: &Session) -> Option<Contract<'_>> {
    let request = team_review::intent::request(parent)?;
    if !team_review::parallel_read(parent) {
        return None;
    }
    parse_contract(&parent.messages[request].content)
}

/// A compact template alone is not an instruction to change tools or
/// require a complete local file. Keep explicit range and mixed work on the
/// ordinary path, including later tasks on a reused worker.
fn local_request(parent: &Session) -> Option<&str> {
    let input = &parent.messages[team_review::intent::request(parent)?].content;
    if !team_review::builtin_read_team(input) || parse_contract(input).is_none() {
        return None;
    }
    let text = input.to_ascii_lowercase();
    (![
        "指定行",
        "部分",
        "前几",
        "分页",
        "分段",
        "分块",
        "行号",
        "截取",
        "抽样",
        "team_board",
        "session_message",
        "ask_parent",
        "workflow",
        "工作流",
        "看板",
    ]
    .iter()
    .any(|v| text.contains(v))
        && !PARTIAL_READ.is_match(input))
    .then_some(input)
}

static PARTIAL_READ: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:第|前|后|末)\s*[0-9一二两三四五六七八九十百千]+(?:\s*[-到至]\s*[0-9]+)?\s*[行页段]|\b(?:first|last|top|next)\s+\d+|\b(?:limit|offset|range|partial|sample|pages?)\b|\b(?:lines?|rows?)\s+\d+\b").unwrap()
});

pub(crate) fn requires_full_read(parent: &Session) -> bool {
    local_request(parent).is_some()
}

/// Only a parent explicitly delegating all reads can use the dispatch-only
/// projection. Expose the normal catalog again at a new request.
pub(crate) fn dispatch_only(parent: &Session) -> bool {
    let Some(text) = local_request(parent) else {
        return false;
    };
    let lower = text.to_ascii_lowercase();
    [
        "你自己不要读",
        "你不要读",
        "父会话不要读",
        "你只负责汇总",
        "do not read the files yourself",
        "do not read files yourself",
        "only aggregate",
    ]
    .iter()
    .any(|s| lower.contains(s))
        && ![
            "task list",
            "use task",
            "任务列表",
            "写入",
            "保存到",
            "save to",
            "write to",
            "run a command",
            "use bash",
            "ticket",
            "计划模式",
            "plan mode",
        ]
        .iter()
        .any(|s| lower.contains(s))
}

fn parse_contract(input: &str) -> Option<Contract<'_>> {
    let mut templates = TEMPLATE.captures_iter(input);
    let found = templates.next()?;
    if templates.next().is_some() {
        return None;
    }
    let before = input[..found.get(0)?.start()].trim_end();
    if !["只回复一行", "只回一行", "one line", "single line"]
        .iter()
        .any(|s| before.ends_with(s))
    {
        return None;
    }
    let spec = &input[found.get(0)?.end()..];
    // Keep free text, JSON, fractional values and unknown grammars on the
    // ordinary path. Do not mistake the user's final answer for a member schema.
    let list = ["字母", "letter", "single-character"]
        .iter()
        .any(|s| spec.contains(s));
    if !list
        && !["整数", "integer"].iter().any(|s| spec.contains(s))
        && !(spec.contains("总额") && before.contains("整数"))
    {
        return None;
    }
    if ["小数", "浮点", "decimal", "JSON", "多行"]
        .iter()
        .any(|s| spec.contains(s))
    {
        return None;
    }
    Some(Contract {
        spec,
        list,
        label: found.get(1)?.as_str(),
        extension: found.get(2).map_or("", |m| m.as_str()),
        sort: spec.contains("字母升序") || spec.contains("alphabetical order"),
    })
}

/// Limit a per-file override to a clause explicitly naming this Read.
fn letters_only(spec: &str, name: &str) -> bool {
    let stem = std::path::Path::new(name)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(name);
    spec.split(['，', '。', ',', '\n', ';', '；'])
        .any(|clause| {
            let Some(rest) = clause
                .trim()
                .strip_prefix(name)
                .or_else(|| clause.trim().strip_prefix(stem))
            else {
                return false;
            };
            (rest.starts_with(char::is_whitespace) || rest.starts_with(['只', ':', '：']))
                && ((rest.contains("只") && rest.contains("字母") && !rest.contains("整数"))
                    || rest.contains("letters only")
                    || rest.contains("only letters"))
        })
}

/// Match the basename as a complete token. A period at the end of a
/// sentence is punctuation; a further extension is part of the filename.
fn mentions_file(message: &str, name: &str) -> bool {
    let token = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    message.match_indices(name).any(|(i, _)| {
        let rest = &message[i + name.len()..];
        !message[..i].ends_with(token)
            && (!rest.starts_with(token)
                || rest
                    .strip_prefix('.')
                    .is_some_and(|tail| tail.is_empty() || tail.starts_with(char::is_whitespace)))
    })
}

fn local_member(parent: &Session, child: &Session) -> bool {
    requires_full_read(parent)
        && super::result_projection::observable_member(parent, child)
        && child.host_run_matches_launch()
        && !child.has_runtime_wait()
        && !child.is_child_launch_cancelled(child.child_launch_generation())
}

/// A new member can run while its parent is persisting the dispatch.
/// Only a missing initial receipt permits a reload. An already visible
/// dispatch never pays a timer or waits for the other member.
pub(crate) async fn assigned_local_read<F>(
    parent: &Session,
    child: &Session,
    mut reload: impl FnMut() -> F,
) -> bool
where
    F: std::future::Future<Output = Option<Session>>,
{
    if !local_member(parent, child) {
        return false;
    }
    if assignment(parent, child, true).is_some() {
        return true;
    }
    let Some((initial, prefix)) = child.messages.split_last() else {
        return false;
    };
    if initial.role != Role::User
        || prefix.iter().any(|m| m.role != Role::System)
        || child.child_launch_generation() != 1
        || child
            .metadata
            .get("spawned_by")
            .is_none_or(|s| s != "SubAgent")
        || child
            .session_inbox_admission()
            .and_then(|s| s.latest_admitted_id())
            .is_some()
    {
        return false;
    }
    let Some(index) = team_review::intent::request(parent) else {
        return false;
    };
    let request = &parent.messages[index];
    if request.created_at > child.created_at {
        return false;
    }
    // A yield alone can land before the storage commit. Bound the extra
    // retries (including their reads), never the original storage read.
    use tokio::time::{sleep, timeout_at, Duration, Instant};
    tokio::task::yield_now().await;
    let Some(mut saved) = reload().await else {
        return false;
    };
    let deadline = Instant::now() + Duration::from_millis(32);
    let mut delays = [2, 6, 12].into_iter();
    loop {
        let Some(i) = team_review::intent::request(&saved) else {
            return false;
        };
        if saved.id != parent.id
            || saved.created_at != parent.created_at
            || saved.messages[i] != *request
            || !local_member(&saved, child)
        {
            return false;
        }
        if assignment(&saved, child, true).is_some() {
            return true;
        }
        let Some(delay) = delays.next() else {
            return false;
        };
        if !super::terminal_wait::pending_launch(&saved.messages[i + 1..], child) {
            return false;
        }
        let Ok(Some(next)) = timeout_at(deadline, async {
            sleep(Duration::from_millis(delay)).await;
            reload().await
        })
        .await
        else {
            return false;
        };
        saved = next;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PathChange {
    Corrected,
    Repeated,
}

/// Check the model's path correction before dispatch. Do not construct a
/// tool call, inspect the file, or grant access. The normal executor still
/// applies its permission, symlink and workspace checks.
pub(crate) fn read_path_change(
    child: &Session,
    calls: &[bamboo_domain::ToolCall],
) -> Option<PathChange> {
    use std::path::{Component, Path};
    let ([.., input, request, _], [call]) = (child.messages.as_slice(), calls) else {
        return None;
    };
    let Some([previous]) = request.tool_calls.as_deref() else {
        return None;
    };
    if input.role != Role::User
        || call.function.name != "Read"
        || call.id.is_empty()
        || previous.function.arguments.len() > 16 * 1024
        || call.function.arguments.len() > 16 * 1024
    {
        return None;
    }
    let (Ok(old), Ok(new), Some(workspace)) = (
        super::result_projection::unique_json(&previous.function.arguments),
        super::result_projection::unique_json(&call.function.arguments),
        child.workspace_path_meta(),
    ) else {
        return None;
    };
    let (Some(path), Some(old_path)) = (new["file_path"].as_str(), old["file_path"].as_str())
    else {
        return None;
    };
    let target = Path::new(path);
    let Some(name) = target.file_name().and_then(|s| s.to_str()) else {
        return None;
    };
    (target.is_absolute()
        && !workspace.trim().is_empty()
        && target.starts_with(workspace.trim())
        && !target.components().any(|c| c == Component::ParentDir)
        && new.as_object().is_some_and(|args| args.len() == 1)
        && mentions_file(&input.content, name))
    .then_some(())?;
    if target != Path::new(old_path.trim()) {
        return Some(PathChange::Corrected);
    }
    // Never ask for another proposal on the same top-level file. An
    // authentication, permission or missing-file error there is terminal.
    (target.parent() != Some(Path::new(workspace.trim()))).then_some(PathChange::Repeated)
}

/// Only an explicit, complete, one-table update can reject a proposed
/// batch before execution. A prior assignment, unbound peer message or
/// multiple files requested together must not activate this correction.
pub(crate) fn redundant_update_reads(
    parent: &Session,
    child: &Session,
    calls: &[bamboo_domain::ToolCall],
) -> bool {
    if !local_member(parent, child) {
        return false;
    }
    let (Some(input), Some(contract), Some(task)) = (
        local_request(parent),
        contract(parent),
        assignment(parent, child, true),
    ) else {
        return false;
    };
    redundant_reads(input, &contract, &task.message, calls).unwrap_or(false)
}

fn redundant_reads(
    input: &str,
    contract: &Contract<'_>,
    task: &str,
    calls: &[bamboo_domain::ToolCall],
) -> Option<bool> {
    if !(2..=16).contains(&calls.len()) {
        return None;
    }
    let mut assigned = None;
    for call in calls {
        if call.function.name != "Read" || call.function.arguments.len() > 16384 {
            return None;
        }
        let args = super::result_projection::unique_json(&call.function.arguments).ok()?;
        let path = args["file_path"].as_str()?;
        let name = std::path::Path::new(path).file_name()?.to_str()?;
        if name.len() > 128
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return None;
        }
        if mentions_file(task, name) {
            if let Some(expected) = &assigned {
                if expected != path {
                    return None;
                }
                continue;
            }
            if contract.shape(name) != Shape::Pairs
                || tabular::operation(input, contract.spec, name).is_none()
            {
                return None;
            }
            assigned = Some(path.to_owned());
        }
    }
    Some(assigned.is_some())
}

pub(crate) const INVALID_REPORT: &str = "team_report: invalid or incomplete compact Read report";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Shape {
    Integer,
    Letters,
    Pairs,
    // The user asked for a list but did not specify one representation.
    List,
}

impl Contract<'_> {
    fn shape(&self, name: &str) -> Shape {
        if !self.list {
            return Shape::Integer;
        }
        let leading = self
            .spec
            .trim_start_matches(|c: char| c.is_whitespace() || ",.:，。：".contains(c));
        if letters_only(self.spec, name)
            || [
                "letters only",
                "with letters only",
                "只写字母",
                "只列出字母",
            ]
            .iter()
            .any(|s| leading.starts_with(s))
        {
            return Shape::Letters;
        }
        // Prefer explicit, file-specific exceptions over a general format.
        // A mere mention of both letters and integers is not a pair grammar.
        let spec = self.spec.to_ascii_lowercase();
        if [
            "写作字母=整数",
            "格式为字母=整数",
            "as letter=integer",
            "list of letter=integer pairs",
        ]
        .iter()
        .any(|syntax| spec.contains(syntax))
            && !["或", "可选", " or ", "optional"]
                .iter()
                .any(|s| spec.contains(s))
        {
            Shape::Pairs
        } else {
            Shape::List
        }
    }
}

pub(crate) struct Report {
    prefix: String,
    sort: bool,
    shape: Shape,
    followup: bool,
    check: Option<tabular::Check>,
}

impl Report {
    pub(crate) fn prepare(parent: &Session, child: &Session) -> Option<Self> {
        let [.., request, receipt] = child.messages.as_slice() else {
            return None;
        };
        let path = read_path(parent, child, request, receipt, child.host_run_id()?)?;
        Self::for_file(
            parent,
            child,
            &assignment(parent, child, true)?.message,
            &path,
        )
    }

    fn for_file(parent: &Session, child: &Session, task: &str, path: &str) -> Option<Self> {
        let contract = contract(parent)?;
        let name = std::path::Path::new(path).file_name()?.to_str()?;
        if name.len() > 128
            || !name.ends_with(contract.extension)
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            || !mentions_file(task, name)
        {
            return None;
        }
        let shape = contract.shape(name);
        let followup = child
            .session_inbox_admission()
            .and_then(|s| s.latest_admitted_id())
            .is_some();
        let check = tabular::Check::for_file(parent, child, &contract, name, shape, followup);
        Some(Self {
            prefix: format!("{}={name}:", contract.label),
            sort: contract.sort,
            shape,
            followup,
            check,
        })
    }

    // Recheck the sealed reply against the actual read and assignment.
    // A plausible string or an untrusted receipt in a message is insufficient.
    pub(super) fn validated_reply(
        parent: &Session,
        child: &Session,
        task: &str,
        path: &str,
    ) -> bool {
        let Some(reply) = child.messages.last() else {
            return false;
        };
        let Some(meta) = reply.metadata.as_ref().and_then(|m| m.get("team_report")) else {
            return false;
        };
        meta["raw_sha256"]
            .as_str()
            .is_some_and(super::result_projection::lowercase_sha256)
            && Self::for_file(parent, child, task, path)
                .filter(|report| {
                    let applied = report.check.as_ref().map(tabular::Check::marker);
                    tabular::MARKERS
                        .iter()
                        .all(|&k| (applied == Some(k)) == (meta[k] == true))
                })
                .and_then(|check| check.canonical(&reply.content))
                .as_ref()
                == Some(&reply.content)
    }

    /// A typed check binds this report to a complete, authenticated Read.
    /// Plain formatting guidance alone cannot rule out another tool call.
    pub(crate) fn ready_for_text(&self) -> bool {
        self.check.is_some()
    }

    pub(crate) fn hint(&self) -> String {
        let shape = match self.shape {
            Shape::Letters => "only the selected single letters separated by ASCII commas. Omit values, flags, brackets and dispatch tags",
            Shape::Pairs => "letter=integer pairs separated by ASCII commas. Include a value for each requested key",
            Shape::List => "requested letters alone or letter=integer pairs, ASCII commas",
            Shape::Integer => "one integer",
        };
        let order = if self.sort && self.shape != Shape::Integer {
            " Sort keys alphabetically."
        } else {
            ""
        };
        let follow = if let Some(check) = &self.check {
            check.hint()
        } else if self.followup {
            " Use the prior reply when required. If asked for updated values, apply each change to its original key and verify the result.".into()
        } else {
            String::new()
        };
        format!(
            "Reply only in one plain line. Start with the literal prefix `{}` immediately followed by {shape}. No spaces or placeholders. No backticks.{order}{follow}",
            self.prefix
        )
    }

    // No extraction from prose, inferred fields, digit changes or recovery of
    // truncated strings. Reject mixed lists, empty items and duplicate keys.
    fn normalized_values(&self, text: &str) -> Option<String> {
        if text.len() > SHORT_ANSWER_BYTES || text.trim().contains(['\r', '\n']) {
            return None;
        }
        let text = unwrap_pair(text.trim(), '`', '`');
        let (lhs, data) = text.split_once([':', '：'])?;
        let (label, file) = lhs.split_once('=')?;
        if format!("{}={}:", label.trim(), file.trim()) != self.prefix {
            return None;
        }
        let data = data.trim();
        let data = if data.matches('<').count() == 1 && data.matches('>').count() == 1 {
            unwrap_pair(data, '<', '>')
        } else {
            data
        };
        if self.shape == Shape::Integer {
            return integer(data).then(|| data.to_owned());
        }
        let mut fields = Vec::new();
        let mut pairs = None;
        for field in data.split([',', '，', '、']) {
            let field = unwrap_pair(field.trim(), '<', '>');
            let (key, value) = match field.split_once('=') {
                Some(_) if self.shape == Shape::Letters => return None,
                None if self.shape == Shape::Pairs => return None,
                Some((k, v)) if integer(v.trim()) => (k.trim(), Some(v.trim())),
                Some(_) => return None,
                None => (field.trim(), None),
            };
            if key.len() != 1
                || !key.as_bytes()[0].is_ascii_alphabetic()
                || fields.iter().any(|(k, _)| *k == key)
                || pairs
                    .replace(value.is_some())
                    .is_some_and(|p| p != value.is_some())
            {
                return None;
            }
            fields.push((key, value));
        }
        if self.sort {
            fields.sort_unstable();
        }
        let list = fields
            .into_iter()
            .map(|(key, v)| match v {
                Some(n) => format!("{key}={n}"),
                None => key.to_owned(),
            })
            .collect::<Vec<_>>()
            .join(",");
        Some(list)
    }

    pub(crate) fn correction(&self, draft: &str) -> String {
        let Some(values) = self.normalized_values(draft) else {
            if let Some(hint) = self.check.as_ref().and_then(tabular::Check::copy_format) {
                return hint;
            }
            return "Use the exact prefix and format below, with no task tags, prose or markup. Never repeat a key.".into();
        };
        if let Some(check) = self.check.as_ref().filter(|c| !c.accepts(&values)) {
            return check.feedback(&values);
        }
        "Return the complete result in one short line using the successful Read.".into()
    }

    fn canonical(&self, text: &str) -> Option<String> {
        let list = self.normalized_values(text)?;
        if self
            .check
            .as_ref()
            .is_some_and(|check| !check.accepts(&list))
        {
            return None;
        }
        Some(format!("{}{list}", self.prefix))
    }

    pub(crate) fn validate(&self, raw: &str, retried: bool) -> Option<(String, Value)> {
        let canonical = self.canonical(raw)?;
        let mut proof = json!({"raw_sha256":hex::encode(Sha256::digest(raw.as_bytes())),
            "normalized": canonical!=raw.trim(),"retried":retried});
        if let Some(check) = &self.check {
            proof[check.marker()] = json!(true);
        }
        Some((canonical, proof))
    }
}

fn unwrap_pair(s: &str, left: char, right: char) -> &str {
    s.strip_prefix(left)
        .and_then(|s| s.strip_suffix(right))
        .map_or(s, str::trim)
}

fn integer(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit())
}

const RECEIPT: &str = "\nRECEIPT ";
const REPLAY: &str = "child_result_redelivery";
const REISSUE: &str =
    "Host redelivery from the admitted result. Replace the earlier fragment for this child.\n";

fn code(source: &str, body: &str) -> String {
    // A short transmission check, never a credential or admission authority.
    let sum = Sha256::new()
        .chain_update(source)
        .chain_update(body)
        .finalize();
    format!(
        "{:06}",
        u32::from_be_bytes([sum[0], sum[1], sum[2], sum[3]]) % 1_000_000
    )
}

/// Append only at the original, sealed Read projection. A cut through the
/// JSON (even at a plausible digit) removes the corresponding challenge.
pub(crate) fn frame(parent: &Session, message: &mut Message, validated: bool) {
    if contract(parent).is_none() || (!validated && requires_full_read(parent)) {
        return;
    }
    let Some(meta) = message.metadata.as_ref() else {
        return;
    };
    let Some(actor) = meta["child_session_id"].as_str() else {
        return;
    };
    let Some(key) = team_review::completion_key(meta, actor, &parent.id) else {
        return;
    };
    let token = code(&key, &message.content);
    message.content.push_str(&format!("{RECEIPT}{token}"));
    if validated {
        if let Some(metadata) = message.metadata.as_mut() {
            metadata["child_report_validated"] = json!(true);
        }
    }
}

/// Keep the content check in the admitted envelope. This does not enlarge
/// the provider prompt. Only frame() can mark a fully revalidated report.
pub(crate) fn bind_check(child: &Session, message: &mut Message) {
    let Some(meta) = message.metadata.as_mut() else {
        return;
    };
    if meta["child_report_validated"] != true || meta["child_session_id"] != child.id {
        return;
    }
    if let Some(proof) = child.messages.last().and_then(|m| m.metadata.as_ref()) {
        if let Some(marker) = tabular::MARKERS
            .iter()
            .find(|&&s| proof["team_report"][s] == true)
        {
            meta["child_report_check"] = json!(marker);
        }
    }
}

#[derive(Clone, PartialEq)]
struct Frame {
    id: String,
    actor: String,
    source: String,
    token: String,
}

impl Frame {
    fn admitted(parent: &Session, message: &Message) -> Option<Self> {
        use crate::session_app::child_result_frame::{RESULT_END, RESULT_GUARD};
        let meta = message.metadata.as_ref()?;
        if meta["runtime_kind"] != "child_completion_resume"
            || meta["child_status"] != "completed"
            || meta["child_final_response_included"] != true
            || meta["child_output_truncated"] == true
            || (meta["child_report_validated"] != true && requires_full_read(parent))
            || message.compressed
            || message.compression_level != 0
            || message.compressed_by_event_id.is_some()
        {
            return None;
        }
        let SessionMessageBody::ChildOutcome(outcome) = admitted_outcome(parent, message)?.body
        else {
            return None;
        };
        let actor = outcome.child_session_id;
        if outcome.status != "completed"
            || outcome.error.is_some()
            || meta["child_session_id"] != actor
        {
            return None;
        }
        let source = team_review::completion_key(meta, &actor, &parent.id)?;
        let (body, suffix) = message.content.rsplit_once(RECEIPT)?;
        let token = code(&source, body);
        let (header, content) = body.split_once("\n\n")?;
        if suffix.lines().next()? != token
            || !header.ends_with(RESULT_GUARD)
            || !content.contains(RESULT_END)
        {
            return None;
        }
        Some(Self {
            id: message.id.clone(),
            actor,
            source,
            token,
        })
    }

    fn reissue(&self, original: &Message) -> Message {
        let mut message = Message::user(format!("{REISSUE}{}", original.content));
        message.metadata = Some(json!({"runtime_kind":REPLAY,"hidden_from_ui":true,
            "original_notice_id":self.id,"child_session_id":self.actor,
            "source_sha256":self.source}));
        message
    }
}

/// Correlate a failed follow-up and a later Host-authorized activation
/// without storing error text or exposing another token to the model.
pub(crate) fn bind_followup(
    parent: &Session,
    child: &Session,
    completion: &crate::runtime::execution::ChildCompletion,
    message: &mut Message,
) {
    use crate::runtime::execution::ChildCompletionSource;
    let Some(input) = child
        .session_inbox_admission()
        .and_then(|s| s.latest_admitted_id())
    else {
        return;
    };
    let (Some(meta), Some(source)) = (message.metadata.as_mut(), completion.source.as_ref()) else {
        return;
    };
    let failure = completion.status == "error"
        && source.result_message_id.is_none()
        && meta["child_final_response_included"] == false
        && meta["child_report_rejected"] != true
        && completion
            .error
            .as_deref()
            .is_some_and(|e| !e.ends_with(INVALID_REPORT));
    let validated = completion.status == "completed"
        && meta["child_report_validated"] == true
        && parent.messages.iter().rev().take(128).any(|m| {
            m.metadata.as_ref().is_some_and(|v| {
                v["child_session_id"] == child.id && v["child_failed_source_sha256"].is_string()
            })
        });
    if !(failure || validated)
        || source.reconciled_failure_at().is_some()
        || !source.matches_completion(completion)
        || !requires_full_read(parent)
        || !super::result_projection::observable_member(parent, child)
        || !source.matches_parent(child, parent)
        || ChildCompletionSource::from_committed_session(child).as_ref() != Some(source)
    {
        return;
    }
    // Input history and the admitted inbox ID stay fixed across a retry.
    // A fresh chat to the same actor changes both. The activation ID changes
    // on every run and is intentionally part of the separate source digest.
    let key = json!([
        parent.id,
        child.id,
        child.created_at,
        input.as_str(),
        source.assignment_sha256,
        source.input_sha256
    ]);
    meta["child_followup_sha256"] = json!(hex::encode(Sha256::digest(key.to_string().as_bytes())));
    if failure {
        meta["child_failed_source_sha256"] = json!(team_review::source_digest(source));
    }
}

pub(super) fn followup_failure(meta: &Value) -> Option<(&str, &str)> {
    let input = meta["child_followup_sha256"].as_str()?;
    let source = meta["child_failed_source_sha256"].as_str()?;
    (meta["child_final_response_included"] == false
        && meta["child_output_truncated"] != true
        && meta["child_report_rejected"] != true
        && meta["child_report_validated"] != true
        && [input, source]
            .into_iter()
            .all(super::result_projection::lowercase_sha256))
    .then_some((input, source))
}

/// Keep the original assignment pending across exactly one failed activation.
/// Only a new validated frame can discharge it. This never initiates work.
fn replaced_followup(
    parent: &Session,
    messages: &[Message],
    frames: &[Frame],
    actor: &str,
) -> bool {
    let Some(failure) = messages.first() else {
        return false;
    };
    let Some(meta) = failure.metadata.as_ref() else {
        return false;
    };
    let Some((input, source)) = followup_failure(meta) else {
        return false;
    };
    if frames.len() != 2
        || !frames.iter().any(|f| f.actor == actor)
        || frames.iter().any(|f| f.source == source)
        || failure.compressed
        || failure.compression_level != 0
        || failure.compressed_by_event_id.is_some()
        || meta["child_session_id"] != actor
        || !requires_full_read(parent)
    {
        return false;
    }
    if !matches!(admitted_outcome(parent, failure).map(|e| e.body),
        Some(SessionMessageBody::ChildOutcome(o)) if o.child_session_id == actor && o.status == "error"
           && !o.error.as_deref().is_some_and(|e| e.ends_with(INVALID_REPORT)))
    {
        return false;
    }
    let Some((end, next)) = messages
        .iter()
        .enumerate()
        .skip(1)
        .find(|(_, m)| m.role == Role::User)
    else {
        return false;
    };
    super::terminal_wait::queued_retry(&messages[..=end], actor) == Some(true)
        && next
            .metadata
            .as_ref()
            .is_some_and(|m| m["child_followup_sha256"] == input)
        && Frame::admitted(parent, next).is_some_and(|f| f.actor == actor && f.source != source)
}

/// Private to one buffered answer. No draft values or text are retained.
pub(crate) struct Recheck {
    frames: Vec<Frame>,
    hint: Option<String>,
    wrong: Option<Vec<usize>>,
    first_reason: &'static str,
    final_pass: bool,
}

impl Recheck {
    pub(crate) fn first_reason(&self) -> &'static str {
        self.first_reason
    }

    pub(crate) fn final_pass(&self) -> bool {
        self.final_pass
    }
}

pub(crate) struct Delivery {
    answer: Option<tabular::Answer>,
    frames: Vec<Frame>,
    replayed: bool,
}

impl Delivery {
    pub(crate) fn current(parent: &Session) -> Option<Self> {
        contract(parent)?;
        let start = team_review::intent::request(parent)?;
        let messages = &parent.messages[start + 1..];
        if messages.len() > 128 {
            return None;
        }
        let mut awaiting = Vec::new();
        let mut frames: Vec<Frame> = Vec::new();
        let mut replayed = false;
        for (i, m) in messages.iter().enumerate() {
            if m.role == Role::Tool {
                if let Some(ReviewReceipt::Dispatch(_, actor, follow)) = review_receipt(messages, i)
                {
                    if awaiting.contains(&actor)
                        || frames.iter().any(|f| f.actor == actor) != follow
                        || replayed
                    {
                        return None;
                    }
                    awaiting.push(actor);
                }
            } else if m.role == Role::User {
                let meta = m.metadata.as_ref()?;
                let kind = meta.get("runtime_kind")?.as_str()?;
                if kind == "child_completion_resume" && meta["child_status"] == "error" {
                    let [actor] = awaiting.as_slice() else {
                        return None;
                    };
                    if replayed || !replaced_followup(parent, &messages[i..], &frames, actor) {
                        return None;
                    }
                    continue;
                }
                if kind == REPLAY {
                    replayed = true;
                    continue;
                }
                let frame = Frame::admitted(parent, m)?;
                if frames
                    .iter()
                    .any(|f| f.token == frame.token || f.source == frame.source)
                {
                    return None;
                }
                let idx = awaiting.iter().position(|a| a == &frame.actor)?;
                awaiting.remove(idx);
                frames.push(frame);
            }
        }
        if !awaiting.is_empty()
            || !(2..=3).contains(&frames.len())
            || frames[0].actor == frames[1].actor
        {
            return None;
        }
        let answer = tabular::Answer::prepare(parent, &frames);
        Some(Self {
            frames,
            replayed,
            answer,
        })
    }

    pub(super) fn confirmed_by(&self, message: &Message) -> bool {
        let Some(proof) = message
            .metadata
            .as_ref()
            .and_then(|m| m.get("team_delivery"))
        else {
            return false;
        };
        message.role == Role::Assistant
            && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
            && !message.content.trim().is_empty()
            && proof["confirmed"] == self.frames.len()
            && proof["notice_ids"].as_array().is_some_and(|ids| {
                ids.len() == self.frames.len()
                    && ids
                        .iter()
                        .zip(&self.frames)
                        .all(|(id, frame)| id.as_str() == Some(&frame.id))
            })
    }

    pub(crate) fn hint(&self) -> String {
        if let Some(check) = &self.answer {
            // Ask for the exact, validated layout on the first pass. Never put
            // the expected numbers or receipt codes in the instruction.
            let source = if self.replayed {
                "Use complete originals and redeliveries once. Ignore fragments."
            } else {
                "Use complete results only."
            };
            let math = if self.frames.len() == 3 {
                " Match keys and apply the same exclusions before and after."
            } else {
                ""
            };
            return format!(
                "Host transport protocol (first line removed before display): write ACK followed by all {} six-digit RECEIPT codes separated by spaces on line 1. Keep leading zeros. Only line 2 goes to the user. {} {source} If fewer codes, stop after ACK with visible codes for redelivery. Never guess. No tools.{math} Always begin with ACK.",
                self.frames.len(), check.retry_layout()
            );
        }
        let recovery = if self.replayed {
            "Start a fresh ACK from all full results including intact originals and Host redeliveries. Keep leading zeros. Count each code once. Ignore fragments. Do not omit line 2 when all codes are present."
        } else {
            "Check codes first. If fewer, stop after ACK with the visible codes. Host retrieves missing results. Never guess."
        };
        let arithmetic = if self.frames.len() == 3 {
            "Match by key. Use the same filter before and after. Check each total by subtracting omitted rows. Keep the requested order."
        } else {
            "Match records by key and verify arithmetic."
        };
        format!("Host transport protocol (first line removed before display): write ACK followed by all {} six-digit RECEIPT codes separated by spaces on line 1. On line 2 give the user's exact final answer. {recovery} No wait, inspect or other tools. {arithmetic}", self.frames.len())
    }

    fn confirmed<'a>(&self, draft: &'a str) -> Option<(Vec<&'a str>, &'a str)> {
        let (header, answer) = draft.trim().split_once('\n').unwrap_or((draft.trim(), ""));
        let mut words = header.split_ascii_whitespace();
        if words.next() != Some("ACK") {
            return None;
        }
        let mut seen = Vec::new();
        for word in words {
            if seen.contains(&word) || !self.frames.iter().any(|f| f.token == word) {
                return None;
            }
            seen.push(word);
        }
        Some((seen, answer.trim()))
    }

    pub(crate) fn structured_answer(&self) -> bool {
        self.answer.is_some()
    }

    /// A missing ACK is transport work, distinct from an answer error.
    pub(crate) fn receipt_retry(&self, draft: &str) -> Recheck {
        let first_reason = match self.confirmed(draft) {
            None if draft.trim().is_empty() => "empty_output",
            None if draft.trim_start().starts_with("ACK") => "invalid_ack",
            None => "missing_ack",
            Some((seen, _)) if seen.len() < self.frames.len() => "partial_ack",
            Some((_, "")) => "missing_answer",
            Some(_) => "invalid_answer",
        };
        self.retry_for(first_reason)
    }

    fn retry_for(&self, first_reason: &'static str) -> Recheck {
        Recheck {
            frames: self.frames.clone(),
            hint: None,
            wrong: None,
            first_reason,
            final_pass: false,
        }
    }

    /// A complete ACK with a rejected final answer needs no replay.
    /// Do not pass draft text to the next turn.
    pub(crate) fn recheck(&self, draft: &str) -> Option<Recheck> {
        let check = self.answer.as_ref()?;
        let (seen, answer) = self.confirmed(draft)?;
        if seen.len() != self.frames.len() {
            return None;
        }
        let hint = check.correction(answer)?;
        let wrong = check.wrong_fields(answer);
        let first_reason = if answer.is_empty() {
            "missing_answer"
        } else if wrong.is_some() {
            "answer_value"
        } else {
            "answer_layout"
        };
        Some(Recheck {
            hint: Some(hint),
            wrong,
            ..self.retry_for(first_reason)
        })
    }

    /// One last turn after actual redelivery, or for a newly provable
    /// arithmetic error. Never send frames twice, repeat a failed arithmetic
    /// correction or carry a draft over to a different set of receipts.
    pub(crate) fn late_correction(&self, prior: &Recheck, draft: &str) -> Option<Recheck> {
        if prior.final_pass || prior.frames != self.frames {
            return None;
        }
        if self.replayed && prior.hint.is_none() && self.structured_answer() {
            if self.validate(draft).is_some() {
                return None;
            }
            let mut next = self.recheck(draft).unwrap_or_else(|| Recheck {
                hint: Some("Confirmation incomplete. Copy each code once from complete original or redelivered results. Preserve leading zeros. Ignore fragments. Never guess.".into()),
                ..self.retry_for(prior.first_reason)
            });
            next.first_reason = prior.first_reason;
            next.final_pass = true;
            return Some(next);
        }
        let mut next = self.recheck(draft)?;
        let wrong = next.wrong.as_ref()?;
        if prior
            .wrong
            .as_ref()
            .is_some_and(|old| old.iter().any(|i| wrong.contains(i)))
        {
            return None;
        }
        next.first_reason = prior.first_reason;
        next.final_pass = true;
        Some(next)
    }

    pub(crate) fn correction(&self, recheck: &Recheck) -> Option<String> {
        let answer = self.answer.as_ref()?;
        if self.frames != recheck.frames {
            return None;
        }
        // Frames were already confirmed or reissued. Require a fresh
        // confirmation without quoting codes or draft text.
        Some(format!(
            "{} Host transport protocol (first line removed before display): reply again with exactly two plain lines. Line 1 must repeat ACK followed by all {} distinct six-digit RECEIPT codes separated by spaces. {} No tools or commentary.",
            recheck.hint.as_deref()?,
            self.frames.len(),
            answer.retry_layout(),
        ))
    }

    pub(crate) fn validate(&self, draft: &str) -> Option<(String, Value)> {
        let (seen, answer) = self.confirmed(draft)?;
        if seen.len() != self.frames.len()
            || answer.is_empty()
            || answer.starts_with("ACK ")
            || answer
                .lines()
                .any(|line| line.starts_with("ACK ") || line.starts_with("RECEIPT "))
        {
            return None;
        }
        let mut proof = json!({"confirmed":seen.len(),"redelivered":self.replayed,
            "notice_ids":self.frames.iter().map(|f|&f.id).collect::<Vec<_>>()});
        if let Some(check) = &self.answer {
            if !check.accepts(answer) {
                return None;
            }
            proof["integer_layout_checked"] = json!(true);
            if let Some(marker) = check.value_check() {
                proof[marker] = json!(true);
            }
        }
        Some((answer.to_owned(), proof))
    }

    /// A real query already paid for the next turn. Fill in unconfirmed
    /// frames alongside its receipt in the same request.
    pub(crate) fn queried(&self, session: &Session) -> bool {
        if self.replayed {
            return false;
        }
        let Some(last) = self.frames.last() else {
            return false;
        };
        let Some(i) = session.messages.iter().rposition(|m| m.id == last.id) else {
            return false;
        };
        super::terminal_wait::result_queried(&session.messages[i + 1..], |actor| {
            self.frames.iter().any(|f| f.actor == actor)
        })
        .is_some()
    }

    pub(crate) fn replay(&self, saved: &Session, draft: &str) -> Option<Vec<Message>> {
        // Reload the precise admitted version. A reused worker may already
        // have a newer answer. Never fetch its latest text by actor alone.
        let prior = Self::current(saved)?;
        if self.replayed || prior.replayed || prior.frames != self.frames {
            return None;
        }
        let (seen, _) = self.confirmed(draft).unwrap_or_default();
        self.frames
            .iter()
            .filter(|f| seen.len() == self.frames.len() || !seen.contains(&f.token.as_str()))
            .map(|f| {
                let message = saved.messages.iter().rev().find(|m| m.id == f.id)?;
                Some(f.reissue(message))
            })
            .collect()
    }
}

/// Do not present the same result twice during recovery. A transport may
/// keep clipping the first copy to a valid-looking number. Suppress it only
/// when the exact reissue survives provider context selection. The durable
/// admitted outcome and its source remain unchanged.
pub(crate) fn superseded(parent: &Session, selected: &[Message]) -> Vec<String> {
    let replay = |m: &Message| {
        m.role == Role::User
            && !m.compressed
            && m.compressed_by_event_id.is_none()
            && m.compression_level == 0
            && m.metadata
                .as_ref()
                .is_some_and(|a| a["runtime_kind"] == REPLAY && a["hidden_from_ui"] == true)
    };
    if !selected.iter().rev().take(128).any(replay) {
        return Vec::new();
    }
    let Some(delivery) = Delivery::current(parent).filter(|d| d.replayed) else {
        return Vec::new();
    };
    delivery
        .frames
        .into_iter()
        .filter_map(|frame| {
            let original = parent
                .messages
                .iter()
                .rev()
                .take(128)
                .find(|m| m.id == frame.id)?;
            let copy = selected.iter().rev().take(128).find(|m| {
                replay(m)
                    && m.metadata.as_ref().is_some_and(|a| {
                        a["original_notice_id"] == frame.id
                            && a["child_session_id"] == frame.actor
                            && a["source_sha256"] == frame.source
                    })
                    && m.content.strip_prefix(REISSUE) == Some(original.content.as_str())
                    && m.content_parts.as_ref().is_none_or(Vec::is_empty)
            })?;
            parent
                .messages
                .iter()
                .rev()
                .take(128)
                .any(|m| {
                    m.id == copy.id
                        && replay(m)
                        && m.content == copy.content
                        && m.metadata == copy.metadata
                })
                .then_some(frame.id)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compact() -> Report {
        Report {
            prefix: "PROOF=data.csv:".into(),
            sort: true,
            shape: Shape::List,
            followup: false,
            check: None,
        }
    }

    #[test]
    fn basename_matches_sentence_punctuation_not_other_files() {
        for s in [
            "check out/a.csv. Then stop",
            "a.csv.",
            "只读a.csv。",
            "`a.csv`",
        ] {
            assert!(mentions_file(s, "a.csv"), "{s}");
        }
        for s in [
            "ba.csv",
            "a.csv.old",
            "a.csv2",
            ".a.csv",
            "a.csv..",
            "z-a.csv",
        ] {
            assert!(!mentions_file(s, "a.csv"), "{s}");
        }
    }

    #[test]
    fn verify_committed_report_needs_marker_assignment_and_canonical_text() {
        let mut parent = Session::new("parent", "model");
        parent.add_message(Message::user("Use two agents in parallel via SubAgent, use only Read on local files, then wait. Reply in one line NOTE=<filename>.log:<result> with one integer."));
        let mut child = Session::new_child_of("child", &parent, "model", "Child");
        let reply = "NOTE=data.log:23";
        child.add_message(Message::assistant(reply, None));
        let valid = |who: &Session, task: &str| {
            Report::validated_reply(&parent, who, task, "/workspace/data.log")
        };
        assert!(!valid(&child, "read data.log"));
        let (_, proof) = Report::for_file(&parent, &child, "read data.log", "data.log")
            .unwrap()
            .validate(reply, false)
            .unwrap();
        child.messages.last_mut().unwrap().metadata = Some(json!({"team_report":proof}));
        assert!(valid(&child, "read data.log"));
        assert!(!valid(&child, "read other.log"));
        child.messages.last_mut().unwrap().content = "NOTE=wrong.log:23".into();
        assert!(!valid(&child, "read data.log"));
    }

    #[test]
    fn a_single_keyed_update_rejects_duplicate_or_unassigned_reads_only() {
        let input="读取 patch.csv 按键加上 qty。成员只回复一行 LOG=文件名.csv:结果，patch 列出所有新值，写作字母=整数。";
        let contract = parse_contract(input).unwrap();
        let check = |task: &str, names: &[&str]| {
            let calls = names
                .iter()
                .enumerate()
                .map(|(i, name)| bamboo_domain::ToolCall {
                    id: format!("{i}"),
                    tool_type: "function".into(),
                    function: bamboo_domain::FunctionCall {
                        name: "Read".into(),
                        arguments: json!({"file_path":name}).to_string(),
                    },
                })
                .collect::<Vec<_>>();
            redundant_reads(input, &contract, task, &calls).unwrap_or(false)
        };
        assert!(check("Read patch.csv", &["/d/patch.csv", "/d/patch.csv"]));
        assert!(check("Read patch.csv", &["/d/other.csv", "/d/patch.csv"]));
        assert!(!check("Read patch.csv", &["/d/patch.csv"]));
        assert!(!check("Read patch.csv", &["/d/other.csv", "/d/third.csv"]));
        assert!(!check(
            "Read patch.csv and other.csv",
            &["/d/patch.csv", "/d/other.csv"]
        ));
        assert!(!check("Read patch.csv", &["/d/patch.csv", "/b/patch.csv"]));
        assert!(!check("Read other.csv", &["/d/other.csv", "/d/other.csv"]));
    }

    #[test]
    fn a_sealed_sum_must_match_both_the_current_table_and_the_original_marker() {
        let mut parent = Session::new("parent", "model");
        parent.add_message(Message::user("Use two agents in parallel via SubAgent, use only Read on local files, then wait. For n.csv and s.csv, separately sum net where flag=Yes. Reply in one line PROOF=<filename>.csv:<result> with one integer for the net total."));
        let mut child = Session::new_child_of("child", &parent, "model", "child");
        let mut read = Message::tool_result("tool", " 1\tflag,net\n 2\tYes,5\n 3\tNo,3\n 4\tYes,4");
        read.tool_success = Some(true);
        child.add_message(read);
        let check = Report::for_file(&parent, &child, "Read n.csv", "n.csv").unwrap();
        assert!(check.validate("PROOF=n.csv:12", false).is_none());
        let (reply, proof) = check.validate("PROOF=n.csv:9", true).unwrap();
        assert_eq!(proof["sum_checked"], true);
        let mut answer = Message::assistant(reply, None);
        answer.metadata = Some(json!({"team_report":proof}));
        child.add_message(answer);
        let valid =
            |member: &Session| Report::validated_reply(&parent, member, "Read n.csv", "n.csv");
        assert!(valid(&child));
        for kind in ["missing", "wrong_rule", "source", "number"] {
            let mut changed = child.clone();
            let meta = changed.messages[1].metadata.as_mut().unwrap();
            match kind {
                "missing" => meta["team_report"]["sum_checked"] = json!(false),
                "wrong_rule" => meta["team_report"]["copy_checked"] = json!(true),
                "source" => changed.messages[0].content.push_str("\n 5\tYes,1"),
                "number" => changed.messages[1].content = "PROOF=n.csv:8".into(),
                _ => unreachable!(),
            }
            assert!(!valid(&changed), "{kind}");
        }
    }

    #[test]
    fn limited_to_explicit_unambiguous_member_templates() {
        assert!(parse_contract("summarize facts in one line").is_none());
        assert!(parse_contract("PROOF=文件名.csv:结果").is_none());
        assert!(parse_contract("只回复一行 A=文件名.csv:结果 B=文件名.csv:结果").is_none());
        let plan = parse_contract(
            "reply in one line PROOF=<filename>.csv:<result> letters in alphabetical order",
        )
        .unwrap();
        assert_eq!(
            (plan.label, plan.extension, plan.sort),
            ("PROOF", ".csv", true)
        );
    }

    #[test]
    fn repair_separators_only_and_record_original_fingerprint() {
        let r = compact();
        for (a, b) in [
            ("`PROOF = data.csv：< B , A >`", "A,B"),
            ("PROOF=data.csv: C = -4， A=7", "A=7,C=-4"),
        ] {
            let (text, proof) = r.validate(a, false).unwrap();
            assert_eq!(text, format!("PROOF=data.csv:{b}"));
            assert_eq!(proof["normalized"], true);
            assert_eq!(
                proof["raw_sha256"],
                hex::encode(Sha256::digest(a.as_bytes()))
            );
            assert_eq!(r.validate(&text, true).unwrap().1["normalized"], false);
        }
        assert!(r.canonical("PROOF=data.csv:7").is_none());
        let number = Report {
            shape: Shape::Integer,
            ..compact()
        };
        assert_eq!(
            number.canonical("PROOF=data.csv: -109").unwrap(),
            "PROOF=data.csv:-109"
        );
        assert!(number.canonical("PROOF=data.csv:A").is_none());
        let mut unsorted = r;
        unsorted.sort = false;
        assert_eq!(
            unsorted.canonical("PROOF=data.csv:C, A").unwrap(),
            "PROOF=data.csv:C,A"
        );
    }

    #[test]
    fn a_letters_only_clause_stays_with_the_named_member() {
        let input = "inventory 列出数值，errors 只列出出现错误的字母。按字母升序。";
        assert!(letters_only(input, "errors.csv"));
        assert!(!letters_only(input, "inventory.csv"));
        assert!(!letters_only(input, "err.csv"));
        let report = Report {
            shape: Shape::Letters,
            ..compact()
        };
        assert_eq!(
            report.canonical("PROOF=data.csv:<D>、<C>").unwrap(),
            "PROOF=data.csv:C,D"
        );
        assert!(report.canonical("PROOF=data.csv:C=1,D=2").is_none());
    }

    #[test]
    fn required_numeric_pairs_cannot_silently_become_letters() {
        let instruction = "只回复一行 NOTE=文件名.csv:结果。inventory 列出全部商品，errors 只列出出现错误的字母。商品和数值写作字母=整数，按字母升序。";
        let contract = parse_contract(instruction).unwrap();
        assert_eq!(contract.shape("errors.csv"), Shape::Letters);
        let shape = contract.shape("inventory.csv");
        assert_eq!(shape, Shape::Pairs);
        let report = Report { shape, ..compact() };
        assert!(report.canonical("PROOF=data.csv:A,C").is_none());
        assert_eq!(
            report.canonical("PROOF=data.csv:C=-1,A=4").unwrap(),
            "PROOF=data.csv:A=4,C=-1"
        );
        for (spec, shape) in [
            ("list of letter=integer pairs", Shape::Pairs),
            (
                "single letters or list of letter=integer pairs",
                Shape::List,
            ),
            ("letters only", Shape::Letters),
        ] {
            let input = format!("one line NOTE=<filename>.csv:<result> {spec}");
            assert_eq!(parse_contract(&input).unwrap().shape("data.csv"), shape);
        }
    }

    #[test]
    fn ambiguous_or_mismatched_values_are_never_guessed() {
        let r = compact();
        for s in [
            "PROOF=data.csv:",
            "PROOF=other.csv:7",
            "DATA=data.csv:7",
            "PROOF=data.csv:2 4",
            "PROOF=data.csv:A,A",
            "PROOF=data.csv:A=2,A=3",
            "PROOF=data.csv:A=2,B",
            "PROOF=data.csv:A,",
            "PROOF=data.csv:1.2",
            "PROOF=data.csv:A=-",
            "PROOF=data.csv:结果",
            "PROOF=data.csv:4\nmore",
            "PROOF=data.csv:<value>",
            "PROOF=data.csv:7 or 8",
            "PROOF=data.csv:7\nRECEIPT 123456",
        ] {
            assert!(r.canonical(s).is_none(), "{s}");
        }
        assert!(r
            .canonical(&format!("PROOF=data.csv:{}", "9".repeat(513)))
            .is_none());
    }

    #[test]
    fn partial_duplicate_stale_or_visible_headers_fail_closed() {
        let frames = ["009231", "123456"]
            .into_iter()
            .map(|t| Frame {
                id: t.into(),
                actor: t.into(),
                source: t.into(),
                token: t.into(),
            })
            .collect();
        let delivery = Delivery {
            answer: None,
            frames,
            replayed: false,
        };
        for (draft, reason) in [
            ("", "empty_output"),
            ("ok", "missing_ack"),
            ("ACK 009231\nok", "partial_ack"),
            ("ACK 009231 009231\nok", "invalid_ack"),
            ("ACK 123456 009231", "missing_answer"),
        ] {
            assert_eq!(delivery.receipt_retry(draft).first_reason(), reason);
        }
        for reply in [
            "ok",
            "ACK 009231\nok",
            "ACK 123456 123456\nok",
            "ACK 123456 009231",
            "ACK 999999 009231\nok",
            "ACK 009231 123456 101010\nok",
            "ACK 123456 009231\nACK 123456 009231\nok",
        ] {
            assert!(delivery.validate(reply).is_none(), "{reply}");
        }
        let (reply, proof) = delivery.validate("ACK 123456 009231\r\nanswer").unwrap();
        assert_eq!(reply, "answer");
        assert_eq!(proof["confirmed"], 2);
        assert_ne!(code("a", "same"), code("b", "same"));
        assert_ne!(code("a", "12"), code("a", "123"));
    }
}
