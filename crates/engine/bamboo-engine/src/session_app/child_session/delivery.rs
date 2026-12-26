//! Request-scoped compact Read reports. Shape, source and delivery are
//! separate checks. None establishes that a member's calculation is true.
use super::{
    result_projection::{read_path, SHORT_ANSWER_BYTES},
    team_review,
    terminal_wait::{assignment, review_receipt, ReviewReceipt},
};
use crate::session_app::child_completion_coordinator::admitted_outcome;
use bamboo_domain::{Message, Role, Session, SessionMessageBody};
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

pub(crate) const INVALID_REPORT: &str = "team_report: invalid or incomplete compact Read report";

pub(crate) struct Report {
    prefix: String,
    sort: bool,
    list: bool,
    followup: bool,
    letters_only: bool,
}

impl Report {
    pub(crate) fn prepare(parent: &Session, child: &Session) -> Option<Self> {
        let contract = contract(parent)?;
        let [.., request, receipt] = child.messages.as_slice() else {
            return None;
        };
        let path = read_path(parent, child, request, receipt, child.host_run_id()?)?;
        let name = std::path::Path::new(&path).file_name()?.to_str()?;
        let task = assignment(parent, child, true)?;
        if name.len() > 128
            || !name.ends_with(contract.extension)
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            || !task
                .message
                .split(|c: char| !(c.is_ascii_alphanumeric() || "._-".contains(c)))
                .any(|s| s == name)
        {
            return None;
        }
        Some(Self {
            prefix: format!("{}={name}:", contract.label),
            sort: contract.sort,
            list: contract.list,
            letters_only: contract.list && letters_only(contract.spec, name),
            followup: child
                .session_inbox_admission()
                .and_then(|s| s.latest_admitted_id())
                .is_some(),
        })
    }

    pub(crate) fn hint(&self) -> String {
        let shape = if self.letters_only {
            "only the selected single letters separated by ASCII commas. Omit values, flags, brackets and dispatch tags"
        } else if self.list {
            "requested letters alone or letter=integer pairs, ASCII commas"
        } else {
            "one integer"
        };
        let follow = if self.followup {
            " Use the prior reply when required. If asked for updated values, apply each change to its original key and verify the result."
        } else {
            ""
        };
        format!(
            "Reply only {} then {shape}. No spaces or placeholders.{follow}",
            self.prefix
        )
    }

    // No extraction from prose, inferred fields, digit changes or recovery of
    // truncated strings. Reject mixed lists, empty items and duplicate keys.
    fn canonical(&self, text: &str) -> Option<String> {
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
        if !self.list {
            return integer(data).then(|| format!("{}{data}", self.prefix));
        }
        let mut fields = Vec::new();
        let mut pairs = None;
        for field in data.split([',', '，', '、']) {
            let field = unwrap_pair(field.trim(), '<', '>');
            let (key, value) = match field.split_once('=') {
                Some(_) if self.letters_only => return None,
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
        Some(format!("{}{list}", self.prefix))
    }

    pub(crate) fn validate(&self, raw: &str, retried: bool) -> Option<(String, Value)> {
        let canonical = self.canonical(raw)?;
        let proof = json!({"raw_sha256":hex::encode(Sha256::digest(raw.as_bytes())),
            "normalized": canonical!=raw.trim(),"retried":retried});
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
pub(crate) fn frame(parent: &Session, message: &mut Message) {
    if contract(parent).is_none() {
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
}

#[derive(PartialEq)]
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

pub(crate) struct Delivery {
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
                let kind = m.metadata.as_ref()?.get("runtime_kind")?.as_str()?;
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
        Some(Self { frames, replayed })
    }

    pub(crate) fn hint(&self) -> String {
        let recovery = if self.replayed {
            "Use the full redeliveries. Count repeated codes once. Ignore fragments."
        } else {
            "If ANY notice or code is missing, just output ACK with the available codes. Host retrieves missing results."
        };
        format!("Host transport protocol (first line removed before display): write ACK followed by all {} six-digit RECEIPT codes separated by spaces on line 1. On line 2 give the user's exact final answer. {recovery} No wait, inspect or other tools. Match records by key and verify arithmetic.", self.frames.len())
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
        Some((
            answer.to_owned(),
            json!({"confirmed":seen.len(),"redelivered":self.replayed,
            "notice_ids":self.frames.iter().map(|f|&f.id).collect::<Vec<_>>()}),
        ))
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
            list: true,
            followup: false,
            letters_only: false,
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
            list: false,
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
            letters_only: true,
            ..compact()
        };
        assert_eq!(
            report.canonical("PROOF=data.csv:<D>、<C>").unwrap(),
            "PROOF=data.csv:C,D"
        );
        assert!(report.canonical("PROOF=data.csv:C=1,D=2").is_none());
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
            frames,
            replayed: false,
        };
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
