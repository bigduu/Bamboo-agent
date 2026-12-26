//! Optional consistency check for an explicitly requested per-key integer
//! update. Never open a file, alter a reported value or send expected values.
use super::{local_request, mentions_file, team_review, Contract, Frame, Message, Role, Session};
use crate::session_app::child_completion_coordinator::READ_ACTIVATION;
use crate::session_app::child_session::result_projection::{unique_json, MAX_READ_RECEIPT_BYTES};
use regex::Regex;
use std::{collections::BTreeMap, sync::LazyLock};

type Values = BTreeMap<u8, i64>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Add,
    Subtract,
}

pub(super) struct Update {
    op: Op,
    expected: Values,
}

static OP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:按(?:项|键|编号|商品)\s*(加上|减去)\s*[`']?([a-z_][a-z_0-9]*)[`']?",
        r"|\b(add|subtract)\s+[`']?([a-z_][a-z_0-9]*)[`']?\s+(?:per|by|for each)\s+(?:key|item)\b)"
    ))
    .unwrap()
});

fn operation<'a>(input: &'a str, spec: &str, name: &str) -> Option<(Op, &'a str)> {
    let stem = std::path::Path::new(name).file_stem()?.to_str()?;
    let all = spec.split(['，', '。', ',', '\n', ';', '；']).any(|s| {
        let s = s.trim();
        let Some(rest) = s.strip_prefix(name).or_else(|| s.strip_prefix(stem)) else {
            return false;
        };
        let rest = rest.trim_start_matches([' ', ':', '：']);
        [
            "列出所有",
            "列出全部",
            "所有键",
            "全部键",
            "all keys",
            "list all keys",
            "every key",
        ]
        .iter()
        .any(|prefix| rest.starts_with(prefix))
    });
    if !all {
        return None;
    }
    let mut ops = OP.captures_iter(input);
    let found = ops.next()?;
    if ops.next().is_some() {
        return None;
    }
    let expr = found.get(0)?;
    let boundary = ['。', '\n', ';', '；', '!', '！', '?', '？'];
    let before = input[..expr.start()].rsplit(boundary).next()?;
    let after = input[expr.end()..].split(boundary).next()?.trim();
    let clause = format!("{before}{}{after}", expr.as_str()).to_ascii_lowercase();
    if !mentions_file(&clause, &name.to_ascii_lowercase())
        || [
            "不", "无需", "禁止", "忽略", "排除", "筛选", "仅", "乘", "除", "舍入", "示例",
            " not ", "never ", "don't ", "ignore ", "except ", "only ", "example", "filter",
            "multiply", "divide",
        ]
        .iter()
        .any(|s| clause.contains(s))
        || !(matches!(after, "" | ".")
            || (after.starts_with('后')
                && !after.contains(['再', '并', '，', ',', '+', '-', '*', '/', '或'])))
    {
        return None;
    }
    let verb = found.get(1).or_else(|| found.get(3))?.as_str();
    let column = found.get(2).or_else(|| found.get(4))?.as_str();
    let op = if verb == "加上" || verb.eq_ignore_ascii_case("add") {
        Op::Add
    } else {
        Op::Subtract
    };
    Some((op, column))
}

fn insert(values: &mut Values, key: &str, value: &str) -> Option<()> {
    let [key] = key.trim().as_bytes() else {
        return None;
    };
    let value = value.trim().parse::<i64>().ok()?;
    (key.is_ascii_alphabetic() && values.insert(*key, value).is_none()).then_some(())
}

fn pairs(text: &str) -> Option<Values> {
    let mut values = Values::new();
    for field in text.split(',') {
        let (key, value) = field.split_once('=')?;
        insert(&mut values, key, value)?;
    }
    Some(values)
}

// Require an intact, consecutively numbered two-column Read. Additional
// columns, missing rows, quotes, duplicate IDs and overflows are ambiguous.
fn table(body: &str) -> Option<(&str, &str, Values)> {
    if body.len() > MAX_READ_RECEIPT_BYTES || body.contains('"') {
        return None;
    }
    let mut lines = body.lines().enumerate().map(|(i, line)| {
        let (n, row) = line.split_once('\t')?;
        (n.trim().parse::<usize>().ok()? == i + 1).then_some(row)
    });
    let header = lines.next()??;
    let separator = if header.contains(',') { ',' } else { '\t' };
    let (id, field) = header.split_once(separator)?;
    let (id, field) = (id.trim(), field.trim());
    if [id, field]
        .iter()
        .any(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
        || id == field
    {
        return None;
    }
    let mut rows = Values::new();
    for line in lines {
        let (key, value) = line?.split_once(separator)?;
        insert(&mut rows, key, value)?;
    }
    (!rows.is_empty()).then_some((id, field, rows))
}

fn prior_message<'a>(parent: &'a Session, child: &Session) -> Option<&'a Message> {
    let start = team_review::intent::request(parent)?;
    let window = &parent.messages[start + 1..];
    if window.len() > 128 {
        return None;
    }
    let mut prior = window.iter().filter(|m| {
        m.metadata.as_ref().is_some_and(|v| {
            v["child_report_validated"] == true && v["child_session_id"] == child.id
        }) && Frame::admitted(parent, m).is_some_and(|f| f.actor == child.id)
    });
    let message = prior.next()?;
    prior.next().is_none().then_some(message)
}

impl Update {
    pub(super) fn prepare(
        parent: &Session,
        child: &Session,
        contract: &Contract<'_>,
        name: &str,
    ) -> Option<Self> {
        let (op, column) = operation(local_request(parent)?, contract.spec, name)?;
        let id = child.session_inbox_admission()?.latest_admitted_id()?;
        let messages = child.messages.as_slice();
        let history = if messages.last()?.role == Role::Assistant {
            messages.split_last()?.1
        } else {
            messages
        };
        let current = history.last()?;
        let i = history
            .iter()
            .enumerate()
            .rev()
            .take(5)
            .find(|(_, m)| m.id == id.as_str())?
            .0;
        let [.., original, report] = &history[..i] else {
            return None;
        };
        if original.role != Role::Tool
            || original.tool_success != Some(true)
            || original.metadata.as_ref()?[READ_ACTIVATION]
                .as_str()?
                .is_empty()
            || original.metadata.as_ref()?[READ_ACTIVATION].as_str() == child.host_run_id()
            || report.role != Role::Assistant
            || !report.metadata.as_ref()?["team_report"].is_object()
            || [original, report].iter().any(|m| {
                m.compressed || m.compressed_by_event_id.is_some() || m.compression_level != 0
            })
        {
            return None;
        }
        // This original was validated for the same actor and admitted by
        // the parent before the new assignment. Do not trust a quoted reply.
        let notice = prior_message(parent, child)?;
        if notice.created_at > history[i].created_at {
            return None;
        }
        let (_, body) = notice.content.split_once("\n\n")?;
        let body = body.strip_prefix("Child typed result:\n").unwrap_or(body);
        let frame = unique_json(body.lines().next()?).ok()?;
        let text = frame["child_text"]
            .as_str()
            .or_else(|| frame["untrusted_text"].as_str())?;
        if text != report.content {
            return None;
        }
        let (_, old) = text
            .strip_prefix(contract.label)?
            .strip_prefix('=')?
            .split_once(':')?;
        Self::from_tables(op, column, &original.content, old, &current.content)
    }

    fn from_tables(op: Op, column: &str, original: &str, old: &str, current: &str) -> Option<Self> {
        let (id, base, values) = table(original)?;
        let (key, field, changes) = table(current)?;
        if key != id
            || field != column
            || base == field
            || values != pairs(old)?
            || changes.len() != values.len()
        {
            return None;
        }
        let mut expected = Values::new();
        for (id, value) in values {
            let n = changes.get(&id)?;
            expected.insert(
                id,
                match op {
                    Op::Add => value.checked_add(*n)?,
                    Op::Subtract => value.checked_sub(*n)?,
                },
            );
        }
        Some(Self { op, expected })
    }

    pub(super) fn accepts(&self, values: &str) -> bool {
        pairs(values).as_ref() == Some(&self.expected)
    }

    pub(super) fn hint(&self) -> &'static str {
        match self.op {
            Op::Add => " For every original key add the signed change exactly once. Recheck every sum, including zero and negative changes.",
            Op::Subtract => " For every original key subtract the signed change exactly once. Recheck every difference, including negative changes.",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Report, Shape};
    use super::*;

    const ORIGINAL: &str = "     1\tcode,count\n     2\tR,8\n     3\tZ,-2\n     4\tP,10";
    const PRIOR: &str = "P=10,R=8,Z=-2";
    const CURRENT: &str = "     1\tcode,increment\n     2\tZ,-3\n     3\tP,0\n     4\tR,1";
    const SPEC: &str = "shipments 列出全部键的结果，按字母升序。";

    #[test]
    fn check_requires_one_explicit_operation_for_the_selected_file_and_all_keys() {
        let parse = |text: &'static str| operation(text, SPEC, "shipments.csv");
        assert_eq!(
            parse("读取 shipments.csv，按键加上 increment 后的数量。"),
            Some((Op::Add, "increment"))
        );
        assert_eq!(
            parse("读取 shipments.csv 按项减去 `increment`"),
            Some((Op::Subtract, "increment"))
        );
        assert_eq!(
            operation(
                "From shipments.csv subtract increment by key.",
                "shipments.csv: all keys",
                "shipments.csv"
            ),
            Some((Op::Subtract, "increment"))
        );
        for input in [
            "按项加上 increment",
            "读取 shipments.csv.old 按项加上 increment",
            "读取 shipments.csv 不要按项加上 increment",
            "读取 shipments.csv 按项加上 increment 后再乘二。",
            "读取 shipments.csv 按项加上 increment，按键减去 tax",
            "读取 shipments.csv 按项加上 increment。按项减去 tax",
            "From shipments.csv do not add increment by key.",
        ] {
            assert!(parse(input).is_none(), "{input}");
        }
        assert!(operation(
            "读取 shipments.csv 按项加上 increment",
            "shipments 列出前三名",
            "shipments.csv"
        )
        .is_none());
    }

    #[test]
    fn signed_updates_join_by_key_and_reject_wrong_numbers_without_rewriting_them() {
        let checked = Update::from_tables(Op::Add, "increment", ORIGINAL, PRIOR, CURRENT).unwrap();
        assert!(checked.accepts("P=10,Z=-5,R=9"));
        assert!(!checked.accepts("Z=-5,R=9"));
        assert!(!checked.accepts("Z=-5,P=10,R=9,T=0"));
        assert!(
            Update::from_tables(Op::Subtract, "increment", ORIGINAL, PRIOR, CURRENT)
                .unwrap()
                .accepts("P=10,R=7,Z=1")
        );
        let report = Report {
            shape: Shape::Pairs,
            update: Some(checked),
            followup: true,
            prefix: "SUMMARY=shipments.csv:".into(),
            sort: true,
        };
        assert!(!report.hint().contains("-5"));
        for retry in [false, true] {
            assert!(report
                .validate("SUMMARY=shipments.csv:P=10,R=9,Z=1", retry)
                .is_none());
        }
        let (accepted, proof) = report
            .validate("SUMMARY=shipments.csv:Z=-5,P=10,R=9", true)
            .unwrap();
        assert_eq!(accepted, "SUMMARY=shipments.csv:P=10,R=9,Z=-5");
        assert_eq!(proof["update_checked"], true);
        assert_eq!(proof["retried"], true);
        assert!(proof.get("expected").is_none());
    }

    #[test]
    fn inconsistent_sources_do_not_establish_a_numeric_contract() {
        for s in [
            CURRENT.replace("Z,-3", "Q,-3"),
            CURRENT.replace("Z,-3", "R,-3"),
            CURRENT.replace("Z,-3", "Z,1.5"),
            CURRENT.replace("Z,-3", "Z,4,2"),
            CURRENT.replace("Z,-3", "\"Z\",4"),
            CURRENT.replace("code,", "other,"),
            CURRENT.replace("4\tR", "5\tR"),
            CURRENT.replace("increment", "amount"),
            CURRENT.replace("R,1", "R,9223372036854775807"),
            format!("{CURRENT}\n[TRUNCATED]"),
        ] {
            assert!(
                Update::from_tables(Op::Add, "increment", ORIGINAL, PRIOR, &s).is_none(),
                "{s}"
            );
        }
        assert!(
            Update::from_tables(Op::Add, "increment", ORIGINAL, "Z=-2,R=7,P=10", CURRENT).is_none()
        );
        let tsv = CURRENT.replace(',', "\t");
        assert!(Update::from_tables(Op::Add, "increment", ORIGINAL, PRIOR, &tsv).is_some());
    }
}
