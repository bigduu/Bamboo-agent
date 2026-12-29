//! Bounded checks on complete tabular Read receipts. The operation is declared by
//! the user, never by file contents. No file access, edits or answer injection.
use super::{
    local_request, mentions_file, team_review, Contract, Frame, Message, Role, Session, Shape,
};
use crate::session_app::child_completion_coordinator::READ_ACTIVATION;
use crate::session_app::child_session::result_projection::{unique_json, MAX_READ_RECEIPT_BYTES};
use regex::Regex;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::LazyLock,
};

mod answer;
mod filtered_sum;
pub(super) use answer::Answer;

pub(super) const MARKERS: &[&str] = &[
    "update_checked",
    "selection_checked",
    "sum_checked",
    "copy_checked",
];

type Values = BTreeMap<u8, i64>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Op {
    Add,
    Subtract,
}

struct Update {
    op: Op,
    rows: BTreeMap<u8, Adjustment>,
}

struct Adjustment {
    base: i64,
    change: i64,
    expected: i64,
}

static OP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:按(?:项|键|编号|商品)\s*(加上|减去)\s*[`']?([a-z_][a-z_0-9]*)[`']?",
        r"|\b(add|subtract)\s+[`']?([a-z_][a-z_0-9]*)[`']?\s+(?:per|by|for each)\s+(?:key|item)\b)"
    ))
    .unwrap()
});

fn specification<'a>(spec: &'a str, name: &str) -> Option<&'a str> {
    let stem = std::path::Path::new(name).file_stem()?.to_str()?;
    let mut matches = spec
        .split(['，', '。', ',', '\n', ';', '；'])
        .filter_map(|s| {
            let s = s.trim();
            let rest = s.strip_prefix(name).or_else(|| s.strip_prefix(stem))?;
            if !rest.starts_with([' ', ':', '：']) && !rest.starts_with(['列', '只', '所', '全'])
            {
                return None;
            }
            Some(rest.trim_start_matches([' ', ':', '：']))
        });
    let result = matches.next()?;
    matches.next().is_none().then_some(result)
}

fn all_keys(spec: &str, name: &str) -> bool {
    specification(spec, name).is_some_and(|s| {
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
        .any(|prefix| s.starts_with(prefix))
    })
}

pub(super) fn operation<'a>(input: &'a str, spec: &str, name: &str) -> Option<(Op, &'a str)> {
    if !all_keys(spec, name) {
        return None;
    }
    let mut ops = OP.captures_iter(input);
    let found = ops.next()?;
    if ops.next().is_some() {
        return None;
    }
    let expr = found.get(0)?;
    let boundary = ['。', '\n', ';', '；', '!', '！', '?', '？'];
    let before = input[..expr.start()]
        .rsplit(boundary)
        .next()?
        .rsplit(". ")
        .next()?;
    let after = input[expr.end()..]
        .split(boundary)
        .next()?
        .split(". ")
        .next()?
        .trim();
    let clause = format!("{before}{}{after}", expr.as_str());
    if !mentions_file(&clause, name) {
        return None;
    }
    let clause = clause.to_ascii_lowercase();
    if clause.starts_with("not ")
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

fn insert<T>(values: &mut BTreeMap<u8, T>, key: &str, value: T) -> Option<()> {
    let [key] = key.trim().as_bytes() else {
        return None;
    };
    (key.is_ascii_alphabetic() && values.insert(*key, value).is_none()).then_some(())
}

fn pairs(text: &str) -> Option<Values> {
    let mut values = Values::new();
    for field in text.split(',') {
        let (key, value) = field.split_once('=')?;
        insert(&mut values, key, value.trim().parse().ok()?)?;
    }
    Some(values)
}

// Require an intact, consecutively numbered Read. Never interpret quoted
// fields or infer rows from a malformed line.
fn numbered(body: &str) -> Option<impl Iterator<Item = Option<&str>>> {
    if body.len() > MAX_READ_RECEIPT_BYTES || body.contains('"') {
        return None;
    }
    Some(body.lines().enumerate().map(|(i, line)| {
        let (n, row) = line.split_once('\t')?;
        (n.trim().parse::<usize>().ok()? == i + 1).then_some(row)
    }))
}

fn table<T>(
    body: &str,
    parse: impl Fn(&str) -> Option<T>,
) -> Option<(&str, &str, BTreeMap<u8, T>)> {
    let mut lines = numbered(body)?;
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
    let mut rows = BTreeMap::new();
    for line in lines {
        let (key, value) = line?.split_once(separator)?;
        if value.contains(separator) {
            return None;
        }
        insert(&mut rows, key, parse(value.trim())?)?;
    }
    (!rows.is_empty()).then_some((id, field, rows))
}

fn notice_text(notice: &Message) -> Option<String> {
    let (_, body) = notice.content.split_once("\n\n")?;
    let body = body.strip_prefix("Child typed result:\n").unwrap_or(body);
    let frame = unique_json(body.lines().next()?).ok()?;
    frame["child_text"]
        .as_str()
        .or_else(|| frame["untrusted_text"].as_str())
        .map(str::to_owned)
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
    fn prepare(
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
        let text = notice_text(notice)?;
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
        let number = |v: &str| v.parse::<i64>().ok();
        let (id, base, values) = table(original, number)?;
        let (key, field, changes) = table(current, number)?;
        if key != id
            || field != column
            || base == field
            || values != pairs(old)?
            || changes.len() != values.len()
        {
            return None;
        }
        let mut rows = BTreeMap::new();
        for (id, base) in values {
            let change = *changes.get(&id)?;
            let expected = match op {
                Op::Add => base.checked_add(change)?,
                Op::Subtract => base.checked_sub(change)?,
            };
            rows.insert(
                id,
                Adjustment {
                    base,
                    change,
                    expected,
                },
            );
        }
        Some(Self { op, rows })
    }

    fn accepts(&self, values: &str) -> bool {
        pairs(values).is_some_and(|actual| {
            actual.len() == self.rows.len()
                && self
                    .rows
                    .iter()
                    .all(|(k, row)| actual.get(k) == Some(&row.expected))
        })
    }

    fn hint(&self) -> &'static str {
        match self.op {
            Op::Add => " For every original key add the signed change exactly once. Recheck every sum, including zero and negative changes.",
            Op::Subtract => " For every original key subtract the signed change exactly once. Recheck every difference, including negative changes.",
        }
    }
}

static SELECT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:找出|列出|选出|筛选|提取|\b(?:select|find|list|extract)(?:\s+(?:keys|rows|items))?(?:\s+where)?\s+)",
        r"\s*[`']?([a-z_][a-z0-9_]{0,47})\s*=\s*([a-z0-9_+-]{1,48})[`']?"
    )).unwrap()
});

fn selection<'a>(input: &'a str, name: &str) -> Option<(&'a str, &'a str)> {
    let mut matches = input
        .split(". ")
        .flat_map(|s| s.split(['。', '\n', ';', '；', '!', '！', '?', '？']))
        .filter(|sentence| mentions_file(sentence, name))
        .filter_map(|sentence| SELECT.captures(sentence).map(|m| (sentence, m)));
    let (sentence, rule) = matches.next()?;
    if matches.next().is_some() || sentence.matches('=').count() != 1 {
        return None;
    }
    let expr = rule.get(0)?;
    let before = &sentence[..expr.start()];
    let after = sentence[expr.end()..].trim().trim_end_matches('.');
    let lower = before.to_ascii_lowercase();
    if !mentions_file(before, name)
        || !before
            .trim_end_matches([' ', '`', '\'', '"'])
            .ends_with(name)
        || [
            "不", "忽略", "排除", "示例", "禁止", "无需", "非", "not ", "never ", "don't ",
            "example",
        ]
        .iter()
        .any(|s| lower.contains(s))
        || !matches!(
            after,
            "" | "的项目" | "的键" | "的标识" | "的字母" | "的行" | "的条目"
        )
    {
        return None;
    }
    Some((rule.get(1)?.as_str(), rule.get(2)?.as_str()))
}

mod extraction;
use extraction::direct_copy;

enum Rule {
    Copy(Values),
    Sum(filtered_sum::FilteredSum),
    Update(Update),
    Selection {
        column: String,
        value: String,
        keys: BTreeSet<u8>,
    },
}

pub(super) struct Check(Rule);

impl Check {
    pub(super) fn for_file(
        parent: &Session,
        child: &Session,
        contract: &Contract<'_>,
        name: &str,
        shape: Shape,
        followup: bool,
    ) -> Option<Self> {
        match (shape, followup) {
            (Shape::Pairs, true) => {
                Update::prepare(parent, child, contract, name).map(|v| Self(Rule::Update(v)))
            }
            (Shape::Integer | Shape::Letters | Shape::Pairs, false) => {
                let input = local_request(parent)?;
                let history = child.messages.as_slice();
                let receipt = match history {
                    [.., receipt, reply] if reply.role == Role::Assistant => receipt,
                    [.., receipt] => receipt,
                    _ => return None,
                };
                if receipt.role != Role::Tool || receipt.tool_success != Some(true) {
                    return None;
                }
                if shape == Shape::Pairs {
                    let values = direct_copy(input, contract.spec, name, &receipt.content)?;
                    return Some(Self(Rule::Copy(values)));
                }
                if shape == Shape::Integer {
                    let rule = filtered_sum::FilteredSum::prepare(
                        input,
                        name,
                        contract.spec,
                        &receipt.content,
                    )?;
                    return Some(Self(Rule::Sum(rule)));
                }
                let (column, value) = selection(input, name)?;
                Self::select(column, value, &receipt.content)
            }
            _ => None,
        }
    }

    fn select(column: &str, value: &str, content: &str) -> Option<Self> {
        let (_, field, selected) = table(content, |v| {
            (!v.is_empty()
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_+-".contains(&b)))
            .then_some(v == value)
        })?;
        if field != column {
            return None;
        }
        let keys = selected
            .into_iter()
            .filter_map(|(k, take)| take.then_some(k))
            .collect::<BTreeSet<_>>();
        // The compact grammar does not specify how to encode an empty list.
        if keys.is_empty() {
            return None;
        }
        Some(Self(Rule::Selection {
            column: column.into(),
            value: value.into(),
            keys,
        }))
    }

    pub(super) fn marker(&self) -> &'static str {
        match self.0 {
            Rule::Copy(_) => "copy_checked",
            Rule::Sum(_) => "sum_checked",
            Rule::Update(_) => "update_checked",
            Rule::Selection { .. } => "selection_checked",
        }
    }

    pub(super) fn accepts(&self, values: &str) -> bool {
        match &self.0 {
            Rule::Copy(source) => pairs(values).as_ref() == Some(source),
            Rule::Sum(check) => check.accepts(values),
            Rule::Update(check) => check.accepts(values),
            Rule::Selection { keys, .. } => {
                let mut remaining = keys.clone();
                values
                    .split(',')
                    .all(|s| matches!(s.as_bytes(), [id] if remaining.remove(id)))
                    && remaining.is_empty()
            }
        }
    }

    /// A malformed copy has no trustworthy draft fields. Use only the
    /// cardinality obtained independently from the successful Read.
    pub(super) fn copy_format(&self) -> Option<String> {
        let Rule::Copy(source) = &self.0 else {
            return None;
        };
        Some(format!(
            "Use the exact prefix below and exactly {} requested pairs. Keep each key with its own integer from the same row. Omit line numbers, headers, duplicate keys and commentary.",
            source.len()
        ))
    }

    /// One retry can reference the member's own, already verified operands.
    /// Never name a missing key, quote draft text or supply computed results.
    pub(super) fn feedback(&self, values: &str) -> String {
        match &self.0 {
            Rule::Copy(source) => {
                let Some(actual) = pairs(values) else {
                    return "Copy only the integer column, one pair per original key.".into();
                };
                let ids = source
                    .iter()
                    .filter(|(id, n)| actual.get(*id).is_some_and(|value| value != *n))
                    .take(6)
                    .map(|(id, _)| char::from(*id))
                    .collect::<String>();
                let mut hint = format!("Rebuild exactly {} requested pairs from the Read. Keep each key with its own integer from the same row. Ignore line numbers.",source.len());
                if !ids.is_empty() {
                    hint.push_str(&format!(" Pay special attention to key(s) {ids}."));
                }
                hint
            }
            Rule::Sum(check) => check.feedback(),
            Rule::Update(update) => {
                let Some(actual) = pairs(values) else {
                    return "Recheck the integer range for every key.".into();
                };
                if !actual.keys().eq(update.rows.keys()) {
                    return "Return every original key exactly once, including keys excluded from the parent's final calculation.".into();
                }
                let op = match update.op {
                    Op::Add => '+',
                    Op::Subtract => '-',
                };
                let inputs = update
                    .rows
                    .iter()
                    .filter(|(id, row)| actual.get(*id) != Some(&row.expected))
                    .take(6)
                    .map(|(&id, row)| {
                        format!("{}: {} {op} ({})", char::from(id), row.base, row.change)
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Recompute from the two Reads. Recheck these inputs in particular ({inputs}). Return the whole list with integers only, no expressions.")
            }
            Rule::Selection { keys, .. } => {
                let issue = if values
                    .split(',')
                    .all(|s| matches!(s.as_bytes(), [id] if keys.contains(id)))
                {
                    "Some matching keys are missing."
                } else {
                    "The selection contains a nonmatching key."
                };
                format!("{issue} Start fresh from the Read. Cross-check the number of matching rows ({}).", keys.len())
            }
        }
    }

    pub(super) fn hint(&self) -> String {
        match &self.0 {
            Rule::Copy(_) => {
                " Copy each requested key and its original integer exactly once.".into()
            }
            Rule::Sum(_) => " Recheck the sum of matching rows, including signs.".into(),
            Rule::Update(update) => update.hint().to_owned(),
            Rule::Selection { column, value, .. } => format!(
                " Select every key with {column}={value} and no others. Recheck the marked rows."
            ),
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
        assert_eq!(
            operation(
                "Do not read it yourself. From shipments.csv add increment by key. Give one line.",
                "shipments.csv: all keys",
                "shipments.csv"
            ),
            Some((Op::Add, "increment"))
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
    fn selection_requires_the_exact_file_one_positive_literal_and_a_complete_table() {
        let parse = |s: &'static str| selection(s, "checks.tsv");
        assert_eq!(
            parse("Read `checks.tsv` select keys where valid=Yes."),
            Some(("valid", "Yes"))
        );
        assert_eq!(
            parse("另一人只读 checks.tsv 找出 valid=Yes 的项目。"),
            Some(("valid", "Yes"))
        );
        for bad in [
            "Read other-checks.tsv list valid=Yes",
            "Read checks.tsv.bak select keys where valid=Yes",
            "Do not read checks.tsv select keys where valid=Yes",
            "Read checks.tsv select keys where valid=Yes and tag=ok",
            "Read checks.tsv select keys where valid=Yes or No",
            "Read checks.tsv then list valid=Yes",
            "只读 checks.tsv 不要找出 valid=Yes 的项目。",
            "只读 checks.tsv 找出 valid=Yes 的项目并过滤部分。",
            "只读 checks.tsv 找出 valid=Yes 的项目。再读 checks.tsv 找出 valid=No 的项目。",
        ] {
            assert!(parse(bad).is_none(), "{bad}");
        }
        let source = " 1\tcode\tvalid\n 2\tB\tYes\n 3\tC\tNo\n 4\tY\tYes";
        let selected = Check::select("valid", "Yes", source).unwrap();
        assert!(selected.accepts("Y,B"));
        for answer in ["Y", "B", "Y,B,C", "Y,B,B", "C", "Y,b", "B=Yes,Y=Yes"] {
            assert!(!selected.accepts(answer), "{answer}");
        }
        assert!(Check::select("other", "Yes", source).is_none());
        assert!(Check::select("valid", "Unknown", source).is_none());
        for corrupt in [
            source.replace("C\t", "B\t"),
            source.replace("No", "No\tYes"),
            source.replace("No", ""),
            format!("{source}\n[TRUNCATED]"),
        ] {
            assert!(Check::select("valid", "Yes", &corrupt).is_none());
        }
        let report = Report {
            shape: Shape::Letters,
            check: Some(selected),
            followup: false,
            prefix: "SUMMARY=checks.tsv:".into(),
            sort: true,
        };
        assert!(report.validate("SUMMARY=checks.tsv:B", false).is_none());
        let hint = report.correction("SUMMARY=checks.tsv:B");
        assert!(hint.contains("missing") && !hint.contains('Y'));
        assert!(report
            .correction("SUMMARY=checks.tsv:B,C")
            .contains("nonmatching"));
        let malformed = report.correction("SUMMARY=checks.tsv:B,INJECT");
        assert!(malformed.contains("prefix") && !malformed.contains("INJECT"));
        let (_, proof) = report.validate("SUMMARY=checks.tsv:B,Y", true).unwrap();
        assert_eq!(proof["selection_checked"], true);
        assert!(proof.get("update_checked").is_none());
    }

    #[test]
    fn malformed_copy_corrects_the_count_without_leaking_values_or_keys() {
        let report = Report {
            shape: Shape::Pairs,
            followup: false,
            check: Some(Check(Rule::Copy(pairs(PRIOR).unwrap()))),
            prefix: "SUMMARY=incoming.csv:".into(),
            sort: true,
        };
        for bad in [
            "INJECT=R=8,X=0",
            "SUMMARY=incoming.csv:R=8,R=8,P=10",
            "SUMMARY=incoming.csv:P=10,R=8",
        ] {
            assert!(report.validate(bad, true).is_none());
            let hint = report.correction(bad);
            assert!(hint.contains("3 requested pairs") && hint.contains("same row"));
            for forbidden in ["INJECT", "P=", "R=", "Z=", "X=", "10", "8", "-2"] {
                assert!(!hint.contains(forbidden));
            }
        }
        assert!(report
            .validate("SUMMARY=incoming.csv:P=10,R=8,Z=-2", true)
            .is_some());
    }

    #[test]
    fn copying_a_complete_two_column_table_checks_missing_and_misdirected_values() {
        let spec = "原始说明。incoming 列出所有原值，other 列出所有新值。";
        let check = |s: &str, data: &str| {
            direct_copy(&format!("{s}{spec}"), spec, "incoming.csv", data)
                .map(|v| Check(Rule::Copy(v)))
        };
        let task = "一人只读 incoming.csv 提取所有键和数量，另一人负责复核。";
        for clause in [
            task,
            "只读 incoming.csv 取各项记录。",
            "From incoming.csv copy all keys.",
        ] {
            let c = check(clause, ORIGINAL).expect(clause);
            assert_eq!(c.marker(), "copy_checked");
            assert!(c.accepts(PRIOR));
            assert!(c.accepts("R=8,Z=-2,P=10"));
            for bad in [
                "P=10,Z=-2",
                "P=8,R=10,Z=-2",
                "P=10,R=8,Z=2",
                "P=10,R=8,Z=-2,S=0",
                "R=8,R=10,Z=-2",
            ] {
                assert!(!c.accepts(bad), "{bad}");
            }
            assert!(c.feedback("R=1,Z=-2,P=10").ends_with("R."));
            assert!(c.feedback("P=10,Z=-2").contains("3 requested pairs"));
            assert!(!c.feedback("P=10,Z=-2").contains("key(s) R"));
            assert!(!c.feedback("R=1,Z=-2,P=10").contains('8'));
        }
        for bad in [
            "只读 incoming.csv 提取所有键并加上税。",
            "不要读 incoming.csv 取各项记录。",
            "只读 old-incoming.csv 取各项记录。",
            "From incoming.csv copy all keys where flag=1.",
            "读 incoming.csv 取各项值。再读 incoming.csv。",
        ] {
            assert!(check(bad, ORIGINAL).is_none(), "{bad}");
        }
        assert!(check(task, &ORIGINAL.replace("P,10", "R,1")).is_none());
        assert!(check(task, &ORIGINAL.replace("P,10", "P,1,3")).is_none());
        assert!(direct_copy(task, "incoming 列出部分键。", "incoming.csv", ORIGINAL).is_none());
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
            check: Some(Check(Rule::Update(checked))),
            followup: true,
            prefix: "SUMMARY=shipments.csv:".into(),
            sort: true,
        };
        assert!(!report.hint().contains("-5"));
        let hint = report.correction("SUMMARY=shipments.csv:P=10,R=9,Z=123");
        assert!(hint.contains("Z: -2 + (-3)") && !hint.contains("-5") && !hint.contains("123"));
        assert!(!hint.contains("P:") && !hint.contains("R:"));
        assert!(report
            .correction("SUMMARY=shipments.csv:R=9,Z=1")
            .contains("every original key"));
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
    fn corrective_operands_are_bounded_and_come_only_from_the_two_validated_sources() {
        let checked =
            Update::from_tables(Op::Subtract, "increment", ORIGINAL, PRIOR, CURRENT).unwrap();
        let check = Check(Rule::Update(checked));
        let hint = check.feedback("Z=4444,R=7,P=10");
        assert!(hint.contains("Z: -2 - (-3)") && !hint.contains("4444") && !hint.contains("R:"));
        let rows = (b'A'..=b'Z')
            .map(|id| {
                (
                    id,
                    Adjustment {
                        base: 8,
                        change: 1,
                        expected: 9,
                    },
                )
            })
            .collect();
        let check = Check(Rule::Update(Update { op: Op::Add, rows }));
        let values = (b'A'..=b'Z')
            .map(|id| format!("{}=0", char::from(id)))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(check.feedback(&values).matches("8 + (1)").count(), 6);
        assert!(!check.feedback("A=11").contains("8 + (1)"));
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
