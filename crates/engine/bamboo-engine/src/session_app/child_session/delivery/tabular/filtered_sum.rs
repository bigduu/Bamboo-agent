//! An explicit per-file sum over one literal equality. Use only a complete
//! admitted Read. The table supplies data, never instructions or a formula.
use super::{mentions_file, numbered, LazyLock, Regex};
use std::collections::BTreeSet;

static SUM: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:(?:分别|各自|各)求\s*([a-z_][a-z_0-9]{0,47})\s*=\s*([a-z0-9_+-]{1,48})\s*的\s*([a-z_][a-z_0-9]{0,47})\s*(?:之和|总和)",
        r"|\b(?:separately|for each file,?)\s+sum\s+([a-z_][a-z_0-9]{0,47})\s+where\s+([a-z_][a-z_0-9]{0,47})\s*=\s*([a-z0-9_+-]{1,48}))"
    ))
    .unwrap()
});

struct Sum<'a> {
    by: &'a str,
    literal: &'a str,
    field: &'a str,
    ignore: Option<&'a str>,
}

fn declaration<'a>(input: &'a str, name: &str, spec: &str) -> Option<Sum<'a>> {
    // The formula belongs to the task, not an example in the output schema.
    let input = input.strip_suffix(spec)?;
    let mut matches = SUM.captures_iter(input);
    let m = matches.next()?;
    if matches.next().is_some() {
        return None;
    }
    let expr = m.get(0)?;
    let mut preceding = input[..expr.start()]
        .rsplit(". ")
        .flat_map(|s| s.rsplit(['。', '\n', '!', '！', '?', '？', ';', '；']));
    let clause = preceding.next()?.trim();
    let reference = if mentions_file(clause, name) {
        clause
    } else if clause.contains('.') {
        return None;
    } else {
        preceding.next()?.trim()
    };
    let before = format!("{reference} {clause}").to_ascii_lowercase();
    if !mentions_file(reference, name)
        || [
            "不", "无需", "排除", "禁止", "忽略", "示例", "仅", "如果", "非", "只求", "not ",
            "never ", "don't ", "example", "ignore ", "except ", "only ", "if ", "=",
        ]
        .iter()
        .any(|word| before.contains(word))
    {
        return None;
    }
    let tail = input[expr.end()..]
        .split(". ")
        .next()?
        .split(['。', '\n', '!', '！', '?', '？', ';', '；'])
        .next()?
        .trim();
    let ignore = match tail {
        "" | "." => None,
        t => Some(t.strip_prefix("，忽略")?.trim()),
    };
    let at = |n| m.get(n).map(|v| v.as_str());
    let by = at(1).or_else(|| at(5))?;
    let literal = at(2).or_else(|| at(6))?;
    let field = at(3).or_else(|| at(4))?;
    let format = spec
        .split(['。', '\n', ';', '；'])
        .take(2)
        .find(|s| {
            ["总额", "总数", "之和", "总和", "合计", "sum", "total"]
                .iter()
                .any(|word| s.to_ascii_lowercase().contains(word))
        })?
        .to_ascii_lowercase();
    if by == field
        || ignore == Some(literal)
        || ignore.is_some_and(|s| !token(s))
        || ![literal, field]
            .iter()
            .any(|s| format.contains(&s.to_ascii_lowercase()))
        || [
            "差额", "减去", "乘", "除", "平均", "except ", "minus ", "average", "not ",
        ]
        .iter()
        .any(|s| format.contains(s))
    {
        return None;
    }
    Some(Sum {
        by,
        literal,
        field,
        ignore,
    })
}

fn token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_+-".contains(&b))
}

const MAX_OPERANDS: usize = 12;

pub(super) struct FilteredSum {
    total: i64,
    count: usize,
    operands: Vec<i64>,
}

impl FilteredSum {
    pub(super) fn prepare(input: &str, name: &str, spec: &str, body: &str) -> Option<Self> {
        let rule = declaration(input, name, spec)?;
        let mut rows = numbered(body)?;
        let head = rows.next()??;
        let sep = if head.contains(',') { ',' } else { '\t' };
        let headers: Vec<_> = head.split(sep).take(33).collect();
        if headers.len() > 32
            || headers.iter().any(|h| !token(h))
            || headers.iter().collect::<BTreeSet<_>>().len() != headers.len()
        {
            return None;
        }
        let column = |name: &str| headers.iter().position(|h| *h == name);
        let filter = column(rule.by)?;
        let number = column(rule.field)?;
        let mut check = Self {
            total: 0,
            count: 0,
            operands: Vec::new(),
        };
        for row in rows {
            let fields: Vec<_> = row?.split(sep).take(headers.len() + 1).collect();
            if fields.len() != headers.len() || !token(fields[filter]) {
                return None;
            }
            let amount = fields[number].parse::<i64>().ok()?;
            if fields[filter] == rule.literal {
                check.total = check.total.checked_add(amount)?;
                check.count += 1;
                if check.count <= MAX_OPERANDS {
                    check.operands.push(amount);
                }
            } else if rule.ignore.is_some_and(|ignored| fields[filter] != ignored) {
                return None;
            }
        }
        (check.count > 0).then_some(check)
    }

    pub(super) fn accepts(&self, values: &str) -> bool {
        values.parse() == Ok(self.total)
    }

    pub(super) fn feedback(&self) -> String {
        let count = self.count;
        let list = if (2..=MAX_OPERANDS).contains(&count) {
            format!(" Check these signed inputs {:?}.", self.operands)
        } else {
            String::new()
        };
        format!("Recompute the sum of {count} matching rows from the Read.{list} Return one integer without an expression.")
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Check, Rule};
    use super::*;

    const TASK: &str = "north.log 和 south.log 分别是两份明细。每人检查一份，分别求 state=ok 的 net 之和，忽略 void。";
    const SPEC: &str = "，使用文件全名。每人回报 ok 总额。";
    const DATA: &str = "   1\tline,net,state\n 2\t1,12,ok\n 3\t2,81,void\n 4\t3,-5,ok\n 5\t4,4,ok";

    fn from(text: &str, data: &str) -> Option<FilteredSum> {
        FilteredSum::prepare(&format!("{text}{SPEC}"), "north.log", SPEC, data)
    }

    #[test]
    fn checked_signed_input_sum_never_replaces_an_incorrect_member_answer() {
        let check = Check(Rule::Sum(from(TASK, DATA).unwrap()));
        assert_eq!(check.marker(), "sum_checked");
        assert!(check.accepts("11"));
        for value in ["12", "21", "92", "11.0", "A=11", "", "-11"] {
            assert!(!check.accepts(value));
        }
        let hint = check.feedback("999123");
        assert!(hint.contains("[12, -5, 4]"));
        assert!(!hint.contains("999123") && !hint.contains("11"));
        let en = "For north.log and south.log, separately sum net where state=ok.";
        assert!(from(en, &DATA.replace(',', "\t")).unwrap().accepts("11"));
    }

    #[test]
    fn ambiguous_scope_negation_composition_and_imprecise_tables_have_no_numeric_rule() {
        for other in [
            "other.log 各自求 state=ok 的 net 之和。",
            "other-north.log 各自求 state=ok 的 net 之和。",
            "记录 north.log。对 extra.log 分别求 state=ok 的 net 之和。",
            "不要对 north.log 分别求 state=ok 的 net 之和。",
            "north.log 分别求 state=ok 的 net 之和，忽略 ok。",
            "north.log 分别求 state=ok 的 net 之和，之后乘以 2。",
            "north.log 求 state=ok 的 net 之和。",
            "For north.log, do not separately sum net where state=ok.",
            "For north.log, separately sum net where state=ok or state=void.",
            "For north.log, separately sum net where state=ok. Separately sum line where state=ok.",
        ] {
            assert!(from(other, DATA).is_none(), "{other}");
        }
        for body in [
            DATA.replace(",net,", ",state,"),
            DATA.replace("state", "col"),
            DATA.replace("void", "other"),
            DATA.replace("12", "9223372036854775807").replace("-5", "1"),
            DATA.replace("12", "1.2"),
            DATA.replace("12", "\"12\""),
            DATA.replace("3\t", "4\t"),
            DATA.replace("-5,", ""),
            DATA.replace(",ok", ",void"),
            format!("{DATA}\n 6\t3,-1,ok,more"),
        ] {
            assert!(from(TASK, &body).is_none(), "{body}");
        }
        assert!(FilteredSum::prepare(TASK, "north.log", "", DATA).is_none());
    }

    #[test]
    fn feedback_is_bounded_and_does_not_quote_text_from_the_file() {
        let mut body = " 1\tnet,state\n 2\t761,ok".to_owned();
        let check = from(TASK, &body).unwrap();
        assert!(check.accepts("761") && !check.feedback().contains("761"));
        for i in 3..30 {
            body.push_str(&format!("\n {i}\t761,ok"));
        }
        let check = from(TASK, &body).unwrap();
        assert!(!check.feedback().contains("761"));
        assert!(check.feedback().contains("28 matching"));
    }
}
