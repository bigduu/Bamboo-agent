//! Direct copies of a numeric column, optionally filtered by one exact
//! equality in a third column. Both the instruction and per-file format
//! must describe the extraction. No transformations or inferred joins.
use super::{
    all_keys, insert, mentions_file, numbered, specification, table, LazyLock, Regex, Values,
};
use std::collections::BTreeMap;

fn noun(s: &str) -> bool {
    !s.is_empty()
        && s.chars().count() <= 20
        && s.chars().all(|c| c.is_alphanumeric() || c == '_')
        && !s.contains([
            '按', '算', '转', '加', '减', '乘', '除', '筛', '并', '再', '后', '率', '倍', '改',
            '舍', '或',
        ])
        && !["调整", "忽略", "汇总", "示例", "取整", "转换"]
            .iter()
            .any(|v| s.contains(v))
}

static FILTER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:提取|选出|照录)\s*([a-zA-Z_][a-zA-Z0-9_]{0,47})\s*=\s*([a-zA-Z0-9_+-]{1,48})\s*的(.+)$").unwrap()
});

pub(super) fn direct_copy(input: &str, spec: &str, name: &str, body: &str) -> Option<Values> {
    let task = input.strip_suffix(spec)?;
    let mut declarations = task
        .split(". ")
        .flat_map(|s| s.split(['。', ',', '，', '\n', ';', '；', '!', '！', '?', '？']))
        .filter(|s| mentions_file(s, name));
    let clause = declarations.next()?.trim();
    if declarations.next().is_some() {
        return None;
    }
    let (before, after) = clause.split_once(name)?;
    let before = before.to_ascii_lowercase();
    let after = after.trim().trim_end_matches('.');
    let format = specification(spec, name)?;
    if [
        "不", "示例", "禁止", "无需", "忽略", "只取", "not ", "never ", "don't ", "example",
    ]
    .iter()
    .any(|s| before.contains(s))
    {
        return None;
    }
    if all_keys(spec, name) {
        let raw = ["取各项", "提取所有", "提取全部", "照录所有", "照录全部"]
            .iter()
            .any(|prefix| after.strip_prefix(prefix).is_some_and(noun));
        let english = matches!(
            after.to_ascii_lowercase().as_str(),
            "copy all keys" | "extract all keys"
        );
        let whole = noun(format) || matches!(format, "all keys" | "list all keys" | "every key");
        if !whole || (!raw && !english) {
            return None;
        }
        let (_, _, values) = table(body, |s| s.parse::<i64>().ok())?;
        return Some(values);
    }
    let matched = FILTER.captures(after)?;
    let subject = matched.get(3)?.as_str().trim();
    if !noun(subject)
        || !["只列出入选", "列出入选", "列出匹配的"]
            .iter()
            .any(|p| format.strip_prefix(p) == Some(subject))
    {
        return None;
    }
    selected(body, matched.get(1)?.as_str(), matched.get(2)?.as_str())
}

fn selected(body: &str, column: &str, literal: &str) -> Option<Values> {
    let mut rows = numbered(body)?;
    let header = rows.next()??;
    let sep = if header.contains(',') { ',' } else { '\t' };
    let mut fields = header.split(sep);
    let (id, a, b) = (fields.next()?, fields.next()?, fields.next()?);
    if fields.next().is_some()
        || a == b
        || id == a
        || id == b
        || ![a, b].contains(&column)
        || ![id, a, b]
            .iter()
            .all(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'))
    {
        return None;
    }
    let mut data = BTreeMap::new();
    for row in rows {
        let mut fields = row?.split(sep);
        let (key, x, y) = (fields.next()?, fields.next()?, fields.next()?);
        let (flag, number) = if a == column { (x, y) } else { (y, x) };
        if fields.next().is_some()
            || flag.is_empty()
            || !flag
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_+-".contains(&c))
        {
            return None;
        }
        insert(
            &mut data,
            key,
            (flag == literal, number.parse::<i64>().ok()?),
        )?;
    }
    let result = data
        .into_iter()
        .filter_map(|(k, (take, n))| take.then_some((k, n)))
        .collect::<Values>();
    (!result.is_empty()).then_some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    const SPEC: &str = "part 只列出入选标识和余额，code 列出全部记录。";
    const BODY: &str = " 1\tname,active,amount\n 2\tQ,Yes,12\n 3\tA,No,30\n 4\tB,Yes,-2";
    #[test]
    fn one_exact_condition_keeps_key_and_integer_attached() {
        let parse = |what: &str, body: &str| {
            direct_copy(
                &format!("只读 part.csv {what}。{SPEC}"),
                SPEC,
                "part.csv",
                body,
            )
        };
        let request = "提取 active=Yes 的标识和余额";
        let expected = Some(Values::from([(b'B', -2), (b'Q', 12)]));
        assert_eq!(parse(request, BODY), expected);
        assert_eq!(
            parse(
                request,
                " 1\tkey\tnum\tactive\n 2\tQ\t12\tYes\n 3\tB\t-2\tYes"
            ),
            expected
        );
        for bad in [
            "提取 active=Yes 的标识和余额并翻倍",
            "提取 active=Yes 的标识",
            "选出 active=Yes 或 No 的标识和余额",
            "提取 other=Yes 的标识和余额",
            "提取所有标识和余额",
        ] {
            assert!(parse(bad, BODY).is_none());
        }
        for bad in [
            BODY.replace("Q,Yes", "A,Yes"),
            BODY.replace(",No,30", ",No,1,2"),
            BODY.replace("Yes", "yes"),
            BODY.replace("amount", "active"),
            BODY.replace("12", "0.5"),
        ] {
            assert!(parse(request, &bad).is_none());
        }
    }
}
