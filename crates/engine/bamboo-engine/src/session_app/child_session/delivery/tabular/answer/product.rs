//! Cross-check two exact, named column copies only when the request explicitly
//! defines a per-key product and names each requested reduction. No position
//! based matching, inferred rates or file access.
use super::super::{mentions_file, SELECT};
use super::{declared, pairs, specification, Answer, BTreeSet, Fields, LazyLock, Regex};

pub(super) struct Plan {
    pub(super) fields: Vec<Field>,
    // Values come only from the two verified reports. Never save a draft,
    // file text or computed result in the correction.
    factors: Vec<(u8, i64, i64)>,
}

pub(super) struct Field {
    pub(super) expected: i64,
    operation: &'static str,
}

// The key, two factors and result are variables. Require both extraction
// instructions and both per-file contracts to agree on those variables.
struct Formula<'a> {
    key: &'a str,
    amount: &'a str,
    result: &'a str,
    ignored: Option<&'a str>,
}

fn columns<'a>(spec: &'a str, file: &str, starts: &[&str]) -> Option<(&'a str, &'a str)> {
    let description = specification(spec, file)?;
    let names = starts
        .iter()
        .find_map(|prefix| description.strip_prefix(prefix))?;
    let (key, value) = names.split_once('和')?;
    if value.contains('和') || !name(key) || !name(value) {
        return None;
    }
    Some((key, value))
}

fn name(value: &str) -> bool {
    static NAME: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^[\p{Han}A-Za-z_]{1,16}$").unwrap());
    NAME.is_match(value) && !value.contains(['或', '除', '乘', '按', '再', '不', '后', '前'])
}

fn instruction<'a>(task: &'a str, file: &str) -> Option<&'a str> {
    let mut matches = task
        .split(['。', '，', ',', '；', ';', '\n'])
        .filter(|part| mentions_file(part, file));
    let (_, clause) = matches.next()?.split_once(file)?;
    matches.next().is_none().then_some(clause.trim())
}

impl<'a> Formula<'a> {
    fn parse(task: &'a str, spec: &'a str, selected: &str, all: &str) -> Option<Self> {
        let (key, amount) = columns(spec, selected, &["只列出入选", "列出入选"])?;
        let (by, unit) = columns(spec, all, &["列出所有", "列出全部"])?;
        if by != key {
            return None;
        }
        let filter = instruction(task, selected)?;
        let chosen = SELECT.captures(filter)?;
        let predicate = chosen.get(0)?;
        let every = instruction(task, all)?;
        if predicate.start() != 0
            || filter[predicate.end()..].trim() != format!("的{key}和{amount}")
            || !["提取所有", "提取全部", "照录所有", "照录全部"]
                .iter()
                .any(|s| {
                    every.strip_prefix(s).is_some_and(|tail| {
                        tail == format!("{key}的{unit}") || tail == format!("{key}和{unit}")
                    })
                })
        {
            return None;
        }

        let mut clauses = task
            .split(['。', '；', ';', '\n'])
            .map(str::trim)
            .filter(|s| s.contains("匹配") || s.contains('乘') || s.contains('×'));
        let clause = clauses.next()?;
        if clauses.next().is_some() {
            return None;
        }
        let mut parts = clause.split(['，', ',']).map(str::trim);
        let formula = parts.next()?;
        let formula = ["请你", "你", "请", ""]
            .into_iter()
            .find_map(|s| formula.strip_prefix(s))?;
        let right = formula.strip_prefix(&format!("按{key}匹配并计算入选{key}"))?;
        let (result, expr) = right
            .split_once('（')
            .and_then(|(k, e)| Some((k, e.strip_suffix('）')?)))
            .or_else(|| {
                right
                    .split_once('(')
                    .and_then(|(k, e)| Some((k, e.strip_suffix(')')?)))
            })?;
        if !name(result)
            || [key, amount, unit, result]
                .into_iter()
                .collect::<BTreeSet<_>>()
                .len()
                != 4
            || !["乘以", "×"]
                .iter()
                .any(|op| expr == format!("{amount}{op}{unit}"))
        {
            return None;
        }
        let ignored = if let Some(exclusion) = parts.next() {
            let ignored = exclusion.strip_prefix("忽略")?.trim();
            if ignored.is_empty()
                || !ignored
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || ignored == &chosen[2]
                || parts.next().is_some()
            {
                return None;
            }
            Some(ignored)
        } else {
            None
        };

        // Do not apply a multiplication example or guess at a later adjustment.
        let order = super::ORDER.find(task)?;
        static MODIFIER: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                r"示例|例如|仅供参考|折扣|打折|税|翻倍|[再另][加减]|加上|减去|调整|换算|取整|舍入|",
                r"额外|除以|扣除|改为|无需计算|不要计算|不计算|取消|撤销|例外|[+*/%÷]|[0-9]成"
            ))
            .unwrap()
        });
        if MODIFIER.is_match(task) || MODIFIER.is_match(spec) {
            return None;
        }
        let mut extra = [&task[..order.start()], &task[order.end()..]]
            .into_iter()
            .flat_map(|s| s.split(['。', '；', ';', '\n']))
            .map(str::trim)
            .filter(|s| *s != clause)
            .flat_map(|s| s.split(['，', ',']))
            .filter(|s| !mentions_file(s, selected) && !mentions_file(s, all));
        if extra.any(|s| [key, amount, unit, result].iter().any(|w| s.contains(w))) {
            return None;
        }
        Some(Self {
            key,
            amount,
            result,
            ignored,
        })
    }

    fn reduce(&self, label: &str, amounts: &[i64], products: &[i64]) -> Option<Field> {
        let total = |values: &[i64]| values.iter().copied().try_fold(0i64, i64::checked_add);
        let sum_for = |noun| {
            ["之和", "总和", "合计"]
                .iter()
                .any(|suffix| label == format!("入选{noun}{suffix}"))
        };
        let (expected, operation) = if sum_for(self.amount) {
            (total(amounts)?, "sum of the selected first factors")
        } else if sum_for(self.result) {
            (total(products)?, "sum of the matched products")
        } else if label == format!("单个入选{}的最大{}", self.key, self.result) {
            (*products.iter().max()?, "maximum individual product")
        } else if label == format!("单个入选{}的最小{}", self.key, self.result) {
            (*products.iter().min()?, "minimum individual product")
        } else {
            return None;
        };
        Some(Field {
            expected,
            operation,
        })
    }
}

pub(super) fn prepare(task: &str, spec: &str, reports: [(&str, &str); 2]) -> Option<Answer> {
    let order = declared(task)?;
    let [x, y] = reports;
    let (formula, selected, all) = [(x, y), (y, x)]
        .into_iter()
        .find_map(|(a, b)| Some((Formula::parse(task, spec, a.0, b.0)?, a.1, b.1)))?;
    let selected = pairs(selected)?;
    let all = pairs(all)?;
    let mut amounts = Vec::new();
    let mut products = Vec::new();
    let mut factors = Vec::new();
    let small = (2..=10).contains(&selected.len());
    for (key, value) in selected {
        if formula.ignored.is_some_and(|s| s.as_bytes() == [key]) {
            return None;
        }
        amounts.push(value);
        let unit = *all.get(&key)?;
        products.push(value.checked_mul(unit)?);
        if small {
            factors.push((key, value, unit));
        }
    }
    let mut fields = Vec::new();
    let mut seen = BTreeSet::new();
    for column in order.columns {
        let field = formula.reduce(column, &amounts, &products)?;
        if !seen.insert(field.operation) {
            return None;
        }
        fields.push(field);
    }
    Some(Answer {
        label: order.label.to_owned(),
        fields: Fields::Products(Plan { fields, factors }),
    })
}

impl Plan {
    pub(super) fn hint(&self, errors: Vec<usize>) -> String {
        let mut hint = String::from("Recompute from the selected rows.");
        for i in errors {
            hint.push_str(&format!(
                " Field {} is the {}.",
                i + 1,
                self.fields[i].operation
            ));
        }
        if !self.factors.is_empty() {
            let pairs = self
                .factors
                .iter()
                .map(|&(key, a, b)| format!("{}=({a},{b})", char::from(key)))
                .collect::<Vec<_>>()
                .join(" ");
            if pairs.len() <= 256 {
                hint.push_str(" Matched keys (first factor, second factor): ");
                hint.push_str(&pairs);
            }
        }
        hint
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::{Delivery, Frame};
    use super::*;

    const TASK: &str = concat!(
        "一人只读 active.tsv 提取 ok=yes 的工位和工时，另一人只读 units.tsv 提取所有工位的负载。",
        "请按工位匹配并计算入选工位能耗（工时乘以负载），忽略 no。",
        "最终只输出一行 USE=四个整数，用英文逗号分隔，顺序为单个入选工位的最大能耗,入选工时之和,单个入选工位的最小能耗,入选能耗合计。"
    );
    const SPEC: &str = "active 只列出入选工位和工时，units 列出全部工位和负载。";
    const X: (&str, &str) = ("active.tsv", "Z=5,B=-2,Q=4");
    const Y: (&str, &str) = ("units.tsv", "X=100,Q=4,B=3,Z=2");

    #[test]
    fn honors_column_order_and_matches_only_selected_keys_even_in_reverse_delivery_order() {
        for reports in [[X, Y], [Y, X]] {
            let answer = prepare(TASK, SPEC, reports).unwrap();
            assert!(answer.accepts("USE=16,7,-6,20"));
            assert_eq!(answer.value_check(), Some("matched_products_checked"));
            for bad in [
                "USE=7,16,-6,20",
                "USE=16,7,-6,21",
                "USE=100,7,-6,20",
                "USE=16,7,-6,20,1",
                "USE=16,7,-6,20.0",
            ] {
                assert!(!answer.accepts(bad));
            }
        }
    }

    impl Delivery {
        pub(crate) fn example_product() -> Self {
            Delivery {
                answer: prepare(TASK, SPEC, [X, Y]),
                replayed: false,
                frames: ["655123", "431129"]
                    .into_iter()
                    .enumerate()
                    .map(|(i, token)| Frame {
                        id: i.to_string(),
                        actor: i.to_string(),
                        source: i.to_string(),
                        token: token.to_owned(),
                    })
                    .collect(),
            }
        }
    }

    #[test]
    fn correction_requires_both_receipts_and_does_not_supply_the_answer() {
        let mut d = Delivery::example_product();
        assert!(d.recheck("ACK 655123\nUSE=16,7,-6,9999").is_none());
        let draft = "ACK 431129 655123\nUSE=16,7,-6,9999";
        assert!(d.validate(draft).is_none());
        let retry = d.recheck(draft).unwrap();
        assert!(d.structured_answer());
        assert!(d.late_correction(&retry, draft).is_none());
        let second = "ACK 431129 655123\nUSE=16,8,-6,20";
        let final_try = d.late_correction(&retry, second).unwrap();
        assert!(final_try.final_pass());
        assert!(d.correction(&final_try).unwrap().contains("Field 2"));
        assert!(d.late_correction(&final_try, draft).is_none());
        let hint = d.correction(&retry).unwrap();
        assert!(
            hint.contains("Field 4")
                && !hint.contains("Field 1")
                && !hint.contains("9999")
                && !hint.contains("20")
        );
        for replayed in [false, true] {
            d.replayed = replayed;
            let hint = d.correction(&retry).unwrap();
            assert!(hint.contains("exactly two plain lines"));
            assert!(hint.contains("repeat ACK followed by all 2 distinct"));
            assert!(hint.contains("USE= followed by exactly 4"));
            for forbidden in [
                "ACK complete",
                "output only ACK",
                "655123",
                "431129",
                "9999",
            ] {
                assert!(!hint.contains(forbidden));
            }
            for invalid in [
                "ACK 431129 655123",
                "USE=16,7,-6,20",
                "ACK 431129 431129\nUSE=16,7,-6,20",
                "ACK 431129 655123\nUSE=16,7,-6,20\nok",
            ] {
                assert!(d.validate(invalid).is_none());
            }
        }
        let proof = d.validate("ACK 431129 655123\nUSE=16,7,-6,20").unwrap().1;
        assert_eq!(proof["integer_layout_checked"], true);
        assert_eq!(proof["matched_products_checked"], true);
        assert!(proof.get("totals_checked").is_none());
        d.frames[1].source = "replaced".into();
        assert!(d.correction(&retry).is_none());
    }

    #[test]
    fn extra_rules_ambiguous_names_and_unavailable_keys_do_not_assert_numeric_proof() {
        for t in [
            TASK.replace("请按", "不要按"),
            TASK.replace("请按", "例如，请按"),
            TASK.replace("请按", "按货号匹配。请按"),
            TASK.replace("工时乘以负载", "工时乘以单价"),
            TASK.replace("工位的负载", "工位的费率"),
            TASK.replace("忽略 no", "忽略 yes"),
            TASK.replace("忽略 no", "忽略 B"),
            TASK.replace("忽略 no", "忽略 no，另加一成"),
            TASK.replace("最终", "能耗翻倍。最终"),
            TASK.replace("入选能耗合计", "入选工时合计"),
            TASK.replace("入选工时之和", "入选工时中位数"),
            TASK.replace("工位和工时", "场所和工时"),
            TASK.replace("工时乘以负载", "工时除以负载"),
        ] {
            assert!(prepare(&t, SPEC, [X, Y]).is_none(), "{t}");
            assert!(Answer::layout(&t).is_some());
        }
        for spec in [
            SPEC.replace("工位和负载", "编号和负载"),
            SPEC.replace("列出全部", "列出入选"),
            format!("{SPEC}{SPEC}"),
        ] {
            assert!(prepare(TASK, &spec, [X, Y]).is_none());
        }
        for bad in [
            "B=3,Z=2",
            "Q=4,Q=5,B=3,Z=2",
            "Q=4,B=1.5,Z=2",
            "Q=4,B=3,Z=2,T=1bad",
            "",
        ] {
            assert!(prepare(TASK, SPEC, [X, (Y.0, bad)]).is_none());
        }
    }

    #[test]
    fn only_small_verified_factor_lists_appear_on_rejection() {
        for reports in [[X, Y], [Y, X]] {
            let answer = prepare(TASK, SPEC, reports).unwrap();
            let hint = answer.correction("USE=16,7,-6,9999").unwrap();
            assert!(hint.contains("B=(-2,3) Q=(4,4) Z=(5,2)"));
            assert!(!hint.contains("X=") && !hint.contains("9999") && !hint.contains("20"));
            assert!(!answer.correction("wrong shape").unwrap().contains("B="));
            assert!(answer.correction("USE=16,7,-6,20").is_none());
        }
        for (n, a, b) in [(1, 2, 1), (11, 1, 1), (10, -100_000_000_000i64, -1_000_000)] {
            let rows = |amount: i64| {
                ('A'..='K')
                    .take(n)
                    .map(|k| format!("{k}={amount}"))
                    .collect::<Vec<_>>()
                    .join(",")
            };
            let answer = prepare(TASK, SPEC, [(X.0, &rows(a)), (Y.0, &rows(b))]).unwrap();
            let hint = answer.correction("USE=0,0,0,0").unwrap();
            assert!(!hint.contains("A="));
        }
    }

    #[test]
    fn overflow_in_any_term_or_reduction_abandons_numeric_validation() {
        for (x, y) in [
            ("A=9223372036854775807", "A=2"),
            ("A=-9223372036854775808", "A=-1"),
            ("A=9223372036854775807,B=1", "A=1,B=1"),
            ("A=1,B=1", "A=9223372036854775807,B=1"),
        ] {
            assert!(prepare(TASK, SPEC, [(X.0, x), (Y.0, y)]).is_none());
        }
    }
}
