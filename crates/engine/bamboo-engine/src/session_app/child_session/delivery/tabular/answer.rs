//! Check an explicitly ordered integer answer after full delivery.
//! Verified selections, updates and explicitly matched products can also
//! establish values. Unknown operations retain the layout check alone.
mod product;
use super::{
    local_request, notice_text, pairs, selection, specification, BTreeSet, Frame, LazyLock,
    Message, Regex, Session, Values,
};

static ORDER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?:最终|最后)(?:只|仅)?(?:回复|输出)一行\s*([A-Z][A-Z_0-9]{0,31})\s*=\s*([二两三四234])个整数",
        r"[，,]\s*(?:使用|用)英文逗号分隔[，,]\s*(?:顺序为|依次为)\s*([^。\n；;]+)(?:。|$)"
    )).unwrap()
});
static TOTAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"^(?:剔除|去除|排除|移除)\s*([A-Za-z0-9_+-]*)\s*(前|后)\s*",
        r"(原始|初始|原有|调整后|更新后|调整|更新)\s*([\p{Han}A-Za-z_]{1,16})(?:总数|合计|总额|之和)$"
    )).unwrap()
});

fn checked<'a>(
    messages: &'a [Message],
    frame: &Frame,
    marker: &str,
    label: &str,
) -> Option<(String, String)> {
    let msg = messages.iter().rev().find(|m| m.id == frame.id)?;
    let meta = msg.metadata.as_ref()?;
    if meta["child_report_validated"] != true || meta["child_report_check"] != marker {
        return None;
    }
    let text = notice_text(msg)?;
    let (file, body) = text
        .strip_prefix(label)?
        .strip_prefix('=')?
        .split_once(':')?;
    Some((file.to_owned(), body.to_owned()))
}

struct Field {
    expected: i64,
    inputs: Vec<i64>,
}

struct Order<'a> {
    label: &'a str,
    columns: Vec<&'a str>,
}

fn declared(task: &str) -> Option<Order<'_>> {
    let mut orders = ORDER.captures_iter(task);
    let spec = orders.next()?;
    let count = match &spec[2] {
        "二" | "两" | "2" => 2,
        "三" | "3" => 3,
        "四" | "4" => 4,
        _ => return None,
    };
    let prefix = &task[..spec.get(0)?.start()];
    let clause = prefix
        .rsplit(['。', '；', ';', '\n', '!', '！', '?', '？'])
        .next()?
        .trim();
    if orders.next().is_some() || !matches!(clause, "" | "请" | "请你") {
        return None;
    }
    let columns = spec
        .get(3)?
        .as_str()
        .split(',')
        .take(count + 1)
        .map(str::trim)
        .collect::<Vec<_>>();
    if columns.len() != count
        || columns
            .iter()
            .any(|s| s.is_empty() || s.len() > 128 || s.contains(['，', '\r', '=', '：', ':']))
        || columns.iter().collect::<BTreeSet<_>>().len() != count
    {
        return None;
    }
    Some(Order {
        label: spec.get(1)?.as_str(),
        columns,
    })
}

enum Fields {
    Integers(usize),
    Totals(Vec<Field>),
    Products(product::Plan),
}

pub(in super::super) struct Answer {
    label: String,
    fields: Fields,
}

impl Answer {
    fn layout(task: &str) -> Option<Self> {
        let order = declared(task)?;
        Some(Self {
            label: order.label.to_owned(),
            fields: Fields::Integers(order.columns.len()),
        })
    }

    pub(in super::super) fn prepare(parent: &Session, frames: &[Frame]) -> Option<Self> {
        let task = local_request(parent)?;
        let contract = super::super::contract(parent)?;
        let messages = &parent.messages[parent.messages.len().saturating_sub(128)..];
        let read = |frame, marker| checked(messages, frame, marker, contract.label);
        if let [a, b] = frames {
            let report = |f| {
                read(f, "copy_checked")
                    .map(|(file, body)| (file, Some(body)))
                    .or_else(|| read(f, "sum_checked").map(|(file, _)| (file, None)))
            };
            let (left, x) = report(a)?;
            let (right, y) = report(b)?;
            if a.actor == b.actor || left == right {
                return None;
            }
            let instruction = task.strip_suffix(contract.spec)?;
            if let (Some(x), Some(y)) = (x, y) {
                if let Some(plan) =
                    product::prepare(instruction, contract.spec, [(&left, &x), (&right, &y)])
                {
                    return Some(plan);
                }
            }
            return Self::layout(instruction);
        }
        let [a, b, next] = frames else { return None };
        let (original, filter) = if a.actor == next.actor {
            (a, b)
        } else if b.actor == next.actor {
            (b, a)
        } else {
            return None;
        };
        if original.actor == filter.actor {
            return None;
        }
        let (initial, base) = read(original, "copy_checked")?;
        let (audit, excluded) = read(filter, "selection_checked")?;
        let (follow, updated) = read(next, "update_checked")?;
        if initial == audit || audit == follow || initial == follow {
            return None;
        }
        let spec = contract.spec;
        let filter_spec = specification(spec, &audit)?;
        if !["只列出排除的", "只列出剔除的", "只列出移除的"]
            .iter()
            .any(|s| filter_spec.starts_with(s))
        {
            return None;
        }
        let (_, flag) = selection(task, &audit)?;
        Self::from_reports(
            task.strip_suffix(spec)?,
            flag,
            specification(spec, &initial)?,
            specification(spec, &follow)?,
            &pairs(&base)?,
            &pairs(&updated)?,
            &excluded,
        )
    }

    fn from_reports(
        task: &str,
        flag: &str,
        initial: &str,
        follow: &str,
        base: &Values,
        updated: &Values,
        excluded: &str,
    ) -> Option<Self> {
        if !base.keys().eq(updated.keys()) || base.is_empty() {
            return None;
        }
        let mut removed = BTreeSet::new();
        for value in excluded.split(',') {
            let [k] = value.as_bytes() else { return None };
            if !base.contains_key(k) || !removed.insert(*k) {
                return None;
            }
        }
        let order = declared(task)?;
        let mut fields = Vec::new();
        let mut subject = None;
        let mut seen = BTreeSet::new();
        for description in order.columns {
            let m = TOTAL.captures(description.trim())?;
            let filtered = &m[2] == "后";
            if (filtered || !m[1].is_empty()) && &m[1] != flag {
                return None;
            }
            let metric = m.get(4)?.as_str();
            if subject.replace(metric).is_some_and(|s| s != metric)
                || !initial.ends_with(metric)
                || !follow.ends_with(metric)
            {
                return None;
            }
            let old = matches!(&m[3], "原始" | "初始" | "原有");
            if !seen.insert((old, filtered)) {
                return None;
            }
            let values = if old { base } else { updated };
            let inputs = values
                .iter()
                .filter_map(|(k, n)| (!filtered || !removed.contains(k)).then_some(*n))
                .collect::<Vec<_>>();
            if inputs.is_empty() {
                return None;
            }
            let expected = inputs.iter().copied().try_fold(0_i64, i64::checked_add)?;
            fields.push(Field { expected, inputs });
        }
        Some(Self {
            label: order.label.to_owned(),
            fields: Fields::Totals(fields),
        })
    }

    pub(in super::super) fn value_check(&self) -> Option<&'static str> {
        match self.fields {
            Fields::Integers(_) => None,
            Fields::Totals(_) => Some("totals_checked"),
            Fields::Products(_) => Some("matched_products_checked"),
        }
    }

    fn count(&self) -> usize {
        match &self.fields {
            Fields::Integers(n) => *n,
            Fields::Totals(values) => values.len(),
            Fields::Products(plan) => plan.fields.len(),
        }
    }

    fn mismatches(&self, answer: &str) -> Option<Vec<usize>> {
        if answer.contains(['\n', '\r']) {
            return None;
        }
        let parts = answer
            .strip_prefix(&self.label)?
            .strip_prefix('=')?
            .split(',')
            .take(self.count() + 1)
            .collect::<Vec<_>>();
        if parts.len() != self.count() {
            return None;
        }
        let mut errors = Vec::new();
        for (i, text) in parts.into_iter().map(str::trim).enumerate() {
            let expected = match &self.fields {
                Fields::Integers(_) if super::super::integer(text) => continue,
                Fields::Integers(_) => return None,
                Fields::Totals(values) => values[i].expected,
                Fields::Products(plan) => plan.fields[i].expected,
            };
            if text.parse::<i64>().ok() != Some(expected) {
                errors.push(i);
            }
        }
        Some(errors)
    }

    /// Only well-formed integers with independent value evidence can
    /// establish progress on an earlier error. Ignore layout-only contracts.
    pub(in super::super) fn wrong_fields(&self, answer: &str) -> Option<Vec<usize>> {
        self.value_check()?;
        let errors = self.mismatches(answer)?;
        let (_, values) = answer.split_once('=')?;
        (!errors.is_empty() && values.split(',').all(|s| s.trim().parse::<i64>().is_ok()))
            .then_some(errors)
    }

    pub(in super::super) fn accepts(&self, answer: &str) -> bool {
        self.mismatches(answer).is_some_and(|v| v.is_empty())
    }

    pub(in super::super) fn retry_layout(&self) -> String {
        format!(
            "Line 2 must start with {}= followed by exactly {} comma-separated integers in the requested order.",
            self.label,
            self.count()
        )
    }

    pub(in super::super) fn correction(&self, answer: &str) -> Option<String> {
        let Some(errors) = self.mismatches(answer) else {
            return Some("Rebuild the entire final line from the delivered rows.".into());
        };
        if errors.is_empty() {
            return None;
        }
        if let Fields::Products(plan) = &self.fields {
            return Some(plan.hint(errors));
        }
        let Fields::Totals(fields) = &self.fields else {
            return None;
        };
        let mut hint = String::from("Recompute the following total(s) from the delivered rows.");
        for i in errors {
            let inputs = &fields[i].inputs;
            hint.push_str(&format!(" Field {} uses {} rows.", i + 1, inputs.len()));
            if (2..=10).contains(&inputs.len()) {
                hint.push_str(&format!(" Add {inputs:?}."));
            }
        }
        Some(hint)
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::Delivery;
    use super::*;

    fn plan(details: &str, omitted: &str) -> Option<Answer> {
        let input = format!("最终只回复一行 CHECK=三个整数，用英文逗号分隔，顺序为{details}。");
        Answer::from_reports(
            &input,
            "X",
            "列出所有原余额",
            "列出所有调整后余额",
            &pairs("T=11,K=8,D=5").unwrap(),
            &pairs("K=9,T=-1,D=6").unwrap(),
            omitted,
        )
    }
    const METRICS: &str = "去除X后调整后余额合计,排除前初始余额之和,剔除X后原始余额总额";

    #[test]
    fn a_two_file_answer_requires_its_declared_layout_but_claims_no_numeric_proof() {
        let task =
            "处理两个文件。最终只回复一行 NET_1=三个整数，用英文逗号分隔，顺序为增量,损耗,净变化。";
        let mut delivery = Delivery {
            frames: ["987001", "446622"]
                .iter()
                .enumerate()
                .map(|(i, s)| Frame {
                    id: i.to_string(),
                    actor: i.to_string(),
                    source: i.to_string(),
                    token: s.to_string(),
                })
                .collect(),
            replayed: false,
            answer: Answer::layout(task),
        };
        let hint = delivery.hint();
        assert!(hint.contains("NET_1=") && hint.contains("exactly 3"));
        assert!(hint.contains("write ACK followed by all 2"));
        assert!(hint.ends_with("Always begin with ACK."));
        assert!(!hint.contains("987001") && !hint.contains("446622"));
        assert_eq!(
            delivery
                .recheck("ACK 987001 446622\nNET_1=3")
                .unwrap()
                .first_reason(),
            "answer_layout"
        );
        let ok = "ACK 446622 987001\nNET_1=1,-2,3";
        let proof = delivery.validate(ok).unwrap().1;
        assert_eq!(proof["integer_layout_checked"], true);
        assert!(proof.get("totals_checked").is_none());
        assert!(delivery.recheck(ok).is_none());
        assert!(delivery.recheck("ACK 446622\nNET_1=1,2").is_none());
        for answer in [
            "NET_1=123456,2",
            "NET_1=1,2,3,4",
            "NET_1=1,,2",
            "NET_1=1,2.1,3",
            "NET_1=1,\n2,3",
            "OTHER=1,2,3",
            "NET_1=4,5,6 trailing",
        ] {
            let draft = format!("ACK 446622 987001\n{answer}");
            assert!(delivery.validate(&draft).is_none());
            let hint = delivery
                .correction(&delivery.recheck(&draft).unwrap())
                .unwrap();
            assert!(
                hint.contains("NET_1=") && hint.contains("exactly 3") && !hint.contains(answer)
            );
        }
        let correction = delivery.recheck("ACK 446622 987001\nNET_1=1").unwrap();
        assert!(delivery
            .late_correction(&correction, "ACK 446622 987001\nNET_1=4,8,6")
            .is_none());
        delivery.frames[0].source = "replaced".to_owned();
        assert!(delivery.correction(&correction).is_none());
    }

    #[test]
    fn unknown_ambiguous_and_negated_layouts_are_not_instructions() {
        let task = "最后仅输出一行 CHECK=两个整数，使用英文逗号分隔，依次为余额,数量。";
        assert!(Answer::layout(task).unwrap().accepts("CHECK=0,10"));
        assert!(Answer::layout(&format!("请你{task}")).is_some());
        for bad in [
            format!("不要{task}"),
            format!("示例：{task}"),
            format!("{task}{task}"),
            task.replace("数量", "余额"),
            task.replace("数量", ""),
            task.replace("余额,数量", "价格"),
            task.replace("整数", "小数"),
            task.replace("一行", "多行"),
            task.replace("两", "三"),
        ] {
            assert!(Answer::layout(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn checks_declared_order_only_after_matching_receipts() {
        let frames = ["123456", "424242", "002211"]
            .iter()
            .enumerate()
            .map(|(i, s)| Frame {
                id: i.to_string(),
                actor: (i % 2).to_string(),
                source: i.to_string(),
                token: s.to_string(),
            })
            .collect();
        let mut delivery = Delivery {
            frames,
            replayed: false,
            answer: Some(plan(METRICS, "D").unwrap()),
        };
        let good = "ACK 123456 424242 002211\nCHECK=8,24,19";
        let bad = "ACK 123456 424242 002211\nCHECK=8,24,12345";
        assert!(delivery.validate(bad).is_none());
        assert!(delivery.recheck(good).is_none());
        assert!(delivery
            .recheck("ACK 123456 424242\nCHECK=8,24,12345")
            .is_none());
        let proof = delivery.validate(good).unwrap().1;
        assert_eq!(proof["totals_checked"], true);
        let recheck = delivery.recheck(bad).unwrap();
        assert_eq!(recheck.first_reason(), "answer_value");
        let hint = delivery.correction(&recheck).unwrap();
        assert!(!recheck.final_pass());
        // Correct the earlier field, then damage a different one.
        let later = "ACK 123456 424242 002211\nCHECK=11,24,19";
        let last = delivery.late_correction(&recheck, later).unwrap();
        assert!(last.final_pass());
        assert!(delivery.correction(&last).unwrap().contains("Field 1"));
        assert!(delivery.late_correction(&last, bad).is_none());
        assert!(delivery.late_correction(&recheck, good).is_none());
        assert!(delivery.late_correction(&recheck, bad).is_none());
        for invalid in [
            "CHECK=0,24,0",
            "CHECK=8,24,20",
            "CHECK=8,24",
            "CHECK=?,24,19",
            "CHECK=8.3,24,19",
            "CHECK=999999999999999999999999,24,19",
        ] {
            let draft = format!("ACK 123456 424242 002211\n{invalid}");
            assert!(
                delivery.late_correction(&recheck, &draft).is_none(),
                "{invalid}"
            );
        }
        let replay = delivery.receipt_retry("ACK");
        assert!(delivery.correction(&replay).is_none());
        assert!(delivery.late_correction(&replay, bad).is_some());
        assert!(delivery
            .late_correction(&replay, "ACK 123456 424242\nCHECK=8,24,0")
            .is_none());
        delivery.replayed = true;
        for incomplete in [
            "ACK 123456 424242\nCHECK=8,24,0",
            "ACK 123456 424242 2211",
            "ACK 123456 424242 002211\nCHECK=8",
        ] {
            assert!(delivery.validate(incomplete).is_none());
            let last = delivery.late_correction(&replay, incomplete).unwrap();
            let prompt = delivery.correction(&last).unwrap();
            assert!(last.final_pass && prompt.contains("ACK") && !prompt.contains("123456"));
            assert!(delivery.late_correction(&last, incomplete).is_none());
            assert!(delivery.late_correction(&recheck, incomplete).is_none());
        }
        assert!(delivery.late_correction(&replay, good).is_none());
        delivery.replayed = false;
        let layout = delivery
            .recheck("ACK 123456 424242 002211\nCHECK=8")
            .unwrap();
        assert!(delivery.late_correction(&layout, bad).is_some());
        delivery.frames[0].id.push('x');
        assert!(delivery.late_correction(&recheck, later).is_none());
        assert!(delivery.late_correction(&replay, later).is_none());
        delivery.frames[0].id.pop();
        assert!(hint.contains("Field 3") && hint.contains("[8, 11]"));
        assert!(hint.contains("all 3 distinct") && hint.contains("CHECK="));
        assert!(!hint.contains("ACK complete") && !hint.contains("output only ACK"));
        assert!(!hint.contains("12345") && !hint.contains("19"));
        for wrong in [
            "CHECK=8,19,24",
            "CHECK=8,24,19,2",
            "OTHER=8,24,19",
            "CHECK=8.0,24,19",
        ] {
            assert!(delivery
                .validate(&format!("ACK 123456 424242 002211\n{wrong}"))
                .is_none());
        }
        delivery.frames[1].source = "other".into();
        assert!(delivery.correction(&recheck).is_none());
    }

    #[test]
    fn incomplete_keys_ambiguous_metrics_and_overflow_have_no_aggregation_rule() {
        for excluded in ["", "Q", "K,K", "D,K,T", "K=1"] {
            assert!(plan(METRICS, excluded).is_none(), "{excluded}");
        }
        for bad in [
            METRICS.replace("X后", "Y后"),
            METRICS.replace("调整后余额", "调整后价格"),
            METRICS.replace("初始余额", "平均余额"),
            METRICS.replace("合计", "最大值"),
            METRICS.replace("去除X后调整后余额合计,", ""),
            METRICS.replace("去除X后调整后余额合计", "剔除X后初始余额总额"),
        ] {
            assert!(plan(&bad, "K").is_none(), "{bad}");
        }
        let input="最后输出一行 X=两个整数，使用英文逗号分隔，依次为去除前初始余额合计,移除X后更新余额总额。";
        let totals = |a: &str, b: &str| {
            Answer::from_reports(
                input,
                "X",
                "原余额",
                "新余额",
                &pairs(a).unwrap(),
                &pairs(b).unwrap(),
                "D",
            )
        };
        assert!(totals("A=12,D=-5", "A=20,D=-4").unwrap().accepts("X=7,20"));
        assert!(totals("A=1,D=2", "A=20,E=1").is_none());
        assert!(totals("A=9223372036854775807,D=2", "A=20,D=7").is_none());
    }
}
