//! Cross-check explicitly ordered totals against admitted evidence. All
//! operands come from the three already validated reports. Unknown output
//! descriptions stay on the ordinary ACK path.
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

pub(in super::super) struct Totals {
    label: String,
    fields: Vec<Field>,
}

impl Totals {
    pub(in super::super) fn prepare(parent: &Session, frames: &[Frame]) -> Option<Self> {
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
        let task = local_request(parent)?;
        let contract = super::super::contract(parent)?;
        let messages = &parent.messages[parent.messages.len().saturating_sub(128)..];
        let read = |frame, marker| checked(messages, frame, marker, contract.label);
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
        let mut requests = ORDER.captures_iter(task);
        let spec = requests.next()?;
        let count = match &spec[2] {
            "二" | "两" | "2" => 2,
            "三" | "3" => 3,
            "四" | "4" => 4,
            _ => return None,
        };
        if requests.next().is_some() {
            return None;
        }
        let mut fields = Vec::new();
        let mut subject = None;
        let mut seen = BTreeSet::new();
        for description in spec[3].split(',') {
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
        (fields.len() == count).then(|| Self {
            label: spec[1].to_owned(),
            fields,
        })
    }

    fn mismatches(&self, answer: &str) -> Option<Vec<usize>> {
        let parts = answer
            .strip_prefix(&self.label)?
            .strip_prefix('=')?
            .split(',')
            .collect::<Vec<_>>();
        if parts.len() != self.fields.len() {
            return None;
        }
        Some(
            parts
                .iter()
                .zip(&self.fields)
                .enumerate()
                .filter_map(|(i, (n, f))| {
                    (n.trim().parse::<i64>().ok() != Some(f.expected)).then_some(i)
                })
                .collect(),
        )
    }

    pub(in super::super) fn accepts(&self, answer: &str) -> bool {
        self.mismatches(answer).is_some_and(|v| v.is_empty())
    }

    pub(in super::super) fn correction(&self, answer: &str) -> Option<String> {
        let Some(errors) = self.mismatches(answer) else {
            return Some(format!(
                "After ACK, return {}= and exactly {} comma-separated integers.",
                self.label,
                self.fields.len()
            ));
        };
        if errors.is_empty() {
            return None;
        }
        let mut hint =
            String::from("ACK complete. Recompute the following total(s) from the delivered rows.");
        for i in errors {
            let inputs = &self.fields[i].inputs;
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

    fn plan(details: &str, omitted: &str) -> Option<Totals> {
        let input = format!("最终只回复一行 CHECK=三个整数，用英文逗号分隔，顺序为{details}。");
        Totals::from_reports(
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
            totals: Some(plan(METRICS, "D").unwrap()),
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
        let hint = delivery.correction(&recheck).unwrap();
        assert!(hint.contains("Field 3") && hint.contains("[8, 11]"));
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
            Totals::from_reports(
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
