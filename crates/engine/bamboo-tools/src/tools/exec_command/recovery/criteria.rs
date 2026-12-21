//! A private plan derived once from the original request. Lexical cues only
//! select questions to ask. A complete, unambiguous directive is required
//! before the Host may evaluate a predicate against already admitted bytes.
use super::profile::{JsonStatus, Profile};
use regex::{Regex, RegexSet};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::LazyLock,
};

#[cfg(test)]
#[path = "criteria_tests.rs"]
mod tests;

const MAX_REQUEST: usize = 64 * 1024;
const MAX_DIRECTIVE: usize = 4096;

// The closed vocabulary bounds the live card and keeps the prompt, path and
// answer out of receipts. Group names describe checks, never their outcome.
const CUES: &[(&str, &str)] = &[
    (
        "threshold",
        r"\b(at least|at most|exactly|minimum|maximum|no (more|less) than)\b|[0-9]\s*%|至少|最多|不超过|不少于|恰好|正好|上限|下限",
    ),
    (
        "coverage",
        r"\b(all|every|coverage|complete|missing|each)\b|所有|每个|每条|覆盖|完整|不得遗漏",
    ),
    (
        "correctness",
        r"\b(match(es)?|correct(ly)?|equal(s)?|identical|equivalent|accurate|valid|pass(es)?|consistent)\b|正确|相等|一致|匹配|准确|通过",
    ),
    (
        "preserve",
        r"\b(preserve|unchanged|intact|read.only|(?:do not|never|must not|don't) (?:modify|change|overwrite|delete|alter|touch))\b|保留|保持不变|只读|(?:不得|不能|不要|禁止)(?:修改|更改|删除|覆盖)",
    ),
    (
        "format",
        r"\b(format|schema|json|csv|tsv|integer(s)?|lines?|columns?|encoding|syntax)\b|格式|整数|编码|行数|字段|[0-9]\s*行",
    ),
    (
        "performance",
        r"\b(faster|latency|runtime|speedup|optimi[sz]e|throughput)\b|性能|加速|耗时|用时|吞吐",
    ),
    (
        "uniqueness",
        r"\b(unique|duplicates?|distinct)\b|唯一|不重复|去重",
    ),
    (
        "ordering",
        r"\b(order(ed|ing)?|sort(ed|ing)?|ascending|descending|sequence)\b|顺序|排序|升序|降序",
    ),
];
const PREMISES: &[(&str, &str)] = &[
    (
        "population",
        r"\b(percentage|coverage|fraction|ratio|subset|total|proportion)\b|[0-9]\s*%|总体|覆盖率|比例|占比|分母",
    ),
    (
        "key_space",
        r"\b(keys?|indices|indexes|index|identifiers?|offsets?|mapping)\b|键|索引|编号|映射|偏移",
    ),
    (
        "units",
        r"\b(units?|scale|precision|time ?zone|rounding|convert|bytes?)\b|单位|精度|时区|换算|舍入",
    ),
    (
        "boundary",
        r"\b(at least|at most|inclusive|exclusive|range|between|before|after|limit|except)\b|边界|范围|区间|至少|最多|不超过|除外",
    ),
    (
        "baseline",
        r"\b(reference|baseline|original|compared|expected|equivalent|faster)\b|参照|参考|基准|原始|预期|等价",
    ),
];
static PATTERNS: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new(
        CUES.iter()
            .chain(PREMISES)
            .map(|(_, pattern)| format!("(?i){pattern}")),
    )
    .expect("static planning categories")
});
static EXAMPLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(examples?|e\.g\.|samples?|illustration|for instance)(?:\b|\s)|示例|例如|比如|举例|样例")
        .expect("static example marker")
});

#[derive(Clone, Default)]
pub(in crate::tools::exec_command) struct Criteria {
    requirements: Vec<&'static str>,
    assumptions: Vec<&'static str>,
    example: bool,
    rule: Option<Rule>,
}

impl Criteria {
    pub(in crate::tools::exec_command) fn discover(request: &str) -> Self {
        if request.len() > MAX_REQUEST {
            return Self::default();
        }
        let mut prose = String::with_capacity(request.len());
        let mut fenced = None;
        let mut example = false;
        for line in request.lines() {
            let line = line.trim();
            if let Some(marker) = fenced {
                if line.starts_with(marker) {
                    fenced = None;
                }
                continue;
            }
            if let Some(marker) = ["```", "~~~"].into_iter().find(|m| line.starts_with(*m)) {
                fenced = Some(marker);
                continue;
            }
            if line.starts_with('>') || line.starts_with("BAMBOO_CHECKS ") {
                continue;
            }
            // Never promote an example to an executable check, even if its
            // payload itself happens to be a well-formed command.
            let line = if let Some(m) = EXAMPLE.find(line) {
                example = true;
                &line[..m.start()]
            } else {
                line
            };
            prose.push_str(line);
            prose.push('\n');
        }
        let matches = PATTERNS.matches(&prose);
        let select = |table: &[(&'static str, &str)], start| {
            table
                .iter()
                .enumerate()
                .filter_map(|(i, (name, _))| matches.matched(start + i).then_some(*name))
                .collect()
        };
        Self {
            requirements: select(CUES, 0),
            assumptions: select(PREMISES, CUES.len()),
            example,
            rule: Rule::parse(request.trim()),
        }
    }

    pub(in crate::tools::exec_command) fn has_check(&self) -> bool {
        self.rule.is_some()
    }

    pub(in crate::tools::exec_command) fn is_empty(&self) -> bool {
        self.requirements.is_empty()
            && self.assumptions.is_empty()
            && !self.example
            && !self.has_check()
    }

    // Ask for a discriminating observation, without supplying any answer
    // or granting permission to run a command from the request.
    pub(in crate::tools::exec_command) fn guidance(&self) -> &'static str {
        if self.has_check() {
            "Host checks the stated size at the requested destination. Check other behavior separately."
        } else if self.assumptions.contains(&"key_space") {
            "Test key origin, units and range against an independent input. Example keys may illustrate format only."
        } else if self.assumptions.contains(&"population") {
            "Identify the independent denominator. Measure coverage and inspect omitted cases."
        } else if self.requirements.contains(&"performance") {
            "Check equivalent outputs before comparing costs on the same workload."
        } else if self.assumptions.contains(&"boundary") || self.assumptions.contains(&"units") {
            "Predict and check a boundary or conversion against the original input, including a contrary case."
        } else if self.requirements.contains(&"preserve") {
            "Compare protected inputs to the initial state independently of the delivered result."
        } else {
            "Treat these as possible checks. Separate examples from requirements and test a distinguishing case."
        }
    }

    pub(in crate::tools::exec_command) fn project(&self) -> Value {
        let mut view = json!({});
        if !self.requirements.is_empty() {
            view["requirements"] = json!(self.requirements);
        }
        if !self.assumptions.is_empty() {
            view["assumptions"] = json!(self.assumptions);
        }
        if self.example {
            view["example"] = json!(true);
        }
        if self.has_check() {
            view["executable"] = json!(true);
        }
        view
    }

    pub(in crate::tools::exec_command) fn for_path(&self, path: &Path) -> bool {
        self.rule
            .as_ref()
            .is_some_and(|r| r.path.as_os_str() == path.as_os_str())
    }

    pub(in crate::tools::exec_command) fn check(
        &self,
        path: &Path,
        data: &[u8],
    ) -> Option<Option<bool>> {
        self.for_path(path).then(|| self.rule.as_ref()?.test(data))
    }

    // Called only on a path-filtered reference.
    pub(in crate::tools::exec_command) fn evaluate(&self, data: &[u8]) -> Option<bool> {
        self.check(&self.rule.as_ref()?.path, data)?
    }
}

#[derive(Clone)]
struct Rule {
    path: PathBuf,
    kind: Kind,
    bound: Bound,
    count: usize,
}
#[derive(Clone, Copy)]
enum Kind {
    Lines,
    Array,
    Object,
}
#[derive(Clone, Copy)]
enum Bound {
    Exactly,
    Minimum,
    Maximum,
}

// Intentionally match the entire directive. Negation, quantities in examples,
// alternate destinations, relative paths, and other clauses stay advisory.
static DIRECTIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?ix)\A
    (?:
      (?:please\s+)?(?:write|save)\s+(.+?)\s+to\s+([^\s]+?)
      | ([^\s]+)\s+must\s+contain\s+(.+?)
      | (?:请)?(?:向|在)\s*([^\s]+?)\s*(?:写入|保存)\s*(.+?)
      | ([^\s]+?)\s*必须包含\s*(.+?)
    )[。.]?\z",
    )
    .expect("static directive")
});
static CONTENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?ix)\A
      (?:(?:a\s+)?json\s+(array|object)\s+with\s+)?
      (exactly|at\s+least|at\s+most|恰好|正好|至少|最多)\s*
      (0|[1-9][0-9]{0,8})\s*
      (lines?|items?|elements?|keys?|行|个?元素的\s*json\s*数组|个?键的\s*json\s*对象)
    \z",
    )
    .expect("static quantity")
});

impl Rule {
    fn parse(text: &str) -> Option<Self> {
        if text.len() > MAX_DIRECTIVE || text.chars().any(char::is_control) {
            return None;
        }
        let m = DIRECTIVE.captures(text)?;
        let (target, content) = [(2, 1), (3, 4), (5, 6), (7, 8)]
            .into_iter()
            .find_map(|(i, j)| Some((m.get(i)?.as_str(), m.get(j)?.as_str())))?;
        let target = target
            .strip_prefix('`')
            .and_then(|s| s.strip_suffix('`'))
            .unwrap_or(target);
        let path = Path::new(target);
        if !path.is_absolute()
            || target.ends_with(['/', '\\', '.'])
            || target
                .split(['/', '\\'])
                .skip(1)
                .any(|s| matches!(s, "" | "." | ".."))
            || target.chars().any(|c| {
                !c.is_alphanumeric() && !"./_-".contains(c) && !(cfg!(windows) && ":\\".contains(c))
            })
        {
            return None;
        }
        let content = content.to_ascii_lowercase();
        let captures = CONTENT.captures(&content)?;
        let kind = match (captures.get(1).map(|s| s.as_str()), &captures[4]) {
            (None, "line" | "lines" | "行") => Kind::Lines,
            (Some("array"), "item" | "items" | "element" | "elements") => Kind::Array,
            (Some("object"), "key" | "keys") => Kind::Object,
            (None, s) if s.ends_with("数组") => Kind::Array,
            (None, s) if s.ends_with("对象") => Kind::Object,
            _ => return None,
        };
        let bound = match &captures[2] {
            "exactly" | "恰好" | "正好" => Bound::Exactly,
            "至少" => Bound::Minimum,
            "最多" => Bound::Maximum,
            other if other.ends_with("least") => Bound::Minimum,
            _ => Bound::Maximum,
        };
        Some(Self {
            path: path.into(),
            kind,
            bound,
            count: captures[3].parse().ok()?,
        })
    }

    fn test(&self, data: &[u8]) -> Option<bool> {
        if data.len() > super::FILE_LIMIT {
            return None;
        }
        let profile = Profile::read(data, !matches!(self.kind, Kind::Lines));
        let actual = match self.kind {
            Kind::Lines => profile.lines?,
            Kind::Array | Kind::Object => {
                match profile.json? {
                    JsonStatus::Unknown | JsonStatus::Ambiguous => return None,
                    JsonStatus::Invalid => return Some(false),
                    JsonStatus::Valid => {}
                }
                let opening = if matches!(self.kind, Kind::Array) {
                    b'['
                } else {
                    b'{'
                };
                if data.iter().find(|b| !b.is_ascii_whitespace()) != Some(&opening) {
                    return Some(false);
                }
                profile.json_items?
            }
        };
        Some(match self.bound {
            Bound::Exactly => actual == self.count,
            Bound::Minimum => actual >= self.count,
            Bound::Maximum => actual <= self.count,
        })
    }
}
