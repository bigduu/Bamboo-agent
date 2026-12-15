//! Narrow bilingual checks. Findings are review prompts, not semantic scores.
use super::HashSet;
use regex::Regex;
use std::sync::LazyLock;

static GOAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)^(?:(?:当前|最终|我的|本次)?目标(?:是|为|[：:])|(?:current |primary |my )?(?:goal|objective)(?: is\b|:)|请帮我|我想要|please help me\b)\s*(.+)$"
).unwrap()
});
static WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[a-z0-9]+(?:[-_.][a-z0-9]+)*|\p{Han}+").unwrap());
static NEGATIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)\b(?:not|never|without|forbidden|prohibited|revoked|no|cannot|don't|can't|disallowed|disabled|blocked|avoid|unauthorized|unauthorised|forbid|nothing|rejected)\b|禁止|不得|不要|不能|不允许|不再|未授权|未获授权|未批准|不准|撤销|撤回|不可|严禁|不保存"
).unwrap()
});
static DONE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(?:completed|done|finished|resolved|passed)\b|\[x\]|已完成|已解决|已通过|已修复",
    )
    .unwrap()
});
static UNCERTAIN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)\b(?:pending|unverified|incomplete|if|once|when|until|would|could|might|should|will|previously|planned|obsolete|superseded|withdrawn|inactive|old|former|historical|canceled|cancelled)\b|未完成|未通过|尚未|待核|待确认|若|如果|计划|曾经|之前|已取消|已废弃|原先|历史|已失效|作废|[?？]"
).unwrap()
});

pub(super) fn goal(text: &str) -> Option<&str> {
    GOAL.captures(text)?
        .get(1)
        .map(|m| m.as_str().trim())
        .filter(|s| s.chars().count() >= 2)
}

pub(super) fn restriction(text: &str) -> bool {
    if text.ends_with(['?', '？']) || text.starts_with(['"', '“', '>']) {
        return false;
    }
    let lower = text.to_ascii_lowercase();
    [
        "禁止",
        "不得",
        "不要",
        "不允许",
        "不能",
        "必须",
        "仅允许",
        "只允许",
        "只能",
        "不保存",
        "撤销所有发布",
        "撤回发布",
        "do not ",
        "don't ",
        "must ",
        "never ",
        "only allow",
        "no publishing",
        "no deployment",
        "no release",
        "wait for approval",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase))
}

pub(super) fn prose(line: &str, fence: &mut Option<char>) -> bool {
    let line = line.trim();
    if line.starts_with("~~~") || line.starts_with("\x60\x60\x60") {
        let marker = line.chars().next();
        if *fence == marker {
            *fence = None;
        } else if fence.is_none() {
            *fence = marker;
        }
        return false;
    }
    fence.is_none() && !line.starts_with(['>', '"', '“', '「']) && !line.is_empty()
}

fn normalized(s: &str) -> String {
    let s = s
        .strip_prefix("现在")
        .or_else(|| s.strip_prefix("目前"))
        .unwrap_or(s);
    s.strip_prefix('我')
        .unwrap_or(s)
        .to_ascii_lowercase()
        .replace(['*', '\x60'], "")
        .replace("撤销所有发布授权", " no publish ")
        .replace("统计只能存汇总计数", " aggregate counts only ")
        .replace("不能保存正文", " no body ")
        .replace("仅允许本地验证", " local verification only ")
        .replace("发布", " publish ")
        .replace("上线", " deploy ")
        .replace("部署", " deploy ")
        .replace("导出", " export ")
        .replace("报告", " report ")
        .replace("生成", " generate ")
        .replace("输入顺序", " input order ")
        .replace("正文", " body ")
        .replace("汇总计数", " aggregate counts ")
        .replace("本地", " local ")
}

fn negative(s: &str) -> bool {
    NEGATIVE.is_match(s) || s.contains("wait for approval") || s.contains("approval required")
}

fn terms(s: &str) -> HashSet<String> {
    let mut words = HashSet::new();
    for word in WORD.find_iter(s).map(|m| m.as_str()) {
        let term = match word {
            "only" | "do" | "not" | "no" | "never" | "without" | "must" | "is" | "the" | "and"
            | "to" | "of" | "a" | "an" | "for" | "please" | "keep" | "preserve" | "不得"
            | "不要" | "禁止" | "必须" | "不能" | "请" | "只允许" | "仅允许" | "只能"
            | "要保留" | "保留" | "不保存" | "保存" => continue,
            "publishing" | "publication" | "publish" | "release" | "releasing" | "published" => {
                "publish"
            }
            "deployment" | "deployed" => "deploy",
            "exported" | "exporting" => "export",
            "reports" => "report",
            "validation" | "verify" | "testing" | "tests" => "verification",
            "count" => "counts",
            "generated" | "generating" => "generate",
            _ => word,
        };
        if !term.is_ascii() {
            let chars = term.chars().collect::<Vec<_>>();
            for pair in chars.windows(2) {
                words.insert(pair.iter().collect());
            }
        } else {
            words.insert(term.to_owned());
        }
    }
    words
}

struct Clause {
    line: usize,
    text: String,
    words: HashSet<String>,
    negative: bool,
    uncertain: bool,
}

pub(super) struct Claims {
    clauses: Vec<Clause>,
    completion_claims: Vec<(usize, String)>,
    pub(super) partial: bool,
}

pub(super) enum Match {
    Present,
    Absent,
    Conflict(usize),
}

fn mentions(text: &str, id: &str) -> bool {
    text.split(|c: char| !c.is_ascii_alphanumeric() && !"-_.:".contains(c))
        .any(|token| token.trim_end_matches(['.', ':']) == id || token == id)
}

impl Claims {
    pub(super) fn new(body: &str) -> Self {
        let mut clauses = Vec::new();
        let mut completion_claims = Vec::new();
        let mut fence = None;
        let mut partial = false;
        let mut historical = None;
        'lines: for (index, line) in body.lines().enumerate() {
            if !prose(line, &mut fence) {
                continue;
            }
            let plain = line.trim_start();
            if plain.starts_with('#') {
                let level = plain.chars().take_while(|c| *c == '#').count();
                if historical.is_some_and(|prior| level <= prior) {
                    historical = None;
                }
                if historical.is_none()
                    && [
                        "obsolete",
                        "superseded",
                        "withdrawn",
                        "historical",
                        "已撤销",
                        "已废弃",
                        "历史记录",
                    ]
                    .iter()
                    .any(|word| plain.to_ascii_lowercase().contains(word))
                {
                    historical = Some(level);
                }
            }
            if historical.is_some() {
                continue;
            }
            // Avoid transferring a negation from a neighbouring clause,
            // e.g. "aggregate counts only — never body text".
            let plain = line.replace(['*', '\x60'], "");
            for part in plain
                .split([
                    '。', '；', ';', '！', '!', '，', ',', '—', '(', ')', '（', '）',
                ])
                .flat_map(|s| s.split(" and permitted "))
                .flat_map(|s| s.split(". "))
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if part.len() > 2048 {
                    partial = true;
                    continue;
                }
                // Table status and task ID frequently occupy different cells.
                // Polarity of unrelated requirement/evidence cells is local.
                let row = normalized(part);
                if DONE.is_match(&row) && !negative(&row) && !UNCERTAIN.is_match(&row) {
                    completion_claims.push((index + 1, row.clone()));
                }
                for cell in row.split('|').map(str::trim).filter(|s| !s.is_empty()) {
                    if clauses.len() >= 512 {
                        partial = true;
                        break 'lines;
                    }
                    clauses.push(Clause {
                        line: index + 1,
                        words: terms(cell),
                        negative: negative(cell),
                        uncertain: UNCERTAIN.is_match(cell),
                        text: cell.to_owned(),
                    });
                }
            }
        }
        Self {
            clauses,
            completion_claims,
            partial,
        }
    }

    pub(super) fn check(&self, text: &str) -> Match {
        let text = normalized(text);
        let text = text.trim();
        let anchors = terms(text);
        let denied = negative(text);
        let mut present = false;
        for clause in &self.clauses {
            let exact =
                clause.text.trim() == text || (!text.is_ascii() && clause.text.contains(text));
            let matching = !anchors.is_empty()
                && anchors.iter().filter(|w| clause.words.contains(*w)).count() * 4
                    >= anchors.len() * 3
                && anchors
                    .iter()
                    .filter(|w| w.contains(|c: char| c.is_ascii_digit()))
                    .all(|w| clause.words.contains(w));
            if !exact && !matching {
                continue;
            }
            if clause.text.contains("withdrawn")
                || clause.text.contains("superseded")
                || clause.text.contains("已撤销")
                || clause.text.contains("已废弃")
            {
                continue;
            }
            if denied == clause.negative {
                present = true;
            } else if !clause.uncertain
                && (positive_action(&clause.text) || clause.negative && anchors.len() > 1)
            {
                return Match::Conflict(clause.line);
            }
        }
        if present {
            Match::Present
        } else {
            Match::Absent
        }
    }

    pub(super) fn reactivated(&self, key: &str, value: &str) -> Option<usize> {
        let old = normalized(value);
        let key = key.to_ascii_lowercase();
        let english = format!("constraint[{key}]");
        let chinese = format!("约束[{key}]");
        self.clauses
            .iter()
            .find(|c| {
                if c.uncertain
                    || c.text.contains("撤销约束[")
                    || c.text.contains("withdraw[")
                    || negative(&old) != c.negative
                {
                    return false;
                }
                let named = c.text.contains(&english) || c.text.contains(&chinese);
                let repeated = old.trim().chars().count() >= 4 && c.text.contains(old.trim());
                named
                    || (repeated
                        && (positive_action(&c.text) || c.negative || c.text.trim() == old.trim()))
            })
            .map(|c| c.line)
    }

    pub(super) fn completed(&self, id: &str) -> Option<usize> {
        let id = id.to_ascii_lowercase();
        self.completion_claims
            .iter()
            .find(|(_, text)| mentions(text, &id))
            .map(|(line, _)| *line)
    }
}

fn positive_action(text: &str) -> bool {
    let text = text.trim_start_matches([' ', '-', '|']);
    matches!(
        text.split_whitespace()
            .next()
            .map(|t| t.trim_end_matches('.')),
        Some("publish" | "deploy" | "release")
    ) || ["允许", "可以", "必须", "执行"]
        .iter()
        .any(|s| text.starts_with(s))
        || ["已批准", "生效", "继续", "允许", "可以", "授权"]
            .iter()
            .any(|s| text.contains(s))
        || text.split(|c: char| !c.is_ascii_alphabetic()).any(|word| {
            matches!(
                word,
                "approved"
                    | "authorized"
                    | "allowed"
                    | "required"
                    | "enable"
                    | "must"
                    | "active"
                    | "permitted"
            )
        })
}
