use super::{procedure, Check, CHECKS};
use bamboo_memory::memory_store::{Lesson, MemoryScope, MemoryStore};

// Keep the original procedure identity and triggers so existing feedback,
// corrections and failure counts continue to apply to the same lesson.
fn native_check(item: &Lesson) -> Option<Check> {
    let command = item.title.strip_prefix("Project check: ")?;
    let check = CHECKS.iter().copied().find(|check| check.0 == command)?;
    (item.content.trim() == procedure(check).content).then_some(check)
}

pub(in crate::runtime::runner) struct LessonQuery {
    original: String,
    checks: Vec<Check>,
}

impl LessonQuery {
    pub(in crate::runtime::runner) fn new(query: &str) -> Self {
        let original: String = query.chars().take(512).collect();
        let checks = requested_checks(&original);
        Self { original, checks }
    }

    pub(in crate::runtime::runner) async fn recall(
        &self,
        store: &MemoryStore,
        scope: MemoryScope,
    ) -> std::io::Result<Vec<Lesson>> {
        let mut items = store.recall_lessons(scope, &self.original).await?;
        let mut missing = self.checks.clone();
        items.retain(|item| match native_check(item) {
            None => true,
            Some(check) => {
                let relevant = self.checks.contains(&check);
                if relevant {
                    missing.retain(|other| other.1 != check.1);
                }
                relevant
            }
        });
        // Paraphrases need a lexical bridge. Only take canonical check
        // procedures from the extra lookup, never unrelated lessons that
        // happened to match a generated search term.
        if !missing.is_empty() {
            let terms = missing
                .iter()
                .map(|check| check.0)
                .collect::<Vec<_>>()
                .join(" ");
            for item in store.recall_lessons(scope, &terms).await? {
                if native_check(&item).is_some_and(|check| missing.contains(&check))
                    && !items.iter().any(|seen| seen.id == item.id)
                {
                    items.push(item);
                }
            }
        }
        Ok(items)
    }
}

fn requested_checks(query: &str) -> Vec<Check> {
    let lower = query.to_ascii_lowercase().replace('’', "'");
    // A negated list can span commas and newlines. Start a new request
    // only at an explicit contrast, and exclude a trailing "without" clause.
    let mut checks = Vec::new();
    for clause in lower.split(" but ").flat_map(|part| part.split('但')) {
        let included = clause.split(" without ").next().unwrap_or_default();
        for check in checks_in_clause(included) {
            if !checks.contains(&check) {
                checks.push(check);
            }
        }
    }
    checks
}

fn checks_in_clause(lower: &str) -> Vec<Check> {
    let direct = lower.trim().trim_matches('`');
    if let Some(check) = CHECKS.iter().find(|check| check.0 == direct) {
        return vec![*check];
    }

    let words: Vec<_> = lower
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '\'')
        .filter(|s| !s.is_empty())
        .collect();
    let word = |terms: &[&str]| words.iter().any(|w| terms.contains(w));
    let phrase = |terms: &[&str]| terms.iter().any(|s| lower.contains(s));

    // A mention in prose or a data-generation request isn't an instruction
    // to run a check. Abstain on conflicting or negative instructions.
    if word(&[
        "don't", "dont", "not", "never", "skip", "without", "avoid", "explain", "describe",
        "define", "design", "generate",
    ]) || phrase(&[
        "no need",
        "不要",
        "不用",
        "不跑",
        "不执行",
        "别运行",
        "别检查",
        "别跑",
        "别测",
        "别执行",
        "无需",
        "不需要",
        "跳过",
        "解释",
        "生成",
        "测试数据",
        "测试文档",
        "a/b",
        "test data",
        "test report",
        "test results",
        "test plan",
        "测试报告",
        "测试结果",
        "测试计划",
        "what does",
        "how does",
        "what is",
        "meaning of",
        "date format",
        "time format",
    ]) {
        return Vec::new();
    }

    let action = direct == "go test"
        || direct == "npm run test"
        || direct == "pnpm run test"
        || word(&["run", "execute", "verify", "check", "validate", "rerun"])
        || phrase(&[
            "跑",
            "运行",
            "执行",
            "验证",
            "检查",
            "确认",
            "看看",
            "测一下",
        ]);
    let testing = word(&["test", "tests", "pytest", "regression", "regressions"])
        || phrase(&["测试", "回归", "测一下"]);
    let formatting = word(&["rustfmt", "fmt"])
        || phrase(&["代码排版", "代码格式", "格式检查"])
        || (word(&["format", "formatting"]) && word(&["rust", "code", "cargo"]));
    let compiling =
        (word(&["cargo"]) && phrase(&["cargo check"])) || phrase(&["编译检查", "检查编译"]);
    let tools = [
        ("cargo", word(&["rust", "cargo", "rustfmt"])),
        ("npm", word(&["npm"])),
        ("pnpm", word(&["pnpm"])),
        (
            "go",
            word(&["golang"]) || (word(&["go"]) && phrase(&["go test", "go 单元测试"])),
        ),
        ("pytest", word(&["python", "pytest"])),
    ];
    // A named, unsupported tool must not fall back to an unrelated
    // project's check just because both commands use the word "test".
    let specified = tools.iter().any(|(_, selected)| *selected)
        || word(&[
            "yarn", "bun", "deno", "mvn", "maven", "gradle", "dotnet", "jest", "vitest",
        ]);
    let locked = word(&["locked"]);
    CHECKS
        .iter()
        .copied()
        .filter(|&(cmd, family, _)| {
            let target = match family {
                "test" => testing,
                "format" => formatting,
                "cargo check" => compiling,
                _ => false,
            };
            action
                && target
                && (!specified
                    || tools.iter().any(|(tool, selected)| {
                        *selected && cmd.split_whitespace().any(|part| part == *tool)
                    }))
                && (!locked || cmd.ends_with("--locked"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_commands_and_package_names_do_not_match_substrings() {
        for &check in CHECKS {
            assert_eq!(requested_checks(check.0), [check]);
        }
        for (query, command) in [
            ("run cargo test --locked", "cargo test --locked"),
            ("npm run test", "npm test"),
            ("pnpm run test", "pnpm test"),
            ("go test", "go test ./..."),
        ] {
            assert_eq!(
                requested_checks(query)
                    .iter()
                    .map(|check| check.0)
                    .collect::<Vec<_>>(),
                [command]
            );
        }
        for query in [
            "what does cargo check mean?",
            "看看测试报告",
            "check the test dataset",
            "No need to run cargo test",
            "不要运行以下命令：\ncargo test",
            "Do not run cargo test, npm test",
            "Do not run the following:\ncargo test\nnpm test",
            "别运行测试",
            "run yarn test",
            "run bun test",
        ] {
            assert!(requested_checks(query).is_empty());
        }
    }
}
