use async_trait::async_trait;
use bamboo_agent_core::{Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use globset::{GlobBuilder, GlobSetBuilder};
use serde::Deserialize;
use std::path::{Component, Path, PathBuf};
use tokio_util::sync::CancellationToken;

use super::{parameter_schema, search_traversal, workspace_state};

const DEFAULT_GLOB_MATCHES: usize = 100;
const MAX_GLOB_MATCHES: usize = 200;
const MAX_GLOB_SCANNED_FILES: usize = 50_000;
const SEARCH_SCOPE_TOO_BROAD_ERROR: &str =
    "Search scope too broad. Add path/glob/type or reduce pattern.";

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[schemars(deny_unknown_fields)]
struct GlobArgs {
    /// The glob pattern to match files against (for example **/*.rs or src/**/*.ts)
    pattern: String,
    /// The directory to search in. Omit to use the current workspace root.
    #[serde(default)]
    #[schemars(with = "String", skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    /// Maximum number of returned matches (default 100, hard cap 200). Use a smaller limit for broad searches.
    #[serde(default)]
    #[schemars(
        schema_with = "parameter_schema::number",
        skip_serializing_if = "Option::is_none"
    )]
    limit: Option<usize>,
    /// Include gitignored files. Requires an explicit path; scan/result limits and fixed directory exclusions still apply.
    #[serde(default)]
    include_ignored: bool,
}

pub struct GlobTool;

fn literal_search_directory(pattern: &str, root: &Path) -> Option<PathBuf> {
    // Only complete components before the first metacharacter are required.
    let literal = pattern.split(['*', '?', '[', '{', '\\']).next()?;
    let (prefix, _) = literal.rsplit_once('/')?;
    let directory = Path::new(prefix);
    // These relative patterns can only match the relative form of a path
    // from an absolute root. Globset can match lossy path strings.
    if !root.is_absolute()
        || prefix.is_empty()
        || prefix.contains('\u{FFFD}')
        || !directory
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
    {
        return None;
    }
    Some(root.join(directory))
}

impl GlobTool {
    pub fn new() -> Self {
        Self
    }

    fn is_unbounded_pattern(pattern: &str) -> bool {
        let normalized = pattern.trim().replace('\\', "/");
        matches!(
            normalized.as_str(),
            "*" | "**" | "**/*" | "**/**" | "./**/*" | ".//**/*"
        )
    }
}

impl GlobTool {
    fn scan(
        parsed: GlobArgs,
        session_id: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<ToolOutcome, ToolError> {
        let default_root = workspace_state::workspace_or_process_cwd(session_id);
        let root = parsed
            .path
            .as_ref()
            .map(|value| {
                let path = PathBuf::from(value);
                if path.is_absolute() {
                    path
                } else {
                    default_root.join(path)
                }
            })
            .unwrap_or(default_root);

        if !root.is_dir() {
            return Err(ToolError::Execution(format!(
                "Search path is not a directory: {}",
                root.display()
            )));
        }

        let limit = parsed
            .limit
            .unwrap_or(DEFAULT_GLOB_MATCHES)
            .clamp(1, MAX_GLOB_MATCHES);

        let mut glob_builder = GlobSetBuilder::new();
        let pattern = parsed.pattern.trim();
        let glob = GlobBuilder::new(pattern)
            .literal_separator(false)
            .build()
            .map_err(|e| ToolError::InvalidArguments(format!("Invalid glob pattern: {}", e)))?;
        glob_builder.add(glob);
        let glob_set = glob_builder
            .build()
            .map_err(|e| ToolError::Execution(format!("Failed to compile glob: {}", e)))?;

        let mut matches: Vec<(String, u64)> = Vec::new();
        let mut total_matches = 0usize;
        let mut scanned_files = 0usize;
        let mut scan_truncated = false;

        let entries = if let Some(directory) = literal_search_directory(pattern, &root) {
            let cancellation = cancel.clone();
            // Keep the original walk root so ancestor ignore rules still apply.
            search_traversal::walk_filtered(&root, parsed.include_ignored, move |path| {
                cancellation.is_cancelled()
                    || path.starts_with(&directory)
                    || directory.starts_with(path)
            })
        } else {
            search_traversal::walk(&root, parsed.include_ignored)
        };
        for entry in entries {
            if cancel.is_cancelled() {
                return Err(ToolError::Execution("Glob cancelled".into()));
            }
            let Ok(entry) = entry else { continue };
            if !entry.file_type().is_some_and(|kind| kind.is_file()) {
                continue;
            }

            scanned_files += 1;
            if scanned_files > MAX_GLOB_SCANNED_FILES {
                scan_truncated = true;
                break;
            }

            let path = entry.path();
            let relative = path.strip_prefix(&root).unwrap_or(path);
            if !glob_set.is_match(relative) && !glob_set.is_match(path) {
                continue;
            }

            total_matches += 1;
            let modified = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs())
                .unwrap_or(0);
            matches.push((
                bamboo_config::paths::path_to_display_string(Path::new(path)),
                modified,
            ));
        }

        if cancel.is_cancelled() {
            return Err(ToolError::Execution("Glob cancelled".into()));
        }
        matches.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut result_lines: Vec<String> = matches
            .into_iter()
            .take(limit)
            .map(|(path, _)| path)
            .collect();

        if total_matches > limit {
            result_lines.push(format!(
                "[TRUNCATED] Showing first {limit} matches (matched {total_matches}). Refine pattern/path and retry."
            ));
        }

        if scan_truncated {
            result_lines.push(format!(
                "[PARTIAL] Stopped after scanning {} files. Narrow path/pattern to improve results.",
                MAX_GLOB_SCANNED_FILES
            ));
        }

        Ok(ToolOutcome::Completed(ToolResult {
            success: true,
            result: result_lines.join("\n"),
            display_preference: Some("Collapsible".to_string()),
            images: Vec::new(),
        }))
    }
}

impl Default for GlobTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for GlobTool {
    fn name(&self) -> &str {
        "Glob"
    }

    fn description(&self) -> &str {
        "Fast file pattern matching tool. Directory searches respect repository .gitignore rules, including parent rules up to the Git root; non-repository searches do not apply ignore rules. Hidden files remain visible; global Git ignores, .ignore and .git/info/exclude are not applied. Use it to find candidate files before deeper Read or Grep steps. Avoid unbounded root patterns without narrowing path or pattern."
    }

    fn classify(&self, _args: &serde_json::Value) -> ToolClass {
        ToolClass::READONLY_PARALLEL
    }

    fn parameters_schema(&self) -> serde_json::Value {
        parameter_schema::for_arguments::<GlobArgs>()
    }

    async fn invoke(
        &self,
        args: serde_json::Value,
        ctx: ToolCtx,
    ) -> Result<ToolOutcome, ToolError> {
        let parsed: GlobArgs = serde_json::from_value(args)
            .map_err(|e| ToolError::InvalidArguments(format!("Invalid Glob args: {}", e)))?;

        if parsed.include_ignored && parsed.path.is_none() {
            return Err(ToolError::InvalidArguments(
                "include_ignored requires an explicit path.".to_string(),
            ));
        }

        if parsed.path.is_none() && Self::is_unbounded_pattern(&parsed.pattern) {
            return Err(ToolError::InvalidArguments(
                SEARCH_SCOPE_TOO_BROAD_ERROR.to_string(),
            ));
        }

        let session_id = ctx.session_id().map(str::to_owned);
        let permit = search_traversal::SearchPermit::directory().await;
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            Self::scan(parsed, session_id.as_deref(), &cancel)
        })
        .await
        .map_err(|error| ToolError::Execution(format!("Glob worker failed: {error}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::{GlobArgs, GlobTool};
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use serde_json::json;

    #[test]
    fn glob_args_preserve_optional_defaults_and_unknown_fields() {
        for args in [
            json!({"pattern": "**/*.rs"}),
            json!({
                "pattern": "**/*.rs",
                "path": null,
                "limit": null,
                "unknown": true
            }),
        ] {
            let parsed: GlobArgs = serde_json::from_value(args).unwrap();
            assert_eq!(parsed.pattern, "**/*.rs");
            assert_eq!(parsed.path, None);
            assert_eq!(parsed.limit, None);
            assert!(!parsed.include_ignored);
        }
    }

    #[test]
    fn glob_args_preserve_invalid_argument_rejection() {
        for invalid in [json!(-1), json!(1.5), json!("1"), json!(true)] {
            assert!(serde_json::from_value::<GlobArgs>(json!({
                "pattern": "**/*.rs",
                "limit": invalid
            }))
            .is_err());
        }
        for invalid in [json!(null), json!(0), json!("false")] {
            assert!(serde_json::from_value::<GlobArgs>(json!({
                "pattern": "**/*.rs",
                "include_ignored": invalid
            }))
            .is_err());
        }
        for args in [
            json!({}),
            json!({"pattern": null}),
            json!({"pattern": "**/*.rs", "path": 1}),
        ] {
            assert!(serde_json::from_value::<GlobArgs>(args).is_err());
        }
    }

    fn result_lines(result: &bamboo_agent_core::ToolResult) -> Vec<&str> {
        result
            .result
            .lines()
            .filter(|line| !line.is_empty())
            .collect()
    }

    #[tokio::test]
    #[ignore = "manual benchmark for directory-scoped Glob requests"]
    async fn benchmark_glob_directory_prefix() {
        use std::path::Path;
        use std::time::Instant;

        async fn measure(label: &str, root: &Path, pattern: &str, expected: usize) {
            const SAMPLES: usize = 40;
            let tool = GlobTool::new();
            let args = json!({"pattern": pattern, "path": root});
            let mut samples = Vec::with_capacity(SAMPLES);
            for iteration in 0..=SAMPLES {
                let args = args.clone();
                let started = Instant::now();
                let outcome = tool
                    .invoke(args, ToolCtx::none("glob-benchmark"))
                    .await
                    .unwrap();
                let elapsed = started.elapsed();
                let ToolOutcome::Completed(result) = outcome else {
                    panic!("expected Completed");
                };
                let lines = result_lines(&result);
                assert_eq!(lines.len(), expected);
                assert!(lines.iter().all(|path| path.ends_with(".rs")));
                if iteration > 0 {
                    samples.push(elapsed);
                }
            }
            samples.sort_unstable();
            let p50 = samples[(SAMPLES - 1) / 2].as_micros();
            let p95 = samples[(SAMPLES * 95).div_ceil(100) - 1].as_micros();
            println!("BENCH glob workload={label} matches={expected} p50_us={p50} p95_us={p95}");
        }

        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(3)
            .unwrap();
        measure(
            "bamboo-scoped",
            root,
            "crates/engine/bamboo-tools/src/tools/grep/**/thread_cpu.rs",
            1,
        )
        .await;
        measure("bamboo-anywhere", root, "**/grep/thread_cpu.rs", 1).await;

        for files in [1_000, 10_000, 40_000] {
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join(".git")).unwrap();
            let selected = root.path().join("services/api/src/routes");
            std::fs::create_dir_all(&selected).unwrap();
            for index in 0..12 {
                std::fs::File::create(selected.join(format!("route-{index}.rs"))).unwrap();
            }
            for group in 0..files / 50 {
                let folder = root.path().join(format!("packages/pkg-{group:03}/src"));
                std::fs::create_dir_all(&folder).unwrap();
                for index in 0..50 {
                    std::fs::File::create(folder.join(format!("module-{index}.rs"))).unwrap();
                }
            }
            measure(
                &format!("monorepo-{files}"),
                root.path(),
                "services/api/src/**/*.rs",
                12,
            )
            .await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn glob_keeps_the_runtime_responsive_and_can_cancel_a_blocked_walk() {
        use super::search_traversal::discovery_test::pause_next_discovery;

        let dir = tempfile::tempdir().unwrap();
        let (started, release) = pause_next_discovery(dir.path());
        let args = json!({"pattern": "src/**/*.rs", "path": dir.path()});
        let search =
            tokio::spawn(async move { GlobTool::new().invoke(args, ToolCtx::none("t")).await });
        started.await.unwrap();
        tokio::task::yield_now().await;
        assert!(!search.is_finished());
        search.abort();
        assert!(search.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
    }

    #[tokio::test]
    async fn glob_rejects_unbounded_default_root_pattern() {
        let tool = GlobTool::new();
        let error = tool
            .invoke(
                json!({
                    "pattern": "**/*"
                }),
                ToolCtx::none("t"),
            )
            .await
            .expect_err("unbounded root glob should fail");
        assert!(error
            .to_string()
            .contains(super::SEARCH_SCOPE_TOO_BROAD_ERROR));
    }

    #[tokio::test]
    async fn glob_keeps_ignore_rules_and_matches_within_a_literal_directory() {
        let worktree = tempfile::tempdir().unwrap();
        let root = worktree.path();
        std::fs::create_dir(root.join(".git")).unwrap();
        for (name, content) in [
            (".gitignore", "src/api/*.rs\nsrc/blocked/\n"),
            (
                "src/api/.gitignore",
                "!keep.rs\n!.hidden.rs\nnested/skip.rs\n",
            ),
            ("src/api/ignored.rs", ""),
            ("src/api/keep.rs", ""),
            ("src/api/.hidden.rs", ""),
            ("src/api/nested/keep.rs", ""),
            ("src/api/nested/skip.rs", ""),
            ("src/api/target/build.rs", ""),
            ("src/api-other/other.rs", ""),
            ("src/blocked/hidden.rs", ""),
            ("资料/src/guide.rs", ""),
        ] {
            let path = root.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(root.join("src/api-other"), root.join("src/api/linked"))
            .unwrap();

        let visible = [
            "src/api/.hidden.rs",
            "src/api/keep.rs",
            "src/api/nested/keep.rs",
        ];
        let all = [
            "src/api/.hidden.rs",
            "src/api/ignored.rs",
            "src/api/keep.rs",
            "src/api/nested/keep.rs",
            "src/api/nested/skip.rs",
        ];
        let tool = GlobTool::new();
        for (pattern, include_ignored, expected) in [
            ("src/api/**/*.rs", false, visible.as_slice()),
            ("src/api/**/*.rs", true, all.as_slice()),
            ("src/{api,missing}/**/*.rs", false, visible.as_slice()),
            ("**/api/**/*.rs", false, visible.as_slice()),
            ("src/blocked/**/*.rs", false, &[]),
            ("src/api/linked/**/*.rs", false, &[]),
            ("src/api/target/**/*.rs", true, &[]),
            ("资料/**/*.rs", false, &["资料/src/guide.rs"]),
        ] {
            let ToolOutcome::Completed(result) = tool
                .invoke(
                    json!({"path": root, "pattern": pattern, "include_ignored": include_ignored}),
                    ToolCtx::none("t"),
                )
                .await
                .unwrap()
            else {
                panic!("expected Completed");
            };
            let root = bamboo_config::paths::path_to_display_string(root);
            let mut paths: Vec<_> = result_lines(&result)
                .into_iter()
                .map(|name| {
                    std::path::Path::new(name)
                        .strip_prefix(&root)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/")
                })
                .collect();
            paths.sort_unstable();
            assert_eq!(
                paths, expected,
                "{pattern}, include_ignored={include_ignored}"
            );
        }
    }

    #[tokio::test]
    async fn glob_truncates_to_max_matches_with_notice() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(".git")).unwrap();
        tokio::fs::write(dir.path().join(".gitignore"), "*.txt\n")
            .await
            .unwrap();
        for idx in 0..520 {
            let file = dir.path().join(format!("f-{idx}.txt"));
            tokio::fs::write(file, "x").await.unwrap();
        }

        let tool = GlobTool::new();
        let out = tool
            .invoke(
                json!({
                    "pattern": "**/*.txt",
                    "path": dir.path(),
                    "limit": 120,
                    "include_ignored": true
                }),
                ToolCtx::none("t"),
            )
            .await
            .unwrap();
        let ToolOutcome::Completed(result) = out else {
            panic!("expected Completed")
        };

        let lines = result_lines(&result);
        assert_eq!(lines.len(), 121);
        assert!(lines
            .last()
            .copied()
            .unwrap_or_default()
            .contains("[TRUNCATED]"));
    }

    #[tokio::test]
    async fn glob_keeps_modification_time_order_and_name_tie_breaking() {
        let dir = tempfile::tempdir().unwrap();
        let older = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let newer = older + std::time::Duration::from_secs(20);
        for (name, time) in [
            ("z-old.txt", older),
            ("b-new.txt", newer),
            ("a-new.txt", newer),
        ] {
            let file = std::fs::File::create(dir.path().join(name)).unwrap();
            file.set_modified(time).unwrap();
        }

        let ToolOutcome::Completed(result) = GlobTool::new()
            .invoke(
                json!({"pattern": "*.txt", "path": dir.path()}),
                ToolCtx::none("t"),
            )
            .await
            .unwrap()
        else {
            panic!("expected Completed")
        };
        let names: Vec<_> = result_lines(&result)
            .into_iter()
            .map(|path| {
                std::path::Path::new(path)
                    .file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
            })
            .collect();
        assert_eq!(names, ["a-new.txt", "b-new.txt", "z-old.txt"]);
    }

    #[tokio::test]
    async fn glob_skips_heavy_default_directories() {
        let dir = tempfile::tempdir().unwrap();
        let kept = dir.path().join("src").join("keep.txt");
        let skipped = dir.path().join("node_modules").join("skip.txt");
        let worktree = dir
            .path()
            .join(".bamboo/worktree/child")
            .join("duplicate.txt");
        tokio::fs::create_dir_all(kept.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::create_dir_all(skipped.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::create_dir_all(worktree.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&kept, "ok").await.unwrap();
        tokio::fs::write(&skipped, "skip").await.unwrap();
        tokio::fs::write(&worktree, "duplicate").await.unwrap();

        let tool = GlobTool::new();
        let out = tool
            .invoke(
                json!({
                    "pattern": "**/*.txt",
                    "path": dir.path(),
                    "limit": 50
                }),
                ToolCtx::none("t"),
            )
            .await
            .unwrap();
        let ToolOutcome::Completed(result) = out else {
            panic!("expected Completed")
        };

        assert!(result.result.contains("keep.txt"));
        assert!(!result.result.contains("node_modules"));
        assert!(!result.result.contains("duplicate.txt"));
    }
}
