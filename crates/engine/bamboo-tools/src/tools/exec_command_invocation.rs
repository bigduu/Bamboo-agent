//! The invocation recorded before an exec starts. Inspection never reopens its files.
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub const BACKGROUND_COMMAND_INVOCATION_KEY: &str = "background_exec_invocation";
pub const BACKGROUND_COMMAND_SUMMARY_KEY: &str = "background_exec_summary";
const MAX_SCRIPT_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundCommandKind {
    Command,
    Test,
    Script,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct BackgroundCommandSummary {
    pub kind: BackgroundCommandKind,
    pub name: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct BackgroundCommandScript {
    pub path: Option<String>,
    pub content: String,
    pub truncated: bool,
}

#[derive(Serialize, Deserialize)]
pub struct BackgroundCommandInvocation {
    pub summary: BackgroundCommandSummary,
    pub command: String,
    pub script: Option<BackgroundCommandScript>,
}

impl std::fmt::Debug for BackgroundCommandInvocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundCommandInvocation")
            .finish_non_exhaustive()
    }
}

fn name(path: &str) -> Option<&str> {
    let name = Path::new(path).file_name()?.to_str()?;
    (name.chars().count() <= 64
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '+' | ' ')))
    .then_some(name)
}

fn test_name(program: &str, args: &[String]) -> Option<String> {
    let first = args.first().map(String::as_str);
    let second = args.get(1).map(String::as_str);
    match (program, first, second) {
        ("cargo" | "go" | "dotnet", Some("test"), _) => Some(format!("{program} test")),
        ("cargo", Some("nextest"), Some("run")) => Some("cargo nextest run".into()),
        ("node", Some("--test"), _) => Some("node --test".into()),
        ("python" | "python3", Some("-m"), Some(suite @ ("pytest" | "unittest"))) => {
            Some(format!("{program} -m {suite}"))
        }
        ("npm" | "pnpm" | "yarn" | "bun", Some("test"), _) => Some(format!("{program} test")),
        ("npm" | "pnpm" | "yarn" | "bun", Some("run"), Some(task))
            if (task == "test" || task.starts_with("test:"))
                && task.len() <= 48
                && task
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-')) =>
        {
            Some(format!("{program} run {task}"))
        }
        ("npx" | "bunx", Some(suite @ ("jest" | "vitest")), _) => {
            Some(format!("{program} {suite}"))
        }
        ("npx" | "bunx", Some("playwright"), Some("test")) => {
            Some(format!("{program} playwright test"))
        }
        ("playwright", Some("test"), _) => Some("playwright test".into()),
        ("pytest" | "jest" | "vitest" | "ctest" | "rspec", _, _) => Some(program.into()),
        _ => None,
    }
}

fn script_path<'a>(program: &str, executable: &'a str, args: &'a [String]) -> Option<&'a str> {
    match program {
        "bash" | "sh" | "zsh" | "dash" | "ksh" | "fish" | "python" | "python3" | "node"
        | "ruby" | "perl" | "bun" => args
            .first()
            .map(String::as_str)
            .filter(|path| !path.starts_with('-')),
        "powershell" | "pwsh"
            if args
                .first()
                .is_some_and(|arg| arg.eq_ignore_ascii_case("-file")) =>
        {
            args.get(1).map(String::as_str)
        }
        _ if Path::new(executable).components().count() > 1
            && Path::new(executable)
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| {
                    matches!(
                        ext,
                        "sh" | "bash" | "zsh" | "fish" | "py" | "js" | "mjs" | "ps1" | "rb" | "pl"
                    )
                }) =>
        {
            Some(executable)
        }
        _ => None,
    }
}

/// A single-quoted literal is passed through by the native shell. The full
/// command is still recorded for expansions, wrappers, and composite input.
fn inline_script(command: &str) -> Option<(&str, &str, &str)> {
    let (program, rest) = command.split_once([' ', '\t'])?;
    let program = name(program)?;
    let (flag, rest) = rest.trim_start().split_once([' ', '\t'])?;
    if !matches!(
        (program, flag),
        ("bash" | "sh" | "zsh" | "dash" | "ksh", "-c" | "-lc")
            | ("python" | "python3", "-c")
            | ("ruby" | "perl", "-e")
            | ("node" | "bun", "-e" | "--eval")
    ) {
        return None;
    }
    let (source, rest) = rest.trim_start().strip_prefix('\'')?.split_once('\'')?;
    rest.trim().is_empty().then_some((program, flag, source))
}

fn literal_words(command: &str) -> Option<Vec<String>> {
    if command.chars().any(|c| {
        (c.is_control() && c != '\t')
            || matches!(
                c,
                '$' | '\x60'
                    | '|'
                    | '&'
                    | ';'
                    | '<'
                    | '>'
                    | '('
                    | ')'
                    | '{'
                    | '}'
                    | '*'
                    | '?'
                    | '['
                    | ']'
                    | '~'
            )
    }) {
        return None;
    }
    shlex::split(command)
}

fn snapshot_file(workspace: &Path, cwd: &Path, path: &str) -> Option<BackgroundCommandScript> {
    let workspace = workspace.canonicalize().ok()?;
    let full_path = cwd.join(path);
    let relative = full_path.strip_prefix(&workspace).ok()?;
    let dir = cap_std::fs::Dir::open_ambient_dir(&workspace, cap_std::ambient_authority()).ok()?;
    if !dir.metadata(relative).ok()?.is_file() {
        return None;
    }
    let mut options = cap_std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use cap_std::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = dir.open_with(relative, &options).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    file.take((MAX_SCRIPT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .ok()?;
    let truncated = bytes.len() > MAX_SCRIPT_BYTES;
    bytes.truncate(MAX_SCRIPT_BYTES);
    if bytes.contains(&0) {
        return None;
    }
    let content = match std::str::from_utf8(&bytes) {
        Ok(content) => content,
        Err(error) if truncated && error.error_len().is_none() => {
            std::str::from_utf8(&bytes[..error.valid_up_to()]).ok()?
        }
        Err(_) => return None,
    };
    Some(BackgroundCommandScript {
        path: Some(path.to_owned()),
        content: content.to_owned(),
        truncated,
    })
}

impl BackgroundCommandInvocation {
    pub(super) async fn capture(command: &str, cwd: &Path, workspace: Option<PathBuf>) -> Self {
        let mut invocation = Self {
            command: command.to_owned(),
            summary: BackgroundCommandSummary {
                kind: BackgroundCommandKind::Command,
                name: None,
            },
            script: None,
        };
        let text = command.trim();
        if let Some((program, flag, content)) = inline_script(text) {
            invocation.summary.kind = BackgroundCommandKind::Script;
            invocation.summary.name = Some(format!("{program} {flag}"));
            invocation.script = Some(BackgroundCommandScript {
                path: None,
                content: content.to_owned(),
                truncated: false,
            });
            return invocation;
        }
        let Some(words) = literal_words(text) else {
            return invocation;
        };
        let Some((executable, args)) = words.split_first() else {
            return invocation;
        };
        let Some(program) = name(executable) else {
            return invocation;
        };
        if let Some(label) = test_name(program, args) {
            invocation.summary.kind = BackgroundCommandKind::Test;
            invocation.summary.name = Some(label);
        } else if let Some(path) = script_path(program, executable, args) {
            invocation.summary.kind = BackgroundCommandKind::Script;
            invocation.summary.name = name(path).map(str::to_owned);
            if let Some(workspace) = workspace {
                let cwd = cwd.to_path_buf();
                let path = path.to_owned();
                invocation.script =
                    tokio::task::spawn_blocking(move || snapshot_file(&workspace, &cwd, &path))
                        .await
                        .ok()
                        .flatten();
            }
        } else {
            invocation.summary.name = Some(program.into());
        }
        invocation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn classifies_tests_without_treating_arguments_as_activity() {
        let cwd = Path::new(".");
        let test =
            BackgroundCommandInvocation::capture("npm run test:unit -- --quiet", cwd, None).await;
        assert_eq!(test.command, "npm run test:unit -- --quiet");
        assert_eq!(test.summary.kind, BackgroundCommandKind::Test);
        assert_eq!(test.summary.name.as_deref(), Some("npm run test:unit"));
        let echo = BackgroundCommandInvocation::capture("printf 'cargo test'", cwd, None).await;
        assert_eq!(echo.summary.kind, BackgroundCommandKind::Command);
        assert_eq!(echo.summary.name.as_deref(), Some("printf"));
    }

    #[tokio::test]
    async fn captures_the_literal_inline_script_as_sent_to_the_interpreter() {
        let command = "bash -c 'set -e\nprintf \"%s\" \"$HOME\"'";
        let result = BackgroundCommandInvocation::capture(command, Path::new("."), None).await;
        assert_eq!(result.command, command);
        assert_eq!(result.summary.kind, BackgroundCommandKind::Script);
        let script = result.script.unwrap();
        assert!(script.path.is_none());
        assert_eq!(script.content, "set -e\nprintf \"%s\" \"$HOME\"");
    }

    #[tokio::test]
    async fn retains_the_script_from_launch_even_when_the_workspace_file_changes() {
        let workspace = tempfile::tempdir().unwrap();
        let cwd = workspace.path().canonicalize().unwrap();
        let path = cwd.join("run checks.sh");
        std::fs::write(&path, "printf 'from the launched script'\n").unwrap();
        let result =
            BackgroundCommandInvocation::capture("bash './run checks.sh'", &cwd, Some(cwd.clone()))
                .await;
        std::fs::write(path, "printf 'a later edit'\n").unwrap();
        assert_eq!(result.summary.kind, BackgroundCommandKind::Script);
        assert_eq!(result.summary.name.as_deref(), Some("run checks.sh"));
        let script = result.script.unwrap();
        assert_eq!(script.path.as_deref(), Some("./run checks.sh"));
        assert_eq!(script.content, "printf 'from the launched script'\n");
        assert!(!script.truncated);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn does_not_capture_sources_outside_the_registered_workspace() {
        let parent = tempfile::tempdir().unwrap();
        let cwd = parent.path().canonicalize().unwrap().join("project");
        std::fs::create_dir(&cwd).unwrap();
        std::fs::write(cwd.join("../private.sh"), "private").unwrap();
        std::os::unix::fs::symlink("../private.sh", cwd.join("link.sh")).unwrap();
        for command in ["bash ../private.sh", "bash ./link.sh"] {
            let result =
                BackgroundCommandInvocation::capture(command, &cwd, Some(cwd.clone())).await;
            assert_eq!(result.summary.kind, BackgroundCommandKind::Script);
            assert!(result.script.is_none());
        }
    }
}
