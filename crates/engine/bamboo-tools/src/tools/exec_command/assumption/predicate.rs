//! Infer a predicate from a single literal command before launch. The exit
//! status describes only this invocation under the utility's usual semantics.
//! We cannot establish executable identity, file aliasing or independence.
//! Never evaluate a shell expression or resolve a path to make a claim.

use std::path::{Component, Path};

pub(in crate::tools::exec_command) fn infer(cmd: &str) -> Option<&'static str> {
    // shlex splits words, but does not rule out expansions or operators.
    // Intentionally decline metacharacters even inside quoted arguments.
    if cmd.len() > 4096
        || cmd
            .chars()
            .any(|c| (c.is_control() && c != '\t') || "$\x60|&;<>()[{}]*?~#!\\".contains(c))
    {
        return None;
    }
    let words = shlex::split(cmd)?;
    let args: Vec<_> = words.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["test", flag, path] if operand(path) && !path.starts_with('-') => match *flag {
            "-f" => Some("file_exists"),
            "-s" => Some("file_nonempty"),
            "-d" => Some("directory_exists"),
            _ => None,
        },
        ["cmp", rest @ ..] => comparison(rest, &["-s", "--silent", "--quiet"]),
        ["diff", rest @ ..] => comparison(rest, &["-q", "--brief", "-u", "--unified"]),
        ["grep", rest @ ..] => {
            let [pattern, path] = pair(
                rest,
                &[
                    "-q",
                    "--quiet",
                    "-F",
                    "--fixed-strings",
                    "-Fq",
                    "-qF",
                    "-E",
                    "-Eq",
                    "-qE",
                ],
            )?;
            (!pattern.trim().is_empty() && operand(path)).then_some("pattern_present")
        }
        ["git", "diff", rest @ ..] => change_free(rest).then_some("change_free"),
        _ => None,
    }
}

fn operand(word: &str) -> bool {
    !word.trim().is_empty() && word != "-"
}

// Accept at most one known option, then exactly two operands. Do not
// let option permutation reinterpret a late operand or consume stdin.
fn pair<'a>(args: &[&'a str], options: &[&str]) -> Option<[&'a str; 2]> {
    let args = match args {
        [flag, rest @ ..] if options.contains(flag) => rest,
        _ => args,
    };
    match args {
        ["--", a, b] => Some([a, b]),
        [a, b] if !a.starts_with('-') && !b.starts_with('-') => Some([a, b]),
        _ => None,
    }
}

fn comparison(args: &[&str], options: &[&str]) -> Option<&'static str> {
    let [left, right] = pair(args, options)?;
    let file = |s: &str| {
        let path = Path::new(s);
        operand(s)
            && !s.ends_with('/')
            && !s.ends_with("/.")
            && path.file_name().is_some()
            && !path.components().any(|c| c == Component::ParentDir)
    };
    // Reject syntactic self-comparisons including ./foo and a//b.
    fn normalize(s: &str) -> impl Iterator<Item = Component<'_>> {
        Path::new(s)
            .components()
            .filter(|c| *c != Component::CurDir)
    }
    (file(left) && file(right) && !normalize(left).eq(normalize(right))).then_some("files_equal")
}

fn change_free(args: &[&str]) -> bool {
    // Plain git diff can exit successfully with differences.
    let args = match args {
        ["--quiet" | "--exit-code", rest @ ..] => match rest {
            ["--cached" | "--staged", paths @ ..] => paths,
            _ => rest,
        },
        ["--cached" | "--staged", "--quiet" | "--exit-code", rest @ ..] => rest,
        _ => return false,
    };
    match args {
        [] => true,
        ["--", paths @ ..] => paths.iter().all(|p| operand(p) && !p.starts_with(':')),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::infer;

    #[test]
    fn recognizes_only_the_specific_predicate() {
        for (cmd, expected) in [
            ("test -f 'with spaces'", "file_exists"),
            ("test -s \"foo/本次输出\"", "file_nonempty"),
            ("test -d /tmp/subdir", "directory_exists"),
            ("cmp -s 'ref file' ./out", "files_equal"),
            ("diff -u -- before -after", "files_equal"),
            ("grep -Fq 'two words' report.txt", "pattern_present"),
            ("grep --quiet -- -prefix log", "pattern_present"),
            ("git diff --exit-code", "change_free"),
            ("git diff --cached --quiet -- one two", "change_free"),
        ] {
            assert_eq!(infer(cmd), Some(expected), "{cmd}");
        }
    }

    #[test]
    fn does_not_infer_from_shell_syntax_or_masked_status() {
        for cmd in [
            "cmp a b || true",
            "cmp a b && true",
            "cmp a b; false",
            "cmp a b\ntrue",
            "cmp a b | cat",
            "cmp a b &",
            "cmp a b # comment",
            "cmp a 2>/dev/null",
            "cmp a <(cat b)",
            "test -s $name",
            "test -s \"$(pwd)\"",
            "test -s \u{60}pwd\u{60}",
            "test -s *.txt",
            "test -s ~",
            "test -s 'unclosed",
            "test -s a\0",
            "echo cmp a b",
            "if cmp a b; then true; fi",
            "sudo cmp a b",
            "env git diff --quiet",
        ] {
            assert_eq!(infer(cmd), None, "{cmd}");
        }
    }

    #[test]
    fn rejects_trivial_or_ambiguous_operands_and_changed_meanings() {
        for cmd in [
            "test -e path",
            "test -f ''",
            "test -f one -a -s two",
            "cmp x ./x",
            "cmp ./one/two one//./two",
            "cmp a/../b b",
            "cmp -n 0 a b",
            "cmp - x",
            "cmp a b 0",
            "diff -w a b",
            "diff -q dir/ dir2/",
            "grep -v foo log",
            "grep '' log",
            "grep -q foo",
            "grep -q foo a b",
            "grep -q foo -",
            "grep --unknown foo log",
            "git diff",
            "git diff --check",
            "git diff --quiet --ignore-all-space",
            "git diff --quiet HEAD HEAD",
            "git diff --exit-code --no-index a b",
        ] {
            assert_eq!(infer(cmd), None, "{cmd}");
        }
        assert_eq!(infer(&format!("test -s {}", "x".repeat(4096))), None);
    }
}
