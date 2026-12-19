//! A bounded hint about potentially circular checks, never a verdict. No
//! commands, file names, output text or matched numbers enter the prompt.
use std::{collections::HashSet, sync::LazyLock};

use regex::Regex;

const MAX_TERMS: usize = 64;

// Deliberately recognize only simple script-emitting heredocs. A read, a
// diagnostic that merely prints a number, or an opaque binary isn't a writer.
static WRITE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?:^|&&|;)[ \t]*(?:cat\b[^;\n]*>|tee[ \t]+\S+)").unwrap());
static INTERPRETER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|&&|;)[ \t]*(?:\S*/)?(?:python[0-9.]*|node|perl|ruby|lua|(?:ba)?sh)(?:[ \t]+-[a-zA-Z]*)*[ \t]*$").unwrap()
});
static CHECK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b(?:assert|assert_eq|assertEqual|expect|cmp|diff)\b|==|!=").unwrap()
});
static HERE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?m)^[^\n]*?<<-?[ \t]*['"]?([A-Za-z_]\w*)['"]?[^\n]*\n"#).unwrap()
});
static NUMBER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:0x[0-9a-f_]+|0o[0-7_]+|0b[01_]+|[0-9][0-9_]*)\b").unwrap()
});

#[derive(Default)]
pub(super) struct Premises {
    inputs: HashSet<u64>,
    pub(super) pending: bool,
}

#[derive(serde::Deserialize)]
struct Command {
    cmd: String,
    #[serde(default)]
    service: bool,
}

// Only treat executable script bodies as checks. A here document may also
// contain quoted documentation, test fixtures or a search pattern.
fn script(cmd: &str) -> Option<(bool, &str)> {
    if let Some(doc) = HERE.captures(cmd) {
        let header = doc.get(0)?;
        let writing = WRITE.is_match(header.as_str());
        if !writing && !INTERPRETER.is_match(header.as_str().split_once("<<")?.0) {
            return None;
        }
        let body = &cmd[header.end()..];
        let mut end = 0;
        for line in body.split_inclusive('\n') {
            if line.trim() == &doc[1] {
                return Some((writing, &body[..end]));
            }
            end += line.len();
        }
        return None;
    }
    let (interpreter, code) = cmd.split_once(" -c ").or_else(|| cmd.split_once(" -e "))?;
    INTERPRETER
        .is_match(interpreter)
        .then_some((false, code.trim_matches(['\'', '"'])))
}

impl Premises {
    // Parallel siblings have no causal order. Promote new terms only after
    // comparing every check in this batch against earlier batches.
    pub(super) fn observe(&mut self, completed: &[&str]) {
        self.pending = false;
        let mut added = HashSet::new();
        for args in completed.iter().take(16) {
            if args.len() > 64 * 1024 {
                continue;
            }
            let Ok(Command {
                cmd,
                service: false,
            }) = serde_json::from_str(args)
            else {
                continue;
            };
            let Some((writing, body)) = script(&cmd) else {
                continue;
            };
            let lines = body
                .lines()
                .map(str::trim)
                .filter(|line| !line.starts_with(['#', '*']) && !line.starts_with("//"));
            if !writing && !lines.clone().any(|line| CHECK.is_match(line)) {
                continue;
            }
            for value in lines.flat_map(|line| terms(line, writing)).take(MAX_TERMS) {
                if writing && self.inputs.len() + added.len() < MAX_TERMS {
                    added.insert(value);
                } else if !writing && self.inputs.contains(&value) {
                    self.pending = true;
                    return;
                }
            }
        }
        self.inputs.extend(added);
    }
}

fn terms(line: &str, writing: bool) -> impl Iterator<Item = u64> + '_ {
    NUMBER.find_iter(line).filter_map(move |m| {
        let left = line[..m.start()].trim_end();
        let right = line[m.end()..].trim_start();
        let operators = ['+', '-', '*', '/', '%', '^'];
        let binding = writing && (left.ends_with('=') || left.ends_with(':'));
        if !binding && !left.ends_with(operators) && !right.starts_with(operators) {
            return None;
        }
        if left.ends_with('.') || right.starts_with('.') {
            return None;
        }
        let digits = m.as_str().replace('_', "").to_ascii_lowercase();
        let (radix, digits) = match digits.get(..2) {
            Some("0x") => (16, &digits[2..]),
            Some("0o") => (8, &digits[2..]),
            Some("0b") => (2, &digits[2..]),
            _ => (10, digits.as_str()),
        };
        u64::from_str_radix(digits, radix).ok().filter(|n| *n >= 10)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(cmd: &str) -> String {
        serde_json::json!({"cmd":cmd}).to_string()
    }

    #[test]
    fn only_a_later_comparison_reusing_a_transform_raises_the_hint() {
        let emit = command("cat <<'END' > rates\nconst rate = local ? 1 : 2_400;\nEND");
        let check = command("python3 - <<'PY'\nassert total == count * 0x960\nPY");
        let mut observation = Premises::default();
        observation.observe(&[&emit, &check]);
        assert!(!observation.pending);
        observation.observe(&[&emit]);
        for cmd in [
            "cat rates",
            "cat <<'TXT'\nassert total == count * 2400\nTXT",
            "grep -e 'assert total == count * 2400' rates",
            "python3 - <<'PY'\nprint(count * 2400)\nPY",
            "python3 - <<'PY'\nassert len(rows) == 2400\nPY",
            "python3 - <<'PY'\nassert total == count * 2401\nPY",
            "python3 - <<'PY'\nassert total == count * 2400.5\nPY",
            "python3 - <<'PY'\n# assert total == count * 2400\nPY",
        ] {
            observation.observe(&[&command(cmd)]);
            assert!(!observation.pending, "{cmd}");
        }
        observation.observe(&[&check]);
        assert!(observation.pending);
        observation.observe(&[&command("python -c 'assert total == count * 2400'")]);
        assert!(observation.pending);
    }

    #[test]
    fn no_signal_from_output_or_small_numbers_and_state_is_bounded() {
        let mut observation = Premises::default();
        let emit = command("tee scale <<'END'\ny = x * 2\nEND");
        let check = command("python3 - <<'PY'\nassert y == x * 2\nPY");
        observation.observe(&[&emit]);
        observation.observe(&[&check]);
        assert!(!observation.pending);
        for i in 10..160 {
            observation.observe(&[&command(&format!("tee scale <<'END'\ny = x * {i}\nEND"))]);
        }
        assert_eq!(observation.inputs.len(), MAX_TERMS);
    }
}
