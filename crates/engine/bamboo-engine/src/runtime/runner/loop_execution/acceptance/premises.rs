//! A bounded hint about potentially circular checks, never a verdict. No
//! commands, file names, output text or matched numbers enter the prompt.
//! Compare fresh foreground receipts across batches in this loop only.
//! Common literals may coincide and opaque scripts can hide shared rules.
//! The root can claim one inline reminder per invocation without replaying
//! work, disabling tools, or scheduling another generation.
use std::{collections::HashMap, sync::LazyLock};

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
    // True if the value appeared in a rule, even if also passed to a call.
    inputs: HashMap<u64, bool>,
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
        let mut added = HashMap::new();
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
            for (value, rule) in lines.flat_map(terms).take(MAX_TERMS) {
                if writing {
                    if self.inputs.len() + added.len() < MAX_TERMS
                        || self.inputs.contains_key(&value)
                    {
                        *added.entry(value).or_insert(false) |= rule;
                    }
                } else if self.inputs.get(&value).is_some_and(|prior| rule || *prior) {
                    self.pending = true;
                    return;
                }
            }
        }
        for (value, rule) in added {
            *self.inputs.entry(value).or_default() |= rule;
        }
    }
}

// A literal passed to a call is weak evidence. Require a binding or arithmetic
// on the other side so two calls with the same count do not imply circularity.
fn positional_argument(left: &str, right: &str) -> bool {
    if !left.ends_with(['(', ',']) || !right.starts_with([')', ',']) {
        return false;
    }
    let start = left.ceil_char_boundary(left.len().saturating_sub(256));
    left[start..]
        .rsplit_once('(')
        .is_some_and(|(callee, args)| {
            callee
                .trim_end()
                .ends_with(|c: char| c.is_alphanumeric() || c == '_')
                && !args.contains([')', '[', '{'])
        })
}

fn terms(line: &str) -> impl Iterator<Item = (u64, bool)> + '_ {
    // Cap raw matches before filtering. Dense rows of small integers can all
    // fail the filter and would otherwise bypass the retained-term bound.
    NUMBER.find_iter(line).take(128).filter_map(move |m| {
        let left = line[..m.start()].trim_end();
        let right = line[m.end()..].trim_start();
        let operators = ['+', '-', '*', '/', '%', '^'];
        let binding = left.ends_with(':')
            || left
                .strip_suffix('=')
                .is_some_and(|lhs| !lhs.ends_with(['=', '!', '<', '>']));
        let rule = binding || left.ends_with(operators) || right.starts_with(operators);
        if !rule && !positional_argument(left, right) {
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
        u64::from_str_radix(digits, radix)
            .ok()
            .filter(|n| *n >= 10)
            .map(|n| (n, rule))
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
    fn positional_argument_requires_a_rule_on_the_other_side() {
        let emit = command("cat > palette <<'END'\nhue = rotate(715)\nEND");
        let mut observation = Premises::default();
        observation.observe(&[&emit]);
        for line in [
            "assert hue == rotate(715)",
            "print(715); assert valid",
            "assert len(samples) == 715",
            "assert hue == original + 714",
        ] {
            observation.observe(&[&command(&format!("python -c '{line}'"))]);
            assert!(!observation.pending, "{line}");
        }
        observation.observe(&[&command("python -c 'assert hue == original + 0x2cb'")]);
        assert!(observation.pending);
        observation.observe(&[&command("python -c 'shift = 715; assert hue == shift'")]);
        assert!(observation.pending);

        let emit = command("cat > palette <<'END'\nhue = original + 715\nEND");
        observation.observe(&[&emit]);
        observation.observe(&[&command("node -e 'assert(hue == rotate(original, 715))'")]);
        assert!(observation.pending);
    }

    #[test]
    fn bounds_raw_matches_and_argument_lookback_at_utf8_boundaries() {
        let dense = format!("f({}x * 765)", "1,".repeat(20_000));
        assert_eq!(terms(&dense).next(), None);
        let limit = |n| format!("f({}x * 765)", "1,".repeat(n));
        assert_eq!(terms(&limit(127)).next(), Some((765, true)));
        assert_eq!(terms(&limit(128)).next(), None);

        let far = format!("select({},a,", "中".repeat(90));
        assert!(!far.is_char_boundary(far.len() - 256));
        assert!(!positional_argument(&far, ")"));
        let near = format!("{}select(a,", "中".repeat(90));
        assert!(positional_argument(&near, ")"));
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
