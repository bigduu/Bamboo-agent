//! Advisory cues from admitted text. A lexical match cannot establish intent,
//! control flow, or correctness. Keep only locations and a closed vocabulary.
//! No source tokens or numeric answers survive discovery.
use regex::Regex;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::LazyLock};

const MAX_BYTES: usize = 128 * 1024;
const MAX_LINES: usize = 4096;
const MAX_TOKENS: usize = 16 * 1024;
const MAX_STATEMENT: usize = 128;
const MAX_NAMES: usize = 64;

pub(super) const GUIDANCE: &str = "Possible transformations, not evidence. If material, use assumption to predict an independent control at and across the boundary or with known units. Report the observation or remaining uncertainty. Never replay side effects.";

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Debug)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Scale,
    Offset,
    Boundary,
}

#[derive(Serialize, Debug)]
pub(super) struct Cue {
    pub(super) kind: Kind,
    pub(super) line: usize,
    // Transform-only, per-kind rolling digest. Ignore names, spacing,
    // comments and locations. Never place digests on receipts or cards.
    #[serde(skip)]
    pub(super) signature: [u8; 32],
}

// Make strings opaque, including backtick templates and multiline quotes.
// Comments cannot introduce operators. Unsupported syntax can hide a cue.
// A declaration and its uses must occur within the same bounded version.
static TOKENS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r####"(?x)
         (?s:/\*.*?(?:\*/|\z)) | (?: // | \# | -- ) [^\n]*
       | (?s:""".*?(?:"""|\z) | '''.*?(?:'''|\z))
       | "(?:\\(?s:.)|[^"\\])*(?:"|\z)
       | '(?:\\(?s:.)|[^'\\])*(?:'|\z)
       | `(?:\\(?s:.)|[^`\\])*(?:`|\z)
       | [a-zA-Z_][a-zA-Z_0-9]*
       | 0[xX][0-9a-fA-F_]+ | (?:[0-9][0-9_]*\.?[0-9_]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?
       | => | == | != | <= | >= | && | \|\| | [*/+-]= | << | >> | \+\+ | \*\*
       | \n | \S
    "####,
    )
    .expect("static premise tokenizer")
});

pub(super) fn source_text(data: &[u8]) -> Option<&str> {
    if data.len() > MAX_BYTES || data.contains(&0) {
        return None;
    }
    std::str::from_utf8(data).ok()
}

pub(super) fn discover(data: &[u8]) -> Vec<Cue> {
    let Some(text) = source_text(data) else {
        return Vec::new();
    };
    let mut scan = Scan::default();
    let mut statement = Vec::new();
    let mut line = 1;
    for token in TOKENS.find_iter(text).map(|m| m.as_str()).take(MAX_TOKENS) {
        if token == ";" || token.contains('\n') {
            scan.inspect(&statement, line);
            statement.clear();
            line += token.bytes().filter(|&b| b == b'\n').count();
            if line > MAX_LINES {
                return scan.cues;
            }
        } else if statement.len() <= MAX_STATEMENT
            && !["//", "/*", "#", "--"]
                .iter()
                .any(|s| token.starts_with(*s))
        {
            statement.push(token);
        }
    }
    scan.inspect(&statement, line);
    scan.cues
}

#[derive(Default)]
struct Scan<'a> {
    constants: BTreeMap<&'a str, (&'a str, bool)>,
    cues: Vec<Cue>,
}

fn name(token: &str) -> bool {
    token.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic())
}

fn numeric(token: &str) -> bool {
    token.starts_with(|c: char| c.is_ascii_digit()) || token.starts_with('.') && token.len() > 1
}

impl<'a> Scan<'a> {
    fn literal(&self, token: &'a str) -> Option<&'a str> {
        if numeric(token) {
            Some(token)
        } else {
            self.constants.get(token).map(|&(value, _)| value)
        }
    }

    fn inspect(&mut self, words: &[&'a str], line: usize) {
        if words.len() > MAX_STATEMENT
            || !words.iter().any(|w| {
                matches!(
                    *w,
                    "=" | "=>" | "*=" | "/=" | "+=" | "-=" | "return" | "if" | "while" | "elif"
                ) || ["select", "where", "when"]
                    .iter()
                    .any(|s| s.eq_ignore_ascii_case(w))
            })
        {
            return;
        }
        // Track simple numeric bindings only. Never evaluate an expression
        // or carry a binding across a reassignment or a different artifact.
        if let Some(eq) = words.iter().position(|w| *w == "=") {
            let key = match &words[..eq] {
                [.., key, ":", _] => Some(*key),
                [.., key] => Some(*key),
                [] => None,
            };
            if let Some(key) = key.filter(|k| name(k)) {
                self.constants.remove(key);
                if let [value] | ["-" | "+", value] = &words[eq + 1..] {
                    // Bound work when a binding is referenced many times.
                    if numeric(value) && value.len() <= 128 && self.constants.len() < MAX_NAMES {
                        self.constants
                            .insert(key, (*value, words.get(eq + 1) == Some(&"-")));
                    }
                }
            }
        }
        let mut transformed = false;
        for (i, &op) in words.iter().enumerate().skip(1) {
            let kind = match op {
                "*" | "/" | "*=" | "/=" => Kind::Scale,
                "+" | "-" | "+=" | "-=" => Kind::Offset,
                "<" | ">" | ">=" | "<=" => Kind::Boundary,
                "," | "=" | "&&" | "||" => {
                    transformed = false;
                    continue;
                }
                _ => continue,
            };
            let left = words[i - 1];
            // A prefix sign belongs to the operand. Do not interpret it again
            // as a binary operation after an earlier transform in this expression.
            if matches!(op, "+" | "-")
                && !(name(left) || numeric(left) || matches!(left, "]" | ")"))
            {
                continue;
            }
            let mut rest = &words[i + 1..];
            let negative = rest.first() == Some(&"-");
            if matches!(rest.first().copied(), Some("-" | "+")) {
                rest = &rest[1..];
            }
            let Some(&right) = rest.first() else { continue };
            let lhs = self.literal(left);
            let rhs = self.literal(right);
            let left_negative =
                self.constants.get(left).is_some_and(|v| v.1) || (i >= 2 && words[i - 2] == "-");
            let right_negative = negative ^ self.constants.get(right).is_some_and(|v| v.1);
            let variable_left = lhs.is_none()
                && !matches!(left, "return" | "if" | "while" | "elif")
                && (name(left) || matches!(left, "]" | ")"));
            let variable_right = rhs.is_none() && name(right);
            // x + 1 and x * -1 can change origin and orientation.
            // Only suppress simple identity operations, never 1/x or 0-x.
            let neutral_right = match kind {
                Kind::Scale => rhs == Some("1") && !right_negative,
                Kind::Offset => rhs == Some("0"),
                Kind::Boundary => false,
            };
            let neutral_left = match op {
                "*" => lhs == Some("1") && !left_negative,
                "+" => lhs == Some("0"),
                _ => false,
            };
            if (variable_left || transformed) && rhs.is_some() && !neutral_right
                || variable_right && lhs.is_some() && !neutral_left
                || transformed && kind == Kind::Boundary
            {
                let index = self
                    .cues
                    .iter()
                    .position(|c| c.kind == kind)
                    .unwrap_or_else(|| {
                        self.cues.push(Cue {
                            kind,
                            line,
                            signature: [0; 32],
                        });
                        self.cues.len() - 1
                    });
                let cue = &mut self.cues[index];
                cue.signature = Sha256::new()
                    .chain_update(cue.signature)
                    .chain_update(op)
                    .chain_update([u8::from(left_negative)])
                    .chain_update(lhs.unwrap_or(""))
                    .chain_update([u8::from(right_negative)])
                    .chain_update(rhs.unwrap_or(""))
                    .finalize()
                    .into();
                transformed = kind != Kind::Boundary;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cues(input: &str) -> Vec<(Kind, usize)> {
        discover(input.as_bytes())
            .into_iter()
            .map(|c| (c.kind, c.line))
            .collect()
    }

    #[test]
    fn both_operand_orders_and_offset_comparisons() {
        use Kind::*;
        assert_eq!(cues("return 3600 * hours"), [(Scale, 1)]);
        assert_eq!(cues("total /= 1.25e2"), [(Scale, 1)]);
        assert_eq!(
            cues("const OFFSET: i64 = -100;\nif (code + OFFSET < end)"),
            [(Offset, 2), (Boundary, 2)]
        );
        assert_eq!(
            cues("select price * .05 from sales where amount > 0"),
            [(Scale, 1), (Boundary, 1)]
        );
        assert_eq!(
            cues("if 0 <= value < 30: return value - 2"),
            [(Boundary, 1), (Offset, 1)]
        );
    }

    #[test]
    fn signed_and_unit_conversions_preserve_operand_order() {
        for text in [
            "return x * -1",
            "return x / -3",
            "return x * +2",
            "return -1 * x",
            "const k = -1; return x * k",
            "return 1 / x",
            "return x * 0",
        ] {
            assert_eq!(cues(text), [(Kind::Scale, 1)], "{text}");
        }
        assert_eq!(
            cues("return x * -1 + 2"),
            [(Kind::Scale, 1), (Kind::Offset, 1)]
        );
        for text in ["return v - 1", "return 0 - x", "return index + 1"] {
            assert_eq!(cues(text), [(Kind::Offset, 1)], "{text}");
        }
        for text in ["return 1 * x", "return n / 1", "return x + 0"] {
            assert!(cues(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn comments_strings_constants_and_unknown_operands_are_not_rules() {
        for input in [
            "// return value * 123\n# value = raw + 125\n-- SELECT x * 555",
            "/*\n if x < 3: return value * 123\n*/",
            "return 'result = value * 100'",
            "text = \"quote: \\\"return x + 99\\\"\"",
            "note = \"\"\"\nif x > 0: return x * 37\n\"\"\"",
            "const label = `if a >= 99`",
            "return -100",
            "const factor = 200; factor = read(); return value * factor",
            "const thirty = 3 * 10; return 2 + 10;",
            "value = x * factor",
            "value = x * 1 + 0",
            "value * 2048",
        ] {
            assert!(cues(input).is_empty(), "{input}");
        }
    }

    #[test]
    fn work_and_reports_are_bounded_and_repeated_cues_are_coalesced() {
        let statement = "value = x * 100\n";
        assert!(discover(b"\xff return x * 60").is_empty());
        assert!(discover(b"\0 return x * 60").is_empty());
        for prefix in [
            " ".repeat(MAX_BYTES),
            "\n".repeat(MAX_LINES),
            "x ".repeat(MAX_STATEMENT + 1),
            "x;".repeat(MAX_TOKENS),
        ] {
            assert!(cues(&(prefix + statement)).is_empty());
        }
        assert_eq!(cues(&statement.repeat(1000)), [(Kind::Scale, 1)]);
    }
}
