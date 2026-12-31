use super::{ReplacementCandidate, MAX_SAFE_EDIT_SCOPE_LINES};
use bamboo_agent_core::ToolError;
use std::collections::{HashMap, VecDeque};

pub(super) const MAX_FILE_BYTES: usize = 1024 * 1024;
pub(super) const MAX_SCAN_WORK: usize = 32 * MAX_FILE_BYTES;

struct Line<'a> {
    start: usize,
    end: usize,
    indent: &'a str,
    body: &'a str,
    ending: &'a str,
}

impl<'a> Line<'a> {
    fn new(start: usize, text: &'a str, ending: &'a str) -> Self {
        let without_indent = text.trim_start_matches([' ', '\t']);
        Self {
            start,
            end: start + text.len(),
            indent: &text[..text.len() - without_indent.len()],
            body: without_indent.trim_end_matches([' ', '\t']),
            ending,
        }
    }
}

fn file_lines(content: &str) -> Vec<Line<'_>> {
    let mut start = 0;
    content
        .split_inclusive('\n')
        .map(|raw| {
            let text = raw
                .strip_suffix("\r\n")
                .or_else(|| raw.strip_suffix('\n'))
                .unwrap_or(raw);
            let line = Line::new(start, text, &raw[text.len()..]);
            start += raw.len();
            line
        })
        .collect()
}

fn shared_indent<'a>(indent: &'a str, other: &str) -> &'a str {
    let shared = indent
        .bytes()
        .zip(other.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    &indent[..shared]
}

fn common_indent<'a>(lines: &[Line<'a>]) -> Option<&'a str> {
    let mut nonblank = lines.iter().filter(|line| !line.body.is_empty());
    let first = nonblank.next()?.indent;
    Some(nonblank.fold(first, |indent, line| shared_indent(indent, line.indent)))
}

fn replacement_text(
    replacement: &str,
    search_indent: &str,
    target_indent: &str,
    content: &str,
    matched_lines: &[Line<'_>],
    include_ending: bool,
    block_number: usize,
) -> Result<String, ToolError> {
    let default_ending = matched_lines
        .iter()
        .rev()
        .map(|line| line.ending)
        .find(|ending| !ending.is_empty())
        .unwrap_or_else(|| {
            if content[..matched_lines[0].start].ends_with("\r\n") {
                "\r\n"
            } else {
                "\n"
            }
        });
    let boundary_ending = if include_ending {
        ""
    } else {
        matched_lines[matched_lines.len() - 1].ending
    };

    // Keep each surviving line's separator with its text across insertions and deletions.
    let mut original_endings: HashMap<_, VecDeque<_>> = HashMap::new();
    for line in matched_lines.iter().filter(|line| !line.ending.is_empty()) {
        original_endings
            .entry(&content[line.start..line.end])
            .or_default()
            .push_back(line.ending);
    }

    let output_limit = || {
        ToolError::Execution(format!(
            "Patch block {block_number} REPLACE exceeds the whitespace matching output limit after indentation alignment; use exact SEARCH text"
        ))
    };
    let mut output = String::with_capacity(replacement.len());
    for (index, raw) in replacement.split_inclusive('\n').enumerate() {
        let (line, position_ending) = match raw.strip_suffix('\n') {
            Some(line) => (
                line,
                matched_lines
                    .get(index)
                    .map(|line| line.ending)
                    .filter(|ending| !ending.is_empty())
                    .unwrap_or(default_ending),
            ),
            None => (raw, boundary_ending),
        };
        let (indent, text) = if line.trim_matches([' ', '\t']).is_empty() {
            ("", line)
        } else {
            let shared = shared_indent(search_indent, line).len();
            let removed = &search_indent[shared..];
            let indent = target_indent.strip_suffix(removed).ok_or_else(|| {
                ToolError::Execution(format!(
                    "Patch block {block_number} REPLACE indentation could not be aligned; use exact SEARCH text"
                ))
            })?;
            (indent, &line[shared..])
        };
        if output.len() + indent.len() + text.len() > MAX_FILE_BYTES {
            return Err(output_limit());
        }
        let start = output.len();
        output.push_str(indent);
        output.push_str(text);
        if !position_ending.is_empty() {
            let ending = original_endings
                .get_mut(&output[start..])
                .and_then(VecDeque::pop_front)
                .unwrap_or(position_ending);
            if output.len() + ending.len() > MAX_FILE_BYTES {
                return Err(output_limit());
            }
            output.push_str(ending);
        }
    }
    if replacement.is_empty() || replacement.ends_with('\n') {
        if output.len() + boundary_ending.len() > MAX_FILE_BYTES {
            return Err(output_limit());
        }
        output.push_str(boundary_ending);
    }
    Ok(output)
}

pub(super) fn find_unique(
    content: &str,
    search: &str,
    replacement: &str,
    block_number: usize,
    remaining_work: &mut usize,
) -> Result<Option<ReplacementCandidate>, ToolError> {
    let include_ending = search.ends_with('\n');
    let search = search.strip_suffix('\n').unwrap_or(search);
    let search_lines = search.bytes().filter(|byte| *byte == b'\n').count() + 1;
    if content.len() > MAX_FILE_BYTES || search_lines > MAX_SAFE_EDIT_SCOPE_LINES {
        return Err(ToolError::Execution(format!(
            "Patch block {block_number} exceeds whitespace matching limits ({MAX_FILE_BYTES} file bytes and {MAX_SAFE_EDIT_SCOPE_LINES} SEARCH lines); use exact SEARCH text"
        )));
    }
    let work = content.len() * search_lines;
    *remaining_work = remaining_work.checked_sub(work).ok_or_else(|| {
        ToolError::Execution(format!(
            "Patch block {block_number} exceeds the cumulative whitespace scan limit; use exact SEARCH text"
        ))
    })?;

    let pattern: Vec<_> = search
        .split('\n')
        .map(|line| Line::new(0, line, ""))
        .collect();
    let Some(search_indent) = common_indent(&pattern) else {
        return Ok(None);
    };

    let lines = file_lines(content);
    let mut matched: Option<(usize, &[Line<'_>], &str)> = None;
    for (index, window) in lines.windows(pattern.len()).enumerate() {
        if include_ending && window[pattern.len() - 1].ending.is_empty() {
            continue;
        }
        if !window
            .iter()
            .zip(&pattern)
            .all(|(line, query)| line.body == query.body)
        {
            continue;
        }
        let target_indent = common_indent(window).expect("matching window has a nonblank line");
        if !window.iter().zip(&pattern).all(|(line, query)| {
            query.body.is_empty()
                || line.indent[target_indent.len()..] == query.indent[search_indent.len()..]
        }) {
            continue;
        }
        let start_line = index + 1;
        if let Some((first_line, _, _)) = matched {
            return Err(ToolError::Execution(format!(
                "Patch block {block_number} SEARCH has multiple whitespace matches at lines {first_line} and {start_line}; add more context or use exact SEARCH text"
            )));
        }
        matched = Some((start_line, window, target_indent));
    }

    let Some((start_line, window, target_indent)) = matched else {
        return Ok(None);
    };
    let first = &window[0];
    let last = &window[window.len() - 1];
    Ok(Some(ReplacementCandidate {
        start: first.start,
        matched_len: last.end + last.ending.len() - first.start,
        replacement: replacement_text(
            replacement,
            search_indent,
            target_indent,
            content,
            window,
            include_ending,
            block_number,
        )?
        .into(),
        start_line,
        end_line: start_line + window.len() - 1,
    }))
}
