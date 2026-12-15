//! Restrict edits to single references in a labelled requirement table.
//! A topic match provides a lookup hint only, never evidence of completion.
use super::{codes, safe_id, Message};
use std::collections::HashSet;

fn topics(text: &str) -> u8 {
    const PHRASES: &[&[&str]] = &[
        &[
            "input order",
            "preserve order",
            "order preservation",
            "batch order",
            "输入顺序",
            "保留顺序",
            "原始顺序",
        ],
        &[
            "aggregate counts",
            "aggregate-only",
            "aggregate only",
            "counts only",
            "汇总计数",
            "汇总数量",
            "仅统计",
        ],
        &[
            "no body text",
            "never body text",
            "no message content",
            "不能保存正文",
            "不存正文",
            "不保存正文",
        ],
        &["index directory", "index dir", "索引目录"],
        &["export format", "导出格式"],
    ];
    let text = text.to_ascii_lowercase();
    PHRASES.iter().enumerate().fold(0, |mask, (i, words)| {
        if words.iter().any(|word| text.contains(word)) {
            mask | (1 << i)
        } else {
            mask
        }
    })
}

struct Evidence<'a> {
    id: &'a str,
    topics: u8,
    codes: HashSet<&'a str>,
}

fn replacement(claim: &str, cited: &str, rows: &[Evidence<'_>]) -> Option<String> {
    let topics = topics(claim);
    let ids = codes(claim).take(9).collect::<Vec<_>>();
    if (topics == 0 && ids.is_empty()) || ids.len() > 8 {
        return None;
    }
    let mut matches = rows.iter().filter(|row| {
        (row.topics & topics) == topics && ids.iter().all(|id| row.codes.contains(id))
    });
    let first = matches.next()?;
    if first.id == cited {
        return None;
    }
    let mut ambiguous = false;
    for row in matches {
        if row.id == cited {
            return None;
        }
        ambiguous = true;
    }
    if ambiguous {
        Some("unverified".into())
    } else {
        Some(format!("check original: {}", first.id))
    }
}

fn cells(line: &str) -> Option<Vec<&str>> {
    let line = line.trim().strip_prefix('|')?.strip_suffix('|')?;
    if line.len() > 2048 || line.contains("\\|") {
        return None;
    }
    let cells = line.split('|').collect::<Vec<_>>();
    (2..=12).contains(&cells.len()).then_some(cells)
}

pub(super) fn repair(text: &str, rows: &[&Message], quality: &mut super::SummaryQuality) -> String {
    if !text.contains('|') {
        return text.into();
    }
    let evidence = rows
        .iter()
        .map(|row| Evidence {
            id: &row.id,
            topics: topics(&row.content),
            codes: codes(&row.content).take(128).collect(),
        })
        .collect::<Vec<_>>();
    let mut result = String::with_capacity(text.len());
    let mut columns = None;
    let mut fence = None;
    let mut checked = 0;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_start();
        if let Some(delimiter) = ["```", "~~~"].into_iter().find(|d| trimmed.starts_with(d)) {
            if fence == Some(delimiter) {
                fence = None;
            } else if fence.is_none() {
                fence = Some(delimiter);
            }
            columns = None;
            result.push_str(line);
            continue;
        }
        let Some(cells) = cells(line).filter(|_| fence.is_none() && checked < 128) else {
            columns = None;
            result.push_str(line);
            continue;
        };
        let column = |names: &[&str]| {
            cells
                .iter()
                .position(|v| names.iter().any(|n| v.trim().eq_ignore_ascii_case(n)))
        };
        if let (Some(claim), Some(source)) = (
            column(&["requirement", "constraint", "要求", "需求", "约束"]),
            column(&["source", "source id", "来源", "来源消息", "消息来源"]),
        ) {
            columns = Some((claim, source, cells.len(), false));
        } else if let Some((claim, source, width, ready)) = columns {
            if cells.len() != width {
                columns = None;
            } else if !ready {
                columns = cells
                    .iter()
                    .all(|v| {
                        let dash = v.trim().trim_matches(':');
                        dash.len() >= 3 && dash.bytes().all(|b| b == b'-')
                    })
                    .then_some((claim, source, width, true));
            } else {
                checked += 1;
                let id = cells[source].trim().trim_matches('`');
                if safe_id(id) && rows.iter().any(|row| row.id == id) {
                    if let Some(actual) = replacement(cells[claim], id, &evidence) {
                        if actual == "unverified" {
                            quality.ambiguous += 1;
                        } else {
                            quality.redirected += 1;
                        }
                        let start = line.len() - trimmed.len()
                            + 1
                            + cells[..source].iter().map(|v| v.len() + 1).sum::<usize>();
                        result.push_str(&line[..start]);
                        result.push(' ');
                        result.push_str(&actual);
                        result.push(' ');
                        result.push_str(&line[start + cells[source].len()..]);
                        continue;
                    }
                }
            }
        }
        result.push_str(line);
    }
    result
}
