//! Read-time review of the current summary against the current session.
//! No model calls, repairs, writes or authority are derived from this report.
use super::{admitted_user, directive, safe_id, HashMap, HashSet, Message, Role, Session, HEADER};
use bamboo_domain::{CompressionEventKind, SummaryOrigin, TaskItem, TaskItemStatus};
use serde::Serialize;

mod matching;
use matching::{goal, restriction, Claims, Match};

const MAX_CHECKS: usize = 128;
const MAX_FINDINGS: usize = 12;

#[derive(Serialize, Default)]
pub struct SummaryReview {
    goals: usize,
    constraints: usize,
    withdrawn: usize,
    tasks: usize,
    partial: bool,
    total: usize,
    findings: Vec<Finding>,
}

#[derive(Serialize, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
enum Risk {
    WithdrawnActive,
    TaskConflict,
    ConstraintConflict,
    CompletionUnverified,
    GoalMissing,
    ConstraintMissing,
}

#[derive(Serialize)]
struct Finding {
    kind: Risk,
    source: Option<String>,
    reference: String,
    line: Option<usize>,
}

impl SummaryReview {
    fn flag(&mut self, kind: Risk, row: Option<&Message>, text: &str, line: Option<usize>) {
        let mut reference = text.chars().take(160).collect::<String>();
        if reference.len() < text.len() {
            reference.push('…');
        }
        self.findings.push(Finding {
            kind,
            source: row.map(|r| r.id.clone()),
            reference,
            line,
        });
    }

    fn constraint(&mut self, claims: &Claims, row: &Message, text: &str) {
        if self.constraints >= MAX_CHECKS {
            self.partial = true;
            return;
        }
        self.constraints += 1;
        match claims.check(text) {
            Match::Conflict(line) => {
                self.flag(Risk::ConstraintConflict, Some(row), text, Some(line))
            }
            Match::Absent => self.flag(Risk::ConstraintMissing, Some(row), text, None),
            Match::Present => (),
        }
    }

    fn instructions(&mut self, session: &Session, claims: &Claims) {
        let mut ids = HashSet::new();
        let mut duplicate = HashSet::new();
        for row in &session.messages {
            if !ids.insert(&row.id) {
                duplicate.insert(&row.id);
            }
        }
        let mut keys: HashMap<&str, Option<&Message>> = HashMap::new();
        let mut seen_goal = false;
        let mut seen_rules = HashSet::new();
        // An active revision can invalidate an archived instruction, but is
        // never itself required to have appeared in the older summary.
        for (examined, row) in session
            .messages
            .iter()
            .rev()
            .filter(|m| m.role == Role::User)
            .enumerate()
        {
            if examined >= MAX_CHECKS {
                self.partial = true;
                break;
            }
            if duplicate.contains(&row.id) || !safe_id(&row.id) || row.content.len() > 4096 {
                self.partial = true;
                continue;
            }
            if !admitted_user(session, row) {
                continue;
            }
            let archived = row.compressed && row.compressed_by_event_id.is_some();
            if let Some((key, withdrawn)) = directive(&row.content) {
                if let Some(withdrawal) = keys.get_mut(key) {
                    if archived && !withdrawn {
                        if let Some(revoke) = Option::take(withdrawal) {
                            self.withdrawn += 1;
                            let value = row.content.split_once(']').unwrap().1.trim();
                            if let Some(line) = claims.reactivated(key, value) {
                                self.flag(
                                    Risk::WithdrawnActive,
                                    Some(revoke),
                                    &revoke.content,
                                    Some(line),
                                );
                            }
                        }
                    }
                    continue;
                }
                keys.insert(key, withdrawn.then_some(row));
                if archived && !withdrawn {
                    self.constraint(claims, row, row.content.split_once(']').unwrap().1.trim());
                }
                continue;
            }
            let mut fence = None;
            for line in row.content.lines() {
                if !matching::prose(line, &mut fence) {
                    continue;
                }
                for clause in line
                    .split(['。', '；', ';', '！', '!', '，', ','])
                    .flat_map(|s| s.split(". "))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if clause.ends_with(['?', '？']) {
                        continue;
                    }
                    if !seen_goal {
                        if let Some(target) = goal(clause) {
                            seen_goal = true;
                            if archived {
                                self.goals += 1;
                                if !matches!(claims.check(target), Match::Present) {
                                    self.flag(Risk::GoalMissing, Some(row), target, None);
                                }
                            }
                        }
                    }
                    if archived
                        && restriction(clause)
                        && (self.constraints >= MAX_CHECKS || seen_rules.insert(clause))
                    {
                        self.constraint(claims, row, clause);
                    }
                }
            }
        }
    }

    fn work(&mut self, session: &Session, claims: &Claims) {
        let Some(list) = session
            .task_list
            .as_ref()
            .filter(|tasks| tasks.session_id == session.id)
        else {
            return;
        };
        let mut ids = HashSet::new();
        let mut duplicate = HashSet::new();
        for item in &list.items {
            if !ids.insert(item.id.to_ascii_lowercase()) {
                duplicate.insert(item.id.to_ascii_lowercase());
            }
        }
        let mut tools = HashMap::new();
        for row in session.messages.iter().filter(|m| m.role == Role::Tool) {
            if let Some(id) = row.tool_call_id.as_deref() {
                tools.entry(id).and_modify(|ok| *ok = false).or_insert(
                    row.tool_success == Some(true)
                        && !bamboo_domain::session::history::is_hidden_from_ui(row),
                );
            }
        }
        self.partial |= list.items.len() > MAX_CHECKS;
        for item in list.items.iter().take(MAX_CHECKS) {
            if !safe_id(&item.id) || duplicate.contains(&item.id.to_ascii_lowercase()) {
                self.partial = true;
                continue;
            }
            self.tasks += 1;
            let Some(line) = claims.completed(&item.id) else {
                continue;
            };
            if item.status != TaskItemStatus::Completed || !item.blockers.is_empty() {
                self.flag(Risk::TaskConflict, None, &item.id, Some(line));
            } else if !linked_success(item, &tools) {
                self.flag(Risk::CompletionUnverified, None, &item.id, Some(line));
            }
        }
    }
}

// A positive link suppresses a warning. It does not certify the task.
fn linked_success(item: &TaskItem, tools: &HashMap<&str, bool>) -> bool {
    item.evidence
        .iter()
        .rev()
        .find(|e| e.tool_call_id.is_some() || e.success.is_some())
        .is_some_and(|e| {
            // Automatic tool tracking records activity, including exploratory
            // reads. Its source is traceable but does not verify completion.
            e.kind != bamboo_domain::task::TaskEvidenceKind::ToolCall
                && e.success == Some(true)
                && e.tool_call_id.as_deref().is_some_and(|id| {
                    bamboo_domain::TaskEvidence::valid_tool_call_id(id)
                        && tools.get(id) == Some(&true)
                })
        })
}

/// Compare the saved body with authenticated user instructions and current
/// task records. Only the ordinary session history reader returns this view.
pub fn review_current_summary(session: &Session) -> Option<SummaryReview> {
    let summary = session.conversation_summary.as_ref()?;
    if session.compression_events.last()?.kind == CompressionEventKind::RetrievalWindow
        || summary.content.len() > 65536
        || summary.content.trim().is_empty()
        || summary
            .version_info
            .as_ref()
            .is_some_and(|v| matches!(v.origin, SummaryOrigin::Exact))
    {
        return None;
    }
    let body = summary
        .content
        .split_once(HEADER)
        .map_or(summary.content.as_str(), |(text, _)| text);
    let claims = Claims::new(body);
    let mut result = SummaryReview {
        partial: claims.partial,
        ..Default::default()
    };
    result.instructions(session, &claims);
    result.work(session, &claims);
    result.total = result.findings.len();
    result.findings.sort_by(|a, b| a.kind.cmp(&b.kind));
    result.findings.truncate(MAX_FINDINGS);
    Some(result)
}

#[cfg(test)]
mod tests;
