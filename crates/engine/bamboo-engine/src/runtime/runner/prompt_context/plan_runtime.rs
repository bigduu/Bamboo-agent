use bamboo_agent_core::Session;
use bamboo_domain::{task_status_label, PlanModeStatus, TaskItem, TaskItemStatus};
use bamboo_memory::plan_store::{
    PlanCursorArtifact, PlanSection, PlanSectionArtifact, PlanStateArtifact, PlanStore,
};
use std::path::Path;

use crate::runtime::context::strip_wrapped_sections;

const PLAN_RUNTIME_CONTEXT_START_MARKER: &str = "<!-- BAMBOO_PLAN_RUNTIME_CONTEXT_START -->";
const PLAN_RUNTIME_CONTEXT_END_MARKER: &str = "<!-- BAMBOO_PLAN_RUNTIME_CONTEXT_END -->";
const SMALL_PLAN_FULL_INJECTION_CHAR_THRESHOLD: usize = 3_500;
const SELECTIVE_PLAN_EXCERPT_CHAR_BUDGET: usize = 2_400;
const ANCHOR_CONTEXT_LINES_BEFORE: usize = 2;
const ANCHOR_CONTEXT_LINES_AFTER: usize = 8;
const MAX_HEADING_LOOKBACK_LINES: usize = 10;
const EXCERPT_SEPARATOR: &str = "\n...\n";
const TRUNCATION_SUFFIX: &str = "\n...[truncated]";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanInjectionMode {
    Full,
    IndexedSection,
    SelectiveExcerpt,
    FallbackExcerpt,
}

impl PlanInjectionMode {
    fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::IndexedSection => "indexed_section",
            Self::SelectiveExcerpt => "selective_excerpt",
            Self::FallbackExcerpt => "fallback_excerpt",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PlanInjection {
    mode: PlanInjectionMode,
    content: String,
    total_chars: usize,
    injected_chars: usize,
    anchor_terms: Vec<String>,
    matched_anchor_terms: Vec<String>,
    matched_section_ids: Vec<String>,
}

fn plan_status_label(status: PlanModeStatus) -> &'static str {
    match status {
        PlanModeStatus::Exploring => "exploring",
        PlanModeStatus::Designing => "designing",
        PlanModeStatus::Reviewing => "reviewing",
        PlanModeStatus::Finalizing => "finalizing",
        PlanModeStatus::AwaitingApproval => "awaiting_approval",
    }
}

fn active_task(session: &Session) -> Option<&TaskItem> {
    let task_list = session.task_list.as_ref()?;
    task_list
        .items
        .iter()
        .find(|item| matches!(item.status, TaskItemStatus::InProgress))
        .or_else(|| {
            task_list
                .items
                .iter()
                .find(|item| matches!(item.status, TaskItemStatus::Pending))
        })
}

fn active_task_summary(session: &Session) -> Option<String> {
    let active = active_task(session)?;

    let mut summary = format!(
        "- id: {}\n- status: {}\n- description: {}",
        active.id,
        task_status_label(&active.status),
        active.description.trim()
    );

    if let Some(active_form) = active.effective_active_form() {
        if !active_form.trim().is_empty() {
            summary.push_str(&format!("\n- active_form: {}", active_form.trim()));
        }
    }

    if !active.depends_on.is_empty() {
        summary.push_str(&format!("\n- depends_on: {}", active.depends_on.join(", ")));
    }

    Some(summary)
}

// The prompt uses the field names in this exact order and omits only None.
macro_rules! summary_fields {
    ($out:ident, $source:ident, $($field:ident),+ $(,)?) => {{
        use std::fmt::Write;
        $(if let Some(value) = &$source.$field {
            write!($out, concat!("\n- ", stringify!($field), ": {}"), value)
                .expect("writing to a String cannot fail");
        })+
    }};
}

fn format_state_summary(state: &PlanStateArtifact) -> String {
    let mut summary = format!(
        "- updated_at: {}\n- status: {}",
        state.updated_at.to_rfc3339(),
        state.status.as_deref().unwrap_or("(unknown)")
    );
    summary_fields!(
        summary,
        state,
        active_task_id,
        active_step_id,
        next_step_id,
        active_section_id,
        next_section_id,
        last_completed_task_id,
        last_completed_section_id,
        round_hint,
    );
    summary
}

fn format_cursor_summary(cursor: &PlanCursorArtifact) -> String {
    let mut summary = format!("- updated_at: {}", cursor.updated_at.to_rfc3339());
    summary_fields!(
        summary,
        cursor,
        cursor_type,
        current_task_id,
        current_task_ordinal,
        current_step_id,
        current_section_id,
        next_task_id,
        next_task_ordinal,
        next_section_id,
        last_completed_task_id,
        last_completed_section_id,
        last_completed_checkpoint,
        round_hint,
        round_id_hint,
        suspension_hook_point,
        tool_call_boundary,
        resume_note,
    );
    summary
}

fn push_unique_term(target: &mut Vec<String>, value: Option<&str>) {
    let Some(trimmed) = value.and_then(bamboo_domain::trim_nonempty) else {
        return;
    };

    if trimmed.chars().nth(1).is_none() {
        return;
    }

    if !target
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(trimmed))
    {
        target.push(trimmed.to_string());
    }
}

fn plan_terms(
    session: &Session,
    state: Option<&PlanStateArtifact>,
    cursor: Option<&PlanCursorArtifact>,
) -> (Vec<String>, Vec<String>) {
    let mut terms = Vec::new();
    let mut section_ids = Vec::new();
    let mut term = |value: &Option<String>| push_unique_term(&mut terms, value.as_deref());
    let mut section = |value: &Option<String>| push_unique_term(&mut section_ids, value.as_deref());

    if let Some(state) = state {
        term(&state.active_task_id);
        term(&state.active_step_id);
        term(&state.next_step_id);
        term(&state.active_section_id);
        term(&state.next_section_id);
        term(&state.last_completed_task_id);
        term(&state.last_completed_section_id);
        section(&state.active_section_id);
        section(&state.next_section_id);
        section(&state.last_completed_section_id);
    }
    if let Some(cursor) = cursor {
        term(&cursor.current_task_id);
        term(&cursor.current_step_id);
        term(&cursor.last_completed_checkpoint);
        term(&cursor.current_section_id);
        term(&cursor.next_task_id);
        term(&cursor.next_section_id);
        term(&cursor.last_completed_task_id);
        term(&cursor.last_completed_section_id);
        term(&cursor.round_id_hint);
        term(&cursor.suspension_hook_point);
        term(&cursor.tool_call_boundary);
        section(&cursor.current_section_id);
        section(&cursor.next_section_id);
        section(&cursor.last_completed_section_id);
    }
    if let Some(active) = active_task(session) {
        push_unique_term(&mut terms, Some(active.id.as_str()));
        push_unique_term(&mut terms, active.effective_active_form());
    }

    (terms, section_ids)
}

fn truncate_to_char_budget(text: &str, budget: usize) -> String {
    let Some((end, _)) = text.char_indices().nth(budget) else {
        return text.to_owned();
    };
    let suffix_chars = TRUNCATION_SUFFIX.chars().count();
    if budget <= suffix_chars + 1 {
        return text[..end].trim_end().to_owned();
    }
    let prefix = text.chars().take(budget - suffix_chars).collect::<String>();
    format!("{}{TRUNCATION_SUFFIX}", prefix.trim_end())
}

fn is_markdown_heading(line: &str) -> bool {
    let trimmed = line.trim_start();
    let hashes = trimmed.chars().take_while(|ch| *ch == '#').count();
    hashes > 0
        && trimmed
            .chars()
            .nth(hashes)
            .is_some_and(|ch| ch.is_whitespace())
}

fn nearest_heading_index(lines: &[&str], index: usize) -> Option<usize> {
    let lookback_start = index.saturating_sub(MAX_HEADING_LOOKBACK_LINES);
    (lookback_start..=index)
        .rev()
        .find(|candidate| is_markdown_heading(lines[*candidate]))
}

fn merge_ranges(ranges: &mut Vec<(usize, usize)>) {
    ranges.sort_unstable_by_key(|&(start, _)| start);
    ranges.dedup_by(|next, previous| {
        if next.0 > previous.1.saturating_add(1) {
            return false;
        }
        previous.1 = previous.1.max(next.1);
        true
    });
}

fn build_excerpt_from_ranges(lines: &[&str], mut ranges: Vec<(usize, usize)>) -> String {
    merge_ranges(&mut ranges);
    let mut remaining = SELECTIVE_PLAN_EXCERPT_CHAR_BUDGET;
    let mut excerpt = String::new();
    for (start, end) in ranges {
        let separator = if excerpt.is_empty() {
            ""
        } else {
            EXCERPT_SEPARATOR
        };
        let available = remaining.saturating_sub(separator.chars().count());
        if available == 0 {
            break;
        }

        let Some(slice) = lines.get(start..=end) else {
            continue;
        };
        let block = slice.join("\n");
        let Some(block) = bamboo_domain::trim_nonempty(&block) else {
            continue;
        };
        let block = truncate_to_char_budget(block, available);
        excerpt.push_str(separator);
        excerpt.push_str(&block);
        remaining = available - block.chars().count();
    }
    excerpt
}

fn fallback_excerpt(lines: &[&str]) -> String {
    truncate_to_char_budget(lines.join("\n").trim(), SELECTIVE_PLAN_EXCERPT_CHAR_BUDGET)
}

fn section_matches_id(section: &PlanSection, section_id: &str) -> bool {
    section.id.eq_ignore_ascii_case(section_id)
        || section
            .anchor_terms
            .iter()
            .any(|term| term.eq_ignore_ascii_case(section_id))
}

fn indexed_section_excerpt(
    lines: &[&str],
    sections: Option<&PlanSectionArtifact>,
    requested_section_ids: &[String],
) -> Option<(String, Vec<String>)> {
    let sections = sections?;
    if requested_section_ids.is_empty() {
        return None;
    }

    let mut ranges = Vec::new();
    let mut matched_section_ids = Vec::new();

    for requested in requested_section_ids {
        if let Some(section) = sections
            .sections
            .iter()
            .find(|section| section_matches_id(section, requested))
        {
            let start = section.line_start.min(lines.len().saturating_sub(1));
            let end = section.line_end.min(lines.len().saturating_sub(1));
            if start <= end {
                ranges.push((start, end));
                push_unique_term(&mut matched_section_ids, Some(section.id.as_str()));
            }
        }
    }

    let excerpt = build_excerpt_from_ranges(lines, ranges);
    (!excerpt.is_empty()).then_some((excerpt, matched_section_ids))
}

fn select_plan_content_for_prompt(
    plan: &str,
    session: &Session,
    state_artifact: Option<&PlanStateArtifact>,
    cursor_artifact: Option<&PlanCursorArtifact>,
    sections: Option<&PlanSectionArtifact>,
) -> PlanInjection {
    let trimmed = plan.trim();
    let total_chars = trimmed.chars().count();
    let (anchor_terms, section_ids) = plan_terms(session, state_artifact, cursor_artifact);
    let mut matched_anchor_terms = Vec::new();
    let mut matched_section_ids = Vec::new();
    let (mode, content) = if total_chars <= SMALL_PLAN_FULL_INJECTION_CHAR_THRESHOLD {
        (PlanInjectionMode::Full, trimmed.to_string())
    } else {
        let lines: Vec<_> = trimmed.lines().collect();
        if let Some((excerpt, ids)) = indexed_section_excerpt(&lines, sections, &section_ids) {
            matched_section_ids = ids;
            (PlanInjectionMode::IndexedSection, excerpt)
        } else {
            anchor_excerpt(&lines, &anchor_terms, &mut matched_anchor_terms)
        }
    };
    let injected_chars = if mode == PlanInjectionMode::Full {
        total_chars
    } else {
        content.chars().count()
    };
    PlanInjection {
        mode,
        content,
        total_chars,
        injected_chars,
        anchor_terms,
        matched_anchor_terms,
        matched_section_ids,
    }
}

fn anchor_excerpt(
    lines: &[&str],
    anchors: &[String],
    matches: &mut Vec<String>,
) -> (PlanInjectionMode, String) {
    let needles: Vec<_> = anchors.iter().map(|term| term.to_lowercase()).collect();
    let mut ranges = Vec::new();
    let mut index = 0;
    while index < lines.len() && !needles.is_empty() {
        let line = lines[index].to_lowercase();
        let mut found = false;
        for (needle, term) in needles.iter().zip(anchors) {
            if line.contains(needle) {
                found = true;
                push_unique_term(matches, Some(term));
            }
        }
        if !found {
            index += 1;
            continue;
        }

        let heading_start = nearest_heading_index(lines, index);
        let context_start = index.saturating_sub(ANCHOR_CONTEXT_LINES_BEFORE);
        let start = heading_start
            .map(|heading_index| heading_index.min(context_start))
            .unwrap_or(context_start);
        let end = (index + ANCHOR_CONTEXT_LINES_AFTER).min(lines.len().saturating_sub(1));
        ranges.push((start, end));
        index = end.saturating_add(1);
    }

    if ranges.is_empty() {
        return (PlanInjectionMode::FallbackExcerpt, fallback_excerpt(lines));
    }
    let mut content = build_excerpt_from_ranges(lines, ranges);
    if content.is_empty() {
        content = fallback_excerpt(lines);
    }
    (PlanInjectionMode::SelectiveExcerpt, content)
}

pub(crate) fn build_plan_runtime_context(
    session: &Session,
    app_data_dir: Option<&Path>,
) -> Option<String> {
    let plan_mode = session
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.plan_mode.as_ref())?;

    let plan_file_path = plan_mode.plan_file_path.clone().or_else(|| {
        let app_data_dir = app_data_dir?;
        let store = PlanStore::new(app_data_dir).ok()?;
        store
            .plan_exists(&session.id)
            .then(|| store.plan_file_path(&session.id).display().to_string())
    });

    let plan_content = app_data_dir.and_then(|dir| {
        let store = PlanStore::new(dir).ok()?;
        store.read_plan(&session.id)
    });
    let state_artifact = app_data_dir.and_then(|dir| {
        let store = PlanStore::new(dir).ok()?;
        store.read_state(&session.id).ok().flatten()
    });
    let cursor_artifact = app_data_dir.and_then(|dir| {
        let store = PlanStore::new(dir).ok()?;
        store.read_cursor(&session.id).ok().flatten()
    });
    let sections_artifact = app_data_dir.and_then(|dir| {
        let store = PlanStore::new(dir).ok()?;
        store.read_sections(&session.id).ok().flatten()
    });

    let active_task = active_task_summary(session)
        .unwrap_or_else(|| "- none identified from current task list".to_string());

    let mut context = format!(
        "=== DURABLE PLAN EXECUTION CONTEXT ===\n\
This context exists so plan execution can resume correctly after pause, compression, reconnect, or resume.\n\n\
Plan mode status: {}\n\
Plan file path: {}\n\n\
Current execution anchor from task list:\n{}\n",
        plan_status_label(plan_mode.status),
        plan_file_path.as_deref().unwrap_or("(not yet persisted)"),
        active_task
    );

    if let Some(state_artifact) = state_artifact.as_ref() {
        context.push_str("\nMachine plan state:\n");
        context.push_str(&format_state_summary(state_artifact));
        context.push('\n');
    }

    if let Some(cursor_artifact) = cursor_artifact.as_ref() {
        context.push_str("\nExecution cursor:\n");
        context.push_str(&format_cursor_summary(cursor_artifact));
        context.push('\n');
    }

    if let Some(sections_artifact) = sections_artifact.as_ref() {
        context.push_str("\nPlan section index:\n");
        context.push_str(&format!(
            "- indexed_sections: {}\n",
            sections_artifact.sections.len()
        ));
    }

    if let Some(plan) = plan_content
        .as_deref()
        .and_then(bamboo_domain::trim_nonempty)
    {
        let selection = select_plan_content_for_prompt(
            plan,
            session,
            state_artifact.as_ref(),
            cursor_artifact.as_ref(),
            sections_artifact.as_ref(),
        );

        context.push_str("\nPlan injection metadata:\n");
        context.push_str(&format!(
            "- mode: {}\n- total_chars: {}\n- injected_chars: {}\n",
            selection.mode.label(),
            selection.total_chars,
            selection.injected_chars
        ));
        if !selection.anchor_terms.is_empty() {
            context.push_str(&format!(
                "- anchor_terms: {}\n",
                selection.anchor_terms.join(", ")
            ));
        }
        if !selection.matched_section_ids.is_empty() {
            context.push_str(&format!(
                "- matched_section_ids: {}\n",
                selection.matched_section_ids.join(", ")
            ));
        }
        if !selection.matched_anchor_terms.is_empty() {
            context.push_str(&format!(
                "- matched_anchor_terms: {}\n",
                selection.matched_anchor_terms.join(", ")
            ));
        } else if matches!(selection.mode, PlanInjectionMode::FallbackExcerpt) {
            context.push_str("- matched_anchor_terms: none (using safe prefix fallback)\n");
        }

        context.push_str(match selection.mode {
            PlanInjectionMode::Full => "\nPersisted plan content (full):\n",
            PlanInjectionMode::IndexedSection => {
                "\nPersisted plan excerpt (indexed section resolution):\n"
            }
            PlanInjectionMode::SelectiveExcerpt => {
                "\nPersisted plan excerpt (selected around active anchors):\n"
            }
            PlanInjectionMode::FallbackExcerpt => {
                "\nPersisted plan excerpt (fallback because active anchors were not found):\n"
            }
        });
        context.push_str(&selection.content);
        context.push('\n');
    } else {
        context.push_str(
            "\nPersisted plan content:\n- unavailable; if you are executing a plan, recover intent from the current task list and recent session history.\n",
        );
    }

    context.push_str(
        "\nResume rule: continue from the current in-progress task when available; otherwise pick the next pending task that best matches the persisted plan. Prefer indexed section matches when section ids are available, and use stronger cursor hints (round, ordinal, completion boundary) to preserve resume precision.\n",
    );

    Some(context)
}

pub(in crate::runtime::runner) fn strip_existing_plan_runtime_context(prompt: &str) -> String {
    strip_wrapped_sections(
        prompt,
        PLAN_RUNTIME_CONTEXT_START_MARKER,
        PLAN_RUNTIME_CONTEXT_END_MARKER,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::session::runtime_state::{AgentRuntimeState, PlanModeState};
    use bamboo_domain::{TaskItem, TaskList};
    use bamboo_memory::plan_store::{PlanCursorArtifact, PlanStateArtifact};
    use chrono::Utc;

    fn session_with_active_task(session_id: &str, task_id: &str) -> Session {
        let mut session = Session::new(session_id, "model");
        session.task_list = Some(TaskList::for_test(
            session_id.to_string(),
            "Plan Tasks".to_string(),
            vec![TaskItem::new(
                task_id.to_string(),
                format!("Execute {task_id}"),
                TaskItemStatus::InProgress,
            )],
        ));
        session
    }

    #[test]
    fn select_plan_content_for_prompt_returns_full_content_for_small_plan() {
        let session = session_with_active_task("session-small", "task-small");
        let mut state = PlanStateArtifact::new("session-small");
        state.active_task_id = Some("task-small".to_string());

        let plan = "# Plan\n\n## task-small\n- do the small thing\n- verify";
        let selection = select_plan_content_for_prompt(plan, &session, Some(&state), None, None);

        assert_eq!(selection.mode, PlanInjectionMode::Full);
        assert_eq!(selection.content, plan);
        assert_eq!(selection.total_chars, plan.chars().count());
        assert_eq!(selection.injected_chars, plan.chars().count());
    }

    #[test]
    fn select_plan_content_for_prompt_prefers_indexed_section_resolution() {
        let session_id = "session-indexed";
        let session = session_with_active_task(session_id, "task-bravo");
        let mut state = PlanStateArtifact::new(session_id);
        state.active_task_id = Some("task-bravo".to_string());
        state.active_section_id = Some("task-bravo".to_string());
        let mut cursor = PlanCursorArtifact::new(session_id);
        cursor.current_section_id = Some("task-bravo".to_string());

        let plan = format!(
            "# Plan\n\n## task-alpha\n- task_id: task-alpha\n{}\n## task-bravo\n- task_id: task-bravo\n- BRAVO_INDEX_MARKER: execute bravo migration\n{}\n## task-charlie\n- task_id: task-charlie\n- CHARLIE_INDEX_TAIL: archive tail\n{}",
            "alpha-padding-line\n".repeat(180),
            "bravo-padding-line\n".repeat(180),
            "charlie-padding-line\n".repeat(180),
        );
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let store = PlanStore::new(temp_dir.path()).expect("plan store");
        store.write_plan(session_id, &plan).expect("write plan");
        let sections = store
            .read_sections(session_id)
            .expect("read sections")
            .expect("sections should exist");

        let selection = select_plan_content_for_prompt(
            &plan,
            &session,
            Some(&state),
            Some(&cursor),
            Some(&sections),
        );

        assert_eq!(selection.mode, PlanInjectionMode::IndexedSection);
        assert!(selection.content.contains("BRAVO_INDEX_MARKER"));
        assert!(!selection.content.contains("CHARLIE_INDEX_TAIL"));
        assert!(selection
            .matched_section_ids
            .iter()
            .any(|section_id| section_id == "task-bravo"));
    }

    #[test]
    fn select_plan_content_for_prompt_uses_selective_excerpt_for_large_plan() {
        let session = session_with_active_task("session-large", "task-bravo");
        let mut state = PlanStateArtifact::new("session-large");
        state.active_task_id = Some("task-bravo".to_string());
        let mut cursor = PlanCursorArtifact::new("session-large");
        cursor.current_step_id = Some("step-bravo-2".to_string());

        let plan = format!(
            "# Plan\n\n## Overview\n{}\n## task-alpha\n- task_id: task-alpha\n- detail: alpha section\n{}\n## task-bravo\n- task_id: task-bravo\n- current_step_id: step-bravo-2\n- BRAVO_UNIQUE_MARKER: execute bravo migration\n{}\n## task-charlie\n- task_id: task-charlie\n- CHARLIE_UNIQUE_TAIL_MARKER: archive tail section\n{}",
            "overview-padding-line\n".repeat(180),
            "alpha-padding-line\n".repeat(80),
            "bravo-padding-line\n".repeat(60),
            "charlie-padding-line\n".repeat(180),
        );

        let selection =
            select_plan_content_for_prompt(&plan, &session, Some(&state), Some(&cursor), None);

        assert_eq!(selection.mode, PlanInjectionMode::SelectiveExcerpt);
        assert!(selection.content.contains("task-bravo"));
        assert!(selection.content.contains("BRAVO_UNIQUE_MARKER"));
        assert!(!selection.content.contains("CHARLIE_UNIQUE_TAIL_MARKER"));
        assert!(selection.injected_chars < selection.total_chars);
        assert!(selection
            .matched_anchor_terms
            .iter()
            .any(|term| term == "task-bravo"));
    }

    #[test]
    fn select_plan_content_for_prompt_falls_back_when_anchors_are_missing() {
        let session = session_with_active_task("session-fallback", "missing-task");
        let mut state = PlanStateArtifact::new("session-fallback");
        state.active_task_id = Some("missing-task".to_string());

        let plan = format!(
            "# Plan\n\nHEAD_MARKER\n{}\nTAIL_MARKER\n{}",
            "prefix-padding-line\n".repeat(220),
            "tail-padding-line\n".repeat(220),
        );

        let selection = select_plan_content_for_prompt(&plan, &session, Some(&state), None, None);

        assert_eq!(selection.mode, PlanInjectionMode::FallbackExcerpt);
        assert!(selection.content.contains("HEAD_MARKER"));
        assert!(!selection.content.contains("TAIL_MARKER"));
        assert!(selection.injected_chars < selection.total_chars);
        assert!(selection.matched_anchor_terms.is_empty());
    }

    #[test]
    fn build_plan_runtime_context_includes_persisted_plan_and_active_task() {
        let temp_dir = tempfile::tempdir().expect("temp dir");
        let store = PlanStore::new(temp_dir.path()).expect("plan store");
        let session_id = "session-plan-runtime";
        store
            .write_plan(
                session_id,
                "# Runtime Plan\n\n## t1\n- task_id: t1\n- Do thing",
            )
            .expect("write plan");
        let mut state = PlanStateArtifact::new(session_id);
        state.status = Some("awaiting_approval".to_string());
        state.active_task_id = Some("t1".to_string());
        state.active_section_id = Some("t1".to_string());
        state.last_completed_task_id = Some("t0".to_string());
        state.last_completed_section_id = Some("t0".to_string());
        state.round_hint = Some(5);
        store.write_state(session_id, &state).expect("write state");
        let mut cursor = PlanCursorArtifact::new(session_id);
        cursor.cursor_type = Some("task_item".to_string());
        cursor.current_task_id = Some("t1".to_string());
        cursor.current_task_ordinal = Some(2);
        cursor.current_section_id = Some("t1".to_string());
        cursor.next_task_id = Some("t2".to_string());
        cursor.next_task_ordinal = Some(3);
        cursor.next_section_id = Some("t2".to_string());
        cursor.last_completed_task_id = Some("t0".to_string());
        cursor.last_completed_section_id = Some("t0".to_string());
        cursor.last_completed_checkpoint = Some("before_user_approval".to_string());
        cursor.round_hint = Some(5);
        cursor.round_id_hint = Some("round-5".to_string());
        cursor.suspension_hook_point = Some("AfterToolExecution".to_string());
        cursor.tool_call_boundary = Some("ExitPlanMode".to_string());
        cursor.resume_note = Some("Continue with task t1".to_string());
        store
            .write_cursor(session_id, &cursor)
            .expect("write cursor");

        let mut session = Session::new(session_id, "model");
        session.agent_runtime_state = Some(AgentRuntimeState::new("run-1"));
        session.agent_runtime_state.as_mut().unwrap().plan_mode = Some(PlanModeState {
            entered_at: Utc::now(),
            pre_permission_mode: "default".to_string(),
            plan_file_path: Some(store.plan_file_path(session_id).display().to_string()),
            status: PlanModeStatus::Designing,
        });
        session.task_list = Some(TaskList::for_test(
            session_id.to_string(),
            "Plan Tasks".to_string(),
            vec![TaskItem::new(
                "t1".to_string(),
                "Implement durable plan mode".to_string(),
                TaskItemStatus::InProgress,
            )],
        ));

        let context = build_plan_runtime_context(&session, Some(temp_dir.path()))
            .expect("active plan mode yields runtime context");
        assert!(context.contains("DURABLE PLAN EXECUTION CONTEXT"));
        assert!(context.contains("Machine plan state:"));
        assert!(context.contains("last_completed_task_id: t0"));
        assert!(context.contains("round_hint: 5"));
        assert!(context.contains("Execution cursor:"));
        assert!(context.contains("current_task_ordinal: 2"));
        assert!(context.contains("next_task_id: t2"));
        assert!(context.contains("round_id_hint: round-5"));
        assert!(context.contains("tool_call_boundary: ExitPlanMode"));
        assert!(context.contains("Plan section index:"));
        assert!(context.contains("- mode: full"));
    }

    #[test]
    fn build_plan_runtime_context_is_none_when_plan_mode_inactive() {
        let session = Session::new("session-1", "model");
        assert!(build_plan_runtime_context(&session, None).is_none());
    }
}
