use std::path::{Path, PathBuf};

use crate::project_context::ProjectContextResolver;
use crate::runtime::config::PromptMemoryFlags;
use bamboo_agent_core::{PromptMemoryObservability, Session};
use bamboo_domain::ledger::LedgerScope;
use bamboo_domain::ProjectId;
use bamboo_memory::ledger_store::{AgendaItem, AgendaSnapshot, LedgerStore};
use bamboo_memory::memory_store::{
    truncate_chars, ExposedLesson, Lesson, LessonExposure, MemoryScope, MemoryStore, SectionId,
    MAX_MEMORY_TITLE_LEN,
};
use bamboo_metrics::types::{PromptMemoryExposureObservation, PromptMemoryRecallOutcome};
use sha2::{Digest, Sha256};

use super::super::tool_execution::LessonQuery;
use super::system_sections::strip_existing_prompt_block;

const EXTERNAL_MEMORY_START_MARKER: &str = "<!-- BAMBOO_EXTERNAL_MEMORY_START -->";
const EXTERNAL_MEMORY_END_MARKER: &str = "<!-- BAMBOO_EXTERNAL_MEMORY_END -->";
pub(super) const LEGACY_EXTERNAL_MEMORY_RENDERED_KEY: &str = "external_memory_rendered";
/// Round-local ledger agenda and context usage. Prior sessions may still have
/// the legacy field containing rendered Jiandu fragments. Never read it here.
pub(crate) const EXTERNAL_MEMORY_RENDERED_KEY: &str = "runtime.ledger_and_usage_context.v1";
pub(crate) const PROMPT_MEMORY_OBSERVABILITY_KEY: &str = "runtime_prompt_memory_observability";

const LEDGER_AGENDA_PROMPT_MAX_CHARS: usize = 1_200;
const PROJECT_DREAM_PROMPT_MAX_CHARS: usize = 2_400;
const LEDGER_AGENDA_ITEMS_PER_BUCKET: usize = 5;
const LEDGER_AGENDA_HORIZON_DAYS: i64 = 7;
const CONTEXT_PRESSURE_WARNING_THRESHOLD: f64 = 70.0;

#[derive(Debug, Clone)]
struct LedgerAgendaSnippet {
    content: String,
    item_count: usize,
}

/// Trusted round facts for the existing memory exposure metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptMemoryExposureProvenance {
    project_id: Option<String>,
    query_present: bool,
    lessons: Option<Box<SelectedLessons>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SelectedLessons {
    project_id: Option<String>,
    input_id: String,
    input_sha256: [u8; 32],
    section_id: Option<String>,
    rendered_sha256: [u8; 32],
    items: Vec<ExposedLesson>,
}

impl SelectedLessons {
    pub(crate) fn counts(&self) -> bamboo_metrics::collector::LessonCounts {
        let mut counts = bamboo_metrics::collector::LessonCounts::default();
        for entry in &self.items {
            match entry.scope {
                MemoryScope::Section => counts.section += 1,
                MemoryScope::Project => counts.project += 1,
                MemoryScope::Global => counts.global += 1,
                MemoryScope::Session => unreachable!("Session is not a lesson source"),
            }
        }
        counts
    }

    pub(crate) fn for_reply(
        self,
        session: &Session,
        round_id: &str,
        reply_id: &str,
        reply_content: &str,
    ) -> LessonExposure {
        LessonExposure {
            session_id: session.id.clone(),
            session_birth: session.created_at,
            input_id: self.input_id,
            input_sha256: self.input_sha256,
            reply_sha256: Sha256::digest(reply_content.as_bytes()).into(),
            reply_id: reply_id.to_owned(),
            round_id: round_id.to_owned(),
            project_id: self.project_id,
            section_id: self.section_id,
            items: self.items,
        }
    }
}

impl PromptMemoryExposureProvenance {
    /// Neither an earlier fit pass nor a quote in history can satisfy this.
    pub(crate) fn accepted_lessons(
        &self,
        rendered: Option<[u8; 32]>,
        visible: &[bool],
    ) -> Option<Box<SelectedLessons>> {
        let selected = self.lessons.as_deref()?;
        if rendered? != selected.rendered_sha256 || !visible.iter().any(|shown| *shown) {
            return None;
        }
        let mut accepted = Box::new(selected.clone());
        let mut flags = visible.iter();
        accepted.items.retain(|_| flags.next() == Some(&true));
        Some(accepted)
    }

    pub(crate) fn observation(
        &self,
        round_id: &str,
        session_id: &str,
        observed_at: chrono::DateTime<chrono::Utc>,
    ) -> PromptMemoryExposureObservation {
        PromptMemoryExposureObservation {
            schema_version: 1,
            round_id: round_id.to_string(),
            session_id: session_id.to_string(),
            project_id: self.project_id.clone(),
            observed_at,
            recall_enabled: false,
            query_present: self.query_present,
            recall_outcome: PromptMemoryRecallOutcome::Disabled,
            all_compact_exposed_count: 0,
            project_exposed_count: 0,
            out_of_project_only: false,
            compact_section_chars: 0,
            project_items: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn render_preview_for_test(session: &mut Session, items: Vec<Lesson>) -> Self {
        let project_id = session.project_id_meta();
        let mut preview = Self::supported_empty_for_test(project_id.as_deref());
        session.lesson_context = render_lessons(items).map(|(body, items)| {
            let input = latest_user_query(session).unwrap();
            preview.lessons = Some(Box::new(SelectedLessons {
                project_id,
                input_id: input.id.clone(),
                input_sha256: LessonExposure::message_digest(input),
                section_id: None,
                rendered_sha256: Sha256::digest(body.as_bytes()).into(),
                items,
            }));
            body
        });
        preview
    }

    #[cfg(test)]
    pub(crate) fn supported_empty_for_test(project_id: Option<&str>) -> Self {
        Self {
            project_id: project_id.map(str::to_string),
            query_present: false,
            lessons: None,
        }
    }
}

pub(super) fn strip_existing_external_memory(prompt: &str) -> String {
    strip_existing_prompt_block(
        prompt,
        EXTERNAL_MEMORY_START_MARKER,
        EXTERNAL_MEMORY_END_MARKER,
    )
}

pub(crate) fn rendered_external_memory_section(session: &Session) -> Option<String> {
    let content = session.metadata.get(EXTERNAL_MEMORY_RENDERED_KEY)?.trim();
    (!content.is_empty()).then(|| content.to_string())
}

pub(crate) async fn refresh_external_memory_context(
    session: &mut Session,
    prompt_memory_flags: PromptMemoryFlags,
    project_context_resolver: Option<&ProjectContextResolver>,
    app_data_dir: Option<&Path>,
    project_dream_store: Option<&MemoryStore>,
    storage: Option<&dyn bamboo_agent_core::storage::Storage>,
) -> PromptMemoryExposureProvenance {
    let workspace = session.workspace_path_meta().map(PathBuf::from);
    let (project_id, section) = if let Some(resolver) = project_context_resolver {
        let section_storage = storage.filter(|_| {
            project_dream_store.is_some()
                && session.allows_model_tool_execution("memory")
                && latest_user_query_text(session).is_some()
        });
        match resolver
            .memory_context(session, workspace.as_deref(), section_storage)
            .await
        {
            Ok(Some(context)) => (
                Some(context.project.id),
                context
                    .descriptions
                    .section
                    .and_then(|section| SectionId::parse(section.id.as_str()).ok()),
            ),
            Ok(None) => (None, None),
            Err(error) => {
                tracing::warn!(session_id = %session.id, "failed to resolve Project for the round context: {error}");
                (None, None)
            }
        }
    } else {
        (
            ProjectContextResolver::memory_read_identity_for_session(session),
            None,
        )
    };
    let project_key = project_id.as_ref().map(ToString::to_string);
    let mut context = String::new();
    if prompt_memory_flags.ledger_agenda {
        let data_dir = resolve_ledger_data_dir(app_data_dir);
        if let Some(agenda) = load_ledger_agenda_snippet(&data_dir, project_key.as_deref()).await {
            tracing::debug!(session_id = %session.id, items = agenda.item_count, "ledger agenda loaded");
            context = render_ledger_agenda_section(&agenda);
        }
    }
    let context_pressure_warning = render_context_pressure_warning(session).unwrap_or_default();
    context.push_str(&context_pressure_warning);
    let context = context.trim();
    session.metadata.remove(LEGACY_EXTERNAL_MEMORY_RENDERED_KEY);
    if context.is_empty() {
        session.metadata.remove(EXTERNAL_MEMORY_RENDERED_KEY);
    } else {
        session
            .metadata
            .insert(EXTERNAL_MEMORY_RENDERED_KEY.into(), context.to_string());
    }

    let (project_dream_status, dream) = match (project_dream_store, project_id.as_ref()) {
        (None, _) => ("disabled", None),
        (_, None) => ("unassigned", None),
        (Some(store), Some(project_id)) if session.allows_model_tool_execution("memory") => {
            read_project_dream(store, project_id).await
        }
        _ => ("unavailable", None),
    };
    session.project_dream_context = dream;
    // Share the host orientation opt-out, never persist or log the query.
    let mut lessons = None;
    session.lesson_context = match (project_dream_store, latest_user_query(session)) {
        (Some(store), Some(input)) if session.allows_model_tool_execution("memory") => {
            let input_id = input.id.as_str();
            let query = input.content.trim();
            // Only a polled lookup can time out. A suppressed retry never
            // enters this future. Neither case carries text to the next turn.
            let started = std::time::Instant::now();
            let mut outcome = "backoff";
            let context = super::lesson_recall::recall(
                (&session.id, input_id, query, &project_id, &section),
                bamboo_domain::future::boxed_for_debug(|| async {
                    outcome = "timeout";
                    let result = applicable_lessons(
                        store,
                        project_id.as_ref(),
                        section.as_ref(),
                        session,
                        query,
                    )
                    .await;
                    outcome = match &result {
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => "busy",
                        Err(_) => "unavailable",
                        Ok(None) => "empty",
                        Ok(Some(_)) => "hit",
                    };
                    result.ok().flatten()
                }),
            )
            .await;
            tracing::debug!(target: "bamboo.memory", phase="prompt_lessons", outcome,
                elapsed_us=started.elapsed().as_micros() as u64, "Prompt lesson lookup");
            context.map(|(body, items)| {
                lessons = Some(Box::new(SelectedLessons {
                    project_id: project_key.clone(),
                    input_id: input_id.to_owned(),
                    input_sha256: LessonExposure::message_digest(input),
                    section_id: section.as_ref().map(|id| id.as_str().to_owned()),
                    rendered_sha256: Sha256::digest(body.as_bytes()).into(),
                    items,
                }));
                body
            })
        }
        _ => {
            super::lesson_recall::clear();
            None
        }
    };
    let project_dream_section_chars = session
        .project_dream_context
        .as_ref()
        .map_or(0, |body| body.chars().count());
    let query_present = latest_user_query_text(session).is_some();
    let observability = PromptMemoryObservability {
        project_first_dream_enabled: project_dream_store.is_some(),
        latest_user_query_present: query_present,
        resolved_project_key: project_key.clone(),
        session_notes_status: "disabled".into(),
        project_memory_index_status: "disabled".into(),
        relevant_memory_status: if session.lesson_context.is_some() {
            "verified_lessons".into()
        } else {
            "disabled".into()
        },
        relevant_memory_count: session
            .lesson_context
            .as_ref()
            .map_or(0, |body| body.lines().count()),
        relevant_memory_section_chars: session
            .lesson_context
            .as_ref()
            .map_or(0, |body| body.chars().count()),
        project_dream_status: project_dream_status.into(),
        global_dream_fallback_status: "disabled".into(),
        dream_source: if session.project_dream_context.is_some() {
            "project"
        } else {
            "none"
        }
        .into(),
        project_dream_section_chars,
        context_pressure_warning_chars: context_pressure_warning.chars().count(),
        external_memory_section_chars: context.chars().count(),
        ..Default::default()
    };
    if let Ok(raw) = serde_json::to_string(&observability) {
        session
            .metadata
            .insert(PROMPT_MEMORY_OBSERVABILITY_KEY.into(), raw);
    }

    PromptMemoryExposureProvenance {
        project_id: project_key,
        query_present,
        lessons,
    }
}

async fn applicable_lessons(
    store: &MemoryStore,
    project: Option<&ProjectId>,
    section: Option<&SectionId>,
    session: &Session,
    query: &str,
) -> std::io::Result<Option<(String, Vec<ExposedLesson>)>> {
    let query = LessonQuery::new(query);
    let mut items = Vec::new();
    // Resolve one scope at a time. Never retain other scopes' clients or
    // construct a second recall future while the first one is in flight.
    for scope in [
        MemoryScope::Section,
        MemoryScope::Project,
        MemoryScope::Global,
    ] {
        let scoped;
        let source = match (scope, project, section) {
            (MemoryScope::Section, Some(project), Some(section)) => {
                scoped = store.for_section(project, section);
                &scoped
            }
            (MemoryScope::Project, Some(project), _) => {
                scoped = store.for_project(project);
                &scoped
            }
            (MemoryScope::Global, _, _) => store,
            _ => continue,
        };
        items = query.recall(source, scope).await?;
        source.filter_once(session, &mut items)?;
        if items.iter().any(|item| item.scope != scope) {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        if !items.is_empty() {
            break;
        }
    }
    Ok(render_lessons(items))
}

fn render_lessons(items: Vec<Lesson>) -> Option<(String, Vec<ExposedLesson>)> {
    // Bound the prompt without truncating an individual rule or its exceptions.
    let mut selected = Vec::new();
    let mut context = String::new();
    for item in items {
        let entry = serde_json::json!({"scope":item.scope, "id":item.id, "lesson":item.content})
            .to_string();
        if context.chars().count() + entry.chars().count() < 1200 {
            context.push_str(&entry);
            context.push('\n');
            selected.push(ExposedLesson {
                lesson_id: item.id,
                title: truncate_chars(&item.title, MAX_MEMORY_TITLE_LEN).0,
                scope: item.scope,
                generation: item.generation,
            });
        }
    }
    (!context.is_empty()).then_some((context, selected))
}

async fn read_project_dream(
    store: &MemoryStore,
    project_id: &ProjectId,
) -> (&'static str, Option<String>) {
    let result = match store
        .for_project(project_id)
        .read_dream_snapshot(MemoryScope::Project, Some(project_id.as_str()))
        .await
    {
        Ok(result) => result,
        Err(error) => {
            tracing::debug!(%project_id, kind = ?error.kind(), "Project Dream could not be read");
            return ("unavailable", None);
        }
    };
    if result.stale {
        return ("stale", None);
    }
    let Some(snapshot) = result.snapshot else {
        return ("missing", None);
    };
    let (mut body, truncated) =
        truncate_chars(snapshot.content.trim(), PROJECT_DREAM_PROMPT_MAX_CHARS);
    if truncated {
        body.push_str("\n[Snapshot excerpt ends here. Look up missing details in memory.]");
    }
    ("loaded", Some(body))
}

/// Load the agenda from Bamboo's ledger store. Jiandu memory owns a separate
/// data root and is deliberately not used to locate prospective records.
fn resolve_ledger_data_dir(explicit: Option<&Path>) -> PathBuf {
    explicit
        .map(Path::to_path_buf)
        .unwrap_or_else(bamboo_config::paths::bamboo_dir)
}

async fn load_ledger_agenda_snippet(
    ledger_data_dir: &Path,
    project_key: Option<&str>,
) -> Option<LedgerAgendaSnippet> {
    let store = LedgerStore::new(ledger_data_dir);
    let mut scopes: Vec<(LedgerScope, Option<String>)> = vec![(LedgerScope::Global, None)];
    if let Some(project_key) = project_key {
        scopes.push((LedgerScope::Project, Some(project_key.to_string())));
    }
    let snapshot = store
        .agenda(&scopes, chrono::Utc::now(), LEDGER_AGENDA_HORIZON_DAYS)
        .await
        .ok()?;
    if snapshot.is_empty() {
        return None;
    }
    let item_count = snapshot.overdue.len()
        + snapshot.today.len()
        + snapshot.upcoming.len()
        + snapshot.undated.len();
    Some(LedgerAgendaSnippet {
        content: render_ledger_agenda_lines(&snapshot),
        item_count,
    })
}

fn render_ledger_agenda_lines(snapshot: &AgendaSnapshot) -> String {
    fn push_bucket(out: &mut String, label: &str, items: &[AgendaItem]) {
        for item in items.iter().take(LEDGER_AGENDA_ITEMS_PER_BUCKET) {
            let when = item
                .anchor_at
                .map(|at| format!(" — {}", at.format("%Y-%m-%d %H:%M UTC")))
                .unwrap_or_default();
            out.push_str(&format!(
                "- [{label}] `{}` ({}) {}{}\n",
                item.id,
                item.kind.as_str(),
                item.title,
                when,
            ));
        }
        let hidden = items.len().saturating_sub(LEDGER_AGENDA_ITEMS_PER_BUCKET);
        if hidden > 0 {
            out.push_str(&format!("- [{label}] …and {hidden} more\n"));
        }
    }

    let mut out = String::new();
    push_bucket(&mut out, "OVERDUE", &snapshot.overdue);
    push_bucket(&mut out, "NEXT 24H", &snapshot.today);
    push_bucket(&mut out, "UPCOMING", &snapshot.upcoming);
    push_bucket(&mut out, "OPEN", &snapshot.undated);
    out
}

fn render_ledger_agenda_section(snippet: &LedgerAgendaSnippet) -> String {
    let mut section = String::new();
    section.push_str("### Ledger Agenda (prospective records)\n");
    section.push_str(
        "The user's open commitments from the persistent ledger — surface anything urgent \
         proactively when relevant. Times are UTC.\n",
    );
    let (content, truncated) = truncate_chars(&snippet.content, LEDGER_AGENDA_PROMPT_MAX_CHARS);
    section.push_str(&content);
    if truncated {
        section.push_str("\n_(agenda truncated; use `ledger` action=agenda for the full view)_\n");
    }
    section.push('\n');
    section
}

pub(super) fn latest_user_query_text(session: &Session) -> Option<&str> {
    latest_user_query(session).map(|input| input.content.trim())
}

fn latest_user_query(session: &Session) -> Option<&bamboo_domain::Message> {
    // A visible request with no text (e.g. an image) still starts a new
    // turn. Never inherit a previous question across that boundary.
    let message = session
        .messages
        .iter()
        .rev()
        .find(|m| bamboo_domain::is_new_user_request(m))?;
    (!message.content.trim().is_empty()).then_some(message)
}

fn render_context_pressure_warning(session: &Session) -> Option<String> {
    let usage = session.token_usage.as_ref()?;
    let denominator = if usage.max_context_tokens > 0 {
        usage.max_context_tokens
    } else {
        usage.budget_limit
    };
    if denominator == 0 {
        return None;
    }

    let pct = (usage.total_tokens as f64 / denominator as f64) * 100.0;
    if pct < CONTEXT_PRESSURE_WARNING_THRESHOLD {
        return None;
    }

    Some(format!(
        "\n> ⚠️ **Context window filling up (~{pct:.0}% used).** Older messages may be compressed. Continue the current task and consult session history if earlier details are needed.\n"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_root_defaults_to_bamboo_and_preserves_explicit_override() {
        let explicit = PathBuf::from("explicit-bamboo-root");
        assert_eq!(resolve_ledger_data_dir(Some(explicit.as_path())), explicit);
        assert_eq!(
            resolve_ledger_data_dir(None),
            bamboo_config::paths::bamboo_dir()
        );
    }

    #[test]
    fn lesson_budget_keeps_whole_lines_and_exact_identities() {
        let lesson = |id: &str, content: String| Lesson {
            id: id.into(),
            scope: MemoryScope::Section,
            title: "隐".repeat(MAX_MEMORY_TITLE_LEN + 1),
            content,
            score: 1.0,
            generation: Some("secret-generation".into()),
        };
        let overhead = render_lessons(vec![lesson("a", String::new())])
            .unwrap()
            .0
            .chars()
            .count();
        let exact = lesson("a", "案".repeat(1200 - overhead));
        let over = lesson("b", "案".repeat(1201 - overhead));
        assert!(render_lessons(vec![over.clone()]).is_none());
        let (body, items) = render_lessons(vec![over, exact, lesson("c", "extra".into())]).unwrap();
        assert_eq!(body.chars().count(), 1200);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].lesson_id, "a");
        assert_eq!(items[0].title.chars().count(), MAX_MEMORY_TITLE_LEN);
        assert_eq!(items[0].generation.as_deref(), Some("secret-generation"));
        assert!(!body.contains("secret-generation"));
    }
}
