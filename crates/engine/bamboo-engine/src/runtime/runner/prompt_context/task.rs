use crate::runtime::context::{
    strip_wrapped_sections, TASK_LIST_END_MARKER, TASK_LIST_START_MARKER,
};
use bamboo_domain::{LEGACY_TODO_LIST_END_MARKER, LEGACY_TODO_LIST_START_MARKER};

/// Strip a previously-injected task-list block from a (possibly persisted) system
/// prompt. The task list now rides a dedicated volatile block, but legacy
/// persisted sessions may still carry a marker-wrapped task list in the System
/// message; `normalize_base_prompt` strips it so it never re-leaks into `base`.
pub(in crate::runtime::runner) fn strip_existing_task_list(prompt: &str) -> String {
    let prompt = strip_wrapped_sections(prompt, TASK_LIST_START_MARKER, TASK_LIST_END_MARKER);
    strip_wrapped_sections(
        &prompt,
        LEGACY_TODO_LIST_START_MARKER,
        LEGACY_TODO_LIST_END_MARKER,
    )
}
