use bamboo_domain::{Role, Session};
pub(crate) const ORIGIN: &str = "host_goal_dispatch";
const PREFIX: &str = "Read-only Task assignment. Do not use tools or delegate. ";
pub(crate) fn read_only_assignment(parent: &Session, prompt: &str) -> bool {
    prompt.starts_with(PREFIX)
        || parent
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .is_some_and(|m| {
                m.metadata
                    .as_ref()
                    .is_some_and(|v| v["tool_origin"] == ORIGIN)
            })
}
