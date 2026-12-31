//! Independently persisted sub-agent configuration (`subagents.json`).

use crate::SubagentsConfig;

pub const FILE_NAME: &str = "subagents.json";

#[derive(Debug, Clone, Default)]
pub struct SubagentsConfigModule(pub SubagentsConfig);

crate::config_module::impl_config_module!(
    SubagentsConfigModule(SubagentsConfig),
    "subagents",
    sidecar = FILE_NAME
);
