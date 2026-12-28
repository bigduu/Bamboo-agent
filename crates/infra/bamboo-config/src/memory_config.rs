//! Independently persisted memory configuration (`memory.json`).

use crate::MemoryConfig;

pub const FILE_NAME: &str = "memory.json";

#[derive(Debug, Clone, Default)]
pub struct MemoryConfigModule(pub Option<MemoryConfig>);

crate::config_module::impl_config_module!(
    MemoryConfigModule(Option<MemoryConfig>),
    "memory",
    sidecar = FILE_NAME
);
