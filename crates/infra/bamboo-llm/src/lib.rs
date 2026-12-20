//! LLM provider abstraction and integration for Bamboo.

pub mod cache;
pub mod error;
#[doc(hidden)]
pub mod forward_headers;
#[doc(hidden)]
pub mod gold_admission;
pub mod http_client;
mod image_budget;
pub mod magpie;
pub mod masking;
pub mod model_catalog;
mod model_vision;
pub mod models;
pub mod prompt_ir;
pub mod protocol;
pub mod provider;
pub mod provider_factory;
pub mod provider_registry;
pub mod providers;
pub mod resolved_model;
pub mod retry;
pub mod router;
mod summary_reasoning;
pub mod types;
pub mod work_text;
pub mod work_usage;

pub mod api {
    pub mod models {
        pub use crate::models::*;
    }

    pub mod stream_tool_accumulator {
        pub use crate::providers::common::stream_tool_accumulator::*;
    }
}

pub use bamboo_config::Config;
pub use cache::{CacheTtl, PromptCachePlan};
pub use error::ProxyAuthRequiredError;
pub use image_budget::{
    validate_tool_image_budget, validate_tool_result_images, MAX_TOOL_IMAGE_URL_BYTES,
};
pub use model_catalog::ModelCatalogService;
pub use models::*;
pub use prompt_ir::{Continuation, PromptIR, Segment, SegmentRole};
pub use protocol::{
    AnthropicProtocol, FromProvider, GeminiProtocol, OpenAIProtocol, ProtocolError, ProtocolResult,
    ToProvider,
};
pub use provider::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ProviderVisibleToolFootprint,
    ProviderVisibleToolSegment, ProviderVisibleToolSegmentKind,
};
pub use provider_factory::{
    create_provider, create_provider_by_name, create_provider_with_dir,
    is_configured_provider_type, validate_provider_config, AVAILABLE_PROVIDERS,
};
pub use provider_registry::ProviderRegistry;
pub use providers::{AnthropicProvider, GeminiProvider, OpenAIProvider};
pub use resolved_model::ResolvedModel;
pub use router::ProviderModelRouter;
pub use types::LLMChunk;
