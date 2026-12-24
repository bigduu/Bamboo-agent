use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use bamboo_domain::{CapabilityLoadingMode, Message, ToolSchema};

use super::{
    LLMError, LLMProvider, LLMRequestOptions, LLMStream, ProviderModelInfo,
    ProviderVisibleToolFootprint, RequestToolSelection, Result,
};
use crate::prompt_ir::PromptIR;

/// Observes the concrete provider selected for one scoped main dispatch.
/// Observation does not authorize the provider or prove a managed origin.
#[doc(hidden)]
pub type MainDispatchObserver = Arc<dyn Fn(Arc<dyn LLMProvider>) + Send + Sync>;

tokio::task_local! {
    static MAIN_DISPATCH_OBSERVER: MainDispatchObserver;
}

/// Scope one actual main dispatch attempt. The observer is not inherited by
/// spawned tasks; a Host caller must reject a missing receipt rather than
/// inferring an unmanaged route. Nested scopes restore their outer observer.
#[doc(hidden)]
pub async fn scope_main_dispatch<F: Future>(
    observer: MainDispatchObserver,
    future: F,
) -> F::Output {
    MAIN_DISPATCH_OBSERVER.scope(observer, future).await
}

/// Report the exact Arc selected by a forwarding boundary. Returns false if
/// no observer was scoped in the current task; ordinary SDK calls keep their
/// existing behavior and the Host owns the missing-receipt failure policy.
#[doc(hidden)]
pub fn observe_main_dispatch(selected: Arc<dyn LLMProvider>) -> bool {
    MAIN_DISPATCH_OBSERVER
        .try_with(|observer| observer(selected))
        .is_ok()
}

/// Allocation identity for pairing delayed requests. Dynamic credentials
/// inside an existing provider remain the provider owner’s responsibility.
#[doc(hidden)]
#[derive(Clone)]
pub enum QueuedRouteIdentity {
    Stable(Arc<dyn LLMProvider>),
    Unmanaged,
}

/// Produce a stable, process-local identity for a known wrapper's inner Arc.
#[doc(hidden)]
pub fn queued_identity_for(provider: &Arc<dyn LLMProvider>) -> QueuedRouteIdentity {
    match provider.queued_route_identity() {
        QueuedRouteIdentity::Unmanaged => QueuedRouteIdentity::Stable(provider.clone()),
        identity => identity,
    }
}

/// Resolve a transparent mutable wrapper once, retaining the original outer
/// Arc and its existing process-wide auxiliary-budget identity.
#[doc(hidden)]
pub fn queued_snapshot_for(provider: Arc<dyn LLMProvider>) -> Result<Arc<dyn LLMProvider>> {
    match provider.queued_provider_snapshot()? {
        Some(inner) => Ok(Arc::new(QueuedBudgetProvider {
            inner,
            require_current: provider.queue_requires_current_route(),
            original: provider,
            binding: Binding::Refreshable,
        })),
        None => Ok(provider),
    }
}

/// Mark only a route admitted from a Host-managed registry snapshot.
/// The original handle and its concurrency identity remain unchanged.
#[doc(hidden)]
pub fn mark_host_queued_route(provider: Arc<dyn LLMProvider>) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: provider.clone(),
        original: provider,
        require_current: true,
        binding: Binding::Refreshable,
    })
}

/// Retain the provider selected by a dispatch while using the original outer
/// provider's process-wide auxiliary semaphore identity. This function does
/// not prove origin or admission: callers must use an independent Host guard.
/// It freezes the selected Arc, not mutable state or credentials inside it.
#[doc(hidden)]
pub fn fixed_provider_with_identity(
    selected: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: selected,
        original,
        require_current: true,
        binding: Binding::Fixed,
    })
}

/// Freeze the selected Arc for an explicitly injected provider while keeping
/// its own queue policy and the original outer semaphore identity. This is not
/// evidence of injection: the Host must have independently classified the
/// exact selected Arc as injected before using this helper.
#[doc(hidden)]
pub fn fixed_injected_provider_with_identity(
    selected: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
) -> Arc<dyn LLMProvider> {
    Arc::new(QueuedBudgetProvider {
        inner: selected,
        original,
        require_current: false,
        binding: Binding::Fixed,
    })
}

/// Retain a forwarding boundary's chosen provider across preparation and send.
/// The dispatch observer still receives the selected Arc at that same boundary.
#[doc(hidden)]
pub fn snapshot_forwarded_provider(selected: Arc<dyn LLMProvider>) -> Result<Arc<dyn LLMProvider>> {
    forwarded_provider_snapshot(selected, None)
}

/// Refuse a prepared IR request if the forwarding owner no longer selects its
/// captured route. Validate the model at dispatch, before recording its origin.
#[doc(hidden)]
pub fn guarded_snapshot_forwarded_provider(
    selected: Arc<dyn LLMProvider>,
    check_current: impl Fn(&str) -> Result<()> + Send + Sync + 'static,
) -> Result<Arc<dyn LLMProvider>> {
    forwarded_provider_snapshot(selected, Some(Box::new(check_current)))
}

type ForwardingGuard = Box<dyn Fn(&str) -> Result<()> + Send + Sync>;

fn forwarded_provider_snapshot(
    selected: Arc<dyn LLMProvider>,
    forwarding_guard: Option<ForwardingGuard>,
) -> Result<Arc<dyn LLMProvider>> {
    let inner = queued_snapshot_for(selected.clone())?;
    Ok(Arc::new(QueuedBudgetProvider {
        require_current: inner.queue_requires_current_route(),
        inner,
        original: selected,
        binding: Binding::Forwarded(forwarding_guard),
    }))
}

/// Identify native replay through immutable dispatch delegates only.
#[doc(hidden)]
pub fn native_transcript_protocol_for(
    provider: &Arc<dyn LLMProvider>,
    model: &str,
) -> Option<bamboo_domain::ProviderProtocol> {
    let mut provider = Arc::clone(provider);
    for _ in 0..32 {
        if let Some(protocol) = provider.native_transcript_protocol(model) {
            return Some(protocol);
        }
        provider = provider.fixed_gold_policy_delegate()?;
    }
    None
}

struct QueuedBudgetProvider {
    inner: Arc<dyn LLMProvider>,
    original: Arc<dyn LLMProvider>,
    require_current: bool,
    binding: Binding,
}

enum Binding {
    Refreshable,
    Fixed,
    Forwarded(Option<ForwardingGuard>),
}

#[async_trait]
impl LLMProvider for QueuedBudgetProvider {
    fn masking_activity(&self) -> crate::masking::Activity {
        self.inner.masking_activity()
    }

    fn holds_unchecked_media(&self) -> bool {
        self.inner.holds_unchecked_media()
    }

    fn fixed_gold_policy_delegate(&self) -> Option<Arc<dyn LLMProvider>> {
        Some(self.inner.clone())
    }

    fn local_dispatch_refused(&self) -> bool {
        self.inner.local_dispatch_refused()
    }

    fn queue_requires_current_route(&self) -> bool {
        self.require_current || self.inner.queue_requires_current_route()
    }

    fn queued_provider_snapshot(&self) -> Result<Option<Arc<dyn LLMProvider>>> {
        if !matches!(self.binding, Binding::Refreshable) {
            return Ok(None);
        }
        let Some(inner) = self.inner.queued_provider_snapshot()? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            inner,
            original: self.original.clone(),
            require_current: self.require_current,
            binding: Binding::Refreshable,
        })))
    }

    fn queued_route_identity(&self) -> QueuedRouteIdentity {
        queued_identity_for(&self.inner)
    }

    fn known_pre_dispatch_error(&self) -> Option<LLMError> {
        self.inner.known_pre_dispatch_error()
    }

    fn resource_allocation_identity(&self) -> Option<usize> {
        Some(
            self.original
                .resource_allocation_identity()
                .unwrap_or(Arc::as_ptr(&self.original) as *const () as usize),
        )
    }

    async fn supports_vision(&self, model: &str) -> bool {
        self.inner.supports_vision(model).await
    }

    async fn vision_support_override(&self, model: &str) -> Option<bool> {
        self.inner.vision_support_override(model).await
    }

    async fn uses_client_tool_search(&self) -> bool {
        self.inner.uses_client_tool_search().await
    }

    async fn capability_loading_mode(
        &self,
        model: &str,
        required_tool: Option<&str>,
    ) -> CapabilityLoadingMode {
        self.inner
            .capability_loading_mode(model, required_tool)
            .await
    }

    async fn request_tool_selection(&self, model: &str) -> Result<RequestToolSelection> {
        self.inner.request_tool_selection(model).await
    }

    async fn provider_visible_tool_footprint(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        model: &str,
        required_tool: Option<&str>,
    ) -> Result<ProviderVisibleToolFootprint> {
        self.inner
            .provider_visible_tool_footprint(ir, tools, model, required_tool)
            .await
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
    ) -> Result<LLMStream> {
        self.inner
            .chat_stream(messages, tools, max_output_tokens, model)
            .await
    }

    async fn chat_stream_with_options(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        self.inner
            .chat_stream_with_options(messages, tools, max_output_tokens, model, options)
            .await
    }

    async fn chat_stream_ir(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        max_output_tokens: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream> {
        if let Binding::Forwarded(guard) = &self.binding {
            if let Some(check_current) = guard {
                check_current(model)?;
            }
            if options.and_then(|options| options.request_purpose.as_deref()) == Some("agent_loop")
            {
                observe_main_dispatch(self.original.clone());
            }
        }
        self.inner
            .chat_stream_ir(ir, tools, max_output_tokens, model, options)
            .await
    }

    async fn list_models(&self) -> Result<Vec<String>> {
        self.inner.list_models().await
    }

    async fn list_model_info(&self) -> Result<Vec<ProviderModelInfo>> {
        self.inner.list_model_info().await
    }

    async fn model_info_for_request(&self, model: &str) -> Result<Option<ProviderModelInfo>> {
        self.inner.model_info_for_request(model).await
    }
}
