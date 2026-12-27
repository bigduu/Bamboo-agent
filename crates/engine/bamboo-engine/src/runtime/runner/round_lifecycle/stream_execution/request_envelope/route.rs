use bamboo_agent_core::Session;
use bamboo_domain::{
    provider_transcript_boundary_sha256, ModelContextResetReason, ProviderFamily, ProviderProtocol,
};

/// Unknown providers still have a cache boundary. Only a native family with
/// a complete boundary can activate or replay a provider transcript.
pub(super) struct TranscriptRoute {
    pub(super) family: Option<ProviderFamily>,
    pub(super) boundary: Option<String>,
}

impl TranscriptRoute {
    pub(super) fn resolve(
        name: Option<&str>,
        provider_type: Option<&str>,
        native_protocol: Option<ProviderProtocol>,
    ) -> Self {
        let native_gemini = native_protocol == Some(ProviderProtocol::GeminiGenerateContentV1Beta);
        let family = if native_gemini {
            Some(ProviderFamily::Gemini)
        } else {
            ProviderFamily::from_provider_type(provider_type)
                .filter(|family| *family != ProviderFamily::Gemini)
        };
        let boundary = provider_transcript_boundary_sha256(
            name,
            if native_gemini {
                Some("gemini")
            } else {
                provider_type
            },
        );
        Self { family, boundary }
    }

    pub(super) fn replay_key(&self) -> Option<(ProviderFamily, ProviderProtocol, &str)> {
        let family = self.family?;
        let protocol = match family {
            ProviderFamily::OpenAi | ProviderFamily::Copilot => ProviderProtocol::OpenAiResponsesV1,
            ProviderFamily::Anthropic => ProviderProtocol::AnthropicMessages2023_06_01,
            ProviderFamily::Gemini => ProviderProtocol::GeminiGenerateContentV1Beta,
        };
        Some((family, protocol, self.boundary.as_deref()?))
    }

    /// Initial activation seeds the route without discarding the first prefix.
    pub(super) fn reconcile(&self, session: &mut Session) -> bool {
        let transcript = &session.provider_transcript;
        let had_prior_route = transcript.active_family().is_some()
            || transcript.active_protocol().is_some()
            || transcript.active_provider_boundary_sha256().is_some()
            || !transcript.groups().is_empty();
        let changed = match self.replay_key() {
            Some((family, protocol, boundary)) => session
                .activate_provider_transcript_route(family, protocol, boundary)
                .expect("canonical provider family/protocol/boundary must be valid"),
            None => session.deactivate_provider_transcript_route(),
        };
        let switched = changed && had_prior_route;
        if switched {
            session.reset_model_context_epoch(ModelContextResetReason::ProviderSwitch);
        }
        switched
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_and_activation_share_the_same_route_across_protocols() {
        use ProviderFamily::{Anthropic, Copilot, Gemini, OpenAi};
        use ProviderProtocol::{
            AnthropicMessages2023_06_01, GeminiGenerateContentV1Beta, OpenAiResponsesV1,
        };
        let mut session = Session::new("root", "model");
        for (index, (provider, native, family, protocol)) in [
            ("openai", None, OpenAi, OpenAiResponsesV1),
            ("copilot", None, Copilot, OpenAiResponsesV1),
            ("anthropic", None, Anthropic, AnthropicMessages2023_06_01),
            (
                "compatible",
                Some(GeminiGenerateContentV1Beta),
                Gemini,
                GeminiGenerateContentV1Beta,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let route = TranscriptRoute::resolve(Some("account"), Some(provider), native);
            let (actual_family, actual_protocol, boundary) = route.replay_key().unwrap();
            assert_eq!((actual_family, actual_protocol), (family, protocol));
            assert_eq!(route.reconcile(&mut session), index != 0);
            assert_eq!(session.provider_transcript.active_family(), Some(family));
            assert_eq!(
                session.provider_transcript.active_protocol(),
                Some(protocol)
            );
            assert_eq!(
                session
                    .provider_transcript
                    .active_provider_boundary_sha256(),
                Some(boundary)
            );
            assert!(!route.reconcile(&mut session));
        }
        let compat = TranscriptRoute::resolve(Some("account"), Some("gemini"), None);
        assert!(compat.boundary.is_some());
        assert!(compat.replay_key().is_none());
        assert!(compat.reconcile(&mut session));
        assert!(!compat.reconcile(&mut session));
        assert_eq!(session.provider_transcript.active_family(), None);
    }
}
