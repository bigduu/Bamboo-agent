use serde::{Deserialize, Serialize};

/// Provider-agnostic reasoning effort levels.
///
/// These values are surfaced to clients and sent through the selected protocol
/// without changing the chosen level. Unsupported values return provider errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    #[serde(rename = "none")]
    Disabled,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

/// The single canonical fallback used when no reasoning effort is configured
/// anywhere in the resolution chain (session → request → provider default).
///
/// This is the ONE place the `"medium"` default is defined. Every site that
/// needs a concrete terminal default must reference this constant rather than
/// hardcoding a level, so the frontend display and the backend stay in lockstep.
pub const DEFAULT_REASONING_EFFORT: ReasoningEffort = ReasoningEffort::Medium;

impl Default for ReasoningEffort {
    fn default() -> Self {
        DEFAULT_REASONING_EFFORT
    }
}

impl ReasoningEffort {
    /// Parse a case-insensitive string into [`ReasoningEffort`].
    pub fn parse(value: &str) -> Option<Self> {
        let normalized = value.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "none" => Some(Self::Disabled),
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" => Some(Self::Xhigh),
            "max" => Some(Self::Max),
            _ => None,
        }
    }

    /// Return the canonical lowercase representation (provider-agnostic).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "none",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasoning_effort_wire_names_are_canonical() {
        use ReasoningEffort::*;
        for (level, name, mixed) in [
            (Disabled, "none", "NoNe"),
            (Low, "low", "Low"),
            (Medium, "medium", "MeDiUm"),
            (High, "high", "hIgH"),
            (Xhigh, "xhigh", "XhIgH"),
            (Max, "max", "MaX"),
        ] {
            assert_eq!(level.as_str(), name);
            for input in [
                name.to_string(),
                name.to_uppercase(),
                mixed.to_string(),
                format!(" \t{name}\n\u{00A0}"),
            ] {
                assert_eq!(ReasoningEffort::parse(&input), Some(level), "{input:?}");
            }
            let wire = serde_json::json!(name);
            assert_eq!(serde_json::to_value(level).unwrap(), wire);
            assert_eq!(
                serde_json::from_value::<ReasoningEffort>(wire).unwrap(),
                level
            );
            assert!(serde_json::from_value::<ReasoningEffort>(serde_json::json!(mixed)).is_err());
        }
    }

    #[test]
    fn invalid_reasoning_effort_names_are_rejected() {
        for invalid in [
            "", "invalid", "unknown", "extreme", "ultra", "lo", "med", "hi", "xhi", "low1",
            "2medium", "high3", "low!", "@medium", "high#", "$xhigh",
        ] {
            assert_eq!(ReasoningEffort::parse(invalid), None, "{invalid}");
            assert!(
                serde_json::from_value::<ReasoningEffort>(serde_json::json!(invalid)).is_err(),
                "{invalid}"
            );
        }
    }
}
