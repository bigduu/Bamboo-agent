use bamboo_agent_core::tools::ToolSchema;
use bamboo_skills::catalog::WorkflowSource;
use bamboo_skills::store::SkillQuality;
use bamboo_skills::types::SkillDefinition;
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
pub(super) struct SkillListResponse {
    pub(super) skills: Vec<SkillDefinition>,
    pub(super) total: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) management: Option<SkillManagementSnapshot>,
}

#[derive(Serialize)]
pub(super) struct SkillManagementSnapshot {
    pub(super) revision: u64,
    pub(super) total: usize,
    pub(super) entries: Vec<SkillManagementEntry>,
}

#[derive(Serialize)]
pub(super) struct SkillManagementEntry {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) description: String,
    pub(super) source: WorkflowSource,
    pub(super) revision: u64,
    pub(super) availability: SkillAvailability,
    pub(super) quality: SkillQuality,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum SkillAvailability {
    Ready,
    Retained,
    ViewOnly,
}

#[derive(Deserialize)]
pub struct ListSkillsQuery {
    pub(super) search: Option<String>,
    pub(super) refresh: Option<bool>,
    pub(super) include_disabled: Option<bool>,
    pub(super) include_management: Option<bool>,
}

#[derive(Serialize)]
pub(super) struct AvailableToolsResponse {
    pub(super) tools: Vec<String>,
}

#[derive(Serialize)]
pub(super) struct FilteredToolsResponse {
    tools: Vec<ToolSchema>,
}

impl FilteredToolsResponse {
    pub(super) fn new(mut tools: Vec<ToolSchema>) -> Self {
        for tool in &mut tools {
            "function".clone_into(&mut tool.schema_type);
        }
        Self { tools }
    }
}

#[derive(Serialize)]
pub(super) struct AvailableWorkflowsResponse {
    pub(super) workflows: Vec<String>,
}

#[derive(Deserialize)]
pub struct FilteredToolsQuery {
    pub(super) session_id: Option<String>,
    pub(super) chat_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_list_response_serialization() {
        let response = SkillListResponse {
            skills: vec![],
            total: 0,
            management: None,
        };

        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({"skills": [], "total": 0})
        );
    }

    #[test]
    fn test_list_skills_query_deserialization() {
        let json = r#"{"search":"test"}"#;
        let query: ListSkillsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.search, Some("test".to_string()));
        assert_eq!(query.refresh, None);
    }

    #[test]
    fn test_list_skills_query_with_refresh() {
        let json = r#"{"search":"workflow","refresh":true}"#;
        let query: ListSkillsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.search, Some("workflow".to_string()));
        assert_eq!(query.refresh, Some(true));
        assert_eq!(query.include_disabled, None);
    }

    #[test]
    fn test_list_skills_query_with_include_disabled() {
        let json = r#"{"search":"workflow","refresh":true,"include_disabled":true}"#;
        let query: ListSkillsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.search, Some("workflow".to_string()));
        assert_eq!(query.refresh, Some(true));
        assert_eq!(query.include_disabled, Some(true));
    }

    #[test]
    fn test_list_skills_query_with_include_management() {
        for include_management in [true, false] {
            let query: ListSkillsQuery = serde_json::from_value(
                serde_json::json!({ "include_management": include_management }),
            )
            .unwrap();
            assert_eq!(query.include_management, Some(include_management));
        }
    }

    #[test]
    fn test_list_skills_query_empty() {
        let json = r#"{}"#;
        let query: ListSkillsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.search, None);
        assert_eq!(query.refresh, None);
        assert_eq!(query.include_management, None);
    }

    #[test]
    fn test_available_tools_response_serialization() {
        let response = AvailableToolsResponse {
            tools: vec!["bash".to_string(), "read".to_string()],
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("bash"));
        assert!(json.contains("read"));
    }

    #[test]
    fn test_available_tools_response_empty() {
        let response = AvailableToolsResponse { tools: vec![] };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"tools\":[]"));
    }

    #[test]
    fn filtered_tools_always_serialize_as_functions() {
        let parameters = serde_json::json!({
            "type": "object",
            "properties": {"command": {"type": "string"}}
        });
        let response = FilteredToolsResponse::new(vec![ToolSchema {
            schema_type: "other".into(),
            function: bamboo_agent_core::tools::FunctionSchema {
                name: "bash".into(),
                description: "Execute bash command".into(),
                parameters: parameters.clone(),
            },
        }]);
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({"tools": [{
                "type": "function",
                "function": {
                    "name": "bash",
                    "description": "Execute bash command",
                    "parameters": parameters
                }
            }]})
        );
    }

    #[test]
    fn test_available_workflows_response() {
        let response = AvailableWorkflowsResponse {
            workflows: vec!["deploy".to_string(), "test".to_string()],
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("deploy"));
        assert!(json.contains("test"));
    }

    #[test]
    fn test_filtered_tools_query_with_session() {
        let json = r#"{"session_id":"sess-123"}"#;
        let query: FilteredToolsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.session_id, Some("sess-123".to_string()));
        assert_eq!(query.chat_id, None);
    }

    #[test]
    fn test_filtered_tools_query_with_chat() {
        let json = r#"{"chat_id":"chat-456"}"#;
        let query: FilteredToolsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.session_id, None);
        assert_eq!(query.chat_id, Some("chat-456".to_string()));
    }

    #[test]
    fn test_filtered_tools_query_both() {
        let json = r#"{"session_id":"sess-123","chat_id":"chat-456"}"#;
        let query: FilteredToolsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.session_id, Some("sess-123".to_string()));
        assert_eq!(query.chat_id, Some("chat-456".to_string()));
    }

    #[test]
    fn test_filtered_tools_query_empty() {
        let json = r#"{}"#;
        let query: FilteredToolsQuery = serde_json::from_str(json).unwrap();

        assert_eq!(query.session_id, None);
        assert_eq!(query.chat_id, None);
    }

    #[test]
    fn test_filtered_tools_response_serialization() {
        let response = FilteredToolsResponse::new(vec![]);

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("\"tools\":[]"));
    }
}
