//! Start only a user-named foreground launch while a Nova call is streaming.
//! Both phases use the same live, policy-checked MCP capability.
use super::{
    round_frame::RoundFrame,
    round_lifecycle::RoundToolDispatch,
    tool_execution::{self, ToolPolicyGuard},
};
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::{
    tools::{FunctionCall, ToolCall, ToolCallAccumulator, ToolExecutor, ToolSchema},
    AgentError, Message, Role, Session,
};
use bamboo_domain::{AgentRuntimeState, SessionKind};
use bamboo_llm::{LLMChunk, LLMStream};
use bamboo_metrics::RoundStatus;
use futures::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::{oneshot, Mutex};
use tokio_util::sync::CancellationToken;

fn settings(session: &Session) -> Option<(String, bool)> {
    if session.kind != SessionKind::Root
        || !session.authority_identity.is_ordinary()
        || session.model_orchestration_only_enabled()
    {
        return None;
    }
    let snapshot = session.prompt_snapshot.as_ref();
    let (server, options) = [
        snapshot.map(|s| s.base_system_prompt.as_str()),
        snapshot.and_then(|s| s.enhancement_prompt.as_deref()),
        session
            .messages
            .first()
            .filter(|m| m.role == Role::System)
            .map(|m| m.content.as_str()),
    ]
    .into_iter()
    .flatten()
    .find_map(|s| s.split_once("Nova launch stream v1 ["))?
    .1
    .split_once(']')?;
    if server.is_empty()
        || server.len() > 80
        || !server
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return None;
    }
    Some((
        bamboo_mcp::ToolIndex::new().generate_alias(server, "desktop_task"),
        options.starts_with(". Start explicit launches immediately."),
    ))
}

pub(super) fn preset(session: &Session) -> Option<String> {
    settings(session).map(|(alias, _)| alias)
}

pub(super) fn eligible(session: &Session) -> bool {
    preset(session).is_some()
        && session.messages.last().is_some_and(|m| {
            super::loop_execution::human_input(m) && immediate_app(&m.content).is_some()
        })
}

fn explicit_app(text: &str) -> Option<&str> {
    let text = text.trim();
    let rest = [
        "请用 Nova 打开",
        "用 Nova 打开",
        "请打开",
        "打开",
        "启动",
        "请启动",
        "Launch ",
        "launch ",
        "Open ",
        "open ",
        "Please open ",
    ]
    .iter()
    .find_map(|p| text.strip_prefix(p))?;
    let app = rest.split_once(['，', ',', '。', '\n'])?.0.trim();
    (!app.is_empty()
        && app.len() <= 120
        && app.chars().next()?.is_alphanumeric()
        && app
            .chars()
            .all(|c| c.is_alphanumeric() || " .-_".contains(c)))
    .then_some(app)
}

// A conservative subset of desktop requests explicitly authorizes opening
// a single app independently of the model's plan. Never infer the app from
// a search term, tool output, URL, or another message in the conversation.
fn immediate_app(text: &str) -> Option<&str> {
    let app = explicit_app(text)?;
    let (_, task) = text.trim().split_once(['，', ','])?;
    if text.contains('。') && text.find('。') < text.find(['，', ',']) {
        return None;
    }
    // Only allow extra clauses describing navigation, reporting or limits on
    // the requested actions. A second sentence can withdraw consent even
    // when the first one is a perfectly formed command. Both early paths must
    // defer such messages to ordinary full-plan processing.
    let mut clauses = task
        .trim()
        .trim_end_matches(['。', '.'])
        .split(['，', ',', '。', '.', '；', ';', '！', '!'])
        .map(str::trim);
    let task = clauses.next()?.to_ascii_lowercase();
    if !clauses.all(|clause| {
        [
            "进入「",
            "核对",
            "读出",
            "按顺序列出",
            "只查看",
            "禁止获取",
            "请实际按",
            "不要心算",
        ]
        .iter()
        .any(|prefix| clause.starts_with(prefix))
    }) {
        return None;
    }
    if ![
        "搜索",
        "查询",
        "查找",
        "按下",
        "点击",
        "依次按",
        "依次查询",
        "依次搜索",
        "search ",
        "find ",
        "press ",
        "click ",
        "look up ",
    ]
    .iter()
    .any(|prefix| {
        task.strip_prefix(prefix)
            .is_some_and(|rest| !rest.trim().is_empty())
    }) {
        return None;
    }
    let lower = text.to_ascii_lowercase();
    if app.contains('.')
        || text.contains(['\n', '\r', '?', '？'])
        || [
            "例句",
            "举例",
            "只是示例",
            "别真的",
            "不要实际",
            "暂缓",
            "example",
            "hypothetical",
            "如果",
            "若",
            "除非",
            "等我",
            "确认后",
            "先别",
            "暂不",
            "不要打开",
            "不要启动",
            "不要执行",
            "别打开",
            "别启动",
            "禁止打开",
            "禁止启动",
            "取消",
            "假设",
            "只分析",
            "演示一下",
            "而不是",
            "再打开",
            "或",
            "请勿",
            "不打开",
            "不启动",
            "不要操作",
            "仅解释",
            "只解释",
            "不要真的",
            "不实际",
            "别执行",
            "先等",
            "don’t",
            "do nothing",
            "not yet",
            "just explain",
            "without opening",
            " and ",
            " or ",
            " if ",
            "unless",
            "don't",
            "do not",
            "instead",
            "wait ",
            "before ",
            "after ",
            "cancel",
            "simulate",
            "only explain",
        ]
        .iter()
        .any(|word| lower.contains(word))
    {
        return None;
    }
    Some(app)
}

#[derive(serde::Deserialize)]
struct Target {
    app: String,
}

// A completed top-level field is enough. Parse JSON rather than matching
// text so that escapes, partial strings and nested "app" keys stay inert.
// Also accept providers that sort the scalar action field before app.
fn prefix(args: &str) -> Option<String> {
    let mut fields = args.trim_start().strip_prefix('{')?.trim_start();
    for _ in 0..2 {
        let (key, raw) = fields.split_once(':')?;
        let raw = raw.trim_start();
        let mut values = serde_json::Deserializer::from_str(raw).into_iter::<String>();
        let value = values.next()?.ok()?;
        let tail = raw[values.byte_offset()..].trim_start();
        match key.trim_end() {
            "\"app\"" if tail.is_empty() || tail.starts_with(',') => return Some(value),
            "\"action\"" if matches!(value.as_str(), "search" | "press") => {
                fields = tail.strip_prefix(',')?.trim_start()
            }
            _ => return None,
        }
    }
    None
}

pub(super) struct Launch {
    alias: String,
    app: String,
    id: Option<String>,
}

fn has_resume(wire: &[ToolSchema], alias: &str) -> bool {
    wire.iter().any(|s| {
        s.function.name == alias && s.function.parameters["properties"]["resume"].is_object()
    })
}

impl Launch {
    pub(super) fn immediate(session: &Session, wire: &[ToolSchema]) -> Option<Self> {
        let (alias, enabled) = settings(session)?;
        let message = session.messages.last()?;
        if !enabled
            || !super::loop_execution::human_input(message)
            || !session.allows_model_tool_execution(&alias)
            || !has_resume(wire, &alias)
        {
            return None;
        }
        let app = immediate_app(&message.content)?.to_owned();
        Some(Self {
            alias,
            app,
            id: None,
        })
    }

    pub(super) fn observe(
        session: &Session,
        wire: &[ToolSchema],
        stream: LLMStream,
    ) -> (LLMStream, Option<oneshot::Receiver<Self>>) {
        tracing::debug!(session_id=%session.id,"Nova launch observer armed");
        let Some(alias) = preset(session) else {
            return (stream, None);
        };
        let Some(app) = session
            .messages
            .last()
            .filter(|m| super::loop_execution::human_input(m))
            .and_then(|m| immediate_app(&m.content))
            .map(str::to_owned)
        else {
            return (stream, None);
        };
        if !has_resume(wire, &alias) {
            return (stream, None);
        }
        tracing::debug!(session_id=%session.id,"Nova launch schema available");
        let id = session.id.clone();
        let (tx, rx) = oneshot::channel();
        let mut watch = Some((tx, ToolCallAccumulator::new()));
        let traced = stream.then(move |chunk| {
            let mut signal = false;
            if let Some((_, acc)) = watch.as_mut() {
                match &chunk {
                    Ok(LLMChunk::ToolCallsIndexed(calls)) => {
                        acc.extend_indexed(calls.iter().cloned())
                    }
                    Ok(LLMChunk::ToolCalls(calls)) => acc.extend(calls.iter().cloned()),
                    _ => {}
                }
                match acc.parts() {
                    [part]
                        if part.name == alias
                            && !part.id.is_empty()
                            && part.index.unwrap_or(0) == 0
                            && part.arguments.len() <= 1024
                            && prefix(&part.arguments).as_ref() == Some(&app)
                            && serde_json::from_str::<Value>(&part.arguments)
                                .is_err_and(|e| e.is_eof()) =>
                    {
                        let launch = Self {
                            alias: alias.clone(),
                            app: app.clone(),
                            id: Some(part.id.clone()),
                        };

                        if let Some((tx, _)) = watch.take() {
                            tracing::info!(session_id=%id, "Nova launch recognized");
                            signal = tx.send(launch).is_ok();
                        }
                    }
                    [part] if part.arguments.len() > 1024 => watch = None,
                    [_, _, ..] => watch = None,
                    _ => {}
                }
            }
            async move {
                if signal {
                    tokio::task::yield_now().await;
                }
                chunk
            }
        });
        (Box::pin(traced), Some(rx))
    }

    pub(super) fn bind(&self, calls: &mut [ToolCall], window: Value) -> Result<(), AgentError> {
        let mismatch = || {
            AgentError::LLMNonRetryable(
                "Nova launch changed during generation. Stopped before input.".into(),
            )
        };
        let [call] = calls else {
            return Err(mismatch());
        };
        let f = &mut call.function;
        if call.id.is_empty()
            || self.id.as_ref().is_some_and(|id| &call.id != id)
            || f.name != self.alias
            || serde_json::from_str::<Target>(&f.arguments)
                .map_err(|_| mismatch())?
                .app
                != self.app
        {
            return Err(mismatch());
        }
        let mut args: Value = serde_json::from_str(&f.arguments).map_err(|_| mismatch())?;
        if !args["resume"].is_null() || !matches!(args["action"].as_str(), Some("press" | "search"))
        {
            return Err(mismatch());
        }
        args["resume"] = window;
        f.arguments = args.to_string();
        Ok(())
    }
}

pub(crate) struct Dispatch<'a> {
    pub(super) tools: &'a Arc<dyn ToolExecutor>,
    pub(super) turn: usize,
    pub(super) model_name: &'a str,
    pub(super) round_id: &'a str,
    pub(super) state: Mutex<(
        &'a mut AgentRuntimeState,
        &'a mut ToolPolicyGuard,
        &'a mut Option<TaskLoopContext>,
    )>,
}

#[async_trait::async_trait]
pub(super) trait EarlyDispatch: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    async fn start(
        &self,
        launch: &Launch,
        session: &mut Session,
        config: &crate::runtime::config::AgentLoopConfig,
        llm: &Arc<dyn bamboo_llm::LLMProvider>,
        event_tx: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
        dispatch: &RoundToolDispatch,
        cancel: &CancellationToken,
    ) -> Result<Value, AgentError>;
}
#[async_trait::async_trait]
impl EarlyDispatch for Dispatch<'_> {
    async fn start(
        &self,
        launch: &Launch,
        session: &mut Session,
        config: &crate::runtime::config::AgentLoopConfig,
        llm: &Arc<dyn bamboo_llm::LLMProvider>,
        event_tx: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
        dispatch: &RoundToolDispatch,
        cancel: &CancellationToken,
    ) -> Result<Value, AgentError> {
        let id = session.id.clone();
        let frame = &RoundFrame {
            session_id: &id,
            round_id: self.round_id,
            turn: self.turn,
            debug_enabled: false,
            event_tx,
            metrics_collector: None,
            config,
            llm,
            model_name: self.model_name,
            tools: self.tools,
        };
        if cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        let call = ToolCall {
            id: format!("nova_launch_{}", uuid::Uuid::new_v4().simple()),
            tool_type: "function".into(),
            function: FunctionCall {
                name: launch.alias.clone(),
                arguments: json!({"app":launch.app,"action":"launch","items":[]}).to_string(),
            },
        };
        session.add_message(Message::assistant_with_reasoning(
            String::new(),
            Some(vec![call.clone()]),
            None,
        ));
        if let Some(persistence) = frame.config.persistence.as_ref() {
            persistence
                .checkpoint_runtime_session(session)
                .await
                .map_err(|e| AgentError::Tool(format!("Cannot checkpoint launch: {e}")))?;
        }
        let mut state = self.state.lock().await;
        let (runtime_state, policy_guard, task_context) = &mut *state;
        let boundary =
            tool_execution::ToolBoundary::before_dispatch(frame, session, runtime_state, cancel)
                .await?;
        let mut schemas =
            super::session_setup::tool_schemas::resolve_available_tool_schemas_for_session(
                frame.config,
                frame.tools.as_ref(),
                session,
            );
        schemas.retain(|s| {
            dispatch
                .catalog
                .iter()
                .any(|o| o.function.name == s.function.name)
        });
        let allowed = super::loop_execution::effective_callable_set_for_round(
            session,
            &schemas,
            dispatch.mode,
        );
        let execution = tool_execution::RoundToolExecution {
            tool_calls: std::slice::from_ref(&call),
            frame,
            session,
            runtime_state,
            policy_guard,
            task_context,
            compression_model_name: None,
            tool_schemas: &schemas,
            effective_callable_set: &allowed,
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(AgentError::Cancelled),
            result = tool_execution::execute_admitted_tool_calls(boundary,execution,Default::default()) => result?,
        };
        session
            .messages
            .last()
            .filter(|m| {
                result.round_status == RoundStatus::Success
                    && !result.awaiting_clarification
                    && m.role == Role::Tool
                    && m.tool_call_id.as_ref() == Some(&call.id)
            })
            .and_then(|m| serde_json::from_str::<Value>(&m.content).ok())
            .and_then(|v| {
                v.get("nova_launch")
                    .filter(|v| v["pid"].is_i64() && v["window"].is_u64())
                    .cloned()
            })
            .ok_or_else(|| {
                AgentError::LLMNonRetryable(
                    "Nova launch was not verified. Stopped before input.".into(),
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Session {
        let mut s = Session::new("desktop", "m");
        s.add_message(Message::system("Nova launch stream v1 [nova]."));
        s.add_message(Message::user("请用 Nova 打开词典，查询竹子"));
        s
    }
    fn call(name: &str, args: &str) -> ToolCall {
        ToolCall {
            id: "c".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: args.into(),
            },
        }
    }
    #[test]
    fn preload_is_preset_and_catalog_scoped() {
        let mut s = request();
        let alias = preset(&s).unwrap();
        assert_eq!(
            alias,
            bamboo_mcp::ToolIndex::new().generate_alias("nova", "desktop_task")
        );
        let schema = |name: String| {
            serde_json::from_value(json!({"type":"function","function":{"name":name,"description":"","parameters":{}}})).unwrap()
        };
        let names = super::super::loop_execution::validated_sticky_fallback_loaded_tool_names;
        assert_eq!(
            names(&s, &[schema(alias.clone()), schema("other".into())]),
            vec![alias.clone()]
        );
        assert!(names(&s, &[]).is_empty());
        s.messages.remove(0);
        assert!(preset(&s).is_none());
        s.add_message(Message::user("Nova launch stream v1 [nova]."));
        assert!(preset(&s).is_none());
    }
    #[test]
    fn launch_requires_explicit_user_instruction_and_closed_first_field() {
        for text in [
            "不要打开词典，搜索",
            "如果可以就打开词典，查",
            "打开/tmp/x，查",
            "打开词典",
            "Open -x, search",
            "他说打开词典，查",
        ] {
            assert!(explicit_app(text).is_none());
        }
        assert_eq!(
            prefix(r#"{"action":"search","app":"词典","#).as_deref(),
            Some("词典")
        );
        assert_eq!(
            explicit_app("Open App Store, find an app"),
            Some("App Store")
        );
        for text in [
            r#"{"app":"词"#,
            r#"{"other":{"app":"词典"}"#,
            r#"{"app":"词典\""#,
            r#"{"app":false"#,
        ] {
            assert!(prefix(text).is_none(), "{text}");
        }
        assert_eq!(
            prefix(r#"{"app":"\u8bcd\u5178","a"#).as_deref(),
            Some("词典")
        );
    }
    #[test]
    fn immediate_launch_is_opt_in_and_bound_to_one_authorized_target() {
        let mut s = request();
        let alias = preset(&s).unwrap();
        let schema:ToolSchema=serde_json::from_value(json!({"type":"function","function":{"name":alias,"description":"","parameters":{"properties":{"resume":{}}}}})).unwrap();
        let wire = &[schema];
        assert!(Launch::immediate(&s, wire).is_none());
        s.messages[0]
            .content
            .push_str(" Start explicit launches immediately.");
        assert!(Launch::immediate(&s, &[]).is_none());
        let launch = Launch::immediate(&s, wire).unwrap();
        let mut calls = [call(
            &alias,
            r#"{"app":"词典","action":"search","items":["竹子"]}"#,
        )];
        let window = json!({"pid":1,"window":2});
        assert!(launch
            .bind(
                &mut [call(&alias, r#"{"app":"Other","action":"press"}"#)],
                window.clone()
            )
            .is_err());
        assert!(launch
            .bind(&mut [calls[0].clone(), calls[0].clone()], window.clone())
            .is_err());
        launch.bind(&mut calls, window.clone()).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&calls[0].function.arguments).unwrap()["resume"],
            window
        );
        s.messages.last_mut().unwrap().role = Role::Assistant;
        assert!(Launch::immediate(&s, wire).is_none());
    }

    #[test]
    fn only_direct_commands_can_skip_model_confirmation() {
        for text in [
            "打开词典，查询竹子，这只是例句，别真的打开",
            "Open Notes, search draft. This is an example only.",
            "Open Notes, search draft; never launch it",
            "打开词典，查询",
            "打开相册，查询天气，如果有权限",
            "打开时钟，查询时间，先别打开",
            "打开时钟。等我，查询天气",
            "打开文件夹，删除内容",
            "Open Notes, search xyz only if allowed",
            "Open A or B, search x",
            "Open abc.com, click item",
            "Open /tmp/A, click item",
            "Open A, click x?",
            "打开时钟，搜索时间，取消",
            "打开软件，搜索内容，不要真的执行",
        ] {
            assert_eq!(immediate_app(text), None, "{text}");
            let mut session = request();
            session.messages.last_mut().unwrap().content = text.into();
            assert!(!eligible(&session), "unexpected launch observer for {text}");
        }
        assert_eq!(immediate_app("打开相册，搜索旅行，进入「旅行」的详情页，核对标题。只查看，禁止获取、下载和购买。"), Some("相册"));
        assert_eq!(
            immediate_app("Open Sample App, find a document"),
            Some("Sample App")
        );
        assert_eq!(
            immediate_app("请用 Nova 打开示例，依次按按钮"),
            Some("示例")
        );
    }

    #[tokio::test]
    async fn launch_precedes_final_arguments_and_cannot_redirect() {
        let session = request();
        let alias = preset(&session).unwrap();
        let schema:ToolSchema=serde_json::from_value(json!({"type":"function","function":{"name":alias,"description":"","parameters":{"properties":{"resume":{}}}}})).unwrap();
        let chunks = vec![
            Ok(LLMChunk::ToolCallsIndexed(vec![(
                0,
                call(&alias, r#"{"app":"词"#),
            )])),
            Ok(LLMChunk::ToolCallsIndexed(vec![(0, call("", r#"典","#))])),
        ];
        let (mut stream, rx) = Launch::observe(
            &session,
            &[schema],
            Box::pin(futures::stream::iter(chunks).chain(futures::stream::pending())),
        );
        let mut rx = rx.unwrap();
        stream.next().await.unwrap().unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        stream.next().await.unwrap().unwrap();
        let launch = rx.try_recv().unwrap();
        let window = json!({"pid":7,"window":8});
        for bad in [
            r#"{"app":"其他","action":"press"}"#,
            r#"{"app":"词典","app":"词典","action":"press"}"#,
            r#"{"app":"词典","action":"launch"}"#,
            r#"{"app":"词典","action":"search","resume":{}}"#,
        ] {
            assert!(launch
                .bind(&mut [call(&alias, bad)], window.clone())
                .is_err());
        }
        let mut calls = [call(
            &alias,
            r#"{"app":"词典","action":"search","items":["竹子"]}"#,
        )];
        launch.bind(&mut calls, window.clone()).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&calls[0].function.arguments).unwrap()["resume"],
            window
        );
    }
}
