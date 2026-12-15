//! ACP v1 client for provisioned Workers. The generic trusted-agent profile
//! cannot opt into these credentials or request Worker approvals.
mod claude;
pub use claude::{resolve_claude_code_state_dir, ClaudeProfile};

pub mod codex;
mod process;
use bamboo_agent_core::{AgentEvent, TokenUsage, ToolResult};
use bamboo_server::acp_runtime::{Adapter, Status as AdapterStatus};
use bamboo_subagent::{
    executor::{ChildOutcome, EventSink, SteerInbox},
    executor_util::{build_rehydrated_turn, write_json_atomic},
    proto::RunSpec,
};
use process::{terminate_child, ProcessTreeChild};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout, Command},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const LIMIT: usize = 10 * 1024 * 1024;
const APPROVAL_WAIT: Duration = Duration::from_secs(300);

/// Resolve only the selected Worker profile after permission admission. The
/// caller races this whole operation against cancellation before staging keys.
async fn runtime(
    adapter: Adapter,
    events: &EventSink,
    logical_session: &str,
    require_managed: bool,
) -> Result<AdapterStatus, String> {
    let data = bamboo_config::paths::bamboo_dir();
    if !require_managed {
        let current = adapter.status_in(&data).await;
        if current.ready {
            return Ok(current);
        }
    }
    events.emit(progress(logical_session,json!({"phase":"acp_install","package":adapter.package(),
        "version":adapter.version(),"message":format!("Preparing {} {}",adapter.package(),adapter.version())}))).await;
    adapter.install(&data).await.map_err(|error| {
        format!(
            "Cannot prepare {} {}: {error}",
            adapter.package(),
            adapter.version()
        )
    })
}

/// A Worker activation represents one turn. Keep the typed Host fields on
/// every frame, including protocol-specific progress between model events.
fn progress(session: &str, mut details: Value) -> Value {
    let base = json!(AgentEvent::RunnerProgress {
        session_id: session.to_string(),
        round_count: 1,
    });
    for (key, value) in base.as_object().expect("RunnerProgress is an object") {
        details[key] = value.clone();
    }
    details
}

struct Activation {
    command: Command,
    name: &'static str,
    version: &'static str,
    mode: String,
    params: Value,
    binding: Value,
    state: Option<PathBuf>,
    relay: bool,
}

fn logical_id<'a>(spec: &'a RunSpec, fallback: &'a str) -> &'a str {
    spec.logical_session
        .as_ref()
        .map(|s| s.session_id.as_str())
        .or_else(|| {
            spec.permission_policy
                .as_ref()
                .map(|s| s.session_id.as_str())
        })
        .unwrap_or(fallback)
}

async fn run(
    mut activation: Activation,
    logical_session: &str,
    spec: RunSpec,
    events: &EventSink,
    steer: SteerInbox,
    cancel: CancellationToken,
) -> Result<ChildOutcome, String> {
    if cancel.is_cancelled() {
        return Ok(ChildOutcome::cancelled());
    }
    let key = hex::encode(Sha256::digest(
        json!([
            activation.name,
            spec.logical_session,
            logical_id(&spec, ""),
            spec.project_id,
            activation.params["cwd"],
            activation.binding
        ])
        .to_string()
        .as_bytes(),
    ));
    let file = activation
        .state
        .as_ref()
        .map(|d| d.join(format!("acp-{key}.json")));
    let mut previous = None;
    if let Some(path) = &file {
        if spec.messages.is_empty() {
            if let Err(e) = tokio::fs::remove_file(path).await {
                if e.kind() != std::io::ErrorKind::NotFound {
                    return Err("cannot clear previous ACP state".into());
                }
            }
        } else {
            match tokio::fs::read(path).await {
                Ok(bytes) => {
                    let record: Value =
                        serde_json::from_slice(&bytes).map_err(|_| "invalid ACP state")?;
                    if record["binding"] != key {
                        return Err("ACP session binding mismatch".into());
                    }
                    previous = Some(identity(&record)?)
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err("cannot read ACP state".into()),
            }
        }
    }
    let cmd = &mut activation.command;
    cmd.kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = ProcessTreeChild::new(cmd.spawn().map_err(|e| {
        format!(
            "start {} ACP adapter {}: {e}",
            activation.name, activation.version
        )
    })?);
    let mut client = Client {
        logical_session,
        steer,
        input: child.stdin.take().ok_or("ACP input unavailable")?,
        output: BufReader::new(child.stdout.take().ok_or("ACP output unavailable")?),
        events,
        session: None,
        text: String::new(),
        last_message: None,
        decisions: HashSet::new(),
        usage: TokenUsage::default(),
        relay: activation.relay,
        codex: activation.name == Adapter::Codex.package(),
        edits: Default::default(),
    };
    let outcome = tokio::select! {
        biased;
        _=cancel.cancelled()=>Ok(false),
        result=client.turn(&activation,previous,&spec)=>result,
    };
    if !matches!(outcome, Ok(true)) {
        if let Some(session) = client.session.clone() {
            let _=timeout(Duration::from_millis(250),client.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}}))).await;
        }
    }
    terminate_child(&mut child).await;
    if !outcome? || cancel.is_cancelled() {
        return Ok(ChildOutcome::cancelled());
    }
    if let Some(path) = file {
        write_json_atomic(&path, &json!({"binding":key,"sessionId":client.session})).await?;
    }
    events
        .emit(json!(AgentEvent::Complete {
            usage: client.usage
        }))
        .await;
    Ok(ChildOutcome::completed(client.text))
}

fn identity(value: &Value) -> Result<String, String> {
    value["sessionId"]
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 512)
        .map(str::to_owned)
        .ok_or_else(|| "bad ACP session identity".into())
}

struct Client<'a> {
    logical_session: &'a str,
    codex: bool,
    steer: SteerInbox,
    edits: std::collections::HashMap<String, Value>,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    events: &'a EventSink,
    session: Option<String>,
    text: String,
    last_message: Option<String>,
    decisions: HashSet<String>,
    usage: TokenUsage,
    relay: bool,
}

impl Client<'_> {
    async fn send(&mut self, value: Value) -> Result<(), String> {
        let mut data = serde_json::to_vec(&value).map_err(|_| "invalid ACP frame")?;
        data.push(b'\n');
        if data.len() > LIMIT {
            return Err("oversized ACP input".into());
        }
        self.input
            .write_all(&data)
            .await
            .map_err(|_| "ACP input closed".into())
    }

    async fn turn(
        &mut self,
        a: &Activation,
        previous: Option<String>,
        spec: &RunSpec,
    ) -> Result<bool, String> {
        let resumed = timeout(Duration::from_secs(60), self.setup(a, previous))
            .await
            .map_err(|_| "ACP setup timed out")??;
        let prompt = if resumed {
            spec.assignment.clone()
        } else {
            build_rehydrated_turn(&spec.messages, &spec.assignment)
        };
        // Delegated tasks must never trigger adapter slash commands.
        let prompt = if prompt.trim_start().starts_with('/') {
            format!("Task:\n{prompt}")
        } else {
            prompt
        };
        let reply = self
            .request(
                4,
                "session/prompt",
                json!({"sessionId":self.session,"prompt":[{"type":"text","text":prompt}]}),
            )
            .await?;
        if let Some(u) = reply.get("usage") {
            self.usage.prompt_tokens = u["inputTokens"].as_u64().unwrap_or_default();
            self.usage.completion_tokens = u["outputTokens"].as_u64().unwrap_or_default();
            self.usage.total_tokens = self
                .usage
                .prompt_tokens
                .saturating_add(self.usage.completion_tokens);
        }
        match reply["stopReason"].as_str() {
            Some("end_turn") if self.codex && self.text.trim().is_empty() => {
                Err("empty Codex reply".into())
            }
            Some("end_turn") => Ok(true),
            Some("cancelled") => Ok(false),
            _ => Err("ACP turn interrupted".into()),
        }
    }

    async fn setup(&mut self, a: &Activation, previous: Option<String>) -> Result<bool, String> {
        let init = self
            .request(
                1,
                "initialize",
                json!({"protocolVersion":1,"clientCapabilities": {"session":{"notices":{}}}}),
            )
            .await?;
        if init["protocolVersion"] != 1
            || init["agentInfo"]["name"] != a.name
            || init["agentInfo"]["version"] != a.version
        {
            return Err(format!("expected {} {} speaking ACP v1", a.name, a.version));
        }
        let mut params = a.params.clone();
        let mut resumed = false;
        let setup = if let Some(id) = previous {
            if init["agentCapabilities"]["loadSession"] != true {
                return Err("ACP loading unsupported".into());
            }
            params["sessionId"] = json!(id);
            let setup = self.request(2, "session/load", params).await?;
            if setup.is_null() {
                // Only an exact missing-transcript response permits a new session.
                let fresh = self.request(5, "session/new", a.params.clone()).await?;
                self.session = Some(identity(&fresh)?);
                fresh
            } else {
                if setup.get("sessionId").is_some() && identity(&setup)? != id {
                    return Err("changed ACP session".into());
                }
                self.session = Some(id);
                resumed = true;
                setup
            }
        } else {
            let setup = self.request(2, "session/new", params).await?;
            self.session = Some(identity(&setup)?);
            setup
        };
        if !setup["modes"]["availableModes"]
            .as_array()
            .is_some_and(|m| m.iter().any(|v| v["id"] == a.mode))
        {
            return Err("requested ACP permission mode unavailable".into());
        }
        if setup["modes"]["currentModeId"] != a.mode {
            self.request(
                3,
                "session/set_mode",
                json!({"sessionId":self.session,"modeId":a.mode}),
            )
            .await?;
        }
        // codex-acp generates a title with an extra model request unless a
        // title already exists. Never rename an existing user session.
        if self.codex && !resumed {
            let title = "Bamboo Worker";
            let reply = self
                .request(
                    6,
                    "session/set_title",
                    json!({"sessionId":self.session,"title":title}),
                )
                .await?;
            if reply["title"] != title {
                return Err("Codex did not confirm the Worker title".into());
            }
        }
        Ok(resumed)
    }

    async fn request(&mut self, id: u64, method: &str, params: Value) -> Result<Value, String> {
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await?;
        let prompt = method == "session/prompt";
        let mut approvals = tokio::task::JoinSet::<(Value, Option<String>)>::new();
        let mut pending = std::collections::HashMap::<Value, tokio::task::AbortHandle>::new();
        let mut seen = HashSet::new();
        let mut line = Vec::new();
        let mut steering = None;
        let mut sequence = 10u64;
        let mut listening = prompt;

        loop {
            // read_until retains partial bytes if a host reply wins this select.
            let mut reader = (&mut self.output).take((LIMIT + 1 - line.len()) as u64);
            tokio::select! {
                biased;
                read=reader.read_until(b'\n',&mut line)=>{read.map_err(|_|"ACP read failure")?;}
                message=self.steer.recv(), if listening && steering.is_none()=>{
                    let Some(message)=message else {listening=false; continue};
                    if self.codex {
                        sequence+=1;
                        steering=Some(sequence);
                        // Do not let a late instruction start an independent turn.
                        self.send(json!({"jsonrpc":"2.0","id":sequence,"method":"_session/steering",
                            "params":{"sessionId":self.session,"prompt":[{"type":"text","text":message}],
                                "_meta":{"steering":{"idleBehavior":"promptRequired"}}}})).await?;
                    } else {
                        self.events.emit(progress(self.logical_session,json!({"phase":"steer_rejected","message":"Claude adapter cannot steer a live turn"}))).await;
                    }
                    continue;
                }
                Some(result)=approvals.join_next(), if !approvals.is_empty()=>{
                    let (rid,option)=match result {
                        Ok(v)=>v,
                        Err(e) if e.is_cancelled()=>continue,
                        Err(_)=>return Err("approval bridge failed".into())
                    };
                    if pending.remove(&rid).is_some(){
                        self.respond(&rid,option).await?;
                    }
                    continue;
                }
            }
            if line.len() > LIMIT || line.last() != Some(&b'\n') {
                return Err("truncated or oversized ACP output".into());
            }
            let frame: Value = serde_json::from_slice(&line).map_err(|_| "invalid ACP JSON")?;
            line.clear();
            if frame["jsonrpc"] != "2.0" {
                return Err("bad ACP frame".into());
            }
            let Some(name) = frame["method"].as_str() else {
                if steering.is_some() && frame["id"].as_u64() == steering {
                    steering = None;
                    if frame["result"]["outcome"] != "injected" || frame.get("error").is_some() {
                        self.events.emit(progress(self.logical_session,json!({"phase":"steer_rejected","message":"Codex did not accept steering"}))).await;
                    } else {
                        self.events
                            .emit(progress(
                                self.logical_session,
                                json!({"phase":"steer_injected"}),
                            ))
                            .await;
                    }
                    continue;
                }
                if steering.is_some() && frame["id"] == id {
                    self.events.emit(progress(self.logical_session,json!({"phase":"steer_rejected","message":"Codex turn ended before steering acknowledgement"}))).await;
                }
                if method == "session/load" && frame["id"] == id && frame.get("result").is_none() {
                    let error = &frame["error"];
                    let expected = params["sessionId"]
                        .as_str()
                        .ok_or("missing load identity")?;
                    if (error["code"] == -32002 && error["data"]["sessionId"] == expected)
                        || (error["code"] == -32603
                            && error["data"]["details"]
                                == format!("no rollout found for thread id {expected}"))
                    {
                        return Ok(Value::Null);
                    }
                }
                if frame["id"] != id || frame.get("error").is_some() || !frame["result"].is_object()
                {
                    return Err(format!(
                        "ACP {method} failed (code {})",
                        frame["error"]["code"].as_i64().unwrap_or_default()
                    ));
                }
                return Ok(frame["result"].clone());
            };
            let params = &frame["params"];
            if let Some(rid) = frame.get("id") {
                if name == "session/request_permission" {
                    if !matches!(rid, Value::String(_) | Value::Number(_))
                        || seen.len() >= 4096
                        || !seen.insert(rid.clone())
                    {
                        return Err("invalid or repeated ACP permission request".into());
                    }
                    if prompt
                        && self.session.is_some()
                        && params["sessionId"].as_str() == self.session.as_deref()
                        && pending.len() < 32
                    {
                        if let Some(job) = self.permission(params) {
                            let key = rid.clone();
                            pending.insert(
                                rid.clone(),
                                approvals.spawn(async move { (key, job.await) }),
                            );
                            continue;
                        }
                    }
                    self.respond(rid, None).await?;
                } else {
                    self.send(json!({"jsonrpc":"2.0","id":rid,"error":{"code":-32601,"message":"unsupported"}})).await?;
                }
            } else if name == "$/cancel_request" {
                if let Some(task) = pending.remove(&params["requestId"]) {
                    task.abort();
                }
            } else if prompt && name == "session/update" {
                if self.session.is_none() || params["sessionId"].as_str() != self.session.as_deref()
                {
                    return Err("foreign ACP update".into());
                }
                self.update(&params["update"]).await?;
            }
        }
    }

    async fn respond(&mut self, id: &Value, decision: Option<String>) -> Result<(), String> {
        let outcome = match decision {
            Some(option) => json!({"outcome":"selected","optionId":option}),
            None => json!({"outcome":"cancelled"}),
        };
        self.send(json!({"jsonrpc":"2.0","id":id,"result":{"outcome":outcome}}))
            .await
    }

    fn permission(
        &mut self,
        p: &Value,
    ) -> Option<impl std::future::Future<Output = Option<String>> + Send + 'static> {
        let call = &p["toolCall"];
        let id = call["toolCallId"].as_str()?;
        if !self.relay
            || id.is_empty()
            || self.decisions.len() >= 4096
            || !self.decisions.insert(id.to_owned())
        {
            return None;
        }
        let host = self.events.host()?.clone();
        let options = p["options"].as_array()?;
        let selected = |kind: &str| {
            let mut matches = options.iter().filter(|v| v["kind"] == kind);
            let option = matches.next()?["optionId"].as_str()?;
            (!option.is_empty()
                && matches.next().is_none()
                && options.iter().filter(|v| v["optionId"] == option).count() == 1)
                .then(|| option.to_string())
        };
        let allow = selected("allow_once")?;
        let deny = if self.codex {
            if allow != "allow_once" {
                return None;
            }
            codex::rejection(options)?.to_string()
        } else {
            selected("reject_once")?
        };
        let body = if self.codex {
            codex::approval(call, self.edits.remove(id))?
        } else {
            let tool = call["name"]
                .as_str()
                .filter(|s| !s.is_empty() && *s != "AskUserQuestion")?;
            let input = call["rawInput"].as_object()?;
            json!({"tool_name":tool,"input":input,"tool_call_id":id,"question":call["title"]})
        };
        Some(async move {
            let approved = timeout(APPROVAL_WAIT, host.approval_call(body))
                .await
                .ok()?
                .ok()?["approved"]
                .as_bool()?;
            Some(if approved { allow } else { deny })
        })
    }

    async fn update(&mut self, update: &Value) -> Result<(), String> {
        if self.codex && update["sessionUpdate"] == "tool_call" && update["kind"] == "edit" {
            let id = update["toolCallId"]
                .as_str()
                .ok_or("missing edit identity")?;
            if self.edits.len() >= 32 || self.edits.insert(id.to_owned(), update.clone()).is_some()
            {
                return Err("duplicate or excessive edit requests".into());
            }
        }
        let event = match update["sessionUpdate"].as_str() {
            Some("session_notice" | "notice") => {
                self.events
                    .emit(progress(
                        self.logical_session,
                        json!({"phase":"notice",
                    "message":update.get("title").unwrap_or(&update["message"]),
                    "description":update["description"],"severity":update["severity"]}),
                    ))
                    .await;
                return Ok(());
            }
            Some(kind @ ("agent_message_chunk" | "agent_thought_chunk")) => {
                let text = update["content"]["text"]
                    .as_str()
                    .filter(|_| update["content"]["type"] == "text")
                    .ok_or("expected ACP text")?;
                if kind == "agent_message_chunk" {
                    // Stream all commentary to the UI. Only return the final
                    // Codex message to the parent, joining deltas by item id.
                    if self.codex && !text.is_empty() {
                        if let Some(id) = update["messageId"].as_str().filter(|s| !s.is_empty()) {
                            if self.last_message.as_deref() != Some(id) {
                                self.text.clear();
                                self.last_message = Some(id.to_owned());
                            }
                        }
                    }
                    if self.text.len() + text.len() > LIMIT {
                        return Err("oversized ACP result".into());
                    }
                    self.text.push_str(text);
                    AgentEvent::Token {
                        content: text.into(),
                    }
                } else {
                    AgentEvent::ReasoningToken {
                        content: text.into(),
                    }
                }
            }
            Some("tool_call") => AgentEvent::ToolStart {
                tool_call_id: update["toolCallId"]
                    .as_str()
                    .ok_or("missing tool identity")?
                    .to_owned(),
                tool_name: update["name"]
                    .as_str()
                    .or(update["title"].as_str())
                    .unwrap_or("ACP")
                    .into(),
                arguments: update["rawInput"].clone(),
            },
            Some("tool_call_update") => {
                let tool_call_id = update["toolCallId"]
                    .as_str()
                    .ok_or("missing tool identity")?
                    .to_owned();
                if matches!(update["status"].as_str(), Some("completed" | "failed")) {
                    self.edits.remove(&tool_call_id);
                }
                let text = update["content"]
                    .to_string()
                    .chars()
                    .take(20000)
                    .collect::<String>();
                match update["status"].as_str() {
                    Some("completed") => AgentEvent::ToolComplete {
                        tool_call_id,
                        result: ToolResult::text(true, text),
                    },
                    Some("failed") => AgentEvent::ToolError {
                        tool_call_id,
                        error: text,
                    },
                    _ => return Ok(()),
                }
            }
            _ => return Ok(()),
        };
        self.events.emit(json!(event)).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
