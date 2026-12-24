use serde_json::Value;

#[derive(Debug, Default)]
pub(super) struct SingleAnswer {
    pub(super) invalid: bool,
    index: Option<u64>,
    identity: Option<String>,
    part: Option<u64>,
}

impl SingleAnswer {
    fn observe_answer_location(
        &mut self,
        index: Option<u64>,
        identity: Option<&str>,
        part: Option<u64>,
    ) {
        if let Some(index) = index {
            self.invalid |= *self.index.get_or_insert(index) != index;
        }
        if let Some(id) = identity.filter(|id| !id.is_empty()) {
            let identity = crate::providers::common::log_identity(id);
            let first = self.identity.get_or_insert_with(|| identity.clone());
            self.invalid |= *first != identity;
        }
        if let Some(part) = part {
            self.invalid |= *self.part.get_or_insert(part) != part;
        }
    }

    pub(super) fn observe(&mut self, event: &str, value: &Value) {
        if self.invalid {
            return;
        }
        let competing_choice = ["choices", "candidates"]
            .into_iter()
            .filter_map(|field| value.get(field).and_then(Value::as_array))
            .any(|choices| {
                choices.len() > 1
                    || choices.first().is_some_and(|choice| {
                        choice["index"].as_i64().is_some_and(|index| index != 0)
                    })
            });
        let invalid_chat_delta = value.pointer("/choices/0/delta").is_some_and(|delta| {
            !delta["function_call"].is_null()
                || delta["refusal"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty())
        });
        let invalid_gemini_parts = value
            .pointer("/candidates/0/content/parts")
            .and_then(Value::as_array)
            .is_some_and(|parts| {
                let tool_fields = [
                    "functionCall",
                    "functionResponse",
                    "executableCode",
                    "codeExecutionResult",
                ];
                parts
                    .iter()
                    .any(|part| tool_fields.iter().any(|key| part.get(*key).is_some()))
                    || parts
                        .iter()
                        .filter(|part| {
                            part["text"].as_str().is_some_and(|text| !text.is_empty())
                                && part["thought"] != true
                                && part.get("thinking").is_none()
                        })
                        .nth(1)
                        .is_some()
            });
        let is_tool = |item: &Value| {
            item["type"].as_str().is_some_and(|kind| {
                kind.ends_with("_call")
                    || kind.ends_with("_call_output")
                    || kind.starts_with("mcp_")
            })
        };
        let invalid_message = |item: &Value| {
            item["content"].as_array().is_some_and(|parts| {
                parts.iter().any(|part| part["type"] == "refusal")
                    || parts
                        .iter()
                        .filter(|part| part["type"] == "output_text")
                        .nth(1)
                        .is_some()
            })
        };
        let first_text_part = |item: &Value| {
            item["content"]
                .as_array()?
                .iter()
                .position(|part| part["type"] == "output_text")
                .map(|index| index as u64)
        };
        self.invalid = competing_choice || invalid_chat_delta || invalid_gemini_parts;
        match event {
            "response.completed" => {
                if let Some(items) = value
                    .pointer("/response/output")
                    .or_else(|| value.get("output"))
                    .and_then(Value::as_array)
                {
                    self.invalid |= items.iter().any(is_tool);
                    for (index, item) in items
                        .iter()
                        .enumerate()
                        .filter(|(_, item)| item["type"] == "message")
                    {
                        self.invalid |= invalid_message(item);
                        self.observe_answer_location(
                            Some(index as u64),
                            item["id"].as_str(),
                            first_text_part(item),
                        );
                    }
                }
            }
            "response.output_item.added" | "response.output_item.done" => {
                let item = &value["item"];
                self.invalid |= is_tool(item);
                if event == "response.output_item.done" && item["type"] == "message" {
                    self.invalid |= invalid_message(item);
                    self.observe_answer_location(
                        value["output_index"].as_u64(),
                        value["item_id"].as_str().or_else(|| item["id"].as_str()),
                        first_text_part(item),
                    );
                }
            }
            "response.output_text.delta"
            | "response.output_text.done"
            | "response.content_part.added"
            | "response.content_part.done" => {
                let part = value.get("part").or_else(|| value.get("content_part"));
                if matches!(
                    event,
                    "response.content_part.added" | "response.content_part.done"
                ) {
                    if part.is_some_and(|part| part["type"] == "refusal") {
                        self.invalid = true;
                    }
                    if !part.is_some_and(|part| part["type"] == "output_text") {
                        return;
                    }
                }
                self.observe_answer_location(
                    value["output_index"].as_u64(),
                    value["item_id"]
                        .as_str()
                        .or_else(|| value["item"]["id"].as_str()),
                    value["content_index"]
                        .as_u64()
                        .or_else(|| part.and_then(|part| part["index"].as_u64())),
                );
            }
            "content_block_delta" if value["delta"]["type"] == "text_delta" => {
                let index = value["index"].as_u64();
                self.invalid |= index.is_none();
                self.observe_answer_location(index, None, None);
            }
            "content_block_delta" if value["delta"]["type"] == "input_json_delta" => {
                self.invalid = true;
            }
            "response.refusal.delta" | "response.refusal.done" => {
                self.invalid = true;
            }
            _ => {}
        }
    }
}
