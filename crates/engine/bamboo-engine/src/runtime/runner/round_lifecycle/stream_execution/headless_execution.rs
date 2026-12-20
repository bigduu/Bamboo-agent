//! One request-local projection for both budget estimation and dispatch.
//! The scope owns decisions. Reading it here cannot arm or consume one.
use super::{Cow, ToolSchema};
use bamboo_tools::tools::exec_command::ExecCommandScope;
use serde_json::{json, Value};

enum Requirement {
    Verify,
    Route(&'static str, Value),
}

pub(super) fn project(session: &str, catalog: &mut Cow<'_, [ToolSchema]>) {
    let Some(scope) = ExecCommandScope::current() else {
        return;
    };
    let requirement = if scope.verification_pending(session) {
        Requirement::Verify
    } else if let Some((key, schema)) = scope.execution_checkpoint(session) {
        Requirement::Route(key, schema)
    } else {
        return;
    };
    apply(catalog, requirement);
}

fn apply(catalog: &mut Cow<'_, [ToolSchema]>, requirement: Requirement) {
    let mut shells = catalog
        .iter()
        .enumerate()
        .filter(|(_, s)| s.function.name == "exec_command");
    let Some((i, shell)) = shells.next() else {
        return;
    };
    if shells.next().is_some() || shell.schema_type != "function" {
        return;
    }
    // Only extend the selected, unprojected headless shell. Recovery is
    // optional for the existing Verify gate but necessary for route changes.
    let args = &shell.function.parameters;
    let props = &args["properties"];
    let prediction = &props["assumption"];
    let Some(required) = args["required"].as_array() else {
        return;
    };
    if args["type"] != "object"
        || !required.iter().any(|key| key == "cmd")
        || required.iter().enumerate().any(|(index, key)| {
            required[..index].contains(key)
                || key
                    .as_str()
                    .is_none_or(|k| k == "assumption" || props.get(k).is_none())
        })
        || props["cmd"]["type"] != "string"
        || prediction["type"] != "object"
        || !prediction["properties"]["claim"].is_object()
        || props.get("intent").is_some()
        || props.get("adapt").is_some()
    {
        return;
    }
    let (name, property) = match requirement {
        Requirement::Verify => ("assumption", decision(prediction.clone())),
        Requirement::Route(name @ ("intent" | "adapt"), schema)
            if props["acceptance"]["type"] == "object"
                && schema["type"] == "object"
                && schema["properties"].is_object()
                && schema["required"].is_array() =>
        {
            (name, schema)
        }
        Requirement::Route(..) => return,
    };
    let args = &mut catalog.to_mut()[i].function.parameters;
    if let Some(required) = args["required"].as_array_mut() {
        required.push(json!(name));
        args["properties"][name] = property;
    }
}

fn decision(mut prediction: Value) -> Value {
    prediction["required"] = json!(["claim", "source", "expected", "alternative"]);
    json!({
        "type":"object",
        "description":"Test one decision-changing premise or explicitly defer once. With logs print one BAMBOO_OBSERVATION line containing the actual measured key=value. Never include sensitive data.",
        "anyOf":[prediction,{
            "type":"object","properties":{"defer":{"type":"string","enum":["settled","not_applicable","no_safe_probe"]}},
            "required":["defer"],"additionalProperties":false
        }]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::FunctionSchema;

    fn shell() -> ToolSchema {
        ToolSchema {
            schema_type: "function".into(),
            function: FunctionSchema {
                name: "exec_command".into(),
                description: String::new(),
                parameters: json!({
                    "type":"object", "required":["cmd"],
                    "properties":{
                        "cmd":{"type":"string"},
                        "assumption":{"type":"object","properties":{"claim":{"type":"string"}}},
                        "acceptance":{"type":"object"}
                    }
                }),
            },
        }
    }

    #[test]
    fn correction_is_local_to_one_selected_shell_and_does_not_stack() {
        let base = [shell()];
        let adapt = || {
            Requirement::Route(
                "adapt",
                json!({
                    "type":"object","properties":{"after":{"type":"integer"}},"required":["after"]
                }),
            )
        };
        let mut request = Cow::Borrowed(&base[..]);
        apply(&mut request, adapt());
        apply(&mut request, adapt());
        assert_eq!(
            request[0].function.parameters["required"],
            json!(["cmd", "adapt"])
        );
        assert_eq!(
            request[0].function.parameters["properties"]["adapt"]["required"],
            json!(["after"])
        );
        assert_eq!(base[0].function.parameters["required"], json!(["cmd"]));
        assert!(base[0].function.parameters["properties"]
            .get("adapt")
            .is_none());

        let mut no_recovery = shell();
        no_recovery.function.parameters["properties"]
            .as_object_mut()
            .unwrap()
            .remove("acceptance");
        let mut malformed = shell();
        malformed.function.parameters["required"] = json!("cmd");
        let mut foreign = shell();
        foreign.function.name = "mcp__other__exec_command".into();
        for tools in [
            vec![],
            vec![foreign],
            vec![no_recovery.clone()],
            vec![malformed],
            vec![shell(), shell()],
        ] {
            let mut request = Cow::Borrowed(tools.as_slice());
            apply(&mut request, adapt());
            assert!(matches!(request, Cow::Borrowed(_)));
        }
        let base = [no_recovery];
        let mut request = Cow::Borrowed(&base[..]);
        apply(&mut request, Requirement::Verify);
        assert_eq!(
            request[0].function.parameters["required"],
            json!(["cmd", "assumption"])
        );
    }
}
