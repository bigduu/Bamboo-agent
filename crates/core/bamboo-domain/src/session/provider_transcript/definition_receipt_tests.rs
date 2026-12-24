use super::*;
use crate::ToolSchema;
use serde_json::json;

fn schema() -> ToolSchema {
    serde_json::from_value(json!({
        "type":"function","function":{
            "name":"lookup","description":"",
            "parameters":{"a":{"min":1,"max":5},"list":[1,2],"nullable":null}
        }
    }))
    .unwrap()
}

// Deliberately lose every host constraint to exercise collisions.
fn lower(s: &ToolSchema) -> Value {
    json!({"type":"function","name":s.function.name,"description":s.function.description,
        "parameters":{},"strict":false,"defer_loading":true})
}

fn output(s: &ToolSchema) -> ProviderTranscriptItem {
    ProviderTranscriptItem::try_from_openai_client_search("search", std::slice::from_ref(s), lower)
        .unwrap()
}

fn historic(payload: Value) -> ProviderTranscriptItem {
    ProviderTranscriptItem::try_from_payload(
        ProviderFamily::OpenAi,
        ProviderProtocol::OpenAiResponsesV1,
        ProviderTranscriptOrigin::HostToolSearch,
        ProviderTranscriptAuthor::ToolResult,
        payload,
    )
    .unwrap()
}

fn group(item: ProviderTranscriptItem) -> ProviderTranscriptGroup {
    ProviderTranscriptGroup::new(1, 1, "anchor".into(), None, "a".repeat(64), vec![item]).unwrap()
}

fn admitted(groups: &[ProviderTranscriptGroup], s: &ToolSchema) -> bool {
    !current_openai_client_tool_names(groups, std::slice::from_ref(s), lower).is_empty()
}

#[test]
fn legacy_item_and_group_keep_their_original_bytes_and_ids() {
    let current = output(&schema());
    let old = historic(current.payload().clone());
    assert_eq!(old.id(), "pti_OpenAiToolSearchOutput_9a03c9b8f97ec1d0e789e4a09abcee7d7c5d9fa8d4a49d6ee1b478ed1df57a91");
    let original = group(old);
    assert_eq!(
        original.id(),
        "ptg_146a37d38e650c0a247601a7e1f9a99da81cfd8306b652395b15486cba8156dc"
    );
    let bytes = serde_json::to_string(&original).unwrap();
    assert!(!bytes.contains("definition_receipts"));
    let resumed: ProviderTranscriptGroup = serde_json::from_str(&bytes).unwrap();
    assert_eq!(serde_json::to_string(&resumed).unwrap(), bytes);
    assert_eq!(resumed.items()[0].payload(), current.payload());
    assert!(!admitted(&[resumed], &schema()));
}

#[test]
fn canonical_equivalence_and_lossy_projection_collisions() {
    let a = schema();
    let mut equivalent = a.clone();
    equivalent.function.parameters = json!({"nullable":null,"list":[1,2],"a":{"max":5,"min":1}});
    let first = group(output(&a));
    assert_eq!(group(output(&equivalent)), first);
    assert!(admitted(std::slice::from_ref(&first), &equivalent));

    for replacement in [
        json!({"a":{"min":2,"max":5},"list":[1,2],"nullable":null}),
        json!({"a":{"min":1,"max":5},"list":[2,1],"nullable":null}),
        json!({"a":{"min":1,"max":5},"list":[1,2]}),
        json!({"a":{"min":1,"max":5},"list":[1,2],"nullable":false}),
    ] {
        let mut b = a.clone();
        b.function.parameters = replacement;
        let second = group(output(&b));
        assert_eq!(first.items()[0].payload(), second.items()[0].payload());
        assert_ne!(first.items()[0].id(), second.items()[0].id());
        assert_ne!(first.id(), second.id());
        assert!(!admitted(std::slice::from_ref(&first), &b));
        let history = [first.clone(), second];
        assert!(admitted(&history, &b));
        assert!(!admitted(&history, &a));
    }
    let mut b = a.clone();
    b.function.description = "replaced".into();
    assert!(!admitted(std::slice::from_ref(&first), &b));
    b = a.clone();
    b.function.name = "Lookup".into();
    assert!(!admitted(std::slice::from_ref(&first), &b));
    b = a;
    b.schema_type = "custom".into();
    assert!(!admitted(&[first], &b));
}

#[test]
fn projection_changes_require_new_evidence_even_when_host_is_unchanged() {
    let s = schema();
    let original = group(output(&s));
    assert!(
        current_openai_client_tool_names([&original], &[s], |schema| {
            let mut wire = lower(schema);
            wire["parameters"] = json!({"type":"object"});
            wire
        })
        .is_empty()
    );
}

#[test]
fn client_builder_checks_each_selected_entry_and_allows_empty_results() {
    let build = ProviderTranscriptItem::try_from_openai_client_search;
    let s = schema();
    assert!(build("search", &[s.clone(), s.clone()], lower).is_err());
    assert!(build("", std::slice::from_ref(&s), lower).is_err());
    assert!(build("search", &[s], |schema| {
        let mut wire = lower(schema);
        wire["name"] = json!("Lookup");
        wire
    })
    .is_err());
    let empty = build("search", &[], lower).unwrap();
    assert_eq!(empty.payload()["tools"], json!([]));
    assert!(!admitted(&[group(empty)], &schema()));
}

#[test]
fn permissive_old_payloads_cannot_supply_missing_or_defaulted_evidence() {
    let item = output(&schema());
    let receipts = item.definition_receipts.clone().unwrap();
    for field in ["parameters", "description", "strict", "defer_loading"] {
        for missing in [false, true] {
            let mut old = item.payload().clone();
            let tool = &mut old["tools"][0];
            if missing {
                tool.as_object_mut().unwrap().remove(field);
            } else {
                tool[field] = Value::Null;
            }
            if !missing || matches!(field, "description" | "defer_loading") {
                let history = [group(item.clone()), group(historic(old.clone()))];
                assert!(!admitted(&history, &schema()));
            }
            assert!(ProviderTranscriptItem::try_from_parts(
                item.family,
                item.protocol,
                item.origin,
                item.author,
                old,
                Some(receipts.clone())
            )
            .is_err());
        }
    }
    for (field, value) in [
        ("strict", json!(true)),
        ("defer_loading", json!(false)),
        ("output_schema", json!({})),
        ("allowed_callers", json!(null)),
    ] {
        let mut payload = item.payload().clone();
        payload["tools"][0][field] = value;
        assert!(ProviderTranscriptItem::try_from_parts(
            item.family,
            item.protocol,
            item.origin,
            item.author,
            payload,
            Some(receipts.clone())
        )
        .is_err());
    }
    let mut payload = item.payload().clone();
    payload["tools"] = json!([{"type":"namespace","name":"shadow","tools":payload["tools"]}]);
    assert!(ProviderTranscriptItem::try_from_parts(
        item.family,
        item.protocol,
        item.origin,
        item.author,
        payload,
        Some(receipts)
    )
    .is_err());
}

#[test]
fn wire_rejects_tampering_and_never_exposes_local_evidence_to_the_provider() {
    let entry = output(&schema());
    let serialized = serde_json::to_value(&entry).unwrap();
    assert_eq!(
        serde_json::from_value::<ProviderTranscriptItem>(serialized.clone()).unwrap(),
        entry
    );
    assert_eq!(entry.payload(), &serialized["payload"]);
    assert!(!entry.payload().to_string().contains("definition_receipts"));
    let debug = format!("{entry:?}");
    assert!(!debug.contains("lookup"));
    assert!(!debug.contains(serialized["definition_receipts"][0].as_str().unwrap()));
    for (field, replacement) in [
        ("definition_receipts", Value::Null),
        ("definition_receipts", json!([])),
        ("definition_receipts", json!(["z".repeat(64)])),
        ("definition_receipts", json!(["b".repeat(64)])),
        (
            "definition_receipts",
            json!(["a".repeat(64), "b".repeat(64)]),
        ),
        ("kind", json!("open_ai_tool_search_call")),
        ("origin", json!("provider")),
        ("author", json!("model")),
        ("family", json!("copilot")),
    ] {
        let mut damaged = serialized.clone();
        damaged[field] = replacement;
        assert!(serde_json::from_value::<ProviderTranscriptItem>(damaged).is_err());
    }
    let mut incomplete = serialized;
    incomplete["payload"]["status"] = json!("in_progress");
    assert!(serde_json::from_value::<ProviderTranscriptItem>(incomplete).is_err());
    let mut record = serde_json::to_value(group(entry.clone())).unwrap();
    record["items"][0] = serde_json::to_value(historic(entry.payload().clone())).unwrap();
    assert!(serde_json::from_value::<ProviderTranscriptGroup>(record).is_err());
}
