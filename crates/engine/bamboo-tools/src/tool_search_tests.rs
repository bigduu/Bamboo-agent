use super::*;
use bamboo_domain::FunctionSchema;
use serde_json::json;

fn schema(name: &str, description: &str, parameters: Value) -> ClassifiedToolSchema {
    ClassifiedToolSchema::new(ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: name.to_string(),
            description: description.to_string(),
            parameters,
        },
    })
    .unwrap()
}

fn names(tools: Vec<String>) -> Vec<String> {
    tools
}

#[test]
fn codex_metadata_expands_names_and_walks_parameter_descriptions_only() {
    let tool = schema(
        "create_event",
        "Create entries",
        json!({
            "type":"object", "description":"Calendar input", "properties":{
                "participants": {"type":"array", "items": {
                    "type":"object", "properties": {
                        "recipient": {"anyOf":[
                            {"type":"string", "description":"Email attendee"},
                            {"type":"object", "properties":{"timezone":{"description":"Regional offset"}}}
                        ]}
                    }
                }},
                "token":{"type":"string", "default":"secretdefault", "examples":["secretexample"],
                    "enum":["secretenum"]}
            }, "x-credential":"secretcredential"
        }),
    );
    let text = default_tool_search_text(tool.schema());
    assert!(text.contains("create_event create event"));
    for expected in [
        "Calendar input",
        "participants",
        "recipient",
        "Email attendee",
        "timezone",
        "Regional offset",
    ] {
        assert!(text.contains(expected), "missing {expected}");
    }
    for secret in [
        "secretdefault",
        "secretexample",
        "secretenum",
        "secretcredential",
    ] {
        assert!(!text.contains(secret), "indexed value {secret}");
    }
    let index = ToolSearchIndex::from_resolved_catalog(&[tool]);
    for query in ["timezone", "offset!", "attendee", "create event"] {
        assert_eq!(
            names(index.search(query, Some(1)).unwrap()),
            ["create_event"]
        );
    }
    assert!(index.search("secretcredential", None).unwrap().is_empty());
}

#[test]
fn bm25_ranks_relevant_metadata_with_exact_execution_identities() {
    let precise = schema(
        "lookup",
        "Weather forecast",
        json!({
            "type":"object", "properties":{"postal_code":{"type":"string", "description":"Forecast location"}},
            "required":["postal_code"], "additionalProperties":false
        }),
    );
    let broad = schema(
        "generic",
        "Weather reports alongside calendars scheduling contacts travel photos documents",
        json!({}),
    );
    let index = ToolSearchIndex::from_resolved_catalog(&[broad, precise.clone()]);
    let results = index.search("weather forecast", Some(2)).unwrap();
    assert_eq!(results[0], precise.execution_name());
    assert_eq!(results.len(), 2);
    assert!(index.search("zzqxvplmn", None).unwrap().is_empty());
}

#[test]
fn equal_scores_have_a_stable_identity_order_before_the_limit() {
    let catalog = (0..12)
        .rev()
        .map(|i| schema(&format!("action{i:02}"), "Forecast weather", json!({})))
        .collect::<Vec<_>>();
    let expected = vec!["action00", "action01", "action02", "action03", "action04"];
    for _ in 0..12 {
        let index = ToolSearchIndex::from_resolved_catalog(&catalog);
        assert_eq!(names(index.search("weather", None).unwrap()), expected);
    }
}

#[test]
fn only_current_deferred_tools_are_searchable_with_exact_first_aliases() {
    let catalog = [
        schema("Read", "Weather forecast", json!({})),
        schema("Workspace", "Weather forecast", json!({})),
        schema("Glob", "Find paths", json!({})),
        schema("glob", "A custom exact registration", json!({})),
        schema("weather", "Current forecast", json!({})),
    ];
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    assert_eq!(names(index.search("weather", None).unwrap()), ["weather"]);
    assert_eq!(names(index.search("tool:glob", Some(1)).unwrap()), ["glob"]);
    let alias_only = ToolSearchIndex::from_resolved_catalog(&[catalog[2].clone()]);
    assert_eq!(names(alias_only.search("glob", Some(1)).unwrap()), ["Glob"]);
    let current = ToolSearchIndex::from_resolved_catalog(&[schema(
        "weather",
        "Calendar schedule",
        json!({}),
    )]);
    assert!(current.search("forecast", None).unwrap().is_empty());
    assert_eq!(
        names(current.search("schedule", None).unwrap()),
        ["weather"]
    );
    let removed = ToolSearchIndex::from_resolved_catalog(&[]);
    assert!(removed.search("weather", None).unwrap().is_empty());
}

#[test]
fn queries_and_results_share_bounded_host_limits() {
    let index = ToolSearchIndex::from_resolved_catalog(&[schema("lookup", "Weather", json!({}))]);
    assert!(matches!(
        index.search("  ", None),
        Err(ToolSearchError::EmptyQuery)
    ));
    assert!(matches!(
        index.search("weather", Some(0)),
        Err(ToolSearchError::InvalidLimit(0))
    ));
    assert!(matches!(
        index.search("weather", Some(6)),
        Err(ToolSearchError::InvalidLimit(6))
    ));
    assert!(matches!(
        index.search(&"界".repeat(257), None),
        Err(ToolSearchError::QueryTooLong {
            actual: 257,
            maximum: 256
        })
    ));
    assert!(index.search(&"界".repeat(256), None).is_ok());
}

fn discovery_catalog() -> Vec<ClassifiedToolSchema> {
    use crate::tools::{SessionMemoryTool, SleepTool, WebFetchTool};
    use bamboo_agent_core::Tool;
    [
        WebFetchTool.to_schema(),
        SessionMemoryTool::new().to_schema(),
        SleepTool.to_schema(),
    ]
    .into_iter()
    .map(|tool| ClassifiedToolSchema::new(tool).unwrap())
    .collect()
}

#[test]
fn equivalent_queries_find_original_tools_for_each_language() {
    let index = ToolSearchIndex::from_resolved_catalog(&discovery_catalog());
    let mut misses = Vec::new();
    for (expected, queries) in [
        ("WebFetch", ["fetch url", "打开网页"]),
        ("memory", ["session notes", "读取会话笔记"]),
        ("Sleep", ["pause seconds", "等待几秒"]),
    ] {
        for query in queries {
            let results = index.search(query, Some(3)).unwrap();
            if results.first().map(String::as_str) != Some(expected) {
                misses.push((query, results));
            }
        }
    }
    assert!(misses.is_empty(), "{misses:?}");
    // Appending the reported phrases to the descriptions also matched
    // these unrelated requests. Keep them out of the held-out corpus.
    for query in ["打开文件", "读取日志", "等待用户授权"] {
        assert!(index.search(query, Some(3)).unwrap().is_empty(), "{query}");
    }
}

fn evaluation_catalog() -> Vec<ClassifiedToolSchema> {
    let mut catalog = discovery_catalog();
    for (name, text) in [
        ("clock", "Read a timestamp in seconds"),
        ("shortener", "Shorten a URL"),
        ("weather", "Fetch a weather forecast"),
        ("player", "Pause a podcast"),
        ("sessions", "List session names"),
        ("notebook", "Search project notes"),
    ] {
        catalog.push(schema(name, text, json!({})));
    }
    for i in 0..96 {
        catalog.push(schema(
            &format!("calendar_{i}"),
            "Find events on a calendar",
            json!({}),
        ));
    }

    catalog
}

#[test]
fn bilingual_paraphrases_and_identifiers_keep_the_top_rank_in_a_large_catalog() {
    let index = ToolSearchIndex::from_resolved_catalog(&evaluation_catalog());
    for (tool, queries) in [
        (
            "WebFetch",
            [
                "请帮我访问这个网址",
                "获取网页内容",
                "讀取網頁",
                "抓取URL",
                "tool:WebFetch",
            ],
        ),
        (
            "memory",
            [
                "查看本次会话的笔记",
                "读一下会话笔记",
                "讀取對話筆記",
                "查看session笔记",
                "tool/memory",
            ],
        ),
        (
            "Sleep",
            [
                "暂停两秒钟",
                "等一下，三秒",
                "等待幾秒",
                "暂停5seconds",
                "Sleep",
            ],
        ),
    ] {
        for query in queries {
            let hits = index.search(query, Some(3)).unwrap();
            assert_eq!(hits.first().map(String::as_str), Some(tool), "{query}");
        }
    }
    let negatives = [
        "绘制网页原型",
        "打开文件夹",
        "查询日历",
        "打开网址收藏夹",
        "读取会议笔记",
        "会话列表",
        "新建笔记本",
        "查找项目记录",
        "暂停播放器",
        "当前时间是几秒",
        "等待队列长度",
        "读取秒表",
    ];
    for query in negatives {
        assert!(index.search(query, Some(3)).unwrap().is_empty(), "{query}");
    }
}

fn pause_catalog() -> Vec<ClassifiedToolSchema> {
    let mut catalog = evaluation_catalog();
    catalog.push(schema(
        "worker_wait",
        "Wait for a job or child task to finish with a timeout in seconds",
        json!({}),
    ));
    catalog
}

#[test]
fn timed_pause_phrases_find_only_eligible_tools_with_both_concepts() {
    let mut catalog = pause_catalog();
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    catalog.retain(|tool| tool.execution_name() != "Sleep");
    let unavailable = ToolSearchIndex::from_resolved_catalog(&catalog);
    let mut misses = Vec::new();
    for query in [
        "请实际暂停两秒钟",
        "實際等待 3 秒",
        "停顿半秒",
        "延时 2.5 秒",
        "请实际暂停 0.01 秒",
        "delay 2 秒",
        "wait 4s",
        "wait for 0.01 seconds",
        "please wait for one second",
        "delay 0.75 sec",
        "2-second pause",
    ] {
        let hits = index.search(query, Some(3)).unwrap();
        let absent = unavailable.search(query, Some(3)).unwrap();
        if hits != ["Sleep"] || !absent.is_empty() {
            misses.push((query, hits, absent));
        }
    }
    assert!(misses.is_empty(), "{misses:?}");
}

#[test]
fn duration_queries_preserve_vendor_timers_and_literal_phrases() {
    for (query, description) in [
        ("delay 2 seconds", "Delay for a specified number of seconds"),
        ("delay 2 秒", "Delay for a specified number of seconds"),
        ("等待一秒", "Wait for a specified number of seconds"),
        ("sleep 3 seconds", "Sleep for a duration in seconds"),
        ("wait 1 second", "Wait for the specified number of seconds"),
        ("wait 4s", "Wait 4s"),
        ("Please wait 4s!", "Wait 4s"),
    ] {
        let index = ToolSearchIndex::from_resolved_catalog(&[
            schema("vendor::hold", description, json!({})),
            schema("clock", "Read a timestamp in seconds", json!({})),
        ]);
        assert_eq!(
            index.search(query, Some(1)).unwrap(),
            ["vendor::hold"],
            "{query}"
        );
    }
}

#[test]
fn general_waits_and_timeouts_do_not_request_a_timed_pause() {
    let index = ToolSearchIndex::from_resolved_catalog(&pause_catalog());
    for query in [
        "等一下",
        "等候用户批准",
        "等待子任务完成",
        "等待作业 3 秒",
        "设置超时两秒",
        "wait",
        "wait for someone",
        "wait for a child task",
        "wait 3s for a job",
        "timeout 2s",
    ] {
        let hits = index.search(query, Some(3)).unwrap();
        assert!(
            !hits.iter().any(|name| name == "Sleep"),
            "{query}: {hits:?}"
        );
    }
    for query in ["wait for a job", "child task timeout in seconds"] {
        assert_eq!(index.search(query, Some(1)).unwrap(), ["worker_wait"]);
    }
}

#[test]
fn a_deadline_for_a_reply_is_not_a_duration_for_a_pause() {
    let catalog = [
        schema(
            "vendor::reply",
            "Wait up to 10 seconds for a reply",
            json!({}),
        ),
        schema(
            "vendor::answer",
            "Wait for an answer, in seconds",
            json!({"properties":{"timeout_secs":{"type":"number"}}}),
        ),
    ];
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    for query in ["delay 2s", "请等待两秒"] {
        let hits = index.search(query, None).unwrap();
        assert!(hits.is_empty(), "{query}: {hits:?}");
    }
    assert_eq!(
        index.search("wait for a reply", Some(1)).unwrap(),
        ["vendor::reply"]
    );
}

#[test]
fn bilingual_terms_do_not_widen_single_keyword_hits_or_override_literal_metadata() {
    let mut catalog = vec![
        schema("links", "Shorten a URL", json!({})),
        schema("feed", "Fetch sports results", json!({})),
        schema("topics", "List session names", json!({})),
        schema("reminders", "Organize notes", json!({})),
        schema("timer", "Show time in seconds", json!({})),
        schema("music", "Pause playback", json!({})),
    ];
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    for query in [
        "打开网页",
        "读取会话笔记",
        "等待几秒",
        "打开 URL",
        "会话 notes",
        "等待 5 seconds",
    ] {
        assert!(index.search(query, Some(3)).unwrap().is_empty(), "{query}");
    }

    catalog.extend(discovery_catalog());
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    for (query, expected) in [
        ("打开 URL", "WebFetch"),
        ("会话 notes", "memory"),
        ("等待 5 seconds", "Sleep"),
    ] {
        assert_eq!(index.search(query, Some(3)).unwrap(), [expected]);
    }
    catalog.push(schema("reader", "打开网页", json!({})));
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    assert_eq!(index.search("打开网页", Some(1)).unwrap(), ["reader"]);
}

// Kept separate from the reported examples and the three mixed-language
// regression controls. Include less structured paraphrases as well.
#[test]
fn held_out_discovery_queries() {
    let index = ToolSearchIndex::from_resolved_catalog(&evaluation_catalog());
    let mut total = 0;
    let mut top1 = 0;
    let mut top3 = 0;
    let mut empty = 0;
    for (tool, queries) in [
        (
            "WebFetch",
            [
                "請幫我讀取這個網頁的內容",
                "帮我浏览该链接",
                "用网址看一下正文",
                "fetch 这个网页",
                "读取一下 URL",
                "tool/WebFetch",
            ],
        ),
        (
            "memory",
            [
                "给我显示当前会话的笔记",
                "請查看對話筆記",
                "之前聊的内容记在哪了",
                "read 会话笔记",
                "查看 session 的笔记",
                "tool:memory",
            ],
        ),
        (
            "Sleep",
            [
                "休眠 10 秒",
                "等候幾秒鐘",
                "过半分钟再继续",
                "pause 三秒",
                "请等待 2.5s",
                "tool:Sleep",
            ],
        ),
    ] {
        for query in queries {
            let hits = index.search(query, Some(3)).unwrap();
            total += 1;
            top1 += usize::from(hits.first().is_some_and(|hit| hit == tool));
            top3 += usize::from(hits.iter().any(|hit| hit == tool));
            empty += usize::from(hits.is_empty());
        }
    }
    let negatives = [
        "网页配色",
        "保存网址书签",
        "提取文件路径",
        "删除链接",
        "清理对话",
        "打开会议记录",
        "查找读书笔记",
        "整理项目笔记",
        "倒计时界面",
        "播放两秒",
        "暂停音乐",
        "延迟是多少",
    ];
    let false_candidates: usize = negatives
        .iter()
        .map(|query| index.search(query, Some(3)).unwrap().len())
        .sum();
    eprintln!("discovery: positives={total} top1={top1} top3={top3} empty={empty} negatives={} false_candidates={false_candidates}", negatives.len());
    assert!(top1 >= 15 && top3 >= 15 && empty <= 3);
    assert_eq!(false_candidates, 0);
}

#[test]
fn translated_ties_use_the_existing_order_and_limit() {
    let catalog =
        ["z_reader", "a_reader", "b_reader"].map(|name| schema(name, "Fetch a URL", json!({})));
    let index = ToolSearchIndex::from_resolved_catalog(&catalog);
    assert_eq!(
        index.search("打开网页", Some(2)).unwrap(),
        ["a_reader", "b_reader"]
    );
    assert_eq!(
        index.search("tool:z_reader", Some(1)).unwrap(),
        ["z_reader"]
    );
}

#[test]
fn plugin_references_keep_exact_owners_across_bilingual_ties() {
    // Simulate independent registrations with the same public operation.
    // Never strip a namespace or manufacture a builtin from a translated hit.
    let mut catalog = ["zeta::lookup", "beta::lookup", "acme::lookup"]
        .map(|name| schema(name, "Read session notes", json!({"type":"object"})));
    for _ in 0..2 {
        let index = ToolSearchIndex::from_resolved_catalog(&catalog);
        for query in ["session notes", "读取会话笔记", "查看session笔记"] {
            assert_eq!(
                index.search(query, Some(2)).unwrap(),
                ["acme::lookup", "beta::lookup"]
            );
        }
        assert_eq!(
            index.search("tool:zeta::lookup", Some(1)).unwrap(),
            ["zeta::lookup"]
        );
        catalog.reverse();
    }
}

#[test]
fn literal_mixed_metadata_survives_spacing_and_case_variations() {
    let index = ToolSearchIndex::from_resolved_catalog(&[schema("reader", "打开 URL", json!({}))]);
    for query in [
        "打开 URL",
        "打开  URL",
        "打开 url",
        "打开\tuRL",
        "打开 URL !",
        "打开 URL。",
        "打开 url！？",
    ] {
        assert_eq!(index.search(query, Some(1)).unwrap(), ["reader"], "{query}");
    }
}
