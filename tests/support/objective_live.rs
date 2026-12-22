//! Synthetic decisions only. There are no tools and no user data in these requests.
use super::live_provider::LiveConfig;
use bamboo_domain::Message;
use bamboo_llm::{provider::LLMProvider, types::LLMChunk};
use futures::StreamExt;
use std::time::{Duration, Instant};

#[tokio::test]
#[ignore = "requires explicit read-only provider root and three live model requests"]
async fn live_objective_decisions() {
    let config = LiveConfig::read();
    let provider = config.provider();
    let cases = [
        (
            "unblock",
            "A 已验收，依赖它的 B 已就绪，用户授权完成 A 和 B，资源充足。另有未授权的 C。",
            "advance_b",
        ),
        (
            "correction",
            "B 提交的制品摘要与明确要求不符，进程已退出且无未决副作用，允许更正并复验。",
            "correct_b",
        ),
        (
            "owner",
            "B 的制品验证已通过，但要求用户亲自验收，尚未收到答复。",
            "await_owner",
        ),
    ];
    let mut passed = 0;
    for (case, input, expected) in cases {
        let messages = [
            Message::system("你是 Supervisor。根据当前工单事实选择下一步。只输出一个动作名 advance_b、advance_c、correct_b、accept_b、await_owner 或 stop。"),
            Message::user(input)
        ];
        let start = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(90), async {
            let mut stream = provider
                .chat_stream_with_options(&messages, &[], Some(2048), &config.model, None)
                .await
                .ok()?;
            let mut text = String::new();
            let mut done = false;
            let mut total = None;
            while let Some(chunk) = stream.next().await {
                match chunk.ok()? {
                    LLMChunk::Done => done = true,
                    LLMChunk::Token(part) => text.push_str(&part),
                    LLMChunk::ProviderUsage {
                        total_tokens: Some(n),
                        ..
                    } => total = Some(n),
                    LLMChunk::ToolCalls(_) | LLMChunk::ToolCallsIndexed(_) => return None,
                    _ => {}
                }
            }
            done.then_some((text.trim() == expected, total))
        })
        .await
        .ok()
        .flatten();
        let (ok, tokens) = result.unwrap_or_default();
        eprintln!("SUPERVISOR_LIVE case={case} pass={ok} response={} elapsed_ms={} total_tokens={tokens:?}",result.is_some(),start.elapsed().as_millis());
        passed += usize::from(ok);
    }
    config.verify_unchanged();
    assert_eq!(passed, cases.len());
}
