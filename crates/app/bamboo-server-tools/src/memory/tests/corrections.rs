use super::*;
use bamboo_domain::{Message, SessionCallerReference};
use bamboo_memory::memory_store::{
    CorrectionAction, CorrectionStatus, ExposedLesson, Feedback, LessonExposure, MemoryQueryResult,
};
use sha2::{Digest, Sha256};

const TITLE: &str = "Benchmark parser";
const CONTENT: &str = "Use the spectrometer fixture for parser benchmarks.";

async fn setup(
    tmp: &tempfile::TempDir,
    pending: bool,
) -> (MemoryTool, Session, String, MemoryQueryResult) {
    let mut session = Session::new("owner", "model");
    let mut tool = build_memory_tool(tmp.path());
    let home = std::env::var_os("BAMBOO_B3_SIGNED_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| tmp.path().join("home"));
    tool.memory_store =
        MemoryStore::new(tmp.path().join("memory")).with_plugin_home(home, Default::default());
    let store = &tool.memory_store;
    let scope = MemoryScope::Global;
    let proposal = invoke_json(
        &tool,
        json!({"action":"reflect","scope":"global","kind":"procedure",
        "title":TITLE,"content":CONTENT,"triggers":["benchmark parser"]}),
        &session.id,
    )
    .await;
    let id = proposal["data"]["id"].as_str().unwrap().to_owned();
    let generation = if store.supports_guarded_feedback().await.unwrap() {
        let original = store.read_lesson(scope, &id).await.unwrap();
        let confirmed = store
            .record_feedback_guarded(
                scope,
                &id,
                &original.generation,
                "owner-confirmation",
                Feedback::Confirmed,
            )
            .await
            .unwrap();
        Some(confirmed.generation)
    } else {
        store
            .record_feedback(scope, &id, "owner-confirmation", Feedback::Confirmed)
            .await
            .unwrap();
        None
    };
    let raw = store
        .query_scope(
            MemoryScope::Global,
            None,
            Some("benchmark parser"),
            None,
            None,
            None,
            &MemoryQueryOptions::default(),
        )
        .await
        .unwrap();
    assert!(raw
        .items
        .iter()
        .any(|row| row.id == id && row.status == DurableMemoryStatus::Active));
    let input = Message::user("benchmark parser");
    let reply = Message::assistant("Benchmarked.", None);
    let reply_id = reply.id.clone();
    store.record_lesson_exposure(LessonExposure {
        session_id: session.id.clone(),
        session_birth: session.created_at,
        input_id: input.id.clone(),
        reply_id: reply_id.clone(),
        input_sha256: Sha256::digest(input.content.as_bytes()).into(),
        reply_sha256: Sha256::digest(reply.content.as_bytes()).into(),
        round_id: "r".into(),
        project_id: None,
        section_id: None,
        items: vec![ExposedLesson {
            scope,
            lesson_id: id.clone(),
            title: TITLE.into(),
            // Simulate a downgrade after exposure. 0.10 cannot acknowledge the withdrawal.
            generation: generation
                .clone()
                .or_else(|| pending.then(|| "captured".into())),
        }],
    });
    session.add_message(input);
    session.add_message(reply);
    let item = store
        .corrections_for_reply(&session, &reply_id)
        .await
        .unwrap()
        .remove(0);
    let action = if pending {
        CorrectionAction::Withdraw
    } else {
        CorrectionAction::Once
    };
    let status = store
        .apply_correction(&session, &reply_id, &item.target, action)
        .await
        .unwrap();
    if !pending {
        assert_eq!(status, CorrectionStatus::Once);
    } else if generation.is_none() {
        assert_eq!(status, CorrectionStatus::Pending);
    } else {
        assert!(matches!(
            status,
            CorrectionStatus::Pending | CorrectionStatus::Withdrawn
        ));
    }
    session.add_message(Message::user("benchmark parser again"));
    tool.session_repo
        .storage()
        .save_session(&session)
        .await
        .unwrap();
    (tool, session, id, raw)
}

fn current(session: &Session) -> ToolCtx {
    let mut ctx = test_context(&session.id);
    ctx.executing_caller = Some(Arc::new(SessionCallerReference::from(session)));
    ctx
}

async fn verify_suppression(pending: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let (tool, mut session, id, raw) = setup(&tmp, pending).await;
    let store = &tool.memory_store;
    let query = json!({"action":"query","scope":"global","query":"benchmark parser","options":{"include_related":true}});
    let get = json!({"action":"get","id":id});
    // The owner's history remains readable. With an old plugin or a one-time
    // exception the lesson is still active, even as the tool hides it.
    let mut doc = store.get_memory(&id, None).await.unwrap().unwrap();
    assert!(doc.body.contains(CONTENT));
    if !pending || !store.supports_guarded_feedback().await.unwrap() {
        assert_eq!(doc.frontmatter.status, DurableMemoryStatus::Active);
    }
    for args in [
        query.clone(),
        json!({"action":"lessons","scope":"global","query":"benchmark parser"}),
        json!({"action":"inspect","scope":"global"}),
        json!({"action":"rebuild","scope":"global"}),
        json!({"action":"find_duplicates","scope":"global","title":TITLE,"content":CONTENT}),
        json!({"action":"scan_blobs","scope":"global"}),
        json!({"action":"scan_duplicates","scope":"global"}),
    ] {
        let output =
            completed_json(tool.invoke(args, current(&session)).await.unwrap()).to_string();
        assert!(
            !output.contains(&id) && !output.contains(TITLE) && !output.contains("spectrometer"),
            "{output}"
        );
    }
    assert!(tool.invoke(get.clone(), current(&session)).await.is_err());
    assert!(tool
        .invoke(json!({"action":"purge","id":id}), current(&session))
        .await
        .is_err());

    // Related rows are typed snapshots. Exercise links even when this fixture's
    // Jiandu version has not populated them in its own index.
    let access = tool
        .resolve_memory_access(None, &current(&session), None)
        .await
        .unwrap();
    let visibility = access.visibility().await.unwrap();
    let mut index = store
        .inspect_scope(MemoryScope::Global, None)
        .await
        .unwrap();
    // A withdrawn lesson is no longer in the pending outbox. Inspect and
    // rebuild cannot infer its status from a path or an ID.
    index.recent_ids = vec!["lesson_withdrawn".into(), "mem_control".into()];
    index.topic_paths = vec![
        "topics/lesson_withdrawn.md".into(),
        "topics/mem_control.md".into(),
    ];
    visibility.inspect(&mut index);
    assert_eq!(index.recent_ids, ["mem_control"]);
    assert_eq!(index.topic_paths, ["topics/mem_control.md"]);
    assert!(visibility
        .require_ids([" lesson_withdrawn "].into_iter())
        .is_err());
    let mut related = raw;
    let mut sibling = related.items.pop().unwrap();
    sibling.id = "other".into();
    sibling.status = DurableMemoryStatus::Active;
    sibling.related_ids = vec![id.clone(), "visible".into(), "lesson_withdrawn".into()];
    related.items.push(sibling);
    visibility.query(&mut related);
    assert_eq!(related.items.len(), 1);
    assert_eq!(related.items[0].related_ids, ["visible"]);
    doc.frontmatter.id = "other".into();
    doc.frontmatter.relations.related = vec![id.clone(), "visible".into()];
    doc.frontmatter.relations.supersedes = vec![id.clone()];
    doc.frontmatter.relations.contradicted_by = vec![id.clone()];
    visibility.document(&mut doc).unwrap();
    let links = doc.frontmatter.relations;
    assert_eq!(links.related, ["visible"]);
    assert!(links.supersedes.is_empty() && links.contradicted_by.is_empty());
    assert!(visibility.allows(MemoryScope::Project, &id));

    let mut stale = current(&session);
    Arc::make_mut(stale.executing_caller.as_mut().unwrap()).root_tool_authority_revision += 1;
    assert!(tool.invoke(query.clone(), stale).await.is_err());
    session.add_message(Message::user("subsequent request"));
    tool.session_repo
        .storage()
        .save_session(&session)
        .await
        .unwrap();
    let result = completed_json(tool.invoke(query, current(&session)).await.unwrap());
    assert_eq!(result.to_string().contains(&id), !pending);
    assert_eq!(tool.invoke(get, current(&session)).await.is_ok(), !pending);
}

#[tokio::test]
async fn once_covers_generic_and_related_memory_only_for_the_next_input() {
    verify_suppression(false).await;
}

#[tokio::test]
async fn withdrawal_covers_generic_and_related_memory_even_on_legacy_plugins() {
    verify_suppression(true).await;
}
