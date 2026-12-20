use bamboo_domain::{
    ActorActivationFinish, ActorDirectoryPort, ModelCallStatus, ModelTokenUsage,
    ProviderUsageEvidence, Session, Storage,
};
use chrono::Utc;

use super::{tests::start, *};
use crate::model_usage::MeasuredTokens;

fn measured(tokens: u64, measured_calls: u64) -> MeasuredTokens {
    MeasuredTokens {
        tokens,
        measured_calls,
    }
}

fn call(model: &str, input: u64) -> ProviderModelCallUsage {
    ProviderModelCallUsage {
        call_id: Uuid::new_v4(),
        provider_id: Some("provider".into()),
        model_id: Some(model.into()),
        status: ModelCallStatus::Success,
        usage: ProviderUsageEvidence::Confirmed {
            counts: ModelTokenUsage {
                input_tokens: Some(input),
                ..Default::default()
            },
            total_tokens: None,
        },
    }
}

#[tokio::test]
async fn root_run_usage_preserves_observations_after_terminal_reopen() -> io::Result<()> {
    for finish in [
        ActorActivationFinish::Failed,
        ActorActivationFinish::Cancelled,
    ] {
        let data = tempfile::tempdir()?;
        let store = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let root = Session::new("root-usage", "model");
        store.save_session(&root).await.unwrap();
        let run = "one-run";
        let owner = start(&store, &root, run).await;
        let partial = ProviderModelCallUsage {
            status: ModelCallStatus::Error,
            usage: ProviderUsageEvidence::Confirmed {
                counts: ModelTokenUsage {
                    input_tokens: Some(15),
                    output_tokens: Some(3),
                    reasoning_tokens: Some(2),
                    cache_read_input_tokens: Some(0),
                    cache_creation_input_tokens: Some(4),
                    cache_write_input_tokens: Some(7),
                },
                total_tokens: Some(18),
            },
            ..call("model", 0)
        };
        let cancelled = ProviderModelCallUsage {
            status: ModelCallStatus::Cancelled,
            provider_id: None,
            ..call("model", 2)
        };
        let missing = ProviderModelCallUsage {
            usage: ProviderUsageEvidence::Unavailable,
            ..call("second", 0)
        };
        for receipt in [partial, cancelled, missing, call("model", 5)] {
            store.commit_root_model_call_usage(&owner, receipt).await?;
        }
        store
            .finish_activation(&owner.fence, Utc::now(), finish)
            .await
            .unwrap();
        drop(store);

        let cold = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
        let usage = cold
            .load_root_run_model_usage(&root.id, root.created_at, run)
            .await?;
        assert_eq!(usage.total.calls, 4);
        assert_eq!(usage.total.confirmed_calls, 3);
        assert_eq!(usage.total.input_tokens, measured(22, 3));
        assert_eq!(usage.total.output_tokens, measured(3, 1));
        assert_eq!(usage.total.reasoning_tokens, measured(2, 1));
        assert_eq!(usage.total.cache_read_input_tokens, measured(0, 1));
        assert_eq!(usage.total.cache_creation_input_tokens, measured(4, 1));
        assert_eq!(usage.total.cache_write_input_tokens, measured(7, 1));
        assert_eq!(usage.total.total_tokens, measured(18, 1));
        assert_eq!(usage.by_model.len(), 3);
        assert_eq!(usage.by_model[0].provider_id, None);
        assert_eq!(usage.by_model[0].usage.input_tokens, measured(2, 1));
        assert_eq!(usage.by_model[1].model_id.as_deref(), Some("model"));
        assert_eq!(usage.by_model[1].usage.input_tokens, measured(20, 2));
        assert_eq!(usage.by_model[2].usage.calls, 1);
        assert_eq!(usage.by_model[2].usage.input_tokens, measured(0, 0));
        assert_eq!(usage.other.calls, 0);
        for (birth, id) in [
            (root.created_at, "unknown"),
            (root.created_at + chrono::TimeDelta::seconds(1), run),
        ] {
            let empty = cold.load_root_run_model_usage(&root.id, birth, id).await?;
            assert_eq!(empty.total.calls, 0);
            assert!(empty.by_model.is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn root_run_usage_bounds_groups_and_reconciles_the_remainder() -> io::Result<()> {
    let data = tempfile::tempdir()?;
    let store = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
    let root = Session::new("root-groups", "model");
    store.save_session(&root).await.unwrap();
    let dir = store.sessions_dir.join(&root.id);
    let run = "many-models";
    // Create canonical fixtures in reverse order, then repeat the last pair.
    for n in (0..66).rev().chain([65]) {
        let receipt = RootModelCallUsageReceipt {
            schema_version: SCHEMA_VERSION,
            root_session_id: root.id.clone(),
            session_created_at: root.created_at,
            run_id: run.to_owned(),
            activation_attempt: 1,
            call: call(&format!("model-{n:02}"), 3),
        };
        std::fs::write(
            dir.join(root_receipt_filename(receipt.call.call_id)),
            serde_json::to_vec(&receipt)?,
        )?;
    }
    let child = dir.join("children").join("child");
    std::fs::create_dir_all(&child)?;
    std::fs::write(
        child.join(child_receipt_filename(Uuid::new_v4())),
        b"unrelated",
    )?;
    let usage = store
        .load_root_run_model_usage(&root.id, root.created_at, run)
        .await?;
    assert_eq!(usage.by_model.len(), 64);
    assert_eq!(usage.by_model[63].model_id.as_deref(), Some("model-63"));
    assert_eq!(usage.other.input_tokens, measured(9, 3));
    assert_eq!(usage.total.input_tokens, measured(201, 67));
    assert_eq!(usage.total.calls, 67);
    Ok(())
}

#[tokio::test]
async fn root_run_usage_rejects_malformed_duplicates_and_overflow() -> io::Result<()> {
    let data = tempfile::tempdir()?;
    let store = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
    let root = Session::new("root-errors", "model");
    store.save_session(&root).await.unwrap();
    let run = "run";
    let owner = start(&store, &root, run).await;
    let large = call("first", u64::MAX);
    store
        .commit_root_model_call_usage(&owner, large.clone())
        .await?;
    let read = || store.load_root_run_model_usage(&root.id, root.created_at, run);
    let dir = store.sessions_dir.join(&root.id);
    let duplicate = dir.join(root_receipt_filename(Uuid::new_v4()));
    std::fs::copy(dir.join(root_receipt_filename(large.call_id)), &duplicate)?;
    assert_eq!(read().await.unwrap_err().kind(), io::ErrorKind::InvalidData);
    std::fs::write(&duplicate, b"{}")?;
    assert_eq!(read().await.unwrap_err().kind(), io::ErrorKind::InvalidData);
    std::fs::remove_file(duplicate)?;
    assert_eq!(read().await?.total.input_tokens, measured(u64::MAX, 1));
    store
        .commit_root_model_call_usage(&owner, call("second", 1))
        .await?;
    assert_eq!(read().await.unwrap_err().kind(), io::ErrorKind::InvalidData);
    Ok(())
}

#[tokio::test]
async fn child_run_usage_separates_siblings_and_births_even_with_the_same_run_id() -> io::Result<()>
{
    let data = tempfile::tempdir()?;
    let store = SessionStoreV2::new(data.path().to_owned()).await.unwrap();
    let root = Session::new("root-family", "model");
    store.save_session(&root).await.unwrap();
    let run = "shared-run-name";
    let owner = start(&store, &root, run).await;
    store
        .commit_root_model_call_usage(&owner, call("root", 101))
        .await?;
    let birth = root.created_at + chrono::TimeDelta::seconds(1);
    let directory =
        |child: &str| store.abs_path_from_rel(&SessionStoreV2::child_rel_path(&root.id, child));
    let cases = [
        ("first", birth, 11),
        ("sibling", birth, 17),
        ("first", root.created_at, 23),
    ];
    for (id, created_at, input) in cases {
        let receipt = ChildModelCallUsageReceipt {
            schema_version: SCHEMA_VERSION,
            root_session_id: root.id.clone(),
            child_session_id: id.to_owned(),
            session_created_at: created_at,
            run_id: run.to_owned(),
            activation_attempt: 1,
            call: call(id, input),
        };
        std::fs::create_dir_all(directory(id))?;
        std::fs::write(
            directory(id).join(child_receipt_filename(receipt.call.call_id)),
            serde_json::to_vec(&receipt)?,
        )?;
    }

    for (id, created_at, expected) in cases {
        let usage = store
            .load_child_run_model_usage(&root.id, id, created_at, run)
            .await?;
        assert_eq!(usage.total.input_tokens, measured(expected, 1));
        assert_eq!(usage.by_model.len(), 1);
        assert_eq!(usage.by_model[0].model_id.as_deref(), Some(id));
    }
    let root_usage = store
        .load_root_run_model_usage(&root.id, root.created_at, run)
        .await?;
    assert_eq!(root_usage.total.input_tokens, measured(101, 1));

    let sibling = std::fs::read_dir(directory("sibling"))?.next().unwrap()?;
    std::fs::copy(sibling.path(), directory("first").join(sibling.file_name()))?;
    let error = store
        .load_child_run_model_usage(&root.id, "first", birth, run)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    Ok(())
}
