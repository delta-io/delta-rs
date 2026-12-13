use deltalake_core::DeltaTable;
use deltalake_core::kernel::{CommitInfo, DataType, StructField};
use deltalake_core::logstore::commit_uri_from_version;
use deltalake_core::writer::{DeltaWriter, JsonWriter};
use futures::TryStreamExt;
use object_store::ObjectStoreExt as _;
use serde_json::json;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Returns a handle loaded at version 0 of a table whose version 1 is another engine's commit
/// with an `isolationLevel` delta-rs does not model.
async fn table_with_foreign_isolation_level_commit() -> TestResult<DeltaTable> {
    let table = DeltaTable::new_in_memory()
        .create()
        .with_columns(vec![StructField::nullable("id", DataType::INTEGER)])
        .await?;
    assert_eq!(table.version(), Some(0));

    let foreign_commit = json!({"commitInfo": {
        "timestamp": 1,
        "operation": "WRITE",
        "isolationLevel": "ReadCommitted",
        "isBlindAppend": true,
    }});
    table
        .log_store()
        .object_store()
        .put(
            &commit_uri_from_version(Some(1)),
            foreign_commit.to_string().into(),
        )
        .await?;

    Ok(table)
}

#[tokio::test]
async fn history_reads_unknown_isolation_level_as_none() -> TestResult {
    let table = table_with_foreign_isolation_level_commit().await?;

    let history: Vec<CommitInfo> = table.history(None).try_collect().await?;

    let foreign = history
        .iter()
        .find(|info| info.timestamp == Some(1))
        .expect("history should include the version 1 commit");
    assert_eq!(foreign.isolation_level, None);
    assert_eq!(foreign.operation.as_deref(), Some("WRITE"));
    assert_eq!(foreign.is_blind_append, Some(true));
    Ok(())
}

#[tokio::test]
async fn append_commits_after_unknown_isolation_level_commit() -> TestResult {
    let mut stale = table_with_foreign_isolation_level_commit().await?;

    let mut writer = JsonWriter::for_table(&stale)?;
    writer.write(vec![json!({"id": 1})]).await?;
    let version = writer.flush_and_commit(&mut stale).await?;

    assert_eq!(version, 2);
    Ok(())
}
