use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use delta_kernel::{
    Engine, EngineData, FileDataReadResultIterator, FileMeta, FileSize, FilteredEngineData,
    JsonHandler, KernelError, KernelResult, KernelResultIterator, PredicateRef,
};
use object_store::ObjectStoreExt as _;
use object_store::path::Path;

use super::*;
use crate::DeltaTableError;
use crate::kernel::{Action, DataType, StructField, Version};
use crate::logstore::{LogStore, LogStoreConfig, get_actions};
use crate::operations::create::CreateBuilder;
use crate::test_utils::lost_response_store::LostResponseStore;

struct FailingLogStore {
    inner: LogStoreRef,
    attempts: Arc<AtomicUsize>,
    failures: usize,
    /// When set, the next failing attempt writes the commit before it reports the error.
    write_before_failure: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl LogStore for FailingLogStore {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn read_commit_entry(&self, version: Version) -> DeltaResult<Option<Bytes>> {
        self.inner.read_commit_entry(version).await
    }

    async fn get_latest_version(&self, start_version: Version) -> DeltaResult<Version> {
        self.inner.get_latest_version(start_version).await
    }

    fn object_store(&self) -> ObjectStoreRef {
        self.inner.object_store()
    }

    fn root_object_store(&self) -> ObjectStoreRef {
        self.inner.root_object_store()
    }

    fn config(&self) -> &LogStoreConfig {
        self.inner.config()
    }

    fn engine(&self) -> Arc<dyn Engine> {
        Arc::new(FailingEngine {
            inner: self.inner.engine(),
            attempts: Arc::clone(&self.attempts),
            failures: self.failures,
            write_before_failure: Arc::clone(&self.write_before_failure),
        })
    }
}

#[derive(Clone)]
struct FailingEngine {
    inner: Arc<dyn Engine>,
    attempts: Arc<AtomicUsize>,
    failures: usize,
    write_before_failure: Arc<AtomicBool>,
}

impl Engine for FailingEngine {
    fn evaluation_handler(&self) -> Arc<dyn delta_kernel::EvaluationHandler> {
        self.inner.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn delta_kernel::StorageHandler> {
        self.inner.storage_handler()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        Arc::new(self.clone())
    }

    fn parquet_handler(&self) -> Arc<dyn delta_kernel::ParquetHandler> {
        self.inner.parquet_handler()
    }
}

impl JsonHandler for FailingEngine {
    fn parse_json(
        &self,
        json_strings: Box<dyn EngineData>,
        output_schema: KernelSchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner
            .json_handler()
            .parse_json(json_strings, output_schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        physical_schema: KernelSchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        self.inner
            .json_handler()
            .read_json_files(files, physical_schema, predicate)
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) < self.failures {
            if self.write_before_failure.swap(false, Ordering::SeqCst) {
                self.inner
                    .json_handler()
                    .write_json_file(path, data, overwrite)?;
            }
            return Err(KernelError::IOError(std::io::Error::other(
                "injected commit failure",
            )));
        }
        self.inner
            .json_handler()
            .write_json_file(path, data, overwrite)
    }
}

async fn table_with_failures(failures: usize) -> (BlindDeltaTable, LogStoreRef, Arc<AtomicUsize>) {
    let table = CreateBuilder::new()
        .with_location("memory:///")
        .with_columns([StructField::new("id", DataType::LONG, true)])
        .await
        .unwrap();
    let log_store = table.log_store();
    let attempts = Arc::new(AtomicUsize::new(0));
    let failing_store = Arc::new(FailingLogStore {
        inner: log_store.clone(),
        attempts: Arc::clone(&attempts),
        failures,
        write_before_failure: Arc::default(),
    });
    let blind = BlindDeltaTable::try_new_with_log_store(failing_store)
        .await
        .unwrap();
    (blind, log_store, attempts)
}

fn add(path: &str) -> Add {
    Add {
        path: path.to_owned(),
        size: 100,
        data_change: true,
        stats: Some(r#"{"numRecords":1}"#.to_owned()),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_blind_commit_retry_limits_and_reuse() {
    for (configured_retries, expected_attempts) in [(None, 15), (Some(0), 1), (Some(2), 3)] {
        let (mut blind, log_store, attempts) = table_with_failures(expected_attempts).await;
        if let Some(retries) = configured_retries {
            blind = blind.with_max_commit_retries(retries);
        }
        let initial_commit = log_store.read_commit_entry(0).await.unwrap().unwrap();
        let error = blind.commit(vec![add("part.parquet")]).await.unwrap_err();
        let expected_error = format!("Max commit attempts ({expected_attempts}) exceeded");
        assert!(
            matches!(&error, DeltaTableError::Generic(message) if message == &expected_error),
            "{error}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), expected_attempts);
        assert_eq!(blind.version(), 0);
        assert_eq!(log_store.read_commit_entry(1).await.unwrap(), None);
        assert_eq!(
            log_store.read_commit_entry(0).await.unwrap(),
            Some(initial_commit)
        );

        assert_eq!(blind.commit(vec![add("part.parquet")]).await.unwrap(), 1);
        assert_eq!(blind.version(), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), expected_attempts + 1);
        assert!(log_store.read_commit_entry(1).await.unwrap().is_some());
        assert_eq!(log_store.read_commit_entry(2).await.unwrap(), None);
    }
}

#[tokio::test]
async fn test_blind_commit_succeeds_on_last_retry() {
    let (blind, log_store, attempts) = table_with_failures(2).await;
    let mut blind = blind.with_max_commit_retries(2);

    assert_eq!(blind.commit(vec![add("part.parquet")]).await.unwrap(), 1);
    assert_eq!(blind.version(), 1);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    let commit = log_store.read_commit_entry(1).await.unwrap().unwrap();
    let adds = get_actions(1, &commit)
        .unwrap()
        .into_iter()
        .filter_map(|action| match action {
            Action::Add(add) => Some(add),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(adds.len(), 1);
    assert_eq!(adds[0].path, "part.parquet");
    assert_eq!(adds[0].size, 100);
    assert_eq!(log_store.read_commit_entry(2).await.unwrap(), None);
}

#[tokio::test]
async fn test_blind_commit_does_not_retry_conflicts() {
    let (blind, log_store, attempts) = table_with_failures(0).await;
    let mut stale = blind.with_max_commit_retries(20);
    let mut winner = BlindDeltaTable::try_new_with_log_store(log_store.clone())
        .await
        .unwrap();
    assert_eq!(winner.commit(vec![add("winner.parquet")]).await.unwrap(), 1);
    let winning_commit = log_store.read_commit_entry(1).await.unwrap().unwrap();

    let error = stale.commit(vec![add("loser.parquet")]).await.unwrap_err();
    assert!(matches!(error, DeltaTableError::VersionAlreadyExists(1)));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(stale.version(), 0);
    assert_eq!(
        log_store.read_commit_entry(1).await.unwrap(),
        Some(winning_commit)
    );
    assert_eq!(log_store.read_commit_entry(2).await.unwrap(), None);
}

/// Creates a table and a blind handle on a store that loses the response of the next commit put.
async fn table_losing_next_commit_response() -> (BlindDeltaTable, Arc<LostResponseStore>) {
    let store = Arc::new(LostResponseStore::default());
    let url = Url::parse("memory:///lost_blind").unwrap();
    let table = crate::DeltaTableBuilder::from_url(url.clone())
        .unwrap()
        .with_storage_backend(store.clone(), url)
        .build()
        .unwrap()
        .create()
        .with_columns([StructField::new("id", DataType::LONG, true)])
        .await
        .unwrap();
    let blind = BlindDeltaTable::try_new_with_log_store(table.log_store())
        .await
        .unwrap();
    store.lose_next_create.store(true, Ordering::SeqCst);
    (blind, store)
}

#[tokio::test]
async fn test_blind_commit_with_lost_response_commits_once() {
    let (blind, store) = table_losing_next_commit_response().await;
    let mut blind = blind.with_max_commit_retries(0);
    let options = BlindCommitOptions::default().with_transaction_id("app", 7);

    let version = blind
        .commit_with(vec![add("part.parquet")], options)
        .await
        .unwrap();

    assert_eq!(store.lost_responses().len(), 1);
    assert_eq!(version, 1);
    assert_eq!(blind.version(), 1);
    assert_eq!(blind.transaction_version("app").await.unwrap(), Some(7));
    assert_eq!(blind.log_store().read_commit_entry(2).await.unwrap(), None);
    assert_eq!(blind.commit(vec![add("next.parquet")]).await.unwrap(), 2);
}

#[tokio::test]
async fn test_blind_commit_returns_the_read_error_after_a_conflict() {
    let (mut blind, store) = table_losing_next_commit_response().await;
    *store.lost_object_read_error.lock().unwrap() = Some(object_store::Error::Generic {
        store: "LostResponseStore",
        source: "injected read failure".into(),
    });

    let error = blind.commit(vec![add("part.parquet")]).await.unwrap_err();

    // Without the read, the owner of version 1 is unknown, so this is not a conflict.
    assert!(
        error.to_string().contains("injected read failure"),
        "{error}"
    );
    assert_eq!(blind.version(), 0);
}

#[tokio::test]
async fn test_blind_commit_conflicts_when_the_winning_commit_is_missing() {
    let (mut blind, store) = table_losing_next_commit_response().await;
    *store.lost_object_read_error.lock().unwrap() = Some(object_store::Error::NotFound {
        path: "_delta_log/00000000000000000001.json".to_owned(),
        source: "injected missing commit".into(),
    });

    let error = blind.commit(vec![add("part.parquet")]).await.unwrap_err();

    assert!(
        matches!(error, DeltaTableError::VersionAlreadyExists(1)),
        "{error}"
    );
    assert!(store.lost_object_read_error.lock().unwrap().is_none());
    assert_eq!(blind.version(), 0);
}

#[tokio::test]
async fn test_blind_commit_recognizes_an_earlier_attempt() {
    let table = CreateBuilder::new()
        .with_location("memory:///")
        .with_columns([StructField::new("id", DataType::LONG, true)])
        .await
        .unwrap();
    let log_store = table.log_store();
    let attempts = Arc::new(AtomicUsize::new(0));
    // The first attempt lands but fails, the second fails without writing, the third conflicts.
    let failing_store = Arc::new(FailingLogStore {
        inner: log_store.clone(),
        attempts: Arc::clone(&attempts),
        failures: 2,
        write_before_failure: Arc::new(AtomicBool::new(true)),
    });
    let mut blind = BlindDeltaTable::try_new_with_log_store(failing_store)
        .await
        .unwrap();

    assert_eq!(blind.commit(vec![add("part.parquet")]).await.unwrap(), 1);

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(blind.version(), 1);
    assert_eq!(log_store.read_commit_entry(2).await.unwrap(), None);
}

#[tokio::test]
async fn test_blind_commit_conflicts_with_foreign_commits() {
    // Another writer can add the same file, omit the transaction ID or write other actions first.
    for winning_commit in [
        r#"{"commitInfo":{"txnId":"other"}}"#,
        r#"{"commitInfo":{"operation":"WRITE"}}"#,
        r#"{"add":{"path":"part.parquet","partitionValues":{},"size":100,"modificationTime":0,"dataChange":true}}"#,
        "",
    ] {
        // The first attempt fails without writing, so the second one meets the conflict.
        let (mut blind, log_store, attempts) = table_with_failures(1).await;
        let path = Path::from("_delta_log/00000000000000000001.json");
        log_store
            .object_store()
            .put(&path, winning_commit.into())
            .await
            .unwrap();

        let error = blind.commit(vec![add("part.parquet")]).await.unwrap_err();

        assert!(
            matches!(error, DeltaTableError::VersionAlreadyExists(1)),
            "{winning_commit}: {error}"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(blind.version(), 0);
        assert_eq!(
            log_store.read_commit_entry(1).await.unwrap().unwrap(),
            winning_commit
        );
    }
}
