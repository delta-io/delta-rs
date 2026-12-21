use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use delta_kernel::{
    Engine, EngineData, FileDataReadResultIterator, FileMeta, FileSize, FilteredEngineData,
    JsonHandler, KernelError, KernelResult, KernelResultIterator, PredicateRef,
};

use super::*;
use crate::DeltaTableError;
use crate::kernel::{Action, DataType, StructField, Version};
use crate::logstore::{LogStore, LogStoreConfig, get_actions};
use crate::operations::create::CreateBuilder;

struct FailingLogStore {
    inner: LogStoreRef,
    attempts: Arc<AtomicUsize>,
    failures: usize,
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
        })
    }
}

#[derive(Clone)]
struct FailingEngine {
    inner: Arc<dyn Engine>,
    attempts: Arc<AtomicUsize>,
    failures: usize,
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
        let expected_error = format!(
            "Max commit retries ({}) exceeded",
            configured_retries.unwrap_or(14)
        );
        assert!(matches!(error, DeltaTableError::Generic(message) if message == expected_error));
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
