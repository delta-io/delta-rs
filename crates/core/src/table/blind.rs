//! Blind append-only Delta table implementation
//!
//! This module provides [BlindDeltaTable], a lightweight table representation
//! optimized for append-only write operations. Unlike [`DeltaTable`], it skips loading
//! file statistics during initialization, significantly reducing load time for large tables.
//!
//! # Example
//!
//! ```ignore
//! use deltalake_core::BlindDeltaTable;
//! use deltalake_core::writer::{DeltaWriter, RecordBatchWriter};
//!
//! let mut table = BlindDeltaTable::try_new("s3://bucket/table").await?;
//! let mut writer = RecordBatchWriter::for_blind_appends(&table)?;
//! writer.write(batch).await?;
//!
//! let adds = writer.flush().await?;
//! table.commit(adds).await?;
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::parse_json_to_struct;
use delta_kernel::schema::SchemaRef as KernelSchemaRef;
use delta_kernel::table_features::TableFeature;
use delta_kernel::table_properties::TableProperties;
use delta_kernel::transaction::{CommitResult, CommittedTransaction, UpdateTableOperation};
use tracing::warn;
use url::Url;

use super::builder::ensure_table_uri;
use super::config::TablePropertiesExt;
use crate::DeltaResult;
use crate::kernel::models::actions::serde_path::encode_path;
use crate::kernel::{Add, Metadata, Protocol, Snapshot};
use crate::logstore::{LogStoreRef, ObjectStoreRef, StorageConfig};

/// Default number of retries after the initial blind commit attempt.
const BLIND_COMMIT_MAX_RETRIES: usize = 14;

/// Longest time a handle commits without checking that it is still at the latest version.
///
/// The log retention can be shorter than the one this handle loaded, so don't rely on it alone.
const MAX_UNCHECKED_IDLE_TIME: Duration = Duration::from_secs(60 * 60);

/// Options for committing files and application transaction IDs atomically.
#[derive(Debug, Clone, Default)]
pub struct BlindCommitOptions {
    transaction_ids: Vec<(String, i64)>,
}

impl BlindCommitOptions {
    /// Record an application transaction version alongside the files.
    ///
    /// IDs must be unique per commit; the kernel sets `lastUpdated` to the commit timestamp.
    /// This does not deduplicate batches; check [`BlindDeltaTable::transaction_version`]
    /// before replaying them.
    pub fn with_transaction_id(mut self, app_id: impl Into<String>, version: i64) -> Self {
        self.transaction_ids.push((app_id.into(), version));
        self
    }
}

/// A Delta table optimized for blind append-only write operations.
///
/// `BlindDeltaTable` loads only the table metadata (protocol, schema, properties)
/// without scanning file statistics. This makes it ideal for:
///
/// - Large tables with many files where stats parsing is expensive
/// - Append-only workloads that don't need to read existing data
/// - High-throughput write scenarios
///
/// # Type Safety
///
/// This type intentionally does not expose methods like `files()` or `log_data()`
/// that would require loading file statistics. This prevents accidental use of
/// operations like merge or delete that are incompatible with append-only tables.
///
/// # Kernel Transaction API
///
/// This implementation uses the Kernel Transaction API directly for commits,
/// bypassing the `CommitBuilder` used by the standard `DeltaTable`. This provides
/// a more lightweight commit path optimized for append-only workloads.
#[derive(Debug, Clone)]
pub struct BlindDeltaTable {
    log_store: LogStoreRef,
    snapshot: Snapshot,
    max_commit_retries: usize,
    /// The last time the version of this handle was known to be the latest one.
    latest_at: SystemTime,
}

impl BlindDeltaTable {
    /// Create a new [`BlindDeltaTable`] from a table URI.
    ///
    /// This loads only the table metadata without parsing file statistics.
    ///
    /// # Arguments
    ///
    /// * `table_uri` - The URI of the Delta table (e.g., "s3://bucket/table", "/path/to/table")
    ///
    /// # Example
    ///
    /// ```ignore
    /// let table = BlindDeltaTable::try_new("s3://bucket/my-table").await?;
    /// ```
    pub async fn try_new(table_uri: impl AsRef<str>) -> DeltaResult<Self> {
        Self::try_new_with_options(table_uri, HashMap::new()).await
    }

    /// Create a new [`BlindDeltaTable`] with storage options.
    ///
    /// # Arguments
    ///
    /// * `table_uri` - The URI of the Delta table
    /// * `storage_options` - Backend-specific storage options
    pub async fn try_new_with_options(
        table_uri: impl AsRef<str>,
        storage_options: HashMap<String, String>,
    ) -> DeltaResult<Self> {
        let table_url = ensure_table_uri(table_uri)?;
        let storage_config = StorageConfig::parse_options(storage_options)?;
        let log_store = crate::logstore::logstore_for(&table_url, storage_config)?;

        Self::try_new_with_log_store(log_store).await
    }

    /// Create a new [`BlindDeltaTable`] from an existing log store.
    ///
    /// # Arguments
    ///
    /// * `log_store` - The log store to use
    pub async fn try_new_with_log_store(log_store: LogStoreRef) -> DeltaResult<Self> {
        let latest_at = SystemTime::now();
        let snapshot = Snapshot::try_new(log_store.as_ref(), None).await?;

        Ok(Self {
            log_store,
            snapshot,
            max_commit_retries: BLIND_COMMIT_MAX_RETRIES,
            latest_at,
        })
    }

    /// Set this handle's retry limit for retryable commit I/O errors.
    ///
    /// Defaults to 14 retries (15 total attempts). Zero disables retries.
    /// Version conflicts return immediately. Storage-client retries are separate.
    pub fn with_max_commit_retries(mut self, max_commit_retries: usize) -> Self {
        self.max_commit_retries = max_commit_retries;
        self
    }

    /// Get a reference to the underlying log store.
    pub fn log_store(&self) -> LogStoreRef {
        self.log_store.clone()
    }

    /// Get a reference to the object store.
    pub fn object_store(&self) -> ObjectStoreRef {
        self.log_store.object_store()
    }

    /// Get the table URL.
    pub fn table_url(&self) -> &Url {
        self.log_store.root_url()
    }

    /// Get the table version.
    pub fn version(&self) -> u64 {
        self.snapshot.version()
    }

    /// Return this snapshot's retained transaction version for `app_id`, or `None`.
    ///
    /// Does not refresh the snapshot. Lookup failures return errors. If log cleanup removed a
    /// commit that this snapshot still needs, reopen the table.
    pub async fn transaction_version(&self, app_id: impl ToString) -> DeltaResult<Option<i64>> {
        self.snapshot
            .application_transaction_version(self.log_store.as_ref(), app_id.to_string())
            .await
    }

    /// Get the table metadata.
    pub fn metadata(&self) -> &Metadata {
        self.snapshot.metadata()
    }

    /// Get the table protocol.
    pub fn protocol(&self) -> &Protocol {
        self.snapshot.protocol()
    }

    /// Get the table schema (kernel format).
    pub fn schema(&self) -> KernelSchemaRef {
        self.snapshot.schema()
    }

    /// Get the table schema (Arrow format).
    pub fn arrow_schema(&self) -> DeltaResult<ArrowSchemaRef> {
        Ok(Arc::new(self.snapshot.schema().as_ref().try_into_arrow()?))
    }

    /// Get the table properties.
    pub fn table_properties(&self) -> &TableProperties {
        self.snapshot.table_properties()
    }

    /// Get a reference to the underlying snapshot.
    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// Check if this table has the `appendOnly` property set to true.
    pub fn is_append_only(&self) -> bool {
        self.table_properties().append_only()
    }

    /// Append files and return the committed table version.
    ///
    /// Pass literal storage paths in `Add.path`, as returned by a writer's `flush`.
    /// Paths are URI-encoded for the log; do not pre-encode them.
    ///
    /// Statistics use the kernel transaction's statistics schema and JSON conversion rules.
    /// Malformed JSON or undecodable fields fail before publication; invalid date,
    /// timestamp and decimal values become null.
    pub async fn commit(&mut self, adds: Vec<Add>) -> DeltaResult<u64> {
        self.commit_with(adds, BlindCommitOptions::default()).await
    }

    /// Atomically commit files and application transaction IDs.
    ///
    /// Uses [`Self::commit`]'s path and statistics rules, retains IDs across retries, and updates
    /// this handle to the returned commit version. On
    /// [`crate::DeltaTableError::VersionAlreadyExists`], reopen the table and check
    /// [`Self::transaction_version`] before retrying.
    ///
    /// If this handle was opened or last committed more than an hour ago, or half of the log
    /// retention if that is shorter, this method reads the log first to detect versions that log
    /// cleanup removed. It can miss them if the retention is close to zero, or if another writer
    /// lowered it below an hour in the meantime.
    ///
    /// Don't delete or recreate the table while a handle is open: a commit on that handle can
    /// still return `Ok`.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn append(table: &mut deltalake_core::BlindDeltaTable,
    /// #     adds: Vec<deltalake_core::kernel::Add>) -> deltalake_core::DeltaResult<u64> {
    /// use deltalake_core::BlindCommitOptions;
    ///
    /// let options = BlindCommitOptions::default().with_transaction_id("stream", 42);
    /// table.commit_with(adds, options).await
    /// # }
    /// ```
    pub async fn commit_with(
        &mut self,
        adds: Vec<Add>,
        options: BlindCommitOptions,
    ) -> DeltaResult<u64> {
        use crate::DeltaTableError;
        use crate::kernel::spawn_blocking_with_span;

        self.ensure_latest_after_idle().await?;

        let started_at = SystemTime::now();
        let kernel_snapshot = self.snapshot.inner.clone();
        let engine = self.log_store.engine();
        let max_commit_retries = self.max_commit_retries;

        let committed = spawn_blocking_with_span(move || {
            let committer = Box::new(FileSystemCommitter::new());
            let mut txn = kernel_snapshot
                .update_table(
                    UpdateTableOperation::Write,
                    format!("delta-rs:{}", env!("CARGO_PKG_VERSION")),
                    true,
                )
                .build(engine.as_ref(), committer)
                .map_err(DeltaTableError::from)?;

            for (app_id, version) in options.transaction_ids {
                txn = txn.with_transaction_id(app_id, version);
            }

            let add_files_batch = adds_to_record_batch(&adds, txn.stats_schema()?)?;
            txn.add_files(Box::new(ArrowEngineData::new(add_files_batch)));

            let mut retries = 0;
            loop {
                match txn.commit(engine.as_ref()) {
                    Ok(CommitResult::Committed(committed)) => return Ok(committed),
                    Ok(CommitResult::Conflicted(conflict)) => {
                        return Err(DeltaTableError::VersionAlreadyExists(
                            conflict.conflict_version(),
                        ));
                    }
                    Ok(CommitResult::Retryable(retryable)) => {
                        if retries >= max_commit_retries {
                            return Err(DeltaTableError::Generic(format!(
                                "Max commit attempts ({}) exceeded",
                                max_commit_retries as u128 + 1
                            )));
                        }
                        retries += 1;
                        txn = retryable.transaction;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        })
        .await
        .map_err(|e| DeltaTableError::Generic(e.to_string()))??;

        let version = committed.commit_version();
        self.latest_at = started_at;
        self.advance_to(committed).await?;
        Ok(version)
    }

    /// Return a conflict if this handle was idle and another writer committed in the meantime.
    ///
    /// A commit detects other writers because the next version already exists. Log cleanup can
    /// remove that version once it is older than the log retention. The commit would then succeed
    /// at a version that readers skip, because they start from a newer checkpoint.
    async fn ensure_latest_after_idle(&self) -> DeltaResult<()> {
        // Half of the retention leaves time for the commit itself and for clock differences.
        let max_idle_time =
            (self.table_properties().log_retention_duration() / 2).min(MAX_UNCHECKED_IDLE_TIME);
        // `elapsed` fails if the clock went back, so the idle time is unknown.
        if self
            .latest_at
            .elapsed()
            .is_ok_and(|idle_time| idle_time < max_idle_time)
        {
            return Ok(());
        }

        // Load the newest version from scratch, because the commits after the version of this
        // handle can be gone.
        let latest = Snapshot::try_new(self.log_store.as_ref(), None).await?;
        if latest.version() != self.version() {
            return Err(crate::DeltaTableError::VersionAlreadyExists(
                self.version() + 1,
            ));
        }
        Ok(())
    }

    /// Move this handle to the version that `committed` created.
    ///
    /// The commit was based on the version of this handle, so the kernel derives the new snapshot
    /// without reading the log. That snapshot keeps the checkpoint of the previous one. Once per
    /// checkpoint interval, refresh from the log to adopt checkpoints that other processes write,
    /// so that the handle stops depending on old commits that log cleanup can remove.
    async fn advance_to(&mut self, committed: CommittedTransaction) -> DeltaResult<()> {
        let version = committed.commit_version();
        let commits_since_checkpoint = committed.post_commit_stats().commits_since_checkpoint;
        let checkpoint_interval = self.table_properties().checkpoint_interval().get();
        // The kernel replays the log to find the clustering columns before each commit. If log
        // cleanup removed a commit it needs, the next commit fails, so adopt new checkpoints
        // after every commit.
        let is_clustered = self
            .snapshot
            .table_configuration()
            .is_feature_enabled(&TableFeature::ClusteredTable);

        // Advance before the first await, so that a cancelled refresh doesn't leave the handle
        // behind its own commit.
        let previous = Arc::new(self.snapshot.clone());
        if let Some(derived) = committed.post_commit_snapshot() {
            self.snapshot = Snapshot::from_kernel(derived.clone());
            if !is_clustered && !commits_since_checkpoint.is_multiple_of(checkpoint_interval) {
                return Ok(());
            }
        }

        // Update from the previous version. The kernel doesn't look for new checkpoints if the
        // version stays the same.
        match previous
            .update(self.log_store.engine(), Some(version))
            .await
        {
            Ok(snapshot) => self.snapshot = Arc::unwrap_or_clone(snapshot),
            // The data is committed, so an error would make the caller write it again.
            Err(error) if self.version() == version => {
                warn!(version, %error, "committed, but failed to refresh the table");
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

/// Convert a vector of Add actions to a RecordBatch compatible with Kernel's add_files_schema.
///
/// The schema expected by Kernel is:
/// - path: STRING (not null)
/// - partitionValues: MAP<STRING, STRING> (not null)
/// - size: LONG (not null)
/// - modificationTime: LONG (not null)
/// - stats: STRUCT matching the transaction statistics schema (nullable)
fn adds_to_record_batch(adds: &[Add], stats_schema: KernelSchemaRef) -> DeltaResult<RecordBatch> {
    use crate::DeltaTableError;
    use arrow::array::{ArrayRef, Int64Array, MapBuilder, StringArray, StringBuilder};
    use arrow::datatypes::{DataType, Field, Fields, Schema};

    let path_array: ArrayRef = Arc::new(StringArray::from_iter_values(
        adds.iter().map(|add| encode_path(&add.path)),
    ));

    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for add in adds {
        for (key, value) in &add.partition_values {
            map_builder.keys().append_value(key);
            match value {
                Some(v) => map_builder.values().append_value(v),
                None => map_builder.values().append_null(),
            }
        }
        map_builder.append(true).map_err(|e| {
            DeltaTableError::Generic(format!("Failed to build partition values map: {}", e))
        })?;
    }
    let partition_values_array: ArrayRef = Arc::new(map_builder.finish());

    let sizes: Vec<i64> = adds.iter().map(|a| a.size).collect();
    let size_array: ArrayRef = Arc::new(Int64Array::from(sizes));

    let mod_times: Vec<i64> = adds.iter().map(|a| a.modification_time).collect();
    let mod_time_array: ArrayRef = Arc::new(Int64Array::from(mod_times));

    let stats = StringArray::from_iter(adds.iter().map(|add| add.stats.as_deref()));
    let stats_array: ArrayRef = Arc::new(parse_json_to_struct(&stats, stats_schema)?);

    // Build the schema - MapBuilder uses "key" and "value" as default field names
    let schema = Arc::new(Schema::new(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new(
            "partitionValues",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ),
            false,
        ),
        Field::new("size", DataType::Int64, false),
        Field::new("modificationTime", DataType::Int64, false),
        Field::new("stats", stats_array.data_type().clone(), true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            path_array,
            partition_values_array,
            size_array,
            mod_time_array,
            stats_array,
        ],
    )
    .map_err(|e| DeltaTableError::Generic(format!("Failed to create record batch: {}", e)))
}

#[cfg(test)]
mod retry_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{DataType, PrimitiveType, StructField, StructType};
    use crate::operations::create::CreateBuilder;

    #[tokio::test]
    async fn test_blind_table_creation() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("test-table")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .await
            .unwrap();

        let blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        assert_eq!(blind.version(), 0);
        assert!(blind.metadata().name().is_some());
    }

    #[tokio::test]
    async fn test_blind_table_with_append_only_property() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("append-only-table")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .with_configuration_property(crate::TableProperty::AppendOnly, Some("true"))
            .await
            .unwrap();

        let blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        assert!(blind.is_append_only());
    }

    #[tokio::test]
    async fn test_blind_table_schema() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("test-table")
            .with_columns(vec![
                StructField::new(
                    "id".to_string(),
                    DataType::Primitive(PrimitiveType::Integer),
                    true,
                ),
                StructField::new(
                    "name".to_string(),
                    DataType::Primitive(PrimitiveType::String),
                    true,
                ),
            ])
            .await
            .unwrap();

        let blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        let arrow_schema = blind.arrow_schema().unwrap();

        assert_eq!(arrow_schema.fields().len(), 2);
        assert_eq!(arrow_schema.field(0).name(), "id");
        assert_eq!(arrow_schema.field(1).name(), "name");
    }

    #[tokio::test]
    async fn test_blind_table_write_and_commit() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::Int32Array;
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("write-test-table")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .await
            .unwrap();

        let mut blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        assert_eq!(blind.version(), 0);

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            arrow::datatypes::DataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();

        assert_eq!(adds.len(), 1);
        let new_version = blind.commit(adds).await.unwrap();
        assert_eq!(new_version, 1);
        assert_eq!(blind.version(), 1);

        // Verify data by reading with DeltaTable
        let table = crate::DeltaTable::try_from_url(
            crate::table::builder::ensure_table_uri(table_path).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(table.version(), Some(1));
    }

    #[tokio::test]
    async fn test_blind_commit_preserves_column_statistics() {
        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![StructField::new("id", DataType::LONG, true)])
            .await
            .unwrap();
        let mut blind = BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap();
        let expected = serde_json::json!({
            "numRecords": 3,
            "minValues": {"id": 1},
            "maxValues": {"id": 3},
            "nullCount": {"id": 1}
        });
        let add = Add {
            path: "part-00000.parquet".to_string(),
            size: 128,
            data_change: true,
            stats: Some(expected.to_string()),
            ..Default::default()
        };

        let version = blind.commit(vec![add]).await.unwrap();
        let bytes = table
            .log_store()
            .read_commit_entry(version)
            .await
            .unwrap()
            .unwrap();
        let actions: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let committed_add = actions.iter().find_map(|action| action.get("add")).unwrap();
        let actual: serde_json::Value =
            serde_json::from_str(committed_add["stats"].as_str().unwrap()).unwrap();
        for field in ["numRecords", "minValues", "maxValues", "nullCount"] {
            assert_eq!(actual[field], expected[field], "statistic {field} was lost");
        }
    }

    #[tokio::test]
    async fn test_blind_commit_preserves_record_batch_writer_statistics() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, Float64Array, TimestampMicrosecondArray,
        };

        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![
                StructField::new("flag", DataType::BOOLEAN, true),
                StructField::new("finite", DataType::DOUBLE, true),
                StructField::new("nan", DataType::DOUBLE, true),
                StructField::new("infinite", DataType::DOUBLE, true),
                StructField::new("date", DataType::DATE, true),
                StructField::new("timestamp", DataType::TIMESTAMP, true),
                StructField::new("timestamp_ntz", DataType::TIMESTAMP_NTZ, true),
                StructField::new("amount", DataType::decimal(38, 2).unwrap(), true),
                StructField::new("precise", DataType::decimal(38, 18).unwrap(), true),
            ])
            .await
            .unwrap();
        let mut blind = BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap();
        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        let timestamps = vec![Some(-1_234_567), Some(1_234_567), None];
        let batch = RecordBatch::try_new(
            writer.arrow_schema(),
            vec![
                Arc::new(BooleanArray::from(vec![Some(false), Some(true), None])),
                Arc::new(Float64Array::from(vec![Some(-1.5), Some(42.5), None])),
                Arc::new(Float64Array::from(vec![f64::NAN, 1.0, 2.0])),
                Arc::new(Float64Array::from(vec![
                    f64::NEG_INFINITY,
                    f64::INFINITY,
                    0.0,
                ])),
                Arc::new(Date32Array::from(vec![Some(-1), Some(0), None])),
                Arc::new(TimestampMicrosecondArray::from(timestamps.clone()).with_timezone("UTC")),
                Arc::new(TimestampMicrosecondArray::from(timestamps)),
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(-1_234_567_890_123_456_789_012_i128),
                        Some(1_234_567_890_123_456_789_013_i128),
                        None,
                    ])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
                ),
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(1_123_456_789_012_345_678_i128),
                        Some(2_500_000_000_000_000_001_i128),
                        None,
                    ])
                    .with_precision_and_scale(38, 18)
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        let expected_json = adds[0].stats.clone().unwrap();
        let expected: serde_json::Value = serde_json::from_str(&expected_json).unwrap();
        let columns = [
            "finite",
            "date",
            "timestamp",
            "timestamp_ntz",
            "amount",
            "precise",
        ];
        assert_eq!(expected["numRecords"], 3);
        for column in columns {
            assert!(
                !expected["minValues"][column].is_null(),
                "missing min for {column}"
            );
            assert!(
                !expected["maxValues"][column].is_null(),
                "missing max for {column}"
            );
            assert_eq!(expected["nullCount"][column], 1);
        }
        for column in ["nan", "infinite"] {
            assert!(expected["minValues"][column].is_null());
            assert!(expected["maxValues"][column].is_null());
            assert_eq!(expected["nullCount"][column], 0);
        }

        let version = blind.commit(adds).await.unwrap();
        let bytes = table
            .log_store()
            .read_commit_entry(version)
            .await
            .unwrap()
            .unwrap();
        let actions: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let committed = actions.iter().find_map(|action| action.get("add")).unwrap();
        let actual_json = committed["stats"].as_str().unwrap();
        let actual: serde_json::Value = serde_json::from_str(actual_json).unwrap();
        assert_eq!(actual["numRecords"], expected["numRecords"]);
        // Kernel includes boolean null counts but excludes boolean bounds.
        assert_eq!(expected["nullCount"]["flag"], 1);
        assert_eq!(actual["nullCount"]["flag"], expected["nullCount"]["flag"]);
        assert!(actual["minValues"]["flag"].is_null());
        assert!(actual["maxValues"]["flag"].is_null());
        for column in columns.into_iter().chain(["nan", "infinite"]) {
            assert_eq!(actual["nullCount"][column], expected["nullCount"][column]);
        }
        // Compare raw decimal tokens exactly; serde_json::Value parses floats lossily.
        let decimal_stat = |json: &str, field: &str, column: &str, scale: i8| {
            let object = json
                .split_once(&format!("\"{field}\":{{"))
                .unwrap()
                .1
                .split('}')
                .next()
                .unwrap();
            let token = object
                .split_once(&format!("\"{column}\":"))
                .unwrap()
                .1
                .split(',')
                .next()
                .unwrap();
            arrow_cast::parse::parse_decimal::<arrow::datatypes::Decimal128Type>(token, 38, scale)
                .unwrap()
        };
        for field in ["minValues", "maxValues"] {
            for column in [
                "finite",
                "date",
                "timestamp",
                "timestamp_ntz",
                "nan",
                "infinite",
            ] {
                assert_eq!(
                    actual[field][column], expected[field][column],
                    "{field}.{column}"
                );
            }
            for (column, scale) in [("amount", 2), ("precise", 18)] {
                assert_eq!(
                    decimal_stat(actual_json, field, column, scale),
                    decimal_stat(&expected_json, field, column, scale),
                    "{field}.{column}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_blind_commit_preserves_required_clustering_statistics() {
        use crate::kernel::spawn_blocking_with_span;
        use crate::logstore::logstore_for;
        use delta_kernel::transaction::create_table::create_table;
        use delta_kernel::transaction::data_layout::DataLayout;

        let table_url = Url::parse("memory:///").unwrap();
        let log_store = logstore_for(&table_url, StorageConfig::default()).unwrap();
        let engine = log_store.engine();
        let schema = Arc::new(
            StructType::try_new([
                StructField::new("id", DataType::LONG, true),
                StructField::new("other", DataType::LONG, true),
            ])
            .unwrap(),
        );
        spawn_blocking_with_span(move || {
            let result = create_table(table_url.as_str(), schema, "test", true)
                .with_data_layout(DataLayout::clustered(["id"]))
                .with_table_properties([("delta.dataSkippingNumIndexedCols", "0")])
                .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
                .unwrap()
                .commit(engine.as_ref())
                .unwrap();
            assert!(matches!(result, CommitResult::Committed(_)));
        })
        .await
        .unwrap();

        let mut blind = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        let expected = serde_json::json!({
            "numRecords": 3,
            "minValues": {"id": 1, "other": 10},
            "maxValues": {"id": 3, "other": 30},
            "nullCount": {"id": 0, "other": 1}
        });
        let add = Add {
            path: "part-00000.parquet".to_string(),
            size: 128,
            data_change: true,
            stats: Some(expected.to_string()),
            ..Default::default()
        };

        let version = blind.commit(vec![add]).await.unwrap();
        let bytes = log_store.read_commit_entry(version).await.unwrap().unwrap();
        let actions: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let committed_add = actions.iter().find_map(|action| action.get("add")).unwrap();
        let actual: serde_json::Value =
            serde_json::from_str(committed_add["stats"].as_str().unwrap()).unwrap();
        assert_eq!(actual["numRecords"], expected["numRecords"]);
        for field in ["minValues", "maxValues", "nullCount"] {
            assert_eq!(actual[field]["id"], expected[field]["id"]);
            assert!(actual[field].get("other").is_none());
        }
    }

    #[test]
    fn test_adds_to_record_batch() {
        let adds = vec![
            Add {
                path: "part-00000.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 1024,
                modification_time: 1234567890,
                data_change: true,
                stats: Some(r#"{"numRecords": 100}"#.to_string()),
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
            Add {
                path: "part-00001.parquet".to_string(),
                partition_values: {
                    let mut m = HashMap::new();
                    m.insert("date".to_string(), Some("2024-01-01".to_string()));
                    m
                },
                size: 2048,
                modification_time: 1234567891,
                data_change: true,
                stats: None,
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
        ];

        let stats_schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        let batch = adds_to_record_batch(&adds, stats_schema).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 5);

        let path_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(path_col.value(0), "part-00000.parquet");
        assert_eq!(path_col.value(1), "part-00001.parquet");

        let size_col = batch
            .column(2)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(size_col.value(0), 1024);
        assert_eq!(size_col.value(1), 2048);
    }

    #[test]
    fn test_adds_to_record_batch_encodes_paths() {
        use arrow::array::AsArray;

        let cases = [
            (
                "hour=2023-01-01T12%3A00%3A00.000000Z/part.parquet",
                "hour=2023-01-01T12%253A00%253A00.000000Z/part.parquet",
            ),
            ("part%252F.parquet", "part%25252F.parquet"),
            (
                "part with space#?.parquet",
                "part%20with%20space%23%3F.parquet",
            ),
            ("éclair.parquet", "%C3%A9clair.parquet"),
        ];
        let adds: Vec<_> = cases
            .iter()
            .map(|(path, _)| Add {
                path: (*path).to_string(),
                ..Default::default()
            })
            .collect();
        let stats_schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        let batch = adds_to_record_batch(&adds, stats_schema).unwrap();
        let paths = batch.column_by_name("path").unwrap().as_string::<i32>();

        for (index, (_, expected)) in cases.iter().enumerate() {
            assert_eq!(paths.value(index), *expected);
            assert_eq!(
                serde_json::to_value(&adds[index]).unwrap()["path"],
                *expected
            );
        }
    }

    #[test]
    fn test_adds_to_record_batch_preserves_nested_statistics() {
        use arrow::array::{Array, AsArray};
        use arrow::datatypes::{Decimal128Type, Int64Type};

        let nested = |data_type| {
            let amount =
                StructType::try_new([StructField::new("amount", data_type, true)]).unwrap();
            StructType::try_new([StructField::new("details", amount, true)]).unwrap()
        };
        let schema = Arc::new(
            StructType::try_new([
                StructField::new("numRecords", DataType::LONG, true),
                StructField::new("nullCount", nested(DataType::LONG), true),
                StructField::new("minValues", nested(DataType::decimal(38, 2).unwrap()), true),
                StructField::new("maxValues", nested(DataType::decimal(38, 2).unwrap()), true),
                StructField::new("tightBounds", DataType::BOOLEAN, true),
            ])
            .unwrap(),
        );
        let adds = [
            Add {
                stats: Some(
                    r#"{"numRecords":3,"nullCount":{"details":{"amount":1}},"minValues":{"details":{"amount":12345678901234567890.12}},"maxValues":{"details":{"amount":12345678901234567890.13}},"tightBounds":true}"#
                        .to_string(),
                ),
                ..Default::default()
            },
            Add::default(),
        ];

        let batch = adds_to_record_batch(&adds, schema).unwrap();
        let stats = batch.column_by_name("stats").unwrap().as_struct();
        let amount = |field| {
            stats
                .column_by_name(field)
                .unwrap()
                .as_struct()
                .column_by_name("details")
                .unwrap()
                .as_struct()
                .column_by_name("amount")
                .unwrap()
        };
        assert_eq!(amount("nullCount").as_primitive::<Int64Type>().value(0), 1);
        assert_eq!(
            amount("minValues")
                .as_primitive::<Decimal128Type>()
                .value(0),
            1234567890123456789012_i128
        );
        assert_eq!(
            amount("maxValues")
                .as_primitive::<Decimal128Type>()
                .value(0),
            1234567890123456789013_i128
        );
        assert!(
            stats
                .column_by_name("tightBounds")
                .unwrap()
                .as_boolean()
                .value(0)
        );
        assert!(stats.is_null(1));
    }

    #[test]
    fn test_adds_to_record_batch_rejects_invalid_statistics() {
        let schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        for stats in ["{", r#"{"numRecords":"invalid"}"#] {
            let add = Add {
                stats: Some(stats.to_string()),
                ..Default::default()
            };
            assert!(adds_to_record_batch(&[add], schema.clone()).is_err());
        }
    }

    async fn table_for_application_transactions() -> BlindDeltaTable {
        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![StructField::new("id", DataType::LONG, true)])
            .await
            .unwrap();

        BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap()
    }

    fn application_transaction_add(path: &str) -> Add {
        Add {
            path: path.to_string(),
            size: 10,
            modification_time: 1,
            data_change: true,
            stats: Some(
                r#"{"numRecords":1,"minValues":{"id":1},"maxValues":{"id":1},"nullCount":{"id":0}}"#
                    .to_string(),
            ),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn test_blind_commit_application_transactions_atomically() {
        let mut table = table_for_application_transactions().await;
        let log_store = table.log_store();
        let options = BlindCommitOptions::default()
            .with_transaction_id("consumer-a", 42)
            .with_transaction_id("consumer-b", -7);

        let version = table
            .commit_with(vec![application_transaction_add("part-1.parquet")], options)
            .await
            .unwrap();
        assert_eq!(version, 1);
        assert_eq!(table.version(), version);

        let bytes = log_store.read_commit_entry(version).await.unwrap().unwrap();
        let actions: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let adds: Vec<_> = actions
            .iter()
            .filter_map(|action| action.get("add"))
            .collect();
        assert_eq!(adds.len(), 1);
        assert_eq!(adds[0]["path"], "part-1.parquet");
        assert_eq!(adds[0]["dataChange"], true);

        let transactions: Vec<_> = actions
            .iter()
            .filter_map(|action| action.get("txn"))
            .collect();
        assert_eq!(transactions.len(), 2);
        let versions: HashMap<_, _> = transactions
            .iter()
            .map(|txn| {
                (
                    txn["appId"].as_str().unwrap(),
                    txn["version"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            versions,
            HashMap::from([("consumer-a", 42), ("consumer-b", -7)])
        );

        let commit_info = actions
            .iter()
            .find_map(|action| action.get("commitInfo"))
            .unwrap();
        let timestamp = commit_info["timestamp"].as_i64().unwrap();
        for transaction in transactions {
            assert_eq!(transaction["lastUpdated"].as_i64(), Some(timestamp));
        }

        let reopened = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        assert_eq!(reopened.version(), version);
        for current in [&table, &reopened] {
            for (app_id, expected) in [
                ("consumer-a", Some(42)),
                ("consumer-b", Some(-7)),
                ("unknown-consumer", None),
            ] {
                assert_eq!(
                    current.transaction_version(app_id).await.unwrap(),
                    expected,
                    "application {app_id}"
                );
            }
        }
        assert!(
            log_store
                .read_commit_entry(version + 1)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_blind_commit_rejects_duplicate_application_ids() {
        let mut table = table_for_application_transactions().await;
        let options = BlindCommitOptions::default()
            .with_transaction_id("duplicated-app", 1)
            .with_transaction_id("duplicated-app", 2);

        let error = table
            .commit_with(vec![application_transaction_add("part-1.parquet")], options)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("app_id duplicated-app already exists in transaction"),
            "unexpected error: {error}"
        );
        assert_eq!(table.version(), 0);
        assert!(
            table
                .log_store()
                .read_commit_entry(1)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            table.transaction_version("duplicated-app").await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_blind_application_transaction_conflict_preserves_winner() {
        let mut winner = table_for_application_transactions().await;
        let log_store = winner.log_store();
        let mut stale = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();

        let version = winner
            .commit_with(
                vec![application_transaction_add("winner.parquet")],
                BlindCommitOptions::default().with_transaction_id("winner-app", 1),
            )
            .await
            .unwrap();
        assert_eq!(version, 1);
        let winning_commit = log_store.read_commit_entry(version).await.unwrap().unwrap();
        assert_eq!(stale.transaction_version("winner-app").await.unwrap(), None);

        let error = stale
            .commit_with(
                vec![application_transaction_add("loser.parquet")],
                BlindCommitOptions::default().with_transaction_id("loser-app", 2),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::DeltaTableError::VersionAlreadyExists(1)),
            "unexpected error: {error}"
        );
        assert_eq!(stale.version(), 0);
        assert_eq!(
            log_store.read_commit_entry(version).await.unwrap().unwrap(),
            winning_commit
        );
        assert!(
            log_store
                .read_commit_entry(version + 1)
                .await
                .unwrap()
                .is_none()
        );

        let reopened = BlindDeltaTable::try_new_with_log_store(log_store)
            .await
            .unwrap();
        assert_eq!(reopened.version(), version);
        assert_eq!(
            reopened.transaction_version("winner-app").await.unwrap(),
            Some(1)
        );
        assert_eq!(
            reopened.transaction_version("loser-app").await.unwrap(),
            None
        );
    }

    /// Creates a table with `checkpoint_interval`, and opens it for blind appends.
    async fn table_with_checkpoint_interval(checkpoint_interval: Option<&str>) -> BlindDeltaTable {
        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![StructField::new("id", DataType::LONG, true)])
            .with_configuration([("delta.checkpointInterval", checkpoint_interval)])
            .await
            .unwrap();
        BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap()
    }

    fn application_version(version: i64) -> BlindCommitOptions {
        BlindCommitOptions::default().with_transaction_id("consumer", version)
    }

    #[tokio::test]
    async fn test_blind_commit_does_not_read_the_log() {
        use crate::test_utils::object_store::{
            drain_recorded_object_store_operations, recording_log_store,
        };

        let base = table_for_application_transactions().await.log_store();
        let (log_store, mut operations) = recording_log_store(base.clone());
        let mut table = BlindDeltaTable::try_new_with_log_store(log_store)
            .await
            .unwrap();
        assert!(
            !drain_recorded_object_store_operations(&mut operations)
                .await
                .is_empty(),
            "opening the table reads the log"
        );

        for version in 1..=3 {
            let add = application_transaction_add(&format!("part-{version}.parquet"));
            let committed = table
                .commit_with(vec![add], application_version(version))
                .await
                .unwrap();
            assert_eq!(committed, version as u64);
            assert_eq!(
                drain_recorded_object_store_operations(&mut operations).await,
                vec![],
                "commit {version} read from the store"
            );
        }

        // The handle must be in the same state as a table opened from the log.
        let reopened = BlindDeltaTable::try_new_with_log_store(base).await.unwrap();
        for table in [&table, &reopened] {
            assert_eq!(table.version(), 3);
            assert_eq!(
                table.transaction_version("consumer").await.unwrap(),
                Some(3)
            );
        }
    }

    #[tokio::test]
    async fn test_blind_commit_succeeds_when_the_log_cannot_be_read_afterwards() {
        use object_store::ObjectStoreExt as _;

        // With an interval of 1 every commit refreshes the table.
        for checkpoint_interval in [None, Some("1")] {
            let mut table = table_with_checkpoint_interval(checkpoint_interval).await;
            let log_store = table.log_store();

            for version in 1..=2 {
                // A checkpoint that cannot be read makes every load of this version fail.
                let checkpoint = format!("_delta_log/{version:020}.checkpoint.parquet");
                log_store
                    .object_store()
                    .put(&checkpoint.into(), "invalid".into())
                    .await
                    .unwrap();

                let add = application_transaction_add(&format!("part-{version}.parquet"));
                let committed = table.commit(vec![add]).await.unwrap_or_else(|error| {
                    panic!("interval {checkpoint_interval:?}, commit {version}: {error}")
                });
                assert_eq!(committed, version);
                assert_eq!(table.version(), version);
                assert!(
                    log_store
                        .read_commit_entry(version)
                        .await
                        .unwrap()
                        .is_some()
                );
                assert!(
                    BlindDeltaTable::try_new_with_log_store(log_store.clone())
                        .await
                        .is_err()
                );
            }
        }
    }

    /// Writes a checkpoint like another process does, so open blind handles don't know it.
    async fn checkpoint_latest_version(log_store: &LogStoreRef) {
        let mut table = crate::DeltaTable::new(log_store.clone());
        table.load().await.unwrap();
        crate::checkpoints::create_checkpoint(&table).await.unwrap();
    }

    async fn delete_commit(log_store: &LogStoreRef, version: u64) {
        use object_store::ObjectStoreExt as _;

        let path = crate::logstore::commit_uri_from_version(Some(version));
        log_store.object_store().delete(&path).await.unwrap();
    }

    #[tokio::test]
    async fn test_blind_commit_adopts_new_checkpoints_at_the_checkpoint_interval() {
        let mut table = table_with_checkpoint_interval(Some("2")).await;
        let log_store = table.log_store();
        let add = application_transaction_add("part-1.parquet");
        table
            .commit_with(vec![add], application_version(1))
            .await
            .unwrap();

        // Each version is committed after a checkpoint of the previous version, and after the
        // removal of the commits that the checkpoint covers.
        for (version, covered) in [(2, vec![0, 1]), (3, vec![2])] {
            checkpoint_latest_version(&log_store).await;
            for commit in covered {
                delete_commit(&log_store, commit).await;
            }
            let add = application_transaction_add(&format!("part-{version}.parquet"));
            assert_eq!(table.commit(vec![add]).await.unwrap(), version);
            assert_eq!(table.snapshot().checkpoint_version(), Some(version - 1));
            assert_eq!(
                table.transaction_version("consumer").await.unwrap(),
                Some(1)
            );
        }
    }

    #[tokio::test]
    async fn test_blind_commit_to_clustered_table_survives_log_cleanup() {
        use crate::kernel::spawn_blocking_with_span;
        use crate::logstore::logstore_for;
        use delta_kernel::transaction::create_table::create_table;
        use delta_kernel::transaction::data_layout::DataLayout;

        let table_url = Url::parse("memory:///").unwrap();
        let log_store = logstore_for(&table_url, StorageConfig::default()).unwrap();
        let engine = log_store.engine();
        let schema =
            Arc::new(StructType::try_new([StructField::new("id", DataType::LONG, true)]).unwrap());
        spawn_blocking_with_span(move || {
            let _ = create_table(table_url.as_str(), schema, "test", true)
                .with_data_layout(DataLayout::clustered(["id"]))
                .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
                .unwrap()
                .commit(engine.as_ref())
                .unwrap();
        })
        .await
        .unwrap();

        let mut table = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        for version in 1..=3 {
            let add = application_transaction_add(&format!("part-{version}.parquet"));
            assert_eq!(table.commit(vec![add]).await.unwrap(), version);
            match version {
                1 => checkpoint_latest_version(&log_store).await,
                // The checkpoint of version 1 covers these commits.
                2 => {
                    delete_commit(&log_store, 0).await;
                    delete_commit(&log_store, 1).await;
                }
                _ => {}
            }
        }
    }

    /// Commits like another process does, writes a checkpoint and removes the log before it.
    async fn append_and_clean_up_log(log_store: &LogStoreRef, commits: u64) {
        use crate::protocol::cleanup_expired_logs_for;

        let mut other = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        for n in 1..=commits {
            let add = application_transaction_add(&format!("other-{n}.parquet"));
            other.commit(vec![add]).await.unwrap();
        }
        checkpoint_latest_version(log_store).await;
        let cutoff = chrono::Utc::now().timestamp_millis() + 1000;
        let deleted = cleanup_expired_logs_for(other.version(), log_store.as_ref(), cutoff)
            .await
            .unwrap();
        assert_eq!(
            deleted as u64, commits,
            "cleanup removes versions 0..{commits}"
        );
    }

    async fn table_with_log_retention(retention: Option<&str>) -> BlindDeltaTable {
        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![StructField::new("id", DataType::LONG, true)])
            .with_configuration([("delta.logRetentionDuration", retention)])
            .await
            .unwrap();
        BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap()
    }

    #[rstest::rstest]
    #[case::default_retention(None, Duration::from_secs(60 * 60))]
    #[case::short_retention(Some("interval 10 minutes"), Duration::from_secs(5 * 60))]
    #[case::no_retention(Some("interval 0 seconds"), Duration::ZERO)]
    #[tokio::test]
    async fn test_idle_blind_commit_conflicts_after_log_cleanup(
        #[case] retention: Option<&str>,
        #[case] idle_time: Duration,
    ) {
        let mut table = table_with_log_retention(retention).await;
        let log_store = table.log_store();
        append_and_clean_up_log(&log_store, 3).await;

        table.latest_at -= idle_time;
        // A second attempt with the same handle must not get through either.
        for _ in 0..2 {
            let error = table
                .commit_with(
                    vec![application_transaction_add("idle.parquet")],
                    application_version(1),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(error, crate::DeltaTableError::VersionAlreadyExists(1)),
                "{error:?}"
            );
            assert_eq!(table.version(), 0);
            assert!(log_store.read_commit_entry(1).await.unwrap().is_none());
        }

        // The documented recovery: reopen the table, check the transaction and commit again.
        let mut reopened = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        assert_eq!(
            reopened.transaction_version("consumer").await.unwrap(),
            None
        );
        let version = reopened
            .commit_with(
                vec![application_transaction_add("idle.parquet")],
                application_version(1),
            )
            .await
            .unwrap();
        assert_eq!(version, 4);
    }

    #[tokio::test]
    async fn test_idle_blind_commit_checks_the_log_once() {
        use crate::test_utils::object_store::{
            drain_recorded_object_store_operations, recording_log_store,
        };

        let base = table_for_application_transactions().await.log_store();
        let (log_store, mut operations) = recording_log_store(base);
        let mut table = BlindDeltaTable::try_new_with_log_store(log_store)
            .await
            .unwrap();

        // The second time is in the future, as after a clock correction.
        let hour = Duration::from_secs(60 * 60);
        for (round, latest_at) in [SystemTime::now() - hour, SystemTime::now() + hour]
            .into_iter()
            .enumerate()
        {
            table.latest_at = latest_at;
            for reads_log in [true, false] {
                drain_recorded_object_store_operations(&mut operations).await;
                let version = table.version() + 1;
                let add = application_transaction_add(&format!("part-{version}.parquet"));
                assert_eq!(table.commit(vec![add]).await.unwrap(), version);
                let reads = drain_recorded_object_store_operations(&mut operations).await;
                assert_eq!(!reads.is_empty(), reads_log, "round {round}: {reads:?}");
            }
        }
    }

    #[tokio::test]
    async fn test_idle_blind_commit_writes_nothing_if_the_check_fails() {
        use object_store::ObjectStoreExt as _;

        let mut table = table_for_application_transactions().await;
        let log_store = table.log_store();
        // A checkpoint that cannot be read makes every load of the table fail.
        let checkpoint = format!("_delta_log/{:020}.checkpoint.parquet", 0);
        log_store
            .object_store()
            .put(&checkpoint.into(), "invalid".into())
            .await
            .unwrap();

        table.latest_at = SystemTime::UNIX_EPOCH;
        let add = application_transaction_add("part-1.parquet");
        table.commit(vec![add]).await.unwrap_err();
        assert!(log_store.read_commit_entry(1).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_cancelled_refresh_does_not_leave_the_handle_behind_its_own_commit() {
        use crate::test_utils::object_store::{
            drain_recorded_object_store_operations, recording_log_store,
        };

        // With an interval of 1 every commit refreshes the table.
        let base = table_with_checkpoint_interval(Some("1")).await.log_store();
        let (log_store, mut operations) = recording_log_store(base);
        let mut table = BlindDeltaTable::try_new_with_log_store(log_store)
            .await
            .unwrap();
        drain_recorded_object_store_operations(&mut operations).await;

        // The commit reads nothing before it writes the version, so the first read is the refresh.
        tokio::select! {
            biased;
            _ = operations.recv() => {}
            result = table.commit(vec![application_transaction_add("part-1.parquet")]) => {
                panic!("the commit finished: {result:?}")
            }
        }
        assert_eq!(table.version(), 1);

        let version = table
            .commit(vec![application_transaction_add("part-2.parquet")])
            .await
            .unwrap();
        assert_eq!(version, 2);
    }

    #[tokio::test]
    async fn test_consecutive_commits() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::Int64Array;
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("consecutive-test")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Long),
                true,
            )])
            .await
            .unwrap();

        let mut blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        assert_eq!(blind.version(), 0);

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            arrow::datatypes::DataType::Int64,
            true,
        )]));

        for i in 1..=3u64 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![10, 20]))],
            )
            .unwrap();

            let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
            writer.write(batch).await.unwrap();
            let adds = writer.flush().await.unwrap();

            let new_version = blind.commit(adds).await.unwrap();
            assert_eq!(new_version, i);
            assert_eq!(blind.version(), i);
        }
    }

    #[tokio::test]
    async fn test_partitioned_table_write() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::{Int32Array, StringArray};
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("partitioned-test")
            .with_columns(vec![
                StructField::new(
                    "id".to_string(),
                    DataType::Primitive(PrimitiveType::Integer),
                    true,
                ),
                StructField::new(
                    "category".to_string(),
                    DataType::Primitive(PrimitiveType::String),
                    true,
                ),
            ])
            .with_partition_columns(vec!["category"])
            .await
            .unwrap();

        let mut blind = BlindDeltaTable::try_new(table_path).await.unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", arrow::datatypes::DataType::Int32, true),
            Field::new("category", arrow::datatypes::DataType::Utf8, true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["A", "B", "A"])),
            ],
        )
        .unwrap();

        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();

        // Two partitions (A, B) should create at least 2 files
        assert!(
            adds.len() >= 2,
            "Expected at least 2 files, got {}",
            adds.len()
        );

        // Verify partition values are set
        for add in &adds {
            assert!(
                add.partition_values.contains_key("category"),
                "Missing partition key 'category'"
            );
        }

        let new_version = blind.commit(adds).await.unwrap();
        assert_eq!(new_version, 1);
    }

    #[tokio::test]
    async fn test_blind_commit_encoded_partition_path_is_readable() {
        use crate::datafile::DataFileReader;
        use crate::datafile::reader::ParquetFileReader;
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::{Int32Array, TimestampMicrosecondArray};
        use futures::TryStreamExt;

        let table = CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(vec![
                StructField::new("id", DataType::INTEGER, true),
                StructField::new("hour", DataType::TIMESTAMP, true),
            ])
            .with_partition_columns(vec!["hour"])
            .await
            .unwrap();
        let log_store = table.log_store();
        let mut blind = BlindDeltaTable::try_new_with_log_store(log_store.clone())
            .await
            .unwrap();
        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        let batch = RecordBatch::try_new(
            writer.arrow_schema(),
            vec![
                Arc::new(Int32Array::from(vec![42])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![1_672_574_400_000_000])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        assert!(
            adds[0]
                .path
                .starts_with("hour=2023-01-01T12%3A00%3A00.000000Z/")
        );
        let expected = serde_json::to_value(&adds[0]).unwrap();
        let version = blind.commit(adds).await.unwrap();

        let mut reopened = crate::DeltaTable::new(log_store.clone());
        reopened.load().await.unwrap();
        let files = reopened.get_files_by_partitions(&[]).await.unwrap();
        assert_eq!(files.len(), 1);
        let batches: Vec<RecordBatch> = ParquetFileReader::new(reopened.object_store())
            .read_file(files[0].clone())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0].column_by_name("id").unwrap().as_ref(),
            &Int32Array::from(vec![42])
        );

        let bytes = log_store.read_commit_entry(version).await.unwrap().unwrap();
        let actions: Vec<serde_json::Value> = serde_json::Deserializer::from_slice(&bytes)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        let committed = actions.iter().find_map(|action| action.get("add")).unwrap();
        assert_eq!(committed["path"], expected["path"]);
        assert_eq!(committed["partitionValues"], expected["partitionValues"]);
    }

    #[tokio::test]
    async fn test_empty_commit() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("empty-commit-test")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .await
            .unwrap();

        let mut blind = BlindDeltaTable::try_new(table_path).await.unwrap();
        let initial_version = blind.version();
        let result = blind.commit(vec![]).await;

        // Empty commit creates a new version with no file changes
        assert!(result.is_ok());
        assert_eq!(blind.version(), initial_version + 1);
    }

    #[tokio::test]
    async fn test_large_batch_commit() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::Int32Array;
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("large-batch-test")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .await
            .unwrap();

        let mut blind = BlindDeltaTable::try_new(table_path).await.unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            arrow::datatypes::DataType::Int32,
            true,
        )]));

        // Create a batch with 10000 rows
        let row_count = 10000;
        let large_data: Vec<i32> = (0..row_count).collect();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(large_data))])
                .unwrap();

        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();

        // Verify stats contain correct numRecords
        let total_records: i64 = adds
            .iter()
            .filter_map(|add| {
                add.stats
                    .as_ref()
                    .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                    .and_then(|v| v.get("numRecords").and_then(|n| n.as_i64()))
            })
            .sum();
        assert_eq!(total_records, row_count as i64);

        let new_version = blind.commit(adds).await.unwrap();
        assert_eq!(new_version, 1);

        // Verify with DeltaTable
        let table = crate::DeltaTable::try_from_url(
            crate::table::builder::ensure_table_uri(table_path).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(table.version(), Some(1));
    }

    #[tokio::test]
    async fn test_nonexistent_table_error() {
        use crate::DeltaTableError;

        // Use a path that exists but is not a delta table
        let table_dir = tempfile::tempdir().unwrap();
        let nonexistent_path = table_dir.path().join("not_a_table");
        std::fs::create_dir(&nonexistent_path).unwrap();

        let result = BlindDeltaTable::try_new(nonexistent_path.to_str().unwrap()).await;
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            matches!(err, DeltaTableError::NotATable(_)),
            "Expected NotATable error, got: {:?}",
            err
        );
    }

    #[test]
    fn test_stats_num_records_extraction() {
        use arrow::array::{Array, Int64Array, StructArray};

        let adds = vec![
            Add {
                path: "file1.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 1000,
                modification_time: 123456,
                data_change: true,
                stats: Some(r#"{"numRecords": 500}"#.to_string()),
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
            Add {
                path: "file2.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 2000,
                modification_time: 123457,
                data_change: true,
                stats: Some(
                    r#"{"numRecords": 1000, "minValues": {}, "maxValues": {}}"#.to_string(),
                ),
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
            Add {
                path: "file3.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 500,
                modification_time: 123458,
                data_change: true,
                stats: None, // No stats
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
            Add {
                path: "file4.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 800,
                modification_time: 123459,
                data_change: true,
                stats: Some(r#"{"invalid": "json"}"#.to_string()), // No numRecords field
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
        ];

        let stats_schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        let batch = adds_to_record_batch(&adds, stats_schema).unwrap();

        // Get the stats column (index 4)
        let stats_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();

        // Get numRecords from the struct
        let num_records = stats_col
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!(num_records.value(0), 500);
        assert_eq!(num_records.value(1), 1000);
        assert!(num_records.is_null(2)); // No stats
        assert!(num_records.is_null(3)); // No numRecords field
    }

    #[test]
    fn test_multiple_partition_values() {
        use arrow::array::{Array, MapArray};

        let adds = vec![Add {
            path: "part-00000.parquet".to_string(),
            partition_values: {
                let mut m = HashMap::new();
                m.insert("year".to_string(), Some("2024".to_string()));
                m.insert("month".to_string(), Some("01".to_string()));
                m.insert("day".to_string(), Some("15".to_string()));
                m
            },
            size: 1024,
            modification_time: 1234567890,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
        }];

        let stats_schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        let batch = adds_to_record_batch(&adds, stats_schema).unwrap();
        assert_eq!(batch.num_rows(), 1);

        // Verify partition values map was created with 3 entries
        let partition_col = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
        assert!(!partition_col.is_null(0));
        // Map should have 3 key-value pairs
        assert_eq!(partition_col.value(0).len(), 3);
    }

    #[test]
    fn test_null_partition_value() {
        use arrow::array::{Array, MapArray, StringArray};

        let adds = vec![Add {
            path: "part-00000.parquet".to_string(),
            partition_values: {
                let mut m = HashMap::new();
                m.insert("category".to_string(), None); // null partition value
                m
            },
            size: 1024,
            modification_time: 1234567890,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
        }];

        let stats_schema = Arc::new(
            StructType::try_new([StructField::new("numRecords", DataType::LONG, true)]).unwrap(),
        );
        let batch = adds_to_record_batch(&adds, stats_schema).unwrap();
        assert_eq!(batch.num_rows(), 1);

        // Verify partition values map has 1 entry with null value
        let partition_col = batch.column(1).as_any().downcast_ref::<MapArray>().unwrap();
        let map_entries = partition_col.value(0);
        assert_eq!(map_entries.len(), 1);

        // Value should be null
        let values = map_entries
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(values.is_null(0));
    }

    #[tokio::test]
    async fn test_schema_mismatch_error() {
        use crate::writer::{DeltaWriter, RecordBatchWriter};
        use arrow::array::StringArray;
        use arrow::datatypes::{Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        // Create table with Integer column
        let _table = CreateBuilder::new()
            .with_location(table_path)
            .with_table_name("schema-mismatch-test")
            .with_columns(vec![StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )])
            .await
            .unwrap();

        let blind = BlindDeltaTable::try_new(table_path).await.unwrap();

        // Try to write String data to Integer column
        let wrong_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            arrow::datatypes::DataType::Utf8, // Wrong type
            true,
        )]));
        let batch = RecordBatch::try_new(
            wrong_schema,
            vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
        )
        .unwrap();

        let mut writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        let result = writer.write(batch).await;

        // Should fail due to schema mismatch
        assert!(result.is_err(), "Expected schema mismatch error");
    }
}
