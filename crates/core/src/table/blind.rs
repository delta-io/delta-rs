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

use arrow::record_batch::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::arrow_utils::parse_json_to_struct;
use delta_kernel::schema::SchemaRef as KernelSchemaRef;
use delta_kernel::table_properties::TableProperties;
use delta_kernel::transaction::{CommitResult, UpdateTableOperation};
use url::Url;

use super::builder::ensure_table_uri;
use super::config::TablePropertiesExt;
use crate::DeltaResult;
use crate::kernel::{Add, Metadata, Protocol, Snapshot};
use crate::logstore::{LogStoreRef, ObjectStoreRef, StorageConfig};

/// Maximum number of commit retries for blind append operations.
const BLIND_COMMIT_MAX_RETRIES: usize = 15;

/// Options for committing file additions through [`BlindDeltaTable`].
///
/// Application transaction identifiers are recorded atomically with the added files.
#[derive(Debug, Clone, Default)]
pub struct BlindCommitOptions {
    transaction_ids: Vec<(String, i64)>,
}

impl BlindCommitOptions {
    /// Record an application-specific transaction version with the file additions.
    ///
    /// Each application id must be unique within a commit. The kernel rejects duplicate
    /// ids and sets each action's `lastUpdated` to the commit timestamp.
    /// Recording an identifier does not automatically skip previously committed batches;
    /// callers must check [`BlindDeltaTable::transaction_version`] before replaying them.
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
        let snapshot = Snapshot::try_new(log_store.as_ref(), None).await?;

        Ok(Self {
            log_store,
            snapshot,
        })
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

    /// Return the application transaction version recorded in this handle's snapshot.
    ///
    /// Returns `None` if the application has no retained transaction identifier. This
    /// lookup respects transaction retention and does not refresh the snapshot to include
    /// other writers' commits. Lookup failures are returned as errors.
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

    /// Commit add actions to the table.
    ///
    /// This commits the provided Add actions as an append operation to the Delta table
    /// using the Kernel Transaction API directly. Statistics are projected to the
    /// transaction statistics schema and parsed using the kernel JSON conversion rules.
    /// Invalid date, timestamp, and decimal values become null within the statistics.
    ///
    /// # Errors
    ///
    /// Malformed statistics JSON or fields that cannot be decoded cause an error before
    /// any commit is written.
    ///
    /// # Arguments
    ///
    /// * `adds` - The Add file actions to commit
    ///
    /// # Returns
    ///
    /// The new version number after the commit.
    pub async fn commit(&mut self, adds: Vec<Add>) -> DeltaResult<u64> {
        self.commit_with(adds, BlindCommitOptions::default()).await
    }

    /// Commit file additions and application transaction identifiers atomically.
    ///
    /// Statistics follow the same conversion rules as [`Self::commit`]. Application
    /// identifiers are retained across retryable commit attempts. A conflicting commit
    /// returns [`crate::DeltaTableError::VersionAlreadyExists`]; callers must reopen the
    /// table and check [`Self::transaction_version`] before retrying their batch.
    ///
    /// Returns the committed table version and updates this handle to that version.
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

        let kernel_snapshot = self.snapshot.inner.clone();
        let engine = self.log_store.engine();

        let commit_version = spawn_blocking_with_span(move || {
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
                    Ok(CommitResult::Committed(committed)) => {
                        return Ok(committed.commit_version());
                    }
                    Ok(CommitResult::Conflicted(conflict)) => {
                        return Err(DeltaTableError::VersionAlreadyExists(
                            conflict.conflict_version(),
                        ));
                    }
                    Ok(CommitResult::Retryable(retryable)) => {
                        retries += 1;
                        if retries >= BLIND_COMMIT_MAX_RETRIES {
                            return Err(DeltaTableError::Generic(format!(
                                "Max commit attempts ({}) exceeded",
                                BLIND_COMMIT_MAX_RETRIES
                            )));
                        }
                        txn = retryable.transaction;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        })
        .await
        .map_err(|e| DeltaTableError::Generic(e.to_string()))??;

        self.snapshot = Snapshot::try_new(self.log_store().as_ref(), Some(commit_version)).await?;
        Ok(commit_version)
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

    let paths: Vec<&str> = adds.iter().map(|a| a.path.as_str()).collect();
    let path_array: ArrayRef = Arc::new(arrow::array::StringArray::from(paths));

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
