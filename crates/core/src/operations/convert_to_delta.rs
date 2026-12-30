//! Command for converting a Parquet table to a Delta table in place
// https://github.com/delta-io/delta/blob/1d5dd774111395b0c4dc1a69c94abc169b1c83b6/spark/src/main/scala/org/apache/spark/sql/delta/commands/ConvertToDeltaCommand.scala
use std::collections::HashMap;
use std::num::TryFromIntError;
use std::str::{FromStr, Utf8Error};
use std::sync::Arc;

use crate::logstore::parquet_reader::ParquetObjectReader;
use arrow_schema::{ArrowError, Schema as ArrowSchema};
use delta_kernel::engine::arrow_conversion::TryIntoKernel as _;
use delta_kernel::schema::StructType;
use futures::TryStreamExt;
use futures::future::{self, BoxFuture};
use indexmap::IndexMap;
use itertools::Itertools;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::errors::ParquetError;
use percent_encoding::percent_decode_str;
use tracing::debug;

use crate::kernel::schema::cast::normalize_for_delta;
use crate::kernel::transaction::{CommitBuilder, CommitProperties};
use crate::logstore::{StorageConfig, with_operation};
use crate::operations::get_num_idx_cols_and_stats_columns;
use crate::{
    DeltaResult, DeltaTable, DeltaTableError, NULL_PARTITION_VALUE_DATA_PATH, ObjectStoreError,
    kernel::{Add, DataType, StructField, scalars::ScalarExt},
    logstore::{LogStore, LogStoreRef},
    operations::create::CreateBuilder,
    protocol::{DeltaOperation, SaveMode},
    table::builder::ensure_table_uri,
    table::config::TableProperty,
    writer::stats::stats_from_parquet_metadata,
};

/// Error converting a Parquet table to a Delta table
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("Object store error: {0}")]
    ObjectStore(#[from] ObjectStoreError),
    #[error("Arrow error: {0}")]
    Arrow(#[from] ArrowError),
    #[error("Parquet error: {0}")]
    Parquet(#[from] ParquetError),
    #[error("DeltaTable error: {0}")]
    DeltaTable(#[from] DeltaTableError),
    #[error("Error percent-decoding as UTF-8: {0}")]
    PercentDecode(#[from] Utf8Error),
    #[error("Error converting usize to i64: {0}")]
    TryFromUsize(#[from] TryFromIntError),
    #[error("No parquet file is found in the given location")]
    ParquetFileNotFound,
    #[error(
        "The schema of partition columns must be provided to convert a Parquet table to a Delta table"
    )]
    MissingPartitionSchema,
    #[error("Partition column provided by the user does not exist in the parquet files")]
    PartitionColumnNotExist,
    #[error(
        "Expected {expected} partition directories in the path of {path} for the directory partition strategy, found {found}"
    )]
    PartitionDepthMismatch {
        expected: usize,
        found: usize,
        path: String,
    },
    #[error("The given location is already a delta table location")]
    DeltaTableAlready,
    #[error("Location must be provided to convert a Parquet table to a Delta table")]
    MissingLocation,
    #[error("The location provided must be a valid URL")]
    InvalidLocation(#[from] url::ParseError),
}

impl From<Error> for DeltaTableError {
    fn from(err: Error) -> Self {
        match err {
            Error::ObjectStore(e) => DeltaTableError::ObjectStore { source: e },
            Error::Arrow(e) => DeltaTableError::Arrow { source: e },
            Error::Parquet(e) => DeltaTableError::Parquet { source: e },
            Error::DeltaTable(e) => e,
            _ => DeltaTableError::GenericError {
                source: Box::new(err),
            },
        }
    }
}

/// The partition strategy used by the Parquet table
#[non_exhaustive]
#[derive(Default)]
pub enum PartitionStrategy {
    /// Hive-partitioning: every directory in a file path is named `column=value`
    #[default]
    Hive,
    /// Directory-partitioning: every directory in a file path is a bare value, mapped in order
    /// onto the partition schema (`2020/01/part-0.parquet` with partition columns `year`, `month`)
    Directory,
}

impl FromStr for PartitionStrategy {
    type Err = DeltaTableError;

    fn from_str(s: &str) -> DeltaResult<Self> {
        match s.to_ascii_lowercase().as_str() {
            "hive" => Ok(PartitionStrategy::Hive),
            "directory" => Ok(PartitionStrategy::Directory),
            _ => Err(DeltaTableError::Generic(format!(
                "Invalid partition strategy provided {s}"
            ))),
        }
    }
}

/// Build an operation to convert a Parquet table to a [`DeltaTable`] in place
pub struct ConvertToDeltaBuilder {
    log_store: Option<LogStoreRef>,
    location: Option<String>,
    storage_options: Option<HashMap<String, String>>,
    partition_schema: IndexMap<String, StructField>,
    partition_strategy: PartitionStrategy,
    mode: SaveMode,
    name: Option<String>,
    comment: Option<String>,
    configuration: HashMap<String, Option<String>>,
    collect_stats: bool,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
}

impl Default for ConvertToDeltaBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ConvertToDeltaBuilder {
    fn log_store(&self) -> &LogStoreRef {
        self.log_store
            .as_ref()
            .expect("Log store should be available at this stage.")
    }
}

impl ConvertToDeltaBuilder {
    /// Create a new [`ConvertToDeltaBuilder`]
    pub fn new() -> Self {
        Self {
            log_store: None,
            location: None,
            storage_options: None,
            partition_schema: Default::default(),
            partition_strategy: Default::default(),
            mode: SaveMode::ErrorIfExists,
            name: None,
            comment: None,
            configuration: Default::default(),
            collect_stats: true,
            commit_properties: CommitProperties::default(),
        }
    }

    /// Provide a [`LogStore`] instance, that points at table location
    pub fn with_log_store(mut self, log_store: Arc<dyn LogStore>) -> Self {
        self.log_store = Some(log_store);
        self
    }

    /// Specify the path to the location where table data is stored,
    /// which could be a path on distributed storage.
    ///
    /// If an object store is also passed using `with_log_store()`, this path will be ignored.
    pub fn with_location(mut self, location: impl Into<String>) -> Self {
        self.location = Some(location.into());
        self
    }

    /// Set options used to initialize storage backend
    ///
    /// Options may be passed in the HashMap or set as environment variables.
    ///
    /// [crate::table::builder::s3_storage_options] describes the available options for the AWS or S3-compliant backend.
    /// If an object store is also passed using `with_log_store()`, these options will be ignored.
    pub fn with_storage_options(mut self, storage_options: HashMap<String, String>) -> Self {
        self.storage_options = Some(storage_options);
        self
    }

    /// Specify the partition schema of the Parquet table
    ///
    /// With [`PartitionStrategy::Directory`], the fields are mapped in order onto the directories
    /// of each file path
    pub fn with_partition_schema(
        mut self,
        partition_schema: impl IntoIterator<Item = StructField>,
    ) -> Self {
        self.partition_schema = partition_schema
            .into_iter()
            .map(|f| (f.name.clone(), f))
            .collect();
        self
    }

    /// Specify the partition strategy of the Parquet table
    pub fn with_partition_strategy(mut self, strategy: PartitionStrategy) -> Self {
        self.partition_strategy = strategy;
        self
    }
    /// Specify the behavior when a table exists at location
    pub fn with_save_mode(mut self, save_mode: SaveMode) -> Self {
        self.mode = save_mode;
        self
    }

    /// Specify the table name. Optionally qualified with
    /// a database name [database_name.] table_name.
    pub fn with_table_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Comment to describe the table.
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Set configuration on created table
    pub fn with_configuration(
        mut self,
        configuration: impl IntoIterator<Item = (impl Into<String>, Option<impl Into<String>>)>,
    ) -> Self {
        self.configuration = configuration
            .into_iter()
            .map(|(k, v)| (k.into(), v.map(|s| s.into())))
            .collect();
        self
    }

    /// Specify a table property in the table configuration
    pub fn with_configuration_property(
        mut self,
        key: TableProperty,
        value: Option<impl Into<String>>,
    ) -> Self {
        self.configuration
            .insert(key.as_ref().into(), value.map(|v| v.into()));
        self
    }

    /// Skip reading file statistics from the Parquet footers
    pub fn without_stats(mut self) -> Self {
        self.collect_stats = false;
        self
    }

    /// Additional metadata to be added to commit info
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }

    /// Consume self into CreateBuilder with corresponding add actions, schemas and operation meta
    async fn into_create_builder(mut self) -> Result<PreparedConversion, Error> {
        // Use the specified log store. If a log store is not provided, create a new store from the specified path.
        // Return an error if neither log store nor path is provided
        self.log_store = if let Some(log_store) = self.log_store {
            Some(log_store)
        } else if let Some(location) = self.location.clone() {
            let storage_config =
                StorageConfig::parse_options(self.storage_options.clone().unwrap_or_default())?;

            Some(crate::logstore::logstore_for(
                &ensure_table_uri(location)?,
                storage_config,
            )?)
        } else {
            return Err(Error::MissingLocation);
        };

        // Return an error if the location is already a Delta table location
        if self.log_store().is_delta_table_location().await? {
            return Err(Error::DeltaTableAlready);
        }
        debug!(
            "Converting Parquet table in log store location: {:?}",
            self.log_store().root_url()
        );

        // Get all the parquet files in the location
        let object_store = self.log_store().object_store();
        let mut files = Vec::new();
        object_store
            .list(None)
            .try_for_each_concurrent(10, |meta| {
                if Some("parquet") == meta.location.extension() {
                    debug!("Found parquet file {:#?}", meta.location);
                    files.push(meta);
                }
                future::ready(Ok(()))
            })
            .await?;

        if files.is_empty() {
            return Err(Error::ParquetFileNotFound);
        }

        // Iterate over the parquet files. Parse partition columns, generate add actions and collect parquet file schemas
        let mut arrow_schemas = Vec::new();
        let mut actions = Vec::new();
        // partition columns that were defined by caller and are expected to apply on this table
        let mut expected_partitions: IndexMap<String, StructField> = self.partition_schema.clone();
        // The schema of all unique partition columns in a Parquet table, in the order they were first seen
        let mut partition_schema_fields: IndexMap<String, StructField> = IndexMap::new();

        // Obtain settings on which columns to skip collecting stats on if any
        let (num_indexed_cols, stats_columns) =
            get_num_idx_cols_and_stats_columns(None, self.configuration.clone());

        for file in files {
            // A HashMap from partition column to value for this parquet file only
            let mut partition_values = HashMap::new();
            let location = file.location.clone().to_string();
            // Every path segment but the last one (the file name) is a partition directory
            let segments: Vec<&str> = location.split('/').collect();
            let directories = &segments[..segments.len() - 1];

            if matches!(self.partition_strategy, PartitionStrategy::Directory)
                && directories.len() != self.partition_schema.len()
            {
                return Err(Error::PartitionDepthMismatch {
                    expected: self.partition_schema.len(),
                    found: directories.len(),
                    path: location,
                });
            }

            for (position, directory) in directories.iter().enumerate() {
                let (key, value) = match self.partition_strategy {
                    PartitionStrategy::Hive => directory
                        .split_once('=')
                        .ok_or(Error::MissingPartitionSchema)?,
                    PartitionStrategy::Directory => {
                        // Safety: the number of directories was checked against the partition schema above
                        let (key, _) = self.partition_schema.get_index(position).unwrap();
                        (key.as_str(), *directory)
                    }
                };

                if !partition_schema_fields.contains_key(key) {
                    // Return an error if the schema of a partition column is not provided by user
                    let schema = expected_partitions
                        .shift_remove(key)
                        .ok_or(Error::MissingPartitionSchema)?;
                    partition_schema_fields.insert(key.to_string(), schema);
                }

                // Safety: we just checked that the key is present in the map
                let field = partition_schema_fields.get(key).unwrap();
                partition_values.insert(key.to_string(), parse_partition_value(field, value)?);
            }

            let object_reader =
                ParquetObjectReader::new(object_store.clone(), file.location.clone())
                    .with_file_size(file.size);

            let batch_builder = ParquetRecordBatchStreamBuilder::new(object_reader).await?;

            let stats_string = if self.collect_stats {
                let parquet_metadata = batch_builder.metadata();
                let stats = stats_from_parquet_metadata(
                    &IndexMap::from_iter(partition_values.clone()),
                    parquet_metadata.as_ref(),
                    num_indexed_cols,
                    &stats_columns,
                )
                .map_err(|e| Error::DeltaTable(e.into()))?;
                Some(serde_json::to_string(&stats).map_err(|e| Error::DeltaTable(e.into()))?)
            } else {
                None
            };

            actions.push(
                Add {
                    // The key of the file as is. The log encodes it when the action is serialized
                    path: file.location.to_string(),
                    size: i64::try_from(file.size)?,
                    partition_values: partition_values
                        .into_iter()
                        .map(|(k, v)| {
                            (
                                k,
                                if v.is_null() {
                                    None
                                } else {
                                    Some(v.serialize())
                                },
                            )
                        })
                        .collect(),
                    modification_time: file.last_modified.timestamp_millis(),
                    data_change: true,
                    stats: stats_string,
                    ..Default::default()
                }
                .into(),
            );

            let mut arrow_schema = batch_builder.schema().as_ref().clone();

            // Arrow schema of Parquet files may have conflicting metadata
            // Since Arrow schema metadata is not used to generate Delta table schema, we set the metadata field to an empty HashMap
            arrow_schema.metadata = HashMap::new().into();
            arrow_schemas.push(arrow_schema);
        }

        if !expected_partitions.is_empty() {
            // Partition column provided by the user does not exist in the parquet files
            return Err(Error::PartitionColumnNotExist);
        }

        // Merge parquet file schemas
        // This step is needed because timestamp will not be preserved when copying files in S3. We can't use the schema of the latest parquet file as Delta table's schema
        let merged_schema = ArrowSchema::try_merge(arrow_schemas)?;
        let converted_schema = normalize_for_delta(&Arc::new(merged_schema));
        let schema: StructType = converted_schema.as_ref().try_into_kernel()?;

        let mut schema_fields = schema.fields().collect_vec();
        schema_fields.append(&mut partition_schema_fields.values().collect::<Vec<_>>());

        let operation = DeltaOperation::Convert {
            num_files: i64::try_from(actions.len())?,
            partition_by: partition_schema_fields.keys().cloned().collect(),
            collect_stats: self.collect_stats,
        };

        // Generate CreateBuilder with corresponding add actions, schemas and operation meta
        let mut builder = CreateBuilder::new()
            .with_log_store(self.log_store().clone())
            .with_columns(schema_fields.into_iter().cloned())
            .with_partition_columns(partition_schema_fields.keys().cloned())
            .with_actions(actions)
            .with_save_mode(self.mode)
            .with_configuration(self.configuration);
        if let Some(name) = self.name {
            builder = builder.with_table_name(name);
        }
        if let Some(comment) = self.comment {
            builder = builder.with_comment(comment);
        }
        Ok(PreparedConversion {
            builder,
            operation,
            commit_properties: self.commit_properties,
        })
    }
}

/// Everything needed to commit a conversion, prepared from a [`ConvertToDeltaBuilder`]
struct PreparedConversion {
    /// Builds the protocol, metadata and add actions of the new table using CreateBuilder
    builder: CreateBuilder,
    /// The `CONVERT` operation written to the commit log
    operation: DeltaOperation,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
}

/// Parse the value of a partition directory into a scalar of the partition column's type
fn parse_partition_value(
    field: &StructField,
    value: &str,
) -> Result<delta_kernel::expressions::Scalar, Error> {
    if value == NULL_PARTITION_VALUE_DATA_PATH {
        return Ok(delta_kernel::expressions::Scalar::Null(
            field.data_type().clone(),
        ));
    }
    let decoded = percent_decode_str(value).decode_utf8()?;
    match field.data_type() {
        DataType::Primitive(p) => p.parse_scalar(decoded.as_ref()),
        _ => Err(delta_kernel::KernelError::Generic(format!(
            "Expected primitive type, found: {:?}",
            field.data_type()
        ))),
    }
    .map_err(|_| Error::MissingPartitionSchema)
}

impl std::future::IntoFuture for ConvertToDeltaBuilder {
    type Output = DeltaResult<DeltaTable>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let prepared = this
                .into_create_builder()
                .await
                .map_err(DeltaTableError::from)?;
            let PreparedConversion {
                builder,
                operation,
                commit_properties,
            } = prepared;

            // Reuse the create builder to assemble the protocol, metadata and add actions
            let (mut table, actions, _) = builder.into_table_and_actions().await?;

            let parent = table.log_store();
            let version = with_operation(&parent, |log_store| async move {
                Ok(CommitBuilder::from(commit_properties)
                    .with_actions(actions)
                    .build(None, log_store, operation)
                    .await?
                    .version())
            })
            .await?;
            table.load_version(version).await?;
            Ok(table)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use arrow::array::{Int32Array, TimestampMillisecondArray};
    use arrow::record_batch::RecordBatch;
    use delta_kernel::expressions::Scalar;
    use futures::StreamExt;
    use itertools::Itertools;
    use object_store::ObjectStoreExt as _;
    use parquet::arrow::ArrowWriter;
    use pretty_assertions::assert_eq;
    use std::fs::File;
    use tempfile::tempdir;

    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, TimeUnit};

    use super::*;
    use crate::kernel::{DataType, PrimitiveType, Version};
    use crate::open_table;
    use crate::test_utils::file_paths_from;

    fn schema_field(key: &str, primitive: PrimitiveType, nullable: bool) -> StructField {
        StructField::new(key.to_string(), DataType::Primitive(primitive), nullable)
    }

    // Write one-row Parquet files with an `id` column at the given paths under `root`
    fn write_parquet_files(root: &std::path::Path, relative_paths: &[&str]) {
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            true,
        )]));
        for (id, relative_path) in relative_paths.iter().enumerate() {
            let path = root.join(relative_path);
            fs::create_dir_all(path.parent().unwrap()).expect("Failed to create directories");
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![id as i32]))],
            )
            .expect("Failed to create record batch");
            let file = File::create(&path).expect("Failed to create parquet file");
            let mut writer = ArrowWriter::try_new(file, schema.clone(), None)
                .expect("Failed to create parquet writer");
            writer.write(&batch).expect("Failed to write batch");
            writer.close().expect("Failed to close writer");
        }
    }

    // Copy all Parquet files in the source location to a temp dir (with Delta log removed)
    fn copy_files(src: impl AsRef<std::path::Path>, dst: impl AsRef<std::path::Path>) {
        fs::create_dir_all(&dst).expect("Failed to create all directories");
        let files = fs::read_dir(src).expect("Failed to read source directory");
        for file in files {
            let file = file.expect("Failed to read file");
            let name = file.file_name();
            // Skip Delta log
            if name.to_str() != Some("_delta_log") {
                if file.file_type().expect("Failed to get file type").is_dir() {
                    copy_files(file.path(), dst.as_ref().join(name));
                } else {
                    fs::copy(file.path(), dst.as_ref().join(name)).expect("Failed to copy file");
                }
            }
        }
    }

    fn log_store(path: impl Into<String>) -> LogStoreRef {
        let path: String = path.into();
        let location = ensure_table_uri(path).expect("Failed to get the URI from the path");
        crate::logstore::logstore_for(&location, StorageConfig::default())
            .expect("Failed to create an object store")
    }

    async fn create_delta_table(
        path: &str,
        partition_schema: Vec<StructField>,
        // Whether testing on object store or path
        from_path: bool,
    ) -> (tempfile::TempDir, DeltaTable) {
        let root = tempdir().expect("Failed to create a temp directory");
        let temp_dir = root
            .path()
            .to_str()
            .expect("Failed to convert Path to string slice");
        // Copy all files to a temp directory to perform testing. Skip Delta log
        copy_files(format!("{}/{path}", env!("CARGO_MANIFEST_DIR")), temp_dir);
        let builder = if from_path {
            ConvertToDeltaBuilder::new().with_location(
                ensure_table_uri(temp_dir).expect("Failed to turn temp dir into a URL"),
            )
        } else {
            ConvertToDeltaBuilder::new().with_log_store(log_store(temp_dir))
        };
        (
            root,
            builder
                .with_partition_schema(partition_schema)
                .await
                .unwrap_or_else(|e| {
                    panic!("Failed to convert to Delta table. Location: {path}. Error: {e}")
                }),
        )
    }

    async fn open_created_delta_table(
        path: &str,
        partition_schema: Vec<StructField>,
    ) -> (tempfile::TempDir, DeltaTable) {
        // The [TempDir] has to be returned so that it stays in scoipe until the function completes
        let root = tempdir().expect("Failed to create a temp directory");
        let temp_dir = root
            .path()
            .to_str()
            .expect("Failed to convert to string slice");
        // Copy all files to a temp directory to perform testing. Skip Delta log
        copy_files(format!("{}/{path}", env!("CARGO_MANIFEST_DIR")), temp_dir);
        ConvertToDeltaBuilder::new()
            .with_log_store(log_store(temp_dir))
            .with_partition_schema(partition_schema)
            .await
            .unwrap_or_else(|e| {
                panic!("Failed to convert to Delta table. Location: {path}. Error: {e}")
            });
        let table_uri = url::Url::from_directory_path(std::path::Path::new(temp_dir)).unwrap();
        (
            root,
            open_table(table_uri).await.expect("Failed to open table"),
        )
    }

    async fn assert_delta_table(
        table: DeltaTable,
        // Test data location in the repo
        test_data_from: &str,
        expected_version: Version,
        expected_paths: Vec<String>,
        expected_schema: Vec<StructField>,
        expected_partition_values: &[(String, Scalar)],
    ) {
        assert_eq!(
            table.version(),
            Some(expected_version),
            "Testing location: {test_data_from:?}"
        );

        // Execute the future, blocking the current thread until completion
        let mut files = file_paths_from(table.state().unwrap(), &table.log_store())
            .await
            .unwrap();

        files.sort();
        assert_eq!(
            files, expected_paths,
            "Testing location: {test_data_from:?}"
        );

        let mut schema_fields = table
            .state()
            .expect("Failed to get snapshot")
            .schema()
            .fields()
            .cloned()
            .collect_vec();
        schema_fields.sort_by(|a, b| a.name().cmp(b.name()));
        assert_eq!(
            schema_fields, expected_schema,
            "Testing location: {test_data_from:?}"
        );

        let mut partition_values = table
            .eager_snapshot()
            .await
            .unwrap()
            .log_data()
            .iter()
            .flat_map(|add| {
                let Some(vals) = add.partition_values() else {
                    return Vec::new();
                };
                vals.fields()
                    .zip(vals.values().iter())
                    .map(|(k, v)| (k.name().to_string(), v.clone()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        partition_values.sort_by_key(|(k, v)| (k.clone(), v.serialize()));

        for (position, expected) in expected_partition_values.iter().enumerate() {
            let (key, value) = expected;
            let (found_key, found_value) = partition_values[position].clone();
            assert_eq!(key, &found_key);

            match (value, found_value) {
                // no-op the null comparison due to a breaking change in delta-kernel-rs 0.7.0
                // which changes null comparables
                (Scalar::Null(_), Scalar::Null(_)) => {}
                (v, fv) => assert_eq!(v, &fv),
            }
        }
    }

    // Test Parquet files in object store location
    #[tokio::test]
    async fn test_convert_to_delta() {
        let path = "../test/tests/data/delta-0.8.0-date";
        let (_tmp, table) = create_delta_table(path, Vec::new(), false).await;
        let action = table
            .get_active_add_actions_by_partitions(&[])
            .next()
            .await
            .expect("Iterator index overflows")
            .unwrap();
        assert_eq!(
            action.path(),
            "part-00000-d22c627d-9655-4153-9527-f8995620fa42-c000.snappy.parquet"
        );

        let Some(Scalar::Struct(data)) = action.min_values() else {
            panic!("Missing min values");
        };
        assert_eq!(data.values(), vec![Scalar::Date(18628), Scalar::Integer(1)]);

        let Some(Scalar::Struct(data)) = action.max_values() else {
            panic!("Missing max values");
        };
        assert_eq!(data.values(), vec![Scalar::Date(18632), Scalar::Integer(5)]);

        assert_delta_table(
            table,
            path,
            0,
            vec!["part-00000-d22c627d-9655-4153-9527-f8995620fa42-c000.snappy.parquet".into()],
            vec![
                StructField::new("date", DataType::DATE, true),
                schema_field("dayOfYear", PrimitiveType::Integer, true),
            ],
            &[],
        )
        .await;

        let path = "../test/tests/data/delta-0.8.0-null-partition";
        let (_tmp2, table) = create_delta_table(
            path,
            vec![schema_field("k", PrimitiveType::String, true)],
            false,
        )
        .await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                    "k=A/part-00000-b1f1dbbb-70bc-4970-893f-9bb772bf246e.c000.snappy.parquet".to_string(),
                    "k=__HIVE_DEFAULT_PARTITION__/part-00001-8474ac85-360b-4f58-b3ea-23990c71b932.c000.snappy.parquet".to_string(),
            ],
            vec![
                StructField::new("k", DataType::STRING, true),
                StructField::new("v", DataType::LONG, true),
            ],
            &[
                ("k".to_string(), Scalar::String("A".to_string())),
                ("k".to_string(), Scalar::Null(DataType::STRING)),
            ],
        ).await;

        let path = "../test/tests/data/delta-0.8.0-special-partition";
        let (_tmp3, table) = create_delta_table(
            path,
            vec![schema_field("x", PrimitiveType::String, true)],
            false,
        )
        .await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "x=A%2FA/part-00007-b350e235-2832-45df-9918-6cab4f7578f7.c000.snappy.parquet"
                    .to_string(),
                "x=B%20B/part-00015-e9abbc6f-85e9-457b-be8e-e9f5b8a22890.c000.snappy.parquet"
                    .to_string(),
            ],
            vec![
                schema_field("x", PrimitiveType::String, true),
                schema_field("y", PrimitiveType::Long, true),
            ],
            &[
                ("x".to_string(), Scalar::String("A/A".to_string())),
                ("x".to_string(), Scalar::String("B B".to_string())),
            ],
        )
        .await;

        let path = "../test/tests/data/delta-0.8.0-partitioned";
        let (_tmp4, table) = create_delta_table(
            path,
            vec![
                schema_field("day", PrimitiveType::String, true),
                schema_field("month", PrimitiveType::String, true),
                schema_field("year", PrimitiveType::String, true),
            ],
            false,
        )
        .await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                    "year=2020/month=1/day=1/part-00000-8eafa330-3be9-4a39-ad78-fd13c2027c7e.c000.snappy.parquet".to_string(),
                    "year=2020/month=2/day=3/part-00000-94d16827-f2fd-42cd-a060-f67ccc63ced9.c000.snappy.parquet".to_string(),
                    "year=2020/month=2/day=5/part-00000-89cdd4c8-2af7-4add-8ea3-3990b2f027b5.c000.snappy.parquet".to_string(),
                    "year=2021/month=12/day=20/part-00000-9275fdf4-3961-4184-baa0-1c8a2bb98104.c000.snappy.parquet".to_string(),
                    "year=2021/month=12/day=4/part-00000-6dc763c0-3e8b-4d52-b19e-1f92af3fbb25.c000.snappy.parquet".to_string(),
                    "year=2021/month=4/day=5/part-00000-c5856301-3439-4032-a6fc-22b7bc92bebb.c000.snappy.parquet".to_string(),
            ],
            vec![
                schema_field("day", PrimitiveType::String, true),
                schema_field("month", PrimitiveType::String, true),
                schema_field("value", PrimitiveType::String, true),
                schema_field("year", PrimitiveType::String, true),
            ],
            &[
                ("day".to_string(), Scalar::String("1".to_string())),
                ("day".to_string(), Scalar::String("20".to_string())),
                ("day".to_string(), Scalar::String("3".to_string())),
                ("day".to_string(), Scalar::String("4".to_string())),
                ("day".to_string(), Scalar::String("5".to_string())),
                ("day".to_string(), Scalar::String("5".to_string())),
                ("month".to_string(), Scalar::String("1".to_string())),
                ("month".to_string(), Scalar::String("12".to_string())),
                ("month".to_string(), Scalar::String("12".to_string())),
                ("month".to_string(), Scalar::String("2".to_string())),
                ("month".to_string(), Scalar::String("2".to_string())),
                ("month".to_string(), Scalar::String("4".to_string())),
                ("year".to_string(), Scalar::String("2020".to_string())),
                ("year".to_string(), Scalar::String("2020".to_string())),
                ("year".to_string(), Scalar::String("2020".to_string())),
                ("year".to_string(), Scalar::String("2021".to_string())),
                ("year".to_string(), Scalar::String("2021".to_string())),
                ("year".to_string(), Scalar::String("2021".to_string())),
            ],
        ).await;
    }

    // Test opening the newly created Delta table
    #[tokio::test]
    async fn test_open_created_delta_table() {
        let path = "../test/tests/data/delta-0.2.0";
        let (_tmp, table) = open_created_delta_table(path, Vec::new()).await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "part-00000-512e1537-8aaa-4193-b8b4-bef3de0de409-c000.snappy.parquet".to_string(),
                "part-00000-7c2deba3-1994-4fb8-bc07-d46c948aa415-c000.snappy.parquet".to_string(),
                "part-00000-b44fcdb0-8b06-4f3a-8606-f8311a96f6dc-c000.snappy.parquet".to_string(),
                "part-00000-cb6b150b-30b8-4662-ad28-ff32ddab96d2-c000.snappy.parquet".to_string(),
                "part-00001-185eca06-e017-4dea-ae49-fc48b973e37e-c000.snappy.parquet".to_string(),
                "part-00001-4327c977-2734-4477-9507-7ccf67924649-c000.snappy.parquet".to_string(),
                "part-00001-c373a5bd-85f0-4758-815e-7eb62007a15c-c000.snappy.parquet".to_string(),
            ],
            vec![schema_field("value", PrimitiveType::Integer, false)],
            &[],
        )
        .await;

        let path = "../test/tests/data/delta-0.8-empty";
        let (_tmp2, table) = open_created_delta_table(path, Vec::new()).await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "part-00000-b0cc5102-6177-4d60-80d3-b5d170011621-c000.snappy.parquet".to_string(),
                "part-00007-02b8c308-e5a7-41a8-a653-cb5594582017-c000.snappy.parquet".to_string(),
            ],
            vec![schema_field("column", PrimitiveType::Long, true)],
            &[],
        )
        .await;

        let path = "../test/tests/data/delta-0.8.0";
        let (_tmp3, table) = open_created_delta_table(path, Vec::new()).await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "part-00000-04ec9591-0b73-459e-8d18-ba5711d6cbe1-c000.snappy.parquet".to_string(),
                "part-00000-c9b90f86-73e6-46c8-93ba-ff6bfaf892a1-c000.snappy.parquet".to_string(),
                "part-00001-911a94a2-43f6-4acb-8620-5e68c2654989-c000.snappy.parquet".to_string(),
            ],
            vec![schema_field("value", PrimitiveType::Integer, true)],
            &[],
        )
        .await;
    }

    // Test Parquet files in path
    #[tokio::test]
    async fn test_convert_to_delta_from_path() {
        let path = "../test/tests/data/delta-2.2.0-partitioned-types";
        let (_tmp, table) = create_delta_table(
            path,
            vec![
                schema_field("c1", PrimitiveType::Integer, true),
                schema_field("c2", PrimitiveType::String, true),
            ],
            true,
        )
        .await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "c1=4/c2=c/part-00003-f525f459-34f9-46f5-82d6-d42121d883fd.c000.snappy.parquet"
                    .to_string(),
                "c1=5/c2=b/part-00007-4e73fa3b-2c88-424a-8051-f8b54328ffdb.c000.snappy.parquet"
                    .to_string(),
                "c1=6/c2=a/part-00011-10619b10-b691-4fd0-acc4-2a9608499d7c.c000.snappy.parquet"
                    .to_string(),
            ],
            vec![
                schema_field("c1", PrimitiveType::Integer, true),
                schema_field("c2", PrimitiveType::String, true),
                schema_field("c3", PrimitiveType::Integer, true),
            ],
            &[
                ("c1".to_string(), Scalar::Integer(4)),
                ("c1".to_string(), Scalar::Integer(5)),
                ("c1".to_string(), Scalar::Integer(6)),
                ("c2".to_string(), Scalar::String("a".to_string())),
                ("c2".to_string(), Scalar::String("b".to_string())),
                ("c2".to_string(), Scalar::String("c".to_string())),
            ],
        )
        .await;

        let path = "../test/tests/data/delta-0.8.0-numeric-partition";
        let (_tmp2, table) = create_delta_table(
            path,
            vec![
                schema_field("x", PrimitiveType::Long, true),
                schema_field("y", PrimitiveType::Double, true),
            ],
            true,
        )
        .await;
        assert_delta_table(
            table,
            path,
            0,
            vec![
                "x=10/y=10.0/part-00015-24eb4845-2d25-4448-b3bb-5ed7f12635ab.c000.snappy.parquet"
                    .to_string(),
                "x=9/y=9.9/part-00007-3c50fba1-4264-446c-9c67-d8e24a1ccf83.c000.snappy.parquet"
                    .to_string(),
            ],
            vec![
                schema_field("x", PrimitiveType::Long, true),
                schema_field("y", PrimitiveType::Double, true),
                schema_field("z", PrimitiveType::String, true),
            ],
            &[
                ("x".to_string(), Scalar::Long(10)),
                ("x".to_string(), Scalar::Long(9)),
                ("y".to_string(), Scalar::Double(10.0)),
                ("y".to_string(), Scalar::Double(9.9)),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_missing_location() {
        let _table = ConvertToDeltaBuilder::new()
            .await
            .expect_err("Location is missing. Should error");
    }

    #[tokio::test]
    async fn test_empty_dir() {
        let temp_dir = tempdir().expect("Failed to create a temp directory");
        let temp_dir = temp_dir
            .path()
            .to_str()
            .expect("Failed to convert to string slice");
        let _table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir)
            .await
            .expect_err("Parquet file does not exist. Should error");
    }

    #[tokio::test]
    async fn test_partition_column_not_exist() {
        let _table = ConvertToDeltaBuilder::new()
            .with_location("../test/tests/data/delta-0.8.0-null-partition")
            .with_partition_schema(vec![schema_field("foo", PrimitiveType::String, true)])
            .await
            .expect_err(
            "Partition column provided by user does not exist in the parquet files. Should error",
        );
    }

    #[tokio::test]
    async fn test_missing_partition_schema() {
        let _table = ConvertToDeltaBuilder::new()
            .with_location("../test/tests/data/delta-0.8.0-numeric-partition")
            .await
            .expect_err("The schema of a partition column is not provided by user. Should error");
    }

    #[tokio::test]
    async fn test_delta_table_already() {
        let _table = ConvertToDeltaBuilder::new()
            .with_location("../test/tests/data/delta-0.2.0")
            .await
            .expect_err("The given location is already a delta table location. Should error");
    }

    #[test]
    fn test_partition_strategy_from_str() {
        assert!(matches!(
            "hive".parse::<PartitionStrategy>(),
            Ok(PartitionStrategy::Hive)
        ));
        assert!(matches!(
            "Directory".parse::<PartitionStrategy>(),
            Ok(PartitionStrategy::Directory)
        ));
        assert!("snowflake".parse::<PartitionStrategy>().is_err());
    }

    #[tokio::test]
    async fn test_convert_writes_convert_operation() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        write_parquet_files(
            temp_dir.path(),
            &["year=2020/part-0.parquet", "year=2021/part-1.parquet"],
        );

        let table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .with_partition_schema(vec![schema_field("year", PrimitiveType::Integer, true)])
            .await
            .expect("Failed to convert to Delta table");

        let commit_info = table
            .last_commit()
            .await
            .expect("The commit log should hold one entry");

        assert_eq!(commit_info.operation.as_deref(), Some("CONVERT"));

        let parameters = commit_info
            .operation_parameters
            .expect("The commit should record operation parameters");
        // Every operation parameter is stored as a string in the commit log
        assert_eq!(
            parameters,
            HashMap::from([
                ("numFiles".to_string(), "2".into()),
                ("partitionBy".to_string(), r#"["year"]"#.into()),
                ("collectStats".to_string(), "true".into()),
            ])
        );
    }

    #[tokio::test]
    async fn test_convert_without_stats() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        write_parquet_files(temp_dir.path(), &["part-0.parquet"]);

        let table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .without_stats()
            .await
            .expect("Failed to convert to Delta table");

        let commit_info = table
            .last_commit()
            .await
            .expect("The commit log should hold one entry");
        let parameters = commit_info
            .operation_parameters
            .expect("The commit should record operation parameters");
        assert_eq!(
            parameters,
            HashMap::from([
                ("numFiles".to_string(), "1".into()),
                ("partitionBy".to_string(), "[]".into()),
                ("collectStats".to_string(), "false".into()),
            ])
        );

        // The converted file carries no statistics
        let files: Vec<_> = table
            .state()
            .expect("The table should hold a snapshot")
            .snapshot()
            .file_views(&table.log_store(), None)
            .try_collect()
            .await
            .expect("Failed to read the file views");
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].num_records(), None);
    }

    #[tokio::test]
    async fn test_convert_to_delta_directory_partitioning() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        write_parquet_files(
            temp_dir.path(),
            &["2020/1/part-0.parquet", "2021/12/part-1.parquet"],
        );

        let table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .with_partition_schema(vec![
                schema_field("year", PrimitiveType::Integer, true),
                schema_field("month", PrimitiveType::Integer, true),
            ])
            .with_partition_strategy(PartitionStrategy::Directory)
            .await
            .expect("Failed to convert to Delta table");

        // The partition columns keep the order of the directories
        assert_eq!(
            table.state().unwrap().metadata().partition_columns(),
            &["year".to_string(), "month".to_string()]
        );
        assert_delta_table(
            table,
            "directory partitioning",
            0,
            vec![
                "2020/1/part-0.parquet".to_string(),
                "2021/12/part-1.parquet".to_string(),
            ],
            vec![
                schema_field("id", PrimitiveType::Integer, true),
                schema_field("month", PrimitiveType::Integer, true),
                schema_field("year", PrimitiveType::Integer, true),
            ],
            &[
                ("month".to_string(), Scalar::Integer(1)),
                ("month".to_string(), Scalar::Integer(12)),
                ("year".to_string(), Scalar::Integer(2020)),
                ("year".to_string(), Scalar::Integer(2021)),
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn test_convert_to_delta_directory_partitioning_depth_mismatch() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        write_parquet_files(
            temp_dir.path(),
            &["2020/1/part-0.parquet", "2021/part-1.parquet"],
        );

        let err = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .with_partition_schema(vec![
                schema_field("year", PrimitiveType::Integer, true),
                schema_field("month", PrimitiveType::Integer, true),
            ])
            .with_partition_strategy(PartitionStrategy::Directory)
            .await
            .expect_err(
                "A file with fewer partition directories than partition columns. Should error",
            );
        assert!(
            err.to_string()
                .contains("Expected 2 partition directories in the path of 2021/part-1.parquet"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_convert_to_delta_directory_partitioning_missing_schema() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        write_parquet_files(temp_dir.path(), &["2020/part-0.parquet"]);

        let _table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .with_partition_strategy(PartitionStrategy::Directory)
            .await
            .expect_err("The schema of a partition column is not provided by user. Should error");
    }

    #[tokio::test]
    async fn test_convert_to_delta_with_timestamp_conversion() {
        let temp_dir = tempdir().expect("Failed to create temp directory");
        let parquet_path = temp_dir.path().join("test_timestamps.parquet");

        // Create schema with mixed timestamp precisions
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new(
                "timestamp_milli",
                ArrowDataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
            ArrowField::new(
                "timestamp_nano",
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            ArrowField::new(
                "timestamp_micro",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        Some(1609459200000),
                        Some(1609545600000),
                        Some(1609632000000),
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(
                    arrow::array::TimestampNanosecondArray::from(vec![
                        Some(1609459200000000000),
                        Some(1609545600000000000),
                        Some(1609632000000000000),
                    ])
                    .with_timezone("UTC"),
                ),
                Arc::new(
                    arrow::array::TimestampMicrosecondArray::from(vec![
                        Some(1609459200000000),
                        Some(1609545600000000),
                        Some(1609632000000000),
                    ])
                    .with_timezone("UTC"),
                ),
            ],
        )
        .expect("Failed to create record batch");

        let file = File::create(&parquet_path).expect("Failed to create parquet file");
        let mut writer =
            ArrowWriter::try_new(file, schema, None).expect("Failed to create parquet writer");
        writer.write(&batch).expect("Failed to write batch");
        writer.close().expect("Failed to close writer");

        let table = ConvertToDeltaBuilder::new()
            .with_location(temp_dir.path().to_str().unwrap())
            .await
            .expect("Failed to convert to Delta table");
        let state = table.state().unwrap();

        assert_eq!(state.version(), 0);

        #[cfg(not(feature = "nanosecond-timestamps"))]
        fn maybe_nano(_dtype: &DataType) -> bool {
            false
        }

        #[cfg(feature = "nanosecond-timestamps")]
        fn maybe_nano(dtype: &DataType) -> bool {
            matches!(
                dtype,
                crate::kernel::DataType::Primitive(crate::kernel::PrimitiveType::TimestampNanos)
                    | crate::kernel::DataType::Primitive(
                        crate::kernel::PrimitiveType::TimestampNanosNtz
                    )
            )
        }

        let delta_schema = state.schema();
        let fields: Vec<_> = delta_schema.fields().collect();
        let timestamp_fields: Vec<_> = fields
            .iter()
            .filter(|f| {
                matches!(
                    f.data_type(),
                    crate::kernel::DataType::Primitive(crate::kernel::PrimitiveType::Timestamp)
                        | crate::kernel::DataType::Primitive(
                            crate::kernel::PrimitiveType::TimestampNtz
                        )
                ) || maybe_nano(f.data_type())
            })
            .collect();

        assert_eq!(
            timestamp_fields.len(),
            3,
            "Should have 3 timestamp fields (Timestamp + TimestampNtz)"
        );

        // Verify can get file metadata
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );
    }

    async fn convert_wide_parquet_and_read_stats(
        num_cols: usize,
        indexed_cols_cfg: Option<&str>,
    ) -> serde_json::Value {
        use arrow::array::{ArrayRef, Int64Array};

        let temp_dir = tempdir().expect("Failed to create temp directory");
        let parquet_path = temp_dir.path().join("wide.parquet");

        let col_names: Vec<String> = (0..num_cols).map(|i| format!("c{i:02}")).collect();
        let schema = Arc::new(ArrowSchema::new(
            col_names
                .iter()
                .map(|name| ArrowField::new(name, ArrowDataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = (0..num_cols)
            .map(|i| Arc::new(Int64Array::from(vec![Some(i as i64)])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();

        let file = File::create(&parquet_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut builder =
            ConvertToDeltaBuilder::new().with_location(temp_dir.path().to_str().unwrap());
        if let Some(val) = indexed_cols_cfg {
            builder = builder.with_configuration([(
                "delta.dataSkippingNumIndexedCols".to_string(),
                Some(val.to_string()),
            )]);
        }
        let table = builder.await.expect("Failed to convert to Delta table");

        let files: Vec<_> = table
            .state()
            .unwrap()
            .snapshot()
            .file_views(&table.log_store(), None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        serde_json::from_str(&files[0].stats().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn test_convert_to_delta_keeps_encoded_paths() {
        let paths = [
            "p=United States/part-0.parquet",
            "p=United%20States/part-1.parquet",
            "p=a%252Fb/part-2.parquet",
        ];
        let root = tempdir().expect("Failed to create a temp directory");
        write_parquet_files(root.path(), &paths);

        let table = ConvertToDeltaBuilder::new()
            .with_log_store(log_store(root.path().to_str().unwrap()))
            .with_partition_schema(vec![schema_field("p", PrimitiveType::String, true)])
            .await
            .expect("Failed to convert to Delta table");

        let files: Vec<_> = table
            .state()
            .unwrap()
            .snapshot()
            .file_views(&table.log_store(), None)
            .try_collect()
            .await
            .unwrap();
        let object_store = table.log_store().object_store();
        let mut found = Vec::new();
        for file in &files {
            let location = file.object_store_path();
            object_store
                .head(&location)
                .await
                .expect("The logged path should exist");
            let Some(Scalar::Struct(values)) = file.partition_values().map(Scalar::Struct) else {
                panic!("Missing partition values");
            };
            found.push((location.to_string(), values.values()[0].clone()));
        }
        found.sort_by(|(a, _), (b, _)| a.cmp(b));
        assert_eq!(
            found,
            [
                (paths[0].to_string(), Scalar::String("United States".into())),
                (paths[1].to_string(), Scalar::String("United States".into())),
                (paths[2].to_string(), Scalar::String("a%2Fb".into())),
            ]
        );
    }

    #[tokio::test]
    async fn test_convert_to_delta_num_indexed_cols_all_columns() {
        let stats = convert_wide_parquet_and_read_stats(40, Some("-1")).await;
        for stat_key in ["minValues", "maxValues", "nullCount"] {
            let len = stats[stat_key].as_object().unwrap().len();
            assert_eq!(
                len, 40,
                "expected 40 columns in {stat_key} for -1, got {len}"
            );
        }
    }

    #[tokio::test]
    async fn test_convert_to_delta_num_indexed_cols_explicit_default_and_malformed() {
        for (cfg, expected) in [
            (Some("40"), 40),
            (None, 32),
            (Some("-2"), 32),
            (Some("not-an-int"), 32),
        ] {
            let stats = convert_wide_parquet_and_read_stats(40, cfg).await;
            for stat_key in ["minValues", "maxValues", "nullCount"] {
                let len = stats[stat_key].as_object().unwrap().len();
                assert_eq!(
                    len, expected,
                    "cfg={cfg:?}: expected {expected} columns in {stat_key}, got {len}"
                );
            }
        }
    }
}
