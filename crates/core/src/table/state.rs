//! The module for delta table state.

use std::sync::Arc;

use arrow::array::new_null_array;
use arrow::compute::concat_batches;
use arrow::datatypes::Schema as ArrowSchema;
use arrow::record_batch::RecordBatch;
use arrow_select::coalesce::BatchCoalescer;
use delta_kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use delta_kernel::expressions::column_expr_ref;
use delta_kernel::scan::scan_row_schema;
use delta_kernel::schema::{SchemaRef as KernelSchemaRef, StructField};
use delta_kernel::table_features::TableFeature;
use delta_kernel::table_properties::TableProperties;
use delta_kernel::{EvaluationHandler, Expression};
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};

#[cfg(test)]
use crate::kernel::Action;
use crate::kernel::arrow::engine_ext::{ExpressionEvaluatorExt, SnapshotExt};
use crate::kernel::snapshot::FIELD_STATS_PARSED;
use crate::kernel::{
    ARROW_HANDLER, DataType, EagerSnapshot, Metadata, Protocol, Snapshot, TombstoneView, Version,
};
use crate::logstore::LogStore;
use crate::{DeltaResult, DeltaTableError};

/// State snapshot currently held by the Delta Table instance.
///
/// The state holds the protocol, the metadata, and the log segment of one table version. It
/// does not hold the active files: they are read from the log when a caller asks for them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaTableState {
    #[serde(with = "crate::kernel::snapshot::table_state_serde")]
    pub(crate) snapshot: Arc<Snapshot>,
}

impl DeltaTableState {
    /// Use an already-loaded [`Snapshot`] or [`EagerSnapshot`] as the state of a table.
    ///
    /// Active files that the snapshot holds in memory stay in memory.
    pub fn new(snapshot: impl Into<Arc<Snapshot>>) -> Self {
        Self {
            snapshot: snapshot.into(),
        }
    }

    /// Create a new DeltaTableState
    pub async fn try_new(log_store: &dyn LogStore, version: Option<Version>) -> DeltaResult<Self> {
        log_store.refresh().await?;
        let snapshot = Arc::new(Snapshot::try_new(log_store, version).await?);
        Ok(Self { snapshot })
    }

    /// Return table version
    pub fn version(&self) -> Version {
        self.snapshot.version()
    }

    /// The most recent protocol of the table.
    pub fn protocol(&self) -> &Protocol {
        self.snapshot.protocol()
    }

    /// The most recent metadata of the table.
    pub fn metadata(&self) -> &Metadata {
        self.snapshot.metadata()
    }

    /// The table schema
    pub fn schema(&self) -> KernelSchemaRef {
        self.snapshot.schema()
    }

    /// Well known table configuration
    pub fn table_config(&self) -> &TableProperties {
        self.snapshot.table_properties()
    }

    /// Get the timestamp when a version commit was created.
    /// This is the timestamp of the commit file.
    /// If the commit file is not present, None is returned.
    pub fn version_timestamp(&self, version: Version) -> Option<i64> {
        self.snapshot.version_timestamp(version)
    }

    /// Construct a delta table state object from a list of actions
    #[cfg(test)]
    pub async fn from_actions(actions: Vec<Action>) -> DeltaResult<Self> {
        use crate::kernel::transaction::CommitData;
        use crate::protocol::{DeltaOperation, SaveMode};
        use std::collections::HashMap;

        let metadata = actions
            .iter()
            .find_map(|a| match a {
                Action::Metadata(m) => Some(m.clone()),
                _ => None,
            })
            .ok_or(DeltaTableError::NotInitialized)?;
        let protocol = actions
            .iter()
            .find_map(|a| match a {
                Action::Protocol(p) => Some(p.clone()),
                _ => None,
            })
            .ok_or(DeltaTableError::NotInitialized)?;

        let commit_data = [CommitData::new(
            actions,
            DeltaOperation::Create {
                mode: SaveMode::Append,
                location: url::Url::parse("memory:///example")
                    .expect("Failed to parse a hard-coded URL, that's magical isn't it"),
                protocol: protocol.clone(),
                metadata: metadata.clone(),
            },
            HashMap::new(),
            Vec::new(),
        )];

        let snapshot = EagerSnapshot::new_test(&commit_data).await.unwrap();

        Ok(Self::new(snapshot))
    }

    /// Read the active files of this table version into memory.
    ///
    /// The returned [`EagerSnapshot`] gives synchronous access to the files, for example
    /// through [`EagerSnapshot::log_data`]. The state itself does not keep them.
    pub async fn eager_snapshot(&self, log_store: &dyn LogStore) -> DeltaResult<EagerSnapshot> {
        EagerSnapshot::try_new_with_snapshot(log_store, self.snapshot.clone()).await
    }

    /// Full list of tombstones (remove actions) representing files removed from table state).
    pub fn all_tombstones(
        &self,
        log_store: &dyn LogStore,
    ) -> BoxStream<'_, DeltaResult<TombstoneView>> {
        self.snapshot.active_tombstones(log_store)
    }

    /// Get the transaction version for the given application ID.
    ///
    /// Returns `None` if the application ID is not found.
    pub async fn transaction_version(
        &self,
        log_store: &dyn LogStore,
        app_id: impl ToString,
    ) -> DeltaResult<Option<i64>> {
        self.snapshot.transaction_version(log_store, app_id).await
    }

    /// The snapshot of the table version this state holds.
    pub fn snapshot(&self) -> &Arc<Snapshot> {
        &self.snapshot
    }

    /// Update the state of the table to the given version.
    pub async fn update(
        &mut self,
        log_store: &dyn LogStore,
        version: Option<Version>,
    ) -> Result<(), DeltaTableError> {
        log_store.refresh().await?;
        self.snapshot = self
            .snapshot
            .clone()
            .update_from_log_store(log_store, version)
            .await?;
        Ok(())
    }

    /// Get an [arrow::record_batch::RecordBatch] containing add action data.
    ///
    /// # Arguments
    ///
    /// * `flatten` - whether to flatten the schema. Partition values columns are
    ///   given the prefix `partition.`, statistics (null_count, min, and max) are
    ///   given the prefix `null_count.`, `min.`, and `max.`, and tags the
    ///   prefix `tags.`. Nested field names are concatenated with `.`.
    ///
    /// # Data schema
    ///
    /// Each row represents a file that is a part of the selected tables state.
    ///
    /// * `path` (String): relative or absolute to a file.
    /// * `size_bytes` (Int64): size of file in bytes.
    /// * `modification_time` (Millisecond Timestamp): time the file was created.
    /// * `null_count.{col_name}` (Int64): number of null values for column in
    ///   this file.
    /// * `num_records.{col_name}` (Int64): number of records for column in
    ///   this file.
    /// * `min.{col_name}` (matches column type): minimum value of column in file
    ///   (if available).
    /// * `max.{col_name}` (matches column type): maximum value of column in file
    ///   (if available).
    /// * `partition.{partition column name}` (matches column type): value of
    ///   partition the file corresponds to.
    /// * `deletion_vector.{field}`: the file's deletion vector descriptor, with
    ///   `cardinality` (Int64) being the number of deleted rows. Only present when
    ///   the table supports deletion vectors, and null for files without one.
    pub async fn add_actions_table(
        &self,
        log_store: &dyn LogStore,
        flatten: bool,
    ) -> Result<arrow::record_batch::RecordBatch, DeltaTableError> {
        self.eager_snapshot(log_store)
            .await?
            .add_actions_table(flatten)
    }

    /// Get add action data as a list of [arrow::record_batch::RecordBatch]
    /// without concatenating them into a single batch.
    pub async fn add_actions_batches(
        &self,
        log_store: &dyn LogStore,
        flatten: bool,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, DeltaTableError> {
        self.eager_snapshot(log_store)
            .await?
            .add_actions_batches(flatten)
    }
}

impl Snapshot {
    /// Get an [arrow::record_batch::RecordBatch] containing add action data.
    ///
    /// # Arguments
    ///
    /// * `flatten` - whether to flatten the schema. Partition values columns are
    ///   given the prefix `partition.`, statistics (null_count, min, and max) are
    ///   given the prefix `null_count.`, `min.`, and `max.`, and tags the
    ///   prefix `tags.`. Nested field names are concatenated with `.`.
    ///
    /// # Data schema
    ///
    /// Each row represents a file that is a part of the selected tables state.
    ///
    /// * `path` (String): relative or absolute to a file.
    /// * `size_bytes` (Int64): size of file in bytes.
    /// * `modification_time` (Millisecond Timestamp): time the file was created.
    /// * `null_count.{col_name}` (Int64): number of null values for column in
    ///   this file.
    /// * `num_records.{col_name}` (Int64): number of records for column in
    ///   this file.
    /// * `min.{col_name}` (matches column type): minimum value of column in file
    ///   (if available).
    /// * `max.{col_name}` (matches column type): maximum value of column in file
    ///   (if available).
    /// * `partition.{partition column name}` (matches column type): value of
    ///   partition the file corresponds to.
    /// * `deletion_vector.{field}`: the file's deletion vector descriptor, with
    ///   `cardinality` (Int64) being the number of deleted rows. Only present when
    ///   the table supports deletion vectors, and null for files without one.
    pub(crate) fn add_actions_table(
        &self,
        flatten: bool,
    ) -> Result<arrow::record_batch::RecordBatch, DeltaTableError> {
        let (expression, table_schema) = self.add_actions_expr_and_schema()?;
        let batches =
            self.add_actions_batches_with_schema(flatten, expression, table_schema.clone())?;
        if batches.is_empty() {
            // Return an empty batch with the correct schema
            return self.add_actions_batches_empty(flatten, &table_schema);
        }
        Ok(concat_batches(batches[0].schema_ref(), &batches)?)
    }

    /// Get add action data as a list of [arrow::record_batch::RecordBatch] without
    /// concatenating them into a single batch. This avoids the 2GB Arrow offset
    /// limit for tables with a very large number of files.
    ///
    /// See [Self::add_actions_table] for schema details.
    pub(crate) fn add_actions_batches(
        &self,
        flatten: bool,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, DeltaTableError> {
        let (expression, table_schema) = self.add_actions_expr_and_schema()?;
        self.add_actions_batches_with_schema(flatten, expression, table_schema)
    }

    /// Get add action metadata batches containing only path and partition columns.
    ///
    /// This is a fast-path for partition-only planning and file matching.
    #[cfg(feature = "datafusion")]
    pub(crate) fn add_actions_partition_batches(
        &self,
    ) -> Result<Vec<RecordBatch>, DeltaTableError> {
        let mut expressions = vec![column_expr_ref!("path")];
        let mut fields = vec![StructField::not_null("path", DataType::STRING)];

        if let Some(partition_schema) = self.inner.partitions_schema()? {
            fields.push(StructField::nullable(
                "partition",
                DataType::try_struct_type(partition_schema.fields().cloned())?,
            ));
            expressions.push(column_expr_ref!("partitionValues_parsed"));
        }

        let expression = Expression::Struct(expressions, None);
        let table_schema = DataType::try_struct_type(fields)?;
        self.add_actions_batches_with_schema(true, expression, table_schema)
    }

    /// Project active add batches to path and partition columns.
    #[cfg(feature = "datafusion")]
    pub(crate) fn active_add_partition_batches_from(
        &self,
        batches: &[RecordBatch],
    ) -> Result<Vec<RecordBatch>, DeltaTableError> {
        let mut expressions = vec![column_expr_ref!("path")];
        let mut fields = vec![StructField::not_null("path", DataType::STRING)];

        if let Some(partition_schema) = self.inner.partitions_schema()? {
            fields.push(StructField::nullable(
                "partition",
                DataType::try_struct_type(partition_schema.fields().cloned())?,
            ));
            expressions.push(column_expr_ref!("partitionValues_parsed"));
        }

        let expression = Expression::Struct(expressions, None);
        let table_schema = DataType::try_struct_type(fields)?;

        let evaluated_batches = batches.iter().map(|batch| {
            let input_schema = Arc::new(batch.schema().as_ref().try_into_kernel()?);
            let evaluator = ARROW_HANDLER.new_expression_evaluator(
                input_schema,
                expression.clone().into(),
                table_schema.clone(),
            )?;
            let batch = evaluator.evaluate_arrow(batch.clone())?;
            Ok(flatten_record_batch(&batch)?)
        });

        coalesce_batches(evaluated_batches)
    }

    fn add_actions_batches_with_schema(
        &self,
        flatten: bool,
        expression: Expression,
        table_schema: DataType,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, DeltaTableError> {
        let files = self
            .materialized_files()
            .map(|materialized_files| materialized_files.batches.as_ref())
            .ok_or_else(|| DeltaTableError::NotInitializedWithFiles("add_actions".into()))?;
        if files.is_empty() {
            return Ok(vec![]);
        }

        let input_arrow_schema = self.inner.scan_row_parsed_schema_arrow()?;
        let input_schema = Arc::new(input_arrow_schema.as_ref().try_into_kernel()?);
        let evaluator = ARROW_HANDLER.new_expression_evaluator(
            input_schema,
            expression.into(),
            table_schema,
        )?;

        let evaluated_batches = files.iter().map(|file| {
            let file = add_missing_stats_parsed(file, input_arrow_schema.as_ref())?;
            let batch = evaluator.evaluate_arrow(file)?;
            if flatten {
                Ok(flatten_record_batch(&batch)?)
            } else {
                Ok(batch)
            }
        });

        // Coalesce small batches into larger ones for efficiency while streaming
        // evaluator output instead of materializing all batches first.
        coalesce_batches(evaluated_batches)
    }

    /// Build the expression and output schema used by add_actions_table / add_actions_batches.
    fn add_actions_expr_and_schema(&self) -> Result<(Expression, DataType), DeltaTableError> {
        let mut expressions = vec![
            column_expr_ref!("path"),
            column_expr_ref!("size"),
            column_expr_ref!("modificationTime"),
        ];
        let mut fields = vec![
            StructField::not_null("path", DataType::STRING),
            StructField::not_null("size_bytes", DataType::LONG),
            StructField::not_null("modification_time", DataType::LONG),
        ];

        let stats_schema = self.inner.stats_schema()?;
        let num_records_field = stats_schema
            .field("numRecords")
            .ok_or_else(|| DeltaTableError::SchemaMismatch {
                msg: "numRecords field not found".to_string(),
            })?
            .with_name("num_records");

        expressions.push(column_expr_ref!("stats_parsed.numRecords"));
        fields.push(num_records_field);

        if let Some(null_count_field) = stats_schema.field("nullCount") {
            let null_count_field = null_count_field.with_name("null_count");
            expressions.push(column_expr_ref!("stats_parsed.nullCount"));
            fields.push(null_count_field);
        }

        if let Some(min_values_field) = stats_schema.field("minValues") {
            let min_values_field = min_values_field.with_name("min");
            expressions.push(column_expr_ref!("stats_parsed.minValues"));
            fields.push(min_values_field);
        }

        if let Some(max_values_field) = stats_schema.field("maxValues") {
            let max_values_field = max_values_field.with_name("max");
            expressions.push(column_expr_ref!("stats_parsed.maxValues"));
            fields.push(max_values_field);
        }

        if let Some(partition_schema) = self.inner.partitions_schema()? {
            fields.push(StructField::nullable(
                "partition",
                DataType::try_struct_type(partition_schema.fields().cloned())?,
            ));
            expressions.push(column_expr_ref!("partitionValues_parsed"));
        }

        if self
            .inner
            .table_configuration()
            .is_feature_supported(&TableFeature::DeletionVectors)
        {
            let deletion_vector_field = scan_row_schema()
                .field("deletionVector")
                .ok_or_else(|| DeltaTableError::SchemaMismatch {
                    msg: "deletionVector field not found in scan row schema".to_string(),
                })?
                .with_name("deletion_vector");
            expressions.push(column_expr_ref!("deletionVector"));
            fields.push(deletion_vector_field);
        }

        let expression = Expression::Struct(expressions, None);
        let table_schema = DataType::try_struct_type(fields)?;
        Ok((expression, table_schema))
    }

    /// Return an empty RecordBatch with the correct add-actions schema.
    fn add_actions_batches_empty(
        &self,
        flatten: bool,
        table_schema: &DataType,
    ) -> Result<arrow::record_batch::RecordBatch, DeltaTableError> {
        let DataType::Struct(struct_type) = table_schema else {
            return Err(DeltaTableError::Generic(
                "Expected Struct type for table schema".to_string(),
            ));
        };
        let arrow_schema: ArrowSchema = struct_type.as_ref().try_into_arrow()?;
        let empty_batch = RecordBatch::new_empty(Arc::new(arrow_schema));

        if flatten {
            Ok(flatten_record_batch(&empty_batch)?)
        } else {
            Ok(empty_batch)
        }
    }
}

impl EagerSnapshot {
    /// Materialize the table's active `Add` actions as a single Arrow [`RecordBatch`].
    ///
    /// When `flatten` is true, nested fields (e.g. partition values and statistics) are flattened
    /// into top-level columns for easier inspection.
    pub fn add_actions_table(
        &self,
        flatten: bool,
    ) -> Result<arrow::record_batch::RecordBatch, DeltaTableError> {
        self.snapshot().add_actions_table(flatten)
    }

    /// Like [`add_actions_table`](Self::add_actions_table) but yields the actions as a sequence of
    /// record batches instead of a single concatenated batch.
    pub fn add_actions_batches(
        &self,
        flatten: bool,
    ) -> Result<Vec<arrow::record_batch::RecordBatch>, DeltaTableError> {
        self.snapshot().add_actions_batches(flatten)
    }
}

/// Target number of rows per coalesced batch. Matches DataFusion's default batch size.
const COALESCE_TARGET_BATCH_SIZE: usize = 8192;

fn add_missing_stats_parsed(
    batch: &RecordBatch,
    input_schema: &ArrowSchema,
) -> DeltaResult<RecordBatch> {
    if batch.schema().field_with_name(FIELD_STATS_PARSED).is_ok() {
        return Ok(batch.clone());
    }

    let stats_field = input_schema.field_with_name(FIELD_STATS_PARSED)?.clone();
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(stats_field.clone()));

    let mut columns = batch.columns().to_vec();
    columns.push(new_null_array(stats_field.data_type(), batch.num_rows()));

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        columns,
    )?)
}

/// Flatten nested struct columns with `.` separators and propagate parent struct nullability
/// to flattened leaf fields.
///
/// `RecordBatch::normalize` relies on `StructArray::flatten`, which only marks child fields
/// nullable when the batch's runtime struct array has a null buffer. Propagating schema-level
/// nullability keeps flattened schemas identical across batches with and without nulls so
/// `BatchCoalescer` and `concat_batches` do not fail on mixed commits.
fn flatten_record_batch(batch: &RecordBatch) -> Result<RecordBatch, arrow::error::ArrowError> {
    let normalized = batch.normalize(".", None)?;
    let mut expected_nullable = Vec::with_capacity(normalized.num_columns());
    collect_flattened_nullability(batch.schema().fields(), false, &mut expected_nullable);
    debug_assert_eq!(expected_nullable.len(), normalized.num_columns());

    let needs_update = normalized
        .schema()
        .fields()
        .iter()
        .zip(&expected_nullable)
        .any(|(field, &nullable)| !field.is_nullable() && nullable);
    if !needs_update {
        return Ok(normalized);
    }

    let fields: Vec<_> = normalized
        .schema()
        .fields()
        .iter()
        .zip(expected_nullable)
        .map(|(field, nullable)| {
            if !field.is_nullable() && nullable {
                Arc::new(field.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    let schema = Arc::new(ArrowSchema::new_with_metadata(
        fields,
        normalized.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, normalized.columns().to_vec())
}

fn collect_flattened_nullability(
    fields: &arrow::datatypes::Fields,
    ancestor_nullable: bool,
    out: &mut Vec<bool>,
) {
    for field in fields {
        let nullable = ancestor_nullable || field.is_nullable();
        if let arrow::datatypes::DataType::Struct(children) = field.data_type() {
            collect_flattened_nullability(children, nullable, out);
        } else {
            out.push(nullable);
        }
    }
}

/// Coalesce many small [RecordBatch]es into fewer, larger ones.
///
/// tables with many small commits can produce thousands of
/// single-row batches from the kernel evaluator. This function merges them
/// into batches of approximately [`COALESCE_TARGET_BATCH_SIZE`] rows using
/// Arrow's [`BatchCoalescer`], which is more memory-efficient than
/// [`concat_batches`].
fn coalesce_batches<I>(input: I) -> Result<Vec<RecordBatch>, DeltaTableError>
where
    I: IntoIterator<Item = Result<RecordBatch, DeltaTableError>>,
{
    let mut coalescer = None;
    let mut output = Vec::new();

    for batch in input {
        let batch = batch?;
        let current = coalescer
            .get_or_insert_with(|| BatchCoalescer::new(batch.schema(), COALESCE_TARGET_BATCH_SIZE));
        current.push_batch(batch)?;
        while let Some(done) = current.next_completed_batch() {
            output.push(done);
        }
    }

    let Some(mut coalescer) = coalescer else {
        return Ok(vec![]);
    };

    coalescer.finish_buffered_batch()?;
    while let Some(done) = coalescer.next_completed_batch() {
        output.push(done);
    }

    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "datafusion")]
    use crate::protocol::SaveMode;
    #[cfg(feature = "datafusion")]
    use crate::test_utils::multibatch_add_actions_for_partition;
    use crate::writer::test_utils::get_delta_schema;
    #[cfg(feature = "datafusion")]
    use crate::writer::test_utils::get_record_batch;
    use crate::{DeltaResult, DeltaTable};
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, Int32Array};
    use std::collections::HashMap;

    /// <https://github.com/delta-io/delta-rs/issues/3918>
    #[tokio::test]
    async fn test_add_actions_empty() -> DeltaResult<()> {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_column(
                "id",
                DataType::Primitive(delta_kernel::schema::PrimitiveType::Long),
                true,
                None,
            )
            .await?;
        let _actions = table.eager_snapshot().await?.add_actions_table(false)?;
        Ok(())
    }

    #[tokio::test]
    async fn test_add_actions_batches_empty() -> DeltaResult<()> {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await?;

        let snapshot = table.eager_snapshot().await?;
        assert!(snapshot.add_actions_batches(false)?.is_empty());
        assert!(snapshot.add_actions_batches(true)?.is_empty());
        Ok(())
    }

    async fn open_fixture_state(name: &str) -> DeltaResult<EagerSnapshot> {
        let path = std::fs::canonicalize(format!("../test/tests/data/{name}"))?;
        let url = url::Url::from_directory_path(path).expect("fixture path is absolute");
        let table = crate::open_table(url).await?;
        table.eager_snapshot().await
    }

    #[tokio::test]
    async fn test_add_actions_deletion_vector_cardinality_matches_log() -> DeltaResult<()> {
        for name in ["table-with-dv-small", "table_with_deletion_logs"] {
            let state = open_fixture_state(name).await?;
            let expected: HashMap<String, Option<i64>> = state
                .log_data()
                .iter()
                .map(|file| {
                    let cardinality = file.deletion_vector_descriptor().map(|dv| dv.cardinality);
                    (file.path().to_string(), cardinality)
                })
                .collect();
            assert!(expected.values().any(Option::is_some), "{name} has no DVs");

            let actions = state.add_actions_table(true)?;
            let paths = actions.column_by_name("path").unwrap().as_string::<i32>();
            let cardinality = actions
                .column_by_name("deletion_vector.cardinality")
                .unwrap()
                .as_primitive::<Int64Type>();
            let actual: HashMap<String, Option<i64>> = paths
                .iter()
                .zip(cardinality.iter())
                .map(|(path, cardinality)| (path.unwrap().to_string(), cardinality))
                .collect();
            assert_eq!(actual, expected, "{name}");

            let nested = state.add_actions_table(false)?;
            assert!(nested.column_by_name("deletion_vector").is_some(), "{name}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_add_actions_without_deletion_vector_feature_has_no_dv_column() -> DeltaResult<()>
    {
        let state = open_fixture_state("table-without-dv-small").await?;
        for flatten in [true, false] {
            let actions = state.add_actions_table(flatten)?;
            assert!(
                actions
                    .schema()
                    .fields()
                    .iter()
                    .all(|field| !field.name().starts_with("deletion_vector"))
            );
        }
        Ok(())
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_add_actions_batches_non_empty_flatten_has_partition_columns() -> DeltaResult<()> {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_partition_columns(["modified"])
            .await?;
        let table = table
            .write(vec![get_record_batch(None, false)])
            .with_save_mode(SaveMode::Append)
            .await?;

        let snapshot = table.eager_snapshot().await?;
        let flattened_batches = snapshot.add_actions_batches(true)?;
        assert!(!flattened_batches.is_empty());
        assert!(
            flattened_batches[0]
                .schema()
                .field_with_name("partition.modified")
                .is_ok()
        );

        let concatenated = concat_batches(flattened_batches[0].schema_ref(), &flattened_batches)?;
        let single = snapshot.add_actions_table(true)?;
        assert_eq!(concatenated, single);
        Ok(())
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_delta_table_state_serde_roundtrip_preserves_add_actions() -> DeltaResult<()> {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await?;
        let table = table
            .write(vec![get_record_batch(None, false)])
            .with_save_mode(SaveMode::Append)
            .await?;

        let state = table.snapshot()?;
        let log_store = table.log_store();
        let before = state.add_actions_table(log_store.as_ref(), true).await?;

        let bytes = serde_json::to_vec(state)?;
        let actual: DeltaTableState = serde_json::from_slice(&bytes)?;
        let after = actual.add_actions_table(log_store.as_ref(), true).await?;

        assert_eq!(actual.version(), state.version());
        assert_eq!(after, before);
        Ok(())
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_add_actions_batches_non_empty_non_flatten_has_partition_struct() -> DeltaResult<()>
    {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_partition_columns(["modified"])
            .await?;
        let table = table
            .write(vec![get_record_batch(None, false)])
            .with_save_mode(SaveMode::Append)
            .await?;

        let snapshot = table.eager_snapshot().await?;

        // Non-flattened batches should have a nested "partition" struct column
        let batches = snapshot.add_actions_batches(false)?;
        assert!(!batches.is_empty());
        let schema = batches[0].schema();
        assert!(
            schema.field_with_name("partition").is_ok(),
            "non-flattened schema should contain a nested 'partition' field"
        );
        assert!(
            schema.field_with_name("partition.modified").is_err(),
            "non-flattened schema should NOT contain flattened 'partition.modified'"
        );

        // Concatenated batches should equal the single-batch add_actions_table output
        let concatenated = concat_batches(batches[0].schema_ref(), &batches)?;
        let single = snapshot.add_actions_table(false)?;
        assert_eq!(concatenated, single);
        Ok(())
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_add_actions_batches_flatten_multibatch_stress() -> DeltaResult<()> {
        let action_count = 9000;
        let actions = multibatch_add_actions_for_partition(
            action_count,
            "modified",
            "2021-02-02",
            "2021-02-03",
        );

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_partition_columns(["modified"])
            .with_actions(actions)
            .await?;

        let snapshot = table.eager_snapshot().await?;
        let batches = snapshot.add_actions_batches(true)?;
        assert!(batches.len() > 1, "expected multi-batch add-actions output");

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(total_rows, action_count);

        let concatenated = concat_batches(batches[0].schema_ref(), &batches)?;
        let single = snapshot.add_actions_table(true)?;
        assert_eq!(concatenated.num_rows(), action_count);
        assert_eq!(concatenated, single);
        Ok(())
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_add_actions_partition_batches_only_path_and_partitions() -> DeltaResult<()> {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_partition_columns(["modified"])
            .await?;
        let table = table
            .write(vec![get_record_batch(None, false)])
            .with_save_mode(SaveMode::Append)
            .await?;

        let snapshot = Snapshot::try_new(table.log_store().as_ref(), None).await?;
        let snapshot = Arc::new(snapshot)
            .ensure_materialized_files(table.log_store().as_ref())
            .await?;
        let batches = snapshot.add_actions_partition_batches()?;
        assert!(!batches.is_empty());

        let schema = batches[0].schema();
        assert!(schema.field_with_name("path").is_ok());
        assert!(schema.field_with_name("partition.modified").is_ok());
        assert!(schema.field_with_name("size_bytes").is_err());
        assert!(schema.field_with_name("modification_time").is_err());
        assert!(schema.field_with_name("num_records").is_err());
        Ok(())
    }

    #[test]
    fn test_coalesce_batches_merges_small_batches() -> DeltaResult<()> {
        let schema = Arc::new(ArrowSchema::new(vec![arrow::datatypes::Field::new(
            "value",
            arrow::datatypes::DataType::Int32,
            false,
        )]));

        let input_batches = vec![
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])?,
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![2]))])?,
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![3]))])?,
        ];

        let output_batches = coalesce_batches(
            input_batches
                .into_iter()
                .map(Ok::<RecordBatch, DeltaTableError>),
        )?;
        assert_eq!(output_batches.len(), 1);
        assert_eq!(output_batches[0].num_rows(), 3);

        let value_array = output_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("expected Int32Array column");
        assert_eq!(
            value_array.iter().collect::<Vec<_>>(),
            vec![Some(1), Some(2), Some(3)]
        );

        Ok(())
    }

    /// <https://github.com/delta-io/delta-rs/issues/5209>
    #[tokio::test]
    async fn test_add_actions_flatten_mixed_dv_commits() -> DeltaResult<()> {
        use crate::kernel::{DeletionVectorDescriptor, StorageType};
        use crate::logstore::commit_uri_from_version;
        use crate::table::config::TableProperty;
        use crate::test_utils::make_test_add;
        use object_store::ObjectStoreExt;

        let mut plain_add = make_test_add("part-plain.parquet", &[], 1_700_000_000_000);
        plain_add.stats = Some(r#"{"numRecords":2}"#.to_string());

        let mut table = DeltaTable::new_in_memory()
            .create()
            .with_column(
                "id",
                DataType::Primitive(delta_kernel::schema::PrimitiveType::Long),
                true,
                None,
            )
            .with_configuration_property(TableProperty::EnableDeletionVectors, Some("true"))
            .with_actions(vec![Action::Add(plain_add)])
            .await?;

        let mut dv_add = make_test_add("part-dv.parquet", &[], 1_700_000_000_001);
        dv_add.stats = Some(r#"{"numRecords":2}"#.to_string());
        dv_add.deletion_vector = Some(DeletionVectorDescriptor {
            storage_type: StorageType::Inline,
            path_or_inline_dv: "AAAA".to_string(),
            offset: None,
            size_in_bytes: 0,
            cardinality: 1,
        });

        let commit_bytes = format!("{}\n", serde_json::to_string(&Action::Add(dv_add))?);
        table
            .log_store()
            .object_store()
            .put(&commit_uri_from_version(Some(1)), commit_bytes.into())
            .await?;

        table.load().await?;
        let state = table.eager_snapshot().await?;

        // Nested representation already succeeds; flattened representation must match it
        // even when the newest commit contains only DV-bearing files.
        let nested = state.add_actions_table(false)?;
        assert_eq!(nested.num_rows(), 2);

        let flattened = state.add_actions_table(true)?;
        assert_eq!(flattened.num_rows(), 2);
        for field_name in [
            "deletion_vector.storageType",
            "deletion_vector.pathOrInlineDv",
            "deletion_vector.offset",
            "deletion_vector.sizeInBytes",
            "deletion_vector.cardinality",
        ] {
            assert!(
                flattened
                    .schema()
                    .field_with_name(field_name)?
                    .is_nullable(),
                "expected flattened {field_name} to be nullable"
            );
        }

        let batches = state.add_actions_batches(true)?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0], flattened);

        let paths = flattened.column_by_name("path").unwrap().as_string::<i32>();
        let cardinality = flattened
            .column_by_name("deletion_vector.cardinality")
            .unwrap()
            .as_primitive::<Int64Type>();
        let actual: HashMap<String, Option<i64>> = paths
            .iter()
            .zip(cardinality.iter())
            .map(|(path, card)| (path.unwrap().to_string(), card))
            .collect();
        assert_eq!(
            actual,
            HashMap::from([
                ("part-plain.parquet".to_string(), None),
                ("part-dv.parquet".to_string(), Some(1)),
            ])
        );

        Ok(())
    }
}
