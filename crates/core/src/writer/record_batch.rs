//! Main writer API to write record batches to Delta Table
//!
//! Writes Arrow record batches to a Delta Table, handling partitioning and file statistics.
//! Each Parquet file is buffered in-memory and only written once `flush()` is called on
//! the writer. Once written, add actions are returned by the writer. It's the users responsibility
//! to create the transaction using those actions.

use std::{collections::HashMap, num::NonZeroU64, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use delta_kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use delta_kernel::expressions::Scalar;
use delta_kernel::table_properties::DataSkippingNumIndexedCols;
use indexmap::IndexMap;
use object_store::ObjectStore;
use parquet::file::properties::WriterProperties;
use tracing::log::*;

use super::window::{SinkFactory, WriteWindow};
use super::{
    DeltaWriter, DeltaWriterError, WriteMode, ensure_legacy_writer_supports_properties,
    ensure_legacy_writer_supports_table,
};
use crate::DeltaTable;
use crate::datafile::writer::ArrowWriterOptions;
use crate::datafile::{DeltaWriterProperties, WriterStatsConfig};
use crate::errors::DeltaTableError;
use crate::kernel::Version;
use crate::kernel::schema::cast::{cast_record_batch, normalize_for_delta};
use crate::kernel::schema::merge_arrow_schema;
use crate::kernel::transaction::CommitProperties;
use crate::kernel::{Action, Add, ProtocolExt};
use crate::parquet_utils::default_writer_properties;
use crate::table::builder::DeltaTableBuilder;
use crate::table::config::DEFAULT_NUM_INDEX_COLS;
use crate::writer::utils::{arrow_schema_without_partitions, record_batch_without_partitions};

/// Writes messages to a delta lake table.
///
/// Batches are streamed to storage as they are written, and a flush window
/// commits all-or-nothing: if any write returns an error — including a
/// transient IO error from the object store — every batch buffered since the
/// last flush is discarded along with the failing one, and the caller must
/// re-write all of them. (Validation errors caught before the batch reaches
/// storage fail only that call and leave the window untouched.)
pub struct RecordBatchWriter {
    /// All mutable per-flush-window state (open sink, sealed rotations, current
    /// and committed schema, batch count). See [`WriteWindow`] for the invariant
    /// it enforces.
    window: WriteWindow,
    commit_properties: Option<CommitProperties>,
}

impl std::fmt::Debug for RecordBatchWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordBatchWriter")
    }
}

impl RecordBatchWriter {
    /// Create a new [`RecordBatchWriter`] for `table_uri` using the caller's Arrow `schema`,
    /// without reading the table.
    ///
    /// Table properties such as `delta.dataSkippingNumIndexedCols` and
    /// `delta.dataSkippingStatsColumns` are not loaded, so data-skipping stats default to the
    /// first 32 columns. Pass explicit settings with [`Self::with_delta_writer_properties`], or
    /// use [`Self::try_new_checked`] / [`Self::for_table`] to read them from the table (which
    /// loads it).
    pub fn try_new(
        table_uri: impl AsRef<str>,
        schema: ArrowSchemaRef,
        partition_columns: Option<Vec<String>>,
        storage_options: Option<HashMap<String, String>>,
    ) -> Result<Self, DeltaTableError> {
        let table_url = url::Url::parse(table_uri.as_ref())
            .map_err(|e| DeltaTableError::InvalidTableLocation(e.to_string()))?;
        let delta_table = DeltaTableBuilder::from_url(table_url)?
            .with_storage_options(storage_options.unwrap_or_default())
            .build()?;
        // Initialize writer properties for the underlying arrow writer
        let writer_properties = default_writer_properties(parquet::basic::Compression::SNAPPY);

        // `build()` does not load the table, so `state()` is always `Err` here and
        // configuration is empty (defaults apply).
        let configuration = delta_table.state().map_or_else(
            |_| HashMap::new(),
            |snapshot| snapshot.metadata().configuration().clone(),
        );

        Ok(Self::new_with_table(
            delta_table,
            schema,
            partition_columns,
            configuration,
            writer_properties,
        ))
    }

    /// Create a new [`RecordBatchWriter`] for an existing table after validating table metadata.
    pub async fn try_new_checked(
        table_uri: impl AsRef<str>,
        schema: ArrowSchemaRef,
        partition_columns: Option<Vec<String>>,
        storage_options: Option<HashMap<String, String>>,
    ) -> Result<Self, DeltaTableError> {
        let table_url = url::Url::parse(table_uri.as_ref())
            .map_err(|e| DeltaTableError::InvalidTableLocation(e.to_string()))?;
        let delta_table = DeltaTableBuilder::from_url(table_url)?
            .with_storage_options(storage_options.unwrap_or_default())
            .load()
            .await?;
        ensure_legacy_writer_supports_table(&delta_table, "RecordBatchWriter")?;

        // Initialize writer properties for the underlying arrow writer
        let writer_properties = default_writer_properties(parquet::basic::Compression::SNAPPY);
        let configuration = delta_table.state()?.metadata().configuration().clone();

        Ok(Self::new_with_table(
            delta_table,
            schema,
            partition_columns,
            configuration,
            writer_properties,
        ))
    }

    /// Add the [CommitProperties] to the [RecordBatchWriter] to be used when the writer flushes
    /// the write into storage.
    ///
    /// This can be useful for situations where slight modifications to the commit behavior are
    /// required.
    pub fn with_commit_properties(mut self, properties: CommitProperties) -> Self {
        self.commit_properties = Some(properties);
        self
    }

    /// Creates a [`RecordBatchWriter`] to write data to provided Delta Table
    pub fn for_table(table: &DeltaTable) -> Result<Self, DeltaTableError> {
        ensure_legacy_writer_supports_table(table, "RecordBatchWriter")?;

        // Initialize an arrow schema ref from the delta table schema
        let metadata = table.state()?.metadata();
        let arrow_schema: ArrowSchema = (&metadata.parse_schema()?).try_into_arrow()?;
        let arrow_schema_ref = Arc::new(arrow_schema);
        let partition_columns = metadata.partition_columns().into();

        // Initialize writer properties for the underlying arrow writer
        let writer_properties = default_writer_properties(parquet::basic::Compression::SNAPPY);
        let configuration = table.state()?.metadata().configuration().clone();

        Ok(Self::from_parts(
            table.object_store(),
            arrow_schema_ref,
            partition_columns,
            &configuration,
            writer_properties,
        ))
    }

    /// Creates a [`RecordBatchWriter`] to write data to a [`BlindDeltaTable`].
    ///
    /// This is optimized for append-only writes where file statistics are not needed
    /// during table loading. Like [`Self::for_table`] and [`Self::try_new_checked`], it
    /// rejects tables with column mapping enabled.
    ///
    /// A [`WriteMode::MergeSchema`] write that adds a column, or changes a column's Delta type or
    /// nullability, returns an error, because `BlindDeltaTable::commit` cannot change the table
    /// schema.
    ///
    /// [`BlindDeltaTable`]: crate::table::BlindDeltaTable
    pub fn for_blind_appends(
        table: &crate::table::BlindDeltaTable,
    ) -> Result<Self, DeltaTableError> {
        ensure_legacy_writer_supports_properties(table.table_properties(), "RecordBatchWriter")?;

        let metadata = table.metadata();
        let arrow_schema: ArrowSchema = (&metadata.parse_schema()?).try_into_arrow()?;
        let arrow_schema_ref = Arc::new(arrow_schema);
        let partition_columns = metadata.partition_columns().to_vec();

        let writer_properties = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();
        let configuration = metadata.configuration().clone();

        let mut writer = Self::from_parts(
            table.object_store(),
            arrow_schema_ref,
            partition_columns,
            &configuration,
            writer_properties,
        );
        writer.window.fix_table_schema();
        Ok(writer)
    }

    fn new_with_table(
        delta_table: DeltaTable,
        schema: ArrowSchemaRef,
        partition_columns: Option<Vec<String>>,
        configuration: HashMap<String, String>,
        writer_properties: WriterProperties,
    ) -> Self {
        Self::from_parts(
            delta_table.object_store(),
            normalize_for_delta(&schema),
            partition_columns.unwrap_or_default(),
            &configuration,
            writer_properties,
        )
    }

    /// Build a writer from already-resolved parts, parsing the data-skipping
    /// stats configuration once. All constructors funnel through this so the
    /// config parsing and field defaults live in a single place.
    fn from_parts(
        storage: Arc<dyn ObjectStore>,
        arrow_schema_ref: ArrowSchemaRef,
        partition_columns: Vec<String>,
        configuration: &HashMap<String, String>,
        writer_properties: WriterProperties,
    ) -> Self {
        let num_indexed_cols = configuration
            .get("delta.dataSkippingNumIndexedCols")
            .and_then(|v| DataSkippingNumIndexedCols::try_from(v.as_str()).ok())
            .unwrap_or(DataSkippingNumIndexedCols::NumColumns(
                DEFAULT_NUM_INDEX_COLS,
            ));
        let stats_columns = configuration
            .get("delta.dataSkippingStatsColumns")
            .map(|v| v.split(',').map(|s| s.to_string()).collect());

        let factory = SinkFactory {
            storage,
            partition_columns,
            props: DeltaWriterProperties::default()
                .with_parquet_properties(writer_properties)
                .with_stats_config(WriterStatsConfig::new(num_indexed_cols, stats_columns)),
        };
        Self {
            window: WriteWindow::new(factory, arrow_schema_ref),
            commit_properties: None,
        }
    }

    /// Approximate encoded (parquet) size written since the last flush,
    /// including files already finalized by a size roll or `MergeSchema`
    /// rotation. Monotonic within a flush window, so usable as a threshold for
    /// calling [`flush`](Self::flush).
    pub fn buffer_len(&self) -> usize {
        self.window.buffered_size()
    }

    /// Returns the number of record batches streamed since the last flush.
    pub fn buffered_record_batch_count(&self) -> usize {
        self.window.count()
    }

    /// Resets internal state, discarding any data written since the last flush.
    ///
    /// The sink streams to storage as it writes: open files' in-progress
    /// multipart uploads are aborted in the background, while files already
    /// finalized by a size roll or `MergeSchema` rotation are left unreferenced
    /// for a later vacuum. Call [`flush`](Self::flush) instead to commit
    /// buffered data.
    pub fn reset(&mut self) {
        self.window.abort();
    }

    /// Sets a target file size; once an in-progress file reaches it the writer
    /// finalizes it and rolls a new one. Without this — or with `0`, meaning no
    /// limit — the writer emits a single file per partition per flush.
    pub fn with_target_file_size(mut self, target_file_size: u64) -> Self {
        self.window
            .set_target_file_size(NonZeroU64::new(target_file_size));
        self
    }

    /// Returns the writer's current arrow schema.
    pub fn arrow_schema(&self) -> ArrowSchemaRef {
        self.window.schema().clone()
    }

    /// Sets the writer properties for the underlying arrow writer.
    pub fn with_writer_properties(mut self, writer_properties: WriterProperties) -> Self {
        self.window.set_writer_properties(writer_properties);
        self
    }

    /// Sets the arrow writer options for the underlying arrow writer.
    pub fn with_arrow_options(mut self, arrow_options: ArrowWriterOptions) -> Self {
        self.window.set_arrow_options(arrow_options);
        self
    }

    /// How the data files are encoded.
    ///
    /// Fields set on `writer_properties` replace what the writer holds so far (including
    /// data-skipping stats read from the table by [`Self::try_new_checked`], [`Self::for_table`],
    /// or [`Self::for_blind_appends`]); unset fields keep their existing values, so this composes
    /// with [`Self::with_target_file_size`], [`Self::with_writer_properties`], and
    /// [`Self::with_arrow_options`] in any order. Applies to files opened after this call (call
    /// before writing).
    ///
    /// Column names in [`WriterStatsConfig::stats_columns`] are matched against physical Parquet
    /// column paths. [`Self::try_new`] does not load the table or validate column mapping.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use std::sync::Arc;
    /// use arrow_schema::{DataType, Field, Schema};
    /// use deltalake_core::datafile::{DeltaWriterProperties, WriterStatsConfig};
    /// use deltalake_core::writer::RecordBatchWriter;
    ///
    /// let schema = Arc::new(Schema::new(vec![
    ///     Field::new("id", DataType::Int64, true),
    ///     Field::new("value", DataType::Int64, true),
    /// ]));
    /// let stats = WriterStatsConfig {
    ///     stats_columns: Some(vec!["id".to_string()]),
    ///     ..WriterStatsConfig::all_columns()
    /// };
    /// let props = DeltaWriterProperties::default().with_stats_config(stats);
    /// let _writer = RecordBatchWriter::try_new("memory://table", schema, None, None)
    ///     .unwrap()
    ///     .with_delta_writer_properties(props);
    /// ```
    pub fn with_delta_writer_properties(
        mut self,
        writer_properties: DeltaWriterProperties,
    ) -> Self {
        self.window.merge_delta_writer_properties(writer_properties);
        self
    }

    /// Write a record batch that belongs entirely to the partition identified by
    /// `partition_values`, streaming it into the partition's open file.
    ///
    /// The batch may be provided with or without its partition columns (they are
    /// stripped before encoding) but must otherwise conform to the writer's
    /// schema. Returns the writer's current arrow schema.
    ///
    /// With [`WriteMode::MergeSchema`] new columns widen the writer's schema
    /// (sealing the files written so far) and the merged schema is returned; a
    /// widening write on a partitioned table, or with a writer from
    /// [`for_blind_appends`](Self::for_blind_appends), is rejected as unsupported.
    /// A later [`flush_and_commit`](super::DeltaWriter::flush_and_commit) commits
    /// the evolved metadata along with the data; on the [`flush`](super::DeltaWriter::flush)
    /// + manual-commit path, committing the evolved metadata is the caller's
    ///   responsibility.
    ///
    /// Validation errors fail only this call and leave the flush window untouched.
    pub async fn write_partition(
        &mut self,
        record_batch: RecordBatch,
        partition_values: &IndexMap<String, Scalar>,
        mode: WriteMode,
    ) -> Result<ArrowSchemaRef, DeltaTableError> {
        // Phase 1 — validate against the partition-stripped file schema (what the
        // sink encodes under), so bad caller data errors before any window state
        // changes. Merging against the stripped schema also keeps a batch that
        // legitimately omits partition columns from having them null-filled.
        let partition_columns = self.window.partition_columns().to_vec();
        let file_schema = arrow_schema_without_partitions(self.window.schema(), &partition_columns);
        let batch = record_batch_without_partitions(&record_batch, &partition_columns)?;
        let (batch, widen_to) = if batch.schema() != file_schema {
            match mode {
                WriteMode::MergeSchema => merge_and_conform(&batch, &file_schema)?,
                WriteMode::Default => {
                    (conform_to_schema(&batch, &file_schema, false, false)?, None)
                }
            }
        } else {
            (batch, None)
        };
        self.window
            .write_partition(batch, partition_values, widen_to)
            .await?;
        Ok(self.window.schema().clone())
    }
}

#[async_trait::async_trait]
impl DeltaWriter<RecordBatch> for RecordBatchWriter {
    /// Write a chunk of values into the internal write buffers with the default write mode
    async fn write(&mut self, values: RecordBatch) -> Result<(), DeltaTableError> {
        self.write_with_mode(values, WriteMode::Default).await
    }
    /// Stream a record batch (partition columns included) into the dataset
    /// writer, resolving schema evolution. Partitioning and parquet encoding
    /// happen incrementally; files are finalized at flush (or when a target file
    /// size is reached, or when a `MergeSchema` write widens the schema).
    ///
    /// Validation errors — schema mismatch, or nulls in a non-nullable column
    /// (reported with row indices) — fail only this call and leave the flush
    /// window untouched.
    async fn write_with_mode(
        &mut self,
        values: RecordBatch,
        mode: WriteMode,
    ) -> Result<(), DeltaTableError> {
        if mode == WriteMode::MergeSchema && !self.window.partition_columns().is_empty() {
            return Err(DeltaTableError::Generic(
                "Merging Schemas with partition columns present is currently unsupported"
                    .to_owned(),
            ));
        }
        // Phase 1 — validate and conform against the window's current schema. Errors
        // here are bad caller data and mutate no window state, so already-buffered
        // data is preserved (a `MergeSchema` type change is rejected here, before any
        // sink is sealed or schema widened).
        let schema = self.window.schema().clone();
        let values = if values.schema() != schema {
            let normalized = normalize_for_delta(&values.schema());
            if normalized != values.schema() {
                cast_record_batch(&values, normalized, true, false)?
            } else {
                values
            }
        } else {
            values
        };

        let (batch, widen_to) = if values.schema() != schema {
            match mode {
                WriteMode::MergeSchema => {
                    debug!("The writer and record batch schemas do not match, merging");
                    merge_and_conform(&values, &schema)?
                }
                WriteMode::Default => {
                    // Project reordered batches onto the window schema by name. Extra
                    // columns are dropped only on partitioned tables (the historical
                    // divide-by-partition behavior); unpartitioned writes reject them,
                    // preserving the error that signals "use MergeSchema".
                    let allow_extras = !self.window.partition_columns().is_empty();
                    (
                        conform_to_schema(&values, &schema, false, allow_extras)?,
                        None,
                    )
                }
            }
        } else {
            (values, None)
        };

        // Phase 2 — the window applies the effectful, all-or-nothing write (seal +
        // widen on a rotation, stream the batch, abort on any IO error).
        self.window.write(&batch, widen_to).await
    }

    /// Finalize all files written since the last flush and return their [`Add`]
    /// actions, resetting internal state to handle another flush window.
    async fn flush(&mut self) -> Result<Vec<Add>, DeltaTableError> {
        self.window.drain().await
    }

    /// Flush buffered files and commit them to the Delta log, creating a new version.
    async fn flush_and_commit(
        &mut self,
        table: &mut DeltaTable,
    ) -> Result<Version, DeltaTableError> {
        use crate::kernel::StructType;
        // Schema changes only via `MergeSchema` widening, so a difference from the
        // committed baseline is the signal to evolve the metadata. The window rejects
        // widening on partitioned tables at write time; this check (kept before
        // `stage()` uploads anything) is a defensive backstop.
        let evolve_schema = self.window.schema_evolved();
        if evolve_schema && !self.window.partition_columns().is_empty() {
            return Err(DeltaTableError::Generic(
                "Merging Schemas with partition columns present is currently unsupported"
                    .to_owned(),
            ));
        }
        let evolved_actions = if evolve_schema {
            let schema: StructType = self.window.schema().clone().try_into_kernel()?;
            // Evolve the schema on the passed table's *current* metadata (preserving
            // its config and table id), not a fresh one.
            // TODO: there is no guarantee the passed `table` is the one the writer was
            // created against.
            let snapshot = table.state()?;
            let current_meta = snapshot.metadata().clone();
            let current_protocol = snapshot.protocol();
            let new_protocol = current_protocol
                .clone()
                .apply_column_metadata_to_protocol(&schema)?
                .move_table_properties_into_features(current_meta.configuration());
            let metadata = current_meta.with_schema(Arc::new(schema))?;
            let mut actions = vec![Action::Metadata(metadata)];
            if current_protocol != &new_protocol {
                actions.push(Action::Protocol(new_protocol));
            }
            actions
        } else {
            Vec::new()
        };

        // Stage (seal) without clearing: if the commit fails (e.g. a concurrent-writer
        // conflict) the data stays staged so the caller can retry without re-uploading,
        // and the schema baseline only advances once the commit lands.
        let mut adds: Vec<Action> = self
            .window
            .stage()
            .await?
            .iter()
            .cloned()
            .map(Action::Add)
            .collect();
        adds.extend(evolved_actions);
        let version = super::flush_and_commit(adds, table, self.commit_properties.clone()).await?;
        // Commit landed: advance the baseline and empty the window. (A failed commit
        // returns early above, leaving the window staged for retry.)
        self.window.committed();
        Ok(version)
    }
}

/// Compares two data types while ignoring field nullability at every nesting
/// level. Schema merging only ever relaxes nullability (newly-added fields are
/// forced nullable), so a column matching under this comparison can be cast to
/// the merged field type without changing any data.
fn datatype_eq_ignoring_nullability(a: &DataType, b: &DataType) -> bool {
    use DataType::*;
    match (a, b) {
        (Struct(a_fields), Struct(b_fields)) => {
            a_fields.len() == b_fields.len()
                && a_fields.iter().zip(b_fields.iter()).all(|(x, y)| {
                    x.name() == y.name()
                        && datatype_eq_ignoring_nullability(x.data_type(), y.data_type())
                })
        }
        (List(a_item), List(b_item)) | (LargeList(a_item), LargeList(b_item)) => {
            datatype_eq_ignoring_nullability(a_item.data_type(), b_item.data_type())
        }
        (FixedSizeList(a_item, a_size), FixedSizeList(b_item, b_size)) => {
            a_size == b_size
                && datatype_eq_ignoring_nullability(a_item.data_type(), b_item.data_type())
        }
        (Map(a_field, a_sorted), Map(b_field, b_sorted)) => {
            a_sorted == b_sorted
                && datatype_eq_ignoring_nullability(a_field.data_type(), b_field.data_type())
        }
        _ => a == b,
    }
}

/// MergeSchema phase 1: merge the batch schema into `schema`, conform the batch
/// to the merged schema, and report the widened schema when it actually grew.
fn merge_and_conform(
    batch: &RecordBatch,
    schema: &ArrowSchemaRef,
) -> Result<(RecordBatch, Option<ArrowSchemaRef>), DeltaTableError> {
    let merged = merge_arrow_schema(schema.clone(), batch.schema(), true)?;
    // The merged schema contains every batch column, so extras cannot occur here.
    let conformed = conform_to_schema(batch, &merged, true, true)?;
    let widen_to = (merged != *schema).then_some(merged);
    Ok((conformed, widen_to))
}

/// Project `batch` onto `schema` by column name, reordering as needed. A field
/// absent from the batch is null-filled when `null_fill_missing` is set (the
/// MergeSchema path) and a schema mismatch otherwise (the Default path). Batch
/// columns absent from `schema` are dropped when `allow_extras` is set (the
/// historical behavior of partitioned writes) and a schema mismatch otherwise —
/// silently discarding a column's data is only acceptable where callers have
/// always relied on it. Present columns must already match — a type change is a
/// hard error, never a silent cast.
fn conform_to_schema(
    batch: &RecordBatch,
    schema: &ArrowSchemaRef,
    null_fill_missing: bool,
    allow_extras: bool,
) -> Result<RecordBatch, DeltaWriterError> {
    if !allow_extras
        && batch
            .schema()
            .fields()
            .iter()
            .any(|f| schema.field_with_name(f.name()).is_err())
    {
        return Err(DeltaWriterError::SchemaMismatch {
            record_batch_schema: batch.schema(),
            expected_schema: schema.clone(),
        });
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        match batch.column_by_name(field.name()) {
            // Present column whose type matches: carried over unchanged. Nulls in
            // a non-nullable target field are reported with row indices here (a
            // batch whose schema already equals the window schema skips this
            // projection, but arrow rejects such nulls at batch construction).
            Some(column) if column.data_type() == field.data_type() => {
                if !field.is_nullable() && column.null_count() > 0 {
                    return Err(non_nullable_violation_error(field.name(), column));
                }
                cols.push(column.clone())
            }
            // Present column whose type matches up to nullability — e.g. schema
            // merging marked a newly-added (possibly nested) field nullable
            // while the incoming batch still declares it non-nullable. Cast to
            // the target field type (a data no-op) so the write conforms instead
            // of failing with SchemaMismatch.
            Some(column)
                if datatype_eq_ignoring_nullability(column.data_type(), field.data_type()) =>
            {
                let casted = arrow_cast::cast(column, field.data_type()).map_err(|_| {
                    DeltaWriterError::SchemaMismatch {
                        record_batch_schema: batch.schema(),
                        expected_schema: schema.clone(),
                    }
                })?;
                if !field.is_nullable() && casted.null_count() > 0 {
                    return Err(non_nullable_violation_error(field.name(), &casted));
                }
                cols.push(casted)
            }
            // Present but the type differs — e.g. a later MergeSchema write widened
            // this column's type while this batch was buffered under the old type.
            // Report a clear schema mismatch rather than a low-level arrow error.
            Some(_) => {
                return Err(DeltaWriterError::SchemaMismatch {
                    record_batch_schema: batch.schema(),
                    expected_schema: schema.clone(),
                });
            }
            None if null_fill_missing => {
                cols.push(new_null_array(field.data_type(), batch.num_rows()))
            }
            None => {
                return Err(DeltaWriterError::SchemaMismatch {
                    record_batch_schema: batch.schema(),
                    expected_schema: schema.clone(),
                });
            }
        }
    }
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

/// Build a [`DeltaTableError::InvalidData`] naming the column and (capped) row
/// indices of nulls in a non-nullable field. The null-mask scan runs only on
/// this error path.
fn non_nullable_violation_error(name: &str, column: &ArrayRef) -> DeltaWriterError {
    use arrow_array::Array as _;
    let indices: Vec<usize> = column
        .nulls()
        .map(|nulls| {
            nulls
                .iter()
                .enumerate()
                .filter_map(|(i, valid)| (!valid).then_some(i))
                .take(super::INVALID_PREVIEW_CAP)
                .collect()
        })
        .unwrap_or_default();
    let more = match column.null_count().saturating_sub(indices.len()) {
        0 => String::new(),
        k => format!(" (+{k} more)"),
    };
    DeltaWriterError::DeltaTable(DeltaTableError::InvalidData {
        message: format!(
            "Column '{name}' is non-nullable but contains {} null values (row indices: {indices:?}{more})",
            column.null_count(),
        ),
    })
}

#[cfg(test)]
mod tests {
    use arrow::json::ReaderBuilder;
    use arrow_schema::Schema as ArrowSchema;
    use delta_kernel::schema::StructType;

    use crate::DeltaResult;
    use crate::operations::create::CreateBuilder;
    use crate::writer::test_utils::*;

    use super::*;

    #[test]
    fn test_conform_to_schema_null_fills_missing_columns() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};
        use std::sync::Arc;

        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "a",
                DataType::Int32,
                true,
            )])),
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)]))],
        )
        .unwrap();
        let target = Arc::new(ArrowSchema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true), // absent from the batch -> null-filled
        ]));
        let out = conform_to_schema(&batch, &target, true, true).unwrap();
        assert_eq!(out.num_columns(), 2);
        assert_eq!(out.column(1).null_count(), 2);

        // Without null-filling (the Default write path), a missing column is a
        // schema mismatch instead.
        let err = conform_to_schema(&batch, &target, false, true).unwrap_err();
        assert!(
            matches!(err, DeltaWriterError::SchemaMismatch { .. }),
            "expected SchemaMismatch, got: {err:?}"
        );
    }

    #[test]
    fn test_conform_to_schema_type_change_reports_schema_mismatch() {
        use arrow_array::StringArray;
        use arrow_schema::{DataType, Field};
        use std::sync::Arc;

        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "c",
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![Some("x")]))],
        )
        .unwrap();
        // A column present with a different (e.g. widened) type must report a
        // clear SchemaMismatch, not a low-level arrow type-mismatch error.
        let target = Arc::new(ArrowSchema::new(vec![Field::new(
            "c",
            DataType::LargeUtf8,
            true,
        )]));
        let err = conform_to_schema(&batch, &target, true, true).unwrap_err();
        assert!(
            matches!(err, DeltaWriterError::SchemaMismatch { .. }),
            "expected SchemaMismatch, got: {err:?}"
        );
    }

    /// Regression test for delta-io/delta-rs#4810 on the `RecordBatchWriter`
    /// (`WriteMode::MergeSchema`) path: a newly-added struct child that the
    /// batch declares non-nullable is merged as nullable, and the batch must
    /// conform to that merged schema instead of failing with SchemaMismatch.
    #[test]
    fn test_merge_and_conform_casts_new_nested_field_nullability() {
        use arrow_array::{Int64Array, StringArray, StructArray};
        use arrow_schema::{DataType, Field, Fields};

        // Table schema: struct s { a: int64 non-nullable }
        let table_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int64, false)].into()),
                true,
            ),
        ]));
        // Batch adds a new non-nullable child b to struct s.
        let batch_struct_fields: Fields = vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
        ]
        .into();
        let s_array = StructArray::new(
            batch_struct_fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("s", DataType::Struct(batch_struct_fields), true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(s_array) as ArrayRef,
            ],
        )
        .unwrap();

        let (conformed, widened) = merge_and_conform(&batch, &table_schema).unwrap();
        let widened = widened.expect("merging a new nested field must widen the schema");
        // The merged schema marks the new nested child nullable ...
        let DataType::Struct(children) = widened.field_with_name("s").unwrap().data_type() else {
            panic!("expected struct field s");
        };
        assert!(
            children
                .iter()
                .find(|f| f.name() == "b")
                .expect("merged struct should contain new field b")
                .is_nullable(),
            "newly merged nested columns must be nullable"
        );
        // ... and the conformed batch matches the merged schema exactly.
        assert_eq!(conformed.schema(), widened);
    }

    /// A newly-added top-level non-nullable column must also conform after the
    /// merge marks it nullable.
    #[test]
    fn test_merge_and_conform_casts_new_top_level_field_nullability() {
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field};

        let table_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("country_code", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                Arc::new(StringArray::from(vec!["GB"])) as ArrayRef,
            ],
        )
        .unwrap();

        let (conformed, widened) = merge_and_conform(&batch, &table_schema).unwrap();
        let widened = widened.expect("merging a new column must widen the schema");
        assert!(
            widened
                .field_with_name("country_code")
                .unwrap()
                .is_nullable(),
            "newly merged columns must be nullable"
        );
        assert_eq!(conformed.schema(), widened);
    }

    #[tokio::test]
    async fn test_buffer_len_includes_unflushed_row_group() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();

        let batch = get_record_batch(None, false);
        let partition_cols = vec![];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch).await.unwrap();

        assert!(writer.buffer_len() > 0);
    }

    #[tokio::test]
    async fn test_record_batch_writer_for_table_defaults_include_delta_rs_created_by() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let partition_cols = vec![];
        let table = create_initialized_table(table_path, &partition_cols).await;

        let writer = RecordBatchWriter::for_table(&table).unwrap();

        assert_eq!(
            writer.window.writer_properties().created_by(),
            format!("delta-rs version {}", crate::crate_version())
        );
    }

    #[tokio::test]
    async fn test_record_batch_writer_try_new_defaults_include_delta_rs_created_by() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let partition_cols = vec![];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let schema = table.state().unwrap().snapshot().arrow_schema();
        let table_uri = crate::ensure_table_uri(table_path).unwrap();

        let writer = RecordBatchWriter::try_new(table_uri, schema, None, None).unwrap();

        assert_eq!(
            writer.window.writer_properties().created_by(),
            format!("delta-rs version {}", crate::crate_version())
        );
    }

    #[tokio::test]
    async fn test_record_batch_writer_try_new_checked_defaults_include_delta_rs_created_by() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let partition_cols = vec![];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let schema = table.state().unwrap().snapshot().arrow_schema();
        let table_uri = crate::ensure_table_uri(table_path).unwrap();

        let writer = RecordBatchWriter::try_new_checked(table_uri, schema, None, None)
            .await
            .unwrap();

        assert_eq!(
            writer.window.writer_properties().created_by(),
            format!("delta-rs version {}", crate::crate_version())
        );
    }

    /// This test reproduces an issue where the [RecordBatchWriter] can have its schema "reordered"
    /// by differently ordered JSON objects that were deserialized and written by arrow's [Decoder]
    #[tokio::test]
    async fn test_writer_schema_mutation() -> DeltaResult<()> {
        let delta_schema = r#"
        {"type" : "struct",
        "fields" : [
            {"name" : "id", "type" : "string", "nullable" : false, "metadata" : {}},
            {"name" : "value", "type" : "integer", "nullable" : false, "metadata" : {}},
            {"name" : "modified", "type" : "string", "nullable" : false, "metadata" : {}},
            {"name" : "metadata", "type" :
                {"type" : "map", "keyType" : "string", "valueType" : "string", "valueContainsNull" : true},
                "nullable" : false, "metadata" : {}}
            ]
        }"#;

        let delta_schema: StructType =
            serde_json::from_str(delta_schema).expect("Failed to parse schema");

        let mut table = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema.fields().cloned())
            .with_partition_columns(vec!["modified"])
            .await
            .unwrap();
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();
        let original_schema = writer.arrow_schema().clone();

        for data in &[
            r#"{"id" : "0xdeadbeef", "value" : 1, "modified" : "2021-02-01",
                "metadata" : {"some-key" : "some-value"}}"#,
        ] {
            let data = data.as_bytes();

            // Using a batch size of two since the buf above only has two records
            let mut decoder = ReaderBuilder::new(writer.arrow_schema())
                .with_batch_size(1)
                .build_decoder()
                .expect("Failed to build decoder");

            decoder
                .decode(data)
                .expect("Failed to deserialize the JSON in the buffer");

            if let Some(batch) = decoder.flush().unwrap() {
                pretty_assertions::assert_eq!(batch.schema(), original_schema);
                writer.write(batch).await?;
            }

            pretty_assertions::assert_eq!(writer.arrow_schema(), original_schema)
        }
        writer.flush_and_commit(&mut table).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_write_no_partitions() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec![];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
    }

    #[tokio::test]
    async fn test_write_empty_batch_creates_no_file() {
        // A 0-row batch must not produce a data file (or `Add`) at flush.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let table = create_initialized_table(table_path, &[]).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch.slice(0, 0)).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert!(adds.is_empty(), "empty batch produced {} adds", adds.len());
    }

    #[tokio::test]
    async fn test_write_reordered_columns() {
        // Batches whose columns are reordered relative to the table schema are
        // projected onto it by name, matching the historical write path.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        let reordered = batch.project(&[2, 0, 1]).unwrap();
        assert_ne!(reordered.schema(), writer.arrow_schema());
        writer.write(reordered).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 2);
    }

    #[tokio::test]
    async fn test_write_nulls_in_non_nullable_column_reports_rows() {
        use crate::kernel::{DataType as DeltaDataType, PrimitiveType, StructField, StructType};
        use arrow_array::{Int32Array, StringArray};
        use arrow_schema::{DataType, Field};

        let table_schema = StructType::try_new(vec![
            StructField::new(
                "id".to_string(),
                DeltaDataType::Primitive(PrimitiveType::String),
                false,
            ),
            StructField::new(
                "value".to_string(),
                DeltaDataType::Primitive(PrimitiveType::Integer),
                true,
            ),
        ])
        .unwrap();
        let table_dir = tempfile::tempdir().unwrap();
        let table = CreateBuilder::new()
            .with_location(table_dir.path().to_str().unwrap())
            .with_columns(table_schema.fields().cloned())
            .await
            .unwrap();
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        let good = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int32Array::from(vec![Some(0), Some(1)])),
            ],
        )
        .unwrap();
        writer.write(good).await.unwrap();

        // The batch's own schema marks `id` nullable, so it can carry nulls that
        // violate the table's non-nullable field; the error names the rows.
        let bad = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Utf8, true),
                Field::new("value", DataType::Int32, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c"), None])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), Some(4)])),
            ],
        )
        .unwrap();
        let err = writer.write(bad).await.unwrap_err();
        match &err {
            DeltaTableError::InvalidData { message } => {
                assert!(message.contains("'id'"), "got: {message}");
                assert!(message.contains("[1, 3]"), "got: {message}");
            }
            other => panic!("expected InvalidData, got: {other:?}"),
        }

        // The failed call left the window untouched: the good batch still flushes.
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
    }

    #[tokio::test]
    async fn test_write_partition_merge_schema_matching_batch() {
        // `write_partition` accepts `MergeSchema` (historical behavior); with a
        // batch that already matches the schema it simply writes the data.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let table = create_initialized_table(table_path, &[]).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        let schema = writer
            .write_partition(batch, &IndexMap::new(), WriteMode::MergeSchema)
            .await
            .unwrap();
        assert_eq!(schema, writer.arrow_schema());
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
    }

    #[tokio::test]
    async fn test_write_partition_merge_schema_widens() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};

        // A widening `write_partition(.., MergeSchema)` seals the narrow file,
        // adopts the merged schema, and returns it.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let base = get_record_batch(None, false);
        let table = create_initialized_table(table_path, &[]).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(base.clone()).await.unwrap();

        let mut fields: Vec<Field> = base
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("extra", DataType::Int32, true));
        let mut columns: Vec<ArrayRef> = base.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(
            (0..base.num_rows() as i32).collect::<Vec<_>>(),
        )));
        let widened = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

        let evolved = writer
            .write_partition(widened, &IndexMap::new(), WriteMode::MergeSchema)
            .await
            .unwrap();
        assert!(evolved.field_with_name("extra").is_ok());
        assert_eq!(evolved, writer.arrow_schema());

        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 2, "sealed narrow file + widened file");
    }

    #[tokio::test]
    async fn test_write_partition_bad_batch_preserves_window() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};

        // A Default-mode `write_partition` with bad caller data (here a type
        // change) must fail this call only — earlier buffered batches survive.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch).await.unwrap();
        assert_eq!(writer.buffered_record_batch_count(), 1);

        // `id` is Utf8 in the table; an Int32 batch is bad caller data.
        let bad = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, true),
                Field::new("value", DataType::Int32, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![3, 4])),
            ],
        )
        .unwrap();
        let partition_values = IndexMap::from([(
            "modified".to_string(),
            Scalar::String("2021-02-01".to_string()),
        )]);
        let err = writer
            .write_partition(bad, &partition_values, WriteMode::Default)
            .await
            .unwrap_err();
        assert!(
            matches!(err, DeltaTableError::SchemaMismatch { .. }),
            "expected SchemaMismatch, got: {err:?}"
        );

        // The failed call left the window untouched: the buffered batch still
        // flushes (one file per `modified` partition).
        assert_eq!(writer.buffered_record_batch_count(), 1);
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 2);
    }

    #[tokio::test]
    async fn test_write_partition_merge_schema_partitioned_rejected_early() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};

        // A widening `write_partition(.., MergeSchema)` on a partitioned table is
        // rejected at write time — before anything is uploaded — leaving earlier
        // buffered data flushable and the schema unchanged.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();
        let original_schema = writer.arrow_schema();

        writer.write(batch.clone()).await.unwrap();

        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("extra", DataType::Int32, true));
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(
            (0..batch.num_rows() as i32).collect::<Vec<_>>(),
        )));
        let widened = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

        let partition_values = IndexMap::from([(
            "modified".to_string(),
            Scalar::String("2021-02-01".to_string()),
        )]);
        let err = writer
            .write_partition(widened, &partition_values, WriteMode::MergeSchema)
            .await
            .unwrap_err();
        match &err {
            DeltaTableError::Generic(msg) => assert_eq!(
                msg,
                "Merging Schemas with partition columns present is currently unsupported"
            ),
            other => panic!("expected Generic, got: {other:?}"),
        }

        // Window untouched: no widening landed and the buffered batch flushes.
        assert_eq!(writer.arrow_schema(), original_schema);
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 2);
    }

    #[tokio::test]
    async fn test_write_partition_without_partition_columns() {
        // A pre-partitioned batch that (legitimately) omits the partition columns
        // writes cleanly in both modes — nothing null-fills the absent partition
        // column against the full table schema.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        // Only `id` and `value` — the file schema, no `modified`.
        let stripped = batch.project(&[0, 1]).unwrap();
        let partition_values = IndexMap::from([(
            "modified".to_string(),
            Scalar::String("2021-02-01".to_string()),
        )]);
        writer
            .write_partition(stripped.clone(), &partition_values, WriteMode::Default)
            .await
            .unwrap();
        writer
            .write_partition(stripped, &partition_values, WriteMode::MergeSchema)
            .await
            .unwrap();

        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        assert!(
            adds[0].path.contains("modified=2021-02-01"),
            "got path: {}",
            adds[0].path
        );
    }

    #[tokio::test]
    async fn test_write_extra_column_unpartitioned_is_rejected() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};

        // On an unpartitioned table a Default-mode batch with an extra column must
        // error (the signal to use MergeSchema), not silently drop the column.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let table = create_initialized_table(table_path, &[]).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("extra", DataType::Int32, true));
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(
            (0..batch.num_rows() as i32).collect::<Vec<_>>(),
        )));
        let superset = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

        let err = writer.write(superset.clone()).await.unwrap_err();
        assert!(
            matches!(err, DeltaTableError::SchemaMismatch { .. }),
            "expected SchemaMismatch, got: {err:?}"
        );

        // The same batch is accepted once the caller opts into schema evolution.
        writer
            .write_with_mode(superset, WriteMode::MergeSchema)
            .await
            .unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
    }

    #[tokio::test]
    async fn test_write_extra_column_partitioned_is_dropped() {
        use arrow_array::Int32Array;
        use arrow_schema::{DataType, Field};

        // On a partitioned table extras are dropped by the by-name projection —
        // the historical divide-by-partition behavior existing callers rely on.
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("extra", DataType::Int32, true));
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(
            (0..batch.num_rows() as i32).collect::<Vec<_>>(),
        )));
        let superset = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

        writer.write(superset).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 2);
    }

    #[tokio::test]
    async fn test_write_multiple_partitions() {
        let table_dir = tempfile::tempdir().unwrap();
        let table_path = table_dir.path().to_str().unwrap();
        let batch = get_record_batch(None, false);
        let partition_cols = vec!["modified".to_string(), "id".to_string()];
        let table = create_initialized_table(table_path, &partition_cols).await;
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 4);

        let expected_keys = vec![
            String::from("modified=2021-02-01/id=A"),
            String::from("modified=2021-02-01/id=B"),
            String::from("modified=2021-02-02/id=A"),
            String::from("modified=2021-02-02/id=B"),
        ];
        let table_dir = table
            .table_url()
            .to_file_path()
            .expect("Failed to turn table URL back into file path");
        for key in expected_keys {
            let partition_dir = table_dir.join(key);
            assert!(partition_dir.exists())
        }
    }

    /// Validates <https://github.com/delta-io/delta-rs/issues/1806>
    #[tokio::test]
    async fn test_write_tilde() {
        let table_schema = crate::writer::test_utils::get_delta_schema();
        let partition_cols = vec!["modified".to_string(), "id".to_string()];
        let table_dir = tempfile::Builder::new()
            .prefix("example~with~tilde")
            .tempdir()
            .unwrap();
        let table_path = table_dir.path();

        let table = CreateBuilder::new()
            .with_location(table_path.to_str().unwrap())
            .with_table_name("test-table")
            .with_comment("A table for running tests")
            .with_columns(table_schema.fields().cloned())
            .with_partition_columns(partition_cols)
            .await
            .unwrap();

        let batch = get_record_batch(None, false);
        let mut writer = RecordBatchWriter::for_table(&table).unwrap();

        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 4);
    }

    async fn write_wide_table_and_read_stats(
        num_cols: usize,
        indexed_cols_cfg: Option<&str>,
        constructor: &str,
    ) -> serde_json::Value {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};
        use delta_kernel::schema::{DataType as KernelDataType, PrimitiveType, StructField};

        let col_names: Vec<String> = (0..num_cols).map(|i| format!("c{i:02}")).collect();
        let kernel_fields: Vec<StructField> = col_names
            .iter()
            .map(|name| {
                StructField::nullable(name.clone(), KernelDataType::Primitive(PrimitiveType::Long))
            })
            .collect();
        let arrow_schema = Arc::new(ArrowSchema::new(
            col_names
                .iter()
                .map(|name| ArrowField::new(name, ArrowDataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = (0..num_cols)
            .map(|i| Arc::new(Int64Array::from(vec![Some(i as i64)])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(arrow_schema.clone(), columns).unwrap();

        let table_dir = tempfile::tempdir().unwrap();
        let table_uri = url::Url::from_directory_path(table_dir.path())
            .unwrap()
            .to_string();

        let mut builder = CreateBuilder::new()
            .with_location(&table_uri)
            .with_columns(kernel_fields);
        if let Some(val) = indexed_cols_cfg {
            builder = builder.with_configuration([(
                "delta.dataSkippingNumIndexedCols".to_string(),
                Some(val.to_string()),
            )]);
        }
        let table = builder.await.unwrap();

        let mut writer = match constructor {
            "for_table" => RecordBatchWriter::for_table(&table).unwrap(),
            "try_new_checked" => {
                RecordBatchWriter::try_new_checked(&table_uri, arrow_schema, None, None)
                    .await
                    .unwrap()
            }
            "for_blind_appends" => {
                let blind = crate::BlindDeltaTable::try_new(&table_uri).await.unwrap();
                RecordBatchWriter::for_blind_appends(&blind).unwrap()
            }
            other => panic!("unexpected constructor: {other}"),
        };

        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn test_record_batch_writer_num_indexed_cols_all_columns() {
        for constructor in ["for_table", "try_new_checked", "for_blind_appends"] {
            let stats = write_wide_table_and_read_stats(40, Some("-1"), constructor).await;
            for stat_key in ["minValues", "maxValues", "nullCount"] {
                let len = stats[stat_key].as_object().unwrap().len();
                assert_eq!(
                    len, 40,
                    "{constructor}: expected 40 columns in {stat_key} for -1, got {len}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_record_batch_writer_num_indexed_cols_explicit_default_and_malformed() {
        for (cfg, expected) in [
            (Some("40"), 40),
            (None, 32),
            (Some("-2"), 32),
            (Some("not-an-int"), 32),
        ] {
            let stats = write_wide_table_and_read_stats(40, cfg, "for_table").await;
            for stat_key in ["minValues", "maxValues", "nullCount"] {
                let len = stats[stat_key].as_object().unwrap().len();
                assert_eq!(
                    len, expected,
                    "cfg={cfg:?}: expected {expected} columns in {stat_key}, got {len}"
                );
            }
        }
    }

    fn wide_batch(num_cols: usize) -> (ArrowSchemaRef, RecordBatch) {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};

        let arrow_schema = Arc::new(ArrowSchema::new(
            (0..num_cols)
                .map(|i| ArrowField::new(format!("c{i:02}"), ArrowDataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = (0..num_cols)
            .map(|i| Arc::new(Int64Array::from(vec![Some(i as i64)])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(arrow_schema.clone(), columns).unwrap();
        (arrow_schema, batch)
    }

    fn assert_stat_keys(stats: &serde_json::Value, expected: &[String], context: &str) {
        let expected_set: std::collections::BTreeSet<String> = expected.iter().cloned().collect();
        for stat_key in ["minValues", "maxValues", "nullCount"] {
            let actual_set: std::collections::BTreeSet<String> = stats[stat_key]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect();
            assert_eq!(
                actual_set, expected_set,
                "{context}: unexpected keys in {stat_key}"
            );
        }
    }

    #[tokio::test]
    async fn test_record_batch_writer_try_new_with_delta_writer_properties_stats_columns_no_io() {
        let (schema, batch) = wide_batch(40);
        // Empty directory with no `_delta_log` proves `try_new` requires no table I/O.
        let empty_dir = tempfile::tempdir().unwrap();
        let table_uri = url::Url::from_directory_path(empty_dir.path())
            .unwrap()
            .to_string();

        let stats_cfg = WriterStatsConfig {
            stats_columns: Some(vec!["c00".to_string(), "c39".to_string()]),
            ..Default::default()
        };
        let props = DeltaWriterProperties::default().with_stats_config(stats_cfg);
        let mut writer = RecordBatchWriter::try_new(&table_uri, schema, None, None)
            .unwrap()
            .with_delta_writer_properties(props);

        assert!(!empty_dir.path().join("_delta_log").exists());
        writer.write(batch).await.unwrap();
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        let stats: serde_json::Value =
            serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap();
        assert_stat_keys(
            &stats,
            &["c00".to_string(), "c39".to_string()],
            "try_new stats_columns",
        );
    }

    #[tokio::test]
    async fn test_record_batch_writer_try_new_default_and_num_indexed_cols_helpers() {
        let all_names: Vec<String> = (0..40).map(|i| format!("c{i:02}")).collect();
        let cases: Vec<(&str, Option<WriterStatsConfig>, Vec<String>)> = vec![
            ("default", None, all_names[..32].to_vec()),
            (
                "all_columns",
                Some(WriterStatsConfig::all_columns()),
                all_names.clone(),
            ),
            (
                "first_columns(5)",
                Some(WriterStatsConfig::first_columns(5)),
                all_names[..5].to_vec(),
            ),
            (
                "first_columns(0)",
                Some(WriterStatsConfig::first_columns(0)),
                Vec::new(),
            ),
            (
                "stats_columns overrides first_columns(2)",
                Some(WriterStatsConfig {
                    stats_columns: Some(vec!["c05".to_string()]),
                    ..WriterStatsConfig::first_columns(2)
                }),
                vec!["c05".to_string()],
            ),
        ];

        for (label, stats_cfg, expected) in cases {
            let (schema, batch) = wide_batch(40);
            let empty_dir = tempfile::tempdir().unwrap();
            let table_uri = url::Url::from_directory_path(empty_dir.path())
                .unwrap()
                .to_string();

            let mut writer = RecordBatchWriter::try_new(&table_uri, schema, None, None).unwrap();
            if let Some(cfg) = stats_cfg {
                writer = writer.with_delta_writer_properties(
                    DeltaWriterProperties::default().with_stats_config(cfg),
                );
            }
            writer.write(batch).await.unwrap();
            let adds = writer.flush().await.unwrap();
            assert_eq!(adds.len(), 1);
            let stats: serde_json::Value =
                serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap();
            assert_stat_keys(&stats, &expected, label);
        }
    }

    #[tokio::test]
    async fn test_record_batch_writer_for_table_delta_writer_properties_override_and_merge() {
        use delta_kernel::schema::{DataType as KernelDataType, PrimitiveType, StructField};

        let kernel_fields: Vec<StructField> = (0..4)
            .map(|i| {
                StructField::nullable(
                    format!("c{i:02}"),
                    KernelDataType::Primitive(PrimitiveType::Long),
                )
            })
            .collect();
        let table_dir = tempfile::tempdir().unwrap();
        let table_uri = url::Url::from_directory_path(table_dir.path())
            .unwrap()
            .to_string();
        let table = CreateBuilder::new()
            .with_location(&table_uri)
            .with_columns(kernel_fields)
            .with_configuration([("delta.dataSkippingStatsColumns", Some("c00"))])
            .await
            .unwrap();

        let (_, batch) = wide_batch(4);
        // Empty DeltaWriterProperties preserves table stats and prior writer properties.
        let zstd = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .build();
        let mut preserved = RecordBatchWriter::for_table(&table)
            .unwrap()
            .with_writer_properties(zstd)
            .with_delta_writer_properties(DeltaWriterProperties::default());
        assert_eq!(
            preserved
                .window
                .writer_properties()
                .compression(&parquet::schema::types::ColumnPath::from("c00")),
            parquet::basic::Compression::ZSTD(Default::default())
        );
        preserved.write(batch.clone()).await.unwrap();
        let adds = preserved.flush().await.unwrap();
        let stats: serde_json::Value =
            serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap();
        assert_stat_keys(&stats, &["c00".to_string()], "for_table unset override");

        // Explicit stats config overrides the table property while keeping compression.
        let zstd_override = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .build();
        let override_cfg = WriterStatsConfig {
            stats_columns: Some(vec!["c01".to_string()]),
            ..Default::default()
        };
        let mut overridden = RecordBatchWriter::for_table(&table)
            .unwrap()
            .with_writer_properties(zstd_override)
            .with_delta_writer_properties(
                DeltaWriterProperties::default().with_stats_config(override_cfg),
            );
        assert_eq!(
            overridden
                .window
                .writer_properties()
                .compression(&parquet::schema::types::ColumnPath::from("c00")),
            parquet::basic::Compression::ZSTD(Default::default())
        );
        overridden.write(batch).await.unwrap();
        let adds = overridden.flush().await.unwrap();
        let stats: serde_json::Value =
            serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap();
        assert_stat_keys(&stats, &["c01".to_string()], "for_table explicit override");
    }

    #[tokio::test]
    async fn test_record_batch_writer_stats_columns_empty_and_invalid_name() {
        let (schema, batch) = wide_batch(4);
        let empty_dir = tempfile::tempdir().unwrap();
        let table_uri = url::Url::from_directory_path(empty_dir.path())
            .unwrap()
            .to_string();

        let empty_cfg = WriterStatsConfig {
            stats_columns: Some(Vec::new()),
            ..Default::default()
        };
        let mut writer = RecordBatchWriter::try_new(&table_uri, schema.clone(), None, None)
            .unwrap()
            .with_delta_writer_properties(
                DeltaWriterProperties::default().with_stats_config(empty_cfg),
            );
        writer.write(batch.clone()).await.unwrap();
        let adds = writer.flush().await.unwrap();
        let stats: serde_json::Value =
            serde_json::from_str(adds[0].stats.as_deref().unwrap()).unwrap();
        assert_stat_keys(&stats, &[], "empty stats_columns");

        let invalid_cfg = WriterStatsConfig {
            stats_columns: Some(vec!["a..b".to_string()]),
            ..Default::default()
        };
        let mut invalid_writer = RecordBatchWriter::try_new(&table_uri, schema, None, None)
            .unwrap()
            .with_delta_writer_properties(
                DeltaWriterProperties::default().with_stats_config(invalid_cfg),
            );
        invalid_writer.write(batch).await.unwrap();
        let err = invalid_writer.flush().await.unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    /// The writer does not map logical column names to physical names, so it must reject the
    /// table instead of writing files that readers cannot match to the schema.
    #[rstest::rstest]
    #[case::name("name", true)]
    #[case::id("id", true)]
    #[case::none("none", false)]
    #[tokio::test]
    async fn test_for_blind_appends_rejects_column_mapping(
        #[case] mode: &str,
        #[case] rejected: bool,
    ) {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_configuration([
                ("delta.minReaderVersion", Some("3")),
                ("delta.minWriterVersion", Some("7")),
                ("delta.columnMapping.mode", Some(mode)),
            ])
            .await
            .unwrap();
        let blind = crate::BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap();

        let result = RecordBatchWriter::for_blind_appends(&blind);
        if rejected {
            assert!(
                matches!(
                    result,
                    Err(DeltaTableError::UnsupportedColumnMapping { .. })
                ),
                "{result:?}"
            );
        } else {
            result.unwrap();
        }
    }

    async fn blind_table_and_writer() -> (crate::BlindDeltaTable, RecordBatchWriter) {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await
            .unwrap();
        let blind = crate::BlindDeltaTable::try_new_with_log_store(table.log_store())
            .await
            .unwrap();
        let writer = RecordBatchWriter::for_blind_appends(&blind).unwrap();
        (blind, writer)
    }

    async fn write_merge_schema(
        writer: &mut RecordBatchWriter,
        batch: RecordBatch,
        use_write_partition: bool,
    ) -> DeltaResult<()> {
        if use_write_partition {
            writer
                .write_partition(batch, &IndexMap::new(), WriteMode::MergeSchema)
                .await
                .map(|_| ())
        } else {
            writer.write_with_mode(batch, WriteMode::MergeSchema).await
        }
    }

    /// `BlindDeltaTable::commit` takes only add actions, so a schema that the writer widens never
    /// reaches the table and readers do not return the new column.
    #[rstest::rstest]
    #[tokio::test]
    async fn test_blind_writer_rejects_schema_evolution(
        #[values(false, true)] use_write_partition: bool,
    ) {
        use arrow_schema::Field;

        let (mut blind, mut writer) = blind_table_and_writer().await;
        let table_schema = blind.schema();
        let batch = get_record_batch(None, false);
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("extra", DataType::Int32, true)));
        let mut columns = batch.columns().to_vec();
        columns.push(new_null_array(&DataType::Int32, batch.num_rows()));
        let widened = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

        write_merge_schema(&mut writer, batch.clone(), use_write_partition)
            .await
            .unwrap();
        let error = write_merge_schema(&mut writer, widened, use_write_partition)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("extra"), "{error}");

        // The rejected batch leaves the buffered data and the writer usable.
        write_merge_schema(&mut writer, batch, use_write_partition)
            .await
            .unwrap();
        assert_eq!(writer.buffered_record_batch_count(), 2);
        let adds = writer.flush().await.unwrap();
        assert_eq!(adds.len(), 1);
        assert_eq!(blind.commit(adds).await.unwrap(), 1);
        assert_eq!(blind.schema(), table_schema);
    }

    /// These batches keep the Delta type and nullability of every column, or leave out a nullable
    /// column.
    #[rstest::rstest]
    #[tokio::test]
    async fn test_blind_writer_accepts_merge_schema_without_evolution(
        #[values("utf8_view", "large_utf8", "metadata", "missing_column")] kind: &str,
        #[values(false, true)] use_write_partition: bool,
    ) {
        use arrow_schema::Field;

        let (mut blind, mut writer) = blind_table_and_writer().await;
        let batch = get_record_batch(None, false);
        let id = batch.schema().index_of("id").unwrap();
        let changed = if kind == "missing_column" {
            let others: Vec<_> = (0..batch.num_columns()).filter(|i| *i != id).collect();
            batch.project(&others).unwrap()
        } else {
            let data_type = match kind {
                "utf8_view" => DataType::Utf8View,
                "large_utf8" => DataType::LargeUtf8,
                _ => DataType::Utf8,
            };
            let mut field = Field::new("id", data_type.clone(), true);
            if kind == "metadata" {
                field =
                    field.with_metadata(HashMap::from([("key".to_string(), "value".to_string())]));
            }
            let mut fields = batch.schema().fields().to_vec();
            fields[id] = Arc::new(field);
            let mut columns = batch.columns().to_vec();
            columns[id] = arrow_cast::cast(&columns[id], &data_type).unwrap();
            RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap()
        };

        // The writer can switch between the two Arrow schemas within one flush.
        for batch in [batch.clone(), changed.clone(), batch, changed] {
            write_merge_schema(&mut writer, batch, use_write_partition)
                .await
                .unwrap();
        }
        let adds = writer.flush().await.unwrap();
        assert_eq!(blind.commit(adds).await.unwrap(), 1);
    }

    // The following sets of tests are related to #1386 and mergeSchema support
    // <https://github.com/delta-io/delta-rs/issues/1386>
    #[cfg(feature = "datafusion")]
    mod schema_evolution {
        use super::*;

        use arrow_array::{Int32Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field};

        use itertools::Itertools;

        #[tokio::test]
        async fn test_write_mismatched_schema() {
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path().to_str().unwrap();

            let batch = get_record_batch(None, false);
            let partition_cols = vec![];
            let table = create_initialized_table(table_path, &partition_cols).await;
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            // Write the first batch with the first schema to the table
            writer.write(batch).await.unwrap();
            let adds = writer.flush().await.unwrap();
            assert_eq!(adds.len(), 1);

            // Create a second batch with a different schema
            let second_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, true),
                Field::new("name", DataType::Utf8, true),
            ]));
            let second_batch = RecordBatch::try_new(
                second_schema,
                vec![
                    Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                    Arc::new(StringArray::from(vec![Some("will"), Some("robert")])),
                ],
            )
            .unwrap();

            let result = writer.write(second_batch).await;
            assert!(result.is_err());

            match result {
                Ok(_) => {
                    panic!("Should not have successfully written");
                }
                Err(e) => {
                    match e {
                        DeltaTableError::SchemaMismatch { .. } => {
                            // this is expected
                        }
                        others => {
                            panic!("Got the wrong error: {others:?}");
                        }
                    }
                }
            };
        }

        #[tokio::test]
        async fn test_write_schema_evolution() {
            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_table_name("test-table")
                .with_comment("A table for running tests")
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(0));

            let batch = get_record_batch(None, false);
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            writer.write(batch).await.unwrap();
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 1);
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(1));

            // Create a second batch with a different schema
            let second_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("vid", DataType::Int32, true),
                Field::new("name", DataType::Utf8, true),
            ]));
            let second_batch = RecordBatch::try_new(
                second_schema,
                vec![
                    Arc::new(Int32Array::from(vec![Some(1), Some(2)])), // vid
                    Arc::new(StringArray::from(vec![Some("will"), Some("robert")])), // name
                ],
            )
            .unwrap();

            let result = writer
                .write_with_mode(second_batch, WriteMode::MergeSchema)
                .await;
            assert!(
                result.is_ok(),
                "Failed to write with WriteMode::MergeSchema, {result:?}",
            );
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 2);
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(2));

            let new_schema = table.state().unwrap().metadata().parse_schema().unwrap();
            let expected_columns = vec!["id", "value", "modified", "vid", "name"];
            let found_columns: Vec<&String> = new_schema.fields().map(|f| f.name()).collect();
            assert_eq!(
                expected_columns, found_columns,
                "The new table schema does not contain all evolved columns as expected"
            );
        }

        #[tokio::test]
        async fn test_write_schema_evolution_timestamp_ntz_adds_writer_feature() {
            use delta_kernel::table_features::TableFeature;

            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let mut table = CreateBuilder::new()
                .with_location(table_dir.path().to_str().unwrap())
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();
            table.load().await.unwrap();
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();
            writer.write(get_record_batch(None, false)).await.unwrap();
            writer.flush_and_commit(&mut table).await.unwrap();

            let evolved_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Utf8, true),
                Field::new("value", DataType::Int32, true),
                Field::new("modified", DataType::Utf8, true),
                Field::new(
                    "created_at",
                    DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                    true,
                ),
            ]));
            let evolved = RecordBatch::try_new(
                evolved_schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("X"), Some("Y")])),
                    Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                    Arc::new(StringArray::from(vec![
                        Some("2024-01-01"),
                        Some("2024-01-02"),
                    ])),
                    Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
                        Some(1_i64),
                        Some(2),
                    ])),
                ],
            )
            .unwrap();
            writer
                .write_with_mode(evolved, WriteMode::MergeSchema)
                .await
                .unwrap();
            let commit = writer.flush_and_commit(&mut table).await;
            assert!(
                commit.is_ok(),
                "MergeSchema commit adding a timestamp_ntz column was rejected: {commit:?}"
            );
            table.load().await.unwrap();

            let protocol = table.state().unwrap().protocol();
            assert!(
                protocol
                    .writer_features()
                    .unwrap_or_default()
                    .contains(&TableFeature::TimestampWithoutTimezone),
                "protocol after MergeSchema write lacks timestampNtz: min_writer={} features={:?}",
                protocol.min_writer_version(),
                protocol.writer_features(),
            );
        }

        #[tokio::test]
        async fn test_schema_evolution_not_dropped_by_trailing_default_write() {
            // Regression: a MergeSchema widening followed, in the same flush window,
            // by a Default write that already matches the widened schema must still
            // evolve the table metadata at commit. (Schema evolution is keyed off the
            // schema diff, not a flag the trailing Default write could clear.)
            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let mut table = CreateBuilder::new()
                .with_location(table_dir.path().to_str().unwrap())
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();
            table.load().await.unwrap();

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            // Widen the schema via MergeSchema.
            let wider = Arc::new(ArrowSchema::new(vec![
                Field::new("vid", DataType::Int32, true),
                Field::new("name", DataType::Utf8, true),
            ]));
            let wide_batch = RecordBatch::try_new(
                wider,
                vec![
                    Arc::new(Int32Array::from(vec![Some(1)])),
                    Arc::new(StringArray::from(vec![Some("will")])),
                ],
            )
            .unwrap();
            writer
                .write_with_mode(wide_batch, WriteMode::MergeSchema)
                .await
                .unwrap();

            // A Default write that already matches the widened schema, before commit.
            let merged = writer.arrow_schema();
            let matching =
                conform_to_schema(&get_record_batch(None, false), &merged, true, true).unwrap();
            writer.write(matching).await.unwrap();

            writer.flush_and_commit(&mut table).await.unwrap();
            table.load().await.unwrap();

            let committed = table.state().unwrap().metadata().parse_schema().unwrap();
            let names: Vec<&str> = committed.fields().map(|f| f.name().as_str()).collect();
            assert!(
                names.contains(&"vid") && names.contains(&"name"),
                "trailing Default write dropped the evolved columns: {names:?}",
            );
        }

        #[tokio::test]
        async fn test_merge_schema_preserves_new_column_data() {
            // A MergeSchema write that adds a column must persist that column's
            // *data*, not only evolve the table metadata. This reads the raw parquet
            // back and asserts the new column's values are present — a check the
            // metadata-only evolution tests above don't make.
            use crate::datafile::reader::ParquetTableReader;
            use crate::datafile::{DeltaDataReader, ReadOptions};
            use arrow_array::Array;
            use futures::stream::TryStreamExt as _;

            let table_dir = tempfile::tempdir().unwrap();
            let mut table = create_initialized_table(table_dir.path().to_str().unwrap(), &[]).await;
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            // Base write under the table schema, committed on its own.
            let base = get_record_batch(None, false);
            writer.write(base.clone()).await.unwrap();
            writer.flush_and_commit(&mut table).await.unwrap();

            // A MergeSchema write that adds an `extra` column with real values.
            let extra_values: Vec<i32> = (0..base.num_rows() as i32).collect();
            let mut fields: Vec<Field> = base
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            fields.push(Field::new("extra", DataType::Int32, true));
            let mut columns: Vec<ArrayRef> = base.columns().to_vec();
            columns.push(Arc::new(Int32Array::from(extra_values.clone())));
            let widened =
                RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();

            writer
                .write_with_mode(widened, WriteMode::MergeSchema)
                .await
                .unwrap();
            writer.flush_and_commit(&mut table).await.unwrap();
            table.load().await.unwrap();

            // The table schema evolved to include `extra`...
            let committed = table.state().unwrap().metadata().parse_schema().unwrap();
            assert!(
                committed.fields().any(|f| f.name() == "extra"),
                "schema should have evolved to include `extra`",
            );

            // ...AND the new column's values are physically present in a data file
            // (raw parquet read, no schema-on-read null-filling).
            let reader = ParquetTableReader::try_new(&table).await.unwrap();
            let batches: Vec<_> = reader
                .read(ReadOptions::default())
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();

            let mut got: Vec<i32> = Vec::new();
            for b in &batches {
                if let Ok(idx) = b.schema().index_of("extra") {
                    let col = b
                        .column(idx)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("extra column is Int32");
                    got.extend(col.iter().flatten());
                }
            }
            assert_eq!(
                got, extra_values,
                "the MergeSchema-added column's data must be persisted, not dropped",
            );
        }

        #[tokio::test]
        async fn test_write_schema_evolution_multiple_buffered_batches() {
            // Buffer several batches under different schemas before a single
            // flush: the prior (base-schema) batches must be conformed to the
            // merged schema at flush, not rebuilt on every widening write.
            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let mut table = CreateBuilder::new()
                .with_location(table_dir.path().to_str().unwrap())
                .with_table_name("test-table")
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();
            table.load().await.unwrap();

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            // Two batches in the base schema (Default mode), buffered.
            writer.write(get_record_batch(None, false)).await.unwrap();
            writer.write(get_record_batch(None, false)).await.unwrap();

            // A third, wider batch — buffered, not flushed between writes.
            let wider = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    Field::new("vid", DataType::Int32, true),
                    Field::new("name", DataType::Utf8, true),
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
                    Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
                ],
            )
            .unwrap();
            writer
                .write_with_mode(wider, WriteMode::MergeSchema)
                .await
                .unwrap();
            assert_eq!(writer.buffered_record_batch_count(), 3);

            // A single flush conforms the two base batches to the merged schema.
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 1);
            table.load().await.unwrap();

            let schema = table.state().unwrap().metadata().parse_schema().unwrap();
            let found: Vec<&String> = schema.fields().map(|f| f.name()).collect();
            assert_eq!(found, vec!["id", "value", "modified", "vid", "name"]);
        }

        #[tokio::test]
        async fn test_write_schema_evolution_with_partition_columns_should_fail_as_unsupported() {
            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_table_name("test-table")
                .with_comment("A table for running tests")
                .with_columns(table_schema.fields().cloned())
                .with_partition_columns(["id"])
                .await
                .unwrap();
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(0));

            let batch = get_record_batch(None, false);
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            writer.write(batch).await.unwrap();
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 1);
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(1));

            // Create a second batch with appended columns
            let second_batch = {
                let second = get_record_batch(None, false);
                let second_schema = ArrowSchema::new(
                    second
                        .schema()
                        .fields
                        .iter()
                        .cloned()
                        .chain([
                            Field::new("vid", DataType::Int32, true).into(),
                            Field::new("name", DataType::Utf8, true).into(),
                        ])
                        .collect_vec(),
                );

                let len = second.num_rows();

                let second_arrays = second
                    .columns()
                    .iter()
                    .cloned()
                    .chain([
                        Arc::new(Int32Array::from(vec![Some(1); len])) as _, // vid
                        Arc::new(StringArray::from(vec![Some("will"); len])) as _, // name
                    ])
                    .collect_vec();

                RecordBatch::try_new(second_schema.into(), second_arrays).unwrap()
            };

            let result = writer
                .write_with_mode(second_batch, WriteMode::MergeSchema)
                .await;

            assert!(result.is_err());

            match result.unwrap_err() {
                DeltaTableError::Generic(s) => {
                    assert_eq!(
                        s,
                        "Merging Schemas with partition columns present is currently unsupported"
                    )
                }
                e => panic!("unexpected error: {e:?}"),
            }
        }

        #[tokio::test]
        async fn test_schema_evolution_column_type_mismatch() {
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path().to_str().unwrap();

            let batch = get_record_batch(None, false);
            let partition_cols = vec![];
            let mut table = create_initialized_table(table_path, &partition_cols).await;

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();

            // Write the first batch with the first schema to the table
            writer.write(batch).await.unwrap();
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 1);

            // Create a second batch with a different schema
            let second_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, true),
                Field::new("name", DataType::Utf8, true),
            ]));
            let second_batch = RecordBatch::try_new(
                second_schema,
                vec![
                    Arc::new(Int32Array::from(vec![Some(1), Some(2)])), // vid
                    Arc::new(StringArray::from(vec![Some("will"), Some("robert")])), // name
                ],
            )
            .unwrap();

            let result = writer
                .write_with_mode(second_batch, WriteMode::MergeSchema)
                .await;
            assert!(
                result.is_err(),
                "Did not expect to successfully add new writes with different column types: {result:?}",
            );
        }

        #[tokio::test]
        async fn test_schema_evolution_with_nonnullable_col() {
            use crate::kernel::{
                DataType as DeltaDataType, PrimitiveType, StructField, StructType,
            };

            let table_schema = StructType::try_new(vec![
                StructField::new(
                    "id".to_string(),
                    DeltaDataType::Primitive(PrimitiveType::String),
                    false,
                ),
                StructField::new(
                    "value".to_string(),
                    DeltaDataType::Primitive(PrimitiveType::Integer),
                    true,
                ),
                StructField::new(
                    "modified".to_string(),
                    DeltaDataType::Primitive(PrimitiveType::String),
                    true,
                ),
            ])
            .unwrap();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_table_name("test-table")
                .with_comment("A table for running tests")
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();
            table.load().await.expect("Failed to load table");
            assert_eq!(table.version(), Some(0));

            // Hand-crafting the first RecordBatch to ensure that a write with non-nullable columns
            // works properly before attempting the second write
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Int32, true),
                Field::new("modified", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                arrow_schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("1"), Some("2")])), // id
                    Arc::new(new_null_array(&DataType::Int32, 2)),           // value
                    Arc::new(new_null_array(&DataType::Utf8, 2)),            // modified
                ],
            )
            .unwrap();

            // Write the first batch with the first schema to the table
            let mut writer = RecordBatchWriter::for_table(&table).unwrap();
            writer.write(batch).await.unwrap();
            let version = writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(version, 1);

            // Create a second batch with a different schema
            let second_schema = Arc::new(ArrowSchema::new(vec![Field::new(
                "name",
                DataType::Utf8,
                true,
            )]));
            let second_batch = RecordBatch::try_new(
                second_schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("will"), Some("robert")])), // name
                ],
            )
            .unwrap();

            let result = writer
                .write_with_mode(second_batch, WriteMode::MergeSchema)
                .await;
            assert!(
                result.is_err(),
                "Should not have been able to write with a missing non-nullable column: {result:?}",
            );
        }

        #[cfg(feature = "float16-in-dev")]
        #[tokio::test]
        #[serial_test::parallel(float16_flag)]
        async fn test_write_schema_evolution_float16() {
            use arrow_array::Float16Array;
            use delta_kernel::schema::DataType as KernelDataType;
            use delta_kernel::table_features::TableFeature;
            use half::f16;

            let table_schema = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_columns(table_schema.fields().cloned())
                .await
                .unwrap();

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();
            writer.write(get_record_batch(None, false)).await.unwrap();
            assert_eq!(writer.flush_and_commit(&mut table).await.unwrap(), 1);
            assert!(
                !table
                    .state()
                    .unwrap()
                    .protocol()
                    .writer_features()
                    .unwrap_or_default()
                    .contains(&TableFeature::Float16Dev)
            );

            let evolved_schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Utf8, true),
                Field::new("value", DataType::Int32, true),
                Field::new("modified", DataType::Utf8, true),
                Field::new("score", DataType::Float16, true),
            ]));
            let evolved_batch = RecordBatch::try_new(
                evolved_schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("X"), Some("Y")])),
                    Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
                    Arc::new(StringArray::from(vec![
                        Some("2024-01-01"),
                        Some("2024-01-02"),
                    ])),
                    Arc::new(Float16Array::from(vec![
                        Some(f16::from_f32(1.5)),
                        Some(f16::from_f32(-2.25)),
                    ])),
                ],
            )
            .unwrap();

            writer
                .write_with_mode(evolved_batch, WriteMode::MergeSchema)
                .await
                .unwrap();
            assert_eq!(writer.flush_and_commit(&mut table).await.unwrap(), 2);

            table.load().await.unwrap();
            assert_eq!(table.version(), Some(2));
            let snapshot = table.state().unwrap();
            let protocol = snapshot.protocol();
            assert!(
                protocol
                    .reader_features()
                    .unwrap_or_default()
                    .contains(&TableFeature::Float16Dev)
            );
            assert!(
                protocol
                    .writer_features()
                    .unwrap_or_default()
                    .contains(&TableFeature::Float16Dev)
            );
            let new_schema = snapshot.metadata().parse_schema().unwrap();
            assert_eq!(
                new_schema.field("score").unwrap().data_type(),
                &KernelDataType::FLOAT16
            );
        }
    }

    #[cfg(feature = "datafusion")]
    mod datafusion_tests {
        use super::*;
        use crate::writer::partition_split::divide_by_partition_values;

        use futures::TryStreamExt;

        #[tokio::test]
        async fn test_write_data_skipping_stats_columns() {
            let batch = get_record_batch(None, false);
            let partition_cols: &[String] = &[];
            let table_schema: StructType = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();
            let config: HashMap<String, Option<String>> = vec![(
                "delta.dataSkippingStatsColumns".to_string(),
                Some("id,value".to_string()),
            )]
            .into_iter()
            .collect();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_table_name("test-table")
                .with_comment("A table for running tests")
                .with_columns(table_schema.fields().cloned())
                .with_configuration(config)
                .with_partition_columns(partition_cols)
                .await
                .unwrap();

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();
            let file_schema =
                arrow_schema_without_partitions(&writer.arrow_schema(), partition_cols);
            let partitions =
                divide_by_partition_values(file_schema, partition_cols, &batch).unwrap();

            assert_eq!(partitions.len(), 1);
            assert_eq!(partitions[0].record_batch, batch);
            writer.write(batch).await.unwrap();
            writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(table.version(), Some(1));
            let add_actions: Vec<_> = table
                .state()
                .unwrap()
                .snapshot()
                .file_views(&table.log_store, None)
                .try_collect()
                .await
                .unwrap();
            assert_eq!(add_actions.len(), 1);
            let expected_stats = "{\"numRecords\":11,\"minValues\":{\"value\":1,\"id\":\"A\"},\"maxValues\":{\"id\":\"B\",\"value\":11},\"nullCount\":{\"id\":0,\"value\":0}}";
            assert_eq!(
                expected_stats.parse::<serde_json::Value>().unwrap(),
                add_actions
                    .into_iter()
                    .next()
                    .unwrap()
                    .stats()
                    .unwrap()
                    .parse::<serde_json::Value>()
                    .unwrap()
            );
        }

        #[tokio::test]
        async fn test_write_data_skipping_num_indexed_colsn() {
            let batch = get_record_batch(None, false);
            let partition_cols: &[String] = &[];
            let table_schema: StructType = get_delta_schema();
            let table_dir = tempfile::tempdir().unwrap();
            let table_path = table_dir.path();
            let config: HashMap<String, Option<String>> = vec![(
                "delta.dataSkippingNumIndexedCols".to_string(),
                Some("1".to_string()),
            )]
            .into_iter()
            .collect();

            let mut table = CreateBuilder::new()
                .with_location(table_path.to_str().unwrap())
                .with_table_name("test-table")
                .with_comment("A table for running tests")
                .with_columns(table_schema.fields().cloned())
                .with_configuration(config)
                .with_partition_columns(partition_cols)
                .await
                .unwrap();

            let mut writer = RecordBatchWriter::for_table(&table).unwrap();
            let file_schema =
                arrow_schema_without_partitions(&writer.arrow_schema(), partition_cols);
            let partitions =
                divide_by_partition_values(file_schema, partition_cols, &batch).unwrap();

            assert_eq!(partitions.len(), 1);
            assert_eq!(partitions[0].record_batch, batch);
            writer.write(batch).await.unwrap();
            writer.flush_and_commit(&mut table).await.unwrap();
            assert_eq!(table.version(), Some(1));
            let add_actions: Vec<_> = table
                .state()
                .unwrap()
                .snapshot()
                .file_views(&table.log_store, None)
                .try_collect()
                .await
                .unwrap();
            assert_eq!(add_actions.len(), 1);
            let expected_stats = "{\"numRecords\":11,\"minValues\":{\"id\":\"A\"},\"maxValues\":{\"id\":\"B\"},\"nullCount\":{\"id\":0}}";
            assert_eq!(
                expected_stats.parse::<serde_json::Value>().unwrap(),
                add_actions
                    .into_iter()
                    .next()
                    .unwrap()
                    .stats()
                    .unwrap()
                    .parse::<serde_json::Value>()
                    .unwrap()
            );
        }
    }
}
