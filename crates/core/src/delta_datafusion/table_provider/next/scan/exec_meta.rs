//! Metadata-only table scans for optimization.
//!
//! This module implements [`DeltaScanMetaExec`], which answers queries using only file
//! metadata and statistics, avoiding the cost of reading actual Parquet data files.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll};

use arrow::array::RecordBatch;
use arrow::compute::filter_record_batch;
use arrow::datatypes::SchemaRef;
use arrow_array::{BooleanArray, RecordBatchOptions};
use arrow_schema::{FieldRef, Fields, Schema};
use dashmap::DashMap;
use datafusion::common::config::ConfigOptions;
use datafusion::common::error::{DataFusionError, Result};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{HashMap, internal_datafusion_err, stats::Precision};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{
    Boundedness, CardinalityEffect, EmissionType, PlanProperties,
};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PhysicalExpr, ReplaceChildrenOptions, Statistics,
};
use delta_kernel::schema::{Schema as KernelSchema, SchemaRef as KernelSchemaRef};
use delta_kernel::{EvaluationHandler, ExpressionRef};
use futures::stream::Stream;
use itertools::Itertools as _;
use tracing::debug;

use crate::delta_datafusion::table_provider::next::KernelScanPlan;
use crate::kernel::ARROW_HANDLER;
use crate::kernel::arrow::engine_ext::ExpressionEvaluatorExt;

/// Optimized execution plan that uses only file metadata to answer queries.
///
/// This plan avoids reading Parquet data files by synthesizing results from file-level
/// metadata and statistics. It's automatically selected when possible for queries like:
///
/// - `SELECT COUNT(*) FROM table` - Uses row counts from file statistics
/// - `SELECT COUNT(*) FROM table WHERE partition_col = 'value'` - Counts matching files
/// - Queries projecting only partition columns with row count aggregates
///
/// # Benefits
///
/// - **Performance**: Orders of magnitude faster than reading data files
/// - **Cost**: Reduces I/O and compute for cloud storage scenarios
/// - **Scalability**: Handles large tables efficiently
///
/// # Limitations
///
/// Only works when:
/// - Query requires no actual column data (COUNT(*) or partition columns only)
/// - File statistics contain accurate row counts
/// - No deletion vectors affect the results (or they are accounted for)
#[derive(Clone, Debug)]
pub(crate) struct DeltaScanMetaExec {
    scan_plan: Arc<KernelScanPlan>,
    /// Execution plan yielding the raw data read from data files.
    input: Vec<VecDeque<(String, usize)>>,
    /// Transforms to be applied to data eminating from individual files
    transforms: Arc<HashMap<String, ExpressionRef>>,
    /// Deletion vectors for the table
    selection_vectors: Arc<DashMap<String, Vec<bool>>>,
    /// Public file paths keyed by compact scan file id.
    public_file_ids: Arc<super::PublicFileIdMap>,
    /// Execution metrics
    metrics: ExecutionPlanMetricsSet,
    /// Column name for the file id
    file_id_field: Option<FieldRef>,
    /// Maximum output rows per execution partition.
    fetch: Option<usize>,
    /// plan properties
    properties: Arc<PlanProperties>,
}

impl DisplayAs for DeltaScanMetaExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // TODO: actually implement formatting according to the type
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "DeltaScanMetaExec: file_id_column={}",
                    self.file_id_field
                        .as_ref()
                        .map(|f| f.name().to_owned())
                        .unwrap_or("<none>".to_string())
                )?;
                if let Some(fetch) = self.fetch {
                    write!(f, ", fetch={fetch}")?;
                }
                Ok(())
            }
        }
    }
}

impl DeltaScanMetaExec {
    fn output_schema(scan_plan: &KernelScanPlan) -> SchemaRef {
        // Row index projection requires row ordinals from each file. Planning
        // routes it to DeltaScanExec.
        debug_assert!(
            !scan_plan.contract.retain_row_index,
            "metadata scan cannot satisfy row index projection"
        );
        if scan_plan.contract.retain_file_id {
            Arc::clone(&scan_plan.contract.output_schema)
        } else {
            Arc::clone(&scan_plan.contract.result_schema)
        }
    }

    fn make_properties(scan_plan: &KernelScanPlan, partition_count: usize) -> PlanProperties {
        PlanProperties::new(
            EquivalenceProperties::new(Self::output_schema(scan_plan)),
            Partitioning::UnknownPartitioning(partition_count),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
    }

    pub(super) fn new(
        scan_plan: Arc<KernelScanPlan>,
        input: Vec<VecDeque<(String, usize)>>,
        transforms: Arc<HashMap<String, ExpressionRef>>,
        selection_vectors: Arc<DashMap<String, Vec<bool>>>,
        public_file_ids: Arc<super::PublicFileIdMap>,
        file_id_field: Option<FieldRef>,
        metrics: ExecutionPlanMetricsSet,
    ) -> Self {
        debug_assert_eq!(file_id_field.is_some(), scan_plan.contract.retain_file_id);
        let properties = Arc::new(Self::make_properties(scan_plan.as_ref(), input.len()));
        Self {
            scan_plan,
            input,
            transforms,
            selection_vectors,
            public_file_ids,
            metrics,
            file_id_field,
            fetch: None,
            properties,
        }
    }

    fn effective_row_count_for_file(&self, file_id: &str, row_count: usize) -> Result<usize> {
        if let Some(selection) = self.selection_vectors.get(file_id) {
            let (kept_rows, _) = effective_row_count(row_count, selection.value(), file_id)?;
            Ok(kept_rows)
        } else {
            Ok(row_count)
        }
    }

    fn exact_num_rows(&self, partition: Option<usize>) -> Result<usize> {
        match partition {
            Some(partition) => self.exact_num_rows_for_partition(partition),
            None => self
                .input
                .iter()
                .enumerate()
                .try_fold(0usize, |total, (partition, _)| {
                    let partition_rows = self.exact_num_rows_for_partition(partition)?;
                    total.checked_add(partition_rows).ok_or_else(|| {
                        DataFusionError::Execution(
                            "DeltaScanMetaExec exact row count overflow".to_string(),
                        )
                    })
                }),
        }
    }

    fn exact_num_rows_for_partition(&self, partition: usize) -> Result<usize> {
        let files = self.input.get(partition).ok_or_else(|| {
            DataFusionError::Plan(format!("DeltaScanMetaExec: invalid partition {partition}"))
        })?;

        let rows = files
            .iter()
            .try_fold(0usize, |total, (file_id, row_count)| {
                let file_rows = self.effective_row_count_for_file(file_id, *row_count)?;
                total.checked_add(file_rows).ok_or_else(|| {
                    DataFusionError::Execution(
                        "DeltaScanMetaExec exact row count overflow".to_string(),
                    )
                })
            })?;
        Ok(self.fetch.map_or(rows, |fetch| rows.min(fetch)))
    }
}

impl ExecutionPlan for DeltaScanMetaExec {
    fn name(&self) -> &'static str {
        "DeltaScanMetaExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan(
                "DeltaMetaScan does not support children".to_string(),
            ));
        }
        Ok(self.clone())
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        _: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let total_files = self.input.iter().map(|q| q.len()).sum::<usize>();
        let partition_size = total_files / target_partitions;
        if partition_size == 0 {
            return Ok(None);
        }
        let new_input: Vec<VecDeque<(String, usize)>> = self
            .input
            .iter()
            .flatten()
            .cloned()
            .chunks(partition_size)
            .into_iter()
            .map(|chunk| chunk.collect())
            .collect();
        let properties = Arc::new(Self::make_properties(
            self.scan_plan.as_ref(),
            new_input.len(),
        ));

        Ok(Some(Arc::new(Self {
            properties,
            input: new_input,
            ..self.clone()
        })))
    }

    fn execute(
        &self,
        partition: usize,
        task_ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.input.len() {
            return Err(DataFusionError::Plan(format!(
                "DeltaScanMetaExec: invalid partition {}",
                partition
            )));
        }
        Ok(Box::pin(DeltaScanMetaStream {
            scan_plan: Arc::clone(&self.scan_plan),
            input: self.input[partition].clone(),
            current: None,
            remaining: self.fetch,
            batch_size: task_ctx.session_config().batch_size(),
            baseline_metrics: BaselineMetrics::new(&self.metrics, partition),
            dv_short_mask_padded_files_total: MetricBuilder::new(&self.metrics)
                .counter("dv_short_mask_padded_files_total", partition),
            transforms: Arc::clone(&self.transforms),
            selection_vectors: Arc::clone(&self.selection_vectors),
            public_file_ids: Arc::clone(&self.public_file_ids),
            file_id_field: self.file_id_field.clone(),
            schema_adapter: super::SchemaAdapter::new(Arc::clone(
                &self.scan_plan.contract.result_schema,
            )),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        if self.fetch.is_some() {
            CardinalityEffect::LowerEqual
        } else {
            CardinalityEffect::Equal
        }
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self {
            fetch,
            ..self.clone()
        }))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // Metadata-only scans synthesize statistics from the Delta log, so the default
        // `child_stats_requests` (skip every child) is correct here.
        Ok(Arc::new(Statistics {
            num_rows: Precision::Exact(self.exact_num_rows(args.partition())?),
            total_byte_size: Precision::Absent,
            column_statistics: Statistics::unknown_column(self.schema().as_ref()),
        }))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        // TODO(roeap): this will likely not do much for column mapping enabled tables
        // since the default methods determines this based on existence of columns in child
        // schemas. In the case of column mapping all columns will have a different name.
        FilterDescription::from_children(parent_filters, &self.children())
    }

    fn apply_expressions(
        &self,
        _expr_rewriter: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<TreeNodeRecursion, DataFusionError>,
    ) -> Result<TreeNodeRecursion, DataFusionError> {
        Ok(TreeNodeRecursion::Continue)
    }
}

/// Upper bound on the bytes materialized into a single metadata batch.
///
/// Arrow string/binary arrays use 32-bit offsets and panic past ~2GiB, so
/// keep chunks well clear of that even accounting for downstream cast
/// overhead.
const MAX_META_BATCH_BYTES: usize = 512 * 1024 * 1024;

/// Rows per emitted batch: the session `batch_size`, reduced when a single
/// row's materialized bytes would push a full-width batch past
/// [`MAX_META_BATCH_BYTES`] (kept 4x clear of Arrow's ~2GiB 32-bit offset
/// limit). The `.max(1)` guarantees progress even for rows larger than the
/// whole cap; the inner `.max(1)` guards the division itself.
fn capped_chunk_rows(batch_size: usize, bytes_per_row: usize) -> usize {
    batch_size
        .min(MAX_META_BATCH_BYTES / bytes_per_row.max(1))
        .max(1)
}

static EMPTY_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| Arc::new(Schema::new(Fields::empty())));
static EMPTY_KERNEL_SCHEMA: LazyLock<KernelSchemaRef> =
    LazyLock::new(|| Arc::new(KernelSchema::try_new(vec![]).unwrap()));

/// Stream that generates RecordBatches from file metadata without reading data files.
///
/// Synthesizes logical table rows by:
///
/// 1. Creating empty batches with row counts from file statistics
/// 2. Applying deletion vectors to adjust row counts
/// 3. Evaluating partition value expressions to materialize columns
/// 4. Casting results to the expected logical schema
///
/// Each file is processed independently, producing a batch with the appropriate
/// number of rows but no actual column data (unless partition columns are requested).
struct DeltaScanMetaStream {
    scan_plan: Arc<KernelScanPlan>,
    /// Input stream yielding raw data read from data files.
    input: VecDeque<(String, usize)>,
    /// File currently split into bounded chunks: (file id, total rows, rows
    /// emitted, rows per chunk).
    current: Option<(String, usize, usize, usize)>,
    /// Rows still to emit after applying deletion vectors.
    remaining: Option<usize>,
    /// Maximum rows per emitted batch, from the session `batch_size`.
    batch_size: usize,
    /// Execution metrics
    baseline_metrics: BaselineMetrics,
    /// Count of file batches where short deletion-vector masks required padding.
    dv_short_mask_padded_files_total: Count,
    /// Transforms to be applied to data read from individual files
    transforms: Arc<HashMap<String, ExpressionRef>>,
    /// Selection vectors to be applied to data read from individual files
    selection_vectors: Arc<DashMap<String, Vec<bool>>>,
    /// Public file paths keyed by compact scan file id.
    public_file_ids: Arc<super::PublicFileIdMap>,
    /// Column name for the file id
    file_id_field: Option<FieldRef>,
    /// Cached schema adapter for efficient batch adaptation across batches
    schema_adapter: super::SchemaAdapter,
}

impl DeltaScanMetaStream {
    /// Evaluate the file's partition transform over `batch` without masking
    /// or finalizing, so callers can size chunks from a probe or project a
    /// row slice.
    fn evaluate_transform(&self, file_id: &str, batch: RecordBatch) -> Result<RecordBatch> {
        if self
            .scan_plan
            .scan
            .logical_schema()
            .fields()
            .next()
            .is_none()
        {
            // Empty projection: the kernel transform can't build a zero-field struct, keep as-is.
            Ok(batch)
        } else if let Some(transform) = self.transforms.get(file_id) {
            let evaluator = ARROW_HANDLER
                .new_expression_evaluator(
                    EMPTY_KERNEL_SCHEMA.clone(),
                    transform.clone(),
                    self.scan_plan.scan.logical_schema().clone().into(),
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            evaluator
                .evaluate_arrow(batch)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        } else {
            Ok(batch)
        }
    }

    /// Rows per emitted batch for one file: the session `batch_size`, reduced
    /// when a full-width batch of the materialized partition values would
    /// approach [`MAX_META_BATCH_BYTES`]. The reduction only binds for wide
    /// values at large configured batch sizes, since the per-row budget
    /// shrinks as `batch_size` grows. Probing one row measures the per-row
    /// bytes exactly because partition values repeat per row.
    fn chunk_rows_for_file(&self, file_id: &str, row_count: usize) -> Result<usize> {
        if let Some(selection) = self.selection_vectors.get(file_id) {
            let (_, padded_rows) = effective_row_count(row_count, selection.value(), file_id)?;
            if padded_rows > 0 {
                self.dv_short_mask_padded_files_total.add(1);
                debug!(
                    file_id = file_id,
                    mask_len = selection.len(),
                    row_count,
                    padded_rows,
                    "Padded short deletion-vector keep-mask in metadata scan"
                );
            }
        }
        if row_count == 0 {
            return Ok(0);
        }
        let probe = RecordBatch::try_new_with_options(
            EMPTY_SCHEMA.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )?;
        let probe = self.evaluate_transform(file_id, probe)?;
        let bytes_per_row = probe.get_array_memory_size().max(1);
        Ok(capped_chunk_rows(self.batch_size, bytes_per_row))
    }

    /// Project the `[offset, offset + len)` row slice of one file, masking,
    /// transforming, and finalizing exactly like a whole-file batch.
    fn batch_project_chunk(
        &mut self,
        file_id: &str,
        offset: usize,
        len: usize,
    ) -> Result<RecordBatch> {
        let _timer = self.baseline_metrics.elapsed_compute().timer();

        let batch = RecordBatch::try_new_with_options(
            EMPTY_SCHEMA.clone(),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(len)),
        )?;

        let batch = if let Some(selection) = self.selection_vectors.get(file_id) {
            let selection = selection.value();
            let start = offset.min(selection.len());
            let end = (offset + len).min(selection.len());
            // Mask length was validated for the whole file in
            // `chunk_rows_for_file`; the slice can only fall short here.
            let (batch, _) = apply_selection_vector(batch, &selection[start..end], file_id)?;
            batch
        } else {
            batch
        };

        let batch = match self.remaining {
            Some(remaining) if batch.num_rows() > remaining => batch.slice(0, remaining),
            _ => batch,
        };
        let result = self.evaluate_transform(file_id, batch)?;

        if let Some(file_id_field) = &self.file_id_field {
            let public_file_id = super::public_file_id(&self.public_file_ids, file_id)?;
            let file_id_array =
                super::file_id_array_for_value(file_id_field, public_file_id, result.num_rows())?;
            super::finalize_transformed_batch(
                result,
                &self.scan_plan,
                Some((file_id_array, file_id_field.clone())),
                &mut self.schema_adapter,
            )
        } else {
            super::finalize_transformed_batch(
                result,
                &self.scan_plan,
                None,
                &mut self.schema_adapter,
            )
        }
    }
}

fn apply_selection_vector(
    batch: RecordBatch,
    selection: &[bool],
    file_id: &str,
) -> Result<(RecordBatch, usize)> {
    let (_, n_rows_to_pad) = effective_row_count(batch.num_rows(), selection, file_id)?;
    // Delta Kernel may emit short keep-masks; missing trailing entries are
    // implicitly `true` (row is kept).
    let filter = BooleanArray::from_iter(
        selection
            .iter()
            .copied()
            .chain(std::iter::repeat_n(true, n_rows_to_pad)),
    );
    Ok((filter_record_batch(&batch, &filter)?, n_rows_to_pad))
}

fn effective_row_count(
    row_count: usize,
    selection: &[bool],
    file_id: &str,
) -> Result<(usize, usize)> {
    if selection.len() > row_count {
        return Err(internal_datafusion_err!(
            "Selection vector length ({}) exceeds row count ({}) for file '{}'. \
             This indicates a bug in deletion vector processing.",
            selection.len(),
            row_count,
            file_id
        ));
    }

    let n_rows_to_pad = row_count - selection.len();
    let kept_rows = selection.iter().filter(|keep| **keep).count() + n_rows_to_pad;
    Ok((kept_rows, n_rows_to_pad))
}

impl Stream for DeltaScanMetaStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Single-pass block, not a real loop: every path yields exactly one
        // poll result, and all exits funnel through `record_poll` below.
        let poll = 'poll: {
            if self.remaining == Some(0) {
                break 'poll Poll::Ready(None);
            }
            if self.current.is_none() {
                let Some((file_id, row_count)) = self.input.pop_front() else {
                    break 'poll Poll::Ready(None);
                };
                let chunk_rows = match self.chunk_rows_for_file(&file_id, row_count) {
                    Ok(chunk_rows) => chunk_rows,
                    Err(err) => break 'poll Poll::Ready(Some(Err(err))),
                };
                self.current = Some((file_id, row_count, 0, chunk_rows));
            }
            let Some((file_id, total_rows, offset, chunk_rows)) = self.current.clone() else {
                unreachable!("cursor is set just above");
            };
            let len = chunk_rows.min(total_rows.saturating_sub(offset));
            let batch = match self.batch_project_chunk(&file_id, offset, len) {
                Ok(batch) => batch,
                // Drop the file: the error is yielded once and the stream advances.
                Err(err) => {
                    self.current = None;
                    break 'poll Poll::Ready(Some(Err(err)));
                }
            };
            let emitted = offset + len;
            if let Some(remaining) = &mut self.remaining {
                *remaining -= batch.num_rows();
            }
            self.current = if emitted >= total_rows {
                None
            } else {
                Some((file_id, total_rows, emitted, chunk_rows))
            };
            Poll::Ready(Some(Ok(batch)))
        };
        self.baseline_metrics.record_poll(poll)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self.remaining {
            Some(0) => return (0, Some(0)),
            Some(_) => return (0, None),
            None => {}
        }
        // Lower bound: queued files plus the in-progress file, each yielding
        // at least one batch. A file may yield many chunks, so the total is
        // genuinely unknown upfront.
        (self.input.len() + usize::from(self.current.is_some()), None)
    }
}

impl RecordBatchStream for DeltaScanMetaStream {
    fn schema(&self) -> SchemaRef {
        DeltaScanMetaExec::output_schema(&self.scan_plan)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow::array::RecordBatch;
    use arrow_array::{Int64Array, RecordBatchOptions, StringArray};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use datafusion::{
        catalog::TableProvider,
        common::{stats::Precision, tree_node::TreeNode},
        physical_plan::collect_partitioned,
        physical_plan::displayable,
        physical_plan::statistics::StatisticsContext,
        prelude::{col, lit},
    };
    use delta_kernel::engine::arrow_conversion::TryIntoKernel as _;
    use futures::TryStreamExt as _;

    use super::*;
    use crate::{
        DeltaTable, assert_batches_sorted_eq,
        delta_datafusion::session::create_session,
        ensure_table_uri,
        protocol::SaveMode,
        test_utils::{TestResult, TestTables, open_fs_path},
    };

    const REPRO_PARTITION_COUNT: usize = 11;
    const REPRO_ROWS_PER_PARTITION: usize = 100;
    const REPRO_TOTAL_ROWS: usize = REPRO_PARTITION_COUNT * REPRO_ROWS_PER_PARTITION;
    const TWO_COMMIT_INITIAL_ROWS_PER_PARTITION: usize = 1;
    const TWO_COMMIT_APPEND_ROWS_PER_PARTITION: usize =
        REPRO_ROWS_PER_PARTITION - TWO_COMMIT_INITIAL_ROWS_PER_PARTITION;

    fn repro_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("part", DataType::Utf8, false),
        ]))
    }

    fn make_partition_batch(partition: usize, row_count: usize) -> RecordBatch {
        let start = (partition * REPRO_ROWS_PER_PARTITION) as i64;
        let ids = Int64Array::from_iter_values(start..start + row_count as i64);
        let part = format!("p{partition:02}");
        let parts = StringArray::from(vec![part; row_count]);
        RecordBatch::try_new(repro_schema(), vec![Arc::new(ids), Arc::new(parts)]).unwrap()
    }

    fn make_all_partitions_batch(start_round: usize, round_count: usize) -> RecordBatch {
        let rows = (start_round..start_round + round_count).flat_map(|round| {
            (0..REPRO_PARTITION_COUNT).map(move |partition| {
                let row_id = round * REPRO_PARTITION_COUNT + partition;
                (row_id as i64, format!("p{partition:02}"))
            })
        });
        let (ids, parts): (Vec<_>, Vec<_>) = rows.unzip();
        RecordBatch::try_new(
            repro_schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(parts)),
            ],
        )
        .unwrap()
    }

    async fn create_partitioned_repro_table() -> TestResult<(tempfile::TempDir, DeltaTable)> {
        let table_dir = tempfile::tempdir()?;
        let table_uri = ensure_table_uri(table_dir.path().to_str().unwrap())?;
        let table_schema: crate::kernel::StructType = repro_schema().try_into_kernel()?;

        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .create()
            .with_save_mode(SaveMode::Ignore)
            .with_columns(table_schema.fields().cloned())
            .with_partition_columns(vec!["part".to_string()])
            .await?;

        Ok((table_dir, table))
    }

    async fn write_single_file_per_partition_repro_table()
    -> TestResult<(tempfile::TempDir, DeltaTable)> {
        let (table_dir, mut table) = create_partitioned_repro_table().await?;
        for partition in 0..REPRO_PARTITION_COUNT {
            table = table
                .write(vec![make_partition_batch(
                    partition,
                    REPRO_ROWS_PER_PARTITION,
                )])
                .with_save_mode(SaveMode::Append)
                .await?;
        }
        Ok((table_dir, table))
    }

    async fn write_two_commit_two_files_per_partition_repro_table()
    -> TestResult<(tempfile::TempDir, DeltaTable)> {
        let (table_dir, table) = create_partitioned_repro_table().await?;
        let table = table
            .write(vec![make_all_partitions_batch(
                0,
                TWO_COMMIT_INITIAL_ROWS_PER_PARTITION,
            )])
            .with_save_mode(SaveMode::Append)
            .await?;
        let table = table
            .write(vec![make_all_partitions_batch(
                TWO_COMMIT_INITIAL_ROWS_PER_PARTITION,
                TWO_COMMIT_APPEND_ROWS_PER_PARTITION,
            )])
            .with_save_mode(SaveMode::Append)
            .await?;
        Ok((table_dir, table))
    }

    async fn add_file_diagnostics(table: &DeltaTable) -> TestResult<Vec<(String, Option<usize>)>> {
        let state = table.state()?;
        let log_store = table.log_store();
        Ok(state
            .snapshot()
            .file_views(log_store.as_ref(), None)
            .map_ok(|view| (view.path_raw().to_string(), view.num_records()))
            .try_collect()
            .await?)
    }

    async fn add_file_dv_diagnostics(
        table: &DeltaTable,
    ) -> TestResult<Vec<(String, Option<usize>, usize)>> {
        let state = table.state()?;
        let log_store = table.log_store();
        Ok(state
            .snapshot()
            .file_views(log_store.as_ref(), None)
            .map_ok(|view| {
                (
                    view.path_raw().to_string(),
                    view.num_records(),
                    view.deletion_vector_descriptor()
                        .map(|dv| dv.cardinality as usize)
                        .unwrap_or_default(),
                )
            })
            .try_collect()
            .await?)
    }

    fn format_add_file_diagnostics(files: &[(String, Option<usize>)]) -> String {
        files
            .iter()
            .map(|(path, num_records)| format!("{path} => numRecords={num_records:?}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn format_add_file_dv_diagnostics(files: &[(String, Option<usize>, usize)]) -> String {
        files
            .iter()
            .map(|(path, num_records, deleted_rows)| {
                format!("{path} => numRecords={num_records:?}, deletedRows={deleted_rows}")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn active_files_per_partition(files: &[(String, Option<usize>)]) -> BTreeMap<String, usize> {
        files.iter().fold(BTreeMap::new(), |mut counts, (path, _)| {
            let partition = path
                .split('/')
                .find(|segment| segment.starts_with("part="))
                .unwrap_or(path)
                .to_string();
            *counts.entry(partition).or_default() += 1;
            counts
        })
    }

    fn read_single_i64(batch: &RecordBatch, column_name: &str) -> i64 {
        batch
            .column_by_name(column_name)
            .unwrap_or_else(|| panic!("missing column '{column_name}'"))
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("column '{column_name}' was not Int64"))
            .value(0)
    }

    async fn assert_meta_only_count_results(
        provider: Arc<dyn TableProvider>,
        expected_row_count: usize,
        diagnostics: &str,
    ) -> TestResult {
        let session = Arc::new(create_session().into_inner());
        let empty_projection = vec![];
        let scan = provider
            .scan(&session.state(), Some(&empty_projection), &[], None)
            .await?;
        assert!(
            scan.downcast_ref::<DeltaScanMetaExec>().is_some(),
            "expected metadata-only scan\n{diagnostics}"
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(scan.as_ref(), &StatisticsArgs::new())?
                .num_rows,
            Precision::Exact(expected_row_count),
            "metadata-only scan reported the wrong row count\n{diagnostics}"
        );

        session
            .register_table("delta_table", Arc::clone(&provider))
            .unwrap();

        let sql_batches = session
            .sql("SELECT COUNT(*) AS row_count FROM delta_table")
            .await?
            .collect()
            .await?;
        let sql_count = read_single_i64(&sql_batches[0], "row_count");
        assert_eq!(
            sql_count, expected_row_count as i64,
            "SELECT COUNT(*) returned the wrong row count\n{diagnostics}"
        );

        let dataframe_count = session
            .sql("SELECT * FROM delta_table")
            .await?
            .count()
            .await?;
        assert_eq!(
            dataframe_count, expected_row_count,
            "DataFrame.count() returned the wrong row count\n{diagnostics}"
        );

        Ok(())
    }

    async fn assert_count_query_uses_placeholder_row_exec(
        provider: Arc<dyn TableProvider>,
        diagnostics: &str,
    ) -> TestResult {
        let session = Arc::new(create_session().into_inner());
        session.register_table("delta_table", provider).unwrap();

        let sql_plan = session
            .sql("SELECT COUNT(*) AS row_count FROM delta_table")
            .await?
            .create_physical_plan()
            .await?;
        let sql_plan_str = displayable(sql_plan.as_ref()).indent(true).to_string();
        assert!(
            sql_plan_str.contains("PlaceholderRowExec"),
            "expected COUNT(*) to optimize to PlaceholderRowExec\nPlan:\n{sql_plan_str}\n{diagnostics}"
        );

        Ok(())
    }

    #[test]
    fn test_apply_selection_vector_short_mask_pads_with_true() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(Fields::empty())),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(4)),
        )
        .unwrap();

        // Short masks are valid: missing trailing entries are implicitly true.
        let (filtered, padded_rows) =
            apply_selection_vector(batch, &[false, true], "file:///f.parquet").unwrap();
        assert_eq!(filtered.num_rows(), 3);
        assert_eq!(padded_rows, 2);
    }

    #[test]
    fn test_apply_selection_vector_no_padding_when_lengths_match() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(Fields::empty())),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .unwrap();

        let (filtered, padded_rows) =
            apply_selection_vector(batch, &[true, false], "file:///f.parquet").unwrap();
        assert_eq!(filtered.num_rows(), 1);
        assert_eq!(padded_rows, 0);
    }

    #[test]
    fn test_apply_selection_vector_longer_than_batch_errors() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(Fields::empty())),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .unwrap();

        let err = apply_selection_vector(batch, &[true, true, true], "file:///f.parquet")
            .expect_err("selection vector longer than row count must error");
        assert!(
            err.to_string().contains("Selection vector length"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_capped_chunk_rows() {
        // Narrow rows keep the full session batch size.
        assert_eq!(capped_chunk_rows(8192, 100), 8192);
        // Wide rows are capped before Arrow's i32 offsets can overflow:
        // 2048 * 262_144 == MAX_META_BATCH_BYTES < i32::MAX < 8192 * 262_144.
        assert_eq!(capped_chunk_rows(8192, 262_144), 2048);
        assert_eq!(capped_chunk_rows(8192, 300_000), 1789);
        // A row larger than the whole cap still makes progress one row at a time.
        assert_eq!(capped_chunk_rows(8192, MAX_META_BATCH_BYTES + 1), 1);
        assert_eq!(capped_chunk_rows(1, usize::MAX), 1);
    }

    /// A file with more rows than the session batch size must stream in
    /// bounded chunks instead of materializing one giant batch (#4727).
    ///
    /// NOTE: the partition value is deliberately short so the partition
    /// directory stays within Windows path limits. A small session batch
    /// size keeps this test fast: pre-fix code emits a single over-size
    /// batch and fails the per-batch assertion below. The byte-cap branch
    /// itself is pinned by `test_capped_chunk_rows`.
    #[tokio::test]
    async fn test_meta_scan_chunks_batches_within_session_batch_size() -> TestResult {
        use arrow::array::AsArray;
        use arrow_array::DictionaryArray;
        use arrow_array::types::UInt16Type;
        use datafusion::prelude::{SessionConfig, SessionContext};

        const VALUE_LEN: usize = 100;
        const VIRTUAL_ROWS: usize = 10_000;
        const BATCH_SIZE: usize = 100;

        let value = "x".repeat(VALUE_LEN);
        let (_dir, mut table) = create_partitioned_repro_table().await?;
        let batch = RecordBatch::try_new(
            repro_schema(),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2])),
                Arc::new(StringArray::from(vec![value.as_str(); 3])),
            ],
        )?;
        table = table
            .write(vec![batch])
            .with_save_mode(SaveMode::Append)
            .await?;

        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());
        let part_idx = provider.schema().index_of("part")?;
        let scan = provider
            .scan(&session.state(), Some(&vec![part_idx]), &[], None)
            .await?;
        let mut exec = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan")
            .clone();

        // Pretend the single file holds far more rows than its stats claim.
        let mut file_count = 0;
        for queue in exec.input.iter_mut() {
            for (_, row_count) in queue.iter_mut() {
                *row_count = VIRTUAL_ROWS;
                file_count += 1;
            }
        }
        assert_eq!(file_count, 1, "expected a single file in the repro table");

        // Execute with a small batch size so chunking is exercised without
        // materializing millions of rows. `batch_size` is read at execute
        // time from the task context, so the scan above can use the default
        // session untouched.
        let exec_session =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(BATCH_SIZE));
        let stream = exec.execute(0, exec_session.task_ctx())?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        assert!(
            !batches.is_empty(),
            "expected at least one batch for a non-empty file"
        );
        assert!(
            batches.iter().all(|b| b.num_rows() <= BATCH_SIZE),
            "every batch must fit the session batch size"
        );
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            VIRTUAL_ROWS
        );
        for batch in &batches {
            let parts = batch.column_by_name("part").expect("part column");
            // Partition columns are dictionary wrapped; every key must point
            // at the single repeated value.
            let dict = parts
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .expect("partition dictionaries use UInt16 keys");
            assert!(dict.keys().iter().flatten().all(|k| k == 0));
            let values = dict.values();
            let first = match values.data_type() {
                DataType::Utf8 => values.as_string::<i32>().value(0).to_owned(),
                DataType::LargeUtf8 => values.as_string::<i64>().value(0).to_owned(),
                DataType::Utf8View => values.as_string_view().value(0).to_owned(),
                other => panic!("unexpected dictionary value type: {other:?}"),
            };
            assert_eq!(first, value);
        }

        Ok(())
    }

    /// Chunk lengths must account for deletion-vector keep-masks: each
    /// emitted batch holds exactly the kept rows of its
    /// `[offset, offset + len)` file slice (short masks pad with kept rows),
    /// and the batches sum to the file's kept total.
    ///
    /// NOTE: the repro partition value is uniform, so this pins lengths and
    /// totals only; which-rows correctness rests on the
    /// `test_apply_selection_vector_*` unit tests.
    #[tokio::test]
    async fn test_meta_scan_chunk_lengths_with_selection_vectors() -> TestResult {
        use datafusion::prelude::{SessionConfig, SessionContext};

        const VALUE_LEN: usize = 100;
        const ROWS: usize = 10;
        const BATCH_SIZE: usize = 3;
        // 8-entry mask over 10 rows: 6 kept + 2 implicitly-kept pad rows.
        const MASK: &[bool] = &[true, true, false, true, true, true, false, true];
        // Per-chunk kept rows for slices (0,3), (3,3), (6,3), (9,1).
        const EXPECTED_LENGTHS: &[usize] = &[2, 3, 2, 1];

        let value = "x".repeat(VALUE_LEN);
        let (_dir, mut table) = create_partitioned_repro_table().await?;
        let batch = RecordBatch::try_new(
            repro_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..ROWS as i64)),
                Arc::new(StringArray::from(vec![value.as_str(); ROWS])),
            ],
        )?;
        table = table
            .write(vec![batch])
            .with_save_mode(SaveMode::Append)
            .await?;

        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());
        let part_idx = provider.schema().index_of("part")?;
        let scan = provider
            .scan(&session.state(), Some(&vec![part_idx]), &[], None)
            .await?;
        let exec = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan")
            .clone();

        // Mask the single file's real rows with a short keep-mask.
        assert_eq!(exec.input.len(), 1, "expected a single exec partition");
        assert_eq!(exec.input[0].len(), 1, "expected a single file");
        let (file_id, row_count) = exec.input[0][0].clone();
        assert_eq!(row_count, ROWS, "expected real row count, no override");
        exec.selection_vectors.insert(file_id, MASK.to_vec());

        let exec_session =
            SessionContext::new_with_config(SessionConfig::new().with_batch_size(BATCH_SIZE));
        let stream = exec.execute(0, exec_session.task_ctx())?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            EXPECTED_LENGTHS,
            "each chunk must emit exactly its slice's kept rows"
        );
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            8,
            "chunks must sum to the mask's kept total (6 kept + 2 padded)"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_scan_limit_sql() -> TestResult {
        use datafusion::prelude::{SessionConfig, SessionContext};

        let (_dir, table) = create_partitioned_repro_table().await?;
        let table = table
            .write(vec![make_partition_batch(0, 3), make_partition_batch(1, 3)])
            .await?;
        let provider = table.table_provider().await?;

        for partitions in [1, 2] {
            let session = SessionContext::new_with_config(
                SessionConfig::new()
                    .with_target_partitions(partitions)
                    .with_batch_size(2),
            );
            session.register_table("delta_table", Arc::clone(&provider))?;
            for (clause, expected) in [("LIMIT 4", 4), ("LIMIT 5 OFFSET 2", 4)] {
                let plan = session
                    .sql(&format!("SELECT part FROM delta_table {clause}"))
                    .await?
                    .create_physical_plan()
                    .await?;
                let plan_str = displayable(plan.as_ref()).indent(true).to_string();
                let has_expected_scan = plan.exists(|node| {
                    Ok(node
                        .downcast_ref::<DeltaScanMetaExec>()
                        .is_some_and(|exec| {
                            exec.input.len() == partitions
                                && (clause != "LIMIT 4" || exec.fetch() == Some(4))
                        }))
                })?;
                let batches = datafusion::physical_plan::collect(plan, session.task_ctx()).await?;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected,
                    "{clause}, target_partitions={partitions}\n{plan_str}"
                );
                assert!(has_expected_scan, "{plan_str}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_meta_scan_limit_execution_and_statistics() -> TestResult {
        use datafusion::prelude::{SessionConfig, SessionContext};

        let (_dir, table) = create_partitioned_repro_table().await?;
        let table = table
            .write((0..4).map(|part| make_partition_batch(part, 5)))
            .await?;
        let provider = table.table_provider().await?;
        let session = SessionContext::new_with_config(SessionConfig::new().with_batch_size(3));
        let part_idx = provider.schema().index_of("part")?;
        let scan = provider
            .scan(&session.state(), Some(&vec![part_idx]), &[], None)
            .await?;
        let exec = scan.downcast_ref::<DeltaScanMetaExec>().unwrap();
        assert_eq!(exec.input[0].len(), 4);
        for (file_id, _) in &exec.input[0] {
            // Two kept rows per file, including the implicit trailing keep bit.
            exec.selection_vectors
                .insert(file_id.clone(), vec![false, false, false, true]);
        }

        for partitions in [1, 2] {
            for fetch in [None, Some(0), Some(1), Some(3), Some(20)] {
                let limited = exec
                    .with_fetch(fetch)
                    .expect("metadata scan supports fetch");
                let limited = limited
                    .repartitioned(partitions, &ConfigOptions::default())?
                    .unwrap();
                assert_eq!(limited.fetch(), fetch);
                let expected = fetch.unwrap_or(8).min(8 / partitions);
                let stats = StatisticsContext::new();
                for partition in 0..partitions {
                    assert_eq!(
                        stats
                            .compute(
                                limited.as_ref(),
                                &StatisticsArgs::new().with_partition(Some(partition)),
                            )?
                            .num_rows,
                        Precision::Exact(expected)
                    );
                    let mut stream = limited.execute(partition, session.task_ctx())?;
                    let (min_batches, max_batches) = stream.size_hint();
                    let mut batch_count = 0;
                    let mut rows = 0;
                    while let Some(batch) = stream.try_next().await? {
                        batch_count += 1;
                        rows += batch.num_rows();
                    }
                    assert!(min_batches <= batch_count);
                    assert!(max_batches.is_none_or(|max| batch_count <= max));
                    assert_eq!(rows, expected, "fetch={fetch:?}, partition={partition}");
                }
                assert_eq!(
                    stats
                        .compute(limited.as_ref(), &StatisticsArgs::new())?
                        .num_rows,
                    Precision::Exact(expected * partitions)
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());

        let scan = provider
            .scan(
                &session.state(),
                Some(&vec![]),
                &[col("letter").eq(lit("b"))],
                None,
            )
            .await?;

        let downcast = scan.downcast_ref::<DeltaScanMetaExec>();
        assert!(downcast.is_some());

        session.register_table("delta_table", provider).unwrap();

        let df = session
            .sql("SELECT COUNT(*) as count FROM delta_table WHERE letter = 'b'")
            .await
            .unwrap();
        let batches = df.collect().await?;
        let expected = vec![
            "+-------+",
            "| count |",
            "+-------+",
            "| 1     |",
            "+-------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        let df = session
            .sql("SELECT COUNT(*) as count FROM delta_table")
            .await
            .unwrap();
        let batches = df.collect().await?;
        let expected = vec![
            "+-------+",
            "| count |",
            "+-------+",
            "| 2     |",
            "+-------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan_with_projection() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());

        let idx = provider.schema().index_of("data").unwrap();

        let scan = provider
            .scan(
                &session.state(),
                Some(&vec![idx]),
                &[col("letter").eq(lit("b"))],
                None,
            )
            .await?;

        let downcast = scan.downcast_ref::<DeltaScanMetaExec>();
        assert!(downcast.is_some());

        let expected = vec![
            "+----------+",
            "| data     |",
            "+----------+",
            "| f09f9888 |",
            "+----------+",
        ];

        let data = collect_partitioned(scan, session.task_ctx())
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_batches_sorted_eq!(&expected, &data);

        session.register_table("delta_table", provider).unwrap();
        let df = session
            .sql("SELECT data FROM delta_table WHERE letter = 'b'")
            .await
            .unwrap();
        let batches = df.collect().await?;
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan_with_file_id() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = Arc::new(create_session().into_inner());

        session
            .register_table("delta_table", provider.clone())
            .unwrap();

        // Use COUNT(*) query which can be satisfied with metadata only
        let df = session
            .sql("SELECT COUNT(*) as count, file_id FROM delta_table WHERE letter = 'b' GROUP BY file_id")
            .await
            .unwrap();
        let plan = df.clone().create_physical_plan().await?;

        // The plan should contain a DeltaScanMetaExec somewhere in the tree
        let plan_str = format!("{:?}", plan);
        assert!(plan_str.contains("DeltaScanMetaExec"));

        let batches = df.collect().await?;
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].num_columns(), 2);

        // Verify that file_id column is present
        assert!(batches[0].schema().column_with_name("file_id").is_some());

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan_with_file_id_count_all() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = Arc::new(create_session().into_inner());

        session.register_table("delta_table", provider).unwrap();

        // Query that groups by file_id to verify each file's contribution
        let df = session
            .sql("SELECT file_id, COUNT(*) as count FROM delta_table GROUP BY file_id ORDER BY file_id")
            .await
            .unwrap();
        let batches = df.collect().await?;

        // Should have 2 groups (one for each file)
        assert_eq!(batches[0].num_rows(), 2);
        assert_eq!(batches[0].num_columns(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan_with_file_id_projection() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = Arc::new(create_session().into_inner());

        // Select only data and file_id columns
        let data_idx = provider.schema().index_of("data").unwrap();
        let file_id_idx = provider.schema().index_of("file_id").unwrap();

        let scan = provider
            .scan(
                &session.state(),
                Some(&vec![data_idx, file_id_idx]),
                &[col("letter").eq(lit("b"))],
                None,
            )
            .await?;

        let downcast = scan.downcast_ref::<DeltaScanMetaExec>();
        assert!(downcast.is_some());

        let data = collect_partitioned(scan, session.task_ctx())
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        // Should have 2 columns: data and file_id
        assert_eq!(data[0].num_columns(), 2);
        assert!(data[0].schema().column_with_name("data").is_some());
        assert!(data[0].schema().column_with_name("file_id").is_some());

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_scan_excludes_unprojected_file_id_from_reported_schema() -> TestResult {
        let table = open_fs_path("../test/tests/data/multi_partitioned");
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = Arc::new(create_session().into_inner());
        let data_idx = provider.schema().index_of("data").unwrap();

        let scan = provider
            .scan(&session.state(), Some(&vec![data_idx]), &[], None)
            .await?;
        let downcast = scan.downcast_ref::<DeltaScanMetaExec>();
        assert!(downcast.is_some());
        assert_eq!(
            scan.schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect_vec(),
            vec!["data"]
        );
        Ok(())
    }

    /// Collect a scan and return `(id, part bits)` pairs, sorted, with `id` absent when the
    /// scan did not project it.
    async fn collect_id_and_part_bits(
        scan: Arc<dyn ExecutionPlan>,
        session: &datafusion::prelude::SessionContext,
    ) -> TestResult<Vec<(Option<i64>, u64)>> {
        let batches = collect_partitioned(scan, session.task_ctx()).await?;
        let mut rows = Vec::new();
        for batch in batches.into_iter().flatten() {
            let part = arrow::compute::cast(
                batch.column_by_name("part").expect("part column"),
                &DataType::Float64,
            )?;
            let part = part
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .expect("Float64 part column");
            let ids = batch
                .column_by_name("id")
                .map(|ids| arrow::compute::cast(ids, &DataType::Int64))
                .transpose()?;
            let ids = ids
                .as_ref()
                .map(|ids| ids.as_any().downcast_ref::<Int64Array>().expect("Int64 id"));
            for row in 0..batch.num_rows() {
                rows.push((ids.map(|ids| ids.value(row)), part.value(row).to_bits()));
            }
        }
        rows.sort();
        Ok(rows)
    }

    /// `inf`, `-inf` and `NaN` partition values serialize to the same JSON (`null`), so the
    /// per-file transform interning in `replay_files` must not let one file materialize
    /// another file's value, on either the metadata-only or the Parquet scan path.
    #[tokio::test]
    async fn test_scans_keep_non_finite_double_partition_values_apart() -> TestResult {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("part", DataType::Float64, true),
        ]));
        let values = [
            (1_i64, f64::INFINITY),
            (2, f64::NEG_INFINITY),
            (3, f64::NAN),
        ];

        let table_dir = tempfile::tempdir()?;
        let table_uri = ensure_table_uri(table_dir.path().to_str().unwrap())?;
        let table_schema: crate::kernel::StructType = schema.clone().try_into_kernel()?;
        let mut table = DeltaTable::try_from_url(table_uri)
            .await?
            .create()
            .with_save_mode(SaveMode::Ignore)
            .with_columns(table_schema.fields().cloned())
            .with_partition_columns(vec!["part".to_string()])
            .await?;
        for (id, value) in values {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![id])),
                    Arc::new(arrow_array::Float64Array::from(vec![value])),
                ],
            )?;
            table = table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await?;
        }

        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());
        let id_idx = provider.schema().index_of("id")?;
        let part_idx = provider.schema().index_of("part")?;

        let mut expected_parts = values
            .iter()
            .map(|(_, value)| (None, value.to_bits()))
            .collect::<Vec<_>>();
        expected_parts.sort();
        let meta_scan = provider
            .scan(&session.state(), Some(&vec![part_idx]), &[], None)
            .await?;
        assert!(
            meta_scan.downcast_ref::<DeltaScanMetaExec>().is_some(),
            "a partition-only projection should use the metadata-only scan"
        );
        assert_eq!(
            collect_id_and_part_bits(meta_scan, &session).await?,
            expected_parts
        );

        let mut expected_rows = values
            .iter()
            .map(|(id, value)| (Some(*id), value.to_bits()))
            .collect::<Vec<_>>();
        expected_rows.sort();
        let parquet_scan = provider
            .scan(&session.state(), Some(&vec![id_idx, part_idx]), &[], None)
            .await?;
        assert!(
            parquet_scan.downcast_ref::<DeltaScanMetaExec>().is_none(),
            "projecting a data column should read the Parquet files"
        );
        assert_eq!(
            collect_id_and_part_bits(parquet_scan, &session).await?,
            expected_rows
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_count_on_partitioned_written_table_counts_rows_not_files() -> TestResult
    {
        let (_table_dir, table) = write_single_file_per_partition_repro_table().await?;
        let add_files = add_file_diagnostics(&table).await?;
        let add_file_diag = format_add_file_diagnostics(&add_files);
        let total_num_records: usize = add_files
            .iter()
            .map(|(_, rows)| rows.unwrap_or_default())
            .sum();

        assert_eq!(
            add_files.len(),
            REPRO_PARTITION_COUNT,
            "expected one active Add file per partition\n{add_file_diag}"
        );
        assert!(
            add_files.iter().all(|(_, rows)| rows.is_some()),
            "expected numRecords stats on every Add file\n{add_file_diag}"
        );
        assert_eq!(
            total_num_records, REPRO_TOTAL_ROWS,
            "expected Add file numRecords to sum to the written row count\n{add_file_diag}"
        );

        let provider = table.table_provider().await?;
        assert_meta_only_count_results(provider, REPRO_TOTAL_ROWS, &add_file_diag).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_count_on_two_commit_partitioned_table_uses_placeholder_row_exec()
    -> TestResult {
        let (_table_dir, table) = write_two_commit_two_files_per_partition_repro_table().await?;
        let add_files = add_file_diagnostics(&table).await?;
        let add_file_diag = format_add_file_diagnostics(&add_files);
        let total_num_records: usize = add_files
            .iter()
            .map(|(_, rows)| rows.unwrap_or_default())
            .sum();
        let files_per_partition = active_files_per_partition(&add_files);

        assert_eq!(
            add_files.len(),
            REPRO_PARTITION_COUNT * 2,
            "expected two active Add files per partition across two commits\n{add_file_diag}"
        );
        assert!(
            files_per_partition.values().all(|count| *count == 2),
            "expected exactly two active files per partition\n{files_per_partition:#?}\n{add_file_diag}"
        );
        assert!(
            add_files.iter().all(|(_, rows)| rows.is_some()),
            "expected numRecords stats on every Add file\n{add_file_diag}"
        );
        assert_eq!(
            total_num_records, REPRO_TOTAL_ROWS,
            "expected Add file numRecords to sum to 1100\n{add_file_diag}"
        );

        let provider = table.table_provider().await?;
        assert_count_query_uses_placeholder_row_exec(Arc::clone(&provider), &add_file_diag).await?;
        assert_meta_only_count_results(provider, REPRO_TOTAL_ROWS, &add_file_diag).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_meta_only_count_on_table_with_deletion_vectors_uses_exact_stats() -> TestResult {
        let table = TestTables::WithDvSmall.table_builder()?.load().await?;
        let add_files = add_file_dv_diagnostics(&table).await?;
        let add_file_diag = format_add_file_dv_diagnostics(&add_files);

        assert!(
            add_files.iter().all(|(_, rows, _)| rows.is_some()),
            "expected numRecords stats on every Add file\n{add_file_diag}"
        );
        assert!(
            add_files
                .iter()
                .any(|(_, _, deleted_rows)| *deleted_rows > 0),
            "expected at least one file with deleted rows\n{add_file_diag}"
        );

        let expected_effective_rows: usize = add_files
            .iter()
            .map(|(_, rows, deleted_rows)| {
                rows.unwrap_or_default()
                    .checked_sub(*deleted_rows)
                    .expect("deletion vector cardinality must not exceed numRecords")
            })
            .sum();

        let provider = table.table_provider().await?;
        assert_meta_only_count_results(provider, expected_effective_rows, &add_file_diag).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_partition_statistics_reports_exact_rows_per_exec_partition_after_repartition()
    -> TestResult {
        let (_table_dir, table) = write_single_file_per_partition_repro_table().await?;
        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());
        let empty_projection = vec![];
        let scan = provider
            .scan(&session.state(), Some(&empty_projection), &[], None)
            .await?;
        let template = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan");

        let selection_vectors: Arc<DashMap<String, Vec<bool>>> = Arc::new(DashMap::new());
        selection_vectors.insert("f2".to_string(), vec![true, false, true, false]);
        let public_file_ids = Arc::new(
            [
                ("f1".to_string(), "f1".to_string()),
                ("f2".to_string(), "f2".to_string()),
                ("f3".to_string(), "f3".to_string()),
                ("f4".to_string(), "f4".to_string()),
            ]
            .into_iter()
            .collect(),
        );

        let exec = DeltaScanMetaExec::new(
            Arc::clone(&template.scan_plan),
            vec![VecDeque::from([
                ("f1".to_string(), 10usize),
                ("f2".to_string(), 4usize),
                ("f3".to_string(), 6usize),
                ("f4".to_string(), 2usize),
            ])],
            Arc::clone(&template.transforms),
            selection_vectors,
            public_file_ids,
            template.file_id_field.clone(),
            ExecutionPlanMetricsSet::new(),
        );

        let repartitioned = exec
            .repartitioned(2, &ConfigOptions::default())?
            .expect("expected repartitioned metadata scan");
        assert_eq!(
            repartitioned
                .properties()
                .output_partitioning()
                .partition_count(),
            2
        );

        let repartitioned = repartitioned
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected repartitioned DeltaScanMetaExec");
        assert_eq!(repartitioned.input.len(), 2);
        assert_eq!(
            StatisticsContext::new()
                .compute(
                    repartitioned,
                    &StatisticsArgs::new().with_partition(Some(0))
                )?
                .num_rows,
            Precision::Exact(12)
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(
                    repartitioned,
                    &StatisticsArgs::new().with_partition(Some(1))
                )?
                .num_rows,
            Precision::Exact(8)
        );
        assert_eq!(
            StatisticsContext::new()
                .compute(repartitioned, &StatisticsArgs::new())?
                .num_rows,
            Precision::Exact(20)
        );

        Ok(())
    }

    // ------------------------------------------------------------------
    // Deletion-vector metadata-scan regression checks
    // ------------------------------------------------------------------

    /// Return the number of files carrying a deletion vector and the total
    /// logical mask entry count across those selection vectors.
    fn dv_selection_vector_entry_counts(exec: &DeltaScanMetaExec) -> (usize, usize) {
        let total_mask_entries: usize = exec
            .selection_vectors
            .iter()
            .map(|entry| entry.value().len())
            .sum();
        let dv_count = exec.selection_vectors.len();
        (dv_count, total_mask_entries)
    }

    fn short_mask_padded_files_count(exec: &DeltaScanMetaExec) -> Option<usize> {
        let metrics = exec.metrics()?;
        metrics
            .sum_by_name("dv_short_mask_padded_files_total")
            .map(|value| value.as_usize())
    }

    #[tokio::test]
    async fn test_dv_metadata_scan_populates_selection_vectors() -> TestResult {
        let table = TestTables::WithDvSmall.table_builder()?.load().await?;
        let provider = table.table_provider().await?;
        let session = Arc::new(create_session().into_inner());
        let scan = provider
            .scan(&session.state(), Some(&vec![]), &[], None)
            .await?;
        let exec = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan with DVs")
            .clone();

        let (dv_count, total_mask_entries) = dv_selection_vector_entry_counts(&exec);

        assert!(
            dv_count > 0,
            "expected at least one file with a deletion vector, got {dv_count}"
        );
        assert!(
            total_mask_entries > 0,
            "expected non-zero DV selection-vector entries, got {total_mask_entries}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dv_short_mask_counter_stays_zero_for_full_length_mask() -> TestResult {
        // The dv_short_mask_padded_files_total counter is registered when
        // DeltaScanMetaStream::new runs. WithDvSmall has a full-length mask so
        // padded_rows stays 0 and the counter must remain at 0.
        let table = TestTables::WithDvSmall.table_builder()?.load().await?;
        let provider = table.table_provider().await?;
        let session = create_session();
        let state = session.state();
        let scan = provider.scan(&state, Some(&vec![]), &[], None).await?;
        let exec = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan with DVs")
            .clone();

        let task_ctx = state.task_ctx();
        let stream = exec.execute(0, task_ctx)?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        assert_eq!(batches.len(), 1, "expected one batch from WithDvSmall");
        let row_count = batches.iter().map(|b| b.num_rows()).sum::<usize>();
        assert_eq!(row_count, 8, "WithDvSmall: 10 rows minus 2 deleted = 8");

        assert_eq!(
            short_mask_padded_files_count(&exec),
            Some(0),
            "full-length mask should register dv_short_mask_padded_files_total at 0"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_dv_short_mask_counter_increments_for_short_mask() -> TestResult {
        let table = TestTables::WithDvSmall.table_builder()?.load().await?;
        let provider = table.table_provider().await?;
        let session = create_session();
        let state = session.state();
        let scan = provider.scan(&state, Some(&vec![]), &[], None).await?;
        let exec = scan
            .downcast_ref::<DeltaScanMetaExec>()
            .expect("expected metadata-only scan with DVs")
            .clone();

        // Truncate the selection vector shorter than the 10-row file so
        // apply_selection_vector must pad the trailing rows as kept.
        for mut entry in exec.selection_vectors.iter_mut() {
            *entry.value_mut() = vec![false, true];
        }

        let task_ctx = state.task_ctx();
        let stream = exec.execute(0, task_ctx)?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        assert_eq!(batches.len(), 1);
        let row_count: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            row_count, 9,
            "10 rows with short mask [false, true] padded with 8 trues = 9 kept rows"
        );

        assert_eq!(
            short_mask_padded_files_count(&exec),
            Some(1),
            "short mask must increment dv_short_mask_padded_files_total to 1"
        );

        Ok(())
    }
}
