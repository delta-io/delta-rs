//! Optimize a Delta Table
//!
//! Perform bin-packing on a Delta Table which merges small files into a large
//! file. Bin-packing reduces the number of API calls required for read
//! operations.
//!
//! Optimize will fail if a concurrent write operation removes files from the
//! table (such as in an overwrite). It will always succeed if concurrent writers
//! are only appending.
//!
//! Optimize increments the table's version and creates remove actions for
//! optimized files. Optimize does not delete files from storage. To delete
//! files that were removed, call `vacuum` on [`DeltaTable`].
//!
//! See [`OptimizeBuilder`] for configuration.
//!
//! # Example
//! ```rust ignore
//! let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
//! let (table, metrics) = OptimizeBuilder::new(table.object_store(), table.state).await?;
//! ````

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::execution::context::{SessionContext, SessionState};
use delta_kernel::expressions::Scalar;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{Future, StreamExt, TryFutureExt, TryStreamExt};
use indexmap::IndexMap;
use itertools::Itertools;

use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};
use tracing::*;

use crate::datafile::DeltaWriterProperties;
use crate::datafile::properties::OPTIMIZE_PARQUET_PROPERTIES;
use crate::datafile::writer::{
    ArrowWriterOptions, PartitionWriter, PartitionWriterConfig, UploadBudget, random_prefix,
};
use crate::delta_datafusion::ColumnMappingState;
use crate::delta_datafusion::{
    DeltaScanConfig, DeltaScanNext, SessionFallbackPolicy, SessionResolveContext,
    create_session_state_with_spill_config, resolve_session_state, update_datafusion_session,
};
use crate::errors::{DeltaResult, DeltaTableError};
use crate::kernel::transaction::{CommitBuilder, CommitProperties, DEFAULT_RETRIES, PROTOCOL};
use crate::kernel::{Action, Add, DataType, PartitionsExt, Remove, Snapshot, StructType, Version};
use crate::kernel::{LogicalFileView, resolve_snapshot};
use crate::logstore::with_operation;
use crate::logstore::{LogStore, LogStoreRef, ObjectStoreRef};
use crate::protocol::DeltaOperation;
use crate::protocol::checkpoints::catalog_managed_maintenance_error;
use crate::table::config::TablePropertiesExt as _;
use crate::table::state::DeltaTableState;
use crate::writer::utils::arrow_schema_without_partitions;
use crate::{
    DeltaTable, FilterLiteral, ObjectMeta, conjunction_to_kernel_predicate,
    literal_to_predicate_string,
};

/// Planner used by optimize.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum PlannerStrategy {
    /// Older metrics with no planner field.
    #[default]
    UnknownLegacy,
    /// Compact planner.
    PreserveLocality,
    /// Z order planner.
    ZOrder,
}

/// Metrics from Optimize
#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "MetricsSerde")]
pub struct Metrics {
    /// Number of optimized files added
    pub num_files_added: u64,
    /// Number of unoptimized files removed
    pub num_files_removed: u64,
    /// Detailed metrics for the add operation
    #[serde(
        serialize_with = "serialize_metric_details",
        deserialize_with = "deserialize_metric_details"
    )]
    pub files_added: MetricDetails,
    /// Detailed metrics for the remove operation
    #[serde(
        serialize_with = "serialize_metric_details",
        deserialize_with = "deserialize_metric_details"
    )]
    pub files_removed: MetricDetails,
    /// Number of partitions that had at least one file optimized
    pub partitions_optimized: u64,
    /// The number of batches written
    pub num_batches: u64,
    /// How many files were considered during optimization. Not every file considered is optimized
    pub total_considered_files: usize,
    /// How many files were considered for optimization but were skipped
    pub total_files_skipped: usize,
    /// Compatibility field for `preserved_stable_order`
    pub preserve_insertion_order: bool,
    /// Planner used for this run
    pub planner_strategy: PlannerStrategy,
    /// True when file order is kept within a partition
    pub preserved_stable_order: bool,
    /// Largest count of adjacent input files in one bin
    pub max_bin_span_files: usize,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MetricsSerde {
    num_files_added: u64,
    num_files_removed: u64,
    #[serde(deserialize_with = "deserialize_metric_details")]
    files_added: MetricDetails,
    #[serde(deserialize_with = "deserialize_metric_details")]
    files_removed: MetricDetails,
    partitions_optimized: u64,
    num_batches: u64,
    total_considered_files: usize,
    total_files_skipped: usize,
    #[serde(default)]
    preserve_insertion_order: Option<bool>,
    #[serde(default)]
    planner_strategy: PlannerStrategy,
    #[serde(default)]
    preserved_stable_order: Option<bool>,
    #[serde(default)]
    max_bin_span_files: usize,
}

impl From<MetricsSerde> for Metrics {
    fn from(value: MetricsSerde) -> Self {
        let preserve_insertion_order = value
            .preserve_insertion_order
            .or(value.preserved_stable_order)
            .unwrap_or(false);
        let preserved_stable_order = value.preserved_stable_order.unwrap_or(false);

        Self {
            num_files_added: value.num_files_added,
            num_files_removed: value.num_files_removed,
            files_added: value.files_added,
            files_removed: value.files_removed,
            partitions_optimized: value.partitions_optimized,
            num_batches: value.num_batches,
            total_considered_files: value.total_considered_files,
            total_files_skipped: value.total_files_skipped,
            preserve_insertion_order,
            planner_strategy: value.planner_strategy,
            preserved_stable_order,
            max_bin_span_files: value.max_bin_span_files,
        }
    }
}

// Custom serialization function that serializes metric details as a string
fn serialize_metric_details<S>(value: &MetricDetails, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&value.to_string())
}

// Custom deserialization that parses a JSON string into MetricDetails
fn deserialize_metric_details<'de, D>(deserializer: D) -> Result<MetricDetails, D::Error>
where
    D: Deserializer<'de>,
{
    let s: String = Deserialize::deserialize(deserializer)?;
    serde_json::from_str(&s).map_err(DeError::custom)
}

/// Statistics on files for a particular operation
/// Operation can be remove or add
#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricDetails {
    /// Average file size of a operation
    pub avg: f64,
    /// Maximum file size of a operation
    pub max: i64,
    /// Minimum file size of a operation
    pub min: i64,
    /// Number of files encountered during operation
    pub total_files: usize,
    /// Sum of file sizes of a operation
    pub total_size: i64,
}

impl MetricDetails {
    /// Add a partial metric to the metrics
    pub fn add(&mut self, partial: &MetricDetails) {
        self.min = std::cmp::min(self.min, partial.min);
        self.max = std::cmp::max(self.max, partial.max);
        self.total_files += partial.total_files;
        self.total_size += partial.total_size;
        self.avg = self.total_size as f64 / self.total_files as f64;
    }
}

impl fmt::Display for MetricDetails {
    /// Display the metric details using serde serialization
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        serde_json::to_string(self).map_err(|_| fmt::Error)?.fmt(f)
    }
}

#[derive(Debug)]
/// Metrics for a single partition
pub struct PartialMetrics {
    /// Number of optimized files added
    pub num_files_added: u64,
    /// Number of unoptimized files removed
    pub num_files_removed: u64,
    /// Detailed metrics for the add operation
    pub files_added: MetricDetails,
    /// Detailed metrics for the remove operation
    pub files_removed: MetricDetails,
    /// The number of batches written
    pub num_batches: u64,
}

impl Metrics {
    /// Add a partial metric to the metrics
    pub fn add(&mut self, partial: &PartialMetrics) {
        self.num_files_added += partial.num_files_added;
        self.num_files_removed += partial.num_files_removed;
        self.files_added.add(&partial.files_added);
        self.files_removed.add(&partial.files_removed);
        self.num_batches += partial.num_batches;
    }

    fn apply_planner_stats(&mut self, planner_stats: &PlannerStats) {
        self.planner_strategy = planner_stats.planner_strategy;
        self.preserved_stable_order = planner_stats.preserved_stable_order;
        self.preserve_insertion_order = planner_stats.preserved_stable_order;
        self.max_bin_span_files = planner_stats.max_bin_span_files;
    }
}

impl Default for MetricDetails {
    fn default() -> Self {
        MetricDetails {
            min: i64::MAX,
            max: 0,
            avg: 0.0,
            total_files: 0,
            total_size: 0,
        }
    }
}

/// Type of optimization to perform.
#[derive(Debug)]
#[non_exhaustive]
pub enum OptimizeType {
    /// Compact files into pre-determined bins
    Compact,
    /// Z-order files based on provided columns
    ZOrder(Vec<String>),
}

/// Optimize a Delta table with given options
///
/// If a target file size is not provided then `delta.targetFileSize` from the
/// table's configuration is read. Otherwise a default value is used.
pub struct OptimizeBuilder<'a> {
    /// A snapshot of the to-be-optimized table's state
    snapshot: Option<Arc<Snapshot>>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Filters to select specific table partitions to be optimized
    filters: &'a [FilterLiteral<'a>],
    /// Desired file size after bin-packing files
    target_size: Option<NonZeroU64>,
    /// How the rewritten data files are encoded
    writer_properties: DeltaWriterProperties,
    /// Commit properties and configuration
    commit_properties: CommitProperties,
    /// Maximum number of concurrent tasks (default is number of cpus)
    max_concurrent_tasks: usize,
    /// Optimize type
    optimize_type: OptimizeType,
    /// Datafusion session state relevant for executing the input plan
    session: Option<Arc<dyn Session>>,
    session_fallback_policy: SessionFallbackPolicy,
    min_commit_interval: Option<Duration>,
    /// Compaction rewrites a file when more than this share of its rows is deleted
    max_deleted_rows_ratio: f64,
    /// Upper bound on the input bytes Z-ordered together in one bin
    z_order_max_input_bytes_per_bin: Option<NonZeroU64>,
}

impl<'a> OptimizeBuilder<'a> {
    /// Create a new [`OptimizeBuilder`]
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<Arc<Snapshot>>) -> Self {
        Self {
            snapshot,
            log_store,
            filters: &[],
            target_size: None,
            writer_properties: DeltaWriterProperties::default(),
            commit_properties: CommitProperties::default(),
            max_concurrent_tasks: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1),
            optimize_type: OptimizeType::Compact,
            min_commit_interval: None,
            session: None,
            session_fallback_policy: SessionFallbackPolicy::default(),
            max_deleted_rows_ratio: DEFAULT_MAX_DELETED_ROWS_RATIO,
            z_order_max_input_bytes_per_bin: None,
        }
    }

    /// Choose the type of optimization to perform. Defaults to [OptimizeType::Compact].
    pub fn with_type(mut self, optimize_type: OptimizeType) -> Self {
        self.optimize_type = optimize_type;
        self
    }

    /// Only optimize files matching the given conjunction of `(column, op, value)`
    /// partition filter literals
    pub fn with_filters(mut self, filters: &'a [FilterLiteral<'a>]) -> Self {
        self.filters = filters;
        self
    }

    /// Set the target file size
    pub fn with_target_size(mut self, target: NonZeroU64) -> Self {
        self.target_size = Some(target);
        self
    }

    /// Writer properties passed to parquet writer
    pub fn with_writer_properties(mut self, writer_properties: WriterProperties) -> Self {
        self.writer_properties = self
            .writer_properties
            .with_parquet_properties(writer_properties);
        self
    }

    /// Arrow writer options passed to parquet writer
    pub fn with_arrow_options(mut self, arrow_options: ArrowWriterOptions) -> Self {
        self.writer_properties = self.writer_properties.with_arrow_options(arrow_options);
        self
    }

    /// How the rewritten data files are encoded. Fields set on `writer_properties`
    /// replace what the builder holds so far, unset fields keep it, so this composes
    /// with the other setters in any order. An unset stats config falls back to the
    /// table's; unset parquet properties to ZSTD(4). Its target file size is not
    /// used: [`Self::with_target_size`] sets the size optimize compacts to.
    pub fn with_delta_writer_properties(
        mut self,
        writer_properties: DeltaWriterProperties,
    ) -> Self {
        self.writer_properties = self.writer_properties.merge(writer_properties);
        self
    }

    /// Additional information to write to the commit
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }

    /// Deprecated. This setting has no effect.
    #[deprecated(
        since = "0.32.0",
        note = "compact always keeps partition file order, and z order does not; this setting has no effect"
    )]
    pub fn with_preserve_insertion_order(self, _preserve_insertion_order: bool) -> Self {
        self
    }

    /// Max number of concurrent tasks
    pub fn with_max_concurrent_tasks(mut self, max_concurrent_tasks: usize) -> Self {
        self.max_concurrent_tasks = max_concurrent_tasks;
        self
    }

    /// Rewrite files during compaction when more than `ratio` of their rows are marked deleted
    /// by a deletion vector, even if they are already large or have no other file to merge with.
    /// Defaults to `0.05`, the same as Spark. Must be between `0.0` and `1.0`; `1.0` turns this off.
    pub fn with_max_deleted_rows_ratio(mut self, ratio: f64) -> Self {
        self.max_deleted_rows_ratio = ratio;
        self
    }

    /// Z-order each partition in bins of at most `limit` input bytes instead of sorting the
    /// whole partition at once. Files are grouped whole using the sizes in the Delta log, and
    /// each bin is sorted on its own, so bins can cover overlapping key ranges. Planning fails
    /// if a single file is larger than `limit`. Compaction ignores this setting.
    ///
    /// A rewritten file can be larger than `limit`: each bin's output is written to the target
    /// file size, and sorted data can compress differently than its inputs. A later run with the
    /// same limit can then fail on that file. With [`Self::with_min_commit_interval`] this
    /// includes a retry after a bin failed, so recovering can require raising the limit.
    pub fn with_z_order_max_input_bytes_per_bin(mut self, limit: NonZeroU64) -> Self {
        self.z_order_max_input_bytes_per_bin = Some(limit);
        self
    }

    /// Min commit interval
    pub fn with_min_commit_interval(mut self, min_commit_interval: Duration) -> Self {
        self.min_commit_interval = Some(min_commit_interval);
        self
    }

    /// Set the DataFusion session used for planning and execution.
    ///
    /// The provided `session` should wrap a concrete `datafusion::execution::context::SessionState`.
    ///
    /// If `session` is not a `SessionState`, the default policy is to log a warning and fall back to
    /// internal defaults. To make this strict (error instead), set
    /// `with_session_fallback_policy(SessionFallbackPolicy::RequireSessionState)`.
    ///
    /// Example: `Arc::new(create_session().state())`.
    pub fn with_session_state(mut self, session: Arc<dyn Session>) -> Self {
        self.session = Some(session);
        self
    }

    /// Control how delta-rs resolves the provided session when it is not a concrete `SessionState`.
    ///
    /// Defaults to `SessionFallbackPolicy::InternalDefaults` to preserve existing behavior.
    pub fn with_session_fallback_policy(mut self, policy: SessionFallbackPolicy) -> Self {
        self.session_fallback_policy = policy;
        self
    }
}

impl<'a> std::future::IntoFuture for OptimizeBuilder<'a> {
    type Output = DeltaResult<(DeltaTable, Metrics)>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            if !(0.0..=1.0).contains(&this.max_deleted_rows_ratio) {
                return Err(DeltaTableError::Generic(format!(
                    "optimize max_deleted_rows_ratio must be between 0 and 1, got {}",
                    this.max_deleted_rows_ratio
                )));
            }

            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;

            if this.log_store.is_catalog_managed() {
                return Err(catalog_managed_maintenance_error("OPTIMIZE"));
            }

            PROTOCOL.can_write_to(&snapshot)?;

            let writer_properties = this.writer_properties;
            let (session, _) = resolve_session_state(
                this.session.as_deref(),
                this.session_fallback_policy,
                || create_session_state_with_spill_config(None, None),
                SessionResolveContext {
                    operation: "optimize",
                    table_uri: Some(this.log_store.root_url()),
                    cdc: false,
                },
            )?;
            // Register the parent store before the write scope opens: the caller's session
            // outlives the scope, and a scoped store refuses every call once the scope is closed.
            update_datafusion_session(&session, &this.log_store)?;
            let plan = create_merge_plan_with_deleted_rows_ratio(
                &this.log_store,
                this.optimize_type,
                &snapshot,
                this.filters,
                this.target_size.to_owned(),
                this.max_deleted_rows_ratio,
                this.z_order_max_input_bytes_per_bin,
                writer_properties,
                session,
            )
            .await?;

            // Every rewrite task and every commit of this optimize run shares one write scope.
            let parent = this.log_store.clone();
            let max_concurrent_tasks = this.max_concurrent_tasks;
            let min_commit_interval = this.min_commit_interval;
            let commit_properties = this.commit_properties;
            let snapshot_ref = &snapshot;
            let metrics = with_operation(&parent, |log_store| async move {
                plan.execute(
                    log_store,
                    snapshot_ref,
                    max_concurrent_tasks,
                    min_commit_interval,
                    commit_properties,
                )
                .await
            })
            .await?;

            let mut table = DeltaTable::new_with_state(parent, DeltaTableState::new(snapshot));
            table.update_state().await?;
            Ok((table, metrics))
        })
    }
}

#[derive(Debug, Clone)]
struct OptimizeInput {
    target_size: NonZeroU64,
    predicate: Option<String>,
}

const MAX_OPTIMIZE_TARGET_SIZE: u64 = i64::MAX as u64;

/// Compaction rewrites files with more than this share of rows deleted, matching Spark's
/// `spark.databricks.delta.optimize.maxDeletedRowsRatio`.
pub const DEFAULT_MAX_DELETED_ROWS_RATIO: f64 = 0.05;

fn optimize_target_size_to_i64(target_size: NonZeroU64) -> Result<i64, DeltaTableError> {
    i64::try_from(target_size.get()).map_err(|_| {
        DeltaTableError::Generic(format!(
            "optimize target_size {} exceeds i64::MAX ({MAX_OPTIMIZE_TARGET_SIZE})",
            target_size.get()
        ))
    })
}

impl TryFrom<OptimizeInput> for DeltaOperation {
    type Error = DeltaTableError;

    fn try_from(opt_input: OptimizeInput) -> Result<Self, Self::Error> {
        Ok(DeltaOperation::Optimize {
            target_size: optimize_target_size_to_i64(opt_input.target_size)?,
            predicate: opt_input.predicate,
        })
    }
}

/// Generate an appropriate remove action for the optimization task
fn create_remove(add: &Add) -> Action {
    // NOTE unwrap is safe since UNIX_EPOCH will always be earlier then now.
    let deletion_time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let deletion_time = deletion_time.as_millis() as i64;

    Action::Remove(Remove {
        path: add.path.clone(),
        deletion_timestamp: Some(deletion_time),
        data_change: false,
        extended_file_metadata: Some(true),
        partition_values: Some(add.partition_values.clone()),
        size: Some(add.size),
        deletion_vector: add.deletion_vector.clone(),
        tags: add.tags.clone(),
        base_row_id: add.base_row_id,
        default_row_commit_version: add.default_row_commit_version,
    })
}

/// Layout for optimizing a plan
///
/// Within each partition, we identify a set of files that need to be merged
/// together and/or sorted together.
#[derive(Debug)]
enum OptimizeOperations {
    /// Plan to compact files into bins
    ///
    /// Bins keep partition file order, stop at ordinal gaps, and stop at
    /// skipped large files. Bins of size 1 are dropped.
    Compact(HashMap<String, (IndexMap<String, Scalar>, Vec<MergeBin>)>),
    /// Plan to Z-order each partition, as one bin unless an input size limit splits it
    ZOrder(
        Vec<String>,
        HashMap<String, (IndexMap<String, Scalar>, Vec<MergeBin>)>,
    ),
    // TODO: Sort
}

impl Default for OptimizeOperations {
    fn default() -> Self {
        OptimizeOperations::Compact(HashMap::new())
    }
}

#[derive(Debug)]
/// Encapsulates the operations required to optimize a Delta Table
pub struct MergePlan {
    operations: OptimizeOperations,
    /// Metrics collected during operation
    metrics: Metrics,
    /// Planner metadata copied into buffered and total metrics
    planner_stats: PlannerStats,
    /// Parameters passed down to merge tasks
    task_parameters: Arc<MergeTaskParameters>,
    /// Version of the table at beginning of optimization. Used for conflict resolution.
    read_table_version: Version,
    /// Session state used for provider owned rewrite scans.
    read_session: Arc<SessionState>,
    /// Scan config for the rewrite scans, derived from `read_session`.
    scan_config: DeltaScanConfig,
}

#[derive(Debug, Clone, Default)]
struct PlannerStats {
    planner_strategy: PlannerStrategy,
    preserved_stable_order: bool,
    max_bin_span_files: usize,
}

impl PlannerStats {
    fn preserve_locality() -> Self {
        Self {
            planner_strategy: PlannerStrategy::PreserveLocality,
            preserved_stable_order: true,
            max_bin_span_files: 0,
        }
    }

    fn z_order(max_bin_span_files: usize) -> Self {
        Self {
            planner_strategy: PlannerStrategy::ZOrder,
            preserved_stable_order: false,
            max_bin_span_files,
        }
    }

    fn absorb(&mut self, other: &PlannerStats) {
        self.max_bin_span_files = self.max_bin_span_files.max(other.max_bin_span_files);
    }
}

/// Parameters passed to individual merge tasks
#[derive(Debug)]
pub struct MergeTaskParameters {
    /// Schema of the batches the rewrite scan produces, with logical column names
    file_schema: SchemaRef,
    /// Maps the batches to the physical names and field ids of a column mapped table
    column_mapping: Option<ColumnMappingState>,
    /// How the written files are encoded; the target file size is set per task
    writer_properties: DeltaWriterProperties,
    /// Input parameters for the optimize operation
    input_parameters: OptimizeInput,
    /// Budget for rolled files awaiting upload, shared by every task of this optimize run.
    upload_budget: UploadBudget,
    /// Tags stamped on files this run adds. Compaction leaves this empty.
    file_tags: Option<HashMap<String, Option<String>>>,
}

/// A stream of record batches, with a ParquetError on failure.
type ParquetReadStream = BoxStream<'static, Result<RecordBatch, ParquetError>>;

#[derive(Clone)]
struct SelectedFileScanFactory {
    snapshot: Arc<Snapshot>,
    log_store: LogStoreRef,
    scan_config: DeltaScanConfig,
    /// Table version at which the bins were planned.
    version: Version,
}

impl SelectedFileScanFactory {
    fn provider_for(&self, files: &MergeBin) -> Result<DeltaScanNext, DeltaTableError> {
        let provider = DeltaScanNext::new(self.snapshot.clone(), self.scan_config.clone())?
            .with_log_store(self.log_store.clone())
            .with_adds(files.iter().cloned());
        // Without the rows of the bin the scan reads the log to find its files.
        Ok(match &files.scan_rows {
            Some(rows) => provider.with_seed_rows(self.version, rows.clone()),
            None => provider,
        })
    }
}
impl MergePlan {
    /// Rewrites files in a single partition.
    ///
    /// Returns a vector of add and remove actions, as well as the partial metrics
    /// collected during the operation.
    async fn rewrite_files<F>(
        task_parameters: Arc<MergeTaskParameters>,
        partition_values: IndexMap<String, Scalar>,
        files: MergeBin,
        object_store: ObjectStoreRef,
        read_stream: F,
        ignore_target_size: bool,
    ) -> Result<(Vec<Action>, PartialMetrics), DeltaTableError>
    where
        F: Future<Output = Result<ParquetReadStream, DeltaTableError>> + Send + 'static,
    {
        debug!("Rewriting files in partition: {partition_values:?}");
        // First, initialize metrics
        let mut partial_actions = files.iter().map(create_remove).collect::<Vec<_>>();

        let files_removed = files
            .iter()
            .fold(MetricDetails::default(), |mut curr, file| {
                curr.total_files += 1;
                curr.total_size += file.size;
                curr.max = std::cmp::max(curr.max, file.size);
                curr.min = std::cmp::min(curr.min, file.size);
                curr
            });

        let mut partial_metrics = PartialMetrics {
            num_files_added: 0,
            num_files_removed: files.len() as u64,
            files_added: MetricDetails::default(),
            files_removed,
            num_batches: 0,
        };

        // Next, initialize the writer
        // Since we know the total size of the bin, we can set the target file size to None.
        let target_file_size = if ignore_target_size {
            None
        } else {
            Some(task_parameters.input_parameters.target_size)
        };
        let written_schema = match &task_parameters.column_mapping {
            Some(state) => state.physical_schema(&task_parameters.file_schema),
            None => task_parameters.file_schema.clone(),
        };
        // Files of a column mapped table go under a random prefix, as its writers do, which keeps
        // the physical column names of the partitions out of the paths
        let prefix = match &task_parameters.column_mapping {
            Some(state) => Some(object_store::path::Path::parse(format!(
                "{}/{}",
                random_prefix(state.random_prefix_length()),
                partition_values.hive_partition_path()
            ))?),
            None => None,
        };
        let writer_config = PartitionWriterConfig::try_new(
            written_schema,
            partition_values.clone(),
            task_parameters
                .writer_properties
                .clone()
                .with_target_file_size(target_file_size),
            None,
            prefix,
        )?
        .with_upload_budget(task_parameters.upload_budget.clone());
        let mut writer = PartitionWriter::try_with_config(object_store, writer_config)?;

        let mut read_stream = read_stream.await?;

        while let Some(maybe_batch) = read_stream.next().await {
            let mut batch = maybe_batch?;

            batch = crate::kernel::schema::cast::cast_record_batch(
                &batch,
                task_parameters.file_schema.clone(),
                false,
                true,
            )?;
            if let Some(state) = &task_parameters.column_mapping {
                batch = state.transform_batch(&batch)?;
            }
            partial_metrics.num_batches += 1;
            writer.write(&batch).await?;
        }

        let add_actions = writer.close().await?.into_iter().map(|mut add| {
            add.data_change = false;
            if let Some(tags) = &task_parameters.file_tags {
                add.tags = Some(tags.clone());
            }

            let size = add.size;

            partial_metrics.num_files_added += 1;
            partial_metrics.files_added.total_files += 1;
            partial_metrics.files_added.total_size += size;
            partial_metrics.files_added.max = std::cmp::max(partial_metrics.files_added.max, size);
            partial_metrics.files_added.min = std::cmp::min(partial_metrics.files_added.min, size);

            Action::Add(add)
        });
        partial_actions.extend(add_actions);

        debug!("Finished rewriting files in partition: {partition_values:?}");

        Ok((partial_actions, partial_metrics))
    }

    async fn read_selected_files(
        files: MergeBin,
        context: Arc<SessionContext>,
        scan_factory: SelectedFileScanFactory,
    ) -> Result<ParquetReadStream, DeltaTableError> {
        let provider = scan_factory.provider_for(&files)?;
        let df = context.read_table(Arc::new(provider))?;
        let stream = df
            .execute_stream()
            .await?
            .map_err(|err| {
                ParquetError::General(format!(
                    "Optimize selected-file scan failed while scanning data: {err}"
                ))
            })
            .boxed();
        Ok(stream)
    }

    /// Datafusion-based z-order read.
    async fn read_zorder(
        files: MergeBin,
        context: Arc<zorder::ZOrderExecContext>,
        scan_factory: SelectedFileScanFactory,
    ) -> Result<BoxStream<'static, Result<RecordBatch, ParquetError>>, DeltaTableError> {
        use datafusion::functions::core::expr_ext::FieldAccessor;
        use datafusion::logical_expr::expr::ScalarFunction;
        use datafusion::logical_expr::{Expr, ScalarUDF, ident};

        let provider = scan_factory.provider_for(&files)?;
        let df = context.ctx.read_table(Arc::new(provider))?;

        let cols = context
            .columns
            .iter()
            .map(|col_name| {
                let mut segments = col_name.split('.');
                let first = segments.next().expect("column name cannot be empty");
                let mut expr = ident(first);
                for segment in segments {
                    expr = expr.field(segment);
                }
                expr
            })
            .collect_vec();
        let expr = Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::from(zorder::datafusion::ZOrderUDF)),
            cols,
        ));
        let df = df.sort(vec![expr.sort(true, true)])?;

        let stream = df
            .execute_stream()
            .await?
            .map_err(|err| {
                ParquetError::General(format!("Z-order failed while scanning data: {err}"))
            })
            .boxed();

        Ok(stream)
    }

    /// Perform the operations outlined in the plan.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip_all, fields(operation = "optimize", version = snapshot.version()))]
    pub async fn execute(
        mut self,
        log_store: LogStoreRef,
        snapshot: &Snapshot,
        max_concurrent_tasks: usize,
        min_commit_interval: Option<Duration>,
        commit_properties: CommitProperties,
    ) -> Result<Metrics, DeltaTableError> {
        let operations = std::mem::take(&mut self.operations);
        // Every commit depends on all files in the plan, so a file removed concurrently before
        // a later commit is still detected when there are multiple commits
        let read_files: Arc<[Add]> = match &operations {
            OptimizeOperations::Compact(bins) => bins
                .values()
                .flat_map(|(_, bins)| bins.iter().flat_map(MergeBin::iter))
                .cloned()
                .collect(),
            OptimizeOperations::ZOrder(_, bins) => bins
                .values()
                .flat_map(|(_, bins)| bins.iter().flat_map(MergeBin::iter))
                .cloned()
                .collect(),
        };
        let read_session = self.read_session.clone();
        info!("starting optimize execution");
        let object_store = log_store.object_store();
        // `OptimizeBuilder` registers the parent store before it opens the write scope, so this
        // only registers a store for callers that run a plan directly with an unscoped store.
        update_datafusion_session(read_session.as_ref(), log_store.as_ref())?;
        let scan_factory = SelectedFileScanFactory {
            snapshot: Arc::new(snapshot.clone()),
            log_store: log_store.clone(),
            scan_config: self.scan_config.clone(),
            version: self.read_table_version,
        };

        let mut stream = match operations {
            OptimizeOperations::Compact(bins) => {
                let read_context = Arc::new(SessionContext::new_with_state(
                    read_session.as_ref().clone(),
                ));
                let task_parameters = self.task_parameters.clone();

                futures::stream::iter(bins)
                    .flat_map(|(_, (partition, bins))| {
                        futures::stream::iter(bins).map(move |bin| (partition.clone(), bin))
                    })
                    .enumerate()
                    .map(move |(bin_index, (partition, files))| {
                        debug!(
                            "merging a group of {} files in partition {partition:?}",
                            files.len(),
                        );
                        for file in files.iter() {
                            debug!("  file {}", file.path);
                        }

                        let batch_stream = Self::read_selected_files(
                            files.clone(),
                            read_context.clone(),
                            scan_factory.clone(),
                        );

                        let rewrite_result = tokio::task::spawn(Self::rewrite_files(
                            task_parameters.clone(),
                            partition,
                            files,
                            object_store.clone(),
                            batch_stream,
                            true,
                        ));
                        util::flatten_join_error(rewrite_result)
                            .map_ok(move |(actions, metrics)| (bin_index, actions, metrics))
                    })
                    // Bins are independent. Yielding in plan order lets a slow
                    // bin delay the commit of bins that have already finished.
                    .buffer_unordered(max_concurrent_tasks)
                    .boxed()
            }
            OptimizeOperations::ZOrder(zorder_columns, bins) => {
                debug!(
                    zorder_columns = ?zorder_columns,
                    num_partitions = bins.len(),
                    "starting zorder"
                );

                let exec_context = Arc::new(zorder::ZOrderExecContext::new(
                    zorder_columns,
                    read_session.as_ref().clone(),
                    object_store,
                )?);
                let task_parameters = self.task_parameters.clone();

                // For each rewrite evaluate the predicate and then modify each expression
                // to either compute the new value or obtain the old one then write these batches
                let log_store = log_store.clone();
                futures::stream::iter(bins)
                    .flat_map(|(_, (partition, bins))| {
                        futures::stream::iter(bins).map(move |bin| (partition.clone(), bin))
                    })
                    .enumerate()
                    .map(move |(bin_index, (partition, files))| {
                        let batch_stream = Self::read_zorder(
                            files.clone(),
                            exec_context.clone(),
                            scan_factory.clone(),
                        );
                        let rewrite_result = tokio::task::spawn(Self::rewrite_files(
                            task_parameters.clone(),
                            partition,
                            files,
                            log_store.object_store(),
                            batch_stream,
                            false,
                        ));
                        util::flatten_join_error(rewrite_result)
                            .map_ok(move |(actions, metrics)| (bin_index, actions, metrics))
                    })
                    .buffer_unordered(max_concurrent_tasks)
                    .boxed()
            }
        };

        let mut table =
            DeltaTable::new_with_state(log_store.clone(), DeltaTableState::new(snapshot.clone()));

        // Actions buffered so far, keyed by the bin's position in the plan.
        // These will be flushed either at the end or when we reach the commit
        // interval.
        let mut actions: Vec<(usize, Vec<Action>)> = vec![];

        // Each time we commit, we'll reset buffered_metrics to orig_metrics.
        let mut orig_metrics = std::mem::take(&mut self.metrics);
        orig_metrics.apply_planner_stats(&self.planner_stats);
        let mut buffered_metrics = orig_metrics.clone();
        let mut total_metrics = orig_metrics.clone();

        let mut last_commit = Instant::now();
        let mut commits_made = 0;
        let mut snapshot = snapshot.clone();
        loop {
            let mut end = false;
            // Commit what is already buffered once the interval has elapsed,
            // before pulling another finished bin into the same commit.
            let already_mature = match min_commit_interval {
                Some(interval) if !actions.is_empty() => last_commit.elapsed() > interval,
                _ => false,
            };
            // The interval used to be checked only after a yield. A bin that
            // finished just after a commit then waited until the next bin
            // finished, and a slow bin could block that yield indefinitely.
            let timer_fired = if already_mature {
                false
            } else {
                let commit_wait = match min_commit_interval {
                    Some(interval) if !actions.is_empty() => {
                        Some(interval.saturating_sub(last_commit.elapsed()))
                    }
                    _ => None,
                };
                tokio::select! {
                    biased;
                    next = stream.next() => {
                        let next = next.transpose()?;
                        end = next.is_none();
                        if let Some((bin_index, partial_actions, partial_metrics)) = next {
                            debug!("Recording metrics for a completed partition");
                            if !partial_actions.is_empty() {
                                actions.push((bin_index, partial_actions));
                            }
                            buffered_metrics.add(&partial_metrics);
                            total_metrics.add(&partial_metrics);
                        }
                        false
                    }
                    _ = tokio::time::sleep(commit_wait.unwrap_or_default()), if commit_wait.is_some() => true,
                }
            };

            let now = Instant::now();
            let mature = already_mature
                || timer_fired
                || match min_commit_interval {
                    None => false,
                    Some(interval) => now.duration_since(last_commit) > interval,
                };
            if !actions.is_empty() && (mature || end) {
                // Bins finish out of order, but the add actions must land in
                // plan order. The next compaction reads that order back to
                // keep neighbouring files together.
                let mut finished = std::mem::take(&mut actions);
                finished.sort_unstable_by_key(|(bin_index, _)| *bin_index);
                let actions: Vec<Action> = finished
                    .into_iter()
                    .flat_map(|(_, bin_actions)| bin_actions)
                    .collect();
                last_commit = now;

                let mut properties = CommitProperties::default();
                properties.app_metadata = commit_properties.app_metadata.clone();
                properties
                    .app_metadata
                    .insert("readVersion".to_owned(), self.read_table_version.into());
                let maybe_map_metrics = serde_json::to_value(std::mem::replace(
                    &mut buffered_metrics,
                    orig_metrics.clone(),
                ));
                if let Ok(map) = maybe_map_metrics {
                    properties
                        .app_metadata
                        .insert("operationMetrics".to_owned(), map);
                }

                debug!("committing {} actions", actions.len());

                let commit = CommitBuilder::from(properties)
                    .with_actions(actions)
                    .with_read_files(read_files.clone())
                    .with_max_retries(DEFAULT_RETRIES + commits_made)
                    .build(
                        Some(&snapshot),
                        log_store.clone(),
                        self.task_parameters.input_parameters.clone().try_into()?,
                    )
                    .await?;
                snapshot = commit.snapshot().snapshot().as_ref().clone();
                commits_made += 1;
            }

            if end {
                break;
            }
        }

        if total_metrics.num_files_added == 0 {
            total_metrics.files_added.min = 0;
        }
        if total_metrics.num_files_removed == 0 {
            total_metrics.files_removed.min = 0;
        }

        table.state = Some(DeltaTableState::new(snapshot));

        Ok(total_metrics)
    }
}

/// Build a Plan on which files to merge together. See [OptimizeBuilder]
#[instrument(skip_all, fields(operation = "create_merge_plan", version = snapshot.version()))]
pub async fn create_merge_plan(
    log_store: &dyn LogStore,
    optimize_type: OptimizeType,
    snapshot: &Snapshot,
    filters: &[FilterLiteral<'_>],
    target_size: Option<NonZeroU64>,
    writer_properties: DeltaWriterProperties,
    session: SessionState,
) -> Result<MergePlan, DeltaTableError> {
    create_merge_plan_with_deleted_rows_ratio(
        log_store,
        optimize_type,
        snapshot,
        filters,
        target_size,
        DEFAULT_MAX_DELETED_ROWS_RATIO,
        None,
        writer_properties,
        session,
    )
    .await
}

/// Build a merge plan that also rewrites files whose deleted-row share exceeds the given ratio.
#[allow(clippy::too_many_arguments)]
async fn create_merge_plan_with_deleted_rows_ratio(
    log_store: &dyn LogStore,
    optimize_type: OptimizeType,
    snapshot: &Snapshot,
    filters: &[FilterLiteral<'_>],
    target_size: Option<NonZeroU64>,
    max_deleted_rows_ratio: f64,
    z_order_max_input_bytes_per_bin: Option<NonZeroU64>,
    writer_properties: DeltaWriterProperties,
    session: SessionState,
) -> Result<MergePlan, DeltaTableError> {
    let target_size = target_size.unwrap_or_else(|| snapshot.table_properties().target_file_size());
    let _ = optimize_target_size_to_i64(target_size)?;
    // Compacted files are written rarely and read often, so unset parquet
    // properties fall back to ZSTD(4) rather than the SNAPPY default.
    let writer_properties =
        writer_properties.apply_parquet_default(|| Ok(OPTIMIZE_PARQUET_PROPERTIES.clone()))?;
    let partitions_keys = snapshot.metadata().partition_columns();
    let file_tags = match &optimize_type {
        OptimizeType::Compact => None,
        OptimizeType::ZOrder(columns) => Some(zorder_file_tags(columns, target_size.get())?),
    };

    let (operations, metrics, planner_stats) = match optimize_type {
        OptimizeType::Compact => {
            info!("building compaction plan");
            build_compaction_plan(
                log_store,
                snapshot,
                filters,
                target_size,
                max_deleted_rows_ratio,
            )
            .await?
        }
        OptimizeType::ZOrder(zorder_columns) => {
            info!("building z-order plan");
            build_zorder_plan(
                log_store,
                zorder_columns,
                snapshot,
                partitions_keys,
                filters,
                z_order_max_input_bytes_per_bin,
                target_size,
            )
            .await?
        }
    };

    info!(
        partitions_optimized = metrics.partitions_optimized,
        total_considered_files = metrics.total_considered_files,
        "merge plan created"
    );

    // rendered predicate strings land in operationParameters in the commit log;
    // the format is pinned, e.g. `key = 'value'` and `key IN ('a', 'b')`
    let rendered_filters: Vec<String> = filters.iter().map(literal_to_predicate_string).collect();
    let upload_budget = UploadBudget::for_write(Some(target_size));
    let input_parameters = OptimizeInput {
        target_size,
        predicate: serde_json::to_string(&rendered_filters).ok(),
    };
    // Write the types the rewrite scan produces (e.g. view types), so batches need no cast
    let scan_config = DeltaScanConfig::new_from_session(&session);
    let file_schema = arrow_schema_without_partitions(
        &scan_config.table_schema(snapshot.table_configuration())?,
        partitions_keys,
    );

    Ok(MergePlan {
        operations,
        metrics,
        planner_stats,
        task_parameters: Arc::new(MergeTaskParameters {
            file_schema,
            column_mapping: ColumnMappingState::from_table_config(snapshot.table_configuration()),
            writer_properties: writer_properties
                .apply_table_stats(snapshot.table_configuration())
                .apply_table_format(snapshot.table_configuration())?,
            input_parameters,
            upload_budget,
            file_tags,
        }),
        read_table_version: snapshot.version(),
        read_session: Arc::new(session),
        scan_config,
    })
}

/// A collection of bins for a particular partition
#[derive(Debug, Clone)]
struct MergeBin {
    files: Vec<Add>,
    size_bytes: u64,
    /// The log replay rows of `files`. The rewrite scan replays the files from them, so it
    /// does not read the log again.
    scan_rows: Option<RecordBatch>,
}

impl MergeBin {
    pub fn new() -> Self {
        MergeBin {
            files: Vec::new(),
            size_bytes: 0,
            scan_rows: None,
        }
    }

    fn total_file_size(&self) -> u64 {
        self.size_bytes
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    fn len(&self) -> usize {
        self.files.len()
    }

    fn from_file(add: Add) -> Self {
        let mut bin = Self::new();
        bin.add(add);
        bin
    }

    fn add(&mut self, add: Add) {
        self.size_bytes += add.size as u64;
        self.files.push(add);
    }

    fn iter(&self) -> impl Iterator<Item = &Add> {
        self.files.iter()
    }
}

impl IntoIterator for MergeBin {
    type Item = Add;
    type IntoIter = std::vec::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.files.into_iter()
    }
}

#[derive(Debug, Clone)]
struct OrderedFileCandidate {
    add: Add,
    stable_ordinal: usize,
    size_bytes: u64,
}

fn plan_compaction_bins_in_stable_order(
    files: Vec<OrderedFileCandidate>,
    target_size: u64,
) -> (Vec<MergeBin>, PlannerStats) {
    let mut bins = Vec::new();
    let mut current = MergeBin::new();
    let mut current_first_ordinal = None;
    let mut current_last_ordinal = None;
    let mut planner_stats = PlannerStats::preserve_locality();

    for file in files {
        if current.is_empty() {
            current = MergeBin::from_file(file.add);
            current_first_ordinal = Some(file.stable_ordinal);
            current_last_ordinal = Some(file.stable_ordinal);
            continue;
        }

        let extends_contiguous_span = current_last_ordinal
            .map(|last| file.stable_ordinal == last + 1)
            .unwrap_or(false);
        if !extends_contiguous_span {
            if let (Some(first), Some(last)) = (current_first_ordinal, current_last_ordinal) {
                planner_stats.max_bin_span_files =
                    planner_stats.max_bin_span_files.max(last - first + 1);
            }

            bins.push(current);
            current = MergeBin::from_file(file.add);
            current_first_ordinal = Some(file.stable_ordinal);
            current_last_ordinal = Some(file.stable_ordinal);
            continue;
        }

        if current.total_file_size() + file.size_bytes <= target_size {
            current.add(file.add);
            current_last_ordinal = Some(file.stable_ordinal);
            continue;
        }

        if let (Some(first), Some(last)) = (current_first_ordinal, current_last_ordinal) {
            planner_stats.max_bin_span_files =
                planner_stats.max_bin_span_files.max(last - first + 1);
        }

        bins.push(current);
        current = MergeBin::from_file(file.add);
        current_first_ordinal = Some(file.stable_ordinal);
        current_last_ordinal = Some(file.stable_ordinal);
    }

    if !current.is_empty() {
        if let (Some(first), Some(last)) = (current_first_ordinal, current_last_ordinal) {
            planner_stats.max_bin_span_files =
                planner_stats.max_bin_span_files.max(last - first + 1);
        }
        bins.push(current);
    }

    (bins, planner_stats)
}

/// Returns `true` when the file's deletion vector marks more than `max_ratio` of its rows deleted,
/// or when the file has a deletion vector but no row count in its stats.
fn exceeds_deleted_rows_ratio(file: &LogicalFileView, max_ratio: f64) -> bool {
    if max_ratio >= 1.0 {
        return false;
    }
    let Some(deletion_vector) = file.deletion_vector_descriptor() else {
        return false;
    };
    let Some(num_records) = file.num_records() else {
        return true;
    };
    if num_records == 0 {
        return false;
    }
    let deleted_rows = deletion_vector.cardinality.max(0) as f64;
    deleted_rows / num_records as f64 > max_ratio
}

/// Give every bin the log replay rows of its files, from the rows that the planner read.
fn keep_scan_rows(
    operations: &mut HashMap<String, (IndexMap<String, Scalar>, Vec<MergeBin>)>,
    rows_by_path: &HashMap<String, LogicalFileView>,
) -> DeltaResult<()> {
    for bin in operations.values_mut().flat_map(|(_, bins)| bins) {
        let rows: Option<Vec<_>> = bin.iter().map(|add| rows_by_path.get(&add.path)).collect();
        bin.scan_rows = rows
            .map(|rows| LogicalFileView::scan_rows(&rows))
            .transpose()?;
    }
    Ok(())
}

async fn build_compaction_plan(
    log_store: &dyn LogStore,
    snapshot: &Snapshot,
    filters: &[FilterLiteral<'_>],
    target_size: NonZeroU64,
    max_deleted_rows_ratio: f64,
) -> Result<(OptimizeOperations, Metrics, PlannerStats), DeltaTableError> {
    type PartitionFileEntry = (IndexMap<String, Scalar>, usize, Vec<OrderedFileCandidate>);

    let mut metrics = Metrics::default();
    let mut planner_stats = PlannerStats::preserve_locality();
    let mut partition_files: HashMap<String, PartitionFileEntry> = HashMap::new();
    let mut files_with_many_deleted_rows: HashSet<String> = HashSet::new();
    let mut rows_by_path: HashMap<String, LogicalFileView> = HashMap::new();
    let partition_columns = snapshot.metadata().partition_columns();
    let table_schema = snapshot.schema();

    let predicate = if filters.is_empty() {
        None
    } else {
        Some(Arc::new(conjunction_to_kernel_predicate(
            filters,
            snapshot.schema().as_ref(),
        )?))
    };

    // `file_views` returns active files with the newest first.
    // We use that order within each partition when building compact bins.
    let mut file_stream = snapshot.file_views(log_store, predicate);
    while let Some(file) = file_stream.next().await {
        let file = file?;
        metrics.total_considered_files += 1;
        let object_meta = ObjectMeta::try_from(&file)?;
        let partition_values = file.full_partition_values(
            partition_columns,
            table_schema.as_ref(),
            snapshot.table_configuration().column_mapping_mode(),
        )?;
        let partition_path = partition_values.hive_partition_path();
        let entry = partition_files
            .entry(partition_path)
            .or_insert_with(|| (partition_values, 0, vec![]));
        let stable_ordinal = entry.1;
        entry.1 += 1;

        let has_many_deleted_rows = exceeds_deleted_rows_ratio(&file, max_deleted_rows_ratio);
        if has_many_deleted_rows {
            files_with_many_deleted_rows.insert(file.path().into_owned());
        }

        if object_meta.size > target_size.get() && !has_many_deleted_rows {
            metrics.total_files_skipped += 1;
            continue;
        }

        let add = file.to_add();
        rows_by_path.insert(add.path.clone(), file);
        entry.2.push(OrderedFileCandidate {
            add,
            stable_ordinal,
            size_bytes: object_meta.size,
        });
    }

    let mut operations: HashMap<String, (IndexMap<String, Scalar>, Vec<MergeBin>)> = HashMap::new();
    for (part, (partition, _, files)) in partition_files {
        let (merge_bins, partition_stats) =
            plan_compaction_bins_in_stable_order(files, target_size.get());
        planner_stats.absorb(&partition_stats);

        operations.insert(part, (partition, merge_bins));
    }

    // Prune merge bins with only 1 file, since they have no effect,
    // unless rewriting that file purges its deleted rows
    for (_, (_, bins)) in operations.iter_mut() {
        bins.retain(|bin| {
            let purges_deleted_rows = bin
                .iter()
                .any(|add| files_with_many_deleted_rows.contains(&add.path));
            if bin.len() == 1 && !purges_deleted_rows {
                metrics.total_files_skipped += 1;
                false
            } else {
                true
            }
        });
        planner_stats.max_bin_span_files = planner_stats
            .max_bin_span_files
            .max(bins.iter().map(MergeBin::len).max().unwrap_or(0));
    }
    operations.retain(|_, (_, files)| !files.is_empty());
    keep_scan_rows(&mut operations, &rows_by_path)?;

    metrics.partitions_optimized = operations.len() as u64;

    if operations.is_empty() {
        planner_stats.max_bin_span_files = 0;
    }

    Ok((
        OptimizeOperations::Compact(operations),
        metrics,
        planner_stats,
    ))
}

/// Add-file tag holding the JSON list of columns a z-order run clustered by.
const ZORDER_BY_TAG: &str = "ZCUBE_ZORDER_BY";
/// Add-file tag holding the curve used to cluster the file.
const ZORDER_CURVE_TAG: &str = "ZCUBE_ZORDER_CURVE";
/// Add-file tag holding the target file size of the z-order run, in bytes.
const OPTIMIZE_TARGET_SIZE_TAG: &str = "OPTIMIZE_TARGET_SIZE";
/// Curve name written for files clustered by this z-order implementation.
const ZORDER_CURVE_NAME: &str = "zorder";

fn zorder_file_tags(
    columns: &[String],
    target_size: u64,
) -> Result<HashMap<String, Option<String>>, DeltaTableError> {
    let zorder_by = serde_json::to_string(columns).map_err(|err| {
        DeltaTableError::Generic(format!("failed to encode z-order columns: {err}"))
    })?;
    Ok(HashMap::from([
        (ZORDER_BY_TAG.to_string(), Some(zorder_by)),
        (
            ZORDER_CURVE_TAG.to_string(),
            Some(ZORDER_CURVE_NAME.to_string()),
        ),
        (
            OPTIMIZE_TARGET_SIZE_TAG.to_string(),
            Some(target_size.to_string()),
        ),
    ]))
}

/// A file is already z-ordered when its tags name this curve, these columns, and this target size,
/// and it has no deletion vector. A DELETE keeps the tags on the re-added file, so a file with a
/// deletion vector is rewritten to purge the deleted rows.
fn add_already_zordered(add: &Add, columns: &[String], target_size: u64) -> bool {
    if add.deletion_vector.is_some() {
        return false;
    }
    let Some(tags) = add.tags.as_ref() else {
        return false;
    };
    match tags.get(ZORDER_CURVE_TAG) {
        Some(Some(curve)) if curve == ZORDER_CURVE_NAME => {}
        _ => return false,
    }
    match tags.get(OPTIMIZE_TARGET_SIZE_TAG) {
        Some(Some(size)) if size.parse::<u64>().ok() == Some(target_size) => {}
        _ => return false,
    }
    let Some(Some(zorder_by)) = tags.get(ZORDER_BY_TAG) else {
        return false;
    };
    serde_json::from_str::<Vec<String>>(zorder_by)
        .ok()
        .is_some_and(|parsed| parsed == columns)
}

/// Validates that a z-order column path exists in the schema, supporting nested
/// struct fields via dot notation (e.g., "meta.field_a").
fn validate_zorder_column(schema: &StructType, column: &str) -> Result<(), DeltaTableError> {
    let mut segments = column.split('.').peekable();
    let mut current_struct = schema;
    while let Some(segment) = segments.next() {
        let field = current_struct.field(segment).ok_or_else(|| {
            DeltaTableError::Generic(format!(
                "Z-order column \"{column}\": field \"{segment}\" not found in schema"
            ))
        })?;
        if segments.peek().is_some() {
            match field.data_type() {
                DataType::Struct(inner) => current_struct = inner,
                _ => {
                    return Err(DeltaTableError::Generic(format!(
                        "Z-order column \"{column}\": \"{segment}\" is not a struct type"
                    )));
                }
            }
        }
    }
    Ok(())
}

async fn build_zorder_plan(
    log_store: &dyn LogStore,
    zorder_columns: Vec<String>,
    snapshot: &Snapshot,
    partition_keys: &[String],
    filters: &[FilterLiteral<'_>],
    max_input_bytes_per_bin: Option<NonZeroU64>,
    target_size: NonZeroU64,
) -> Result<(OptimizeOperations, Metrics, PlannerStats), DeltaTableError> {
    if zorder_columns.is_empty() {
        return Err(DeltaTableError::Generic(
            "Z-order requires at least one column".to_string(),
        ));
    }
    let zorder_partition_cols = zorder_columns
        .iter()
        .filter(|col| partition_keys.contains(col))
        .collect_vec();
    if !zorder_partition_cols.is_empty() {
        return Err(DeltaTableError::Generic(format!(
            "Z-order columns cannot be partition columns. Found: {zorder_partition_cols:?}"
        )));
    }
    for col in &zorder_columns {
        validate_zorder_column(snapshot.schema().as_ref(), col)?;
    }

    // Skip a partition when every file was already z-ordered on these columns
    // at this target size. A new file, a different column list, or a different
    // target size rewrites the whole partition. Remaining partitions are split
    // into bins if an input limit is set.
    let mut metrics = Metrics::default();

    let mut partition_files: HashMap<String, (IndexMap<String, Scalar>, MergeBin)> = HashMap::new();
    let table_schema = snapshot.schema();

    let predicate = if filters.is_empty() {
        None
    } else {
        Some(Arc::new(conjunction_to_kernel_predicate(
            filters,
            snapshot.schema().as_ref(),
        )?))
    };

    let mut rows_by_path: HashMap<String, LogicalFileView> = HashMap::new();
    let mut file_stream = snapshot.file_views(log_store, predicate);
    while let Some(file) = file_stream.next().await {
        let file = file?;
        let partition_values = file.full_partition_values(
            partition_keys,
            table_schema.as_ref(),
            snapshot.table_configuration().column_mapping_mode(),
        )?;
        metrics.total_considered_files += 1;
        let add = file.to_add();
        rows_by_path.insert(add.path.clone(), file);
        partition_files
            .entry(partition_values.hive_partition_path())
            .or_insert_with(|| (partition_values, MergeBin::new()))
            .1
            .add(add);
        debug!(
            num_partitions = partition_files.len(),
            "built zorder partition plan"
        );
    }
    let target_size = target_size.get();
    partition_files.retain(|_, (_, bin)| {
        let already_zordered = bin
            .iter()
            .all(|add| add_already_zordered(add, &zorder_columns, target_size));
        if already_zordered {
            metrics.total_files_skipped += bin.len();
            false
        } else {
            true
        }
    });
    metrics.partitions_optimized = partition_files.len() as u64;

    let mut operations = HashMap::with_capacity(partition_files.len());
    // Sorted so the oversized file error does not depend on HashMap order
    for (part, (partition, files)) in partition_files
        .into_iter()
        .sorted_unstable_by(|(a, _), (b, _)| a.cmp(b))
    {
        let bins = plan_zorder_bins(files, max_input_bytes_per_bin)?;
        operations.insert(part, (partition, bins));
    }
    keep_scan_rows(&mut operations, &rows_by_path)?;

    let max_bin_span_files = operations
        .values()
        .flat_map(|(_, bins)| bins.iter().map(MergeBin::len))
        .max()
        .unwrap_or(0);
    let operation = OptimizeOperations::ZOrder(zorder_columns, operations);
    Ok((
        operation,
        metrics,
        PlannerStats::z_order(max_bin_span_files),
    ))
}

/// Splits one partition's files into Z-order bins, keeping file order and starting a new bin
/// before the next file would push the current one past `max_input_bytes`.
fn plan_zorder_bins(
    files: MergeBin,
    max_input_bytes: Option<NonZeroU64>,
) -> Result<Vec<MergeBin>, DeltaTableError> {
    let Some(limit) = max_input_bytes.map(NonZeroU64::get) else {
        return Ok(vec![files]);
    };
    let mut bins = Vec::new();
    let mut current = MergeBin::new();
    for add in files {
        let size = add.size.max(0) as u64;
        if size > limit {
            return Err(DeltaTableError::Generic(format!(
                "Z-order input file {} is {size} bytes, larger than the limit of {limit} bytes per bin",
                add.path
            )));
        }
        if !current.is_empty() && current.total_file_size().saturating_add(size) > limit {
            bins.push(std::mem::replace(&mut current, MergeBin::new()));
        }
        current.add(add);
    }
    if !current.is_empty() {
        bins.push(current);
    }
    Ok(bins)
}

#[cfg(test)]
mod zorder_tag_tests {
    use super::*;

    fn tagged(columns: &str, curve: &str, size: &str) -> Add {
        Add {
            path: "part.parquet".to_string(),
            partition_values: HashMap::new(),
            size: 1,
            modification_time: 0,
            data_change: false,
            stats: None,
            tags: Some(HashMap::from([
                (ZORDER_BY_TAG.to_string(), Some(columns.to_string())),
                (ZORDER_CURVE_TAG.to_string(), Some(curve.to_string())),
                (OPTIMIZE_TARGET_SIZE_TAG.to_string(), Some(size.to_string())),
            ])),
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
        }
    }

    #[test]
    fn zorder_tags_match_only_the_same_columns_curve_and_size() {
        let columns = vec!["id".to_string(), "value".to_string()];
        assert!(add_already_zordered(
            &tagged("[\"id\",\"value\"]", "zorder", "1048576"),
            &columns,
            1_048_576
        ));
        assert!(add_already_zordered(
            &tagged("[\"id\", \"value\"]", "zorder", "1048576"),
            &columns,
            1_048_576
        ));
        assert!(!add_already_zordered(
            &tagged("[\"value\",\"id\"]", "zorder", "1048576"),
            &columns,
            1_048_576
        ));
        assert!(!add_already_zordered(
            &tagged("[\"id\",\"value\"]", "kdtree", "1048576"),
            &columns,
            1_048_576
        ));
        assert!(!add_already_zordered(
            &tagged("[\"id\",\"value\"]", "zorder", "1"),
            &columns,
            1_048_576
        ));
        let mut untagged = tagged("[\"id\",\"value\"]", "zorder", "1048576");
        untagged.tags = None;
        assert!(!add_already_zordered(&untagged, &columns, 1_048_576));
    }

    #[test]
    fn zorder_tagged_file_with_deletion_vector_is_not_skipped() {
        let columns = vec!["id".to_string(), "value".to_string()];
        let mut with_dv = tagged("[\"id\",\"value\"]", "zorder", "1048576");
        with_dv.deletion_vector = Some(crate::kernel::DeletionVectorDescriptor {
            storage_type: crate::kernel::StorageType::UuidRelativePath,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".to_string(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
        });
        assert!(!add_already_zordered(&with_dv, &columns, 1_048_576));
    }
}

#[cfg(test)]
mod compact_planner_tests {
    use super::*;
    use std::collections::HashMap;

    fn candidate(stable_ordinal: usize, size_bytes: u64) -> OrderedFileCandidate {
        OrderedFileCandidate {
            add: Add {
                path: format!("part-{stable_ordinal}.parquet"),
                partition_values: HashMap::new(),
                size: size_bytes as i64,
                modification_time: stable_ordinal as i64,
                data_change: false,
                stats: None,
                tags: None,
                deletion_vector: None,
                base_row_id: None,
                default_row_commit_version: None,
                clustering_provider: None,
            },
            stable_ordinal,
            size_bytes,
        }
    }

    fn ordinals(bin: &MergeBin) -> Vec<usize> {
        bin.iter()
            .map(|add| add.modification_time as usize)
            .collect::<Vec<_>>()
    }

    #[test]
    fn test_ordered_compact_bins_are_contiguous() {
        let (bins, stats) = plan_compaction_bins_in_stable_order(
            vec![
                candidate(0, 6),
                candidate(1, 3),
                candidate(2, 6),
                candidate(3, 3),
            ],
            10,
        );

        let planned_ordinals = bins.iter().map(ordinals).collect::<Vec<_>>();

        assert_eq!(planned_ordinals, vec![vec![0, 1], vec![2, 3]]);
        assert_eq!(stats.max_bin_span_files, 2);
    }

    #[test]
    fn test_ordered_compact_bins_do_not_merge_non_adjacent_files() {
        let (bins, _) = plan_compaction_bins_in_stable_order(
            vec![
                candidate(0, 8),
                candidate(1, 8),
                candidate(2, 2),
                candidate(3, 2),
            ],
            10,
        );

        let planned_ordinals = bins.iter().map(ordinals).collect::<Vec<_>>();

        assert_eq!(planned_ordinals, vec![vec![0], vec![1, 2], vec![3]]);
        assert!(
            planned_ordinals
                .iter()
                .all(|bin| { bin.windows(2).all(|window| window[1] == window[0] + 1) })
        );
    }

    #[test]
    fn test_ordered_compact_bins_respect_ordinal_gaps() {
        let (bins, stats) =
            plan_compaction_bins_in_stable_order(vec![candidate(0, 3), candidate(2, 3)], 10);

        let planned_ordinals = bins.iter().map(ordinals).collect::<Vec<_>>();

        assert_eq!(planned_ordinals, vec![vec![0], vec![2]]);
        assert_eq!(stats.max_bin_span_files, 1);
    }

    #[test]
    fn test_ordered_compact_bins_track_span_and_displacement() {
        let (_, stats) = plan_compaction_bins_in_stable_order(
            vec![
                candidate(0, 3),
                candidate(1, 3),
                candidate(2, 3),
                candidate(3, 9),
            ],
            10,
        );

        assert_eq!(stats.planner_strategy, PlannerStrategy::PreserveLocality);
        assert!(stats.preserved_stable_order);
        assert_eq!(stats.max_bin_span_files, 3);
    }

    fn zorder_input(sizes: &[u64]) -> MergeBin {
        let mut bin = MergeBin::new();
        for (ordinal, size) in sizes.iter().enumerate() {
            bin.add(candidate(ordinal, *size).add);
        }
        bin
    }

    #[test]
    fn test_zorder_bins_without_limit_keep_whole_partition() {
        let bins = plan_zorder_bins(zorder_input(&[6, 3, 6, 3]), None).unwrap();

        let planned_ordinals = bins.iter().map(ordinals).collect::<Vec<_>>();
        assert_eq!(planned_ordinals, vec![vec![0, 1, 2, 3]]);
    }

    #[test]
    fn test_zorder_bins_split_at_input_limit() {
        let bins = plan_zorder_bins(zorder_input(&[6, 3, 6, 4, 10]), NonZeroU64::new(10)).unwrap();

        let planned_ordinals = bins.iter().map(ordinals).collect::<Vec<_>>();
        assert_eq!(planned_ordinals, vec![vec![0, 1], vec![2, 3], vec![4]]);
    }

    #[test]
    fn test_zorder_bins_reject_file_larger_than_limit() {
        let err = plan_zorder_bins(zorder_input(&[3, 11]), NonZeroU64::new(10)).unwrap_err();

        assert!(err.to_string().contains("part-1.parquet is 11 bytes"));
    }

    #[test]
    fn test_optimize_input_target_size_must_fit_i64() {
        let input = OptimizeInput {
            target_size: std::num::NonZeroU64::new(i64::MAX as u64 + 1).unwrap(),
            predicate: None,
        };

        let err = crate::protocol::DeltaOperation::try_from(input).unwrap_err();
        assert!(err.to_string().contains("optimize target_size"));
        assert!(err.to_string().contains("i64::MAX"));
    }

    #[tokio::test]
    async fn test_bin_scan_replays_only_the_bin_files() -> DeltaResult<()> {
        use crate::delta_datafusion::{FileSelection, MissingSelectedFilePolicy, create_session};
        use crate::test_utils::TestTables;
        use crate::test_utils::object_store::{
            drain_recorded_object_store_operations, recording_log_store,
        };

        let table = TestTables::Delta0_8_0SpecialPartitioned
            .table_builder()?
            .load()
            .await?;
        let (log_store, mut operations) = recording_log_store(table.log_store());
        let snapshot = table.state()?.snapshot().clone();
        let files: Vec<LogicalFileView> = snapshot
            .file_views(log_store.as_ref(), None)
            .try_collect()
            .await?;
        let bin_file = files
            .iter()
            .find(|file| file.partition_values_map()["x"].as_deref() == Some("B B"))
            .expect("file for partition B B");
        let mut bin = MergeBin::from_file(bin_file.to_add());
        bin.scan_rows = Some(LogicalFileView::scan_rows(&[bin_file])?);
        let factory = SelectedFileScanFactory {
            snapshot: snapshot.clone(),
            log_store: log_store.clone(),
            scan_config: DeltaScanConfig::default(),
            version: snapshot.version(),
        };
        let provider = factory.provider_for(&bin)?;
        let (seed_version, seed_rows) = provider.seed_rows().expect("bin seed").clone();

        // Request both files so the rows of the bin alone determine which files are read.
        let selection = FileSelection::from_adds(files.iter().map(|file| file.to_add()))
            .with_missing_file_policy(MissingSelectedFilePolicy::Ignore);
        // A session has a store for local files already, so register the recording one.
        let session = create_session().into_inner();
        session.register_object_store(log_store.root_url(), log_store.root_object_store());
        drain_recorded_object_store_operations(&mut operations).await;
        let provider = provider
            .with_file_selection(selection)
            .with_seed_rows(seed_version, seed_rows);
        let batches = session
            .read_table(Arc::new(provider))?
            .select_columns(&["x"])?
            .collect()
            .await?;
        datafusion::assert_batches_eq!(
            &["+-----+", "| x   |", "+-----+", "| B B |", "+-----+"],
            &batches
        );

        // The table state holds no files, and the scan did not read the log to get them.
        assert!(!snapshot.has_materialized_files_for_test());
        let log_reads: Vec<_> = drain_recorded_object_store_operations(&mut operations)
            .await
            .into_iter()
            .filter(|operation| operation.is_log_replay_read())
            .collect();
        assert!(
            log_reads.is_empty(),
            "the bin scan read the log: {log_reads:?}"
        );

        // The same scan without the rows of the bin has to read the log.
        bin.scan_rows = None;
        session
            .read_table(Arc::new(factory.provider_for(&bin)?))?
            .select_columns(&["x"])?
            .collect()
            .await?;
        assert!(
            drain_recorded_object_store_operations(&mut operations)
                .await
                .iter()
                .any(|operation| operation.is_log_replay_read())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_planned_bins_keep_the_scan_rows_of_their_files() -> DeltaResult<()> {
        use crate::delta_datafusion::create_session;
        use crate::test_utils::TestTables;
        use crate::{FilterOp, FilterValue};

        // The table has one file in each of its two partitions.
        let table = TestTables::Delta0_8_0SpecialPartitioned
            .table_builder()?
            .load()
            .await?;
        let snapshot = table.state()?.snapshot();
        let filters = [("x", FilterOp::Eq, FilterValue::Scalar("B B"))];
        let plan = create_merge_plan(
            table.log_store().as_ref(),
            OptimizeType::ZOrder(vec!["y".to_string()]),
            snapshot,
            &filters,
            None,
            DeltaWriterProperties::default(),
            create_session().into_inner().state(),
        )
        .await?;
        let OptimizeOperations::ZOrder(_, partitions) = &plan.operations else {
            panic!("expected a z-order plan");
        };
        let bins: Vec<&MergeBin> = partitions.values().flat_map(|(_, bins)| bins).collect();
        assert_eq!(bins.len(), 1);
        assert_eq!(bins[0].files.len(), 1);
        assert_eq!(
            bins[0].files[0].partition_values["x"].as_deref(),
            Some("B B")
        );
        let rows = bins[0].scan_rows.clone().expect("the bin has its rows");
        assert_eq!(rows.num_rows(), 1);
        assert_eq!(LogicalFileView::new(rows, 0).path(), bins[0].files[0].path);

        // Planning leaves the table state without files.
        assert!(!snapshot.has_materialized_files_for_test());
        Ok(())
    }
}

pub(super) mod util {
    use super::*;
    use futures::Future;
    use tokio::task::JoinError;

    pub async fn flatten_join_error<T, E>(
        future: impl Future<Output = Result<Result<T, E>, JoinError>>,
    ) -> Result<T, DeltaTableError>
    where
        E: Into<DeltaTableError>,
    {
        match future.await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => Err(error.into()),
            Err(error) => Err(DeltaTableError::GenericError {
                source: Box::new(error),
            }),
        }
    }
}

/// Z-order utilities
pub(super) mod zorder {
    use super::*;

    use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
    use arrow_array::{Array, ArrayRef, BinaryArray};
    use arrow_buffer::bit_iterator::BitIndexIterator;
    use arrow_buffer::bit_util::set_bit_raw;
    use arrow_row::{RowConverter, SortField};
    use arrow_schema::ArrowError;
    // use arrow_schema::Schema as ArrowSchema;

    pub use self::datafusion::ZOrderExecContext;

    pub(super) mod datafusion {
        use super::*;
        use url::Url;

        use ::datafusion::common::DataFusionError;
        use ::datafusion::logical_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
            Volatility,
        };
        use ::datafusion::prelude::SessionContext;
        use arrow_schema::DataType;
        use itertools::Itertools;

        pub const ZORDER_UDF_NAME: &str = "zorder_key";

        pub struct ZOrderExecContext {
            pub columns: Arc<[String]>,
            pub ctx: SessionContext,
        }

        impl ZOrderExecContext {
            pub fn new(
                columns: Vec<String>,
                session: SessionState,
                object_store_ref: ObjectStoreRef,
            ) -> Result<Self, DataFusionError> {
                let columns = columns.into();

                let ctx = SessionContext::new_with_state(session);
                ctx.register_udf(ScalarUDF::from(datafusion::ZOrderUDF));
                ctx.register_object_store(&Url::parse("delta-rs://").unwrap(), object_store_ref);
                Ok(Self { columns, ctx })
            }
        }

        // DataFusion UDF impl for zorder_key
        #[derive(Debug, Hash, PartialEq, Eq)]
        pub struct ZOrderUDF;

        impl ScalarUDFImpl for ZOrderUDF {
            fn name(&self) -> &str {
                ZORDER_UDF_NAME
            }

            fn signature(&self) -> &Signature {
                static SIGNATURE: std::sync::LazyLock<Signature> =
                    std::sync::LazyLock::new(|| Signature {
                        type_signature: TypeSignature::VariadicAny,
                        volatility: Volatility::Immutable,
                        parameter_names: Some(vec![]),
                    });
                &SIGNATURE
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
                Ok(DataType::Binary)
            }

            fn invoke_with_args(
                &self,
                args: ScalarFunctionArgs,
            ) -> ::datafusion::common::Result<ColumnarValue> {
                zorder_key_datafusion(&args.args)
            }
        }

        /// Datafusion zorder UDF body
        fn zorder_key_datafusion(
            columns: &[ColumnarValue],
        ) -> Result<ColumnarValue, DataFusionError> {
            debug!(num_columns = columns.len(), "zorder_key_datafusion invoked");
            let length = columns
                .iter()
                .map(|col| match col {
                    ColumnarValue::Array(array) => array.len(),
                    ColumnarValue::Scalar(_) => 1,
                })
                .max()
                .ok_or(DataFusionError::NotImplemented(
                    "z-order on zero columns.".to_string(),
                ))?;
            let columns: Vec<ArrayRef> = columns
                .iter()
                .map(|col| col.clone().into_array(length))
                .try_collect()?;
            let array = zorder_key(&columns)?;
            Ok(ColumnarValue::Array(array))
        }

        #[cfg(test)]
        mod tests {
            use super::*;
            use ::datafusion::assert_batches_eq;
            use arrow_array::{Int32Array, StringArray};
            use arrow_ord::sort::sort_to_indices;
            use arrow_schema::Field;
            use arrow_select::take::take;
            use rand::RngExt;

            #[test]
            fn test_order() {
                let int: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));
                let str: ArrayRef = Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("x"),
                    Some("a"),
                    Some("x"),
                    None,
                ]));
                let int_large: ArrayRef = Arc::new(Int32Array::from(vec![10000, 2000, 300, 40, 5]));
                let batch = RecordBatch::try_from_iter(vec![
                    ("int", int),
                    ("str", str),
                    ("int_large", int_large),
                ])
                .unwrap();

                let expected_1 = vec![
                    "+-----+-----+-----------+",
                    "| int | str | int_large |",
                    "+-----+-----+-----------+",
                    "| 1   | a   | 10000     |",
                    "| 2   | x   | 2000      |",
                    "| 3   | a   | 300       |",
                    "| 4   | x   | 40        |",
                    "| 5   |     | 5         |",
                    "+-----+-----+-----------+",
                ];
                let expected_2 = vec![
                    "+-----+-----+-----------+",
                    "| int | str | int_large |",
                    "+-----+-----+-----------+",
                    "| 5   |     | 5         |",
                    "| 1   | a   | 10000     |",
                    "| 3   | a   | 300       |",
                    "| 2   | x   | 2000      |",
                    "| 4   | x   | 40        |",
                    "+-----+-----+-----------+",
                ];
                let expected_3 = vec![
                    "+-----+-----+-----------+",
                    "| int | str | int_large |",
                    "+-----+-----+-----------+",
                    "| 5   |     | 5         |",
                    "| 3   | a   | 300       |",
                    "| 1   | a   | 10000     |",
                    "| 4   | x   | 40        |",
                    "| 2   | x   | 2000      |",
                    "+-----+-----+-----------+",
                ];

                let expected = [expected_1, expected_2, expected_3];

                let indices = Int32Array::from(shuffled_indices().to_vec());
                let shuffled_columns = batch
                    .columns()
                    .iter()
                    .map(|c| take(c, &indices, None).unwrap())
                    .collect::<Vec<_>>();
                let shuffled_batch =
                    RecordBatch::try_new(batch.schema(), shuffled_columns).unwrap();

                for i in 1..=batch.num_columns() {
                    let columns = (0..i)
                        .map(|idx| shuffled_batch.column(idx).clone())
                        .collect::<Vec<_>>();

                    let order_keys = zorder_key(&columns).unwrap();
                    let indices = sort_to_indices(order_keys.as_ref(), None, None).unwrap();
                    let sorted_columns = shuffled_batch
                        .columns()
                        .iter()
                        .map(|c| take(c, &indices, None).unwrap())
                        .collect::<Vec<_>>();
                    let sorted_batch =
                        RecordBatch::try_new(batch.schema(), sorted_columns).unwrap();

                    assert_batches_eq!(expected[i - 1], &[sorted_batch]);
                }
            }
            fn shuffled_indices() -> [i32; 5] {
                let mut rng = rand::rng();
                let mut array = [0, 1, 2, 3, 4];
                for i in (1..array.len()).rev() {
                    let j = rng.random_range(0..=i);
                    array.swap(i, j);
                }
                array
            }

            #[tokio::test]
            async fn test_zorder_mixed_case() {
                use arrow_schema::Schema as ArrowSchema;
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("moDified", DataType::Utf8, true),
                    Field::new("ID", DataType::Utf8, true),
                    Field::new("vaLue", DataType::Int32, true),
                ]));

                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::StringArray::from(vec![
                            "2021-02-01",
                            "2021-02-01",
                            "2021-02-02",
                            "2021-02-02",
                        ])),
                        Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C", "D"])),
                        Arc::new(arrow::array::Int32Array::from(vec![1, 10, 20, 100])),
                    ],
                )
                .unwrap();
                // write some data
                let table = crate::DeltaTable::new_in_memory()
                    .write(vec![batch.clone()])
                    .with_save_mode(crate::protocol::SaveMode::Append)
                    .await
                    .unwrap();

                let res = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["moDified".into()]))
                    .await;
                assert!(res.is_ok());
            }

            /// Issue <https://github.com/delta-io/delta-rs/issues/4071>
            #[tokio::test]
            async fn test_zorder_second_run_without_new_data_is_noop() {
                use arrow_schema::Field;
                use arrow_schema::Schema as ArrowSchema;
                use futures::TryStreamExt;

                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Int32, true),
                ]));
                let batch = |ids: Vec<i64>| {
                    let values = ids.iter().map(|id| *id as i32).collect::<Vec<_>>();
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(arrow::array::Int64Array::from(ids)),
                            Arc::new(arrow::array::Int32Array::from(values)),
                        ],
                    )
                    .unwrap()
                };

                let table = DeltaTable::new_in_memory()
                    .write(vec![batch(vec![1, 3, 5])])
                    .with_save_mode(crate::protocol::SaveMode::Append)
                    .await
                    .unwrap();
                let table = table
                    .write(vec![batch(vec![2, 4, 6])])
                    .with_save_mode(crate::protocol::SaveMode::Append)
                    .await
                    .unwrap();

                let (table, metrics) = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["id".into(), "value".into()]))
                    .await
                    .unwrap();
                assert_eq!(metrics.num_files_removed, 2);
                assert!(metrics.num_files_added > 0);
                let version = table.version().unwrap();

                let (table, metrics) = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["id".into(), "value".into()]))
                    .await
                    .unwrap();
                assert_eq!(metrics.num_files_added, 0);
                assert_eq!(metrics.num_files_removed, 0);
                assert_eq!(metrics.total_files_skipped, metrics.total_considered_files);
                assert!(metrics.total_considered_files > 0);
                assert_eq!(table.version(), Some(version));

                let files = table
                    .get_active_add_actions_by_partitions(&[])
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert!(!files.is_empty());
                for file in &files {
                    let tags = file.tags().expect("z-ordered file is tagged");
                    assert_eq!(
                        tags.get("ZCUBE_ZORDER_BY")
                            .and_then(|value| value.as_deref()),
                        Some("[\"id\",\"value\"]")
                    );
                    assert_eq!(
                        tags.get("ZCUBE_ZORDER_CURVE")
                            .and_then(|value| value.as_deref()),
                        Some("zorder")
                    );
                    assert!(
                        tags.get("OPTIMIZE_TARGET_SIZE")
                            .and_then(|value| value.as_deref())
                            .is_some()
                    );
                }

                let table = table
                    .write(vec![batch(vec![7, 8, 9])])
                    .with_save_mode(crate::protocol::SaveMode::Append)
                    .await
                    .unwrap();
                let version = table.version().unwrap();
                let (table, metrics) = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["id".into(), "value".into()]))
                    .await
                    .unwrap();
                assert!(metrics.num_files_removed > 0);
                assert!(table.version().unwrap() > version);
            }

            /// Issue <https://github.com/delta-io/delta-rs/issues/2834>
            #[tokio::test]
            async fn test_zorder_space_in_partition_value() {
                use arrow_schema::Schema as ArrowSchema;
                let _ = pretty_env_logger::try_init();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("modified", DataType::Utf8, true),
                    Field::new("country", DataType::Utf8, true),
                    Field::new("value", DataType::Int32, true),
                ]));

                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::StringArray::from(vec![
                            "2021-02-01",
                            "2021-02-01",
                            "2021-02-02",
                            "2021-02-02",
                        ])),
                        Arc::new(arrow::array::StringArray::from(vec![
                            "Germany",
                            "China",
                            "Canada",
                            "Dominican Republic",
                        ])),
                        Arc::new(arrow::array::Int32Array::from(vec![1, 10, 20, 100])),
                        //Arc::new(arrow::array::StringArray::from(vec!["Dominican Republic"])),
                        //Arc::new(arrow::array::Int32Array::from(vec![100])),
                    ],
                )
                .unwrap();
                // write some data
                let table = DeltaTable::new_in_memory()
                    .write(vec![batch.clone()])
                    .with_partition_columns(vec!["country"])
                    .with_save_mode(crate::protocol::SaveMode::Overwrite)
                    .await
                    .unwrap();

                let res = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["modified".into()]))
                    .await;
                assert!(res.is_ok(), "Failed to optimize: {res:#?}");
            }

            #[tokio::test]
            async fn test_zorder_space_in_partition_value_garbage() {
                use arrow_schema::Schema as ArrowSchema;
                let _ = pretty_env_logger::try_init();
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("modified", DataType::Utf8, true),
                    Field::new("country", DataType::Utf8, true),
                    Field::new("value", DataType::Int32, true),
                ]));

                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(arrow::array::StringArray::from(vec![
                            "2021-02-01",
                            "2021-02-01",
                            "2021-02-02",
                            "2021-02-02",
                        ])),
                        Arc::new(arrow::array::StringArray::from(vec![
                            "Germany", "China", "Canada", "USA$$!",
                        ])),
                        Arc::new(arrow::array::Int32Array::from(vec![1, 10, 20, 100])),
                    ],
                )
                .unwrap();
                // write some data
                let table = DeltaTable::new_in_memory()
                    .write(vec![batch.clone()])
                    .with_partition_columns(vec!["country"])
                    .with_save_mode(crate::protocol::SaveMode::Overwrite)
                    .await
                    .unwrap();

                let res = table
                    .optimize()
                    .with_type(OptimizeType::ZOrder(vec!["modified".into()]))
                    .await;
                assert!(res.is_ok(), "Failed to optimize: {res:#?}");
            }
        }
    }

    /// Creates a new binary array containing the zorder keys for the given columns
    ///
    /// Each value is 16 bytes * number of columns. Each column is converted into
    /// its row binary representation, and then the first 16 bytes are taken.
    /// These truncated values are interleaved in the array values.
    pub fn zorder_key(columns: &[ArrayRef]) -> Result<ArrayRef, ArrowError> {
        if columns.is_empty() {
            return Err(ArrowError::InvalidArgumentError(
                "Cannot zorder empty columns".to_string(),
            ));
        }

        // length is length of first array or 1 if all scalars
        let out_length = columns[0].len();

        if columns.iter().any(|col| col.len() != out_length) {
            return Err(ArrowError::InvalidArgumentError(
                "All columns must have the same length".to_string(),
            ));
        }

        // We are taking 128 bits (16 bytes) from each value. Shorter values will be padded.
        let value_size: usize = columns.len() * 16;

        // Initialize with zeros
        let mut out: Vec<u8> = vec![0; out_length * value_size];

        for (col_pos, col) in columns.iter().enumerate() {
            set_bits_for_column(col.clone(), col_pos, columns.len(), &mut out)?;
        }

        let offsets = (0..=out_length)
            .map(|i| (i * value_size) as i32)
            .collect::<Vec<i32>>();

        let out_arr = BinaryArray::try_new(
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Buffer::from_vec(out),
            None,
        )?;

        Ok(Arc::new(out_arr))
    }

    /// Given an input array, will set the bits in the output array
    ///
    /// Arguments:
    /// * `input` - The input array
    /// * `col_pos` - The position of the column. Used to determine position
    ///   when interleaving.
    /// * `num_columns` - The number of columns in the input array. Used to
    ///   determine offset when interleaving.
    /// * `out` - The zero-initialized output buffer. Only set bits are written.
    fn set_bits_for_column(
        input: ArrayRef,
        col_pos: usize,
        num_columns: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), ArrowError> {
        // Convert array to rows
        let converter = RowConverter::new(vec![SortField::new(input.data_type().clone())])?;
        let rows = converter.convert_columns(&[input])?;

        for (row_i, row) in rows.iter().enumerate() {
            // How many bytes to get to this row's out position
            let row_offset = row_i * num_columns * 16;
            let bytes = row.as_ref();
            let prefix_bits = bytes.len().min(16) * 8;
            for bit_i in BitIndexIterator::new(bytes, 0, prefix_bits) {
                // Position of bit within the value. We place a value every
                // `num_columns` bits, offset by `col_pos` when interleaving.
                // So if there are 3 columns, and we are the second column, then
                // we place values at index: 1, 4, 7, 10, etc.
                // Keys compare from the most significant bit of each byte, while bit
                // indices start at the least significant one, hence the `^ 7`.
                let bit_pos = ((bit_i ^ 7) * num_columns) + col_pos;
                let out_pos = (row_offset * 8) + (bit_pos ^ 7);
                // Safety: we pre-sized the output vector in the outer function
                unsafe { set_bit_raw(out.as_mut_ptr(), out_pos) };
            }
        }

        Ok(())
    }

    #[cfg(test)]
    mod test {
        use arrow_array::{
            StringArray, UInt8Array, cast::as_generic_binary_array, new_empty_array,
        };
        use arrow_schema::DataType;

        use super::*;
        use crate::ensure_table_uri;

        #[test]
        fn test_rejects_no_columns() {
            let columns = vec![];
            let result = zorder_key(&columns);
            assert!(result.is_err());
        }

        #[test]
        fn test_handles_no_rows() {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(new_empty_array(&DataType::Int64)),
                Arc::new(new_empty_array(&DataType::Utf8)),
            ];
            let result = zorder_key(columns.as_slice());
            assert!(result.is_ok());
            let result = result.unwrap();
            assert_eq!(result.len(), 0);
        }

        #[test]
        fn test_basics() {
            let columns: Vec<ArrayRef> = vec![
                // Small strings
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
                // Strings of various sizes
                Arc::new(StringArray::from(vec![
                    "delta-rs: A native Rust library for Delta Lake, with bindings into Python",
                    "cat",
                    "",
                ])),
                Arc::new(UInt8Array::from(vec![Some(1), Some(4), None])),
            ];
            let result = zorder_key(columns.as_slice()).unwrap();
            assert_eq!(result.len(), 3);
            assert_eq!(result.data_type(), &DataType::Binary);
            assert_eq!(result.null_count(), 0);

            let data: &BinaryArray = as_generic_binary_array(result.as_ref());
            assert_eq!(data.value_data().len(), 3 * 16 * 3);
            assert!(data.iter().all(|x| x.unwrap().len() == 3 * 16));
            // Pins bit order, column interleaving and the 16-byte prefix.
            assert_eq!(
                data.value_data(),
                &[
                    0, 0, 49, 27, 0, 133, 9, 0, 130, 9, 4, 128, 9, 32, 128, 9, 0, 2, 1, 4, 130, 9,
                    32, 16, 9, 32, 18, 73, 36, 150, 1, 36, 16, 1, 0, 0, 8, 0, 2, 1, 0, 0, 9, 4,
                    144, 9, 0, 2, 0, 0, 49, 27, 0, 114, 9, 0, 2, 9, 32, 128, 0, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 22, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
                ]
            );
        }

        #[test]
        fn test_keeps_increasing_rows_in_order() {
            let column: ArrayRef = Arc::new(UInt8Array::from_iter_values(0..=u8::MAX));
            let keys = zorder_key(&[column.clone(), column]).unwrap();
            let keys: &BinaryArray = as_generic_binary_array(&keys);
            assert!(keys.iter().is_sorted());
        }

        #[tokio::test]
        async fn works_on_spark_table() {
            use tempfile::TempDir;
            // Create a temporary directory
            let tmp_dir = TempDir::new().expect("Failed to make temp dir");
            let table_name = "delta-1.2.1-only-struct-stats";

            // Copy recursively from the test data directory to the temporary directory
            let source_path = format!("../test/tests/data/{table_name}");
            fs_extra::dir::copy(source_path, tmp_dir.path(), &Default::default()).unwrap();

            let table_uri =
                ensure_table_uri(tmp_dir.path().join(table_name).to_str().unwrap()).unwrap();
            // Run optimize
            let (_, metrics) = DeltaTable::try_from_url(table_uri)
                .await
                .unwrap()
                .optimize()
                .await
                .unwrap();

            // Verify it worked
            assert_eq!(metrics.num_files_added, 1);
        }
    }
}

/// Compaction used to publish bins in plan order and only checked
/// `min_commit_interval` when that stream yielded. A slow bin at the head of
/// the window then held finished bins out of the log until it completed.
#[cfg(test)]
mod compaction_commit_tests {
    use std::collections::{BTreeSet, HashSet};
    use std::fmt::{self, Debug, Display};
    use std::num::NonZeroU64;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use async_trait::async_trait;
    use bytes::Bytes;
    use delta_kernel::Engine;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };
    use tokio::sync::watch;

    use crate::DeltaTable;
    use crate::kernel::{Action, Version};
    use crate::logstore::{Committer, LogStore, LogStoreConfig, LogStoreRef, get_actions};
    use crate::protocol::SaveMode;

    /// How long a finished bin must wait before it may be committed. Longer
    /// than rewriting two tiny files, so the commit is not due on the yield
    /// itself.
    const COMMIT_INTERVAL: Duration = Duration::from_millis(500);

    struct ReadGate {
        paths: Mutex<HashSet<String>>,
        seen: Mutex<Vec<String>>,
        blocked: watch::Sender<bool>,
        release: watch::Sender<bool>,
    }

    impl ReadGate {
        fn new() -> (Arc<Self>, watch::Receiver<bool>) {
            let (blocked, blocked_rx) = watch::channel(false);
            let (release, _) = watch::channel(false);
            let gate = Arc::new(Self {
                paths: Mutex::new(HashSet::new()),
                seen: Mutex::new(Vec::new()),
                blocked,
                release,
            });
            (gate, blocked_rx)
        }

        fn release(&self) {
            let _ = self.release.send(true);
        }

        async fn wait_if_gated(&self, location: &Path) {
            let loc = location.as_ref().to_string();
            {
                let mut seen = self.seen.lock().unwrap();
                if seen.len() < 40 {
                    seen.push(loc.clone());
                }
            }
            let gated = self
                .paths
                .lock()
                .unwrap()
                .iter()
                .any(|path| path_matches(&loc, path));
            if !gated {
                return;
            }
            let _ = self.blocked.send(true);
            let mut release = self.release.subscribe();
            let _ = release.wait_for(|released| *released).await;
        }
    }

    struct ReleaseOnDrop(Arc<ReadGate>);

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            self.0.release();
        }
    }

    fn path_matches(location: &str, gated: &str) -> bool {
        location == gated
            || location
                .strip_suffix(gated)
                .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('/'))
    }

    struct GatedStore {
        inner: Arc<dyn ObjectStore>,
        gate: Arc<ReadGate>,
    }

    impl Display for GatedStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("GatedStore")
        }
    }

    impl Debug for GatedStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("GatedStore")
        }
    }

    #[async_trait]
    impl ObjectStore for GatedStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.gate.wait_if_gated(location).await;
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    struct GatedLogStore {
        inner: LogStoreRef,
        prefixed: Arc<GatedStore>,
        root: Arc<GatedStore>,
    }

    #[async_trait]
    impl LogStore for GatedLogStore {
        fn name(&self) -> String {
            "GatedLogStore".into()
        }

        async fn read_commit_entry(&self, version: Version) -> crate::DeltaResult<Option<Bytes>> {
            self.inner.read_commit_entry(version).await
        }

        async fn get_latest_version(&self, start_version: Version) -> crate::DeltaResult<Version> {
            self.inner.get_latest_version(start_version).await
        }

        fn object_store(&self) -> Arc<dyn ObjectStore> {
            self.prefixed.clone()
        }

        fn root_object_store(&self) -> Arc<dyn ObjectStore> {
            self.root.clone()
        }

        fn engine(&self) -> Arc<dyn Engine> {
            self.inner.engine()
        }

        fn committer(&self) -> Arc<dyn Committer> {
            self.inner.committer()
        }

        fn config(&self) -> &LogStoreConfig {
            self.inner.config()
        }
    }

    fn batch(schema: &Arc<ArrowSchema>, start: i32) -> RecordBatch {
        let ids: Vec<i32> = (start..start + 50).collect();
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
    }

    /// Four small files planned as two bins of two, with reads of the first
    /// planned bin held behind a gate.
    struct TwoBinFixture {
        inner: LogStoreRef,
        gated_table: DeltaTable,
        gate: Arc<ReadGate>,
        blocked: watch::Receiver<bool>,
        target: u64,
        start_version: Version,
        fast_paths: BTreeSet<String>,
    }

    async fn two_bin_fixture_with_first_bin_gated() -> TwoBinFixture {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int32,
            false,
        )]));
        let mut table = DeltaTable::new_in_memory();
        for start in [0, 100, 200, 300] {
            table = table
                .write(vec![batch(&schema, start)])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }

        let snapshot = table.state().unwrap().snapshot().clone();
        let files: Vec<_> = snapshot
            .file_views(table.log_store().as_ref(), None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(files.len(), 4, "expected one file per append");

        let sizes: Vec<u64> = files.iter().map(|file| file.size() as u64).collect();
        let first_pair = sizes[0] + sizes[1];
        let second_pair = sizes[2] + sizes[3];
        let first_three = first_pair + sizes[2];
        assert!(
            first_pair.max(second_pair) < first_three,
            "cannot split four files into two bins of two, sizes={sizes:?}"
        );
        let target = first_pair.max(second_pair);

        // file_views is newest first, which is the order compaction bins are planned.
        // Blocking the first bin leaves the second bin free to finish.
        let slow_paths: HashSet<String> = files[..2]
            .iter()
            .flat_map(|file| {
                [
                    file.path().into_owned(),
                    file.object_store_path().to_string(),
                ]
            })
            .collect();
        let fast_paths: BTreeSet<String> = files[2..]
            .iter()
            .map(|file| file.path().into_owned())
            .collect();

        let (gate, blocked) = ReadGate::new();
        *gate.paths.lock().unwrap() = slow_paths;
        let inner = table.log_store();
        let start_version = table.version().unwrap();
        let gated = Arc::new(GatedLogStore {
            prefixed: Arc::new(GatedStore {
                inner: inner.object_store(),
                gate: gate.clone(),
            }),
            root: Arc::new(GatedStore {
                inner: inner.root_object_store(),
                gate: gate.clone(),
            }),
            inner: inner.clone(),
        });
        let mut gated_table = DeltaTable::new(gated);
        gated_table.load().await.unwrap();

        TwoBinFixture {
            inner,
            gated_table,
            gate,
            blocked,
            target,
            start_version,
            fast_paths,
        }
    }

    async fn wait_until_blocked(gate: &ReadGate, blocked: &mut watch::Receiver<bool>) {
        tokio::time::timeout(
            Duration::from_secs(15),
            blocked.wait_for(|is_blocked| *is_blocked),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for a read of the first compaction bin, saw {:?}",
                gate.seen.lock().unwrap()
            )
        })
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_compact_commits_finished_bin_while_earlier_bin_is_blocked() {
        let TwoBinFixture {
            inner,
            gated_table,
            gate,
            mut blocked,
            target,
            start_version,
            fast_paths,
        } = two_bin_fixture_with_first_bin_gated().await;
        let _release = ReleaseOnDrop(gate.clone());

        let optimize = tokio::spawn(async move {
            gated_table
                .optimize()
                .with_target_size(NonZeroU64::new(target).unwrap())
                .with_max_concurrent_tasks(2)
                .with_min_commit_interval(COMMIT_INTERVAL)
                .await
        });

        wait_until_blocked(&gate, &mut blocked).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut committed_at = None;
        while tokio::time::Instant::now() < deadline {
            match inner.get_latest_version(start_version).await {
                Ok(latest) if latest > start_version => {
                    committed_at = Some(latest);
                    break;
                }
                Ok(_) | Err(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let committed_at = committed_at.unwrap_or_else(|| {
            panic!(
                "finished bin was not committed while the earlier bin was still blocked, saw {:?}",
                gate.seen.lock().unwrap()
            )
        });

        let bytes = inner
            .read_commit_entry(committed_at)
            .await
            .unwrap()
            .expect("commit just written");
        let removed: BTreeSet<String> = get_actions(committed_at, &bytes)
            .unwrap()
            .into_iter()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some(remove.path),
                _ => None,
            })
            .collect();
        assert_eq!(
            removed, fast_paths,
            "the commit while the first bin is blocked should remove only the finished bin"
        );

        gate.release();
        let (optimized, metrics) = tokio::time::timeout(Duration::from_secs(30), optimize)
            .await
            .expect("optimize did not finish after the slow bin was released")
            .expect("optimize task panicked")
            .expect("optimize failed");
        assert_eq!(metrics.num_files_added, 2);
        assert_eq!(metrics.num_files_removed, 4);
        assert_eq!(optimized.version().unwrap(), start_version + 2);
    }

    /// Bins can finish out of order, but a single commit must still list its
    /// add actions in plan order. The next compaction plans from that order,
    /// so a shuffled log breaks up neighbouring files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_compact_commits_adds_in_plan_order_when_bins_finish_out_of_order() {
        let TwoBinFixture {
            inner,
            gated_table,
            gate,
            mut blocked,
            target,
            start_version,
            ..
        } = two_bin_fixture_with_first_bin_gated().await;
        let _release = ReleaseOnDrop(gate.clone());

        let optimize = tokio::spawn(async move {
            gated_table
                .optimize()
                .with_target_size(NonZeroU64::new(target).unwrap())
                .with_max_concurrent_tasks(2)
                .await
        });

        wait_until_blocked(&gate, &mut blocked).await;

        // Let the second bin write its output before the first bin may read.
        let store = inner.object_store();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let data_files = store
                .list(None)
                .try_filter(|meta| {
                    futures::future::ready(meta.location.as_ref().ends_with(".parquet"))
                })
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .len();
            if data_files > 4 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the unblocked bin never wrote its output"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        gate.release();
        let (optimized, metrics) = tokio::time::timeout(Duration::from_secs(30), optimize)
            .await
            .expect("optimize did not finish after the slow bin was released")
            .expect("optimize task panicked")
            .expect("optimize failed");
        assert_eq!(metrics.num_files_added, 2);
        let committed_at = start_version + 1;
        assert_eq!(optimized.version().unwrap(), committed_at);

        let bytes = inner
            .read_commit_entry(committed_at)
            .await
            .unwrap()
            .expect("commit just written");
        let add_min_ids: Vec<i64> = get_actions(committed_at, &bytes)
            .unwrap()
            .into_iter()
            .filter_map(|action| match action {
                Action::Add(add) => {
                    let stats: serde_json::Value =
                        serde_json::from_str(add.stats.as_deref().unwrap()).unwrap();
                    stats["minValues"]["id"].as_i64()
                }
                _ => None,
            })
            .collect();
        // The first planned bin holds the two newest files, ids 200..350.
        assert_eq!(add_min_ids, vec![200, 0]);
    }
}
