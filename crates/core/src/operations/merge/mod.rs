//! Merge data from a source dataset with the target Delta Table based on a join
//! predicate.  A full outer join is performed which results in source and
//! target records that match, source records that do not match, or target
//! records that do not match.
//!
//! Users can specify update, delete, and insert operations for these categories
//! and specify additional predicates for finer control. The order of operations
//! specified matter.  See [`MergeBuilder`] for more information
//!
//! # Example
//! ```rust ignore
//! let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
//! let (table, metrics) = table
//!     .merge(source, col("target.id").eq(col("source.id")))
//!     .with_source_alias("source")
//!     .with_target_alias("target")
//!     .when_matched_update(|update| {
//!         update
//!             .update("value", col("source.value") + lit(1))
//!             .update("modified", col("source.modified"))
//!     })?
//!     .when_not_matched_insert(|insert| {
//!         insert
//!             .set("id", col("source.id"))
//!             .set("value", col("source.value"))
//!             .set("modified", col("source.modified"))
//!     })?
//!     .await?
//! ````
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Instant;

use arrow_schema::{DataType, Field, SchemaBuilder};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, DFSchemaRef, ScalarValue, TableReference, plan_err};
use datafusion::datasource::provider_as_source;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::build_join_schema;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{
    Expr, JoinType, cast, col, conditional_expressions::CaseBuilder, lit, when,
};
use datafusion::logical_expr::{
    Extension, LogicalPlan, LogicalPlanBuilder, UNNAMED_TABLE, UserDefinedLogicalNode,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::metrics::{MetricBuilder, MetricsSet};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion::{
    execution::context::SessionState, physical_plan::ExecutionPlan, prelude::DataFrame,
};

use delta_kernel::engine::arrow_conversion::{TryIntoArrow as _, TryIntoKernel as _};
use delta_kernel::schema::ColumnMetadataKey;
use filter::{
    DEFAULT_STREAMING_FILTER_BUFFER, try_construct_early_filter,
    try_construct_streaming_early_filter,
};
use futures::{TryStreamExt as _, future::BoxFuture};
use parquet::file::properties::WriterProperties;
use serde::Serialize;
use tracing::*;

use self::barrier::{MergeBarrier, MergeBarrierExec};
use self::source_stats::{SourceStats, SourceStatsCollector, SourceStatsExec};
use self::validation::{
    MergeValidation, MergeValidationExec, build_duplicate_match_validation_plan,
};
use crate::datafile::DeltaWriterProperties;
use crate::datafile::writer::ArrowWriterOptions;
use crate::delta_datafusion::expr::fmt_expr_to_sql;
use crate::delta_datafusion::logical::MetricObserver;
use crate::delta_datafusion::physical::{MetricObserverExec, find_metric_node, get_metric};
use crate::delta_datafusion::planner::DeltaPlanner;
use crate::delta_datafusion::utils::coerce_predicate_literals;
use crate::delta_datafusion::{
    DataFusionMixins, DeltaColumn, DeltaScanExec, DeltaScanMetaExec, DeltaScanNext,
    SessionFallbackPolicy, SessionResolveContext, create_session, normalize_path_as_file_id,
    resolve_file_column_name, resolve_session_state, update_datafusion_session,
};
use crate::delta_datafusion::{Expression, into_expr, maybe_into_expr};
use crate::kernel::schema::cast::{merge_arrow_field, merge_arrow_schema};
use crate::kernel::schema::column_mapping::ColumnMappingReuse;
use crate::kernel::transaction::{CommitBuilder, CommitProperties, PROTOCOL};
use crate::kernel::{
    ActiveAddOptions, AddStatsPolicy, DataCheck as _, Snapshot, StructTypeExt, resolve_snapshot,
};
use crate::logstore::with_operation;
use crate::logstore::{LogStore, LogStoreRef};
use crate::operations::cdc::*;
use crate::operations::common::assignment::{Assignments, resolve_assignment_key};
use crate::operations::common::cast_expr;
use crate::operations::merge::barrier::find_node;
use crate::operations::write::SchemaDelta;
use crate::operations::write::execution::write_execution_plan_v2;
use crate::operations::write::generated_columns::{gc_is_enabled, recompute_generated_columns};
use crate::protocol::{DeltaOperation, MergePredicate};
use crate::table::state::DeltaTableState;
use crate::{DeltaResult, DeltaTable, DeltaTableError};

mod barrier;
mod filter;
mod source_stats;
mod validation;

const SOURCE_COLUMN: &str = "__delta_rs_source";
const TARGET_COLUMN: &str = "__delta_rs_target";

const OPERATION_COLUMN: &str = "__delta_rs_operation";
const DELETE_COLUMN: &str = "__delta_rs_delete";
const TARGET_ROW_ORDINAL_IN_FILE_COLUMN: &str = "__delta_rs_target_row_ordinal_in_file";
pub(crate) const TARGET_INSERT_COLUMN: &str = "__delta_rs_target_insert";
pub(crate) const TARGET_UPDATE_COLUMN: &str = "__delta_rs_target_update";
pub(crate) const TARGET_DELETE_COLUMN: &str = "__delta_rs_target_delete";
pub(crate) const TARGET_COPY_COLUMN: &str = "__delta_rs_target_copy";

// Duplicate match validation markers
const TARGET_MATCH_CARDINALITY_CLASS_COLUMN: &str = "__delta_rs_match_cardinality_class";

const SOURCE_COUNT_METRIC: &str = "num_source_rows";
const TARGET_COUNT_METRIC: &str = "num_target_rows";
const TARGET_COPY_METRIC: &str = "num_copied_rows";
const TARGET_INSERTED_METRIC: &str = "num_target_inserted_rows";
const TARGET_UPDATED_METRIC: &str = "num_target_updated_rows";
const TARGET_DELETED_METRIC: &str = "num_target_deleted_rows";
const TARGET_FILES_SCANNED_METRIC: &str = "count_files_scanned";
const TARGET_FILES_SCANNED_METRIC_LEGACY: &str = "files_scanned";
const TARGET_FILES_PRUNED_METRIC: &str = "count_files_pruned";
const TARGET_FILES_SKIPPED_METRIC: &str = "count_files_skipped";
const TARGET_FILES_PRUNED_METRIC_LEGACY: &str = "files_pruned";

const SOURCE_COUNT_ID: &str = "merge_source_count";
const TARGET_COUNT_ID: &str = "merge_target_count";
const OUTPUT_COUNT_ID: &str = "merge_output_count";

/// Merge records into a Delta Table.
pub struct MergeBuilder {
    /// The join predicate
    predicate: Expression,
    /// Operations to perform when a source record and target record match
    match_operations: Vec<MergeOperationConfig>,
    /// Operations to perform on source records when they do not pair with a target record
    not_match_operations: Vec<MergeOperationConfig>,
    /// Operations to perform on target records when they do not pair with a source record
    not_match_source_operations: Vec<MergeOperationConfig>,
    ///Prefix the source columns with a user provided prefix
    source_alias: Option<String>,
    ///Prefix target columns with a user provided prefix
    target_alias: Option<String>,
    /// A snapshot of the table's state. AKA the target table in the operation
    snapshot: Option<Arc<Snapshot>>,
    /// The source data
    source: DataFrame,
    /// Whether the source is a streaming source (if true, stats deducing to prune target is disabled)
    streaming: bool,
    /// Batches in flight between a streaming source and the early filter of the target scan
    streaming_filter_buffer: usize,
    /// Enable merge schema evolution
    merge_schema: bool,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Datafusion session state relevant for executing the input plan
    state: Option<Arc<dyn Session>>,
    session_fallback_policy: SessionFallbackPolicy,
    /// How rewritten data files are encoded
    writer_properties: DeltaWriterProperties,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
    /// safe_cast determines how data types that do not match the underlying table are handled
    /// By default an error is returned
    safe_cast: bool,
}

impl MergeBuilder {
    /// Create a new [`MergeBuilder`]
    pub fn new<E: Into<Expression>>(
        log_store: LogStoreRef,
        snapshot: Option<Arc<Snapshot>>,
        predicate: E,
        source: DataFrame,
    ) -> Self {
        let predicate = predicate.into();
        Self {
            predicate,
            source,
            snapshot,
            log_store,
            source_alias: None,
            target_alias: None,
            state: None,
            session_fallback_policy: SessionFallbackPolicy::default(),
            commit_properties: CommitProperties::default(),
            writer_properties: DeltaWriterProperties::default(),
            merge_schema: false,
            match_operations: Vec::new(),
            not_match_operations: Vec::new(),
            not_match_source_operations: Vec::new(),
            safe_cast: false,
            streaming: false,
            streaming_filter_buffer: DEFAULT_STREAMING_FILTER_BUFFER,
        }
    }

    /// Update a target record when it matches with a source record
    ///
    /// The update expressions can specify both source and target columns.
    ///
    /// Multiple match clauses can be specified and their predicates are
    /// evaluated to determine if the corresponding operation are performed.
    /// Only the first clause that results in a satisfy predicate is executed.
    /// The order of match clauses matter.
    ///
    /// #Example
    /// ```rust ignore
    /// let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
    /// let (table, metrics) = table
    ///     .merge(source, col("target.id").eq(col("source.id")))
    ///     .with_source_alias("source")
    ///     .with_target_alias("target")
    ///     .when_matched_update(|update| {
    ///         update
    ///             .predicate(col("source.value").lt(lit(0)))
    ///             .update("value", lit(0))
    ///             .update("modified", col("source.modified"))
    ///     })?
    ///     .when_matched_update(|update| {
    ///         update
    ///             .update("value", col("source.value") + lit(1))
    ///             .update("modified", col("source.modified"))
    ///     })?
    ///     .await?
    /// ```
    pub fn when_matched_update<F>(mut self, builder: F) -> DeltaResult<MergeBuilder>
    where
        F: FnOnce(UpdateBuilder) -> UpdateBuilder,
    {
        let builder = builder(UpdateBuilder::default());
        let op =
            MergeOperationConfig::new(builder.predicate, builder.updates, OperationType::Update)?;
        self.match_operations.push(op);
        Ok(self)
    }

    /// Delete a target record when it matches with a source record
    ///
    /// Multiple match clauses can be specified and their predicates are
    /// evaluated to determine if the corresponding operation are performed.
    /// Only the first clause that results in a satisfy predicate is executed.
    /// The order of match clauses matter.
    ///
    /// #Example
    /// ```rust ignore
    /// let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
    /// let (table, metrics) = table
    ///     .merge(source, col("target.id").eq(col("source.id")))
    ///     .with_source_alias("source")
    ///     .with_target_alias("target")
    ///     .when_matched_delete(|delete| {
    ///         delete.predicate(col("source.delete"))
    ///     })?
    ///     .await?
    /// ```
    pub fn when_matched_delete<F>(mut self, builder: F) -> DeltaResult<MergeBuilder>
    where
        F: FnOnce(DeleteBuilder) -> DeleteBuilder,
    {
        let builder = builder(DeleteBuilder::default());
        let op = MergeOperationConfig::new(
            builder.predicate,
            HashMap::default(),
            OperationType::Delete,
        )?;
        self.match_operations.push(op);
        Ok(self)
    }

    /// Insert a source record when it does not match with a target record
    ///
    /// Multiple not match clauses can be specified and their predicates are
    /// evaluated to determine if the corresponding operation are performed.
    /// Only the first clause that results in a satisfy predicate is executed.
    /// The order of not match clauses matter.
    ///
    /// #Example
    /// ```rust ignore
    /// let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
    /// let (table, metrics) = table
    ///     .merge(source, col("target.id").eq(col("source.id")))
    ///     .with_source_alias("source")
    ///     .with_target_alias("target")
    ///     .when_not_matched_insert(|insert| {
    ///         insert
    ///             .set("id", col("source.id"))
    ///             .set("value", col("source.value"))
    ///             .set("modified", col("source.modified"))
    ///     })?
    ///     .await?
    /// ```
    pub fn when_not_matched_insert<F>(mut self, builder: F) -> DeltaResult<MergeBuilder>
    where
        F: FnOnce(InsertBuilder) -> InsertBuilder,
    {
        let builder = builder(InsertBuilder::default());
        let op = MergeOperationConfig::new(builder.predicate, builder.set, OperationType::Insert)?;
        self.not_match_operations.push(op);
        Ok(self)
    }

    /// Update a target record when it does not match with a
    /// source record
    ///
    /// The update expressions can specify only target columns.
    ///
    /// Multiple source not match clauses can be specified and their predicates
    /// are evaluated to determine if the corresponding operation are performed.
    /// Only the first clause that results in a satisfy predicate is executed.
    /// The order of source not match clauses matter.
    ///
    /// #Example
    /// ```rust ignore
    /// let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
    /// let (table, metrics) = table
    ///     .merge(source, col("target.id").eq(col("source.id")))
    ///     .with_source_alias("source")
    ///     .with_target_alias("target")
    ///     .when_not_matched_by_source_update(|update| {
    ///         update
    ///             .update("active", lit(false))
    ///             .update("to_dt", lit("2023-07-11"))
    ///     })?
    ///     .await?
    /// ```
    pub fn when_not_matched_by_source_update<F>(mut self, builder: F) -> DeltaResult<MergeBuilder>
    where
        F: FnOnce(UpdateBuilder) -> UpdateBuilder,
    {
        let builder = builder(UpdateBuilder::default());
        let op =
            MergeOperationConfig::new(builder.predicate, builder.updates, OperationType::Update)?;
        self.not_match_source_operations.push(op);
        Ok(self)
    }

    /// Delete a target record when it does not match with a source record
    ///
    /// Multiple source "not match" clauses can be specified and their predicates
    /// are evaluated to determine if the corresponding operations are performed.
    /// Only the first clause that results in a satisfy predicate is executed.
    /// The order of source "not match" clauses matter.
    ///
    /// #Example
    /// ```rust ignore
    /// let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
    /// let (table, metrics) = table
    ///     .merge(source, col("target.id").eq(col("source.id")))
    ///     .with_source_alias("source")
    ///     .with_target_alias("target")
    ///     .when_not_matched_by_source_delete(|delete| {
    ///         delete
    ///     })?
    ///     .await?
    /// ```
    pub fn when_not_matched_by_source_delete<F>(mut self, builder: F) -> DeltaResult<MergeBuilder>
    where
        F: FnOnce(DeleteBuilder) -> DeleteBuilder,
    {
        let builder = builder(DeleteBuilder::default());
        let op = MergeOperationConfig::new(
            builder.predicate,
            HashMap::default(),
            OperationType::Delete,
        )?;
        self.not_match_source_operations.push(op);
        Ok(self)
    }

    /// Rename columns in the source dataset to have a prefix of `alias`.`original column name`
    pub fn with_source_alias<S: ToString>(mut self, alias: S) -> Self {
        self.source_alias = Some(alias.to_string());
        self
    }

    /// Rename columns in the target dataset to have a prefix of `alias`.`original column name`
    pub fn with_target_alias<S: ToString>(mut self, alias: S) -> Self {
        self.target_alias = Some(alias.to_string());
        self
    }
    /// Add Schema Write Mode
    pub fn with_merge_schema(mut self, merge_schema: bool) -> Self {
        self.merge_schema = merge_schema;
        self
    }

    /// Set the DataFusion session used for planning and execution.
    ///
    /// The provided `state` should wrap a concrete `datafusion::execution::context::SessionState`.
    ///
    /// If `state` is not a `SessionState`, the default policy is to log a warning and fall back to
    /// internal defaults. To make this strict (error instead), set
    /// `with_session_fallback_policy(SessionFallbackPolicy::RequireSessionState)`.
    ///
    /// Example: `Arc::new(create_session().state())`.
    pub fn with_session_state(mut self, state: Arc<dyn Session>) -> Self {
        self.state = Some(state);
        self
    }

    /// Control how delta-rs resolves the provided session when it is not a concrete `SessionState`.
    ///
    /// Defaults to `SessionFallbackPolicy::InternalDefaults` to preserve existing behavior.
    pub fn with_session_fallback_policy(mut self, policy: SessionFallbackPolicy) -> Self {
        self.session_fallback_policy = policy;
        self
    }

    /// Additional metadata to be added to commit info
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }

    /// Writer properties passed to parquet writer for when files are rewritten
    pub fn with_writer_properties(mut self, writer_properties: WriterProperties) -> Self {
        self.writer_properties = self
            .writer_properties
            .with_parquet_properties(writer_properties);
        self
    }

    /// Arrow writer options passed to the parquet writer for when files are rewritten
    pub fn with_arrow_options(mut self, arrow_options: ArrowWriterOptions) -> Self {
        self.writer_properties = self.writer_properties.with_arrow_options(arrow_options);
        self
    }

    /// How the rewritten data files are encoded. Fields set on `writer_properties`
    /// replace what the builder holds so far, unset fields keep it, so this composes
    /// with the other setters in any order. An unset target file size or stats
    /// config falls back to the table's.
    pub fn with_delta_writer_properties(
        mut self,
        writer_properties: DeltaWriterProperties,
    ) -> Self {
        self.writer_properties = self.writer_properties.merge(writer_properties);
        self
    }

    /// Specify whether MERGE uses safe casts when casting update and insert
    /// expressions to the table's schema. When enabled, failed casts yield null
    /// for target columns that allow null values. When disabled, failed casts
    /// return an error. A failed safe cast into a column that does not allow
    /// null values still fails the write constraint check.
    ///
    /// Example (column's type is int):
    /// Input               Output
    /// 123         ->      123
    /// Test123     ->      null
    pub fn with_safe_cast(mut self, safe_cast: bool) -> Self {
        self.safe_cast = safe_cast;
        self
    }

    /// Set streaming mode execution
    pub fn with_streaming(mut self, streaming: bool) -> Self {
        self.streaming = streaming;
        self
    }

    /// Set the number of source batches in flight to the early filter of a streaming source.
    ///
    /// The early filter collects the source values that skip target files while the join reads
    /// the source. A larger buffer lets the join read ahead of the collection, at the cost of
    /// memory. Only used with [`Self::with_streaming`]. Default is 4.
    pub fn with_streaming_filter_buffer(mut self, buffer: usize) -> Self {
        self.streaming_filter_buffer = buffer;
        self
    }
}

#[derive(Default)]
/// Builder for update clauses
pub struct UpdateBuilder {
    /// Only update records that match the predicate
    predicate: Option<Expression>,
    /// How to update columns in the target table
    updates: HashMap<DeltaColumn, Expression>,
}

impl UpdateBuilder {
    /// Perform the update operation when the predicate is satisfied
    pub fn predicate<E: Into<Expression>>(mut self, predicate: E) -> Self {
        self.predicate = Some(predicate.into());
        self
    }

    /// How a column from the target table should be updated.
    /// In the match case the expression may contain both source and target columns.
    /// In the source not match case the expression may only contain target columns
    ///
    /// `column` names a target column, or a field of a struct column such as `s.a`. The other
    /// fields of the struct keep their value.
    pub fn update<C: Into<DeltaColumn>, E: Into<Expression>>(
        mut self,
        column: C,
        expression: E,
    ) -> Self {
        self.updates.insert(column.into(), expression.into());
        self
    }
}

/// Builder for insert clauses
#[derive(Default)]
pub struct InsertBuilder {
    /// Only insert records that match the predicate
    predicate: Option<Expression>,
    /// What value each column is inserted with
    set: HashMap<DeltaColumn, Expression>,
}

impl InsertBuilder {
    /// Perform the insert operation when the predicate is satisfied
    pub fn predicate<E: Into<Expression>>(mut self, predicate: E) -> Self {
        self.predicate = Some(predicate.into());
        self
    }

    /// Which values to insert into the target tables. If a target column is not
    /// specified then null is inserted.
    ///
    /// `column` names a target column, or a field of a struct column such as `s.a`. The other
    /// fields of the struct are null.
    pub fn set<C: Into<DeltaColumn>, E: Into<Expression>>(
        mut self,
        column: C,
        expression: E,
    ) -> Self {
        self.set.insert(column.into(), expression.into());
        self
    }
}

/// Builder for delete clauses
#[derive(Default)]
pub struct DeleteBuilder {
    predicate: Option<Expression>,
}

impl DeleteBuilder {
    /// Delete a record when the predicate is satisfied
    pub fn predicate<E: Into<Expression>>(mut self, predicate: E) -> Self {
        self.predicate = Some(predicate.into());
        self
    }
}

#[derive(Debug, Copy, Clone)]
enum OperationType {
    Update,
    Delete,
    SourceDelete,
    Insert,
    Copy,
}

// Records whether a matched pair entered duplicate validation, not the final write path operation
// chosen for the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
enum MatchParticipationClass {
    Ignore = 0,
    MatchedNoop = 1,
    MatchedUnconditionalDelete = 2,
    MatchedAction = 3,
}

//Encapsute the User's Merge configuration for later processing
struct MergeOperationConfig {
    /// Which records to update
    predicate: Option<Expression>,
    /// How to update columns in a record that match the predicate
    operations: HashMap<DeltaColumn, Expression>,
    r#type: OperationType,
}

struct MergeOperation {
    /// Which records to update
    predicate: Option<Expr>,
    /// How to update columns in a record that match the predicate
    operations: Assignments,
    r#type: OperationType,
    /// Duplicate-match validation class for this operation.
    match_participation_class: MatchParticipationClass,
}

impl MergeOperation {
    /// `schema` is the schema of the joined source and target, which the expressions read.
    /// `key_schema` holds the columns that an assignment key can name.
    fn try_from(
        config: MergeOperationConfig,
        schema: &DFSchema,
        key_schema: &DFSchema,
        state: &dyn Session,
    ) -> DeltaResult<MergeOperation> {
        let operations = config
            .operations
            .into_iter()
            .map(|(key, expression)| {
                let key = resolve_assignment_key(&key, key_schema, state)?;
                Ok((key, into_expr(expression, schema, state)?))
            })
            .collect::<DeltaResult<Vec<_>>>()?;

        Ok(MergeOperation {
            predicate: maybe_into_expr(config.predicate, schema, state)?,
            operations: Assignments::try_new(operations)?,
            r#type: config.r#type,
            match_participation_class: MatchParticipationClass::Ignore,
        })
    }

    fn into_matched(mut self) -> Self {
        self.match_participation_class = match self.r#type {
            OperationType::Delete if self.predicate.is_none() => {
                MatchParticipationClass::MatchedUnconditionalDelete
            }
            OperationType::Delete | OperationType::Update => MatchParticipationClass::MatchedAction,
            OperationType::Copy => MatchParticipationClass::MatchedNoop,
            OperationType::Insert | OperationType::SourceDelete => MatchParticipationClass::Ignore,
        };
        self
    }
}

impl MergeOperationConfig {
    pub fn new(
        predicate: Option<Expression>,
        operations: HashMap<DeltaColumn, Expression>,
        r#type: OperationType,
    ) -> DeltaResult<Self> {
        Ok(MergeOperationConfig {
            predicate,
            operations,
            r#type,
        })
    }
}

#[derive(Default, Serialize, Debug)]
/// Metrics for the Merge Operation
pub struct MergeMetrics {
    /// Number of rows in the source data
    pub num_source_rows: usize,
    /// Number of rows inserted into the target table
    pub num_target_rows_inserted: usize,
    /// Number of rows updated in the target table
    pub num_target_rows_updated: usize,
    /// Number of rows deleted in the target table
    pub num_target_rows_deleted: usize,
    /// Number of target rows copied
    pub num_target_rows_copied: usize,
    /// Total number of rows written out
    pub num_output_rows: usize,
    /// Amount of files considered during table scan
    pub num_target_files_scanned: usize,
    /// Amount of files not considered (pruned) during table scan
    pub num_target_files_skipped_during_scan: usize,
    /// Number of files added to the sink(target)
    pub num_target_files_added: usize,
    /// Number of files removed from the sink(target)
    pub num_target_files_removed: usize,
    /// Time taken to execute the entire operation
    pub execution_time_ms: u64,
    /// Time taken to scan the files for matches
    pub scan_time_ms: u64,
    /// Time taken to rewrite the matched files
    pub rewrite_time_ms: u64,
}
#[derive(Clone, Debug)]
pub(crate) struct MergeMetricExtensionPlanner {}

impl MergeMetricExtensionPlanner {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {})
    }
}

#[async_trait]
impl ExtensionPlanner for MergeMetricExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(source_stats) = node.as_any().downcast_ref::<SourceStats>() {
            return Ok(Some(Arc::new(SourceStatsExec::new(
                Arc::clone(&physical_inputs[0]),
                Arc::clone(&source_stats.collector),
            ))));
        }

        if let Some(metric_observer) = node.as_any().downcast_ref::<MetricObserver>() {
            if metric_observer.id.eq(SOURCE_COUNT_ID) {
                return Ok(Some(MetricObserverExec::try_new(
                    SOURCE_COUNT_ID.into(),
                    physical_inputs,
                    |batch, metrics| {
                        MetricBuilder::new(metrics)
                            .global_counter(SOURCE_COUNT_METRIC)
                            .add(batch.num_rows());
                    },
                )?));
            }

            if metric_observer.id.eq(TARGET_COUNT_ID) {
                return Ok(Some(MetricObserverExec::try_new(
                    TARGET_COUNT_ID.into(),
                    physical_inputs,
                    |batch, metrics| {
                        MetricBuilder::new(metrics)
                            .global_counter(TARGET_COUNT_METRIC)
                            .add(batch.num_rows());
                    },
                )?));
            }

            if metric_observer.id.eq(OUTPUT_COUNT_ID) {
                return Ok(Some(MetricObserverExec::try_new(
                    OUTPUT_COUNT_ID.into(),
                    physical_inputs,
                    |batch, metrics| {
                        MetricBuilder::new(metrics)
                            .global_counter(TARGET_INSERTED_METRIC)
                            .add(
                                batch
                                    .column_by_name(TARGET_INSERT_COLUMN)
                                    .unwrap()
                                    .null_count(),
                            );
                        MetricBuilder::new(metrics)
                            .global_counter(TARGET_UPDATED_METRIC)
                            .add(
                                batch
                                    .column_by_name(TARGET_UPDATE_COLUMN)
                                    .unwrap()
                                    .null_count(),
                            );
                        MetricBuilder::new(metrics)
                            .global_counter(TARGET_DELETED_METRIC)
                            .add(
                                batch
                                    .column_by_name(TARGET_DELETE_COLUMN)
                                    .unwrap()
                                    .null_count(),
                            );
                        MetricBuilder::new(metrics)
                            .global_counter(TARGET_COPY_METRIC)
                            .add(
                                batch
                                    .column_by_name(TARGET_COPY_COLUMN)
                                    .unwrap()
                                    .null_count(),
                            );
                    },
                )?));
            }
        }

        if let Some(validation) = node.as_any().downcast_ref::<MergeValidation>() {
            if physical_inputs.len() != 1 {
                return plan_err!("MergeValidationExec expects exactly one input");
            }

            let schema = validation.input.schema();
            return Ok(Some(Arc::new(MergeValidationExec::new(
                physical_inputs.first().unwrap().clone(),
                planner.create_physical_expr(
                    &validation.file_expr,
                    schema,
                    session_state,
                    planning_ctx,
                )?,
                Arc::clone(&validation.file_column),
                Arc::clone(&validation.row_ordinal_column),
            ))));
        }

        if let Some(barrier) = node.as_any().downcast_ref::<MergeBarrier>() {
            if physical_inputs.len() != 1 {
                return plan_err!("MergeBarrierExec expects exactly one input");
            }
            let schema = barrier.input.schema();
            return Ok(Some(Arc::new(MergeBarrierExec::new(
                physical_inputs.first().unwrap().clone(),
                barrier.file_column.clone(),
                planner.create_physical_expr(&barrier.expr, schema, session_state, planning_ctx)?,
            ))));
        }

        Ok(None)
    }
}

const DUPLICATE_MATCH_MARKER_COLUMNS: &[&str] = &[
    TARGET_ROW_ORDINAL_IN_FILE_COLUMN,
    TARGET_MATCH_CARDINALITY_CLASS_COLUMN,
];

fn build_merge_barrier_validation_plan(
    input: LogicalPlan,
    state: &SessionState,
    ops: &[(Assignments, OperationType, MatchParticipationClass)],
    file_column: Arc<String>,
    needs_duplicate_match_validation: bool,
) -> DataFusionResult<LogicalPlan> {
    let merge_barrier = LogicalPlan::Extension(Extension {
        node: Arc::new(MergeBarrier {
            input,
            expr: col(file_column.as_str()),
            file_column: Arc::clone(&file_column),
        }),
    });

    if needs_duplicate_match_validation {
        build_duplicate_match_validation_plan(merge_barrier, state, ops, file_column)
    } else {
        Ok(merge_barrier)
    }
}

#[allow(clippy::too_many_arguments)]
#[tracing::instrument(skip_all, fields(operation = "merge", version = snapshot.version(), table_uri = %log_store.root_url()))]
async fn execute(
    predicate: Expression,
    source: DataFrame,
    log_store: LogStoreRef,
    snapshot: Arc<Snapshot>,
    state: SessionState,
    writer_properties: DeltaWriterProperties,
    mut commit_properties: CommitProperties,
    safe_cast: bool,
    streaming: bool,
    streaming_filter_buffer: usize,
    source_alias: Option<String>,
    target_alias: Option<String>,
    merge_schema: bool,
    match_operations: Vec<MergeOperationConfig>,
    not_match_target_operations: Vec<MergeOperationConfig>,
    not_match_source_operations: Vec<MergeOperationConfig>,
) -> DeltaResult<(Arc<Snapshot>, MergeMetrics)> {
    info!(
        operation = "merge",
        version = snapshot.version(),
        "starting merge execution"
    );

    let mut metrics = MergeMetrics::default();
    let exec_start = Instant::now();
    // Determining whether we should write change data once so that computation of change data can
    // be disabled in the common case(s)
    let should_cdc = should_write_cdc(&snapshot)?;
    // Change data may be collected and then written out at the completion of the merge

    if should_cdc {
        debug!("Executing a merge and I should write CDC!");
    }

    info!(cdc_enabled = should_cdc, "merge execution details");

    let current_metadata = snapshot.metadata();
    let merge_planner = DeltaPlanner::new();

    let state = SessionStateBuilder::new_from_existing(state)
        .with_query_planner(merge_planner)
        .build();

    let source_name = match &source_alias {
        Some(alias) => TableReference::bare(alias.to_string()),
        None => TableReference::bare(UNNAMED_TABLE),
    };

    let target_name = match &target_alias {
        Some(alias) => TableReference::bare(alias.to_string()),
        None => TableReference::bare(UNNAMED_TABLE),
    };

    let generated_col_exp = if gc_is_enabled(&snapshot) {
        Some(snapshot.schema().get_generated_columns()?)
    } else {
        None
    };
    // This is only done to provide the source columns with a correct table reference. Just renaming the columns does not work
    let source = LogicalPlanBuilder::scan(
        source_name.clone(),
        provider_as_source(source.into_view()),
        None,
    )?
    .build()?;

    let source = LogicalPlan::Extension(Extension {
        node: Arc::new(MetricObserver {
            id: SOURCE_COUNT_ID.into(),
            input: source,
            enable_pushdown: false,
        }),
    });

    let file_column = Arc::new(resolve_file_column_name(
        snapshot.input_schema().as_ref(),
        None,
    )?);

    let target_provider = provider_as_source(
        DeltaScanNext::builder()
            .with_snapshot(snapshot.clone())
            .with_log_store(log_store.clone())
            .with_session(state.clone().into())
            .with_file_column(file_column.as_str())
            .await?,
    );
    let target =
        LogicalPlanBuilder::scan(target_name.clone(), target_provider.clone(), None)?.build()?;

    let source_schema = source.schema();
    let target_schema = target.schema();
    let target_arrow_schema = Arc::new(target_schema.as_arrow().clone());

    let join_schema_df = build_join_schema(source_schema, target_schema, &JoinType::Full)?;

    let predicate = predicate.resolve(&state, Arc::new(join_schema_df.clone()))?;

    // Attempt to construct an early filter that we can apply to the Add action list and the delta scan.
    // In the case where there are partition columns in the join predicate, we can scan the source table
    // to get the distinct list of partitions affected and constrain the search to those.

    let reads_only_target = |filter: &Expr| {
        filter
            .column_refs()
            .into_iter()
            .all(|c| target.schema().index_of_column(c).is_ok())
    };

    // The `WHEN NOT MATCHED BY SOURCE` clauses touch target rows that match no source row, so the
    // early filter must keep the files those rows are in: OR their predicates onto it (#4535). An
    // unconditional clause, or one that reads a non-target column, can touch any row and forces a
    // full scan.
    let not_match_source_predicates = not_match_source_operations
        .iter()
        .map(|op| maybe_into_expr(op.predicate.clone(), &join_schema_df, &state))
        .collect::<DeltaResult<Vec<_>>>()?
        .into_iter()
        .collect::<Option<Vec<_>>>();
    let (skip_files, not_match_source_filter) = match not_match_source_predicates {
        None => (false, None),
        Some(predicates) => {
            let filter = predicates.into_iter().reduce(Expr::or);
            (filter.as_ref().is_none_or(reads_only_target), filter)
        }
    };

    // The early filter keeps source columns that the join predicate does not qualify, as in
    // `id = source_id`. Such a filter cannot skip target files.
    let target_subset_filter = if skip_files {
        try_construct_early_filter(
            predicate.clone(),
            &snapshot,
            &state,
            &source,
            &source_name,
            &target_name,
            streaming,
        )
        .await?
        .map(|filter| match &not_match_source_filter {
            Some(not_match_source_filter) => filter.or(not_match_source_filter.clone()),
            None => filter,
        })
    } else {
        None
    }
    .filter(reads_only_target)
    .map(|e| normalize_target_subset_filter(target.schema().clone(), e))
    .transpose()?;

    // Predicate will be used for conflict detection
    let commit_predicate = target_subset_filter
        .clone()
        .map(|filter| commit_predicate_sql(filter, target_alias.as_deref()))
        .transpose()?;

    debug!("Using target subset filter: {commit_predicate:?}");

    // A streaming source can be read only once, so the parts of the early filter that depend on
    // source values are built while the join reads the source. They skip target files at run time.
    let source_stats = if streaming && skip_files {
        try_construct_streaming_early_filter(
            predicate.clone(),
            &snapshot,
            &state,
            &source,
            &source_name,
            &target_name,
            streaming_filter_buffer,
        )
        .await?
        .map(|filter| {
            SourceStatsCollector::new(
                filter,
                not_match_source_filter.clone(),
                target.schema().clone(),
                target_alias.clone(),
            )
        })
    } else {
        None
    };

    // Apply the early filter only to file skipping.
    let file_skipping_predicates =
        build_file_skipping_predicates(target_subset_filter, target_alias.as_deref());
    // NOT MATCHED BY SOURCE clauses rewrite files that also hold matched rows, so every
    // duplicate match of a target row would otherwise be copied out again
    let needs_duplicate_match_validation =
        !match_operations.is_empty() || !not_match_source_operations.is_empty();
    let insert_only = !needs_duplicate_match_validation;

    let target_provider = {
        let mut builder = DeltaScanNext::builder()
            .with_snapshot(snapshot.clone())
            .with_log_store(log_store.clone())
            .with_session(state.clone().into())
            .with_file_column(file_column.as_str());

        if needs_duplicate_match_validation {
            builder = builder.with_row_index_column(TARGET_ROW_ORDINAL_IN_FILE_COLUMN);
        }

        if !file_skipping_predicates.is_empty() {
            builder = builder.with_file_skipping_predicates(file_skipping_predicates);
        }

        if let Some(source_stats) = &source_stats {
            builder = builder.with_runtime_file_filter(source_stats.runtime_file_filter());
        }

        provider_as_source(builder.await?)
    };

    let target = LogicalPlanBuilder::scan(target_name.clone(), target_provider, None)?.build()?;

    let source = match &source_stats {
        Some(collector) => LogicalPlan::Extension(Extension {
            node: Arc::new(SourceStats {
                input: source.clone(),
                collector: Arc::clone(collector).into(),
            }),
        }),
        None => source.clone(),
    };
    let source = DataFrame::new(state.clone(), source);
    let source = source.with_column(SOURCE_COLUMN, lit(true))?;

    // Not match operations imply a full scan of the target table is required, unless the merge
    // only inserts
    let enable_pushdown = insert_only
        || (not_match_source_operations.is_empty() && not_match_target_operations.is_empty());
    let target = LogicalPlan::Extension(Extension {
        node: Arc::new(MetricObserver {
            id: TARGET_COUNT_ID.into(),
            input: target,
            enable_pushdown,
        }),
    });
    let target = DataFrame::new(state.clone(), target);
    let target = target.with_column(TARGET_COLUMN, lit(true))?;

    let join = source.join(target, JoinType::Full, &[], &[], Some(predicate.clone()))?;
    let join_schema_df = join.schema().to_owned();

    // An assignment key names a target column or a struct field of one. With schema evolution it
    // can also name a column or a struct field that only the source has. The new table schema
    // cannot be used here: it is built below from the resolved keys.
    let key_schema = {
        let table_schema = snapshot.input_schema();
        let mut fields = table_schema.fields().to_vec();
        if merge_schema {
            for field in &mut fields {
                // A target column gets the fields that only the source column has. If the two
                // types do not merge, the schema evolution below gives the error.
                if let Ok(source_field) = source_schema.field_with_unqualified_name(field.name())
                    && let Ok(merged) = merge_arrow_field(field, source_field, true)
                {
                    *field = Arc::new(merged);
                }
            }
            let source_only = |field: &&Arc<arrow_schema::Field>| {
                table_schema.field_with_name(field.name()).is_err()
            };
            fields.extend(source_schema.fields().iter().filter(source_only).cloned());
        }
        let schema = arrow_schema::Schema::new(fields);
        match &target_alias {
            // `bare` keeps the alias as written. A `&str` is parsed: lowercased, split on dots.
            Some(alias) => {
                DFSchema::try_from_qualified_schema(TableReference::bare(alias.as_str()), &schema)?
            }
            None => DFSchema::try_from(schema)?,
        }
    };
    let into_operation = |op| MergeOperation::try_from(op, &join_schema_df, &key_schema, &state);

    let match_operations: Vec<MergeOperation> = match_operations
        .into_iter()
        .map(|op| into_operation(op).map(MergeOperation::into_matched))
        .collect::<Result<Vec<MergeOperation>, DeltaTableError>>()?;

    let not_match_target_operations: Vec<MergeOperation> = not_match_target_operations
        .into_iter()
        .map(into_operation)
        .collect::<Result<Vec<MergeOperation>, DeltaTableError>>()?;

    let not_match_source_operations: Vec<MergeOperation> = not_match_source_operations
        .into_iter()
        .map(into_operation)
        .collect::<Result<Vec<MergeOperation>, DeltaTableError>>()?;

    // merge_arrow_schema is used to tell whether the two schema can be merge but we use the operation statement to pick new columns
    // this avoid the side effect of adding unnecessary columns (eg. target.id = source.ID) "ID" will not be added since "id" exist in target and end user intended it to be "id"
    let mut new_schema = None;
    let mut schema_delta = SchemaDelta::default();
    if merge_schema {
        let logical_schema = snapshot.input_schema();
        // Use the table schema here. Scan-time encodings for partition columns should not
        // affect schema evolution.
        let logical_target_schema =
            DFSchema::try_from_qualified_schema(target_name.clone(), logical_schema.as_ref())?;
        let merge_schema =
            merge_arrow_schema(logical_schema, source_schema.inner().clone(), false)?;

        let mut schema_builder = SchemaBuilder::from(merge_schema.deref());

        let operations = match_operations
            .iter()
            .chain(&not_match_source_operations)
            .chain(&not_match_target_operations);
        modify_schema(
            &mut schema_builder,
            &logical_target_schema,
            source_schema,
            operations,
        )?;
        let schema = Arc::new(schema_builder.finish());
        new_schema = Some(schema.clone());
        schema_delta = SchemaDelta::try_new(
            &snapshot,
            schema.try_into_kernel()?,
            current_metadata.partition_columns(),
            ColumnMappingReuse::Always,
        )?;
    }

    let matched = col(SOURCE_COLUMN)
        .is_true()
        .and(col(TARGET_COLUMN).is_true());
    let not_matched_target = col(SOURCE_COLUMN)
        .is_true()
        .and(col(TARGET_COLUMN).is_null());
    let not_matched_source = col(SOURCE_COLUMN)
        .is_null()
        .and(col(TARGET_COLUMN))
        .is_true();

    // Plus 3 for the default operations for each match category
    let operations_size = match_operations.len()
        + not_match_source_operations.len()
        + not_match_target_operations.len()
        + 3;

    let mut when_expr = Vec::with_capacity(operations_size);
    let mut then_expr = Vec::with_capacity(operations_size);
    let mut ops: Vec<(Assignments, OperationType, MatchParticipationClass)> =
        Vec::with_capacity(operations_size);

    fn update_case(
        operations: Vec<MergeOperation>,
        ops: &mut Vec<(Assignments, OperationType, MatchParticipationClass)>,
        when_expr: &mut Vec<Expr>,
        then_expr: &mut Vec<Expr>,
        base_expr: &Expr,
    ) -> DeltaResult<Vec<MergePredicate>> {
        let mut predicates = Vec::with_capacity(operations.len());

        for op in operations {
            let predicate = match &op.predicate {
                Some(predicate) => base_expr.clone().and(predicate.to_owned()),
                None => base_expr.clone(),
            };

            when_expr.push(predicate);
            then_expr.push(lit(ops.len() as i32));

            ops.push((op.operations, op.r#type, op.match_participation_class));

            let action_type = match op.r#type {
                OperationType::Update => "update",
                OperationType::Delete => "delete",
                OperationType::Insert => "insert",
                OperationType::SourceDelete => {
                    return Err(DeltaTableError::Generic("Invalid action type".to_string()));
                }
                OperationType::Copy => {
                    return Err(DeltaTableError::Generic("Invalid action type".to_string()));
                }
            };

            let action_type = action_type.to_string();
            let predicate = op
                .predicate
                .map(|expr| fmt_expr_to_sql(&expr))
                .transpose()?;

            predicates.push(MergePredicate {
                action_type,
                predicate,
            });
        }
        Ok(predicates)
    }

    let match_operations = update_case(
        match_operations,
        &mut ops,
        &mut when_expr,
        &mut then_expr,
        &matched,
    )?;

    let not_match_target_operations = update_case(
        not_match_target_operations,
        &mut ops,
        &mut when_expr,
        &mut then_expr,
        &not_matched_target,
    )?;

    let not_match_source_operations = update_case(
        not_match_source_operations,
        &mut ops,
        &mut when_expr,
        &mut then_expr,
        &not_matched_source,
    )?;

    when_expr.push(matched.clone());
    then_expr.push(lit(ops.len() as i32));
    ops.push((
        Assignments::default(),
        OperationType::Copy,
        MatchParticipationClass::MatchedNoop,
    ));

    when_expr.push(not_matched_target);
    then_expr.push(lit(ops.len() as i32));
    ops.push((
        Assignments::default(),
        OperationType::SourceDelete,
        MatchParticipationClass::Ignore,
    ));

    when_expr.push(not_matched_source);
    then_expr.push(lit(ops.len() as i32));
    ops.push((
        Assignments::default(),
        OperationType::Copy,
        MatchParticipationClass::Ignore,
    ));

    let case = CaseBuilder::new(None, when_expr, then_expr, None).end()?;

    let mut projection = join.with_column(OPERATION_COLUMN, case)?;
    if insert_only {
        // Drop the target rows before the merge barrier buffers them. With a left anti join,
        // DataFusion would remove the target scan, which has the metrics, if the condition is
        // never true.
        projection = projection.filter(col(TARGET_COLUMN).is_null())?;
    }

    let mut new_columns = vec![];
    let mut merge_value_column_names = Vec::new();
    let mut cdc_target_preimage_column_names = Vec::new();

    let mut write_projection = Vec::new();
    let mut write_projection_with_cdf = Vec::new();

    let generated_column_names: HashSet<String> = generated_col_exp
        .iter()
        .flatten()
        .map(|generated_column| generated_column.get_name().to_string())
        .collect();
    // For each generated column that an update or insert clause doesn't set, the column that
    // flags the rows to compute it in
    let mut recompute_columns: Vec<(String, String)> = Vec::new();

    let schema = if let Some(schema) = new_schema {
        Arc::new(schema.try_into_kernel()?)
    } else {
        snapshot.schema()
    };

    for delta_field in schema.fields() {
        let mut when_expr = Vec::with_capacity(operations_size);
        let mut then_expr = Vec::with_capacity(operations_size);

        let qualifier = match &target_alias {
            Some(alias) => Some(TableReference::Bare {
                table: alias.to_owned().into(),
            }),
            None => TableReference::none(),
        };

        let name = delta_field.name();
        let is_generated = generated_column_names.contains(name);
        // The update and insert clauses that don't set this generated column, so it is computed
        let mut recompute_when = Vec::new();
        let mut recompute_then = Vec::new();
        let kernel_arrow_type: DataType = delta_field.data_type().try_into_arrow()?;
        let mut cast_type: DataType = target_arrow_schema
            .field_with_name(name)
            .ok()
            .filter(|f| !matches!(f.data_type(), DataType::Dictionary(_, _)))
            .map(|f| f.data_type().clone())
            .unwrap_or_else(|| kernel_arrow_type.clone());

        // The type of the column in the target scan. A clause that sets a field of a struct
        // takes the other fields from a value of this type.
        let target_type = target_arrow_schema
            .field_with_name(name)
            .map_or_else(|_| cast_type.clone(), |f| f.data_type().clone());

        // A column that only the source has is added by the merge
        let mut field_changed = false;
        let column = Column::new(qualifier.clone(), name);
        let is_added_column = if let Some(field) = snapshot.schema().field(name) {
            if field != delta_field {
                // The field changed, e.g. a struct gained a field. Cast every branch, including
                // the target value kept by rows that don't set it, to the merged type; missing
                // nested fields become null.
                field_changed = true;
                cast_type = kernel_arrow_type;
            }
            false
        } else {
            true
        };
        // A column the merge adds has no target value, and an insert-only merge keeps no target row
        let null_target_column = (is_added_column || insert_only)
            .then(|| cast_expr(lit(ScalarValue::Null), cast_type.clone(), safe_cast));

        for (idx, (operations, operation_type, _)) in ops.iter().enumerate() {
            // An insert has no target row, and a column that the merge adds has no target value.
            // A struct field that the clause does not set is then NULL.
            let has_current = !is_added_column && !matches!(operation_type, OperationType::Insert);
            let current = has_current.then(|| (col(column.clone()), &target_type));
            // If the merge changes the type of the column, the struct gets the new type. If
            // not, it gets the type that the target scan returns.
            let value_type = if field_changed {
                &cast_type
            } else {
                &target_type
            };
            if is_generated
                && matches!(
                    operation_type,
                    OperationType::Update | OperationType::Insert
                )
                && !operations.sets_column(name)
            {
                recompute_when.push(lit(idx as i32));
                recompute_then.push(lit(true));
            }
            let op: Expr = operations
                .column_value(name, value_type, current, safe_cast)?
                .or_else(|| null_target_column.clone())
                .unwrap_or_else(|| col(column.clone()));
            // `try_cast` can't plan struct casts that add fields (DataFusion checks them with
            // arrow's `can_cast_types`), and the merged type is a superset of the target and
            // source types, so a strict cast loses nothing.
            let op = if field_changed {
                cast(op, cast_type.clone())
            } else {
                op
            };

            when_expr.push(lit(idx as i32));
            then_expr.push(op);
        }

        let case = CaseBuilder::new(
            Some(Box::new(col(OPERATION_COLUMN))),
            when_expr,
            then_expr,
            None,
        )
        .end()?;

        let name = "__delta_rs_c_".to_owned() + delta_field.name();
        merge_value_column_names.push(name.clone());

        write_projection.push(cast_expr(
            Expr::Column(Column::from_name(name.clone())).alias(delta_field.name()),
            cast_type.clone(),
            safe_cast,
        ));

        let cdc_target_preimage_name = "__delta_rs_target_c_".to_owned() + delta_field.name();
        let cdc_target_preimage = null_target_column.clone().unwrap_or_else(|| {
            cast_expr(
                Expr::Column(Column::new(qualifier.clone(), delta_field.name())),
                cast_type.clone(),
                safe_cast && !field_changed,
            )
        });
        if should_cdc {
            cdc_target_preimage_column_names.push(cdc_target_preimage_name.clone());
            new_columns.push((cdc_target_preimage_name.clone(), cdc_target_preimage));
        }

        write_projection_with_cdf.push(
            when(
                col(CDC_COLUMN_NAME).not_eq(lit("update_preimage")),
                cast_expr(
                    Expr::Column(Column::from_name(name.clone())),
                    cast_type.clone(),
                    safe_cast,
                ),
            )
            .otherwise(cast_expr(
                Expr::Column(Column::from_name(cdc_target_preimage_name)),
                cast_type,
                safe_cast,
            ))?
            .alias(delta_field.name()),
        );
        new_columns.push((name, case));

        if !recompute_when.is_empty() {
            let recompute_name = "__delta_rs_recompute_".to_owned() + delta_field.name();
            let recompute = CaseBuilder::new(
                Some(Box::new(col(OPERATION_COLUMN))),
                recompute_when,
                recompute_then,
                Some(Box::new(lit(false))),
            )
            .end()?;
            new_columns.push((recompute_name.clone(), recompute));
            recompute_columns.push((delta_field.name().to_string(), recompute_name));
        }
    }

    write_projection_with_cdf.push(col("_change_type"));
    for (_, recompute_name) in &recompute_columns {
        let recompute = Expr::Column(Column::from_name(recompute_name));
        write_projection.push(recompute.clone());
        // The preimage of an update keeps the target's value
        write_projection_with_cdf.push(
            recompute
                .and(col(CDC_COLUMN_NAME).not_eq(lit("update_preimage")))
                .alias(recompute_name),
        );
    }

    let mut insert_when = Vec::with_capacity(ops.len());
    let mut insert_then = Vec::with_capacity(ops.len());

    let mut update_when = Vec::with_capacity(ops.len());
    let mut update_then = Vec::with_capacity(ops.len());

    let mut target_delete_when = Vec::with_capacity(ops.len());
    let mut target_delete_then = Vec::with_capacity(ops.len());

    let mut delete_when = Vec::with_capacity(ops.len());
    let mut delete_then = Vec::with_capacity(ops.len());

    let mut copy_when = Vec::with_capacity(ops.len());
    let mut copy_then = Vec::with_capacity(ops.len());

    for (idx, (_operations, r#type, _)) in ops.iter().enumerate() {
        let op = idx as i32;

        // Used to indicate the record should be dropped prior to write
        delete_when.push(lit(op));
        delete_then.push(lit(matches!(
            r#type,
            OperationType::Delete | OperationType::SourceDelete
        )));

        // Use the null count on these arrays to determine how many records satisfy the predicate
        insert_when.push(lit(op));
        insert_then.push(
            when(
                lit(matches!(r#type, OperationType::Insert)),
                lit(ScalarValue::Boolean(None)),
            )
            .otherwise(lit(false))?,
        );

        update_when.push(lit(op));
        update_then.push(
            when(
                lit(matches!(r#type, OperationType::Update)),
                lit(ScalarValue::Boolean(None)),
            )
            .otherwise(lit(false))?,
        );

        target_delete_when.push(lit(op));
        target_delete_then.push(
            when(
                lit(matches!(r#type, OperationType::Delete)),
                lit(ScalarValue::Boolean(None)),
            )
            .otherwise(lit(false))?,
        );

        copy_when.push(lit(op));
        copy_then.push(
            when(
                lit(matches!(r#type, OperationType::Copy)),
                lit(ScalarValue::Boolean(None)),
            )
            .otherwise(lit(false))?,
        );
    }

    fn build_case(when: Vec<Expr>, then: Vec<Expr>) -> DataFusionResult<Expr> {
        CaseBuilder::new(
            Some(Box::new(col(OPERATION_COLUMN))),
            when,
            then,
            Some(Box::new(lit(false))),
        )
        .end()
    }

    new_columns.push((
        DELETE_COLUMN.to_owned(),
        build_case(delete_when, delete_then)?,
    ));
    new_columns.push((
        TARGET_INSERT_COLUMN.to_owned(),
        build_case(insert_when, insert_then)?,
    ));
    new_columns.push((
        TARGET_UPDATE_COLUMN.to_owned(),
        build_case(update_when, update_then)?,
    ));
    new_columns.push((
        TARGET_DELETE_COLUMN.to_owned(),
        build_case(target_delete_when, target_delete_then)?,
    ));
    new_columns.push((
        TARGET_COPY_COLUMN.to_owned(),
        build_case(copy_when, copy_then)?,
    ));

    let new_columns = {
        let plan = projection.into_unoptimized_plan();
        let mut fields: Vec<Expr> = plan
            .schema()
            .columns()
            .iter()
            .map(|f| col(f.clone()))
            .collect();

        fields.extend(new_columns.into_iter().map(|(name, ex)| ex.alias(name)));

        LogicalPlanBuilder::from(plan).project(fields)?.build()?
    };

    // Limit the merge output to columns used by duplicate validation and CDC.
    // Later projections only need internal merge columns.
    let new_columns = {
        let mut fields = vec![
            col(file_column.as_str()),
            col(SOURCE_COLUMN),
            col(TARGET_COLUMN),
            col(OPERATION_COLUMN),
            col(DELETE_COLUMN),
            col(TARGET_INSERT_COLUMN),
            col(TARGET_UPDATE_COLUMN),
            col(TARGET_DELETE_COLUMN),
            col(TARGET_COPY_COLUMN),
        ];
        if needs_duplicate_match_validation {
            fields.push(col(TARGET_ROW_ORDINAL_IN_FILE_COLUMN));
        }

        fields.extend(
            merge_value_column_names
                .iter()
                .map(|name| Expr::Column(Column::from_name(name.clone()))),
        );
        fields.extend(
            cdc_target_preimage_column_names
                .iter()
                .map(|name| Expr::Column(Column::from_name(name.clone()))),
        );
        fields.extend(
            recompute_columns
                .iter()
                .map(|(_, name)| Expr::Column(Column::from_name(name.clone()))),
        );

        LogicalPlanBuilder::from(new_columns)
            .project(fields)?
            .build()?
    };

    let merge_output = build_merge_barrier_validation_plan(
        new_columns,
        &state,
        &ops,
        Arc::clone(&file_column),
        needs_duplicate_match_validation,
    )?;

    // We should observe the metrics before we union the merge plan with the cdf_merge plan
    // so that we get the metrics only for the merge plan.
    let operation_count = LogicalPlan::Extension(Extension {
        node: Arc::new(MetricObserver {
            id: OUTPUT_COUNT_ID.into(),
            input: merge_output,
            enable_pushdown: false,
        }),
    });

    let operation_count = DataFrame::new(state.clone(), operation_count);

    let mut projected = if should_cdc {
        // The change type of each row follows from its operation. The match is exhaustive, so a
        // new operation type can't be added without a change type.
        let mut change_type_when = Vec::with_capacity(ops.len());
        let mut change_type_then = Vec::with_capacity(ops.len());
        for (idx, (_operations, r#type, _)) in ops.iter().enumerate() {
            let change_type = match r#type {
                OperationType::Update => "update",
                OperationType::Delete => "delete",
                OperationType::SourceDelete => "source_delete",
                OperationType::Insert => "insert",
                OperationType::Copy => "copy",
            };
            change_type_when.push(lit(idx as i32));
            change_type_then.push(lit(change_type));
        }
        let change_type = CaseBuilder::new(
            Some(Box::new(col(OPERATION_COLUMN))),
            change_type_when,
            change_type_then,
            None,
        )
        .end()?;

        operation_count
            .clone()
            .with_column(CDC_COLUMN_NAME, change_type)?
            // Drop source rows that no clause accepts here, as the plan without the change data
            // feed does, so the write doesn't check their null values against the table's
            // NOT NULL columns.
            .filter(col(CDC_COLUMN_NAME).not_eq(lit("source_delete")))?
            .drop_columns(&[file_column.as_str()])? // Avoid unnest schema errors.
            .with_column(
                "__delta_rs_update_expanded",
                when(
                    col(CDC_COLUMN_NAME).eq(lit("update")), // `new_list` takes the *element* type, not the list type. DataFusion 54
                    // ignored this argument for non-empty values; 55 casts the values to it
                    // (apache/datafusion `ScalarValue::new_list`), so passing a list type here
                    // yields List(List(Utf8)) and unnest leaves a list behind.
                    lit(ScalarValue::List(ScalarValue::new_list(
                        &[
                            ScalarValue::Utf8(Some("update_preimage".into())),
                            ScalarValue::Utf8(Some("update_postimage".into())),
                        ],
                        &DataType::Utf8,
                        false,
                    ))),
                )
                .end()?,
            )?
            .unnest_columns(&["__delta_rs_update_expanded"])?
            .with_column(
                CDC_COLUMN_NAME,
                when(
                    col(CDC_COLUMN_NAME).eq(lit("update")),
                    col("__delta_rs_update_expanded"),
                )
                .otherwise(col(CDC_COLUMN_NAME))?,
            )?
            .drop_columns(&["__delta_rs_update_expanded"])?
            .select(write_projection_with_cdf)?
    } else {
        operation_count
            .filter(col(DELETE_COLUMN).is_false())?
            .select(write_projection)?
    };

    if let Some(generated_col_expressions) = &generated_col_exp {
        for (name, recompute_name) in &recompute_columns {
            let generated_columns: Vec<_> = generated_col_expressions
                .iter()
                .filter(|generated_column| generated_column.get_name() == name)
                .cloned()
                .collect();
            let plan = recompute_generated_columns(
                &state,
                projected.into_unoptimized_plan(),
                &generated_columns,
                Expr::Column(Column::from_name(recompute_name)).is_true(),
            )?;
            projected = DataFrame::new(state.clone(), plan);
        }
        let recompute_columns: Vec<Column> = recompute_columns
            .iter()
            .map(|(_, recompute_name)| Column::from_name(recompute_name))
            .collect();
        projected = projected.drop_columns(&recompute_columns)?;
    }

    let merge_final = &projected.into_unoptimized_plan();
    let write = state.create_physical_plan(merge_final).await?;

    let err = || DeltaTableError::Generic("Unable to locate expected metric node".into());
    let source_count = find_metric_node(SOURCE_COUNT_ID, &write).ok_or_else(err)?;
    let target_count = find_metric_node(TARGET_COUNT_ID, &write).ok_or_else(err)?;
    let op_count = find_metric_node(OUTPUT_COUNT_ID, &write).ok_or_else(err)?;
    let barrier = find_node::<MergeBarrierExec>(&write).ok_or_else(err)?;

    // Prefer target-branch scan metrics.
    let scan_count = find_node::<DeltaScanExec>(&target_count)
        .or_else(|| find_node::<DeltaScanMetaExec>(&target_count))
        .or_else(|| find_node::<DeltaScanExec>(&write))
        .ok_or_else(err)?;

    // The files are written against the schema that this commit defines.
    let table_configuration = schema_delta.applied_to(snapshot.table_configuration())?;
    let (mut actions, write_plan_metrics) = write_execution_plan_v2(
        &table_configuration,
        &state,
        write,
        log_store.object_store(),
        writer_properties.apply_table_defaults(snapshot.table_configuration()),
        None,
        should_cdc, // if true, write execution plan splits batches in [normal, cdc] data before writing
        None,
    )
    .await?;
    actions.extend(schema_delta.into_actions());

    metrics.rewrite_time_ms = write_plan_metrics.write_time_ms;
    metrics.scan_time_ms = write_plan_metrics.scan_time_ms;
    metrics.num_target_files_added = actions.len();

    let survivors = barrier
        .downcast_ref::<MergeBarrierExec>()
        .unwrap()
        .survivors();

    let table_root = snapshot.table_configuration().table_root().clone();

    {
        let mut active_adds = snapshot.active_adds(
            log_store.as_ref(),
            ActiveAddOptions {
                predicate: None,
                stats: AddStatsPolicy::None,
            },
        );
        while let Some(action) = active_adds.try_next().await? {
            if should_remove_rewritten_file(&survivors, action.path_raw(), &table_root)? {
                metrics.num_target_files_removed += 1;
                actions.push(action.remove_action(true).into());
            }
        }
    }

    let source_count_metrics = source_count.metrics().unwrap();
    let target_count_metrics = op_count.metrics().unwrap();
    let scan_count_metrics = scan_count.metrics().unwrap();

    metrics.num_source_rows = get_metric(&source_count_metrics, SOURCE_COUNT_METRIC);
    metrics.num_target_rows_inserted = get_metric(&target_count_metrics, TARGET_INSERTED_METRIC);
    metrics.num_target_rows_updated = get_metric(&target_count_metrics, TARGET_UPDATED_METRIC);
    metrics.num_target_rows_deleted = get_metric(&target_count_metrics, TARGET_DELETED_METRIC);
    metrics.num_target_rows_copied = get_metric(&target_count_metrics, TARGET_COPY_METRIC);
    metrics.num_output_rows = metrics.num_target_rows_inserted
        + metrics.num_target_rows_updated
        + metrics.num_target_rows_copied;
    let target_files_scanned_metric_names = [
        TARGET_FILES_SCANNED_METRIC,
        TARGET_FILES_SCANNED_METRIC_LEGACY,
    ];
    metrics.num_target_files_scanned = get_metric_any_or(
        &scan_count_metrics,
        &target_files_scanned_metric_names,
        || {
            warn!(
                metric_names = ?target_files_scanned_metric_names,
                "Missing target scan metric; defaulting target files scanned to zero"
            );
            0
        },
    );

    let target_files_skipped_metric_names = [
        TARGET_FILES_PRUNED_METRIC,
        TARGET_FILES_SKIPPED_METRIC,
        TARGET_FILES_PRUNED_METRIC_LEGACY,
    ];
    metrics.num_target_files_skipped_during_scan = if let Some(metric) =
        get_metric_any(&scan_count_metrics, &target_files_skipped_metric_names)
    {
        metric
    } else {
        let total_files = count_active_adds(&snapshot, log_store.as_ref()).await?;
        let (derived, impossible_state) =
            derive_skipped_file_count(total_files, metrics.num_target_files_scanned);
        if impossible_state {
            warn!(
                total_files,
                scanned_files = metrics.num_target_files_scanned,
                metric_names = ?target_files_skipped_metric_names,
                "Target scan metrics reported more scanned files than exist; clamping derived skipped-file count to zero"
            );
        }
        warn!(
            metric_names = ?target_files_skipped_metric_names,
            derived,
            "Missing target skipped-file metric; deriving from total-files minus scanned-files"
        );
        derived
    };
    metrics.execution_time_ms = Instant::now().duration_since(exec_start).as_millis() as u64;

    let app_metadata = &mut commit_properties.app_metadata;
    app_metadata.insert("readVersion".to_owned(), snapshot.version().into());
    if let Ok(map) = serde_json::to_value(&metrics) {
        app_metadata.insert("operationMetrics".to_owned(), map);
    }

    // The early filter of a streaming source covers every file that can match.
    let commit_predicate = match source_stats.as_ref().and_then(|stats| stats.early_filter()) {
        Some(filter) => Some(commit_predicate_sql(
            filter.clone(),
            target_alias.as_deref(),
        )?),
        None => commit_predicate,
    };

    // Do not make a commit when there are zero updates to the state
    let operation = DeltaOperation::Merge {
        predicate: commit_predicate,
        merge_predicate: Some(fmt_expr_to_sql(&predicate)?),
        matched_predicates: match_operations,
        not_matched_predicates: not_match_target_operations,
        not_matched_by_source_predicates: not_match_source_operations,
    };

    if actions.is_empty() {
        return Ok((snapshot, metrics));
    }

    let commit = CommitBuilder::from(commit_properties)
        .with_actions(actions)
        .build(Some(&snapshot), log_store, operation)
        .await?;
    Ok((commit.snapshot().snapshot, metrics))
}

fn modify_schema<'a>(
    ending_schema: &mut SchemaBuilder,
    target_schema: &DFSchema,
    source_schema: &DFSchema,
    operations: impl Iterator<Item = &'a MergeOperation>,
) -> DeltaResult<()> {
    for key in operations
        .filter(|ops| matches!(ops.r#type, OperationType::Update | OperationType::Insert))
        .flat_map(|ops| ops.operations.paths())
    {
        let column = key[0].as_str();
        // A key changes the schema only if the source has its column or struct field. If not,
        // the column or field is in the target.
        let Ok(source_field) = source_schema.field_with_unqualified_name(column) else {
            continue;
        };
        let source_field = if key.len() == 1 {
            source_field.clone()
        } else {
            // A key that names a struct field adds only that field
            match field_with_path_only(source_field, &key[1..]) {
                Some(field) => Arc::new(field),
                None => continue,
            }
        };
        let source_field = &source_field;
        if source_field
            .metadata()
            .contains_key(ColumnMetadataKey::GenerationExpression.as_ref())
        {
            let error = arrow::error::ArrowError::SchemaError("Schema evolved fields cannot have generated expressions. Recreate the table to achieve this.".to_string());
            return Err(DeltaTableError::Arrow { source: error });
        }
        //Check if the columns in the source schema exist in the target schema
        match target_schema.field_with_unqualified_name(column) {
            Ok(target_field) => {
                // This case is when there is an added column in an nested datatype
                let new_field = merge_arrow_field(target_field, source_field, true)?;
                if new_field != **target_field {
                    ending_schema.try_merge(&Arc::new(new_field))?;
                }
            }
            Err(_) => {
                // More than one clause can add the same column, so this handles collisions
                ending_schema
                    .try_merge(&Arc::new(source_field.as_ref().clone().with_nullable(true)))?;
            }
        }
    }
    Ok(())
}

/// A copy of the struct `field` that holds only the nested field at `path`, with each field on
/// the path nullable. `None` if `field` has no such nested field.
fn field_with_path_only(field: &Field, path: &[String]) -> Option<Field> {
    let Some((name, path)) = path.split_first() else {
        return Some(field.clone().with_nullable(true));
    };
    let DataType::Struct(fields) = field.data_type() else {
        return None;
    };
    let (_, nested) = fields.find(name)?;
    let nested = field_with_path_only(nested, path)?;
    let data_type = DataType::Struct(vec![nested].into());
    Some(field.clone().with_data_type(data_type).with_nullable(true))
}

fn remove_table_alias(expr: Expr, table_alias: &str) -> Expr {
    expr.transform(&|expr| match expr {
        Expr::Column(c) => match c.relation {
            Some(rel) if rel.table() == table_alias => Ok(Transformed::yes(Expr::Column(
                Column::new_unqualified(c.name),
            ))),
            _ => Ok(Transformed::no(Expr::Column(Column::new(
                c.relation, c.name,
            )))),
        },
        _ => Ok(Transformed::no(expr)),
    })
    .unwrap()
    .data
}

/// The predicate recorded in the commit for conflict detection.
fn commit_predicate_sql(filter: Expr, target_alias: Option<&str>) -> DeltaResult<String> {
    let filter = match target_alias {
        None => filter,
        Some(alias) => remove_table_alias(filter, alias),
    };
    fmt_expr_to_sql(&filter)
}

fn normalize_target_subset_filter(target_schema: DFSchemaRef, expr: Expr) -> DeltaResult<Expr> {
    let expr = coerce_predicate_literals(expr, target_schema.as_ref())?;
    let simplify_context = SimplifyContext::builder()
        .with_schema(target_schema)
        .build();
    let simplifier = ExprSimplifier::new(simplify_context).with_max_cycles(10);
    Ok(simplifier.simplify(expr)?)
}

fn build_file_skipping_predicates(
    target_subset_filter: Option<Expr>,
    target_alias: Option<&str>,
) -> Vec<Expr> {
    let Some(filter) = target_subset_filter else {
        return Vec::new();
    };

    // Strip the target alias before binding scan predicates.
    let filter = match target_alias {
        Some(alias) => remove_table_alias(filter, alias),
        None => filter,
    };

    split_conjunction_owned(filter)
}

fn derive_skipped_file_count(total_files: usize, scanned_files: usize) -> (usize, bool) {
    let impossible_state = scanned_files > total_files;
    (total_files.saturating_sub(scanned_files), impossible_state)
}

async fn count_active_adds(snapshot: &Snapshot, log_store: &dyn LogStore) -> DeltaResult<usize> {
    let batches = snapshot
        .active_add_batches(
            log_store,
            ActiveAddOptions {
                predicate: None,
                stats: AddStatsPolicy::None,
            },
        )
        .await?;

    Ok(batches.iter().map(|batch| batch.num_rows()).sum())
}

fn get_metric_any(metrics: &MetricsSet, names: &[&str]) -> Option<usize> {
    names
        .iter()
        .find_map(|name| metrics.sum_by_name(name).map(|metric| metric.as_usize()))
}

fn get_metric_any_or(
    metrics: &MetricsSet,
    names: &[&str],
    fallback: impl FnOnce() -> usize,
) -> usize {
    get_metric_any(metrics, names).unwrap_or_else(fallback)
}

fn should_remove_rewritten_file(
    survivors: &barrier::BarrierSurvivorSet,
    log_path: &str,
    table_root: &url::Url,
) -> DeltaResult<bool> {
    if survivors.contains(log_path) {
        return Ok(true);
    }

    // Compare against normalized file IDs built from the raw log path so percent-encoded
    // partition values map back to the same canonical file ID used by DeltaScanNext.
    let full_id = normalize_path_as_file_id(log_path, table_root, "merge remove")?;
    Ok(survivors.contains(full_id.as_str()))
}
impl std::future::IntoFuture for MergeBuilder {
    type Output = DeltaResult<(DeltaTable, MergeMetrics)>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;
            PROTOCOL.can_write_to(&snapshot)?;

            let parent = this.log_store.clone();
            let (snapshot, metrics) = with_operation(&parent, |log_store| async move {
                let (mut state, _) = resolve_session_state(
                    this.state.as_deref(),
                    this.session_fallback_policy,
                    || {
                        let mut state = create_session().state();
                        // Default session only (no caller session), streamed merges only: keep the
                        // source on the build side of the join. DataFusion 56 can make a small
                        // target the build side, and then the target scan reads every file before
                        // the source's runtime predicates exist. The partition thresholds alone
                        // do not prevent size-based input swaps when both sides have statistics.
                        if this.streaming {
                            let options = state.config_mut().options_mut();
                            options.optimizer.hash_join_single_partition_threshold = 0;
                            options.optimizer.hash_join_single_partition_threshold_rows = 0;
                            options.optimizer.join_reordering = false;
                        }
                        state
                    },
                    SessionResolveContext {
                        operation: "merge",
                        table_uri: Some(log_store.root_url()),
                        cdc: false,
                    },
                )?;

                // Register the parent store: the caller's session outlives this scope, and a
                // scoped store refuses every call once the scope is closed.
                update_datafusion_session(&state, this.log_store.as_ref())?;

                execute(
                    this.predicate,
                    this.source,
                    log_store,
                    snapshot,
                    state,
                    this.writer_properties,
                    this.commit_properties,
                    this.safe_cast,
                    this.streaming,
                    this.streaming_filter_buffer,
                    this.source_alias,
                    this.target_alias,
                    this.merge_schema,
                    this.match_operations,
                    this.not_match_operations,
                    this.not_match_source_operations,
                )
                .await
            })
            .await?;

            Ok((
                DeltaTable::new_with_state(parent, DeltaTableState { snapshot }),
                metrics,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::DeltaTable;
    use crate::TableProperty;
    use crate::kernel::{Action, DataType, PrimitiveType, StructField};
    use crate::operations::common::assignment::Assignments;
    use crate::operations::common::assignment::tests::{
        batch_from_json, not_null_field_table, struct_batch, struct_table,
    };
    use crate::operations::merge::filter::generalize_filter;
    use crate::protocol::*;
    use crate::writer::test_utils::datafusion::{get_data, get_data_sorted};
    use crate::writer::test_utils::get_arrow_schema;
    use crate::writer::test_utils::get_delta_schema;
    use crate::writer::test_utils::get_delta_schema_non_null_id;
    use crate::writer::test_utils::get_non_null_arrow_schema;
    use crate::writer::test_utils::setup_table_with_configuration;
    use arrow::array::ArrayRef;
    use arrow::datatypes::Schema as ArrowSchema;
    use arrow::record_batch::RecordBatch;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use dashmap::DashSet;
    use datafusion::assert_batches_sorted_eq;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::{Column, DFSchema, ScalarValue, TableReference, ToDFSchema};
    use datafusion::datasource::provider_as_source;
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::col;
    use datafusion::logical_expr::expr::BinaryExpr;
    use datafusion::logical_expr::expr::Placeholder;
    use datafusion::logical_expr::lit;
    use datafusion::logical_expr::{Extension, LogicalPlan, LogicalPlanBuilder};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column as PhysicalColumn;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::metrics::MetricBuilder;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::*;
    use delta_kernel::engine::arrow_conversion::TryIntoKernel;
    use delta_kernel::schema::StructType;
    use itertools::Itertools;
    use pretty_assertions::assert_eq;
    use regex::Regex;
    use rstest::rstest;
    use serde_json::json;
    use std::collections::HashMap;
    use std::ops::Neg;
    use std::sync::Arc;
    use url::Url;

    use crate::delta_datafusion::{
        DataFusionMixins, DeltaScanNext, PATH_COLUMN, resolve_file_column_name,
    };

    use super::barrier::{MergeBarrier, MergeBarrierExec};
    use super::validation::{MergeValidation, MergeValidationExec};
    use super::{
        DELETE_COLUMN, MatchParticipationClass, MergeMetrics, OPERATION_COLUMN, OperationType,
        SOURCE_COLUMN, TARGET_COLUMN, TARGET_COPY_COLUMN, TARGET_DELETE_COLUMN,
        TARGET_INSERT_COLUMN, TARGET_MATCH_CARDINALITY_CLASS_COLUMN,
        TARGET_ROW_ORDINAL_IN_FILE_COLUMN, TARGET_UPDATE_COLUMN,
        build_duplicate_match_validation_plan, build_merge_barrier_validation_plan,
    };

    pub(crate) async fn setup_table(partitions: Option<Vec<&str>>) -> DeltaTable {
        let table_schema = get_delta_schema();

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(table_schema.fields().cloned())
            .with_partition_columns(partitions.unwrap_or_default())
            .await
            .unwrap();
        assert_eq!(table.version(), Some(0));
        table
    }

    #[test]
    fn merge_execs_visit_owned_distribution_expression() {
        let input: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(ArrowSchema::new(vec![
                Field::new("path", ArrowDataType::Utf8, false),
            ]))));
        let expression: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("path", 0));
        let plans: [Arc<dyn ExecutionPlan>; 2] = [
            Arc::new(MergeBarrierExec::new(
                Arc::clone(&input),
                Arc::new("path".to_string()),
                Arc::clone(&expression),
            )),
            Arc::new(MergeValidationExec::new(
                input,
                Arc::clone(&expression),
                Arc::new("path".to_string()),
                Arc::new("row_ordinal".to_string()),
            )),
        ];

        for plan in plans {
            let mut visits = 0;
            plan.apply_expressions(&mut |visited| {
                assert!(Arc::ptr_eq(visited, &expression));
                visits += 1;
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("apply_expressions failed");
            assert_eq!(
                visits,
                1,
                "{} must expose its owned expression",
                plan.name()
            );
        }
    }

    pub(crate) async fn setup_table_with_non_null_column(
        partitions: Option<Vec<&str>>,
    ) -> DeltaTable {
        let table_schema = get_delta_schema_non_null_id();
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(table_schema.fields().cloned())
            .with_partition_columns(partitions.unwrap_or_default())
            .await
            .unwrap();
        assert_eq!(table.version(), Some(0));
        table
    }

    /// A source partition that fails when it is read twice, like a Python `RecordBatchReader`.
    #[derive(Debug)]
    struct OneShotPartition {
        schema: arrow_schema::SchemaRef,
        batches: parking_lot::Mutex<Option<Vec<RecordBatch>>>,
    }

    impl datafusion::physical_plan::streaming::PartitionStream for OneShotPartition {
        fn schema(&self) -> &arrow_schema::SchemaRef {
            &self.schema
        }

        fn execute(
            &self,
            _ctx: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::execution::SendableRecordBatchStream {
            let batches = match self.batches.lock().take() {
                Some(batches) => batches.into_iter().map(Ok).collect(),
                None => vec![Err(datafusion::error::DataFusionError::Execution(
                    "source already read".into(),
                ))],
            };
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    Arc::clone(&self.schema),
                    futures::stream::iter(batches),
                ),
            )
        }
    }

    /// A source that can be read once. Each inner vector is one partition.
    fn one_shot_source(
        schema: arrow_schema::SchemaRef,
        partitions: Vec<Vec<RecordBatch>>,
    ) -> DataFrame {
        let partitions = partitions
            .into_iter()
            .map(|batches| {
                Arc::new(OneShotPartition {
                    schema: Arc::clone(&schema),
                    batches: parking_lot::Mutex::new(Some(batches)),
                }) as _
            })
            .collect();
        let table =
            datafusion::catalog::streaming::StreamingTable::try_new(schema, partitions).unwrap();
        SessionContext::new().read_table(Arc::new(table)).unwrap()
    }

    /// Keeps the source on the build side of the join, also for small test tables.
    fn source_build_side_session() -> Arc<dyn datafusion::catalog::Session> {
        let config = SessionConfig::new()
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold",
                0,
            )
            .set_usize(
                "datafusion.optimizer.hash_join_single_partition_threshold_rows",
                0,
            )
            // Split the small test files into ranges, like large files in production.
            .with_repartition_file_min_size(0);
        Arc::new(SessionContext::new_with_config(config).state())
    }

    fn source_batch(
        schema: &Arc<ArrowSchema>,
        ids: Vec<&str>,
        values: Vec<i32>,
        modified: Vec<&str>,
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(arrow::array::StringArray::from(ids)),
                Arc::new(arrow::array::Int32Array::from(values)),
                Arc::new(arrow::array::StringArray::from(modified)),
            ],
        )
        .unwrap()
    }

    /// Updates row A and inserts row X, both in partition 2021-02-01.
    fn a_and_x_source(schema: &Arc<ArrowSchema>) -> DataFrame {
        one_shot_source(
            Arc::clone(schema),
            vec![vec![source_batch(
                schema,
                vec!["A", "X"],
                vec![999, 5],
                vec!["2021-02-01", "2021-02-01"],
            )]],
        )
    }

    /// The table after the upsert of [`a_and_x_source`].
    const A_AND_X_UPSERTED: [&str; 9] = [
        "+----+-------+------------+",
        "| id | value | modified   |",
        "+----+-------+------------+",
        "| A  | 999   | 2021-02-01 |",
        "| B  | 10    | 2021-02-01 |",
        "| C  | 10    | 2021-02-02 |",
        "| D  | 100   | 2021-02-02 |",
        "| X  | 5     | 2021-02-01 |",
        "+----+-------+------------+",
    ];

    fn id_and_modified_match() -> Expr {
        col("target.id")
            .eq(col("source.id"))
            .and(col("target.modified").eq(col("source.modified")))
    }

    async fn upsert(
        table: DeltaTable,
        source: DataFrame,
        predicate: Expr,
        session: Option<Arc<dyn datafusion::catalog::Session>>,
    ) -> (DeltaTable, super::MergeMetrics) {
        let mut builder = table
            .merge(source, predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(true);
        if let Some(session) = session {
            builder = builder.with_session_state(session);
        }
        builder
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_merge_streaming_source_skips_partitions() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let (table, metrics) = upsert(
            table,
            a_and_x_source(&schema),
            id_and_modified_match(),
            Some(source_build_side_session()),
        )
        .await;

        assert_eq!(metrics.num_source_rows, 2);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
        assert_eq!(metrics.num_target_files_removed, 1);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["predicate"],
            json!("`id` >= 'A' AND `id` <= 'X' AND `modified` = '2021-02-01'")
        );

        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&A_AND_X_UPSERTED, &actual);
    }

    /// Skipped files must not be opened. The source touches only partition 2021-02-01, so the
    /// test deletes the file of partition 2021-02-02 from the storage, but keeps it in the log.
    /// The MERGE then fails if it opens that file.
    #[tokio::test]
    async fn test_merge_streaming_source_does_not_open_skipped_files() {
        use object_store::ObjectStoreExt as _;

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        let skipped = table
            .get_files_by_partitions(&[(
                "modified",
                crate::FilterOp::Eq,
                crate::FilterValue::Scalar("2021-02-02"),
            )])
            .await
            .unwrap();
        assert_eq!(skipped.len(), 1);
        table.object_store().delete(&skipped[0]).await.unwrap();

        let (table, metrics) = upsert(
            table,
            a_and_x_source(&schema),
            id_and_modified_match(),
            Some(source_build_side_session()),
        )
        .await;

        assert_eq!(table.version(), Some(2));
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_skips_files_by_key_range() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        // Second file, with ids X and Y. The first file has ids A to D.
        let table = table
            .write(vec![source_batch(
                &schema,
                vec!["X", "Y"],
                vec![1, 2],
                vec!["2021-02-03", "2021-02-03"],
            )])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let source = one_shot_source(
            Arc::clone(&schema),
            // Update row
            vec![vec![source_batch(
                &schema,
                vec!["Y"],
                vec![20],
                vec!["2021-02-03"],
            )]],
        );
        let (table, metrics) = upsert(
            table,
            source,
            col("target.id").eq(col("source.id")),
            Some(source_build_side_session()),
        )
        .await;

        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 1     | 2021-02-03 |",
            "| Y  | 20    | 2021-02-03 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_with_several_partitions() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        let source = one_shot_source(
            Arc::clone(&schema),
            vec![
                // Update row
                vec![source_batch(
                    &schema,
                    vec!["C"],
                    vec![30],
                    vec!["2021-02-02"],
                )],
                // Insert row
                vec![source_batch(
                    &schema,
                    vec!["E"],
                    vec![50],
                    vec!["2021-02-02"],
                )],
            ],
        );
        let (table, metrics) = upsert(
            table,
            source,
            id_and_modified_match(),
            Some(source_build_side_session()),
        )
        .await;

        assert_eq!(metrics.num_source_rows, 2);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 30    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "| E  | 50    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_empty() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        let version = table.version();

        // One partition without batches
        let source = one_shot_source(Arc::clone(&schema), vec![vec![]]);
        let (table, metrics) = upsert(
            table,
            source,
            id_and_modified_match(),
            Some(source_build_side_session()),
        )
        .await;

        assert_eq!(metrics.num_source_rows, 0);
        assert_eq!(metrics.num_target_files_scanned, 0);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 2);
        assert_eq!(table.version(), version);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_target_on_build_side() {
        // With a session that keeps DataFusion's default join thresholds, the small target is the
        // build side of the join. The target is read before the source statistics are known, so
        // no file is skipped. The default streamed-merge session forces the source as build side
        // (see `into_future`), so this case needs an explicit session.
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        let target_build_side = Arc::new(SessionContext::new().state());
        let (table, metrics) = upsert(
            table,
            a_and_x_source(&schema),
            id_and_modified_match(),
            Some(target_build_side),
        )
        .await;

        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_files_scanned, 2);
        assert_eq!(metrics.num_target_files_removed, 1);

        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&A_AND_X_UPSERTED, &actual);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_default_session_keeps_source_on_build_side() {
        // Without a caller session, the streamed merge uses the default session, which keeps the
        // source on the build side of the join. The target scan then skips the file that cannot
        // match the source (A is in file 1 of 2 target files for `modified`), so only one
        // target file is scanned. This covers the default-session branch in `into_future`.
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        let (table, metrics) = table
            .merge(a_and_x_source(&schema), id_and_modified_match())
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(true)
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_removed, 1);

        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&A_AND_X_UPSERTED, &actual);
    }

    #[tokio::test]
    async fn test_merge_streaming_source_larger_than_target_still_prunes() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        let mut ids = vec!["X"; 1025];
        ids[0] = "D";
        let source = SessionContext::new()
            .read_batch(source_batch(
                &schema,
                ids,
                vec![999; 1025],
                vec!["2021-02-02"; 1025],
            ))
            .unwrap();
        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(true)
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
        assert_eq!(metrics.num_target_files_removed, 1);
        assert_batches_sorted_eq!(
            &[
                "+----+-------+------------+",
                "| id | value | modified   |",
                "+----+-------+------------+",
                "| A  | 1     | 2021-02-01 |",
                "| B  | 10    | 2021-02-01 |",
                "| C  | 10    | 2021-02-02 |",
                "| D  | 999   | 2021-02-02 |",
                "+----+-------+------------+",
            ],
            &get_data(&table).await
        );
    }

    #[tokio::test]
    async fn test_merge_streaming_source_not_matched_by_source_reads_all_files() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        let source = one_shot_source(
            Arc::clone(&schema),
            // Update row
            vec![vec![source_batch(
                &schema,
                vec!["A"],
                vec![999],
                vec!["2021-02-01"],
            )]],
        );
        let (table, metrics) = table
            .merge(source, id_and_modified_match())
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(true)
            .with_session_state(source_build_side_session())
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            // Delete rows C and D, which match no source row and are in 2021-02-02
            .when_not_matched_by_source_delete(|delete| {
                delete.predicate(col("target.modified").eq(lit("2021-02-02")))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 2);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_deleted, 2);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 999   | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    /// Streams a source with `source_ids` into a table partitioned by id (files A to D), with a
    /// `WHEN NOT MATCHED BY SOURCE` delete guarded by `predicate`.
    async fn streaming_delete_not_matched_by_source(
        source_ids: Vec<&str>,
        predicate: Option<Expr>,
    ) -> (DeltaTable, super::MergeMetrics) {
        let schema = get_arrow_schema(&None);
        let table = write_data(setup_table(Some(vec!["id"])).await, &schema).await;
        let rows = source_ids.len();
        let batches = if rows == 0 {
            vec![]
        } else {
            vec![source_batch(
                &schema,
                source_ids,
                vec![999; rows],
                vec!["2021-02-01"; rows],
            )]
        };
        table
            .merge(
                one_shot_source(Arc::clone(&schema), vec![batches]),
                col("target.id").eq(col("source.id")),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(true)
            .with_session_state(source_build_side_session())
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .when_not_matched_by_source_delete(|delete| match predicate {
                Some(predicate) => delete.predicate(predicate),
                None => delete,
            })
            .unwrap()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_merge_streaming_source_not_matched_by_source_with_predicate_skips_files() {
        // #4535: only the files of the source rows and of the clause predicate are read.
        let (table, metrics) =
            streaming_delete_not_matched_by_source(vec!["A"], Some(col("target.id").eq(lit("B"))))
                .await;

        assert_eq!(metrics.num_target_files_scanned, 2);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 2);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        let parameters = table
            .last_commit()
            .await
            .unwrap()
            .operation_parameters
            .unwrap();
        assert_eq!(parameters["predicate"], json!("`id` = 'A' OR `id` = 'B'"));
    }

    #[tokio::test]
    async fn test_merge_streaming_source_empty_not_matched_by_source_with_predicate() {
        // With no source rows, only the files of the clause predicate are read.
        let (table, metrics) =
            streaming_delete_not_matched_by_source(vec![], Some(col("target.id").eq(lit("B"))))
                .await;

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 3);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        let parameters = table
            .last_commit()
            .await
            .unwrap()
            .operation_parameters
            .unwrap();
        assert_eq!(parameters["predicate"], json!("`id` = 'B'"));
    }

    #[tokio::test]
    async fn test_merge_streaming_source_unconditional_not_matched_by_source_reads_all_files() {
        let (_table, metrics) = streaming_delete_not_matched_by_source(vec!["A"], None).await;

        assert_eq!(metrics.num_target_files_scanned, 4);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 0);
        assert_eq!(metrics.num_target_rows_deleted, 3);
    }

    #[tokio::test]
    async fn test_merge_early_filter_does_not_row_filter_rewritten_files() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A"])),
                Arc::new(arrow::array::Int32Array::from(vec![999])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-02-01"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let predicate = col("target.id")
            .eq(col("source.id"))
            .and(col("target.modified").eq(col("source.modified")));

        let (table, metrics) = table
            .merge(source, predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 999   | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_non_null() {
        let schema = get_non_null_arrow_schema();
        let table = setup_table_with_non_null_column(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let null_schema = get_arrow_schema(&None);
        let batch = RecordBatch::try_new(
            Arc::clone(&null_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A"])),
                Arc::new(arrow::array::Int32Array::from(vec![999])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-02-01"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let predicate = col("target.id")
            .eq(col("source.id"))
            .and(col("target.modified").eq(col("source.modified")));

        let (table, metrics) = table
            .merge(source, predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("id", col("source.id"))
                    .update("value", col("source.value"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 999   | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let schema = table.state().unwrap().schema();
        let id_field = schema.field("id").unwrap();
        assert!(!id_field.is_nullable());
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_metrics_derive_skipped_files_when_scan_skip_metric_missing() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        let pre_merge_files = table.eager_snapshot().await.unwrap().log_data().num_files();
        assert_eq!(pre_merge_files, 2);

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A"])),
                Arc::new(arrow::array::Int32Array::from(vec![999])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-02-01"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();
        let predicate = col("target.id")
            .eq(col("source.id"))
            .and(col("target.modified").eq(col("source.modified")));

        let (_table, metrics) = table
            .merge(source, predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(
            metrics.num_target_files_skipped_during_scan,
            pre_merge_files.saturating_sub(metrics.num_target_files_scanned)
        );
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
    }

    #[tokio::test]
    async fn test_merge_metrics_count_files_when_target_scan_is_repartitioned() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;

        // Split the target files into ranges. This replaces the input of the target scan.
        let overrides = [
            ("datafusion.execution.target_partitions", "4"),
            ("datafusion.execution.batch_size", "1"),
            ("datafusion.optimizer.repartition_file_min_size", "0"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));
        let session = crate::delta_datafusion::DeltaSessionContext::new_with_session_overrides(
            &HashMap::from(overrides),
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["AA"])),
                Arc::new(arrow::array::Int32Array::from(vec![1])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-02-01"])),
            ],
        )
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        // Matched clauses keep row indexes in the target scan, which blocks the split.
        let (_, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.modified").eq(lit("2021-02-01"))),
            )
            .with_session_state(Arc::new(session.state()))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
    }

    #[test]
    fn test_build_file_skipping_predicates_splits_conjunctions() {
        let target = TableReference::parse_str("target");
        let filter = col(Column::new(Some(target.clone()), "id"))
            .eq(lit("A"))
            .and(col(Column::new(Some(target.clone()), "modified")).eq(lit("2021-02-01")));

        let predicates = super::build_file_skipping_predicates(Some(filter), Some("target"));

        assert_eq!(predicates.len(), 2);
        assert_eq!(
            predicates[0],
            col(Column::new_unqualified("id")).eq(lit("A"))
        );
        assert_eq!(
            predicates[1],
            col(Column::new_unqualified("modified")).eq(lit("2021-02-01"))
        );
    }

    #[test]
    fn test_build_file_skipping_predicates_none_returns_empty() {
        let predicates = super::build_file_skipping_predicates(None, Some("target"));
        assert!(predicates.is_empty());
    }

    #[test]
    fn test_get_metric_any_or_returns_first_matching_metric() {
        let metrics = ExecutionPlanMetricsSet::new();
        MetricBuilder::new(&metrics)
            .global_counter("files_scanned")
            .add(7);
        MetricBuilder::new(&metrics)
            .global_counter("count_files_scanned")
            .add(3);

        let value = super::get_metric_any_or(
            &metrics.clone_inner(),
            &["count_files_scanned", "files_scanned"],
            || 0,
        );
        assert_eq!(value, 3);
    }

    #[test]
    fn test_get_metric_any_or_uses_fallback_when_missing() {
        let metrics = ExecutionPlanMetricsSet::new();

        let value = super::get_metric_any_or(
            &metrics.clone_inner(),
            &["count_files_pruned", "files_pruned"],
            || 11,
        );
        assert_eq!(value, 11);
    }

    #[test]
    fn test_derive_skipped_file_count_uses_difference_when_scanned_within_total() {
        let (derived, impossible_state) = super::derive_skipped_file_count(5, 3);
        assert_eq!(derived, 2);
        assert!(!impossible_state);
    }

    #[test]
    fn test_derive_skipped_file_count_clamps_when_scanned_exceeds_total() {
        let (derived, impossible_state) = super::derive_skipped_file_count(2, 5);
        assert_eq!(derived, 0);
        assert!(impossible_state);
    }

    #[test]
    fn test_merge_remove_action_matching_normalizes_relative_paths() {
        let survivors = Arc::new(DashSet::new());
        survivors.insert("memory://merge-table/part-0001.parquet".to_string());
        let table_root = Url::parse("memory://merge-table").unwrap();

        assert!(
            super::should_remove_rewritten_file(&survivors, "part-0001.parquet", &table_root,)
                .unwrap()
        );
    }

    #[test]
    fn test_merge_remove_action_matching_does_not_false_positive_on_unrelated_relative_path() {
        let survivors = Arc::new(DashSet::new());
        survivors.insert("memory://merge-table/part-9999.parquet".to_string());
        let table_root = Url::parse("memory://merge-table").unwrap();

        assert!(
            !super::should_remove_rewritten_file(&survivors, "part-0001.parquet", &table_root,)
                .unwrap()
        );
    }

    #[test]
    fn test_merge_remove_action_matching_returns_error_when_root_cannot_join_path() {
        let survivors = Arc::new(DashSet::new());
        let table_root = Url::parse("mailto:owner@example.com").unwrap();

        let err = super::should_remove_rewritten_file(&survivors, "part-0001.parquet", &table_root)
            .expect_err("expected invalid path normalization to fail");
        assert!(
            err.to_string().contains("Failed to normalize"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_duplicate_match_validation_plan_drops_validation_marker_columns() {
        let input = duplicate_match_validation_input_plan();
        let ops = vec![
            (
                Assignments::default(),
                OperationType::Update,
                MatchParticipationClass::MatchedAction,
            ),
            (
                Assignments::default(),
                OperationType::Copy,
                MatchParticipationClass::MatchedNoop,
            ),
            (
                Assignments::default(),
                OperationType::Copy,
                MatchParticipationClass::Ignore,
            ),
        ];
        let state = SessionContext::new().state();

        let plan = build_duplicate_match_validation_plan(
            input,
            &state,
            &ops,
            Arc::new(PATH_COLUMN.to_string()),
        )
        .expect("duplicate validation plan builds");

        let validation = find_merge_validation(&plan).expect("plan contains validation");
        let validation_input = format!("{}", validation.input.display_indent());
        assert!(
            validation_input.contains(TARGET_MATCH_CARDINALITY_CLASS_COLUMN),
            "validation input includes cardinality before marker columns are projected away: {validation_input}"
        );
        assert_eq!(
            count_unions(&validation.input),
            0,
            "validation input remains one upstream plan"
        );
        assert_eq!(
            count_unions(&plan),
            0,
            "duplicate validation does not duplicate the upstream merge input"
        );
        assert!(
            !format!("{plan:?}").contains("Window"),
            "duplicate validation deduplicates in MergeValidationStream without a rank window"
        );

        let field_names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert!(!field_names.contains(&TARGET_ROW_ORDINAL_IN_FILE_COLUMN));
        assert!(!field_names.contains(&TARGET_MATCH_CARDINALITY_CLASS_COLUMN));
    }

    #[test]
    fn test_noop_heavy_merge_applies_barrier_before_duplicate_validation() {
        let input = duplicate_match_validation_input_plan();
        let ops = vec![
            (
                Assignments::default(),
                OperationType::Update,
                MatchParticipationClass::MatchedAction,
            ),
            (
                Assignments::default(),
                OperationType::Insert,
                MatchParticipationClass::Ignore,
            ),
            (
                Assignments::default(),
                OperationType::Copy,
                MatchParticipationClass::MatchedNoop,
            ),
        ];
        let state = SessionContext::new().state();

        let plan = build_merge_barrier_validation_plan(
            input,
            &state,
            &ops,
            Arc::new(PATH_COLUMN.to_string()),
            true,
        )
        .expect("merge barrier and duplicate validation plan builds");

        let validation = find_merge_validation(&plan).expect("matched clauses require validation");
        assert!(
            contains_merge_barrier(&validation.input),
            "expected MergeBarrier before duplicate validation; unchanged target files drop \
             before validation buffers their rows: {}",
            validation.input.display_indent()
        );

        let field_names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        assert!(!field_names.contains(&TARGET_ROW_ORDINAL_IN_FILE_COLUMN));
        assert!(!field_names.contains(&TARGET_MATCH_CARDINALITY_CLASS_COLUMN));
    }

    #[tokio::test]
    async fn test_target_row_ordinal_scan_plan_has_no_window_or_sort() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let state = SessionContext::new().state();

        let target_provider = provider_as_source(
            DeltaScanNext::builder()
                .with_snapshot(table.state().unwrap().snapshot().clone())
                .with_log_store(table.log_store.clone())
                .with_session(state.clone().into())
                .with_file_column(PATH_COLUMN)
                .with_row_index_column(TARGET_ROW_ORDINAL_IN_FILE_COLUMN)
                .await
                .expect("target provider builds"),
        );
        let target =
            LogicalPlanBuilder::scan(TableReference::bare("target"), target_provider, None)
                .expect("scan builds")
                .build()
                .expect("scan plan builds");

        assert!(
            target
                .schema()
                .field_with_unqualified_name(TARGET_ROW_ORDINAL_IN_FILE_COLUMN)
                .is_ok(),
            "scan exposes the target row ordinal column"
        );

        let physical = state
            .create_physical_plan(&target)
            .await
            .expect("physical plan builds");
        let plan = displayable(physical.as_ref()).indent(true).to_string();
        assert_retained_row_index_scan_has_single_partition_child(&physical);
        assert!(!plan.contains("BoundedWindowAggExec"));
        assert!(!plan.contains("SortExec"));
    }

    #[tokio::test]
    async fn test_target_row_ordinal_scan_plan_coalesces_repartitioned_input() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let config = SessionConfig::new()
            .with_batch_size(2)
            .with_target_partitions(4)
            .with_repartition_file_min_size(0);
        let state = SessionContext::new_with_config(config).state();

        let target_provider = provider_as_source(
            DeltaScanNext::builder()
                .with_snapshot(table.state().unwrap().snapshot().clone())
                .with_log_store(table.log_store.clone())
                .with_session(state.clone().into())
                .with_file_column(PATH_COLUMN)
                .with_row_index_column(TARGET_ROW_ORDINAL_IN_FILE_COLUMN)
                .await
                .expect("target provider builds"),
        );
        let target =
            LogicalPlanBuilder::scan(TableReference::bare("target"), target_provider, None)
                .expect("scan builds")
                .build()
                .expect("scan plan builds");

        let physical = state
            .create_physical_plan(&target)
            .await
            .expect("physical plan builds");
        assert_retained_row_index_scan_coalesces_partitioned_child(&physical, 4);
    }

    #[tokio::test]
    async fn test_merge_rewrite_removes_old_file_and_avoids_duplicate_rows() {
        let (table, source) = setup().await;
        let original_paths: Vec<String> = table
            .eager_snapshot()
            .await
            .unwrap()
            .log_data()
            .into_iter()
            .map(|add| add.path().to_string())
            .collect();
        assert!(!original_paths.is_empty());

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert!(metrics.num_target_files_added >= 1);
        assert!(metrics.num_target_files_removed >= 1);

        let snapshot_bytes = table
            .log_store
            .read_commit_entry(2)
            .await
            .unwrap()
            .expect("failed to get snapshot bytes");
        let actions = crate::logstore::get_actions(2, &snapshot_bytes).unwrap();
        let removed_paths: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some(remove.path.clone()),
                _ => None,
            })
            .collect();
        assert!(!removed_paths.is_empty());
        assert!(
            original_paths
                .iter()
                .any(|path| removed_paths.contains(path)),
            "Expected at least one rewritten source file to be removed",
        );

        let table_for_query =
            DeltaTable::new_with_state(table.log_store.clone(), table.state().unwrap().clone());
        let ctx = SessionContext::new();
        table_for_query
            .update_datafusion_session(&ctx.state())
            .unwrap();
        ctx.register_table("test", table_for_query.table_provider().await.unwrap())
            .unwrap();
        let duplicate_rows = ctx
            .sql(
                "SELECT id, value, modified, COUNT(*) AS cnt \
                 FROM test \
                 GROUP BY id, value, modified \
                 HAVING cnt > 1",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let duplicate_count: usize = duplicate_rows.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            duplicate_count, 0,
            "Expected merge output without duplicate rows"
        );
    }

    fn duplicate_match_validation_input_plan() -> LogicalPlan {
        LogicalPlanBuilder::empty(false)
            .project(vec![
                lit(ScalarValue::Boolean(None)).alias(SOURCE_COLUMN),
                lit(ScalarValue::Boolean(None)).alias(TARGET_COLUMN),
                lit(ScalarValue::Int32(None)).alias(OPERATION_COLUMN),
                lit(ScalarValue::Utf8(None)).alias(PATH_COLUMN),
                lit(ScalarValue::UInt64(None)).alias(TARGET_ROW_ORDINAL_IN_FILE_COLUMN),
                lit(ScalarValue::Boolean(Some(false))).alias(DELETE_COLUMN),
                lit(ScalarValue::Boolean(Some(false))).alias(TARGET_INSERT_COLUMN),
                lit(ScalarValue::Boolean(Some(false))).alias(TARGET_UPDATE_COLUMN),
                lit(ScalarValue::Boolean(Some(false))).alias(TARGET_DELETE_COLUMN),
                lit(ScalarValue::Boolean(Some(false))).alias(TARGET_COPY_COLUMN),
            ])
            .unwrap()
            .build()
            .unwrap()
    }

    fn find_merge_validation(plan: &LogicalPlan) -> Option<&MergeValidation> {
        if let LogicalPlan::Extension(Extension { node }) = plan
            && let Some(validation) = node.as_any().downcast_ref::<MergeValidation>()
        {
            return Some(validation);
        }

        plan.inputs().into_iter().find_map(find_merge_validation)
    }

    fn contains_merge_barrier(plan: &LogicalPlan) -> bool {
        if let LogicalPlan::Extension(Extension { node }) = plan
            && node.as_any().downcast_ref::<MergeBarrier>().is_some()
        {
            return true;
        }

        plan.inputs().into_iter().any(contains_merge_barrier)
    }

    fn count_unions(plan: &LogicalPlan) -> usize {
        let current = usize::from(matches!(plan, LogicalPlan::Union(_)));
        current + plan.inputs().into_iter().map(count_unions).sum::<usize>()
    }

    fn collect_retained_row_index_scan_inputs<'a>(
        plan: &'a Arc<dyn ExecutionPlan>,
        scan_children: &mut Vec<&'a Arc<dyn ExecutionPlan>>,
    ) {
        if plan.name() == "DeltaScanExec"
            && format!("{}", displayable(plan.as_ref()).indent(false)).contains("row_index_column=")
        {
            let children = plan.children();
            assert_eq!(children.len(), 1, "DeltaScanExec should have one child");
            scan_children.push(children[0]);
        }

        for child in plan.children() {
            collect_retained_row_index_scan_inputs(child, scan_children);
        }
    }

    fn assert_retained_row_index_scan_has_single_partition_child(plan: &Arc<dyn ExecutionPlan>) {
        let child = retained_row_index_delta_scan_child(plan);
        assert_eq!(
            child.properties().partitioning.partition_count(),
            1,
            "retained row-index DeltaScanExec must receive a single-partition child: {}",
            displayable(plan.as_ref()).indent(true)
        );
    }

    fn assert_retained_row_index_scan_coalesces_partitioned_child(
        plan: &Arc<dyn ExecutionPlan>,
        expected_partition_count: usize,
    ) {
        let child = retained_row_index_delta_scan_child(plan);
        assert_eq!(
            child.name(),
            "CoalescePartitionsExec",
            "retained row-index DeltaScanExec should coalesce partitioned input: {}",
            displayable(plan.as_ref()).indent(true)
        );

        let coalesce_children = child.children();
        assert_eq!(
            coalesce_children.len(),
            1,
            "CoalescePartitionsExec should have one child"
        );
        assert_eq!(
            coalesce_children[0]
                .properties()
                .partitioning
                .partition_count(),
            expected_partition_count,
            "expected retained row-index scan to coalesce a partitioned child: {}",
            displayable(plan.as_ref()).indent(true)
        );
    }

    fn retained_row_index_delta_scan_child(
        plan: &Arc<dyn ExecutionPlan>,
    ) -> &Arc<dyn ExecutionPlan> {
        let mut scan_children = Vec::new();
        collect_retained_row_index_scan_inputs(plan, &mut scan_children);

        assert_eq!(
            scan_children.len(),
            1,
            "expected exactly one retained-row-index DeltaScanExec in plan: {}",
            displayable(plan.as_ref()).indent(true)
        );

        scan_children[0]
    }

    async fn assert_merge_encoded_partition_value_removes_original_file(
        partition_value: &str,
        expected_raw_encoded_segment: &str,
    ) {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let make_source = || {
            let ctx = SessionContext::new();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C"])),
                    Arc::new(arrow::array::Int32Array::from(vec![1, 2, 3])),
                    Arc::new(arrow::array::StringArray::from(vec![
                        partition_value,
                        partition_value,
                        partition_value,
                    ])),
                ],
            )
            .unwrap();
            ctx.read_batch(batch).unwrap()
        };

        let predicate = col("target.modified")
            .eq(lit(partition_value))
            .and(col("target.id").eq(col("source.id")));

        let (table, first_metrics) = table
            .merge(make_source(), predicate.clone())
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(first_metrics.num_target_rows_inserted, 3);
        assert_eq!(first_metrics.num_target_files_removed, 0);
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let original_file = table
            .eager_snapshot()
            .await
            .unwrap()
            .log_data()
            .into_iter()
            .next()
            .unwrap();
        let original_path = original_file.path().to_string();
        let original_path_raw = original_file.path_raw().to_string();
        assert!(
            original_path_raw.contains(expected_raw_encoded_segment),
            "expected raw encoded path to contain {expected_raw_encoded_segment}, got {original_path_raw}"
        );

        let (table, second_metrics) = table
            .merge(make_source(), predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(second_metrics.num_target_rows_updated, 3);
        assert_eq!(second_metrics.num_target_files_removed, 1);
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let snapshot_bytes = table
            .log_store
            .read_commit_entry(2)
            .await
            .unwrap()
            .expect("failed to get snapshot bytes");
        let actions = crate::logstore::get_actions(2, &snapshot_bytes).unwrap();
        let removed_paths: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Remove(remove) => Some(remove.path.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(removed_paths, vec![original_path]);

        let expected = [
            "+----+-------+------------+".to_string(),
            "| id | value | modified   |".to_string(),
            "+----+-------+------------+".to_string(),
            format!("| A  | 1     | {partition_value} |"),
            format!("| B  | 2     | {partition_value} |"),
            format!("| C  | 3     | {partition_value} |"),
            "+----+-------+------------+".to_string(),
        ];
        let expected_refs: Vec<_> = expected.iter().map(String::as_str).collect();
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected_refs, &actual);
    }

    #[tokio::test]
    async fn test_merge_partition_value_with_space_removes_original_file() {
        assert_merge_encoded_partition_value_removes_original_file("2021 02 01", "%2520").await;
    }

    #[tokio::test]
    async fn test_merge_partition_value_with_slash_removes_original_file() {
        assert_merge_encoded_partition_value_removes_original_file("2021/02/01", "%252F").await;
    }

    #[tokio::test]
    async fn test_merge_partition_value_with_percent_removes_original_file() {
        assert_merge_encoded_partition_value_removes_original_file("2021%02%01", "%2525").await;
    }

    // TODO(ion): property keys are not passed through or translated as table features.. fix this as well
    #[tokio::test]
    async fn test_merge_when_delta_table_is_append_only() {
        let schema = get_arrow_schema(&None);
        let table = setup_table_with_configuration(TableProperty::AppendOnly, Some("true")).await;
        // append some data
        let table = write_data(table, &schema).await;
        // merge
        let _err = table
            .merge(merge_source(schema), col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_by_source_delete(|delete| delete)
            .unwrap()
            .await
            .expect_err("Remove action is included when Delta table is append-only. Should error");
    }

    async fn write_data(table: DeltaTable, schema: &Arc<ArrowSchema>) -> DeltaTable {
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C", "D"])),
                Arc::new(arrow::array::Int32Array::from(vec![1, 10, 10, 100])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-01",
                    "2021-02-01",
                    "2021-02-02",
                    "2021-02-02",
                ])),
            ],
        )
        .unwrap();
        // write some data
        table
            .write(vec![batch.clone()])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap()
    }

    async fn write_data_struct(table: DeltaTable, schema: &Arc<ArrowSchema>) -> DeltaTable {
        let count_array = arrow::array::Int64Array::from(vec![Some(1), Some(2), Some(3), Some(4)]);
        let nested_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            ArrowDataType::Int64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C", "D"])),
                Arc::new(arrow::array::Int32Array::from(vec![1, 10, 10, 100])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-01",
                    "2021-02-01",
                    "2021-02-02",
                    "2021-02-02",
                ])),
                Arc::new(arrow::array::StructArray::from(
                    RecordBatch::try_new(nested_schema, vec![Arc::new(count_array)]).unwrap(),
                )),
            ],
        )
        .unwrap();
        // write some data
        table
            .write(vec![batch.clone()])
            .with_schema_mode(crate::operations::write::SchemaMode::Overwrite)
            .with_save_mode(SaveMode::Overwrite)
            .await
            .unwrap()
    }

    fn invalid_int_source(ctx: &SessionContext) -> DataFrame {
        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Utf8, true),
            Field::new("modified", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B"])),
                Arc::new(arrow::array::StringArray::from(vec!["not an integer"])),
                Arc::new(arrow::array::StringArray::from(vec!["2023-07-04"])),
            ],
        )
        .unwrap();
        ctx.read_batch(batch).unwrap()
    }

    fn merge_source(schema: Arc<ArrowSchema>) -> DataFrame {
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        ctx.read_batch(batch).unwrap()
    }

    async fn setup() -> (DeltaTable, DataFrame) {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        (table, merge_source(schema))
    }

    async fn assert_latest_commit_has_metadata_action(table: &DeltaTable, expected: bool) {
        let version = table.version().expect("expected merge commit version");
        let snapshot_bytes = table
            .log_store
            .read_commit_entry(version)
            .await
            .unwrap()
            .expect("failed to get snapshot bytes");
        let actions = crate::logstore::get_actions(version, &snapshot_bytes).unwrap();
        let has_metadata_action = actions
            .iter()
            .any(|action| matches!(action, Action::Metadata(_)));

        assert_eq!(has_metadata_action, expected);
    }

    async fn assert_merge(table: DeltaTable, metrics: MergeMetrics) {
        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 1);
        assert!(metrics.num_target_files_added >= 1);
        assert_eq!(metrics.num_target_files_removed, 1);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 3);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 5);
        assert_eq!(metrics.num_source_rows, 3);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 2     | 2021-02-01 |",
            "| B  | 10    | 2021-02-02 |",
            "| C  | 20    | 2023-07-04 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 30    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[test]
    fn test_normalize_target_subset_filter_coerces_decimal_literals() {
        let schema = ArrowSchema::new(vec![Field::new(
            "altitude",
            ArrowDataType::Decimal128(6, 1),
            true,
        )])
        .to_dfschema()
        .unwrap();

        let normalized = super::normalize_target_subset_filter(
            Arc::new(schema),
            col("altitude").eq(lit(ScalarValue::Decimal128(Some(1505), 4, 1))),
        )
        .unwrap();

        match normalized {
            Expr::BinaryExpr(BinaryExpr { right, .. }) => match right.as_ref() {
                Expr::Literal(value, _) => {
                    assert_eq!(value, &ScalarValue::Decimal128(Some(1505), 6, 1));
                }
                other => panic!("expected decimal literal, got {other:?}"),
            },
            other => panic!("expected binary expr, got {other:?}"),
        }
    }

    #[test]
    fn test_normalize_target_subset_filter_with_many_placeholder_values() {
        use datafusion::common::tree_node::TreeNode;

        // The early filter of `target.id = source.id AND target.day = source.day`, with `day` a
        // partition column, has one such term per distinct `day` of the source.
        let placeholder = |id: &str| {
            Expr::Placeholder(Placeholder {
                id: id.to_string(),
                field: None,
            })
        };
        let term = col("id")
            .between(placeholder("id_0_min"), placeholder("id_0_max"))
            .and(col("day").eq(placeholder("day_1")));

        let rows = 10_000;
        let ids = Arc::new(arrow::array::Int32Array::from_iter_values(0..rows));
        let items = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("id_0_min", ArrowDataType::Int32, true),
                Field::new("id_0_max", ArrowDataType::Int32, true),
                Field::new("day_1", ArrowDataType::Int32, true),
            ])),
            vec![ids.clone(), ids.clone(), ids],
        )
        .unwrap();
        let filter = super::filter::filter_from_placeholder_values(&term, &items)
            .unwrap()
            .unwrap();

        let schema = ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("day", ArrowDataType::Int32, true),
        ])
        .to_dfschema()
        .unwrap();
        let normalized = super::normalize_target_subset_filter(Arc::new(schema), filter).unwrap();

        let mut day_columns = 0;
        normalized
            .apply(|expr| {
                if matches!(expr, Expr::Column(column) if column.name == "day") {
                    day_columns += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(day_columns, rows);
    }

    #[tokio::test]
    async fn test_merge_with_user_path_column_namespace_collision() {
        let delta_schema = vec![
            StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                false,
            ),
            StructField::new(
                "value".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            ),
            StructField::new(
                "modified".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                PATH_COLUMN.to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                format!("{PATH_COLUMN}_1"),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
        ];

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema)
            .await
            .unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, false),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new(PATH_COLUMN, ArrowDataType::Utf8, true),
            Field::new(format!("{PATH_COLUMN}_1"), ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-01",
                    "2021-02-02",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["alpha", "beta"])),
                Arc::new(arrow::array::StringArray::from(vec!["alpha-1", "beta-1"])),
            ],
        )
        .unwrap();

        let table = table
            .write(vec![batch])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        let file_column_name = resolve_file_column_name(
            table.state().unwrap().snapshot().input_schema().as_ref(),
            None,
        )
        .unwrap();
        assert_eq!(file_column_name, format!("{PATH_COLUMN}_2"));

        let ctx = SessionContext::new();
        let source_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B"])),
                Arc::new(arrow::array::Int32Array::from(vec![20])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-03-01"])),
                Arc::new(arrow::array::StringArray::from(vec!["beta-src"])),
                Arc::new(arrow::array::StringArray::from(vec!["beta-src-1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(source_batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 1);
    }

    #[tokio::test]
    async fn test_merge_metrics_select_target_scan_when_source_is_delta_with_same_file_column_name()
    {
        let target_dir = tempfile::tempdir().unwrap();
        let target_path = std::fs::canonicalize(target_dir.path()).unwrap();
        let target_url = Url::from_directory_path(&target_path).unwrap();
        let target_table = DeltaTable::try_from_url(target_url)
            .await
            .unwrap()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await
            .unwrap();
        let target_table = write_data(target_table, &get_arrow_schema(&None)).await;
        assert_eq!(
            target_table
                .eager_snapshot()
                .await
                .unwrap()
                .log_data()
                .num_files(),
            1
        );
        let target_file_column = resolve_file_column_name(
            target_table
                .state()
                .unwrap()
                .snapshot()
                .input_schema()
                .as_ref(),
            None,
        )
        .unwrap();
        assert_eq!(target_file_column, PATH_COLUMN);

        let source_dir = tempfile::tempdir().unwrap();
        let source_path = std::fs::canonicalize(source_dir.path()).unwrap();
        let source_url = Url::from_directory_path(&source_path).unwrap();
        let source_table = DeltaTable::try_from_url(source_url)
            .await
            .unwrap()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await
            .unwrap();
        let source_schema = get_arrow_schema(&None);
        let source_batch_1 = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B"])),
                Arc::new(arrow::array::Int32Array::from(vec![20])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-03-01"])),
            ],
        )
        .unwrap();
        let source_batch_2 = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["X"])),
                Arc::new(arrow::array::Int32Array::from(vec![30])),
                Arc::new(arrow::array::StringArray::from(vec!["2021-03-02"])),
            ],
        )
        .unwrap();

        let source_table = source_table
            .write(vec![source_batch_1])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        let source_table = source_table
            .write(vec![source_batch_2])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        assert_eq!(
            source_table
                .eager_snapshot()
                .await
                .unwrap()
                .log_data()
                .num_files(),
            2
        );

        let ctx = SessionContext::new();
        source_table
            .update_datafusion_session(&ctx.state())
            .unwrap();
        ctx.register_table(
            "source_table",
            source_table
                .table_provider()
                .with_file_column(PATH_COLUMN)
                .await
                .unwrap(),
        )
        .unwrap();
        let source = ctx
            .sql("SELECT id, value, modified FROM source_table")
            .await
            .unwrap();

        let (table, metrics) = target_table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 0);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_inserted, 1);

        let actual = get_data_sorted(&table, "id, value, modified").await;
        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 20    | 2021-03-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 30    | 2021-03-02 |",
            "+----+-------+------------+",
        ];
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge() {
        let (table, source) = setup().await;

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["matchedPredicates"],
            json!(r#"[{"actionType":"update"}]"#)
        );
        assert_eq!(
            parameters["notMatchedPredicates"],
            json!(r#"[{"actionType":"insert"}]"#)
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"update","predicate":"`target`.`value` = 1"}]"#)
        );

        assert_merge(table, metrics).await;
    }

    #[tokio::test]
    async fn test_merge_strict_cast_errors_on_invalid_update_value() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;

        let ctx = SessionContext::new();
        let source = invalid_int_source(&ctx);

        let err = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap_err();

        assert!(
            err.to_string().contains("Cannot cast")
                && err.to_string().contains("not an integer")
                && err.to_string().contains("Int32"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_merge_safe_cast_converts_invalid_update_value_to_null() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;

        let ctx = SessionContext::new();
        let source = invalid_int_source(&ctx);

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_safe_cast(true)
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_updated, 1);
        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  |       | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_preserves_nullability_without_schema_merge() {
        // Test that nullability constraints are preserved when merge_schema is false (default)
        let delta_schema = vec![
            StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                false, // non-nullable
            ),
            StructField::new(
                "value".to_string(),
                DataType::Primitive(PrimitiveType::Integer),
                false, // non-nullable
            ),
            StructField::new(
                "modified".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true, // nullable
            ),
        ];

        let table = DeltaTable::new_in_memory()
            .create()
            .with_save_mode(SaveMode::ErrorIfExists)
            .with_columns(delta_schema)
            .await
            .unwrap();

        // Verify initial schema nullability
        let initial_fields: Vec<_> = table.state().unwrap().schema().fields().cloned().collect();
        assert!(
            !initial_fields[0].is_nullable(),
            "id should be non-nullable"
        );
        assert!(
            !initial_fields[1].is_nullable(),
            "value should be non-nullable"
        );
        assert!(
            initial_fields[2].is_nullable(),
            "modified should be nullable"
        );

        // Source data with all nullable fields (typical from external sources)
        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true), // nullable in source
            Field::new("value", ArrowDataType::Int32, true), // nullable in source
            Field::new("modified", ArrowDataType::Utf8, true), // nullable in source
        ]));

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(arrow::array::StringArray::from(vec![Some("A"), Some("B")])),
                Arc::new(arrow::array::Int32Array::from(vec![Some(1), Some(2)])),
                Arc::new(arrow::array::StringArray::from(vec![
                    Some("2021-02-02"),
                    None,
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (merged_table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            // merge_schema is false by default
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        // Verify schema nullability is preserved after merge
        let schema = merged_table.state().unwrap().schema();
        let final_fields: Vec<_> = schema.fields().collect();
        assert!(
            !final_fields[0].is_nullable(),
            "id should remain non-nullable after merge"
        );
        assert!(
            !final_fields[1].is_nullable(),
            "value should remain non-nullable after merge"
        );
        assert!(
            final_fields[2].is_nullable(),
            "modified should remain nullable after merge"
        );
    }

    #[tokio::test]
    async fn test_merge_with_schema_merge_no_change_of_schema() {
        let (table, _) = setup().await;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::LargeUtf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::LargeStringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (after_table, metrics) = table
            .clone()
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = after_table.last_commit().await.unwrap();

        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["matchedPredicates"],
            json!(r#"[{"actionType":"update"}]"#)
        );
        assert_eq!(
            parameters["notMatchedPredicates"],
            json!(r#"[{"actionType":"insert"}]"#)
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"update","predicate":"`target`.`value` = 1"}]"#)
        );

        assert_eq!(
            table.state().unwrap().schema(),
            after_table.state().unwrap().schema()
        );

        assert_latest_commit_has_metadata_action(&after_table, false).await;
        assert_merge(after_table, metrics).await;
    }

    #[tokio::test]
    async fn test_merge_with_schema_merge_partitioned_string_view_source() {
        let schema = get_arrow_schema(&None);
        let before_table = setup_table(Some(vec!["modified"])).await;
        let before_table = write_data(before_table, &schema).await;

        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8View, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 30])),
                Arc::new(arrow::array::StringViewArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (after_table, _) = before_table
            .clone()
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(
            before_table.state().unwrap().schema(),
            after_table.state().unwrap().schema()
        );

        assert_latest_commit_has_metadata_action(&after_table, false).await;

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-02 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 30    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&after_table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_with_schema_merge_and_struct() {
        let (table, _) = setup().await;

        let nested_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            ArrowDataType::Int64,
            true,
        )]));

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new(
                "nested",
                ArrowDataType::Struct(nested_schema.fields().clone()),
                true,
            ),
        ]));
        let count_array = arrow::array::Int64Array::from(vec![Some(1)]);
        let id_array = arrow::array::StringArray::from(vec![Some("X")]);
        let value_array = arrow::array::Int32Array::from(vec![Some(1)]);
        let modified_array = arrow::array::StringArray::from(vec![Some("2021-02-02")]);

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(id_array),
                Arc::new(value_array),
                Arc::new(modified_array),
                Arc::new(arrow::array::StructArray::from(
                    RecordBatch::try_new(nested_schema, vec![Arc::new(count_array)]).unwrap(),
                )),
            ],
        )
        .unwrap();

        let ctx = SessionContext::new();

        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .clone()
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("nested", col("source.nested"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_latest_commit_has_metadata_action(&table, true).await;
        let expected = vec![
            "+----+-------+------------+------------+",
            "| id | value | modified   | nested     |",
            "+----+-------+------------+------------+",
            "| A  | 1     | 2021-02-01 |            |",
            "| B  | 10    | 2021-02-01 |            |",
            "| C  | 10    | 2021-02-02 |            |",
            "| D  | 100   | 2021-02-02 |            |",
            "| X  | 1     | 2021-02-02 | {count: 1} |",
            "+----+-------+------------+------------+",
        ];
        let actual = get_data(&table).await;

        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[rstest]
    #[tokio::test]
    async fn test_merge_with_schema_merge_and_pre_existing_struct_added_column(
        #[values(false, true)] safe_cast: bool,
    ) {
        let table = setup_table(None).await;

        let nested_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            ArrowDataType::Int64,
            true,
        )]));

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new(
                "nested",
                ArrowDataType::Struct(nested_schema.fields().clone()),
                true,
            ),
        ]));

        let table_with_struct = write_data_struct(table, &schema).await;

        let nested_schema_source = Arc::new(ArrowSchema::new(vec![Field::new(
            "name",
            ArrowDataType::Utf8,
            true,
        )]));

        let schema_source = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new(
                "nested",
                ArrowDataType::Struct(nested_schema_source.fields().clone()),
                true,
            ),
        ]));

        let name_array = arrow::array::StringArray::from(vec![Some("John")]);
        let id_array = arrow::array::StringArray::from(vec![Some("X")]);
        let value_array = arrow::array::Int32Array::from(vec![Some(1)]);
        let modified_array = arrow::array::StringArray::from(vec![Some("2021-02-02")]);

        let batch = RecordBatch::try_new(
            schema_source,
            vec![
                Arc::new(id_array),
                Arc::new(value_array),
                Arc::new(modified_array),
                Arc::new(arrow::array::StructArray::from(
                    RecordBatch::try_new(nested_schema_source, vec![Arc::new(name_array)]).unwrap(),
                )),
            ],
        )
        .unwrap();

        let ctx = SessionContext::new();

        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table_with_struct
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .with_safe_cast(safe_cast)
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("nested", col("source.nested"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_latest_commit_has_metadata_action(&table, true).await;
        let expected = vec![
            "+----+-------+------------+-----------------------+",
            "| id | value | modified   | nested                |",
            "+----+-------+------------+-----------------------+",
            "| A  | 1     | 2021-02-01 | {count: 1, name: }    |",
            "| B  | 10    | 2021-02-01 | {count: 2, name: }    |",
            "| C  | 10    | 2021-02-02 | {count: 3, name: }    |",
            "| D  | 100   | 2021-02-02 | {count: 4, name: }    |",
            "| X  | 1     | 2021-02-02 | {count: , name: John} |",
            "+----+-------+------------+-----------------------+",
        ];
        let actual = get_data(&table).await;

        assert_batches_sorted_eq!(&expected, &actual);
    }

    /// Merges a source row for id "B" whose `nested` struct has an extra field into the
    /// struct table, which rewrites the file holding every target row.
    async fn merge_widened_struct(
        table: DeltaTable,
        update_nested: bool,
        safe_cast: bool,
    ) -> DeltaTable {
        let nested_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "count",
            ArrowDataType::Int64,
            true,
        )]));
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new(
                "nested",
                ArrowDataType::Struct(nested_schema.fields().clone()),
                true,
            ),
        ]));
        let table = write_data_struct(table, &schema).await;

        let nested_schema_source = Arc::new(ArrowSchema::new(vec![
            Field::new("count", ArrowDataType::Int64, true),
            Field::new("name", ArrowDataType::Utf8, true),
        ]));
        let schema_source = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new(
                "nested",
                ArrowDataType::Struct(nested_schema_source.fields().clone()),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema_source,
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B"])),
                Arc::new(arrow::array::Int32Array::from(vec![20])),
                Arc::new(arrow::array::StructArray::from(
                    RecordBatch::try_new(
                        nested_schema_source,
                        vec![
                            Arc::new(arrow::array::Int64Array::from(vec![9])),
                            Arc::new(arrow::array::StringArray::from(vec!["John"])),
                        ],
                    )
                    .unwrap(),
                )),
            ],
        )
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .with_safe_cast(safe_cast)
            .when_matched_update(|update| {
                let update = update.update("value", col("source.value"));
                if update_nested {
                    update.update("nested", col("source.nested"))
                } else {
                    update
                }
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("nested", col("source.nested"))
            })
            .unwrap()
            .await
            .unwrap();
        assert_latest_commit_has_metadata_action(&table, true).await;
        table
    }

    #[rstest]
    #[tokio::test]
    async fn test_merge_with_schema_merge_struct_added_field_keeps_copied_rows(
        #[values(false, true)] safe_cast: bool,
    ) {
        let table = merge_widened_struct(setup_table(None).await, true, safe_cast).await;
        let expected = vec![
            "+----+-------+------------+------------------------+",
            "| id | value | modified   | nested                 |",
            "+----+-------+------------+------------------------+",
            "| A  | 1     | 2021-02-01 | {count: 1, name: }     |",
            "| B  | 20    | 2021-02-01 | {count: 9, name: John} |",
            "| C  | 10    | 2021-02-02 | {count: 3, name: }     |",
            "| D  | 100   | 2021-02-02 | {count: 4, name: }     |",
            "+----+-------+------------+------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &get_data(&table).await);
    }

    #[rstest]
    #[tokio::test]
    async fn test_merge_with_schema_merge_struct_added_field_keeps_unset_column(
        #[values(false, true)] safe_cast: bool,
    ) {
        let table = merge_widened_struct(setup_table(None).await, false, safe_cast).await;
        let expected = vec![
            "+----+-------+------------+--------------------+",
            "| id | value | modified   | nested             |",
            "+----+-------+------------+--------------------+",
            "| A  | 1     | 2021-02-01 | {count: 1, name: } |",
            "| B  | 20    | 2021-02-01 | {count: 2, name: } |",
            "| C  | 10    | 2021-02-02 | {count: 3, name: } |",
            "| D  | 100   | 2021-02-02 | {count: 4, name: } |",
            "+----+-------+------------+--------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &get_data(&table).await);
    }

    #[rstest]
    #[tokio::test]
    async fn test_merge_with_schema_merge_struct_added_field_cdf(
        #[values(false, true)] safe_cast: bool,
    ) {
        use crate::kernel::ProtocolInner;

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .with_actions(vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())])
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();
        let table = merge_widened_struct(table, true, safe_cast).await;

        let ctx = SessionContext::new();
        let cdf = table
            .scan_cdf()
            .with_starting_version(2)
            .build(&ctx.state(), None)
            .await
            .unwrap();
        let mut batches = collect(cdf, ctx.task_ctx()).await.unwrap();
        // drop _commit_timestamp
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(6)).collect();
        assert_batches_sorted_eq! {[
            "+----+-------+------------+------------------------+------------------+-----------------+",
            "| id | value | modified   | nested                 | _change_type     | _commit_version |",
            "+----+-------+------------+------------------------+------------------+-----------------+",
            "| B  | 10    | 2021-02-01 | {count: 2, name: }     | update_preimage  | 2               |",
            "| B  | 20    | 2021-02-01 | {count: 9, name: John} | update_postimage | 2               |",
            "+----+-------+------------+------------------------+------------------+-----------------+",
        ], &batches }
    }

    #[tokio::test]
    async fn test_merge_schema_evolution_simple_update() {
        let (table, _) = setup().await;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![50, 200, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value").add(lit(1)))
                    .update("modified", col("source.modified"))
                    .update("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 1     | 2021-02-01 |             |",
            "| B  | 51    | 2021-02-02 | B1          |",
            "| C  | 201   | 2023-07-04 | C1          |",
            "| D  | 100   | 2021-02-02 |             |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = Arc::clone(&schema).try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_batches_sorted_eq!(&expected, &actual);
    }
    #[tokio::test]
    async fn test_merge_schema_evolution_simple_update_with_simple_insert() {
        let (table, _) = setup().await;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![50, 200, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value").add(lit(1)))
                    .update("modified", col("source.modified"))
                    .update("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("inserted_by", "source.inserted_by")
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 1     | 2021-02-01 |             |",
            "| B  | 51    | 2021-02-02 | B1          |",
            "| C  | 201   | 2023-07-04 | C1          |",
            "| D  | 100   | 2021-02-02 |             |",
            "| X  | 30    | 2023-07-04 | X1          |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = Arc::clone(&schema).try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_batches_sorted_eq!(&expected, &actual);
    }
    #[tokio::test]
    async fn test_merge_schema_evolution_simple_insert_with_simple_update() {
        let (table, _) = setup().await;

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![50, 200, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("inserted_by", "source.inserted_by")
            })
            .unwrap()
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value").add(lit(1)))
                    .update("modified", col("source.modified"))
                    .update("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 1     | 2021-02-01 |             |",
            "| B  | 51    | 2021-02-02 | B1          |",
            "| C  | 201   | 2023-07-04 | C1          |",
            "| D  | 100   | 2021-02-02 |             |",
            "| X  | 30    | 2023-07-04 | X1          |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = Arc::clone(&schema).try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[cfg(feature = "float16-in-dev")]
    #[tokio::test]
    #[serial_test::parallel(float16_flag)]
    async fn test_merge_schema_evolution_float16() {
        use arrow::array::Float16Array;
        use delta_kernel::table_features::TableFeature;
        use half::f16;

        let (table, _) = setup().await;
        assert!(
            !table
                .state()
                .unwrap()
                .protocol()
                .writer_features()
                .unwrap_or_default()
                .contains(&TableFeature::Float16Dev)
        );

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("score", ArrowDataType::Float16, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![50, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                ])),
                Arc::new(Float16Array::from(vec![
                    Some(f16::from_f32(1.5)),
                    Some(f16::from_f32(-2.25)),
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("score", col("source.score"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("score", col("source.score"))
            })
            .unwrap()
            .await
            .unwrap();

        let protocol = table.state().unwrap().protocol();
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

        let actual = get_data(&table).await;
        assert_eq!(
            actual[0]
                .schema()
                .field_with_name("score")
                .unwrap()
                .data_type(),
            &ArrowDataType::Float16
        );
        let expected = vec![
            "+----+-------+------------+-------+",
            "| id | value | modified   | score |",
            "+----+-------+------------+-------+",
            "| A  | 1     | 2021-02-01 |       |",
            "| B  | 50    | 2021-02-01 | 1.5   |",
            "| C  | 10    | 2021-02-02 |       |",
            "| D  | 100   | 2021-02-02 |       |",
            "| X  | 30    | 2023-07-04 | -2.25 |",
            "+----+-------+------------+-------+",
        ];
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_schema_evolution_simple_insert() {
        let (table, _) = setup().await;
        let table_id = table.state().unwrap().metadata().id().to_string();

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("inserted_by", "source.inserted_by")
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["notMatchedPredicates"],
            json!(r#"[{"actionType":"insert"}]"#)
        );
        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 1     | 2021-02-01 |             |",
            "| B  | 10    | 2021-02-01 |             |",
            "| C  | 10    | 2021-02-02 |             |",
            "| D  | 100   | 2021-02-02 |             |",
            "| X  | 30    | 2023-07-04 | X1          |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = Arc::clone(&schema).try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_eq!(table.state().unwrap().metadata().id(), table_id);
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_str() {
        // Validate that users can use string predicates
        // Also validates that update and set operations can contain the target alias
        let (table, source) = setup().await;

        let (table, metrics) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("target.value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate("target.value = 1")
                    .update("value", "target.value + cast(1 as int)")
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("target.id", "source.id")
                    .set("value", "source.value")
                    .set("modified", "source.modified")
            })
            .unwrap()
            .await
            .unwrap();

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["matchedPredicates"],
            json!(r#"[{"actionType":"update"}]"#)
        );
        assert_eq!(
            parameters["notMatchedPredicates"],
            json!(r#"[{"actionType":"insert"}]"#)
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"update","predicate":"`target`.`value` = 1"}]"#)
        );

        assert_merge(table, metrics).await;
    }

    #[tokio::test]
    async fn test_merge_no_alias() {
        // Validate merge can be used without specifying an alias
        let (table, source) = setup().await;

        let source = source
            .with_column_renamed("id", "source_id")
            .unwrap()
            .with_column_renamed("value", "source_value")
            .unwrap()
            .with_column_renamed("modified", "source_modified")
            .unwrap();

        let (table, metrics) = table
            .merge(source, "id = source_id")
            .when_matched_update(|update| {
                update
                    .update("value", "source_value")
                    .update("modified", "source_modified")
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update.predicate("value = 1").update("value", "value + 1")
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source_id")
                    .set("value", "source_value")
                    .set("modified", "source_modified")
            })
            .unwrap()
            .await
            .unwrap();

        assert_merge(table, metrics).await;
    }

    #[tokio::test]
    async fn test_merge_with_alias_mix() {
        // Validate merge can be used with an alias and unambiguous column references
        // I.E users should be able to specify an alias and still reference columns without using that alias when there is no ambiguity
        let (table, source) = setup().await;

        let source = source
            .with_column_renamed("id", "source_id")
            .unwrap()
            .with_column_renamed("value", "source_value")
            .unwrap()
            .with_column_renamed("modified", "source_modified")
            .unwrap();

        let (table, metrics) = table
            .merge(source, "id = source_id")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", "source_value")
                    .update("modified", "source_modified")
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate("value = 1")
                    .update("value", "target.value + 1")
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source_id")
                    .set("target.value", "source_value")
                    .set("modified", "source_modified")
            })
            .unwrap()
            .await
            .unwrap();

        assert_merge(table, metrics).await;
    }

    #[tokio::test]
    async fn test_merge_failures() {
        // Validate target columns cannot be from the source
        let (table, source) = setup().await;
        let res = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("source.value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .await;
        assert!(res.is_err());

        // Validate failure when aliases are the same
        let (table, source) = setup().await;
        let res = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("source")
            .when_matched_update(|update| {
                update
                    .update("target.value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .await;
        assert!(res.is_err())
    }

    #[tokio::test]
    async fn test_merge_unknown_column() {
        let (table, source) = setup().await;
        let res = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert.set("id", "source.id").set("Value", "source.value")
            })
            .unwrap()
            .await;
        let err = res.unwrap_err().to_string();
        assert!(err.contains("No field named"), "{err}");
    }

    /// A source for a merge into [`struct_table`]: row 1 is in the target, row 4 is not
    fn struct_table_source() -> DataFrame {
        let schema = ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("a", ArrowDataType::Int32, true),
            Field::new("x", ArrowDataType::Int32, true),
        ]);
        let batch = batch_from_json(
            schema,
            r#"{"id": 1, "a": 70, "x": 7}
               {"id": 4, "a": 80, "x": 8}"#,
        );
        SessionContext::new().read_batch(batch).unwrap()
    }

    #[tokio::test]
    async fn test_merge_struct_field() {
        let (table, _) = struct_table()
            .await
            .merge(struct_table_source(), "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .when_matched_update(|update| {
                update.update("t.s.a", "src.x").update("s.inner.y", lit(0))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update.predicate("t.id = 2").update("s.b", lit("gone"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "src.id")
                    .set("s.a", "src.x")
                    .set("t.s.inner.x", "src.x + 1")
            })
            .unwrap()
            .await
            .unwrap();

        // The insert has no target row: the fields that it does not set are NULL
        let expected = [
            "+----+-----+--------------------------------------+",
            "| id | a   | s                                    |",
            "+----+-----+--------------------------------------+",
            "| 1  | 100 | {a: 7, b: one, inner: {x: 10, y: 0}} |",
            "| 2  | 200 | {a: 2, b: gone, inner: }             |",
            "| 3  | 300 |                                      |",
            "| 4  |     | {a: 8, b: , inner: {x: 9, y: }}      |",
            "+----+-----+--------------------------------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_builds_null_struct() {
        // In row 2 `s.inner` is NULL and in row 3 `s` is NULL. The update builds the struct, as
        // Delta Spark does: the fields that it does not set are NULL.
        let (table, _) = struct_table()
            .await
            .merge(struct_table_source(), "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .when_not_matched_by_source_update(|update| update.update("s.inner.x", lit(5)))
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------+",
            "| id | a   | s                                     |",
            "+----+-----+---------------------------------------+",
            "| 1  | 100 | {a: 1, b: one, inner: {x: 10, y: 11}} |",
            "| 2  | 200 | {a: 2, b: two, inner: {x: 5, y: }}    |",
            "| 3  | 300 | {a: , b: , inner: {x: 5, y: }}        |",
            "+----+-----+---------------------------------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_alias_with_column_name() {
        // The source alias is the name of the target column `s`. A key names the target only,
        // so `s.a` is the field `a` of the column `s`.
        let (table, _) = struct_table()
            .await
            .merge(struct_table_source(), "t.id = s.id")
            .with_source_alias("s")
            .with_target_alias("t")
            .when_matched_update(|update| update.update("s.a", "s.x"))
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------+",
            "| id | a   | s                                     |",
            "+----+-----+---------------------------------------+",
            "| 1  | 100 | {a: 7, b: one, inner: {x: 10, y: 11}} |",
            "| 2  | 200 | {a: 2, b: two, inner: }               |",
            "| 3  | 300 |                                       |",
            "+----+-----+---------------------------------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        // The target alias is the name of the target column `s`. The alias wins, so `s.a` is
        // the column `a`.
        let (table, _) = struct_table()
            .await
            .merge(struct_table_source(), "s.id = src.id")
            .with_source_alias("src")
            .with_target_alias("s")
            .when_matched_update(|update| update.update("s.a", "src.x"))
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------+",
            "| id | a   | s                                     |",
            "+----+-----+---------------------------------------+",
            "| 1  | 7   | {a: 1, b: one, inner: {x: 10, y: 11}} |",
            "| 2  | 200 | {a: 2, b: two, inner: }               |",
            "| 3  | 300 |                                       |",
            "+----+-----+---------------------------------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_with_schema_evolution() {
        // The source has no column `s`. The key `x` names a column that only the source has.
        let (table, _) = struct_table()
            .await
            .merge(struct_table_source(), "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .with_merge_schema(true)
            .when_matched_update(|update| update.update("s.a", "src.x").update("x", "src.x"))
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------+---+",
            "| id | a   | s                                     | x |",
            "+----+-----+---------------------------------------+---+",
            "| 1  | 100 | {a: 7, b: one, inner: {x: 10, y: 11}} | 7 |",
            "| 2  | 200 | {a: 2, b: two, inner: }               |   |",
            "| 3  | 300 |                                       |   |",
            "+----+-----+---------------------------------------+---+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_with_not_null_sibling() {
        let source = || {
            let schema = ArrowSchema::new(vec![Field::new("id", ArrowDataType::Int32, true)]);
            let batch = batch_from_json(schema, r#"{"id": 1} {"id": 2} {"id": 3}"#);
            SessionContext::new().read_batch(batch).unwrap()
        };

        for safe_cast in [false, true] {
            let table = not_null_field_table().await;
            let schema = table.state().unwrap().schema();
            let (table, _) = table
                .merge(source(), "t.id = src.id")
                .with_source_alias("src")
                .with_target_alias("t")
                .with_safe_cast(safe_cast)
                .when_matched_update(|update| {
                    update.predicate("t.id = 1").update("s.b", lit("new"))
                })
                .unwrap()
                .await
                .unwrap();

            let expected = [
                "+----+----------------+",
                "| id | s              |",
                "+----+----------------+",
                "| 1  | {a: 1, b: new} |",
                "| 2  |                |",
                "+----+----------------+",
            ];
            let actual = get_data(&table).await;
            assert_batches_sorted_eq!(&expected, &actual);
            assert_eq!(table.state().unwrap().schema(), schema);
        }

        // In row 2 `s` is NULL. The update builds the struct, so the NOT NULL field `s.a` needs
        // a value.
        let res = not_null_field_table()
            .await
            .merge(source(), "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .when_matched_update(|update| update.update("s.b", lit("new")))
            .unwrap()
            .await;
        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("NULL value in the NOT NULL field 'a'"),
            "{err}"
        );

        // The insert does not set the field `s.a`, which is NOT NULL
        let res = not_null_field_table()
            .await
            .merge(source(), "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .when_not_matched_insert(|insert| insert.set("id", "src.id").set("s.b", lit("new")))
            .unwrap()
            .await;
        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("NULL value in the NOT NULL field 'a'"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_merge_struct_field_errors() {
        for (keys, message) in [
            (
                vec!["s", "t.s.a"],
                "Assignment keys 's' and 't.s.a' set the same field",
            ),
            (vec!["s.a", "t.s.a"], "set the same field"),
            (vec!["s.c"], "'s' has no struct field 'c'"),
            (vec!["a.x"], "'a' has no struct field 'x'"),
            (vec!["src.x"], "No field named src.x"),
            (vec!["target.s.a"], "No field named target.s"),
        ] {
            let res = struct_table()
                .await
                .merge(struct_table_source(), "t.id = src.id")
                .with_source_alias("src")
                .with_target_alias("t")
                .when_matched_update(|update| {
                    keys.iter()
                        .fold(update, |update, key| update.update(*key, lit(0)))
                })
                .unwrap()
                .await;
            let err = res.unwrap_err().to_string();
            assert!(err.contains(message), "{keys:?}: {err}");
        }
    }

    #[tokio::test]
    async fn test_merge_key_with_uppercase_target_alias() {
        let (table, source) = setup().await;
        let (table, metrics) = table
            .merge(source, r#""T".id = "S".id"#)
            .with_source_alias("S")
            .with_target_alias("T")
            .when_matched_update(|update| update.update("T.value", r#""S".value"#))
            .unwrap()
            .await
            .unwrap();
        assert_eq!(metrics.num_target_rows_updated, 2);

        let expected = [
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 20    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_key_evolves_schema() {
        // The source column `s` has the field `c`, which the target column `s` does not have.
        // With schema evolution, the key `s.c` adds the field, as a key for a new column does.
        let fields = vec![Field::new("c", ArrowDataType::Int32, true)];
        let schema = ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("s", ArrowDataType::Struct(fields.into()), true),
        ]);
        let batch = batch_from_json(schema, r#"{"id": 1, "s": {"c": 7}}"#);
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = struct_table()
            .await
            .merge(source, "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .with_merge_schema(true)
            .when_matched_update(|update| update.update("s.c", "src.s.c"))
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------------+",
            "| id | a   | s                                           |",
            "+----+-----+---------------------------------------------+",
            "| 1  | 100 | {a: 1, b: one, inner: {x: 10, y: 11}, c: 7} |",
            "| 2  | 200 | {a: 2, b: two, inner: , c: }                |",
            "| 3  | 300 |                                             |",
            "+----+-----+---------------------------------------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_key_ignores_other_source_fields() {
        // The source structs `s` and `new` have fields that no key names, and a Delta table
        // accepts none of them: `A` differs from `a` only in case, and Delta has no duration
        // type. They stay out of the table, as a source column that no clause assigns does.
        let duration = ArrowDataType::Duration(arrow_schema::TimeUnit::Second);
        let s = vec![
            Field::new("a", ArrowDataType::Int32, true),
            Field::new("A", ArrowDataType::Int32, true),
            Field::new("d", duration.clone(), true),
        ];
        let new = vec![
            Field::new("c", ArrowDataType::Int32, true),
            Field::new("d", duration, true),
        ];
        let schema = ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("s", ArrowDataType::Struct(s.into()), true),
            Field::new("new", ArrowDataType::Struct(new.into()), true),
        ]);
        let batch = batch_from_json(
            schema,
            r#"{"id": 1, "s": {"a": 7, "A": 8, "d": 9}, "new": {"c": 7, "d": 9}}"#,
        );
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = struct_table()
            .await
            .merge(source, "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update.update("s.a", "src.s.a").update("new.c", "src.new.c")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = [
            "+----+-----+---------------------------------------+--------+",
            "| id | a   | s                                     | new    |",
            "+----+-----+---------------------------------------+--------+",
            "| 1  | 100 | {a: 7, b: one, inner: {x: 10, y: 11}} | {c: 7} |",
            "| 2  | 200 | {a: 2, b: two, inner: }               |        |",
            "| 3  | 300 |                                       |        |",
            "+----+-----+---------------------------------------+--------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_struct_field_key_evolves_schema_cdf() {
        use crate::kernel::ProtocolInner;

        let batch = struct_batch();
        let schema: StructType = batch.schema().try_into_kernel().unwrap();
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema.fields().cloned())
            .with_actions(vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())])
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap()
            .write(vec![batch])
            .await
            .unwrap();

        // The source column `s` has the field `c`, which the target column `s` does not have
        let fields = vec![
            Field::new("a", ArrowDataType::Int32, true),
            Field::new("c", ArrowDataType::Int32, true),
        ];
        let schema = ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("s", ArrowDataType::Struct(fields.into()), true),
        ]);
        let batch = batch_from_json(
            schema,
            r#"{"id": 1, "s": {"a": 7, "c": 70}}
               {"id": 4, "s": {"a": 8, "c": 80}}"#,
        );
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "t.id = src.id")
            .with_source_alias("src")
            .with_target_alias("t")
            .with_merge_schema(true)
            .when_matched_update(|update| update.update("s.a", "src.s.a").update("s.c", "src.s.c"))
            .unwrap()
            .when_not_matched_insert(|insert| insert.set("id", "src.id").set("s.c", "src.s.c"))
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update.predicate("t.id >= 2").update("s.b", lit("gone"))
            })
            .unwrap()
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let cdf = table
            .scan_cdf()
            .with_starting_version(2)
            .build(&ctx.state(), None)
            .await
            .unwrap();
        let mut batches = collect(cdf, ctx.task_ctx()).await.unwrap();
        // drop _commit_timestamp
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();
        assert_batches_sorted_eq! {[
            "+----+-----+----------------------------------------------+------------------+-----------------+",
            "| id | a   | s                                            | _change_type     | _commit_version |",
            "+----+-----+----------------------------------------------+------------------+-----------------+",
            "| 1  | 100 | {a: 1, b: one, inner: {x: 10, y: 11}, c: }   | update_preimage  | 2               |",
            "| 1  | 100 | {a: 7, b: one, inner: {x: 10, y: 11}, c: 70} | update_postimage | 2               |",
            "| 2  | 200 | {a: 2, b: two, inner: , c: }                 | update_preimage  | 2               |",
            "| 2  | 200 | {a: 2, b: gone, inner: , c: }                | update_postimage | 2               |",
            // In the existing row `s` is NULL. The update builds the struct.
            "| 3  | 300 |                                              | update_preimage  | 2               |",
            "| 3  | 300 | {a: , b: gone, inner: , c: }                 | update_postimage | 2               |",
            "| 4  |     | {a: , b: , inner: , c: 80}                   | insert           | 2               |",
            "+----+-----+----------------------------------------------+------------------+-----------------+",
        ], &batches }
    }

    #[tokio::test]
    async fn test_merge_duplicate_key_error_shows_keys_as_written() {
        let (table, source) = setup().await;
        let res = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("target.value", col("source.value"))
            })
            .unwrap()
            .await;
        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("'value'") && err.contains("'target.value'"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_merge_qualified_key_without_target_alias() {
        let (table, source) = setup().await;
        let source = source
            .with_column_renamed("id", "source_id")
            .unwrap()
            .with_column_renamed("value", "source_value")
            .unwrap()
            .with_column_renamed("modified", "source_modified")
            .unwrap();

        let res = table
            .merge(source, "id = source_id")
            .when_matched_update(|update| update.update("target.value", "source_value"))
            .unwrap()
            .await;
        let err = res.unwrap_err().to_string();
        assert!(err.contains("No field named target.value"), "{err}");
    }

    #[tokio::test]
    async fn test_merge_update_multiple_source_match_error() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];

        let res = table
            .clone()
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .await;

        let err = res.expect_err("expected duplicate validation failure");
        assert!(
            err.to_string()
                .contains("duplicate relevant WHEN MATCHED clauses")
        );
        assert_eq!(table.version(), Some(1));

        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_update_duplicate_with_noop_source_row_passes() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .predicate(col("source.value").gt(lit(11)))
                    .update("value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert_eq!(metrics.num_source_rows, 2);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_target_rows_copied, 3);
        assert_eq!(metrics.num_output_rows, 4);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 12    | 2023-07-05 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_cdf_enabled_drops_unmatched_source_rows_before_validation() {
        // A delete marker for a key the table doesn't have matches no clause. With the change
        // data feed on, its all-null row must not reach the NOT NULL checks.
        use crate::kernel::{DataType as DeltaDataType, PrimitiveType, StructField};

        let fields = vec![
            StructField::new("id", DeltaDataType::Primitive(PrimitiveType::Long), false),
            StructField::new(
                "name",
                DeltaDataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                "deleted",
                DeltaDataType::Primitive(PrimitiveType::Long),
                true,
            ),
        ];
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("name", ArrowDataType::Utf8, true),
            Field::new("deleted", ArrowDataType::Int64, true),
        ]));
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(fields)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();
        let target = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![1, 2])),
                Arc::new(arrow::array::StringArray::from(vec!["a", "b"])),
                Arc::new(arrow::array::Int64Array::from(vec![None::<i64>, None])),
            ],
        )
        .unwrap();
        let table = table
            .write(vec![target])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();

        // 9 is a delete for a key the table doesn't have, 3 is an insert and 2 is a delete.
        let source = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::Int64Array::from(vec![9, 3, 2])),
                Arc::new(arrow::array::StringArray::from(vec![None, Some("c"), None])),
                Arc::new(arrow::array::Int64Array::from(vec![Some(1), None, Some(1)])),
            ],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let (table, metrics) = table
            .merge(ctx.read_batch(source).unwrap(), "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_delete(|delete| delete.predicate("source.deleted IS NOT NULL"))
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .predicate("source.deleted IS NULL")
                    .set("id", "source.id")
                    .set("name", "source.name")
                    .set("deleted", "source.deleted")
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert_eq!(metrics.num_source_rows, 3);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        assert_eq!(metrics.num_target_rows_copied, 1);

        let expected = vec![
            "+----+------+---------+",
            "| id | name | deleted |",
            "+----+------+---------+",
            "| 1  | a    |         |",
            "| 3  | c    |         |",
            "+----+------+---------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        let cdf = table
            .scan_cdf()
            .with_starting_version(2)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");
        let mut batches = collect(cdf, ctx.task_ctx())
            .await
            .expect("Failed to collect CDF batches");
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();
        let expected_cdf = vec![
            "+----+------+---------+--------------+-----------------+",
            "| id | name | deleted | _change_type | _commit_version |",
            "+----+------+---------+--------------+-----------------+",
            "| 2  | b    |         | delete       | 2               |",
            "| 3  | c    |         | insert       | 2               |",
            "+----+------+---------+--------------+-----------------+",
        ];
        assert_batches_sorted_eq!(&expected_cdf, &batches);
    }

    #[tokio::test]
    async fn test_merge_cdf_enabled_update_duplicate_with_noop_source_row_passes() {
        use crate::kernel::ProtocolInner;

        let delta_schema = get_delta_schema();
        let actions = vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())];
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema.fields().cloned())
            .with_actions(actions)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();

        let schema = get_arrow_schema(&None);
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .predicate(col("source.value").gt(lit(11)))
                    .update("value", "source.value")
                    .update("modified", "source.modified")
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert_eq!(metrics.num_source_rows, 2);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_updated, 1);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_target_rows_copied, 3);
        assert_eq!(metrics.num_output_rows, 4);

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 12    | 2023-07-05 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        let cdf = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");

        let mut batches = collect(cdf, ctx.task_ctx())
            .await
            .expect("Failed to collect CDF batches");

        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();

        let expected_cdf = vec![
            "+----+-------+------------+------------------+-----------------+",
            "| id | value | modified   | _change_type     | _commit_version |",
            "+----+-------+------------+------------------+-----------------+",
            "| A  | 1     | 2021-02-01 | insert           | 1               |",
            "| B  | 10    | 2021-02-01 | insert           | 1               |",
            "| B  | 10    | 2021-02-01 | update_preimage  | 2               |",
            "| B  | 12    | 2023-07-05 | update_postimage | 2               |",
            "| C  | 10    | 2021-02-02 | insert           | 1               |",
            "| D  | 100   | 2021-02-02 | insert           | 1               |",
            "+----+-------+------------+------------------+-----------------+",
        ];
        assert_batches_sorted_eq!(&expected_cdf, &batches);
    }

    #[tokio::test]
    async fn test_merge_schema_new_column_uses_assignments_and_keeps_copied_rows_null() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;

        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("tag", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![20, 5, 7])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                    "2023-07-06",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["b", "c", "x"])),
            ],
        )
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .predicate("source.value > target.value")
                    .update("value", "source.value")
                    .update("tag", "upper(source.tag)")
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source.id")
                    .set("value", "source.value")
                    .set("modified", "source.modified")
                    .set("tag", "'manual'")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+--------+",
            "| id | value | modified   | tag    |",
            "+----+-------+------------+--------+",
            "| A  | 1     | 2021-02-01 |        |",
            "| B  | 20    | 2021-02-01 | B      |",
            "| C  | 10    | 2021-02-02 |        |",
            "| D  | 100   | 2021-02-02 |        |",
            "| X  | 7     | 2023-07-06 | manual |",
            "+----+-------+------------+--------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    /// With schema evolution, a key can name a target column that the source does not have
    #[tokio::test]
    async fn test_merge_with_schema_merge_sets_target_column_that_source_lacks() {
        let (table, _) = setup().await;

        // The source has no column `value`. Its column `inserted_by` is new to the table.
        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])) as ArrayRef,
            ),
            (
                "inserted_by",
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", lit(0))
                    .update("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .await
            .unwrap();
        assert_eq!(metrics.num_target_rows_updated, 2);

        let expected = [
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 1     | 2021-02-01 |             |",
            "| B  | 0     | 2021-02-01 | B1          |",
            "| C  | 0     | 2021-02-02 | C1          |",
            "| D  | 100   | 2021-02-02 |             |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    /// With schema evolution, a source column that no clause assigns stays out of the table. Its
    /// name or its type can be one that a Delta table does not accept.
    #[rstest]
    #[case::name_differs_in_case_only("ID", None)]
    #[case::type_not_in_delta(
        "id",
        Some(Arc::new(arrow::array::DurationSecondArray::from(vec![1, 2, 3])) as ArrayRef)
    )]
    #[tokio::test]
    async fn test_merge_with_schema_merge_ignores_unassigned_source_column(
        #[case] id_column: &str,
        #[case] other_column: Option<ArrayRef>,
    ) {
        let (table, _) = setup().await;
        let table_schema = table.state().unwrap().schema();

        let mut columns: Vec<(&str, ArrayRef)> = vec![
            (
                id_column,
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
            ),
            (
                "value",
                Arc::new(arrow::array::Int32Array::from(vec![11, 12, 13])),
            ),
        ];
        columns.extend(other_column.map(|column| ("elapsed", column)));
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let source_id = Expr::Column(Column::new(Some("source"), id_column));
        let (table, metrics) = table
            .merge(source, col("target.id").eq(source_id))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .await
            .unwrap();
        assert_eq!(metrics.num_target_rows_updated, 2);

        let expected = [
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 11    | 2021-02-01 |",
            "| C  | 12    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
        assert_eq!(table.state().unwrap().schema(), table_schema);
    }

    #[tokio::test]
    async fn test_merge_not_matched_by_source_keeps_one_copy_of_multiply_matched_row() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B", "E"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12, 50])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                    "2023-07-06",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source.id")
                    .set("value", "source.value")
                    .set("modified", "source.modified")
            })
            .unwrap()
            .when_not_matched_by_source_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| B  | 10    | 2021-02-01 |",
            "| E  | 50    | 2023-07-06 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_unconditional_delete_multiple_source_match_allowed() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_conditional_delete_multiple_source_match_error() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(None).await;
        let table = write_data(table, &schema).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "B"])),
                Arc::new(arrow::array::Int32Array::from(vec![11, 12])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];

        let res = table
            .clone()
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_delete(|delete| delete.predicate(col("source.value").gt(lit(10))))
            .unwrap()
            .await;

        let err = res.expect_err("expected duplicate validation failure");
        assert!(
            err.to_string()
                .contains("duplicate relevant WHEN MATCHED clauses")
        );
        assert_eq!(table.version(), Some(1));

        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_partitions() {
        /* Validate the join predicate works with table partitions */
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.modified").eq(lit("2021-02-02"))),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.modified").eq(lit("2021-02-01")))
                    .update("value", col("target.value") - lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 3);
        assert!(metrics.num_target_files_added >= 3);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 3);
        assert_eq!(metrics.num_target_rows_inserted, 2);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 6);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            "`target`.`id` = `source`.`id` AND `target`.`modified` = '2021-02-02'"
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 2     | 2021-02-01 |",
            "| B  | 9     | 2021-02-01 |",
            "| B  | 10    | 2021-02-02 |",
            "| C  | 20    | 2023-07-04 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 30    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_partition_filtered() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2021-02-02",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();
        let (table, _metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.modified").eq(lit("2021-02-02"))),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();
        assert_eq!(table.version(), Some(2));
        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["predicate"],
            "`id` >= 'B' AND `id` <= 'C' AND `modified` = '2021-02-02'"
        );
        assert_eq!(
            parameters["mergePredicate"],
            "`target`.`id` = `source`.`id` AND `target`.`modified` = '2021-02-02'"
        );
    }

    #[tokio::test]
    async fn test_merge_partitions_skipping() {
        /* Validate the join predicate can be used for skipping partitions */
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["id"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            4
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![999, 999, 999])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 3);
        assert_eq!(metrics.num_target_files_added, 3);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 0);
        assert_eq!(metrics.num_target_rows_updated, 2);
        assert_eq!(metrics.num_target_rows_inserted, 1);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 3);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        let predicate = parameters["predicate"].as_str().unwrap();
        let re = Regex::new(r"^`id` = '(C|X|B)' OR `id` = '(C|X|B)' OR `id` = '(C|X|B)'$").unwrap();
        assert!(re.is_match(predicate));

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 999   | 2023-07-04 |",
            "| C  | 999   | 2023-07-04 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 999   | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    fn single_row_source(schema: &Arc<ArrowSchema>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B"])),
                Arc::new(arrow::array::Int32Array::from(vec![999])),
                Arc::new(arrow::array::StringArray::from(vec!["2023-07-04"])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_merge_not_matched_by_source_with_predicate_prunes_partitions() {
        // #4535: a predicated `when_not_matched_by_source` clause must still allow partition pruning.
        let schema = get_arrow_schema(&None);
        let table = write_data(setup_table(Some(vec!["id"])).await, &schema).await;
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            4
        );

        let ctx = SessionContext::new();
        let source = ctx.read_batch(single_row_source(&schema)).unwrap();

        let (_table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.id").eq(lit("B"))),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.id").eq(lit("B")))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 3);
    }

    #[tokio::test]
    async fn test_merge_unconditional_not_matched_by_source_scans_all() {
        // #4535 guard: an unconditional clause can touch any row, so the full scan must remain.
        let schema = get_arrow_schema(&None);
        let table = write_data(setup_table(Some(vec!["id"])).await, &schema).await;
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            4
        );

        let ctx = SessionContext::new();
        let source = ctx.read_batch(single_row_source(&schema)).unwrap();

        let (_table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.id").eq(lit("B"))),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("value", col("source.value")))
            .unwrap()
            .when_not_matched_by_source_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_files_scanned, 4);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 0);
    }

    #[tokio::test]
    async fn test_merge_partitions_with_in() {
        /* Validate the join predicate works with table partitions */
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.id").in_list(
                        vec![
                            col("source.id"),
                            col("source.modified"),
                            col("source.value"),
                        ],
                        false,
                    ))
                    .and(col("target.modified").in_list(vec![lit("2021-02-02")], false)),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.modified").eq(lit("2021-02-01")))
                    .update("value", col("target.value") - lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 3);
        assert!(metrics.num_target_files_added >= 3);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 3);
        assert_eq!(metrics.num_target_rows_inserted, 2);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 6);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(parameters.contains_key("predicate"));

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 2     | 2021-02-01 |",
            "| B  | 9     | 2021-02-01 |",
            "| B  | 10    | 2021-02-02 |",
            "| C  | 20    | 2023-07-04 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 30    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_delete_matched() {
        // Validate behaviours of match delete

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 2);
        assert_eq!(metrics.num_target_files_added, 2);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 2);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 2);
        assert_eq!(metrics.num_output_rows, 2);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        let extra_info = last_commit.info.clone();
        assert_eq!(
            extra_info["operationMetrics"],
            serde_json::to_value(&metrics).unwrap()
        );
        assert_eq!(parameters["predicate"], "`id` >= 'B' AND `id` <= 'X'");
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["matchedPredicates"],
            json!(r#"[{"actionType":"delete"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        // Test match delete again but with a predicate
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_delete(|delete| delete.predicate(col("source.value").lt_eq(lit(10))))
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 2);
        assert_eq!(metrics.num_target_files_added, 1);
        assert_eq!(metrics.num_target_files_removed, 1);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        assert_eq!(metrics.num_output_rows, 1);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["matchedPredicates"],
            json!(r#"[{"actionType":"delete","predicate":"`source`.`value` <= 10"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_delete_not_matched() {
        // Validate behaviours of not match delete

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_by_source_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );
        assert_eq!(metrics.num_target_files_added, 2);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 2);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 2);
        assert_eq!(metrics.num_output_rows, 2);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(!parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"delete"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_by_source_delete(|delete| {
                delete.predicate(col("target.modified").gt(lit("2021-02-01")))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(metrics.num_target_files_added == 1);
        assert_eq!(metrics.num_target_files_removed, 1);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        assert_eq!(metrics.num_output_rows, 1);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"delete","predicate":"`target`.`modified` > '2021-02-01'"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_delete_not_matched_with_schema_merge() {
        // Validate behaviours of not match delete

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_not_matched_by_source_delete(|delete| delete)
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );
        assert_eq!(metrics.num_target_files_added, 2);
        assert_eq!(metrics.num_target_files_removed, 2);
        assert_eq!(metrics.num_target_rows_copied, 2);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 2);
        assert_eq!(metrics.num_output_rows, 2);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert!(!parameters.contains_key("predicate"));
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"delete"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        let table = write_data(table, &schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            2
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_by_source_delete(|delete| {
                delete.predicate(col("target.modified").gt(lit("2021-02-01")))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(2));
        assert!(metrics.num_target_files_added == 1);
        assert_eq!(metrics.num_target_files_removed, 1);
        assert_eq!(metrics.num_target_rows_copied, 1);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 0);
        assert_eq!(metrics.num_target_rows_deleted, 1);
        assert_eq!(metrics.num_output_rows, 1);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();
        assert_eq!(
            parameters["mergePredicate"],
            json!("`target`.`id` = `source`.`id`")
        );
        assert_eq!(
            parameters["notMatchedBySourcePredicates"],
            json!(r#"[{"actionType":"delete","predicate":"`target`.`modified` > '2021-02-01'"}]"#)
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    /// The log has the partition values, so the MERGE opens no file, or only the files that a
    /// streamed source doesn't skip. The test deletes all the others.
    #[rstest]
    #[case::in_memory_source(false, &[])]
    #[case::streaming_source(
        true,
        &[("modified", crate::FilterOp::Eq, crate::FilterValue::Scalar("2021-02-01"))]
    )]
    #[tokio::test]
    async fn test_merge_insert_only_does_not_open_unneeded_files(
        #[case] streaming: bool,
        #[case] unopened: &[(&str, crate::FilterOp, crate::FilterValue<'_>)],
    ) {
        use object_store::ObjectStoreExt as _;

        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;
        let table = write_data(table, &schema).await;
        for file in table.get_files_by_partitions(unopened).await.unwrap() {
            table.object_store().delete(&file).await.unwrap();
        }

        let (_, metrics) = table
            .merge(
                merge_source(schema),
                col("target.modified").eq(col("source.modified")),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(streaming)
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_inserted, 2);
        assert_eq!(metrics.num_target_files_scanned, 1);
        assert_eq!(metrics.num_target_files_skipped_during_scan, 1);
    }

    #[tokio::test]
    async fn test_merge_empty_table() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["modified"])).await;

        assert_eq!(table.version(), Some(0));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            0
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.modified").eq(lit("2021-02-02"))),
            )
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(1));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 2);
        assert!(metrics.num_target_files_added >= 2);
        assert_eq!(metrics.num_target_files_removed, 0);
        assert_eq!(metrics.num_target_rows_copied, 0);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 3);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 3);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();

        assert_eq!(
            parameters["predicate"],
            json!("`id` >= 'B' AND `id` <= 'X' AND `modified` = '2021-02-02'")
        );

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| B  | 10    | 2021-02-02 |",
            "| C  | 20    | 2023-07-04 |",
            "| X  | 30    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_empty_table_with_schema_merge() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let table = setup_table(Some(vec!["modified"])).await;

        assert_eq!(table.version(), Some(0));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            0
        );

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
                Arc::new(arrow::array::StringArray::from(vec!["B1", "C1", "X1"])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, metrics) = table
            .merge(
                source,
                col("target.id")
                    .eq(col("source.id"))
                    .and(col("target.modified").eq(lit("2021-02-02"))),
            )
            .with_merge_schema(true)
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(table.version(), Some(1));
        assert!(table.eager_snapshot().await.unwrap().log_data().num_files() >= 2);
        assert!(metrics.num_target_files_added >= 2);
        assert_eq!(metrics.num_target_files_removed, 0);
        assert_eq!(metrics.num_target_rows_copied, 0);
        assert_eq!(metrics.num_target_rows_updated, 0);
        assert_eq!(metrics.num_target_rows_inserted, 3);
        assert_eq!(metrics.num_target_rows_deleted, 0);
        assert_eq!(metrics.num_output_rows, 3);
        assert_eq!(metrics.num_source_rows, 3);

        let last_commit = table.last_commit().await.unwrap();
        let parameters = last_commit.operation_parameters.clone().unwrap();

        assert_eq!(
            parameters["predicate"],
            json!("`id` >= 'B' AND `id` <= 'X' AND `modified` = '2021-02-02'")
        );

        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| B  | 10    | 2021-02-02 | B1          |",
            "| C  | 20    | 2023-07-04 | C1          |",
            "| X  | 30    | 2023-07-04 | X1          |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = schema.as_ref().try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_case_sensitive() {
        let schema = vec![
            StructField::new(
                "Id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                "vAlue".to_string(), // spellchecker:disable-line
                DataType::Primitive(PrimitiveType::Integer),
                true,
            ),
            StructField::new(
                "mOdifieD".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
        ];

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("Id", ArrowDataType::Utf8, true),
            Field::new("vAlue", ArrowDataType::Int32, true), // spellchecker:disable-line
            Field::new("mOdifieD", ArrowDataType::Utf8, true),
        ]));

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema)
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["B", "C", "X"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2021-02-02",
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let table = write_data(table, &arrow_schema).await;
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let (table, _metrics) = table
            .merge(source, "target.Id = source.Id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert
                    .set("Id", "source.Id")
                    .set("vAlue", "source.vAlue + 1") // spellchecker:disable-line
                    .set("mOdifieD", "source.mOdifieD")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| Id | vAlue | mOdifieD   |", // spellchecker:disable-line
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "| D  | 100   | 2021-02-02 |",
            "| X  | 31    | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[rstest]
    #[tokio::test]
    async fn test_merge_matches_string_and_integer_keys_across_files(
        #[values("target.id = source.value", "target.value = source.id")] predicate: &str,
        #[values(false, true)] streaming: bool,
    ) {
        let schema = get_arrow_schema(&None);
        let batch = |key: i32| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(arrow::array::StringArray::from(vec![key.to_string()])),
                    Arc::new(arrow::array::Int32Array::from(vec![key])),
                    Arc::new(arrow::array::StringArray::from(vec!["2021-02-01"])),
                ],
            )
            .unwrap()
        };
        let mut table = setup_table(None).await;
        for key in [2, 5, 10] {
            table = table
                .write(vec![batch(key)])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }

        let source = SessionContext::new()
            .read_batches([2, 5, 10].map(batch))
            .unwrap();
        let (_, metrics) = table
            .merge(source, predicate)
            .with_source_alias("source")
            .with_target_alias("target")
            .with_streaming(streaming)
            .when_matched_update(|update| update.update("modified", lit("2023-07-04")))
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_eq!(metrics.num_target_rows_updated, 3);
        assert_eq!(metrics.num_target_rows_inserted, 0);
    }

    /// Schema of a join of two tables that each have the column `id`
    fn id_join_schema(source: &TableReference, target: &TableReference) -> DFSchema {
        let schema = ArrowSchema::new(vec![Field::new("id", ArrowDataType::Utf8, true)]);
        DFSchema::try_from_qualified_schema(source.clone(), &schema)
            .unwrap()
            .join(&DFSchema::try_from_qualified_schema(target.clone(), &schema).unwrap())
            .unwrap()
    }

    #[tokio::test]
    async fn test_generalize_filter_with_partitions() {
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        let parsed_filter = col(Column::new(source.clone().into(), "id"))
            .eq(col(Column::new(target.clone().into(), "id")));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["id".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();

        let expected_filter = Expr::Placeholder(Placeholder {
            id: "id_0".to_owned(),
            field: None,
        })
        .eq(col(Column::new(target.clone().into(), "id")));

        assert_eq!(generalized, expected_filter);
    }

    #[tokio::test]
    async fn test_generalize_filter_with_partitions_nulls() {
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        let source_id = col(Column::new(source.clone().into(), "id"));
        let target_id = col(Column::new(target.clone().into(), "id"));

        // source.id = target.id OR (source.id is null and target.id is null)
        let parsed_filter = (source_id.clone().eq(target_id.clone()))
            .or(source_id.clone().is_null().and(target_id.clone().is_null()));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["id".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();

        // id_1 = target.id OR (id_2 and target.id is null)
        let expected_filter = Expr::Placeholder(Placeholder {
            id: "id_0".to_owned(),
            field: None,
        })
        .eq(target_id.clone())
        .or(Expr::Placeholder(Placeholder {
            id: "id_1".to_owned(),
            field: None,
        })
        .and(target_id.clone().is_null()));

        assert_eq!(placeholders.len(), 2);

        let captured_expressions = placeholders.into_iter().map(|p| p.expr).collect_vec();

        assert!(captured_expressions.contains(&source_id));
        assert!(captured_expressions.contains(&source_id.is_null()));

        assert_eq!(generalized, expected_filter);
    }

    #[tokio::test]
    async fn test_generalize_filter_with_partitions_captures_expression() {
        // Check that when generalizing the filter, the placeholder map captures the expression needed to make the statement the same
        // when the distinct values are substitiuted in
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        let parsed_filter = col(Column::new(source.clone().into(), "id"))
            .neg()
            .eq(col(Column::new(target.clone().into(), "id")));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["id".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();

        let expected_filter = Expr::Placeholder(Placeholder {
            id: "id_0".to_owned(),
            field: None,
        })
        .eq(col(Column::new(target.clone().into(), "id")));

        assert_eq!(generalized, expected_filter);

        assert_eq!(placeholders.len(), 1);
        let placeholder_expr = placeholders.first().unwrap();

        let expected_placeholder = col(Column::new(source.clone().into(), "id")).neg();

        assert_eq!(placeholder_expr.expr, expected_placeholder);
        assert_eq!(placeholder_expr.alias, "id_0");
        assert!(!placeholder_expr.is_aggregate);
    }

    #[tokio::test]
    async fn test_generalize_filter_keeps_static_target_references() {
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        // source.id = target.id and target.id = 'C'
        let parsed_filter = col(Column::new(source.clone().into(), "id"))
            .eq(col(Column::new(target.clone().into(), "id")))
            .and(col(Column::new(target.clone().into(), "id")).eq(lit("C")));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["id".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();

        // id_0 = target.id and target.id = 'C'
        let expected_filter = Expr::Placeholder(Placeholder {
            id: "id_0".to_owned(),
            field: None,
        })
        .eq(col(Column::new(target.clone().into(), "id")))
        .and(col(Column::new(target.clone().into(), "id")).eq(lit("C")));

        assert_eq!(generalized, expected_filter);
    }

    #[tokio::test]
    async fn test_generalize_filter_with_dynamic_target_range_references() {
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        let parsed_filter = col(Column::new(source.clone().into(), "id"))
            .eq(col(Column::new(target.clone().into(), "id")));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["other".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();
        let expected_filter_l = Expr::Placeholder(Placeholder {
            id: "id_0_min".to_owned(),
            field: None,
        });
        let expected_filter_h = Expr::Placeholder(Placeholder {
            id: "id_0_max".to_owned(),
            field: None,
        });
        let expected_filter = col(Column::new(target.clone().into(), "id"))
            .between(expected_filter_l, expected_filter_h);

        assert_eq!(generalized, expected_filter);
    }

    #[tokio::test]
    async fn test_generalize_filter_removes_source_references() {
        let source = TableReference::parse_str("source");
        let target = TableReference::parse_str("target");

        let parsed_filter = col(Column::new(source.clone().into(), "id"))
            .eq(col(Column::new(target.clone().into(), "id")))
            .and(col(Column::new(source.clone().into(), "id")).eq(lit("C")));

        let mut placeholders = Vec::default();

        let generalized = generalize_filter(
            parsed_filter,
            &vec!["id".to_owned()],
            &source,
            &target,
            &id_join_schema(&source, &target),
            &mut placeholders,
            true,
        )
        .unwrap();

        let expected_filter = Expr::Placeholder(Placeholder {
            id: "id_0".to_owned(),
            field: None,
        })
        .eq(col(Column::new(target.clone().into(), "id")));

        assert_eq!(generalized, expected_filter);
    }

    #[tokio::test]
    async fn test_merge_pushdowns() {
        //See https://github.com/delta-io/delta-rs/issues/2158
        let schema = vec![
            StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                "cost".to_string(),
                DataType::Primitive(PrimitiveType::Float),
                true,
            ),
            StructField::new(
                "month".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
        ];

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("cost", ArrowDataType::Float32, true),
            Field::new("month", ArrowDataType::Utf8, true),
        ]));

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema)
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Float32Array::from(vec![Some(10.15), None])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();

        let table = table
            .write(vec![batch.clone()])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Float32Array::from(vec![
                    Some(12.15),
                    Some(11.15),
                ])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _metrics) = table
            .merge(source, "target.id = source.id and target.cost is null")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|insert| {
                insert
                    .update("id", "target.id")
                    .update("cost", "source.cost")
                    .update("month", "target.month")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | cost  | month      |",
            "+----+-------+------------+",
            "| A  | 10.15 | 2023-07-04 |",
            "| B  | 11.15 | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_row_groups_parquet_pushdown() {
        //See https://github.com/delta-io/delta-rs/issues/2362
        let schema = vec![
            StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                "cost".to_string(),
                DataType::Primitive(PrimitiveType::Float),
                true,
            ),
            StructField::new(
                "month".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
        ];

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("cost", ArrowDataType::Float32, true),
            Field::new("month", ArrowDataType::Utf8, true),
        ]));

        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema)
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let batch1 = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Float32Array::from(vec![Some(10.15), None])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();

        let batch2 = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["C", "D"])),
                Arc::new(arrow::array::Float32Array::from(vec![
                    Some(11.0),
                    Some(12.0),
                ])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();

        let table = table
            .write(vec![batch1, batch2])
            .with_write_batch_size(2)
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["C", "E"])),
                Arc::new(arrow::array::Float32Array::from(vec![
                    Some(12.15),
                    Some(11.15),
                ])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _metrics) = table
            .merge(source, "target.id = source.id and target.id >= 'C'")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|insert| {
                insert
                    .update("id", "target.id")
                    .update("cost", "source.cost")
                    .update("month", "target.month")
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source.id")
                    .set("cost", "source.cost")
                    .set("month", "source.month")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | cost  | month      |",
            "+----+-------+------------+",
            "| A  | 10.15 | 2023-07-04 |",
            "| B  |       | 2023-07-04 |",
            "| C  | 12.15 | 2023-07-04 |",
            "| D  | 12.0  | 2023-07-04 |",
            "| E  | 11.15 | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_pushdowns_partitioned() {
        //See #2158
        let schema = vec![
            StructField::new(
                "id".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
            StructField::new(
                "cost".to_string(),
                DataType::Primitive(PrimitiveType::Float),
                true,
            ),
            StructField::new(
                "month".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            ),
        ];

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("cost", ArrowDataType::Float32, true),
            Field::new("month", ArrowDataType::Utf8, true),
        ]));

        let part_cols = vec!["month"];
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema)
            .with_partition_columns(part_cols)
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Float32Array::from(vec![Some(10.15), None])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();

        let table = table
            .write(vec![batch.clone()])
            .with_save_mode(SaveMode::Append)
            .await
            .unwrap();
        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );

        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema.clone()),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["A", "B"])),
                Arc::new(arrow::array::Float32Array::from(vec![
                    Some(12.15),
                    Some(11.15),
                ])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let (table, _metrics) = table
            .merge(source, "target.id = source.id and target.cost is null")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|insert| {
                insert
                    .update("id", "target.id")
                    .update("cost", "source.cost")
                    .update("month", "target.month")
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | cost  | month      |",
            "+----+-------+------------+",
            "| A  | 10.15 | 2023-07-04 |",
            "| B  | 11.15 | 2023-07-04 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);
    }

    #[tokio::test]
    async fn test_merge_cdc_disabled() {
        let (table, source) = setup().await;

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_merge(table.clone(), metrics).await;

        // Just checking that the data wasn't actually written instead!
        if let Ok(files) = crate::logstore::tests::flatten_list_stream(
            &table.object_store(),
            Some(&object_store::path::Path::from("_change_data")),
        )
        .await
        {
            assert_eq!(
                0,
                files.len(),
                "This test should not find any written CDC files! {files:#?}"
            );
        }
    }

    #[tokio::test]
    async fn test_merge_cdc_enabled_simple() {
        // Manually creating the desired table with the right minimum CDC features
        use crate::kernel::ProtocolInner;

        let schema = get_delta_schema();

        let actions = vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())];
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema.fields().cloned())
            .with_actions(actions)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();
        assert_eq!(table.version(), Some(0));

        let schema = get_arrow_schema(&None);
        let table = write_data(table, &schema).await;

        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );
        let source = merge_source(schema);

        let (table, metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
            })
            .unwrap()
            .await
            .unwrap();

        assert_merge(table.clone(), metrics).await;

        let ctx = SessionContext::new();
        let table = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");

        let mut batches = collect(table, ctx.task_ctx())
            .await
            .expect("Failed to collect batches");

        let _ = arrow::util::pretty::print_batches(&batches);

        // The batches will contain a current _commit_timestamp which shouldn't be check_append_only
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();

        assert_batches_sorted_eq! {[
        "+----+-------+------------+------------------+-----------------+", "| id | value | modified   | _change_type     | _commit_version |", "+----+-------+------------+------------------+-----------------+", "| A  | 1     | 2021-02-01 | update_preimage  | 2               |", "| A  | 2     | 2021-02-01 | update_postimage | 2               |", "| B  | 10    | 2021-02-01 | update_preimage  | 2               |", "| B  | 10    | 2021-02-02 | update_postimage | 2               |", "| C  | 10    | 2021-02-02 | update_preimage  | 2               |", "| C  | 20    | 2023-07-04 | update_postimage | 2               |", "| X  | 30    | 2023-07-04 | insert           | 2               |", "| A  | 1     | 2021-02-01 | insert           | 1               |", "| B  | 10    | 2021-02-01 | insert           | 1               |", "| C  | 10    | 2021-02-02 | insert           | 1               |", "| D  | 100   | 2021-02-02 | insert           | 1               |", "+----+-------+------------+------------------+-----------------+", ], &batches }
    }

    #[tokio::test]
    async fn test_merge_cdc_enabled_simple_with_schema_merge() {
        // Manually creating the desired table with the right minimum CDC features
        use crate::kernel::ProtocolInner;

        let schema = get_delta_schema();

        let actions = vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())];
        let table: DeltaTable = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema.fields().cloned())
            .with_actions(actions)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();
        assert_eq!(table.version(), Some(0));

        let schema = get_arrow_schema(&None);

        let source_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", ArrowDataType::Int32, true),
            Field::new("modified", ArrowDataType::Utf8, true),
            Field::new("inserted_by", ArrowDataType::Utf8, true),
        ]));
        let table = write_data(table, &schema).await;

        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );
        let source = merge_source(schema);
        let source = source.with_column("inserted_by", lit("new_value")).unwrap();

        let (table, _) = table
            .merge(source.clone(), col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .with_merge_schema(true)
            .when_matched_update(|update| {
                update
                    .update("value", col("source.value"))
                    .update("modified", col("source.modified"))
            })
            .unwrap()
            .when_not_matched_by_source_update(|update| {
                update
                    .predicate(col("target.value").eq(lit(1)))
                    .update("value", col("target.value") + lit(1))
            })
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", col("source.id"))
                    .set("value", col("source.value"))
                    .set("modified", col("source.modified"))
                    .set("inserted_by", col("source.inserted_by"))
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+-------------+",
            "| id | value | modified   | inserted_by |",
            "+----+-------+------------+-------------+",
            "| A  | 2     | 2021-02-01 |             |",
            "| B  | 10    | 2021-02-02 |             |",
            "| C  | 20    | 2023-07-04 |             |",
            "| D  | 100   | 2021-02-02 |             |",
            "| X  | 30    | 2023-07-04 | new_value   |",
            "+----+-------+------------+-------------+",
        ];
        let actual = get_data(&table).await;
        let expected_schema_struct: StructType = source_schema.try_into_kernel().unwrap();
        assert_eq!(
            &expected_schema_struct,
            table.state().unwrap().schema().as_ref()
        );
        assert_batches_sorted_eq!(&expected, &actual);

        let ctx = SessionContext::new();
        let table = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");

        let mut batches = collect(table, ctx.task_ctx())
            .await
            .expect("Failed to collect batches");

        let _ = arrow::util::pretty::print_batches(&batches);

        // The batches will contain a current _commit_timestamp which shouldn't be check_append_only
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(6)).collect();

        assert_batches_sorted_eq! {[
        "+----+-------+------------+-------------+------------------+-----------------+", "| id | value | modified   | inserted_by | _change_type     | _commit_version |", "+----+-------+------------+-------------+------------------+-----------------+", "| A  | 1     | 2021-02-01 |             | insert           | 1               |", "| A  | 1     | 2021-02-01 |             | update_preimage  | 2               |", "| A  | 2     | 2021-02-01 |             | update_postimage | 2               |", "| B  | 10    | 2021-02-01 |             | insert           | 1               |", "| B  | 10    | 2021-02-01 |             | update_preimage  | 2               |", "| B  | 10    | 2021-02-02 |             | update_postimage | 2               |", "| C  | 10    | 2021-02-02 |             | insert           | 1               |", "| C  | 10    | 2021-02-02 |             | update_preimage  | 2               |", "| C  | 20    | 2023-07-04 |             | update_postimage | 2               |", "| D  | 100   | 2021-02-02 |             | insert           | 1               |", "| X  | 30    | 2023-07-04 | new_value   | insert           | 2               |", "+----+-------+------------+-------------+------------------+-----------------+", ], &batches }
    }

    #[tokio::test]
    async fn test_merge_cdc_enabled_delete() {
        // Manually creating the desired table with the right minimum CDC features
        use crate::kernel::ProtocolInner;

        let schema = get_delta_schema();

        let actions = vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())];
        let table: DeltaTable = DeltaTable::new_in_memory()
            .create()
            .with_columns(schema.fields().cloned())
            .with_actions(actions)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .unwrap();
        assert_eq!(table.version(), Some(0));

        let schema = get_arrow_schema(&None);
        let table = write_data(table, &schema).await;

        assert_eq!(table.version(), Some(1));
        assert_eq!(
            table.eager_snapshot().await.unwrap().log_data().num_files(),
            1
        );
        let source = merge_source(schema);

        let (table, _metrics) = table
            .merge(source, col("target.id").eq(col("source.id")))
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_by_source_delete(|delete| {
                delete.predicate(col("target.modified").gt(lit("2021-02-01")))
            })
            .unwrap()
            .await
            .unwrap();

        let expected = vec![
            "+----+-------+------------+",
            "| id | value | modified   |",
            "+----+-------+------------+",
            "| A  | 1     | 2021-02-01 |",
            "| B  | 10    | 2021-02-01 |",
            "| C  | 10    | 2021-02-02 |",
            "+----+-------+------------+",
        ];
        let actual = get_data(&table).await;
        assert_batches_sorted_eq!(&expected, &actual);

        let ctx = SessionContext::new();
        let table = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");

        let mut batches = collect(table, ctx.task_ctx())
            .await
            .expect("Failed to collect batches");

        let _ = arrow::util::pretty::print_batches(&batches);

        // The batches will contain a current _commit_timestamp which shouldn't be check_append_only
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();

        assert_batches_sorted_eq! {[
        "+----+-------+------------+--------------+-----------------+", "| id | value | modified   | _change_type | _commit_version |", "+----+-------+------------+--------------+-----------------+", "| D  | 100   | 2021-02-02 | delete       | 2               |", "| A  | 1     | 2021-02-01 | insert       | 1               |", "| B  | 10    | 2021-02-01 | insert       | 1               |", "| C  | 10    | 2021-02-02 | insert       | 1               |", "| D  | 100   | 2021-02-02 | insert       | 1               |", "+----+-------+------------+--------------+-----------------+", ], &batches }
    }

    async fn generated_column_table() -> DeltaTable {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns([
                StructField::new("id", DataType::LONG, true),
                StructField::new("x", DataType::LONG, true),
                StructField::new("y", DataType::LONG, true).with_metadata([(
                    "delta.generationExpression",
                    delta_kernel::schema::MetadataValue::String("x * 2".to_string()),
                )]),
            ])
            .await
            .unwrap();

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![5, 7])) as ArrayRef,
            ),
        ])
        .unwrap();
        table.write(vec![batch]).await.unwrap()
    }

    #[tokio::test]
    async fn test_merge_update_recomputes_generated_column() {
        let table = generated_column_table().await;

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![1])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![10])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("x", "source.x"))
            .unwrap()
            .await
            .unwrap();

        assert_batches_sorted_eq!(
            &[
                "+----+----+----+",
                "| id | x  | y  |",
                "+----+----+----+",
                "| 1  | 10 | 20 |",
                "| 2  | 7  | 14 |",
                "+----+----+----+",
            ],
            &get_data(&table).await
        );
    }

    #[tokio::test]
    async fn test_merge_update_recomputes_generated_column_in_source() {
        let table = generated_column_table().await;

        // The source has a `y` column, but the update clause doesn't set it.
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![1, 3])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![10, 4])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(arrow::array::Int64Array::from(vec![20, 8])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("x", "source.x"))
            .unwrap()
            .when_not_matched_insert(|insert| {
                insert
                    .set("id", "source.id")
                    .set("x", "source.x")
                    .set("y", "source.y")
            })
            .unwrap()
            .await
            .unwrap();

        assert_batches_sorted_eq!(
            &[
                "+----+----+----+",
                "| id | x  | y  |",
                "+----+----+----+",
                "| 1  | 10 | 20 |",
                "| 2  | 7  | 14 |",
                "| 3  | 4  | 8  |",
                "+----+----+----+",
            ],
            &get_data(&table).await
        );
    }

    #[tokio::test]
    async fn test_merge_update_checks_generated_column_set_to_null() {
        let table = generated_column_table().await;

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![1, 2])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![10, 7])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(arrow::array::Int64Array::from(vec![20, 14])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        // The second clause recomputes `y`, but the first sets it to NULL, which must still fail.
        let result = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| {
                update
                    .predicate("source.id = 1")
                    .update("x", "source.x")
                    .update("y", "NULL")
            })
            .unwrap()
            .when_matched_update(|update| update.update("x", "source.x"))
            .unwrap()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_merge_update_recomputes_generated_column_with_dot_in_name() {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns([
                StructField::new("id", DataType::LONG, true),
                StructField::new("x", DataType::LONG, true),
                StructField::new("y.z", DataType::LONG, true).with_metadata([(
                    "delta.generationExpression",
                    delta_kernel::schema::MetadataValue::String("x * 2".to_string()),
                )]),
            ])
            .await
            .unwrap();
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![1])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![5])) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = table.write(vec![batch.clone()]).await.unwrap();

        let source = SessionContext::new().read_batch(batch).unwrap();
        let (table, _) = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_matched_update(|update| update.update("x", "10"))
            .unwrap()
            .await
            .unwrap();

        assert_batches_sorted_eq!(
            &[
                "+----+----+-----+",
                "| id | x  | y.z |",
                "+----+----+-----+",
                "| 1  | 10 | 20  |",
                "+----+----+-----+",
            ],
            &get_data(&table).await
        );
    }

    #[tokio::test]
    async fn test_merge_insert_checks_generated_column_set_to_null() {
        let table = generated_column_table().await;

        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow::array::Int64Array::from(vec![3, 4])) as ArrayRef,
            ),
            (
                "x",
                Arc::new(arrow::array::Int64Array::from(vec![10, 20])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        // The source has no `y`. The second clause computes it, but the first sets it to NULL.
        let result = table
            .merge(source, "target.id = source.id")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| {
                insert
                    .predicate("source.id = 3")
                    .set("id", "source.id")
                    .set("x", "source.x")
                    .set("y", "NULL")
            })
            .unwrap()
            .when_not_matched_insert(|insert| insert.set("id", "source.id").set("x", "source.x"))
            .unwrap()
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_merge_generated_column_uses_table_types_for_narrow_source() {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns([
                StructField::new("a", DataType::LONG, true),
                StructField::new("b", DataType::LONG, true),
                StructField::new("c", DataType::LONG, true).with_metadata([(
                    "delta.generationExpression",
                    delta_kernel::schema::MetadataValue::String("a + b".to_string()),
                )]),
            ])
            .await
            .unwrap();

        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(arrow::array::Int32Array::from(vec![2_000_000_000])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(arrow::array::Int32Array::from(vec![2_000_000_000])) as ArrayRef,
            ),
        ])
        .unwrap();
        let source = SessionContext::new().read_batch(batch).unwrap();

        let (table, _) = table
            .merge(source, "target.a = source.a")
            .with_source_alias("source")
            .with_target_alias("target")
            .when_not_matched_insert(|insert| insert.set("a", "source.a").set("b", "source.b"))
            .unwrap()
            .await
            .unwrap();

        assert_batches_sorted_eq!(
            &[
                "+------------+------------+------------+",
                "| a          | b          | c          |",
                "+------------+------------+------------+",
                "| 2000000000 | 2000000000 | 4000000000 |",
                "+------------+------------+------------+",
            ],
            &get_data(&table).await
        );
    }
}
