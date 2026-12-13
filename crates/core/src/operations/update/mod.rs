//! Update records from a Delta Table for records satisfy a predicate
//!
//! When a predicate is not provided then all records are updated from the Delta
//! Table. Otherwise a scan of the Delta table is performed to mark any files
//! that contain records that satisfy the predicate. Once they are determined
//! then column values are updated with new values provided by the user
//!
//!
//! Predicates MUST be deterministic otherwise undefined behaviour may occur during the
//! scanning and rewriting phase.
//!
//! # Example
//! ```rust ignore
//! let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
//! let (table, metrics) = UpdateBuilder::new(table.object_store(), table.state)
//!     .with_predicate(col("col1").eq(lit(1)))
//!     .with_update("value", col("value") + lit(20))
//!     .await?;
//! ````

use futures::future::BoxFuture;
use futures::prelude::*;
use itertools::Itertools;
use std::{collections::HashMap, sync::Arc, time::Instant};

use arrow_schema::DataType;
use async_trait::async_trait;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::{
    catalog::Session,
    common::{Column, ScalarValue, ToDFSchema as _, exec_datafusion_err},
    error::DataFusionError,
    logical_expr::{
        ExprSchemable as _, Extension, LogicalPlan, LogicalPlanBuilder, UserDefinedLogicalNode,
        case, col, lit, when,
    },
    physical_plan::{ExecutionPlan, metrics::MetricBuilder},
    physical_planner::{ExtensionPlanner, PhysicalPlanner},
    prelude::Expr,
};
use parquet::file::properties::WriterProperties;
use serde::Serialize;

use super::common::assignment::{Assignments, resolve_assignment_key};
use super::common::cast_expr;
use super::write::execution::write_execution_plan_v2;
use super::write::generated_columns::{gc_is_enabled, recompute_generated_columns};
use crate::datafile::DeltaWriterProperties;
use crate::datafile::writer::ArrowWriterOptions;
use crate::delta_datafusion::{
    DeltaScanConfig, Expression, scan_files_where_matches, update_datafusion_session,
};
use crate::kernel::resolve_snapshot;
use crate::logstore::LogStoreRef;
use crate::logstore::with_operation;
use crate::operations::cdc::*;
use crate::protocol::DeltaOperation;
use crate::table::state::DeltaTableState;
use crate::{DeltaResult, DeltaTable, DeltaTableError};
use crate::{
    delta_datafusion::{
        DeltaColumn, DeltaSessionExt, SessionFallbackPolicy, SessionResolveContext, create_session,
        expr::fmt_expr_to_sql,
        logical::{LogicalPlanBuilderExt as _, LogicalPlanExt as _, MetricObserver},
        physical::{MetricObserverExec, find_metric_node, get_metric},
        resolve_session_state,
    },
    kernel::{
        Action, ActiveAddOptions, AddStatsPolicy, DataCheck as _, EagerSnapshot,
        StructTypeExt as _,
        transaction::{CommitBuilder, CommitProperties, PROTOCOL},
    },
};

/// Custom column name used for marking internal [RecordBatch] rows as updated
pub(crate) const UPDATE_PREDICATE_COLNAME: &str = "__delta_rs_update_predicate";

/// Internal column holding the change types a matched row is expanded into
const UPDATE_CHANGE_TYPES_COLNAME: &str = "__delta_rs_update_change_types";

#[cfg(test)]
mod tests;

const UPDATE_COUNT_ID: &str = "update_source_count";
const UPDATE_ROW_COUNT: &str = "num_updated_rows";
const COPIED_ROW_COUNT: &str = "num_copied_rows";

/// Updates records in the Delta Table.
/// See this module's documentation for more information
pub struct UpdateBuilder {
    /// Which records to update
    predicate: Option<Expression>,
    /// How to update columns in a record that match the predicate
    updates: HashMap<DeltaColumn, Expression>,
    /// A snapshot of the table's state
    snapshot: Option<EagerSnapshot>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Datafusion session state relevant for executing the input plan
    session: Option<Arc<dyn Session>>,
    session_fallback_policy: SessionFallbackPolicy,
    /// How rewritten data files are encoded
    writer_properties: DeltaWriterProperties,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
    /// safe_cast determines how data types that do not match the underlying table are handled
    /// By default an error is returned
    safe_cast: bool,
}

#[derive(Default, Serialize, Debug)]
/// Metrics collected during the Update operation
pub struct UpdateMetrics {
    /// Number of files added.
    pub num_added_files: usize,
    /// Number of files removed.
    pub num_removed_files: usize,
    /// Number of rows updated.
    pub num_updated_rows: usize,
    /// Number of rows just copied over in the process of updating files.
    pub num_copied_rows: usize,
    /// Time taken to execute the entire operation.
    pub execution_time_ms: u64,
    /// Time taken to scan the files for matches.
    pub scan_time_ms: u64,
}

impl UpdateBuilder {
    /// Create a new ['UpdateBuilder']
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<EagerSnapshot>) -> Self {
        Self {
            predicate: None,
            updates: HashMap::new(),
            snapshot,
            log_store,
            session: None,
            session_fallback_policy: SessionFallbackPolicy::default(),
            writer_properties: DeltaWriterProperties::default(),
            commit_properties: CommitProperties::default(),
            safe_cast: false,
        }
    }

    /// Which records to update
    pub fn with_predicate<E: Into<Expression>>(mut self, predicate: E) -> Self {
        self.predicate = Some(predicate.into());
        self
    }

    /// Perform an additional update expression during the operation
    ///
    /// `column` names a column, or a field of a struct column such as `s.a`. The other fields of
    /// the struct keep their value.
    pub fn with_update<S: Into<DeltaColumn>, E: Into<Expression>>(
        mut self,
        column: S,
        expression: E,
    ) -> Self {
        self.updates.insert(column.into(), expression.into());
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

    /// Specify the cast options to use when casting columns that do not match
    /// the table's schema.  When `cast_options.safe` is set true then any
    /// failures to cast a datatype will use null instead of returning an error
    /// to the user.
    ///
    /// Example (column's type is int):
    /// Input               Output
    /// 123         ->      123
    /// Test123     ->      null
    pub fn with_safe_cast(mut self, safe_cast: bool) -> Self {
        self.safe_cast = safe_cast;
        self
    }
}

#[derive(Clone, Debug)]
pub(crate) struct UpdateMetricExtensionPlanner {}

impl UpdateMetricExtensionPlanner {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {})
    }
}

#[async_trait]
impl ExtensionPlanner for UpdateMetricExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(metric_observer) = node.as_any().downcast_ref::<MetricObserver>()
            && metric_observer.id.eq(UPDATE_COUNT_ID)
        {
            return Ok(Some(MetricObserverExec::try_new(
                UPDATE_COUNT_ID.into(),
                physical_inputs,
                |batch, metrics| {
                    let array = batch.column_by_name(UPDATE_PREDICATE_COLNAME).unwrap();
                    let copied_rows = array.null_count();
                    let num_updated = array.len() - copied_rows;

                    MetricBuilder::new(metrics)
                        .global_counter(UPDATE_ROW_COUNT)
                        .add(num_updated);

                    MetricBuilder::new(metrics)
                        .global_counter(COPIED_ROW_COUNT)
                        .add(copied_rows);
                },
            )?));
        }
        Ok(None)
    }
}

#[allow(clippy::too_many_arguments)]
#[tracing::instrument(
    skip_all,
    fields(
        operation = "update",
        version = snapshot.version(),
        table_uri = %log_store.root_url(),
    )
)]
async fn execute(
    predicate: Expr,
    updates: HashMap<DeltaColumn, Expression>,
    log_store: LogStoreRef,
    snapshot: &EagerSnapshot,
    session: &dyn Session,
    writer_properties: DeltaWriterProperties,
    safe_cast: bool,
) -> DeltaResult<(Vec<Action>, UpdateMetrics)> {
    let eager_snapshot = snapshot;
    let snapshot = eager_snapshot.snapshot();
    // Validate the predicate and update expressions.
    //
    // If the predicate is not set, then all files need to be updated.
    // If it only contains partition columns then perform in memory-scan.
    // Otherwise, scan files for records that satisfy the predicate.
    //
    // For files that were identified, scan for records that match the predicate,
    // perform update operations, and then commit add and remove actions to
    // the log.

    let exec_start = Instant::now();
    let mut metrics = UpdateMetrics::default();

    let scan_config = DeltaScanConfig::new_from_session(session);
    let schema = scan_config
        .table_schema(snapshot.table_configuration())?
        .to_dfschema_ref()?;
    let updates = updates
        .into_iter()
        .map(|(key, expr)| {
            let key = resolve_assignment_key(&key, &schema, session)?;
            Ok((key, expr.resolve(session, schema.clone())?))
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    let updates = Assignments::try_new(updates)?;

    let scan_start = Instant::now();

    let maybe_scan_plan =
        scan_files_where_matches(session, snapshot, log_store.clone(), predicate).await?;
    metrics.scan_time_ms = Instant::now().duration_since(scan_start).as_millis() as u64;

    let Some(files_scan) = maybe_scan_plan else {
        // no files contain data matching the predicate, so nothing more todo.
        return Ok((vec![], metrics));
    };

    // Take advantage of how null counts are tracked in arrow arrays use the
    // null count to track how many records do NOT satisfy the predicate.  The
    // count is then exposed through the metrics through the `UpdateCountExec`
    // execution plan
    let predicate_null =
        when(files_scan.predicate.clone(), lit(true)).otherwise(lit(ScalarValue::Boolean(None)))?;
    let input = files_scan
        .scan()
        .clone()
        .into_builder()
        .with_column(UPDATE_PREDICATE_COLNAME, predicate_null)?
        .build()?;

    let plan_with_metrics = LogicalPlan::Extension(Extension {
        node: Arc::new(MetricObserver {
            id: UPDATE_COUNT_ID.into(),
            input,
            enable_pushdown: false,
        }),
    });

    let should_cdc = matches!(should_write_cdc(eager_snapshot), Ok(true));
    let plan_with_metrics = if should_cdc {
        expand_update_change_rows(plan_with_metrics)?
    } else {
        plan_with_metrics
    };

    let expressions: Vec<_> = plan_with_metrics
        .schema()
        .fields()
        .into_iter()
        .map(|field| {
            let current = col(Column::from_name(field.name()));
            let update_expr = updates.column_value(
                field.name(),
                field.data_type(),
                Some((current.clone(), field.data_type())),
                safe_cast,
            )?;
            let expr = match update_expr {
                Some(expr) => {
                    let target_type = field.data_type().clone();
                    let update_expr = if expr.get_type(plan_with_metrics.schema())? == target_type {
                        expr
                    } else {
                        cast_expr(expr, target_type, safe_cast)
                    };
                    case(col(UPDATE_PREDICATE_COLNAME))
                        .when(lit(true), update_expr)
                        .otherwise(current)?
                        .alias(field.name())
                }
                None => current,
            };
            Ok::<_, DataFusionError>(expr)
        })
        .try_collect()?;

    let plan_updated = LogicalPlanBuilder::new(plan_with_metrics)
        .project(expressions.clone())?
        .build()?;

    // A generated column that the update doesn't set is computed again from the updated row.
    // One that it does set is checked when the data is written.
    let mut generated_columns = Vec::new();
    if gc_is_enabled(eager_snapshot) {
        for generated_column in eager_snapshot.schema().get_generated_columns()? {
            if !updates.sets_column(generated_column.get_name()) {
                generated_columns.push(generated_column);
            }
        }
    }
    let plan_updated = recompute_generated_columns(
        session,
        plan_updated,
        &generated_columns,
        col(UPDATE_PREDICATE_COLNAME).is_true(),
    )?;

    let plan_updated = LogicalPlanBuilder::new(plan_updated)
        .drop_columns([UPDATE_PREDICATE_COLNAME])?
        .build()?;

    let physical_plan = session.create_physical_plan(&plan_updated).await?;

    let (mut actions, _) = write_execution_plan_v2(
        snapshot.table_configuration(),
        session,
        physical_plan.clone(),
        log_store.object_store(),
        writer_properties.apply_table_defaults(snapshot.table_configuration()),
        None,
        should_cdc,
        None,
    )
    .await?;

    let err = || DeltaTableError::Generic("Unable to locate expected metric node".into());
    let update_count = find_metric_node(UPDATE_COUNT_ID, &physical_plan).ok_or_else(err)?;
    let update_count_metrics = update_count.metrics().unwrap();

    metrics.num_updated_rows = get_metric(&update_count_metrics, UPDATE_ROW_COUNT);
    metrics.num_copied_rows = get_metric(&update_count_metrics, COPIED_ROW_COUNT);

    let root_url = Arc::new(snapshot.table_configuration().table_root().clone());
    let removes: Vec<_> = snapshot
        .active_adds(
            log_store.as_ref(),
            ActiveAddOptions {
                predicate: Some(files_scan.delta_predicate.clone()),
                stats: AddStatsPolicy::RawJson,
            },
        )
        .zip(stream::iter(std::iter::repeat((
            root_url,
            Arc::new(files_scan.files_set()),
        ))))
        .map(|(f, u)| f.map(|f| (f, u)))
        .try_filter_map(|(f, (root, valid))| async move {
            let url = root
                .clone()
                .join(f.path_raw())
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            let is_valid = valid.contains(url.as_ref());
            Ok(is_valid.then(|| Action::Remove(f.remove_action(true))))
        })
        .try_collect()
        .await?;

    metrics.num_added_files = actions
        .iter()
        .filter(|action| matches!(action, Action::Add(_)))
        .count();
    metrics.num_removed_files = removes.len();

    actions.extend(removes);

    metrics.execution_time_ms = Instant::now().duration_since(exec_start).as_millis() as u64;

    Ok((actions, metrics))
}

/// Emits each row the predicate matched twice, as `update_preimage` and `update_postimage`, and
/// keeps the predicate true only on the postimage so the preimage keeps its original values.
/// Unmatched rows get an empty `_change_type` and are only copied to the data file.
fn expand_update_change_rows(plan: LogicalPlan) -> DeltaResult<LogicalPlan> {
    let change_types = ScalarValue::List(ScalarValue::new_list(
        &[
            ScalarValue::Utf8(Some("update_preimage".into())),
            ScalarValue::Utf8(Some("update_postimage".into())),
        ],
        &DataType::Utf8,
        false,
    ));
    let expanded = plan
        .into_builder()
        .with_column(
            UPDATE_CHANGE_TYPES_COLNAME,
            when(col(UPDATE_PREDICATE_COLNAME).is_true(), lit(change_types)).end()?,
        )?
        .unnest_column(UPDATE_CHANGE_TYPES_COLNAME)?
        .build()?;

    let change_type = col(UPDATE_CHANGE_TYPES_COLNAME);
    let projection: Vec<_> = expanded
        .schema()
        .columns()
        .into_iter()
        .filter(|c| c.name != UPDATE_PREDICATE_COLNAME && c.name != UPDATE_CHANGE_TYPES_COLNAME)
        .map(Expr::Column)
        .chain([
            when(change_type.clone().eq(lit("update_postimage")), lit(true))
                .otherwise(lit(ScalarValue::Boolean(None)))?
                .alias(UPDATE_PREDICATE_COLNAME),
            when(change_type.clone().is_null(), lit(""))
                .otherwise(change_type)?
                .alias(CDC_COLUMN_NAME),
        ])
        .collect();

    Ok(LogicalPlanBuilder::new(expanded)
        .project(projection)?
        .build()?)
}

impl std::future::IntoFuture for UpdateBuilder {
    type Output = DeltaResult<(DeltaTable, UpdateMetrics)>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;
            PROTOCOL.check_append_only(&snapshot)?;
            PROTOCOL.can_write_to(&snapshot)?;

            let (state, _) = resolve_session_state(
                this.session.as_deref(),
                this.session_fallback_policy,
                || create_session().state(),
                SessionResolveContext {
                    operation: "update",
                    table_uri: Some(this.log_store.root_url()),
                    cdc: false,
                },
            )?;
            update_datafusion_session(&state, &this.log_store)?;
            state.ensure_log_store_registered(this.log_store.as_ref())?;

            if this.updates.is_empty() {
                return Ok((
                    DeltaTable::new_with_state(this.log_store, DeltaTableState::new(snapshot)),
                    UpdateMetrics::default(),
                ));
            }

            let parent = this.log_store.clone();
            let (state, metrics) = with_operation(&parent, |log_store| async move {
                let predicate = this
                    .predicate
                    .map(|p| {
                        let scan_config = DeltaScanConfig::new_from_session(&state);
                        let predicate_schema = scan_config
                            .table_schema(snapshot.table_configuration())?
                            .to_dfschema_ref()?;
                        p.resolve(&state, predicate_schema)
                    })
                    .transpose()?;

                let predicate = predicate.unwrap_or(lit(true));
                let operation = DeltaOperation::Update {
                    predicate: Some(fmt_expr_to_sql(&predicate)?),
                };

                let (actions, metrics) = execute(
                    predicate,
                    this.updates,
                    log_store.clone(),
                    &snapshot,
                    &state,
                    this.writer_properties,
                    this.safe_cast,
                )
                .await?;

                // if no files were re-written, we can skip the commit.
                if actions.is_empty() {
                    return Ok((DeltaTableState::new(snapshot), metrics));
                }

                let mut props = this.commit_properties;
                props
                    .app_metadata
                    .insert("readVersion".to_owned(), snapshot.version().into());
                props.app_metadata.insert(
                    "operationMetrics".to_owned(),
                    serde_json::to_value(&metrics)?,
                );

                let commit = CommitBuilder::from(props)
                    .with_actions(actions)
                    .build(Some(&snapshot), log_store, operation)
                    .await?;

                Ok((commit.snapshot(), metrics))
            })
            .await?;

            Ok((DeltaTable::new_with_state(parent, state), metrics))
        })
    }
}
