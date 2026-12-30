//! Utility functions to determine early filters for file/partition pruning
use std::collections::HashMap;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use datafusion::catalog::Session;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, ScalarValue, TableReference, exec_err};
use datafusion::datasource::provider_as_source;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions_aggregate::expr_fn::{max, min};
use datafusion::logical_expr::expr::{InList, Placeholder};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{
    Aggregate, Between, BinaryExpr, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator,
    cast, lit,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use either::{Left, Right};
use futures::channel::mpsc;
use futures::{StreamExt as _, TryStreamExt as _};
use itertools::Itertools;
use parking_lot::Mutex;

use crate::kernel::Snapshot;
use crate::{DeltaResult, DeltaTableError};

#[derive(Debug)]
enum ReferenceTableCheck {
    HasReference(String),
    NoReference,
    Unknown,
}
impl ReferenceTableCheck {
    fn has_reference(&self) -> bool {
        matches!(self, ReferenceTableCheck::HasReference(_))
    }
}

fn references_table(expr: &Expr, table: &TableReference) -> ReferenceTableCheck {
    match expr {
        Expr::Alias(alias) => references_table(&alias.expr, table),
        Expr::Column(col) => col
            .relation
            .as_ref()
            .map(|rel| {
                if rel == table {
                    ReferenceTableCheck::HasReference(col.name.to_owned())
                } else {
                    ReferenceTableCheck::NoReference
                }
            })
            .unwrap_or(ReferenceTableCheck::NoReference),
        Expr::Negative(neg) => references_table(neg, table),
        Expr::Cast(cast) => references_table(&cast.expr, table),
        Expr::TryCast(try_cast) => references_table(&try_cast.expr, table),
        Expr::ScalarFunction(func) => {
            if func.args.len() == 1 {
                references_table(&func.args[0], table)
            } else {
                ReferenceTableCheck::Unknown
            }
        }
        Expr::IsNull(inner) => references_table(inner, table),
        Expr::Literal(_, _) => ReferenceTableCheck::NoReference,
        _ => ReferenceTableCheck::Unknown,
    }
}

/// How the values of a type sort. A cast between two types of one sort order keeps the order of
/// the values.
#[derive(PartialEq)]
enum SortOrder {
    Numeric,
    String,
    Binary,
    Temporal,
}

fn sort_order(data_type: &DataType) -> Option<SortOrder> {
    match data_type {
        DataType::Dictionary(_, value) => sort_order(value),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(SortOrder::String),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => Some(SortOrder::Binary),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            Some(SortOrder::Temporal)
        }
        numeric if numeric.is_numeric() => Some(SortOrder::Numeric),
        _ => None,
    }
}

/// Whether a cast from `from` to `to` keeps the order of the values
fn same_sort_order(from: &DataType, to: &DataType) -> bool {
    from == to || sort_order(from).is_some_and(|order| sort_order(to) == Some(order))
}

/// `source` as the join compares it with `target`, for the placeholder values.
///
/// The join casts both sides to a common type. A cast that keeps the order of the values changes
/// neither the bounds nor the distinct values, so the source is cast only when its order changes,
/// such as a string that the join compares as an integer.
///
/// Returns `None` when the cast of the target changes its order: the join then implies no filter
/// on the uncast target column.
fn source_as_joined(source: Expr, target: &Expr, schema: &DFSchema) -> Option<Expr> {
    let source_type = source.get_type(schema).ok()?;
    let target_type = target.get_type(schema).ok()?;
    let joined_type = comparison_coercion(&source_type, &target_type)?;
    if !same_sort_order(&target_type, &joined_type) {
        return None;
    }
    Some(if same_sort_order(&source_type, &joined_type) {
        source
    } else {
        cast(source, joined_type)
    })
}

fn construct_placeholder(
    binary: BinaryExpr,
    source_left: bool,
    is_partition_column: bool,
    column_name: String,
    schema: &DFSchema,
    placeholders: &mut Vec<PredicatePlaceholder>,
) -> Option<Expr> {
    let (source_expr, target_expr) = if source_left {
        (binary.left, binary.right)
    } else {
        (binary.right, binary.left)
    };
    let source_expr = source_as_joined(*source_expr, &target_expr, schema)?;

    if is_partition_column {
        let placeholder_name = format!("{column_name}_{}", placeholders.len());
        let placeholder = Box::new(Expr::Placeholder(Placeholder {
            id: placeholder_name.clone(),
            field: None,
        }));

        let (left, right) = if source_left {
            (placeholder, target_expr)
        } else {
            (target_expr, placeholder)
        };

        let replaced = Expr::BinaryExpr(BinaryExpr {
            left,
            op: binary.op,
            right,
        });

        placeholders.push(PredicatePlaceholder {
            expr: source_expr,
            alias: placeholder_name,
            is_aggregate: false,
        });

        Some(replaced)
    } else {
        match binary.op {
            Operator::Eq => {
                let name_min = format!("{column_name}_{}_min", placeholders.len());
                let placeholder_min = Expr::Placeholder(Placeholder {
                    id: name_min.clone(),
                    field: None,
                });
                let name_max = format!("{column_name}_{}_max", placeholders.len());
                let placeholder_max = Expr::Placeholder(Placeholder {
                    id: name_max.clone(),
                    field: None,
                });
                let replaced = Expr::Between(Between {
                    expr: target_expr,
                    negated: false,
                    low: placeholder_min.into(),
                    high: placeholder_max.into(),
                });

                placeholders.push(PredicatePlaceholder {
                    expr: min(source_expr.clone()),
                    alias: name_min,
                    is_aggregate: true,
                });
                placeholders.push(PredicatePlaceholder {
                    expr: max(source_expr),
                    alias: name_max,
                    is_aggregate: true,
                });
                Some(replaced)
            }
            _ => None,
        }
    }
}

fn replace_placeholders(expr: Expr, placeholders: &HashMap<String, ScalarValue>) -> Expr {
    expr.transform(&|expr| match expr {
        Expr::Placeholder(Placeholder { id, .. }) => {
            let value = placeholders[&id].clone();
            // Replace the placeholder with the value
            Ok(Transformed::yes(lit(value)))
        }
        _ => Ok(Transformed::no(expr)),
    })
    .unwrap()
    .data
}

pub(crate) struct PredicatePlaceholder {
    pub expr: Expr,
    pub alias: String,
    pub is_aggregate: bool,
}

/// Takes the predicate provided and does three things:
///
/// 1. for any relations between a source column and a partition target column,
///    replace source with a placeholder matching the name of the partition
///    columns
///
/// 2. for any is equal relations between a source column and a non-partition target column,
///    replace source with is between expression with min(source_column) and max(source_column) placeholders
///
/// 3. for any other relation with a source column, remove them.
///
/// For example, for the predicate:
///
/// `source.date = target.date and source.id = target.id and frob > 42`
///
/// where `date` is a partition column, would result in the expr:
///
/// `$date_0 = target.date and target.id between $id_1_min and $id_1_max and frob > 42`
///
/// This leaves us with a predicate that we can push into delta scan after expanding it out to
/// a conjunction between the distinct partitions in the source input.
///
pub(crate) fn generalize_filter(
    predicate: Expr,
    partition_columns: &Vec<String>,
    source_name: &TableReference,
    target_name: &TableReference,
    schema: &DFSchema,
    placeholders: &mut Vec<PredicatePlaceholder>,
    with_placeholders: bool,
) -> Option<Expr> {
    match predicate {
        Expr::BinaryExpr(binary) => {
            if with_placeholders {
                if references_table(&binary.right, source_name).has_reference() {
                    if let ReferenceTableCheck::HasReference(left_target) =
                        references_table(&binary.left, target_name)
                    {
                        return construct_placeholder(
                            binary,
                            false,
                            partition_columns.contains(&left_target),
                            left_target,
                            schema,
                            placeholders,
                        );
                    }
                    return None;
                }
                if references_table(&binary.left, source_name).has_reference() {
                    if let ReferenceTableCheck::HasReference(right_target) =
                        references_table(&binary.right, target_name)
                    {
                        return construct_placeholder(
                            binary,
                            true,
                            partition_columns.contains(&right_target),
                            right_target,
                            schema,
                            placeholders,
                        );
                    }
                    return None;
                }
            }

            let left = generalize_filter(
                *binary.left,
                partition_columns,
                source_name,
                target_name,
                schema,
                placeholders,
                with_placeholders,
            );
            let right = generalize_filter(
                *binary.right,
                partition_columns,
                source_name,
                target_name,
                schema,
                placeholders,
                with_placeholders,
            );

            match (left, right) {
                (None, None) => None,
                (None, Some(one_side)) | (Some(one_side), None) => {
                    // in the case of an AND clause, it's safe to generalize the filter down to just one side of the AND.
                    // this is because this filter will be more permissive than the actual predicate, so we know that
                    // we will catch all data that could be matched by the predicate. For OR this is not the case - we
                    // could potentially eliminate one side of the predicate and the filter would only match half the
                    // cases that would have satisfied the match predicate.
                    match binary.op {
                        Operator::And => Some(one_side),
                        Operator::Or => None,
                        _ => None,
                    }
                }
                (Some(l), Some(r)) => Expr::BinaryExpr(BinaryExpr {
                    left: l.into(),
                    op: binary.op,
                    right: r.into(),
                })
                .into(),
            }
        }
        Expr::InList(in_list) => {
            let compare_expr = generalize_filter(
                *in_list.expr,
                partition_columns,
                source_name,
                target_name,
                schema,
                placeholders,
                with_placeholders,
            )?;

            let mut list_expr = Vec::new();
            for item in in_list.list.into_iter() {
                match item {
                    // If it's a literal just immediately push it in list_expr so we can avoid the unnecessary generalizing
                    Expr::Literal(_, _) => list_expr.push(item),
                    _ => {
                        if let Some(item) = generalize_filter(
                            item.clone(),
                            partition_columns,
                            source_name,
                            target_name,
                            schema,
                            placeholders,
                            with_placeholders,
                        ) {
                            list_expr.push(item)
                        }
                    }
                }
            }
            if !list_expr.is_empty() {
                Expr::InList(InList {
                    expr: compare_expr.into(),
                    list: list_expr,
                    negated: in_list.negated,
                })
                .into()
            } else {
                None
            }
        }
        other => match references_table(&other, source_name) {
            ReferenceTableCheck::HasReference(col) => {
                if with_placeholders {
                    let placeholder_name = format!("{col}_{}", placeholders.len());

                    let placeholder = Expr::Placeholder(Placeholder {
                        id: placeholder_name.clone(),
                        field: None,
                    });

                    placeholders.push(PredicatePlaceholder {
                        expr: other,
                        alias: placeholder_name,
                        is_aggregate: true,
                    });
                    Some(placeholder)
                } else {
                    None
                }
            }
            ReferenceTableCheck::NoReference => Some(other),
            ReferenceTableCheck::Unknown => None,
        },
    }
}

/// Schema of the join of `source` with the target table, which the types of the join predicate
/// are resolved in
fn join_schema(
    source: &LogicalPlan,
    target_name: &TableReference,
    table_snapshot: &EagerSnapshot,
) -> DeltaResult<DFSchema> {
    let target = DFSchema::try_from_qualified_schema(
        target_name.clone(),
        table_snapshot.arrow_schema().as_ref(),
    )?;
    Ok(source.schema().join(&target)?)
}

pub(crate) async fn try_construct_early_filter(
    join_predicate: Expr,
    table_snapshot: &Snapshot,
    session_state: &dyn Session,
    source: &LogicalPlan,
    source_name: &TableReference,
    target_name: &TableReference,
    streaming_source: bool,
) -> DeltaResult<Option<Expr>> {
    let table_metadata = table_snapshot.metadata();
    let partition_columns = table_metadata.partition_columns();

    let mut placeholders = Vec::default();
    let join_schema = join_schema(source, target_name, table_snapshot)?;

    match generalize_filter(
        join_predicate,
        &partition_columns.to_vec(),
        source_name,
        target_name,
        &join_schema,
        &mut placeholders,
        !streaming_source,
    ) {
        None => Ok(None),
        Some(filter) => {
            if placeholders.is_empty() || streaming_source {
                // if we haven't recognised any source predicates in the join predicate, return our filter with static only predicates
                Ok(Some(filter))
            } else {
                // if we have some filters, which depend on the source df, then collect the placeholders values from the source data
                let aggregate = placeholder_aggregate(source.clone(), placeholders)?;
                let execution_plan = session_state.create_physical_plan(&aggregate).await?;
                let items = execute_plan_to_batch(session_state, execution_plan).await?;
                filter_from_placeholder_values(&filter, &items)
            }
        }
    }
}

/// Aggregate the placeholder values of an early filter from the source.
///
/// We aggregate the distinct values for partitions with the group_columns and stats(min, max) for dynamic filter as agg_columns
/// Can be translated into `SELECT partition1 as part1_0, min(id) as id_1_min, max(id) as id_1_max FROM source GROUP BY partition1`
fn placeholder_aggregate(
    source: LogicalPlan,
    placeholders: Vec<PredicatePlaceholder>,
) -> DeltaResult<LogicalPlan> {
    let (agg_columns, group_columns) = placeholders.into_iter().partition_map(|p| {
        if p.is_aggregate {
            Left(p.expr.alias(p.alias))
        } else {
            Right(p.expr.alias(p.alias))
        }
    });
    Ok(LogicalPlan::Aggregate(Aggregate::try_new(
        source.into(),
        group_columns,
        agg_columns,
    )?))
}

/// Replace the placeholders of `filter` with the values of each row of `items`, and combine the
/// rows with `OR`. Returns `None` when `items` has no rows.
pub(crate) fn filter_from_placeholder_values(
    filter: &Expr,
    items: &RecordBatch,
) -> DeltaResult<Option<Expr>> {
    let placeholder_names = items
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect_vec();
    let terms = (0..items.num_rows())
        .map(|i| {
            let replacements = placeholder_names
                .iter()
                .map(|placeholder| {
                    let col = items.column_by_name(placeholder).unwrap();
                    let value = ScalarValue::try_from_array(col, i)?;
                    Ok((placeholder.clone(), value))
                })
                .try_collect::<_, _, DeltaTableError>()?;
            Ok(replace_placeholders(filter.clone(), &replacements))
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(disjunction(terms))
}

/// Disjunctions up to this many terms keep the left-deep shape a hand-written chain has.
const BALANCED_DISJUNCTION_THRESHOLD: usize = 256;

/// Combines `terms` with `OR`, pairwise past [`BALANCED_DISJUNCTION_THRESHOLD`] so tree depth is
/// O(log n): a left-deep tree of thousands of terms overflows the stack when walked.
fn disjunction(mut terms: Vec<Expr>) -> Option<Expr> {
    if terms.len() <= BALANCED_DISJUNCTION_THRESHOLD {
        return terms.into_iter().reduce(Expr::or);
    }
    while terms.len() > 1 {
        let mut next = Vec::with_capacity(terms.len().div_ceil(2));
        let mut iter = terms.into_iter();
        while let Some(a) = iter.next() {
            next.push(match iter.next() {
                Some(b) => a.or(b),
                None => a,
            });
        }
        terms = next;
    }
    terms.pop()
}

/// Default additional buffer of batches in flight between a streaming source and the aggregation of its
/// placeholder values.
pub(super) const DEFAULT_STREAMING_FILTER_BUFFER: usize = 4;

/// The early filter of a MERGE with a source that can only be read once.
///
/// The placeholder values are aggregated from the batches sent to `batch_sender` while the join
/// reads the source, see [`super::source_stats`].
pub(crate) struct StreamingEarlyFilter {
    /// Early filter with placeholders for the source values, see [`generalize_filter`]
    pub filter: Expr,
    /// Aggregates the placeholder values from the batches sent to `batch_sender`
    pub aggregate: Arc<dyn ExecutionPlan>,
    pub batch_sender: mpsc::Sender<RecordBatch>,
}

/// Plan the early filter for a source that can only be read once.
///
/// Returns `None` when the filter does not depend on source values. The static part of the
/// filter is then returned by [`try_construct_early_filter`].
pub(crate) async fn try_construct_streaming_early_filter(
    join_predicate: Expr,
    table_snapshot: &Snapshot,
    session_state: &dyn Session,
    source: &LogicalPlan,
    source_name: &TableReference,
    target_name: &TableReference,
    buffer: usize,
) -> DeltaResult<Option<StreamingEarlyFilter>> {
    let partition_columns = table_snapshot.metadata().partition_columns();
    let mut placeholders = Vec::default();
    let join_schema = join_schema(source, target_name, table_snapshot)?;
    let Some(filter) = generalize_filter(
        join_predicate,
        &partition_columns.to_vec(),
        source_name,
        target_name,
        &join_schema,
        &mut placeholders,
        true,
    ) else {
        return Ok(None);
    };
    if placeholders.is_empty() {
        return Ok(None);
    }

    let schema = Arc::new(source.schema().as_arrow().clone());
    let (batch_sender, receiver) = mpsc::channel(buffer);
    let input = StreamingTable::try_new(
        Arc::clone(&schema),
        vec![Arc::new(ReceiverPartition {
            schema,
            receiver: Mutex::new(Some(receiver)),
        })],
    )?;
    let input = LogicalPlanBuilder::scan(
        source_name.clone(),
        provider_as_source(Arc::new(input)),
        None,
    )?
    .build()?;
    let aggregate = placeholder_aggregate(input, placeholders)?;
    let aggregate = session_state.create_physical_plan(&aggregate).await?;
    Ok(Some(StreamingEarlyFilter {
        filter,
        aggregate,
        batch_sender,
    }))
}

/// Yields the batches sent to a channel. It can be executed once.
#[derive(Debug)]
struct ReceiverPartition {
    schema: SchemaRef,
    receiver: Mutex<Option<mpsc::Receiver<RecordBatch>>>,
}

impl PartitionStream for ReceiverPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        match self.receiver.lock().take() {
            Some(receiver) => Box::pin(RecordBatchStreamAdapter::new(schema, receiver.map(Ok))),
            None => Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::once(async {
                    exec_err!("MERGE source batches can only be read once")
                }),
            )),
        }
    }
}

async fn execute_plan_to_batch(
    state: &dyn Session,
    plan: Arc<dyn ExecutionPlan>,
) -> DeltaResult<arrow::record_batch::RecordBatch> {
    let data = futures::future::try_join_all(
        (0..plan.properties().output_partitioning().partition_count()).map(|p| {
            let plan_copy = plan.clone();
            let task_context = state.task_ctx().clone();
            async move {
                let batch_stream = plan_copy.execute(p, task_context)?;
                let schema = batch_stream.schema();
                let batches = batch_stream.try_collect::<Vec<_>>().await?;
                datafusion::error::Result::<_>::Ok(concat_batches(&schema, batches.iter())?)
            }
        }),
    )
    .await?;

    Ok(concat_batches(&plan.schema(), data.iter())?)
}

#[cfg(test)]
mod tests {
    use crate::operations::merge::tests::setup_table;
    use crate::operations::merge::try_construct_early_filter;
    use crate::writer::test_utils::get_arrow_schema;

    use arrow::record_batch::RecordBatch;

    use datafusion::datasource::provider_as_source;

    use datafusion::common::Column;
    use datafusion::common::ScalarValue;
    use datafusion::common::TableReference;
    use datafusion::logical_expr::col;
    use datafusion::prelude::*;

    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::logical_expr::Operator;

    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::DFSchema;
    use rstest::rstest;

    use super::source_as_joined;
    use crate::DeltaTable;
    use crate::kernel::{DataType as KernelDataType, PrimitiveType};

    #[tokio::test]
    async fn test_try_construct_early_filter_with_partitions_expands() {
        let schema = get_arrow_schema(&None);
        let table = setup_table(Some(vec!["id"])).await;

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

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = make_join_predicate(&source_name, &target_name);

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let split_pred = {
            fn split(expr: Expr, parts: &mut Vec<(String, String)>) {
                match expr {
                    Expr::BinaryExpr(ex) if ex.op == Operator::Or => {
                        split(*ex.left, parts);
                        split(*ex.right, parts);
                    }
                    Expr::BinaryExpr(ex) if ex.op == Operator::Eq => {
                        let col = match *ex.right {
                            Expr::Column(col) => col.name,
                            ex => panic!("expected column in pred, got {ex}!"),
                        };

                        let value = match *ex.left {
                            Expr::Literal(ScalarValue::Utf8(Some(value)), _) => value,
                            ex => panic!("expected value in predicate, got {ex}!"),
                        };

                        parts.push((col, value))
                    }

                    expr => panic!("expected either = or OR, got {expr}"),
                }
            }

            let mut parts = vec![];
            split(pred.unwrap(), &mut parts);
            parts.sort();
            parts
        };

        let expected_pred_parts = [
            ("id".to_owned(), "B".to_owned()),
            ("id".to_owned(), "C".to_owned()),
            ("id".to_owned(), "X".to_owned()),
        ];

        assert_eq!(split_pred, expected_pred_parts);
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_with_range() {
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
                Arc::new(arrow::array::StringArray::from(vec!["B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = make_join_predicate(&source_name, &target_name);

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let filter = col(Column::new(Some(target_name.clone()), "id")).between(lit("B"), lit("C"));
        assert_eq!(pred.unwrap(), filter);
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_with_partition_and_range() {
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
                Arc::new(arrow::array::StringArray::from(vec!["B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-04",
                ])),
            ],
        )
        .unwrap();
        let source = ctx.read_batch(batch).unwrap();

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = make_join_predicate(&source_name, &target_name).and(
            col(Column::new(Some(source_name.clone()), "modified"))
                .eq(col(Column::new(Some(target_name.clone()), "modified"))),
        );

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let filter = col(Column::new(Some(target_name.clone()), "id"))
            .between(lit("B"), lit("C"))
            .and(lit("2023-07-04").eq(col(Column::new(Some(target_name.clone()), "modified"))));
        assert_eq!(pred.unwrap(), filter);
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_with_is_in_literals() {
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
                Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source_df = ctx.read_batch(batch).unwrap();

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source_plan = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source_df.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = make_join_predicate(&source_name, &target_name).and(
            col("modified".to_owned()).in_list(
                vec![lit("2023-07-05"), lit("2023-07-06"), lit("2023-07-07")],
                false,
            ),
        );

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source_plan,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let filter = col(Column::new(Some(target_name.clone()), "id"))
            .between(lit("A"), lit("C"))
            .and(col(Column::new_unqualified("modified")).in_list(
                vec![lit("2023-07-05"), lit("2023-07-06"), lit("2023-07-07")],
                false,
            ));
        assert_eq!(pred.unwrap(), filter);
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_with_is_in_columns() {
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
                Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source_df = ctx.read_batch(batch).unwrap();

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source_plan = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source_df.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = make_join_predicate(&source_name, &target_name).and(
            col("modified".to_owned()).in_list(
                vec![
                    col(Column::new(Some(target_name.clone()), "id")),
                    col(Column::new(Some(target_name.clone()), "modified")),
                ],
                false,
            ),
        );

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source_plan,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let filter = col(Column::new(Some(target_name.clone()), "id"))
            .between(lit("A"), lit("C"))
            .and(col(Column::new_unqualified("modified")).in_list(
                vec![
                    col(Column::new(Some(target_name.clone()), "id")),
                    col(Column::new(Some(target_name.clone()), "modified")),
                ],
                false,
            ));
        assert_eq!(pred.unwrap(), filter);
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_with_is_in_ident_and_cols() {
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
                Arc::new(arrow::array::StringArray::from(vec!["A", "B", "C"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 20, 30])),
                Arc::new(arrow::array::StringArray::from(vec![
                    "2023-07-04",
                    "2023-07-05",
                    "2023-07-05",
                ])),
            ],
        )
        .unwrap();
        let source_df = ctx.read_batch(batch).unwrap();

        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");

        let source_plan = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(source_df.into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let join_predicate = col(Column::new(Some(source_name.clone()), "id"))
            .eq(col(Column::new(Some(target_name.clone()), "id")))
            .and(ident("source.id").in_list(
                vec![
                    col(Column::new(Some(target_name.clone()), "id")),
                    col(Column::new(Some(target_name.clone()), "modified")),
                ],
                false,
            ));

        let pred = try_construct_early_filter(
            join_predicate,
            table.state().unwrap().snapshot(),
            &ctx.state(),
            &source_plan,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();

        assert!(pred.is_some());

        let filter = col(Column::new(Some(target_name.clone()), "id"))
            .between(lit("A"), lit("C"))
            .and(ident("source.id").in_list(
                vec![
                    col(Column::new(Some(target_name.clone()), "id")),
                    col(Column::new(Some(target_name.clone()), "modified")),
                ],
                false,
            ));
        assert_eq!(pred.unwrap(), filter);
    }

    /// What the placeholder values of `source.key = target.key` are taken from
    #[derive(Debug, PartialEq)]
    enum SourceKey {
        /// The source column itself
        Uncast,
        /// The source column cast to the type the join compares in
        CastTo(DataType),
        /// Nothing: the join implies no filter on the target column
        NoFilter,
    }
    use SourceKey::{CastTo, NoFilter, Uncast};

    fn timestamp(unit: TimeUnit, time_zone: Option<&str>) -> DataType {
        DataType::Timestamp(unit, time_zone.map(Into::into))
    }

    fn dictionary(value: DataType) -> DataType {
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(value))
    }

    #[rstest]
    // Equal types
    #[case::string(DataType::Utf8, DataType::Utf8, Uncast)]
    #[case::integer(DataType::Int32, DataType::Int32, Uncast)]
    // Types of one sort order: the source bounds hold without a cast
    #[case::large_string_to_string(DataType::LargeUtf8, DataType::Utf8, Uncast)]
    #[case::string_view_to_string(DataType::Utf8View, DataType::Utf8, Uncast)]
    #[case::string_to_string_view(DataType::Utf8, DataType::Utf8View, Uncast)]
    #[case::dictionary_to_string(dictionary(DataType::Utf8), DataType::Utf8, Uncast)]
    #[case::long_to_integer(DataType::Int64, DataType::Int32, Uncast)]
    #[case::integer_to_long(DataType::Int32, DataType::Int64, Uncast)]
    #[case::double_to_integer(DataType::Float64, DataType::Int32, Uncast)]
    #[case::decimal_to_long(DataType::Decimal128(10, 2), DataType::Int64, Uncast)]
    #[case::binary_view_to_binary(DataType::BinaryView, DataType::Binary, Uncast)]
    #[case::date_to_timestamp(
        DataType::Date32,
        timestamp(TimeUnit::Microsecond, Some("UTC")),
        Uncast
    )]
    #[case::timestamp_units(
        timestamp(TimeUnit::Nanosecond, None),
        timestamp(TimeUnit::Microsecond, Some("UTC")),
        Uncast
    )]
    // The join compares the source in the target's sort order: cast the source to it
    #[case::string_to_integer(DataType::Utf8, DataType::Int32, CastTo(DataType::Int32))]
    #[case::string_view_to_long(DataType::Utf8View, DataType::Int64, CastTo(DataType::Int64))]
    #[case::string_to_date(DataType::Utf8, DataType::Date32, CastTo(DataType::Date32))]
    // The join compares the target in another sort order: no filter on the target column
    #[case::integer_to_string(DataType::Int32, DataType::Utf8, NoFilter)]
    #[case::long_to_string_view(DataType::Int64, DataType::Utf8View, NoFilter)]
    #[case::date_to_string(DataType::Date32, DataType::Utf8, NoFilter)]
    #[case::boolean_to_integer(DataType::Boolean, DataType::Int32, NoFilter)]
    fn test_source_as_joined(
        #[case] source_type: DataType,
        #[case] target_type: DataType,
        #[case] expected: SourceKey,
    ) {
        let side = |name: &str, data_type| {
            DFSchema::try_from_qualified_schema(
                name,
                &Schema::new(vec![Field::new("key", data_type, true)]),
            )
            .unwrap()
        };
        let schema = side("source", source_type)
            .join(&side("target", target_type))
            .unwrap();
        let source = col("source.key");

        let actual = match source_as_joined(source.clone(), &col("target.key"), &schema) {
            None => NoFilter,
            Some(Expr::Cast(cast)) => {
                assert_eq!(*cast.expr, source);
                CastTo(cast.field.data_type().clone())
            }
            Some(expr) => {
                assert_eq!(expr, source);
                Uncast
            }
        };
        assert_eq!(actual, expected);
    }

    /// Runs the early filter of `source.key = target.key` on the target rows and returns the keys
    /// it keeps. The source holds the keys 2, 5 and 10.
    #[rstest]
    // A range over strings: "10" <= key <= "5"
    #[case::string_to_string(DataType::Utf8, PrimitiveType::String, &["10", "100", "2", "5"])]
    #[case::string_view_to_string(DataType::Utf8View, PrimitiveType::String, &["10", "100", "2", "5"])]
    // A range over numbers: 2 <= key <= 10
    #[case::long_to_integer(DataType::Int64, PrimitiveType::Integer, &["10", "2", "5", "7"])]
    #[case::integer_to_long(DataType::Int32, PrimitiveType::Long, &["10", "2", "5", "7"])]
    #[case::string_to_integer(DataType::Utf8, PrimitiveType::Integer, &["10", "2", "5", "7"])]
    // No filter
    #[case::integer_to_string(DataType::Int32, PrimitiveType::String, &["1", "10", "100", "2", "5", "7"])]
    #[tokio::test]
    async fn test_early_filter_keeps_the_rows_the_join_matches(
        #[case] source_type: DataType,
        #[case] target_type: PrimitiveType,
        #[case] expected_kept: &[&str],
    ) {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_column("key", KernelDataType::Primitive(target_type), true, None)
            .await
            .unwrap();
        let snapshot = table.snapshot().unwrap().snapshot();
        let target_type = snapshot.arrow_schema().field(0).data_type().clone();

        let ctx = SessionContext::new();
        let keys = |keys: &[&str], data_type: &DataType| {
            let keys: ArrayRef = Arc::new(StringArray::from(keys.to_vec()));
            let keys = arrow::compute::cast(&keys, data_type).unwrap();
            ctx.read_batch(RecordBatch::try_from_iter([("key", keys)]).unwrap())
                .unwrap()
        };
        let scan = |name: &TableReference, df: DataFrame| {
            LogicalPlanBuilder::scan(name.clone(), provider_as_source(df.into_view()), None)
                .unwrap()
                .build()
                .unwrap()
        };
        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");
        let source = scan(&source_name, keys(&["10", "2", "5"], &source_type));
        let target = scan(
            &target_name,
            keys(&["1", "2", "5", "7", "10", "100"], &target_type),
        );
        let join_predicate = make_key_predicate(&source_name, &target_name);

        let filter = try_construct_early_filter(
            join_predicate.clone(),
            snapshot,
            &ctx.state(),
            &source,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap();
        let kept = DataFrame::new(ctx.state(), target)
            .filter(filter.unwrap_or(lit(true)))
            .unwrap();

        let matched = kept
            .clone()
            .join_on(
                DataFrame::new(ctx.state(), source),
                JoinType::Inner,
                [join_predicate],
            )
            .unwrap();
        assert_eq!(matched.count().await.unwrap(), 3);

        let kept = kept
            .select([cast(col("target.key"), DataType::Utf8).alias("key")])
            .unwrap()
            .sort_by(vec![col("key")])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let kept = arrow::compute::concat_batches(&kept[0].schema(), &kept).unwrap();
        let expected: ArrayRef = Arc::new(StringArray::from(expected_kept.to_vec()));
        assert_eq!(kept.column(0), &expected);
    }

    /// `source.key = target.key`
    fn make_key_predicate(source_name: &TableReference, target_name: &TableReference) -> Expr {
        col(Column::new(Some(source_name.clone()), "key"))
            .eq(col(Column::new(Some(target_name.clone()), "key")))
    }

    /// Early filter of `source.{source_column} = target.{target_column}`, where `id` is a string
    /// column and `value` an integer column
    async fn early_filter_of_mixed_type_keys(
        partitions: Option<Vec<&str>>,
        source_column: &str,
        target_column: &str,
    ) -> Option<Expr> {
        let table = setup_table(partitions).await;
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            get_arrow_schema(&None),
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["10", "2", "5"])),
                Arc::new(arrow::array::Int32Array::from(vec![10, 2, 5])),
                Arc::new(arrow::array::StringArray::from(vec!["a", "a", "a"])),
            ],
        )
        .unwrap();
        let source_name = TableReference::parse_str("source");
        let target_name = TableReference::parse_str("target");
        let source = LogicalPlanBuilder::scan(
            source_name.clone(),
            provider_as_source(ctx.read_batch(batch).unwrap().into_view()),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        try_construct_early_filter(
            col(Column::new(Some(source_name.clone()), source_column))
                .eq(col(Column::new(Some(target_name.clone()), target_column))),
            table.snapshot().unwrap().snapshot(),
            &ctx.state(),
            &source,
            &source_name,
            &target_name,
            false,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_try_construct_early_filter_orders_range_by_join_type() {
        // The join compares a string with an integer as integers
        let pred = early_filter_of_mixed_type_keys(None, "id", "value").await;

        let target_name = TableReference::parse_str("target");
        let filter = col(Column::new(Some(target_name), "value")).between(lit(2_i32), lit(10_i32));
        assert_eq!(pred, Some(filter));
    }

    #[rstest]
    #[tokio::test]
    async fn test_try_construct_early_filter_skips_target_ordered_unlike_join(
        #[values(None, Some(vec!["id"]))] partitions: Option<Vec<&str>>,
    ) {
        // Integer bounds do not bound a string column, nor does `2` equal the partition `02`
        let pred = early_filter_of_mixed_type_keys(partitions, "value", "id").await;

        assert_eq!(pred, None);
    }

    /// return a join predicate for the source and target tables
    ///
    /// `source.id = target.id`
    fn make_join_predicate(source_name: &TableReference, target_name: &TableReference) -> Expr {
        col(Column::new(Some(source_name.clone()), "id"))
            .eq(col(Column::new(Some(target_name.clone()), "id")))
    }
}
