//! Regression tests for #4522: `DeltaScanNext` should not attach per-file column
//! statistics when a scan has no predicate (nothing to prune on), but must keep them
//! when a predicate is present so file pruning is preserved.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float32Array, Float64Array, Int32Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use datafusion::common::stats::Precision;
use datafusion::datasource::TableProvider;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionContext, col, lit};
use datafusion::scalar::ScalarValue;
use deltalake_core::DeltaTable;
use deltalake_core::delta_datafusion::{DeltaScanConfig, DeltaScanNext, create_session};
use deltalake_core::kernel::transaction::CommitBuilder;
use deltalake_core::kernel::{Action, Add, DataType, PrimitiveType, StructField};
use deltalake_core::protocol::{DeltaOperation, SaveMode};
use deltalake_test::TestResult;
use object_store::ObjectStoreExt as _;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

const NUM_COLUMNS: usize = 20;
const NUM_FILES: usize = 6;

fn wide_delta_columns() -> Vec<StructField> {
    (0..NUM_COLUMNS)
        .map(|i| {
            StructField::new(
                format!("c{i}"),
                DataType::Primitive(PrimitiveType::Integer),
                true,
            )
        })
        .collect()
}

fn wide_batch(seed: i32) -> TestResult<RecordBatch> {
    let schema = ArrowSchema::new(
        (0..NUM_COLUMNS)
            .map(|i| ArrowField::new(format!("c{i}"), ArrowDataType::Int32, true))
            .collect::<Vec<_>>(),
    );
    let columns: Vec<ArrayRef> = (0..NUM_COLUMNS)
        .map(|i| {
            let base = seed + i as i32;
            Arc::new(Int32Array::from(vec![base, base + 1])) as ArrayRef
        })
        .collect();
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

async fn wide_table_with_many_files() -> TestResult<DeltaTable> {
    let mut table = DeltaTable::new_in_memory()
        .create()
        .with_columns(wide_delta_columns())
        .await?;
    for file in 0..NUM_FILES {
        table = table
            .write(vec![wide_batch(file as i32 * 100)?])
            .with_save_mode(SaveMode::Append)
            .await?;
    }
    Ok(table)
}

/// Counts statistics entries, allocated slots, and files in the physical plan.
fn count_per_file_column_stats(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize, usize) {
    let mut total_column_stats = 0usize;
    let mut total_capacity = 0usize;
    let mut files = 0usize;
    collect(
        plan,
        &mut total_column_stats,
        &mut total_capacity,
        &mut files,
    );
    (total_column_stats, total_capacity, files)
}

fn collect(
    plan: &Arc<dyn ExecutionPlan>,
    total_column_stats: &mut usize,
    total_capacity: &mut usize,
    files: &mut usize,
) {
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>()
        && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
    {
        for group in config.file_groups.iter() {
            for partitioned_file in group.files() {
                *files += 1;
                if let Some(stats) = &partitioned_file.statistics {
                    *total_column_stats += stats.column_statistics.len();
                    *total_capacity += stats.column_statistics.capacity();
                }
            }
        }
    }
    for child in plan.children() {
        collect(child, total_column_stats, total_capacity, files);
    }
}

#[tokio::test]
async fn no_predicate_scan_attaches_no_per_file_column_statistics() -> TestResult {
    let table = wide_table_with_many_files().await?;
    let session = SessionContext::new().state();
    table.update_datafusion_session(&session)?;

    let provider = DeltaScanNext::new(
        table.snapshot()?.snapshot().clone(),
        DeltaScanConfig::default(),
    )?;
    let plan = provider.scan(&session, None, &[], None).await?;

    let (total_column_stats, _, files) = count_per_file_column_stats(&plan);
    assert_eq!(files, NUM_FILES, "expected one planned file per append");
    assert_eq!(
        total_column_stats, 0,
        "a no-predicate scan should not allocate per-file column statistics; \
         got {total_column_stats} column-stat entries across {files} files"
    );
    Ok(())
}

#[tokio::test]
async fn predicate_scan_retains_statistics_for_pruning() -> TestResult {
    let table = wide_table_with_many_files().await?;
    let session = SessionContext::new().state();
    table.update_datafusion_session(&session)?;

    let provider = DeltaScanNext::new(
        table.snapshot()?.snapshot().clone(),
        DeltaScanConfig::default(),
    )?;
    // A predicate on `c0` must keep per-file statistics so file skipping still works.
    let predicate = col("c0").gt(lit(50i32));
    let plan = provider.scan(&session, None, &[predicate], None).await?;

    let (total_column_stats, total_capacity, files) = count_per_file_column_stats(&plan);
    assert!(
        total_column_stats > 0,
        "a predicate scan must retain per-file statistics for pruning; \
         got {total_column_stats} column-stat entries across {files} files"
    );
    assert_eq!(
        total_capacity, total_column_stats,
        "per-file column statistics should keep no spare capacity; \
         got {total_capacity} slots for {total_column_stats} entries across {files} files"
    );
    Ok(())
}

/// Builds a Delta table containing Parquet files with explicit Delta log statistics.
///
/// This mirrors files written by Spark, PyArrow + `convert_to_delta`, or earlier `delta-rs`
/// versions where Parquet omitted `NaN` from float `minValues`/`maxValues`, recording
/// equal bounds (`min == max`) with `nullCount == 0` alongside `NaN` rows (#5007).
async fn table_with_float_files(files: &[(&str, RecordBatch, &str)]) -> TestResult<DeltaTable> {
    let mut table = DeltaTable::new_in_memory()
        .create()
        .with_columns(vec![
            StructField::new("id", DataType::Primitive(PrimitiveType::Integer), true),
            StructField::new("f64", DataType::Primitive(PrimitiveType::Double), true),
            StructField::new("f32", DataType::Primitive(PrimitiveType::Float), true),
        ])
        .await?;

    let mut actions = Vec::with_capacity(files.len());
    // Disable Parquet footer stats so this test isolates Delta log scan statistics in `replay.rs`
    // (DataFusion v56 has a separate row-group `fully_matched` bug when Parquet footer stats
    // omit NaN and `parquet.pushdown_filters = true`).
    let writer_props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    for (file_name, batch, stats_json) in files {
        let mut buffer = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut buffer, batch.schema(), Some(writer_props.clone()))?;
            writer.write(batch)?;
            writer.close()?;
        }
        let size = buffer.len() as i64;
        table
            .object_store()
            .put(&ObjectPath::from(*file_name), buffer.into())
            .await?;

        actions.push(Action::Add(Add {
            path: (*file_name).to_string(),
            partition_values: HashMap::new(),
            size,
            modification_time: 1_700_000_000_000,
            data_change: true,
            stats: Some((*stats_json).to_string()),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
        }));
    }

    let operation = DeltaOperation::Write {
        mode: SaveMode::Append,
        partition_by: None,
        predicate: None,
    };
    CommitBuilder::default()
        .with_actions(actions)
        .build(Some(table.snapshot()?), table.log_store(), operation)
        .await?;
    table.update_state().await?;
    Ok(table)
}

fn float_batch(ids: Vec<i32>, f64s: Vec<f64>, f32s: Vec<f32>) -> TestResult<RecordBatch> {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, true),
        ArrowField::new("f64", ArrowDataType::Float64, true),
        ArrowField::new("f32", ArrowDataType::Float32, true),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Float64Array::from(f64s)),
            Arc::new(Float32Array::from(f32s)),
        ],
    )?)
}

async fn query_id_f64(table: &DeltaTable, sql: &str) -> TestResult<Vec<(i32, f64)>> {
    let ctx: SessionContext = create_session().into();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("t", table.table_provider().await?)?;
    let batches = ctx.sql(sql).await?.collect().await?;
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), vals.value(i)));
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn equal_float_bounds_do_not_constant_fold_nan_rows() -> TestResult {
    let batch = float_batch(vec![1, 2], vec![f64::NAN, 9.0], vec![f32::NAN, 9.0])?;
    let stats = r#"{"numRecords":2,"minValues":{"id":1,"f64":9.0,"f32":9.0},"maxValues":{"id":2,"f64":9.0,"f32":9.0},"nullCount":{"id":0,"f64":0,"f32":0}}"#;

    // 1. Filtered SELECT on both Float64 and Float32 must not constant-fold NaN to 9.0.
    let read_table = table_with_float_files(&[("part-000.parquet", batch.clone(), stats)]).await?;
    assert_eq!(
        query_id_f64(
            &read_table,
            "SELECT id, f64 FROM t WHERE f64 = 9.0 ORDER BY id"
        )
        .await?,
        vec![(2, 9.0)]
    );
    assert_eq!(
        query_id_f64(
            &read_table,
            "SELECT id, f64 FROM t WHERE f32 = CAST(9.0 AS FLOAT) ORDER BY id"
        )
        .await?,
        vec![(2, 9.0)]
    );

    // 2. UPDATE with predicate must not match or overwrite the NaN row.
    let update_table =
        table_with_float_files(&[("part-000.parquet", batch.clone(), stats)]).await?;
    let (update_table, metrics) = update_table
        .update()
        .with_predicate("f64 < 10.0")
        .with_update("id", "100")
        .await?;
    assert_eq!(metrics.num_updated_rows, 1);
    let after_update = query_id_f64(&update_table, "SELECT id, f64 FROM t ORDER BY id").await?;
    assert_eq!(after_update.len(), 2);
    assert_eq!(after_update[0].0, 1);
    assert!(after_update[0].1.is_nan(), "row 1 must keep NaN");
    assert_eq!(after_update[1], (100, 9.0));

    // 3. DELETE with predicate must remove only the 9.0 row and keep the NaN row.
    let delete_table =
        table_with_float_files(&[("part-000.parquet", batch.clone(), stats)]).await?;
    let (delete_table, metrics) = delete_table.delete().with_predicate("f64 = 9.0").await?;
    assert_eq!(metrics.num_deleted_rows, Some(1));
    let after_delete = query_id_f64(&delete_table, "SELECT id, f64 FROM t ORDER BY id").await?;
    assert_eq!(after_delete.len(), 1);
    assert_eq!(after_delete[0].0, 1);
    assert!(after_delete[0].1.is_nan(), "row 1 must keep NaN");

    // 4. MERGE matching on f64 = 9.0 must match only row 2 and keep the NaN row.
    let merge_table = table_with_float_files(&[("part-000.parquet", batch, stats)]).await?;
    let source_ctx = SessionContext::new();
    let source_batch = float_batch(vec![99], vec![9.0], vec![9.0])?;
    let source_df = source_ctx.read_batch(source_batch)?;
    let (merge_table, metrics) = merge_table
        .merge(source_df, "target.f64 = source.f64")
        .with_source_alias("source")
        .with_target_alias("target")
        .when_matched_delete(|d| d)?
        .await?;
    assert_eq!(metrics.num_target_rows_deleted, 1);
    let after_merge = query_id_f64(&merge_table, "SELECT id, f64 FROM t ORDER BY id").await?;
    assert_eq!(after_merge.len(), 1);
    assert_eq!(after_merge[0].0, 1);
    assert!(after_merge[0].1.is_nan(), "row 1 must keep NaN");

    Ok(())
}

#[tokio::test]
async fn equal_float_bounds_preserve_exact_minmax_for_pruning() -> TestResult {
    let batch0 = float_batch(vec![1, 2], vec![f64::NAN, 9.0], vec![f32::NAN, 9.0])?;
    let stats0 = r#"{"numRecords":2,"minValues":{"id":1,"f64":9.0,"f32":9.0},"maxValues":{"id":2,"f64":9.0,"f32":9.0},"nullCount":{"id":0,"f64":0,"f32":0}}"#;
    let batch1 = float_batch(vec![3, 4], vec![20.0, 20.0], vec![20.0, 20.0])?;
    let stats1 = r#"{"numRecords":2,"minValues":{"id":3,"f64":20.0,"f32":20.0},"maxValues":{"id":4,"f64":20.0,"f32":20.0},"nullCount":{"id":0,"f64":0,"f32":0}}"#;

    let table = table_with_float_files(&[
        ("part-000.parquet", batch0, stats0),
        ("part-001.parquet", batch1, stats1),
    ])
    .await?;

    let session = SessionContext::new().state();
    table.update_datafusion_session(&session)?;
    let provider = DeltaScanNext::new(
        table.snapshot()?.snapshot().clone(),
        DeltaScanConfig::default(),
    )?;
    let plan = provider
        .scan(&session, None, &[col("f64").eq(lit(9.0f64))], None)
        .await?;

    let mut seen_files = 0usize;
    let mut stack = vec![plan];
    while let Some(node) = stack.pop() {
        if let Some(exec) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
        {
            for group in &config.file_groups {
                for file in group.files() {
                    seen_files += 1;
                    let stats = file.statistics.as_ref().expect("file statistics");
                    let f64_stats = &stats.column_statistics[1];
                    assert_eq!(
                        f64_stats.min_value,
                        Precision::Exact(ScalarValue::Float64(Some(9.0)))
                    );
                    assert_eq!(
                        f64_stats.max_value,
                        Precision::Exact(ScalarValue::Float64(Some(9.0)))
                    );
                    assert_eq!(f64_stats.null_count, Precision::Inexact(0));
                }
            }
        }
        stack.extend(node.children().into_iter().cloned());
    }
    // Kernel data skipping prunes `part-001.parquet` (min=max=20.0), while the assertions above
    // verify `replay.rs` keeps `Exact` min/max statistics for downstream DataFusion pruning.
    assert_eq!(seen_files, 1);
    Ok(())
}
