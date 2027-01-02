use std::num::NonZeroU64;
use std::time::Duration;
use std::{
    collections::BTreeSet,
    error::Error,
    sync::{Arc, Mutex},
};

use arrow_array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, UInt32Array,
};
use arrow_schema::{DataType as ArrowDataType, Field, Fields, Schema as ArrowSchema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use bytes::Bytes;
use datafusion::prelude::SessionContext;
use deltalake_core::datafile::DeltaWriterProperties;
use deltalake_core::delta_datafusion::DeltaSessionContext;
use deltalake_core::ensure_table_uri;
use deltalake_core::errors::DeltaTableError;
use deltalake_core::kernel::transaction::{
    CommitBuilder, CommitConflictError, CommitProperties, TransactionError,
};
use deltalake_core::kernel::{Action, Add, DataType, PrimitiveType, StructField, StructType};
use deltalake_core::logstore::parquet_reader::ParquetObjectReader;
use deltalake_core::logstore::{
    LogStore, LogStoreConfig, LogStoreRef, ObjectStoreRef, get_actions,
};
use deltalake_core::operations::optimize::{
    MetricDetails, Metrics, OptimizeType, PlannerStrategy, create_merge_plan,
};
use deltalake_core::protocol::DeltaOperation;
use deltalake_core::test_utils::TestTables;
use deltalake_core::writer::{DeltaWriter, RecordBatchWriter};
use deltalake_core::{
    DeltaTable, FilterOp, FilterValue, NULL_PARTITION_VALUE_DATA_PATH, Path, open_table,
};
use futures::TryStreamExt;
use object_store::ObjectStoreExt as _;
use parquet::arrow::{ArrowWriter, ParquetRecordBatchStreamBuilder};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use rand::prelude::*;
use serde_json::json;
use tempfile::TempDir;

struct Context {
    pub tmp_dir: TempDir,
    pub table: DeltaTable,
}

async fn setup_test(partitioned: bool) -> Result<Context, Box<dyn Error>> {
    let columns = vec![
        StructField::new(
            "x".to_owned(),
            DataType::Primitive(PrimitiveType::Integer),
            false,
        ),
        StructField::new(
            "y".to_owned(),
            DataType::Primitive(PrimitiveType::Integer),
            false,
        ),
        StructField::new(
            "date".to_owned(),
            DataType::Primitive(PrimitiveType::String),
            false,
        ),
    ];

    let partition_columns = if partitioned {
        vec!["date".to_owned()]
    } else {
        vec![]
    };

    let tmp_dir = tempfile::tempdir().unwrap();
    let table_uri = tmp_dir.path().to_str().to_owned().unwrap();
    let dt = DeltaTable::try_from_url(
        url::Url::from_directory_path(std::path::Path::new(table_uri)).unwrap(),
    )
    .await?
    .create()
    .with_columns(columns)
    .with_partition_columns(partition_columns)
    .await?;

    Ok(Context { tmp_dir, table: dt })
}

fn generate_random_batch<T: Into<String>>(
    rows: usize,
    partition: T,
) -> Result<RecordBatch, Box<dyn Error>> {
    let mut x_vec: Vec<i32> = Vec::with_capacity(rows);
    let mut y_vec: Vec<i32> = Vec::with_capacity(rows);
    let mut date_vec = Vec::with_capacity(rows);
    let mut rng = rand::rng();
    let s = partition.into();

    for _ in 0..rows {
        x_vec.push(rng.random());
        y_vec.push(rng.random());
        date_vec.push(s.clone());
    }

    let x_array = Int32Array::from(x_vec);
    let y_array = Int32Array::from(y_vec);
    let date_array = StringArray::from(date_vec);

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("x", ArrowDataType::Int32, false),
            Field::new("y", ArrowDataType::Int32, false),
            Field::new("date", ArrowDataType::Utf8, false),
        ])),
        vec![Arc::new(x_array), Arc::new(y_array), Arc::new(date_array)],
    )?)
}

fn tuples_to_batch<T: Into<String>>(
    tuples: Vec<(i32, i32)>,
    partition: T,
) -> Result<RecordBatch, Box<dyn Error>> {
    let mut x_vec: Vec<i32> = Vec::new();
    let mut y_vec: Vec<i32> = Vec::new();
    let mut date_vec = Vec::new();
    let s = partition.into();

    for t in tuples {
        x_vec.push(t.0);
        y_vec.push(t.1);
        date_vec.push(s.clone());
    }

    let x_array = Int32Array::from(x_vec);
    let y_array = Int32Array::from(y_vec);
    let date_array = StringArray::from(date_vec);

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("x", ArrowDataType::Int32, false),
            Field::new("y", ArrowDataType::Int32, false),
            Field::new("date", ArrowDataType::Utf8, false),
        ])),
        vec![Arc::new(x_array), Arc::new(y_array), Arc::new(date_array)],
    )?)
}

fn records_for_size(size: usize) -> usize {
    //12 bytes to account of overhead
    size / 12
}

fn generate_constant_batch<T: Into<String>>(
    rows: usize,
    value: i32,
    partition: T,
) -> Result<RecordBatch, Box<dyn Error>> {
    let mut x_vec: Vec<i32> = Vec::with_capacity(rows);
    let mut y_vec: Vec<i32> = Vec::with_capacity(rows);
    let mut date_vec = Vec::with_capacity(rows);
    let s = partition.into();

    for _ in 0..rows {
        x_vec.push(value);
        y_vec.push(value.saturating_mul(2));
        date_vec.push(s.clone());
    }

    let x_array = Int32Array::from(x_vec);
    let y_array = Int32Array::from(y_vec);
    let date_array = StringArray::from(date_vec);

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("x", ArrowDataType::Int32, false),
            Field::new("y", ArrowDataType::Int32, false),
            Field::new("date", ArrowDataType::Utf8, false),
        ])),
        vec![Arc::new(x_array), Arc::new(y_array), Arc::new(date_array)],
    )?)
}

fn ordered_range_batch(
    start: i32,
    len: usize,
    partition: &str,
) -> Result<RecordBatch, Box<dyn Error>> {
    let x_values = (start..start + len as i32).collect::<Vec<_>>();
    let y_values = x_values.iter().map(|value| value * 10).collect::<Vec<_>>();
    let partitions = vec![partition.to_string(); len];

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("x", ArrowDataType::Int32, false),
            Field::new("y", ArrowDataType::Int32, false),
            Field::new("date", ArrowDataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int32Array::from(x_values)),
            Arc::new(Int32Array::from(y_values)),
            Arc::new(StringArray::from(partitions)),
        ],
    )?)
}

fn multi_partition_batch(
    part_a: Option<i64>,
    part_b: &str,
    start: i64,
    rows: usize,
) -> Result<RecordBatch, Box<dyn Error>> {
    let values = (start..start + rows as i64).collect::<Vec<_>>();
    let part_a_values = vec![part_a; rows];
    let part_b_values = vec![part_b.to_string(); rows];

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("part_a", ArrowDataType::Int64, true),
            Field::new("part_b", ArrowDataType::Utf8, true),
            Field::new("val", ArrowDataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(part_a_values)),
            Arc::new(StringArray::from(part_b_values)),
            Arc::new(Int64Array::from(values)),
        ],
    )?)
}

fn single_int_batch(values: Vec<i32>) -> Result<RecordBatch, Box<dyn Error>> {
    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![Field::new(
            "value",
            ArrowDataType::Int32,
            true,
        )])),
        vec![Arc::new(Int32Array::from(values))],
    )?)
}

async fn sorted_int_values(table: &DeltaTable) -> Result<Vec<i32>, Box<dyn Error>> {
    let ctx: SessionContext = DeltaSessionContext::default().into();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("delta_table", table.table_provider().await?)?;

    let batches = ctx
        .sql("SELECT value FROM delta_table ORDER BY value")
        .await?
        .collect()
        .await?;

    let mut values = Vec::new();
    for batch in batches {
        let array = batch
            .column_by_name("value")
            .ok_or_else(|| std::io::Error::other("missing value column"))?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| std::io::Error::other("value column is not Int32"))?;
        values.extend(
            array
                .iter()
                .map(|value| value.expect("unexpected null value")),
        );
    }

    Ok(values)
}

async fn latest_commit_actions(table: &DeltaTable) -> Result<Vec<Action>, Box<dyn Error>> {
    let version = table
        .version()
        .ok_or_else(|| std::io::Error::other("table has no committed version"))?;
    let commit_bytes = table
        .log_store()
        .read_commit_entry(version)
        .await?
        .ok_or_else(|| {
            std::io::Error::other(format!("missing commit entry for version {version}"))
        })?;
    Ok(get_actions(version, &commit_bytes)?)
}

async fn setup_multi_partition_optimize_table() -> Result<Context, Box<dyn Error>> {
    let columns = vec![
        StructField::new(
            "part_a".to_owned(),
            DataType::Primitive(PrimitiveType::Long),
            true,
        ),
        StructField::new(
            "part_b".to_owned(),
            DataType::Primitive(PrimitiveType::String),
            true,
        ),
        StructField::new(
            "val".to_owned(),
            DataType::Primitive(PrimitiveType::Long),
            false,
        ),
    ];
    let partition_columns = vec!["part_a".to_owned(), "part_b".to_owned()];

    let tmp_dir = tempfile::tempdir()?;
    let table_uri = tmp_dir.path().to_str().to_owned().unwrap();
    let mut table = DeltaTable::try_from_url(
        url::Url::from_directory_path(std::path::Path::new(table_uri)).unwrap(),
    )
    .await?
    .create()
    .with_columns(columns)
    .with_partition_columns(partition_columns)
    .await?;

    let mut writer = RecordBatchWriter::for_table(&table)?;
    for (part_a, writes, start_base) in [
        (Some(1), 4, 1_000),
        (Some(2), 3, 2_000),
        (Some(3), 3, 3_000),
        (None, 3, 4_000),
    ] {
        for write_idx in 0..writes {
            write(
                &mut writer,
                &mut table,
                multi_partition_batch(part_a, "x", start_base + write_idx * 10, 3)?,
            )
            .await?;
        }
    }

    Ok(Context { tmp_dir, table })
}

async fn assert_latest_optimize_adds_preserve_full_partitions(
    table: &DeltaTable,
) -> Result<(), Box<dyn Error>> {
    let actions = latest_commit_actions(table).await?;
    let adds = actions
        .iter()
        .filter_map(|action| match action {
            Action::Add(add) => Some(add),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(adds.len(), 4, "{adds:?}");

    let mut actual_partitions = BTreeSet::new();
    for add in adds {
        assert!(
            !add.path.starts_with("part_b=x/"),
            "path was flattened to a partial partition: {}",
            add.path
        );
        assert_eq!(add.partition_values.len(), 2, "{:?}", add.partition_values);
        let part_a = add
            .partition_values
            .get("part_a")
            .ok_or_else(|| std::io::Error::other(format!("missing part_a in {add:?}")))?;
        let part_b = add
            .partition_values
            .get("part_b")
            .and_then(|value| value.as_deref())
            .ok_or_else(|| std::io::Error::other(format!("missing part_b in {add:?}")))?;

        assert_eq!(part_b, "x");
        let part_a_path_value = part_a.as_deref().unwrap_or(NULL_PARTITION_VALUE_DATA_PATH);
        let expected_prefix = format!("part_a={part_a_path_value}/part_b=x/");
        assert!(
            add.path.starts_with(&expected_prefix),
            "path {} did not start with {expected_prefix}",
            add.path
        );
        actual_partitions.insert((part_a.clone(), part_b.to_owned()));
    }

    let expected_partitions = [
        (Some("1".to_string()), "x".to_string()),
        (Some("2".to_string()), "x".to_string()),
        (Some("3".to_string()), "x".to_string()),
        (None, "x".to_string()),
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(actual_partitions, expected_partitions);

    Ok(())
}

struct DvSmallAppendedTable {
    _tmp_dir: TempDir,
    table: DeltaTable,
    expected_values: Vec<i32>,
}

async fn setup_dv_small_with_appended_values() -> Result<DvSmallAppendedTable, Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    let table_dir = tmp_dir.path().join("table-with-dv-small");
    fs_extra::dir::copy(
        TestTables::WithDvSmall.as_path(),
        tmp_dir.path(),
        &Default::default(),
    )?;
    let table_url = url::Url::from_directory_path(table_dir.canonicalize()?).unwrap();

    let mut table = open_table(table_url).await?;
    assert_eq!(
        sorted_int_values(&table).await?,
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    );

    let mut writer = RecordBatchWriter::for_table(&table)?;
    write(&mut writer, &mut table, single_int_batch(vec![10, 11])?).await?;

    let expected_values = vec![1, 2, 3, 4, 5, 6, 7, 8, 10, 11];
    assert_eq!(sorted_int_values(&table).await?, expected_values);

    Ok(DvSmallAppendedTable {
        _tmp_dir: tmp_dir,
        table,
        expected_values,
    })
}

async fn assert_optimize_preserves_live_rows_with_deletion_vectors(
    optimize_type: OptimizeType,
) -> Result<(), Box<dyn Error>> {
    let DvSmallAppendedTable {
        _tmp_dir,
        table,
        expected_values,
    } = setup_dv_small_with_appended_values().await?;

    let (optimized, metrics) = match optimize_type {
        OptimizeType::Compact => {
            table
                .optimize()
                .with_target_size(NonZeroU64::new(1_000_000).unwrap())
                .await?
        }
        OptimizeType::ZOrder(columns) => {
            table
                .optimize()
                .with_type(OptimizeType::ZOrder(columns))
                .await?
        }
        other => unreachable!("unexpected optimize type: {other:?}"),
    };

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(sorted_int_values(&optimized).await?, expected_values);

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TrackedLogStoreCall {
    Object,
    Root,
}

#[derive(Debug)]
struct OperationTrackingLogStore {
    inner: LogStoreRef,
    calls: Arc<Mutex<Vec<TrackedLogStoreCall>>>,
}

#[async_trait::async_trait]
impl LogStore for OperationTrackingLogStore {
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn refresh(&self) -> deltalake_core::errors::DeltaResult<()> {
        self.inner.refresh().await
    }

    async fn read_commit_entry(
        &self,
        version: deltalake_core::kernel::Version,
    ) -> deltalake_core::errors::DeltaResult<Option<Bytes>> {
        self.inner.read_commit_entry(version).await
    }

    async fn get_latest_version(
        &self,
        start_version: deltalake_core::kernel::Version,
    ) -> deltalake_core::errors::DeltaResult<deltalake_core::kernel::Version> {
        self.inner.get_latest_version(start_version).await
    }

    fn object_store(&self) -> Arc<dyn object_store::ObjectStore> {
        self.calls.lock().unwrap().push(TrackedLogStoreCall::Object);
        self.inner.object_store()
    }

    fn root_object_store(&self) -> Arc<dyn object_store::ObjectStore> {
        self.calls.lock().unwrap().push(TrackedLogStoreCall::Root);
        self.inner.root_object_store()
    }

    fn committer(&self) -> Arc<dyn deltalake_core::logstore::Committer> {
        self.inner.committer()
    }

    async fn begin_operation(
        &self,
    ) -> deltalake_core::errors::DeltaResult<Option<deltalake_core::logstore::OperationContext>>
    {
        self.inner.begin_operation().await
    }

    fn config(&self) -> &LogStoreConfig {
        self.inner.config()
    }
}

async fn active_file_ranges(table: &DeltaTable) -> Result<Vec<(i32, i32, i64)>, Box<dyn Error>> {
    let files = table
        .get_active_add_actions_by_partitions(&[])
        .try_collect::<Vec<_>>()
        .await?;
    let object_store = table.object_store();
    let mut ranges = Vec::with_capacity(files.len());

    for file in files {
        let path = match Path::parse(file.path().as_ref()) {
            Ok(path) => path,
            Err(_) => Path::from(file.path().as_ref()),
        };
        let size = object_store.head(&path).await?.size as i64;
        let batch = read_parquet_file(&path, object_store.clone()).await?;
        let x_values = batch
            .column_by_name("x")
            .ok_or_else(|| std::io::Error::other("missing x column"))?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| std::io::Error::other("x column is not Int32"))?;
        let min = x_values
            .iter()
            .flatten()
            .min()
            .ok_or_else(|| std::io::Error::other("empty parquet file"))?;
        let max = x_values
            .iter()
            .flatten()
            .max()
            .ok_or_else(|| std::io::Error::other("empty parquet file"))?;
        ranges.push((min, max, size));
    }

    ranges.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));

    Ok(ranges)
}

fn overlapping_bytes(ranges: &[(i32, i32, i64)], lower_bound: i32) -> i64 {
    ranges
        .iter()
        .filter(|(_, max, _)| *max >= lower_bound)
        .map(|(_, _, size)| *size)
        .sum()
}

fn overlap_is_suffix_like(ranges: &[(i32, i32, i64)], lower_bound: i32) -> bool {
    ranges
        .iter()
        .map(|(_, max, _)| *max >= lower_bound)
        .skip_while(|overlaps| !*overlaps)
        .all(|overlaps| overlaps)
}
#[tokio::test]
async fn test_optimize_non_partitioned_table() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 3), (2, 3)], "2022-05-23")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(3, 1), (3, 3), (3, 3)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(4, 1), (4, 3), (4, 3)], "2022-05-23")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(4_000_000), "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();
    assert_eq!(dt.eager_snapshot().await.unwrap().log_data().num_files(), 5);

    let optimize = dt
        .optimize()
        .with_target_size(NonZeroU64::new(2_000_000).unwrap());
    let (dt, metrics) = optimize.await?;

    assert_eq!(version + 1, dt.version().unwrap());
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 4);
    assert_eq!(metrics.total_considered_files, 5);
    assert_eq!(metrics.partitions_optimized, 1);
    assert_eq!(dt.eager_snapshot().await.unwrap().log_data().num_files(), 2);

    let commit_info: Vec<_> = dt.history(Some(1)).try_collect().await?;
    let last_commit = &commit_info[0];
    let parameters = last_commit.operation_parameters.clone().unwrap();
    assert_eq!(parameters["targetSize"], json!("2000000"));
    assert_eq!(parameters["predicate"], "[]");

    Ok(())
}

#[tokio::test]
async fn test_optimize_preserves_int96_timestamps_outside_nanosecond_range()
-> Result<(), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    fs_extra::dir::copy(
        "../test/tests/data/table_with_edge_timestamps",
        tmp_dir.path(),
        &Default::default(),
    )?;
    let table_dir = tmp_dir.path().join("table_with_edge_timestamps");
    let table_url = url::Url::from_directory_path(table_dir.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;

    let (table, metrics) = table.optimize().await?;
    assert_eq!(metrics.num_files_added, 1);

    let ctx: SessionContext = DeltaSessionContext::default().into();
    table.update_datafusion_session(&ctx.state())?;
    ctx.register_table("demo", table.table_provider().await?)?;
    let batches = ctx
        .sql("SELECT \"BIG_DATE\", \"SOME_VALUE\" FROM demo")
        .await?
        .collect()
        .await?;

    datafusion::assert_batches_sorted_eq!(
        [
            "+----------------------+------------+",
            "| BIG_DATE             | SOME_VALUE |",
            "+----------------------+------------+",
            "| 9999-12-30T00:00:00Z | 2          |",
            "| 9999-12-31T00:00:00Z | 1          |",
            "+----------------------+------------+",
        ],
        &batches
    );

    Ok(())
}

#[tokio::test]
async fn test_write_default_writer_properties_include_delta_rs_created_by()
-> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let dt = context.table;

    let dt = dt
        .write(vec![tuples_to_batch(
            vec![(1, 2), (1, 3), (1, 4)],
            "2022-05-22",
        )?])
        .await?;

    let files = dt.get_files_by_partitions(&[]).await?;
    assert_eq!(files.len(), 1);

    let metadata = read_parquet_metadata(&files[0], dt.object_store()).await?;
    let expected_created_by = format!("delta-rs version {}", deltalake_core::crate_version());
    assert_eq!(
        metadata.file_metadata().created_by(),
        Some(expected_created_by.as_str())
    );
    assert_eq!(
        metadata.row_group(0).column(0).compression(),
        Compression::SNAPPY
    );

    Ok(())
}

#[tokio::test]
async fn test_optimize_default_writer_properties_include_delta_rs_created_by()
-> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 3), (2, 4)], "2022-05-23")?,
    )
    .await?;

    let (dt, metrics) = dt
        .optimize()
        .with_target_size(NonZeroU64::new(1_000_000).unwrap())
        .await?;
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    let files = dt.get_files_by_partitions(&[]).await?;
    assert_eq!(files.len(), 1);

    let metadata = read_parquet_metadata(&files[0], dt.object_store()).await?;
    let expected_created_by = format!("delta-rs version {}", deltalake_core::crate_version());
    assert_eq!(
        metadata.file_metadata().created_by(),
        Some(expected_created_by.as_str())
    );
    assert!(
        matches!(
            metadata.row_group(0).column(0).compression(),
            Compression::ZSTD(_)
        ),
        "expected optimize to use ZSTD compression by default"
    );

    Ok(())
}

async fn write(
    writer: &mut RecordBatchWriter,
    table: &mut DeltaTable,
    batch: RecordBatch,
) -> Result<(), DeltaTableError> {
    writer.write(batch).await?;
    writer.flush_and_commit(table).await?;
    table.update_state().await?;
    Ok(())
}

#[tokio::test]
async fn test_compact_subset_partition_filter_preserves_full_partition_values()
-> Result<(), Box<dyn Error>> {
    let context = setup_multi_partition_optimize_table().await?;
    let filter = vec![("part_b", FilterOp::Eq, FilterValue::Scalar("x"))];

    let (updated, metrics) = context
        .table
        .optimize()
        .with_filters(&filter)
        .with_target_size(NonZeroU64::new(1_000_000).unwrap())
        .await?;

    assert_eq!(metrics.num_files_added, 4);
    assert_eq!(metrics.num_files_removed, 13);
    assert_eq!(metrics.partitions_optimized, 4);
    assert_latest_optimize_adds_preserve_full_partitions(&updated).await?;

    Ok(())
}

#[tokio::test]
async fn test_zorder_subset_partition_filter_preserves_full_partition_values()
-> Result<(), Box<dyn Error>> {
    let context = setup_multi_partition_optimize_table().await?;
    let filter = vec![("part_b", FilterOp::Eq, FilterValue::Scalar("x"))];

    let (updated, metrics) = context
        .table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["val".to_string()]))
        .with_filters(&filter)
        .await?;

    assert_eq!(metrics.num_files_added, 4);
    assert_eq!(metrics.num_files_removed, 13);
    assert_eq!(metrics.partitions_optimized, 4);
    assert_latest_optimize_adds_preserve_full_partitions(&updated).await?;

    Ok(())
}

#[tokio::test]
async fn test_optimize_with_partitions() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 3), (2, 3)], "2022-05-23")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(3, 1), (3, 3), (3, 3)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(4, 1), (4, 3), (4, 3)], "2022-05-23")?,
    )
    .await?;

    let version = dt.version().unwrap();
    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];

    let optimize = dt.optimize().with_filters(&filter);
    let (dt, metrics) = optimize.await?;

    assert_eq!(version + 1, dt.version().unwrap());
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(dt.eager_snapshot().await.unwrap().log_data().num_files(), 3);

    let partition_adds = dt
        .get_active_add_actions_by_partitions(&filter)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(partition_adds.len(), 1);
    let partition_values = partition_adds[0].partition_values().unwrap();
    let data_idx = partition_values
        .fields()
        .position(|field| field.name() == "date");
    assert_eq!(
        data_idx.map(|idx| &partition_values.values()[idx]),
        Some(&delta_kernel::expressions::Scalar::String(
            "2022-05-22".to_string()
        ))
    );

    Ok(())
}

#[tokio::test]
async fn test_optimize_execute_reads_and_writes_through_given_log_store()
-> Result<(), Box<dyn Error>> {
    let table = DeltaTable::new_in_memory()
        .write(vec![tuples_to_batch(
            vec![(1, 2), (1, 3), (1, 4)],
            "2022-05-22",
        )?])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;
    let table = table
        .write(vec![tuples_to_batch(
            vec![(2, 2), (2, 3), (2, 4)],
            "2022-05-23",
        )?])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let calls = Arc::new(Mutex::new(Vec::new()));
    let tracked_log_store: LogStoreRef = Arc::new(OperationTrackingLogStore {
        inner: table.log_store(),
        calls: calls.clone(),
    });
    let mut tracked_table = DeltaTable::new(tracked_log_store);
    tracked_table.load().await?;
    let df_context: SessionContext = DeltaSessionContext::default().into();
    let plan = create_merge_plan(
        &tracked_table.log_store(),
        OptimizeType::Compact,
        tracked_table.state()?.snapshot(),
        &[],
        Some(NonZeroU64::new(1_000_000).unwrap()),
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    calls.lock().unwrap().clear();
    let metrics = plan
        .execute(
            tracked_table.log_store(),
            tracked_table.state()?.snapshot(),
            1,
            None,
            CommitProperties::default(),
        )
        .await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    let calls = calls.lock().unwrap().clone();
    assert!(
        calls.contains(&TrackedLogStoreCall::Root),
        "expected optimize selected-file scans to register the root object store of the given log store, got {calls:?}",
    );
    assert!(
        calls.contains(&TrackedLogStoreCall::Object),
        "expected optimize execution to write through the object store of the given log store, got {calls:?}",
    );

    Ok(())
}

#[tokio::test]
async fn test_optimize_compaction_preserves_live_rows_with_deletion_vectors()
-> Result<(), Box<dyn Error>> {
    assert_optimize_preserves_live_rows_with_deletion_vectors(OptimizeType::Compact).await
}

#[tokio::test]
async fn test_optimize_compaction_tombstones_preserve_deletion_vector_metadata()
-> Result<(), Box<dyn Error>> {
    let DvSmallAppendedTable {
        _tmp_dir,
        table: dt,
        expected_values: _expected_values,
    } = setup_dv_small_with_appended_values().await?;

    let source_files = dt
        .get_active_add_actions_by_partitions(&[])
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(source_files.len(), 2);
    let dv_source = source_files
        .iter()
        .find(|file| file.deletion_vector_descriptor().is_some())
        .ok_or_else(|| std::io::Error::other("expected a DV-backed source add"))?;

    let (optimized, metrics) = dt
        .optimize()
        .with_target_size(NonZeroU64::new(1_000_000).unwrap())
        .await?;
    assert_eq!(metrics.num_files_removed, 2);

    let actions = latest_commit_actions(&optimized).await?;
    let removes = actions
        .iter()
        .filter_map(|action| match action {
            Action::Remove(remove) => Some(remove),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(removes.len(), 2);
    assert!(
        removes
            .iter()
            .all(|remove| remove.extended_file_metadata == Some(true)),
        "{removes:?}"
    );
    assert!(
        removes
            .iter()
            .all(|remove| remove.partition_values.is_some() && remove.size.is_some()),
        "{removes:?}"
    );

    let dv_remove = removes
        .iter()
        .find(|remove| remove.path == dv_source.path())
        .ok_or_else(|| std::io::Error::other("expected tombstone for the DV-backed source add"))?;
    assert_eq!(
        dv_remove.deletion_vector,
        dv_source.deletion_vector_descriptor()
    );
    assert_eq!(
        dv_remove.partition_values.as_ref(),
        Some(&std::collections::HashMap::new())
    );
    assert_eq!(dv_remove.size, Some(dv_source.size()));

    Ok(())
}

#[tokio::test]
async fn test_optimize_zorder_preserves_live_rows_with_deletion_vectors()
-> Result<(), Box<dyn Error>> {
    assert_optimize_preserves_live_rows_with_deletion_vectors(OptimizeType::ZOrder(vec![
        "value".to_string(),
    ]))
    .await
}

#[tokio::test]
/// Validate that optimize fails when a remove action occurs
async fn test_conflict_for_remove_actions() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 2), (2, 3), (2, 4)], "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let df_context: SessionContext = DeltaSessionContext::default().into();

    //create the merge plan, remove a file, and execute the plan.
    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];
    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::Compact,
        dt.state()?.snapshot(),
        &filter,
        None,
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    let uri = context.tmp_dir.path().to_str().to_owned().unwrap();
    let table_url = ensure_table_uri(uri).unwrap();
    let other_dt = deltalake_core::open_table(table_url).await?;
    let add = &other_dt
        .eager_snapshot()
        .await?
        .log_data()
        .into_iter()
        .next()
        .unwrap();
    let remove = add.remove_action(true);

    let operation = DeltaOperation::Delete { predicate: None };
    CommitBuilder::default()
        .with_actions(vec![Action::Remove(remove)])
        .build(Some(other_dt.state()?), other_dt.log_store(), operation)
        .await?;

    let maybe_metrics = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            None,
            CommitProperties::default(),
        )
        .await;

    assert!(maybe_metrics.is_err());
    dt.update_state().await?;
    assert_eq!(dt.version().unwrap(), version + 1);
    Ok(())
}

#[tokio::test]
/// Validate that optimize succeeds when only add actions occur for a optimized partition
async fn test_no_conflict_for_append_actions() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 2), (2, 3), (2, 4)], "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let df_context: SessionContext = DeltaSessionContext::default().into();

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];
    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::Compact,
        dt.state()?.snapshot(),
        &filter,
        None,
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    let uri = context.tmp_dir.path().to_str().to_owned().unwrap();
    let table_url = ensure_table_uri(uri).unwrap();
    let mut other_dt = deltalake_core::open_table(table_url).await?;
    let mut writer = RecordBatchWriter::for_table(&other_dt)?;
    write(
        &mut writer,
        &mut other_dt,
        tuples_to_batch(vec![(3, 2), (3, 3), (3, 4)], "2022-05-22")?,
    )
    .await?;

    let metrics = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            None,
            CommitProperties::default(),
        )
        .await?;
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    dt.update_state().await.unwrap();
    assert_eq!(dt.version().unwrap(), version + 2);
    Ok(())
}

#[tokio::test]
/// Validate that optimize of one partition succeeds when files in another partition are removed
async fn test_no_conflict_for_remove_actions_in_other_partition() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 2), (2, 3), (2, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(3, 2), (3, 3), (3, 4)], "2022-05-23")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let df_context: SessionContext = DeltaSessionContext::default().into();

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];
    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::Compact,
        dt.state()?.snapshot(),
        &filter,
        None,
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    let uri = context.tmp_dir.path().to_str().to_owned().unwrap();
    let table_url = ensure_table_uri(uri).unwrap();
    let other_dt = deltalake_core::open_table(table_url).await?;
    other_dt
        .delete()
        .with_predicate("date = '2022-05-23'")
        .await?;

    let metrics = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            None,
            CommitProperties::default(),
        )
        .await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    // the delete and the optimize both committed
    dt.update_state().await.unwrap();
    assert_eq!(dt.version().unwrap(), version + 2);

    Ok(())
}

#[tokio::test]
/// Validate that optimize with multiple commits fails when files of a later commit are removed
async fn test_conflict_for_remove_actions_with_commit_interval() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    for x in 1..=4 {
        write(
            &mut writer,
            &mut dt,
            tuples_to_batch(vec![(x, 2), (x, 3), (x, 4)], "2022-05-22")?,
        )
        .await?;
    }

    let version = dt.version().unwrap();

    // two bins in one partition, which commit in snapshot file order (newest first):
    // [x=4, x=3] then [x=2, x=1]
    let sizes: Vec<u64> = dt
        .eager_snapshot()
        .await?
        .log_data()
        .into_iter()
        .map(|add| u64::try_from(add.size()).unwrap())
        .collect();
    let target_size = NonZeroU64::new(sizes[0] + sizes[1] + 1).unwrap();

    let df_context: SessionContext = DeltaSessionContext::default().into();

    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::Compact,
        dt.state()?.snapshot(),
        &[],
        Some(target_size),
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    let uri = context.tmp_dir.path().to_str().to_owned().unwrap();
    let table_url = ensure_table_uri(uri).unwrap();
    let other_dt = deltalake_core::open_table(table_url).await?;
    other_dt.delete().with_predicate("x = 1").await?;

    // the first commit only removes x=4 and x=3, but must still see the delete of x=1
    let result = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            Some(Duration::from_secs(0)),
            CommitProperties::default(),
        )
        .await;

    assert!(
        matches!(
            result,
            Err(DeltaTableError::Transaction {
                source: TransactionError::CommitConflict(CommitConflictError::ConcurrentDeleteRead)
            })
        ),
        "{result:?}"
    );
    dt.update_state().await?;
    assert_eq!(dt.version().unwrap(), version + 1);
    Ok(())
}

#[tokio::test]
/// Validate that z-order fails when a file it rewrites is removed concurrently
async fn test_zorder_conflict_for_remove_actions() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    for x in 1..=2 {
        write(
            &mut writer,
            &mut dt,
            tuples_to_batch(vec![(x, 2), (x, 3), (x, 4)], "2022-05-22")?,
        )
        .await?;
    }

    let df_context: SessionContext = DeltaSessionContext::default().into();

    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::ZOrder(vec!["x".to_string()]),
        dt.state()?.snapshot(),
        &[],
        None,
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        df_context.state(),
    )
    .await?;

    let uri = context.tmp_dir.path().to_str().to_owned().unwrap();
    let table_url = ensure_table_uri(uri).unwrap();
    let other_dt = deltalake_core::open_table(table_url).await?;
    other_dt.delete().with_predicate("x = 2").await?;

    let result = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            None,
            CommitProperties::default(),
        )
        .await;

    assert!(
        matches!(
            result,
            Err(DeltaTableError::Transaction {
                source: TransactionError::CommitConflict(CommitConflictError::ConcurrentDeleteRead)
            })
        ),
        "{result:?}"
    );
    Ok(())
}

#[tokio::test]
/// Validate that optimize creates multiple commits when min_commin_interval is set
async fn test_commit_interval() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    // expect it to perform 2 merges, one in each partition
    for partition in ["2022-05-22", "2022-05-23"] {
        for _i in 0..2 {
            write(
                &mut writer,
                &mut dt,
                tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], partition)?,
            )
            .await?;
        }
    }

    let version = dt.version().unwrap();

    let context: SessionContext = DeltaSessionContext::default().into();

    let plan = create_merge_plan(
        &dt.log_store(),
        OptimizeType::Compact,
        dt.state()?.snapshot(),
        &[],
        None,
        DeltaWriterProperties::default()
            .with_parquet_properties(WriterProperties::builder().build()),
        context.state(),
    )
    .await?;

    let metrics = plan
        .execute(
            dt.log_store(),
            dt.state()?.snapshot(),
            1,
            Some(Duration::from_secs(0)), // this will cause as many commits as num_files_added
            CommitProperties::default(),
        )
        .await?;
    assert_eq!(metrics.num_files_added, 2);
    assert_eq!(metrics.num_files_removed, 4);

    dt.update_state().await.unwrap();
    assert_eq!(dt.version().unwrap(), version + 2);
    Ok(())
}

#[tokio::test]
/// Validate that bin packing is idempotent.
async fn test_idempotent() -> Result<(), Box<dyn Error>> {
    //TODO: Compression makes it hard to get the target file size...
    //Maybe just commit files with a known size
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(6_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(9_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(2_000_000), "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];

    let optimize = dt
        .optimize()
        .with_filters(&filter)
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (dt, metrics) = optimize.await?;
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(dt.version().unwrap(), version + 1);

    let optimize = dt
        .optimize()
        .with_filters(&filter)
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (dt, metrics) = optimize.await?;

    assert_eq!(metrics.num_files_added, 0);
    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(dt.version().unwrap(), version + 1);

    Ok(())
}

#[tokio::test]
/// Validate Metrics when no files are optimized
async fn test_idempotent_metrics() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(1_000_000), "2022-05-22")?,
    )
    .await?;

    let version = dt.version();
    let optimize = dt
        .optimize()
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (dt, metrics) = optimize.await?;

    let expected_metric_details = MetricDetails {
        min: 0,
        max: 0,
        avg: 0.0,
        total_files: 0,
        total_size: 0,
    };

    let expected = Metrics {
        num_files_added: 0,
        num_files_removed: 0,
        partitions_optimized: 0,
        num_batches: 0,
        total_considered_files: 1,
        total_files_skipped: 1,
        preserve_insertion_order: true,
        planner_strategy: PlannerStrategy::PreserveLocality,
        preserved_stable_order: true,
        max_bin_span_files: 0,
        files_added: expected_metric_details.clone(),
        files_removed: expected_metric_details,
    };

    assert_eq!(expected, metrics);
    assert_eq!(version, dt.version());
    Ok(())
}

#[test]
fn test_legacy_optimize_metrics_deserialize_with_unknown_planner_strategy()
-> Result<(), Box<dyn Error>> {
    let legacy_metrics = json!({
        "numFilesAdded": 1,
        "numFilesRemoved": 2,
        "filesAdded": "{\"avg\":10.0,\"max\":10,\"min\":10,\"totalFiles\":1,\"totalSize\":10}",
        "filesRemoved": "{\"avg\":5.0,\"max\":8,\"min\":2,\"totalFiles\":2,\"totalSize\":10}",
        "partitionsOptimized": 1,
        "numBatches": 3,
        "totalConsideredFiles": 2,
        "totalFilesSkipped": 0,
        "preserveInsertionOrder": true
    });

    let metrics = serde_json::from_value::<Metrics>(legacy_metrics)?;

    assert_eq!(metrics.planner_strategy, PlannerStrategy::UnknownLegacy);
    assert!(metrics.preserve_insertion_order);
    assert!(!metrics.preserved_stable_order);
    assert_eq!(metrics.max_bin_span_files, 0);

    Ok(())
}

#[tokio::test]
async fn test_optimize_rejects_target_size_larger_than_i64_max() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 2), (1, 3)], "1970-01-01")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 2), (2, 3)], "1970-01-02")?,
    )
    .await?;

    let err = dt
        .optimize()
        .with_target_size(NonZeroU64::new(i64::MAX as u64 + 1).unwrap())
        .await
        .unwrap_err();

    assert!(err.to_string().contains("optimize target_size"), "{err:?}");
    assert!(err.to_string().contains("i64::MAX"), "{err:?}");

    Ok(())
}

#[tokio::test]
/// Validate that multiple bins packing is idempotent.
async fn test_idempotent_with_multiple_bins() -> Result<(), Box<dyn Error>> {
    //TODO: Compression makes it hard to get the target file size...
    //Maybe just commit files with a known size
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(6_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(3_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(6_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(3_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(9_900_000), "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];

    let optimize = dt
        .optimize()
        .with_filters(&filter)
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (dt, metrics) = optimize.await?;
    assert_eq!(metrics.num_files_added, 2);
    assert_eq!(metrics.num_files_removed, 4);
    assert_eq!(dt.version().unwrap(), version + 1);

    let optimize = dt
        .optimize()
        .with_filters(&filter)
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (dt, metrics) = optimize.await?;
    assert_eq!(metrics.num_files_added, 0);
    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(dt.version().unwrap(), version + 1);

    Ok(())
}

#[tokio::test]
/// Validate that compact rewrite does not re-split a selected bin by target size.
/// https://github.com/delta-io/delta-rs/issues/3855
async fn test_compact_rewrite_is_unbounded_and_idempotent() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?.with_writer_properties(
        WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(
                parquet::basic::ZstdLevel::try_new(4).unwrap(),
            ))
            .build(),
    );

    write(
        &mut writer,
        &mut dt,
        generate_constant_batch(400_000, 1, "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_constant_batch(400_000, 2, "2022-05-22")?,
    )
    .await?;

    let source_adds: Vec<_> = dt
        .eager_snapshot()
        .await
        .unwrap()
        .log_data()
        .into_iter()
        .collect();
    assert_eq!(source_adds.len(), 2);
    let source_total_size: u64 = source_adds
        .iter()
        .map(|add| u64::try_from(add.size()).unwrap())
        .sum();
    let target_size = NonZeroU64::new(source_total_size + 1).unwrap();

    let make_uncompressed_writer_properties = || {
        WriterProperties::builder()
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .set_max_row_group_row_count(Some(64 * 1024))
            .build()
    };

    let (dt, first_metrics) = dt
        .optimize()
        .with_target_size(target_size)
        .with_writer_properties(make_uncompressed_writer_properties())
        .await?;
    assert_eq!(first_metrics.num_files_removed, 2);
    assert_eq!(
        first_metrics.num_files_added, 1,
        "Compact rewrite should not re-split a single bin by target size"
    );

    let (_, second_metrics) = dt
        .optimize()
        .with_target_size(target_size)
        .with_writer_properties(make_uncompressed_writer_properties())
        .await?;
    assert_eq!(second_metrics.num_files_added, 0);
    assert_eq!(second_metrics.num_files_removed, 0);

    Ok(())
}

#[tokio::test]
async fn test_compact_does_not_merge_across_skipped_large_file_gap() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let writer_properties = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
        .build();
    let mut writer = RecordBatchWriter::for_table(&dt)?.with_writer_properties(writer_properties);
    let partition = "2022-05-22";

    write(
        &mut writer,
        &mut dt,
        ordered_range_batch(0, 200, partition)?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        ordered_range_batch(1_000, 10_000, partition)?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        ordered_range_batch(20_000, 200, partition)?,
    )
    .await?;

    let before_ranges = active_file_ranges(&dt).await?;
    let small_total_size = u64::try_from(before_ranges[0].2 + before_ranges[2].2)?;
    let large_file_size = u64::try_from(before_ranges[1].2)?;
    let target_size = NonZeroU64::new(small_total_size + 1).unwrap();

    assert!(large_file_size > target_size.get(), "{before_ranges:?}");

    let (dt, metrics) = dt.optimize().with_target_size(target_size).await?;
    let after_ranges = active_file_ranges(&dt).await?;

    assert_eq!(metrics.num_files_added, 0);
    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(after_ranges, before_ranges);

    Ok(())
}

#[tokio::test]
async fn test_compact_preserves_tail_locality_after_small_recent_appends()
-> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let partition = "2022-05-22";
    let old_rows = 5_000;
    let recent_rows = 1_250;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    for batch_idx in 0..6 {
        write(
            &mut writer,
            &mut dt,
            ordered_range_batch(batch_idx * old_rows, old_rows as usize, partition)?,
        )
        .await?;
    }

    let base_ranges = active_file_ranges(&dt).await?;
    let base_size = base_ranges[0].2 as u64;
    let target_size = NonZeroU64::new(base_size * 2 + (base_size / 2)).unwrap();

    let (optimized, _) = dt.optimize().with_target_size(target_size).await?;
    dt = optimized;

    let recent_start = 6 * old_rows;
    let mut writer = RecordBatchWriter::for_table(&dt)?;
    for batch_idx in 0..2 {
        write(
            &mut writer,
            &mut dt,
            ordered_range_batch(
                recent_start + (batch_idx * recent_rows),
                recent_rows as usize,
                partition,
            )?,
        )
        .await?;
    }

    let (dt, _) = dt.optimize().with_target_size(target_size).await?;
    let ranges = active_file_ranges(&dt).await?;
    let overlap_bytes = overlapping_bytes(&ranges, recent_start);
    let tail_bytes: i64 = ranges.iter().rev().take(2).map(|(_, _, size)| *size).sum();

    assert!(overlap_is_suffix_like(&ranges, recent_start), "{ranges:?}");
    assert!(overlap_bytes <= tail_bytes, "{ranges:?}");

    Ok(())
}

#[tokio::test]
async fn test_compact_tail_overlap_is_suffix_like_after_repeated_compaction()
-> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let partition = "2022-05-22";
    let old_rows = 5_000;
    let recent_rows = 1_250;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    for batch_idx in 0..8 {
        write(
            &mut writer,
            &mut dt,
            ordered_range_batch(batch_idx * old_rows, old_rows as usize, partition)?,
        )
        .await?;
    }

    let base_ranges = active_file_ranges(&dt).await?;
    let base_size = base_ranges[0].2 as u64;
    let target_size = NonZeroU64::new(base_size * 2 + (base_size / 2)).unwrap();

    let (optimized, _) = dt.optimize().with_target_size(target_size).await?;
    dt = optimized;

    let mut next_start = 8 * old_rows;
    let mut last_recent_start = next_start;
    for _ in 0..3 {
        let mut writer = RecordBatchWriter::for_table(&dt)?;
        last_recent_start = next_start;
        for batch_idx in 0..2 {
            write(
                &mut writer,
                &mut dt,
                ordered_range_batch(
                    next_start + (batch_idx * recent_rows),
                    recent_rows as usize,
                    partition,
                )?,
            )
            .await?;
        }
        next_start += 2 * recent_rows;
        let (optimized, _) = dt.optimize().with_target_size(target_size).await?;
        dt = optimized;
    }

    let ranges = active_file_ranges(&dt).await?;
    let overlap_bytes = overlapping_bytes(&ranges, last_recent_start);
    let overlapping_files = ranges
        .iter()
        .filter(|(_, max, _)| *max >= last_recent_start)
        .count();
    let max_file_bytes = ranges
        .iter()
        .map(|(_, _, size)| *size)
        .max()
        .unwrap_or_default();

    assert!(overlapping_files <= 1, "{ranges:?}");
    assert!(overlap_bytes <= max_file_bytes, "{ranges:?}");

    Ok(())
}

#[tokio::test]
async fn test_compact_equal_sized_appends_remain_stable() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let partition = "2022-05-22";
    let base_rows = 5_000;
    let append_rows = 1_250;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    for batch_idx in 0..6 {
        write(
            &mut writer,
            &mut dt,
            ordered_range_batch(batch_idx * base_rows, base_rows as usize, partition)?,
        )
        .await?;
    }

    let base_ranges = active_file_ranges(&dt).await?;
    let base_size = base_ranges[0].2 as u64;
    let target_size = NonZeroU64::new(base_size * 2 + (base_size / 2)).unwrap();

    let (optimized, _) = dt.optimize().with_target_size(target_size).await?;
    dt = optimized;

    let recent_start = 6 * base_rows;
    let mut writer = RecordBatchWriter::for_table(&dt)?;
    for batch_idx in 0..4 {
        write(
            &mut writer,
            &mut dt,
            ordered_range_batch(
                recent_start + (batch_idx * append_rows),
                append_rows as usize,
                partition,
            )?,
        )
        .await?;
    }

    let (dt, _) = dt.optimize().with_target_size(target_size).await?;
    let ranges = active_file_ranges(&dt).await?;
    let mut sorted_ranges = ranges.clone();
    sorted_ranges.sort_by_key(|(min, _, _)| *min);

    assert!(
        sorted_ranges
            .windows(2)
            .all(|window| window[0].1 < window[1].0),
        "{ranges:?}"
    );
    assert!(
        overlap_is_suffix_like(&sorted_ranges, recent_start),
        "{ranges:?}"
    );

    Ok(())
}

#[tokio::test]
/// Validate operation data and metadata was written
async fn test_commit_info() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 2), (2, 3), (2, 4)], "2022-05-22")?,
    )
    .await?;

    let version = dt.version().unwrap();

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];

    let optimize = dt
        .optimize()
        .with_target_size(NonZeroU64::new(2_000_000).unwrap())
        .with_filters(&filter);
    let (dt, metrics) = optimize.await?;

    let commit_info: Vec<_> = dt.history(Some(1)).try_collect().await?;
    let last_commit = &commit_info[0];

    let commit_metrics =
        serde_json::from_value::<Metrics>(last_commit.info["operationMetrics"].clone())?;

    assert_eq!(commit_metrics, metrics);
    assert_eq!(last_commit.read_version, Some(version));
    let parameters = last_commit.operation_parameters.clone().unwrap();
    assert_eq!(parameters["targetSize"], json!("2000000"));
    assert_eq!(parameters["predicate"], "[\"date = '2022-05-22'\"]");

    Ok(())
}

#[tokio::test]
async fn test_optimize_metrics_expose_planner_strategy() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 2), (1, 3)], "1970-01-01")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 2), (2, 3)], "1970-01-02")?,
    )
    .await?;

    let (dt, metrics) = dt.optimize().await?;
    let metrics_json = serde_json::to_value(&metrics)?;

    assert_eq!(metrics_json["plannerStrategy"], json!("preserveLocality"));
    assert_eq!(metrics_json["preservedStableOrder"], json!(true));
    assert_eq!(metrics_json["preserveInsertionOrder"], json!(true));
    assert_eq!(metrics_json["maxBinSpanFiles"], json!(2));
    assert!(metrics_json.get("maxInputDisplacement").is_none());

    let commit_info: Vec<_> = dt.history(Some(1)).try_collect().await?;
    let last_commit = &commit_info[0];
    assert_eq!(
        last_commit.info["operationMetrics"]["plannerStrategy"],
        json!("preserveLocality")
    );

    Ok(())
}

#[tokio::test]
async fn test_optimize_zorder_metrics_do_not_claim_stable_order() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 2), (1, 3)], "1970-01-01")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 2), (2, 3)], "1970-01-02")?,
    )
    .await?;

    let (_, metrics) = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["x".to_string()]))
        .await?;
    let metrics_json = serde_json::to_value(&metrics)?;

    assert_eq!(metrics_json["plannerStrategy"], json!("zOrder"));
    assert_eq!(metrics_json["preservedStableOrder"], json!(false));
    assert_eq!(metrics_json["preserveInsertionOrder"], json!(false));
    assert_eq!(metrics_json["maxBinSpanFiles"], json!(2));
    assert!(metrics_json.get("maxInputDisplacement").is_none());

    Ok(())
}

#[tokio::test]
async fn test_zorder_rejects_zero_columns() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let dt = context.table;

    // Rejects zero columns
    let result = dt.optimize().with_type(OptimizeType::ZOrder(vec![])).await;
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Z-order requires at least one column")
    );
    Ok(())
}

#[tokio::test]
async fn test_zorder_rejects_nonexistent_columns() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let dt = context.table;

    // Rejects non-existent columns
    let result = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["non-existent".to_string()]))
        .await;
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("field \"non-existent\" not found in schema")
    );
    Ok(())
}

#[tokio::test]
async fn test_zorder_rejects_partition_column() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 2), (1, 3), (1, 4)], "2022-05-22")?,
    )
    .await?;
    // Rejects partition columns
    let result = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["date".to_string()]))
        .await;
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Z-order columns cannot be partition columns. Found: [\"date\"]")
    );

    Ok(())
}

#[tokio::test]
async fn test_zorder_unpartitioned() -> Result<(), Box<dyn Error>> {
    let context = setup_test(false).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 2), (1, 2)], "1970-01-01")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 2), (1, 2)], "1970-01-04")?,
    )
    .await?;

    let optimize = dt.optimize().with_type(OptimizeType::ZOrder(vec![
        "date".to_string(),
        "x".to_string(),
        "y".to_string(),
    ]));
    let (dt, metrics) = optimize.await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(metrics.total_files_skipped, 0);
    assert_eq!(metrics.total_considered_files, 2);

    // Check data
    let files = dt.get_files_by_partitions(&[]).await?;
    assert_eq!(files.len(), 1);

    let actual = read_parquet_file(&files[0], dt.object_store()).await?;
    let expected = RecordBatch::try_new(
        actual.schema(),
        vec![
            Arc::new(Int32Array::from(vec![1, 1, 1, 1, 2, 2])),
            Arc::new(Int32Array::from(vec![1, 2, 2, 2, 1, 2])),
            Arc::new(StringViewArray::from(vec![
                "1970-01-01",
                "1970-01-01",
                "1970-01-01",
                "1970-01-04",
                "1970-01-04",
                "1970-01-04",
            ])),
        ],
    )?;

    assert_eq!(actual, expected);

    Ok(())
}

#[tokio::test]
async fn test_zorder_partitioned() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    // Write data in sorted order. Each value is a power of 2, so will affect
    // a new bit in the z-ordering.
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 2), (1, 4)], "2022-05-22")?,
    )
    .await?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 1), (2, 2), (2, 4)], "2022-05-22")?,
    )
    .await?;

    // This batch doesn't matter; we just use it to test partition filtering
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 1), (1, 1), (1, 1)], "2022-05-23")?,
    )
    .await?;

    let filter = vec![("date", FilterOp::Eq, FilterValue::Scalar("2022-05-22"))];

    let optimize = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["x".to_string(), "y".to_string()]))
        .with_filters(&filter);
    let (dt, metrics) = optimize.await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    // Check data
    let files = dt.get_files_by_partitions(&filter).await?;
    assert_eq!(files.len(), 1);

    let actual = read_parquet_file(&files[0], dt.object_store()).await?;
    let expected = RecordBatch::try_new(
        actual.schema(),
        // Note that the order is not hierarchically sorted.
        vec![
            Arc::new(Int32Array::from(vec![1, 1, 2, 2, 1, 2])),
            Arc::new(Int32Array::from(vec![1, 2, 1, 2, 4, 4])),
        ],
    )?;

    assert_eq!(actual, expected);

    Ok(())
}

#[tokio::test]
async fn test_zorder_respects_target_size() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(6_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(9_000_000), "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        generate_random_batch(records_for_size(2_000_000), "2022-05-22")?,
    )
    .await?;

    let optimize = dt
        .optimize()
        .with_writer_properties(
            WriterProperties::builder()
                .set_compression(parquet::basic::Compression::UNCOMPRESSED)
                // Easier to hit the target size with a smaller row group size
                .set_max_row_group_row_count(Some(64 * 1024))
                .build(),
        )
        .with_type(OptimizeType::ZOrder(vec!["x".to_string(), "y".to_string()]))
        .with_target_size(NonZeroU64::new(10_000_000).unwrap());
    let (_, metrics) = optimize.await?;

    assert_eq!(metrics.num_files_added, 2);
    assert_eq!(metrics.num_files_removed, 3);

    // Allow going a little over the target size
    assert!(metrics.files_added.max < 11_000_000);

    Ok(())
}

#[tokio::test]
async fn test_zorder_max_input_bytes_per_bin() -> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 4), (1, 2), (1, 1)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 4), (2, 2), (2, 1)], "2022-05-22")?,
    )
    .await?;
    let version = dt.version();

    // Each file fits under the limit on its own, but the two together do not
    let largest_file = dt
        .get_active_add_actions_by_partitions(&[])
        .map_ok(|file| file.size() as u64)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .max()
        .ok_or("no files")?;

    let (dt, metrics) = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["x".to_string(), "y".to_string()]))
        .with_z_order_max_input_bytes_per_bin(NonZeroU64::new(largest_file).ok_or("empty file")?)
        .await?;

    assert_eq!(metrics.num_files_added, 2);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(metrics.partitions_optimized, 1);
    assert_eq!(metrics.max_bin_span_files, 1);
    assert_eq!(dt.version(), version.map(|v| v + 1));

    let mut files = Vec::new();
    for path in dt.get_files_by_partitions(&[]).await? {
        let batch = read_parquet_file(&path, dt.object_store()).await?;
        let x = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("x")?;
        let y = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("y")?;
        files.push(
            x.values()
                .iter()
                .copied()
                .zip(y.values().iter().copied())
                .collect::<Vec<_>>(),
        );
    }
    files.sort();
    assert_eq!(
        files,
        vec![vec![(1, 1), (1, 2), (1, 4)], vec![(2, 1), (2, 2), (2, 4)]]
    );

    Ok(())
}

#[tokio::test]
async fn test_zorder_max_input_bytes_per_bin_keeps_partitions_apart() -> Result<(), Box<dyn Error>>
{
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;

    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(1, 4), (1, 2), (1, 1)], "2022-05-22")?,
    )
    .await?;
    write(
        &mut writer,
        &mut dt,
        tuples_to_batch(vec![(2, 4), (2, 2), (2, 1)], "2022-05-23")?,
    )
    .await?;

    // Both files fit under the limit together, so only the partition boundary keeps them apart
    let total_size = dt
        .get_active_add_actions_by_partitions(&[])
        .map_ok(|file| file.size() as u64)
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .sum();

    let (dt, metrics) = dt
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["x".to_string(), "y".to_string()]))
        .with_z_order_max_input_bytes_per_bin(NonZeroU64::new(total_size).ok_or("empty files")?)
        .await?;

    assert_eq!(metrics.num_files_added, 2);
    assert_eq!(metrics.partitions_optimized, 2);
    assert_eq!(metrics.max_bin_span_files, 1);

    let mut files = Vec::new();
    for path in dt.get_files_by_partitions(&[]).await? {
        let batch = read_parquet_file(&path, dt.object_store()).await?;
        let x = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("x")?;
        let partition = path.as_ref().split('/').next().ok_or("partition")?;
        files.push((partition.to_string(), x.values().to_vec()));
    }
    files.sort();
    assert_eq!(
        files,
        vec![
            ("date=2022-05-22".to_string(), vec![1, 1, 1]),
            ("date=2022-05-23".to_string(), vec![2, 2, 2]),
        ]
    );

    Ok(())
}

/// A bin's output is written to the target file size, not to the input limit, so it can be
/// larger than the limit. With `min_commit_interval` set, such a file can be committed before a
/// later bin fails. A retry with the same limit is then rejected on that file, and raising the
/// limit recovers.
#[tokio::test]
async fn test_zorder_retry_after_partial_commit_needs_larger_input_limit()
-> Result<(), Box<dyn Error>> {
    let context = setup_test(true).await?;
    let mut dt = context.table;
    let mut writer = RecordBatchWriter::for_table(&dt)?;
    for value in 1..=3 {
        write(
            &mut writer,
            &mut dt,
            generate_constant_batch(1_000, value, "2022-05-22")?,
        )
        .await?;
    }
    let version = dt.version().ok_or("no version")?;

    async fn active_files(dt: &DeltaTable) -> Result<Vec<(String, Path, u64)>, DeltaTableError> {
        dt.get_active_add_actions_by_partitions(&[])
            .map_ok(|file| {
                (
                    file.path().to_string(),
                    file.object_store_path(),
                    file.size() as u64,
                )
            })
            .try_collect()
            .await
    }

    // The planner walks files in this order: the first two fill one bin, the third gets its own
    let inputs = active_files(&dt).await?;
    assert_eq!(inputs.len(), 3);
    let limit = inputs[0].2 + inputs[1].2;
    assert!(inputs[2].2 <= limit);
    let limit = NonZeroU64::new(limit).ok_or("empty files")?;
    let zorder = || OptimizeType::ZOrder(vec!["x".to_string(), "y".to_string()]);

    // Make the second bin fail by removing its input before the run, keeping the bytes to put
    // back for the retry. One task at a time, so the first bin is committed before the second
    // bin starts.
    let store = dt.object_store();
    let failing_input = &inputs[2].1;
    let failing_bytes = store.get(failing_input).await?.bytes().await?;
    store.delete(failing_input).await?;

    // Without dictionary encoding or compression the first bin's output is larger than its
    // inputs, standing in for sorted data that compresses worse than it did before
    let result = dt
        .clone()
        .optimize()
        .with_type(zorder())
        .with_z_order_max_input_bytes_per_bin(limit)
        .with_min_commit_interval(Duration::ZERO)
        .with_max_concurrent_tasks(1)
        .with_writer_properties(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_compression(Compression::UNCOMPRESSED)
                .build(),
        )
        .await;
    assert!(result.is_err(), "the second bin should fail");

    // The first bin was committed and its output is larger than the limit
    dt.update_state().await?;
    assert_eq!(dt.version(), Some(version + 1));
    let files = active_files(&dt).await?;
    assert_eq!(files.len(), 2);
    assert!(files.iter().any(|(path, _, _)| *path == inputs[2].0));
    let (written_path, _, written_size) = files
        .iter()
        .find(|(path, _, _)| inputs.iter().all(|(input, _, _)| input != path))
        .ok_or("no rewritten file")?;
    assert!(*written_size > limit.get());

    // With the input back in place, a retry with the same limit is still rejected
    store.put(failing_input, failing_bytes.into()).await?;
    let err = dt
        .clone()
        .optimize()
        .with_type(zorder())
        .with_z_order_max_input_bytes_per_bin(limit)
        .await
        .expect_err("the rewritten file is larger than the limit");
    assert!(
        err.to_string().contains(&format!(
            "Z-order input file {written_path} is {written_size} bytes, larger than the limit of {limit} bytes per bin"
        )),
        "unexpected error: {err}"
    );
    dt.update_state().await?;
    assert_eq!(dt.version(), Some(version + 1));

    // Raising the limit to the rewritten file's size lets the retry finish
    let (dt, metrics) = dt
        .optimize()
        .with_type(zorder())
        .with_z_order_max_input_bytes_per_bin(NonZeroU64::new(*written_size).ok_or("empty file")?)
        .await?;
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(dt.version(), Some(version + 2));

    Ok(())
}

#[tokio::test]
async fn test_zorder_nested_columns() -> Result<(), Box<dyn Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "meta",
            ArrowDataType::Struct(vec![Field::new("field_a", ArrowDataType::Int32, false)].into()),
            false,
        ),
        Field::new("value", ArrowDataType::Int32, false),
    ]));

    let batch1 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::StructArray::from(vec![(
                Arc::new(Field::new("field_a", ArrowDataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow_array::Array>,
            )])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )?;

    let batch2 = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::StructArray::from(vec![(
                Arc::new(Field::new("field_a", ArrowDataType::Int32, false)),
                Arc::new(Int32Array::from(vec![4, 5, 6])) as Arc<dyn arrow_array::Array>,
            )])),
            Arc::new(Int32Array::from(vec![40, 50, 60])),
        ],
    )?;

    let table = DeltaTable::new_in_memory()
        .write(vec![batch1])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let table = table
        .write(vec![batch2])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let (_, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["meta.field_a".to_string()]))
        .await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);

    Ok(())
}

#[tokio::test]
async fn test_zorder_rejects_invalid_nested_path() -> Result<(), Box<dyn Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new(
            "meta",
            ArrowDataType::Struct(vec![Field::new("field_a", ArrowDataType::Int32, false)].into()),
            false,
        ),
        Field::new("value", ArrowDataType::Int32, false),
    ]));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow_array::StructArray::from(vec![(
                Arc::new(Field::new("field_a", ArrowDataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow_array::Array>,
            )])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )?;

    // Non-existent nested field
    let table = DeltaTable::new_in_memory()
        .write(vec![batch.clone()])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let result = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["meta.nonexistent".to_string()]))
        .await;
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("field \"nonexistent\" not found in schema")
    );

    // Non-struct intermediate field
    let table = DeltaTable::new_in_memory()
        .write(vec![batch])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let result = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["value.sub".to_string()]))
        .await;
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("\"value\" is not a struct type")
    );

    Ok(())
}

/// Regression test: optimize must succeed on tables whose parquet files mark a
/// nested struct field as nullable while the Delta log schema declares it
/// non-nullable (the on-disk layout produced by Spark). Nullability in the log
/// schema is a write-time invariant, not a read-time physical constraint.
#[tokio::test]
async fn test_optimize_spark_written_nullable_nested_field() -> Result<(), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    let table_url = url::Url::from_directory_path(tmp_dir.path()).unwrap();

    // Delta log schema: metadata_col.int_id is NOT nullable.
    let meta_type = StructType::try_new(vec![StructField::new(
        "int_id",
        DataType::Primitive(PrimitiveType::String),
        false,
    )])?;
    DeltaTable::try_from_url(table_url.clone())
        .await?
        .create()
        .with_columns(vec![
            StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
            StructField::new("metadata_col", DataType::Struct(Box::new(meta_type)), true),
        ])
        .await?;

    // Parquet files whose arrow schema marks int_id as nullable (mimicking
    // Spark's writer), registered via raw Add actions to bypass the delta-rs
    // writer which would cast to the table schema. Two files so optimize bins
    // them for compaction.
    let meta_fields = Fields::from(vec![Field::new("int_id", ArrowDataType::Utf8, true)]);
    let file_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new(
            "metadata_col",
            ArrowDataType::Struct(meta_fields.clone()),
            true,
        ),
    ]));
    for (name, ids, int_ids) in [
        ("part-00000.parquet", vec![1i64, 2], vec!["t1", "t2"]),
        ("part-00001.parquet", vec![3i64, 4], vec!["t3", "t4"]),
    ] {
        let meta = arrow_array::StructArray::new(
            meta_fields.clone(),
            vec![Arc::new(StringArray::from(int_ids)) as arrow_array::ArrayRef],
            None,
        );
        let batch = RecordBatch::try_new(
            file_schema.clone(),
            vec![Arc::new(Int64Array::from(ids)), Arc::new(meta)],
        )?;

        let file_path = tmp_dir.path().join(name);
        let file = std::fs::File::create(&file_path)?;
        let mut writer = ArrowWriter::try_new(file, file_schema.clone(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        let size = std::fs::metadata(&file_path)?.len() as i64;

        let table = open_table(table_url.clone()).await?;
        let add = Add {
            path: name.to_string(),
            size,
            data_change: true,
            ..Default::default()
        };
        CommitBuilder::default()
            .with_actions(vec![Action::Add(add)])
            .build(
                Some(table.state()?),
                table.log_store(),
                DeltaOperation::Write {
                    mode: deltalake_core::protocol::SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await?;
    }

    let table = open_table(table_url).await?;
    assert_eq!(table.eager_snapshot().await?.log_data().num_files(), 2);

    let (table, metrics) = table.optimize().await?;

    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 2);
    assert_eq!(table.eager_snapshot().await?.log_data().num_files(), 1);

    // Verify the compacted file preserved all rows.
    let file = table
        .eager_snapshot()
        .await?
        .log_data()
        .into_iter()
        .next()
        .unwrap();
    let path =
        Path::parse(file.path().as_ref()).unwrap_or_else(|_| Path::from(file.path().as_ref()));
    let batch = read_parquet_file(&path, table.object_store()).await?;
    assert_eq!(batch.num_rows(), 4);

    // Verify strict output schema: int_id must be non-nullable in the compacted file.
    let batch_schema = batch.schema();
    let ArrowDataType::Struct(out_meta_fields) =
        batch_schema.field_with_name("metadata_col")?.data_type()
    else {
        panic!("expected struct");
    };
    assert!(
        !out_meta_fields[0].is_nullable(),
        "compacted file must preserve the strict (non-nullable) schema for int_id"
    );

    // Verify nested values: all int_id strings are present and correct.
    let meta_col = batch
        .column_by_name("metadata_col")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .unwrap();
    let int_id_col = meta_col
        .column_by_name("int_id")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
        .unwrap();
    let mut actual: Vec<&str> = int_id_col.iter().map(|v| v.expect("non-null")).collect();
    actual.sort_unstable();
    assert_eq!(actual, vec!["t1", "t2", "t3", "t4"]);

    Ok(())
}

#[tokio::test]
async fn test_optimize_partition_values_with_special_characters() -> Result<(), Box<dyn Error>> {
    for value in ["a~b", "a b", "a%b", "a%20b", "a/b"] {
        let context = setup_test(true).await?;
        let mut dt = context.table;
        let mut writer = RecordBatchWriter::for_table(&dt)?;
        write(&mut writer, &mut dt, tuples_to_batch(vec![(1, 2)], value)?).await?;
        write(&mut writer, &mut dt, tuples_to_batch(vec![(2, 3)], value)?).await?;

        let (dt, metrics) = dt.optimize().await?;
        assert_eq!(metrics.num_files_removed, 2, "partition value {value:?}");
        assert_eq!(metrics.num_files_added, 1, "partition value {value:?}");
        assert_eq!(
            dt.get_file_uris().await?.count(),
            1,
            "partition value {value:?}"
        );
    }
    Ok(())
}

/// Issue <https://github.com/delta-io/delta-rs/issues/3790>: one 8192-row scan batch holds
/// ~2.2 GB of strings, which overflowed i32 offsets when optimize cast it from Utf8View to Utf8.
#[tokio::test]
async fn test_zorder_batch_with_more_than_2gib_of_strings() -> Result<(), Box<dyn Error>> {
    // 8500 views of one 268,435 byte string, so the ~2.3 GB is never materialized.
    let value = StringViewArray::from(vec!["a".repeat(268_435)]);
    let values = take(&value, &UInt32Array::from(vec![0; 8500]), None)?;
    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..8500));
    let batch = RecordBatch::try_from_iter([("id", ids), ("value", values)])?;
    let table = DeltaTable::new_in_memory().write(vec![batch]).await?;

    let (_, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["id".to_string()]))
        .await?;
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(metrics.num_files_removed, 1);

    Ok(())
}

async fn read_parquet_file(
    path: &Path,
    object_store: ObjectStoreRef,
) -> Result<RecordBatch, Box<dyn Error>> {
    let file = object_store.head(path).await?;
    let file_reader =
        ParquetObjectReader::new(object_store, path.clone()).with_file_size(file.size);
    let batches = ParquetRecordBatchStreamBuilder::new(file_reader)
        .await?
        .build()?
        .try_collect::<Vec<_>>()
        .await?;
    Ok(concat_batches(&batches[0].schema(), &batches)?)
}

async fn read_parquet_metadata(
    path: &Path,
    object_store: ObjectStoreRef,
) -> Result<parquet::file::metadata::ParquetMetaData, Box<dyn Error>> {
    let file = object_store.head(path).await?;
    let file_reader =
        ParquetObjectReader::new(object_store, path.clone()).with_file_size(file.size);
    let builder = ParquetRecordBatchStreamBuilder::new(file_reader).await?;
    Ok(builder.metadata().as_ref().clone())
}

/// Copies a checked-in test table into a temporary directory and opens it.
async fn open_test_table_copy(
    test_table: TestTables,
) -> Result<(TempDir, DeltaTable), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    fs_extra::dir::copy(test_table.as_path(), tmp_dir.path(), &Default::default())?;
    let table_dir = tmp_dir.path().join(test_table.as_name());
    let table_url = url::Url::from_directory_path(table_dir.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;
    Ok((tmp_dir, table))
}

/// Returns the size and whether a deletion vector is attached for each active file.
async fn active_file_sizes_and_dvs(table: &DeltaTable) -> Result<Vec<(i64, bool)>, Box<dyn Error>> {
    Ok(table
        .get_active_add_actions_by_partitions(&[])
        .map_ok(|file| (file.size(), file.deletion_vector_descriptor().is_some()))
        .try_collect::<Vec<_>>()
        .await?)
}

#[tokio::test]
async fn test_optimize_compaction_rewrites_lone_file_with_many_deleted_rows()
-> Result<(), Box<dyn Error>> {
    let (_tmp_dir, table) = open_test_table_copy(TestTables::WithDvSmall).await?;
    let expected_values = sorted_int_values(&table).await?;
    assert_eq!(active_file_sizes_and_dvs(&table).await?.len(), 1);

    let (optimized, metrics) = table.optimize().await?;

    assert_eq!(metrics.num_files_removed, 1);
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(sorted_int_values(&optimized).await?, expected_values);
    assert_eq!(active_file_sizes_and_dvs(&optimized).await?.len(), 1);
    assert!(
        active_file_sizes_and_dvs(&optimized)
            .await?
            .iter()
            .all(|(_, has_dv)| !has_dv)
    );

    let version = optimized.version();
    let (optimized_again, metrics) = optimized.optimize().await?;
    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(optimized_again.version(), version);
    Ok(())
}

#[tokio::test]
async fn test_optimize_compaction_rewrites_large_file_with_many_deleted_rows()
-> Result<(), Box<dyn Error>> {
    let (_tmp_dir, table) = open_test_table_copy(TestTables::WithDvSmall).await?;
    let expected_values = sorted_int_values(&table).await?;
    let file_size = active_file_sizes_and_dvs(&table).await?[0].0 as u64;

    let (optimized, metrics) = table
        .optimize()
        .with_target_size(NonZeroU64::new(file_size - 1).unwrap())
        .await?;

    assert_eq!(metrics.num_files_removed, 1);
    assert_eq!(sorted_int_values(&optimized).await?, expected_values);
    assert!(
        active_file_sizes_and_dvs(&optimized)
            .await?
            .iter()
            .all(|(_, has_dv)| !has_dv)
    );
    Ok(())
}

#[tokio::test]
async fn test_optimize_compaction_keeps_files_at_or_below_deleted_rows_ratio()
-> Result<(), Box<dyn Error>> {
    for ratio in [0.2, 0.5, 1.0] {
        let (_tmp_dir, table) = open_test_table_copy(TestTables::WithDvSmall).await?;
        let version = table.version();

        let (optimized, metrics) = table.optimize().with_max_deleted_rows_ratio(ratio).await?;

        assert_eq!(metrics.num_files_removed, 0, "ratio {ratio}");
        assert_eq!(optimized.version(), version, "ratio {ratio}");
    }
    Ok(())
}

#[tokio::test]
async fn test_optimize_compaction_keeps_lone_file_without_deletion_vector()
-> Result<(), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    let table_url = url::Url::from_directory_path(tmp_dir.path()).unwrap();
    let table = DeltaTable::try_from_url(table_url)
        .await?
        .write(vec![single_int_batch(vec![1, 2, 3])?])
        .await?;
    let version = table.version();

    let (optimized, metrics) = table.optimize().with_max_deleted_rows_ratio(0.0).await?;

    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(optimized.version(), version);
    Ok(())
}

#[tokio::test]
async fn test_optimize_rejects_deleted_rows_ratio_outside_zero_to_one() -> Result<(), Box<dyn Error>>
{
    for ratio in [-0.1, 1.5, f64::NAN, f64::INFINITY] {
        let (_tmp_dir, table) = open_test_table_copy(TestTables::WithDvSmall).await?;
        let result = table.optimize().with_max_deleted_rows_ratio(ratio).await;
        assert!(result.is_err(), "ratio {ratio} was accepted");
    }
    Ok(())
}

#[tokio::test]
async fn test_optimize_compaction_rewrites_deletion_vector_file_without_row_count()
-> Result<(), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    fs_extra::dir::copy(
        TestTables::WithDvSmall.as_path(),
        tmp_dir.path(),
        &Default::default(),
    )?;
    let table_dir = tmp_dir.path().join(TestTables::WithDvSmall.as_name());
    let commit_path = table_dir.join("_delta_log/00000000000000000001.json");
    let mut lines = Vec::new();
    for line in std::fs::read_to_string(&commit_path)?.lines() {
        let mut action: serde_json::Value = serde_json::from_str(line)?;
        if let Some(add) = action.get_mut("add").and_then(|add| add.as_object_mut()) {
            add.remove("stats");
        }
        lines.push(action.to_string());
    }
    std::fs::write(&commit_path, lines.join("\n"))?;
    let table_url = url::Url::from_directory_path(table_dir.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;
    let expected_values = sorted_int_values(&table).await?;

    let (table, metrics) = table.optimize().with_max_deleted_rows_ratio(1.0).await?;
    assert_eq!(metrics.num_files_removed, 0);

    let (optimized, metrics) = table.optimize().await?;

    assert_eq!(metrics.num_files_removed, 1);
    assert_eq!(sorted_int_values(&optimized).await?, expected_values);
    Ok(())
}

/// Z-order tags written by delta-rs for a run on `value` at `target_size`.
fn zorder_tags_json(target_size: u64) -> serde_json::Value {
    json!({
        "ZCUBE_ZORDER_BY": "[\"value\"]",
        "ZCUBE_ZORDER_CURVE": "zorder",
        "OPTIMIZE_TARGET_SIZE": target_size.to_string(),
    })
}

/// A z-ordered file that later gets a deletion vector keeps its tags (Spark's DELETE copies
/// them onto the new add, as the fixture's own commit shows). A second z-order must still
/// rewrite it so the deleted rows are purged from disk.
#[tokio::test]
async fn test_zorder_rewrites_tagged_file_with_deletion_vector() -> Result<(), Box<dyn Error>> {
    let target_size = 1_048_576;
    let tmp_dir = tempfile::tempdir()?;
    fs_extra::dir::copy(
        TestTables::WithDvSmall.as_path(),
        tmp_dir.path(),
        &Default::default(),
    )?;
    let table_dir = tmp_dir.path().join(TestTables::WithDvSmall.as_name());
    let commit_path = table_dir.join("_delta_log/00000000000000000001.json");
    let mut lines = Vec::new();
    for line in std::fs::read_to_string(&commit_path)?.lines() {
        let mut action: serde_json::Value = serde_json::from_str(line)?;
        for kind in ["add", "remove"] {
            if let Some(file) = action.get_mut(kind).and_then(|file| file.as_object_mut()) {
                file.insert("tags".to_string(), zorder_tags_json(target_size));
            }
        }
        lines.push(action.to_string());
    }
    std::fs::write(&commit_path, lines.join("\n"))?;
    let table_url = url::Url::from_directory_path(table_dir.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;
    let expected_values = sorted_int_values(&table).await?;
    assert_eq!(expected_values, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(active_file_sizes_and_dvs(&table).await?.len(), 1);
    assert!(active_file_sizes_and_dvs(&table).await?[0].1);

    let (optimized, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["value".to_string()]))
        .with_target_size(NonZeroU64::new(target_size).unwrap())
        .await?;

    assert_eq!(metrics.num_files_removed, 1);
    assert_eq!(metrics.num_files_added, 1);
    assert_eq!(sorted_int_values(&optimized).await?, expected_values);
    assert!(
        active_file_sizes_and_dvs(&optimized)
            .await?
            .iter()
            .all(|(_, has_dv)| !has_dv)
    );
    let files = optimized
        .get_active_add_actions_by_partitions(&[])
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].num_records(), Some(expected_values.len()));
    Ok(())
}

/// Z-order tags must survive a checkpoint so the skip still fires when the snapshot is
/// rebuilt from checkpoint parquet instead of JSON commits.
#[tokio::test]
async fn test_zorder_second_run_after_checkpoint_is_noop() -> Result<(), Box<dyn Error>> {
    let tmp_dir = tempfile::tempdir()?;
    let table_url = url::Url::from_directory_path(tmp_dir.path()).unwrap();
    let table = DeltaTable::try_from_url(table_url.clone())
        .await?
        .write(vec![single_int_batch(vec![5, 1, 3])?])
        .await?;
    let table = table
        .write(vec![single_int_batch(vec![6, 2, 4])?])
        .with_save_mode(deltalake_core::protocol::SaveMode::Append)
        .await?;

    let (table, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["value".to_string()]))
        .await?;
    assert_eq!(metrics.num_files_removed, 2);
    let version = table.version().unwrap();

    deltalake_core::checkpoints::create_checkpoint(&table).await?;
    // Drop every JSON commit so the next load can only come from the checkpoint.
    for v in 0..=version {
        std::fs::remove_file(tmp_dir.path().join(format!("_delta_log/{v:020}.json")))?;
    }

    let table = open_table(table_url).await?;
    assert_eq!(table.version(), Some(version));
    let files = table
        .get_active_add_actions_by_partitions(&[])
        .try_collect::<Vec<_>>()
        .await?;
    assert!(!files.is_empty());
    for file in &files {
        let tags = file.tags().expect("tags survive the checkpoint");
        assert_eq!(
            tags.get("ZCUBE_ZORDER_BY").and_then(|v| v.as_deref()),
            Some("[\"value\"]")
        );
        assert_eq!(
            tags.get("ZCUBE_ZORDER_CURVE").and_then(|v| v.as_deref()),
            Some("zorder")
        );
    }

    let (table, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["value".to_string()]))
        .await?;
    assert_eq!(metrics.num_files_added, 0);
    assert_eq!(metrics.num_files_removed, 0);
    assert_eq!(metrics.total_files_skipped, metrics.total_considered_files);
    assert_eq!(table.version(), Some(version));
    assert_eq!(sorted_int_values(&table).await?, vec![1, 2, 3, 4, 5, 6]);
    Ok(())
}
