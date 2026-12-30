use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use deltalake_core::kernel::{
    ColumnMetadataKey, DataType, MetadataValue, StructField, TableFeatures,
};
use deltalake_core::writer::{JsonWriter, RecordBatchWriter};
use deltalake_core::{ColumnMappingOperation, DeltaTable, DeltaTableError, open_table};
use tempfile::TempDir;
use url::Url;

#[cfg(feature = "datafusion")]
use datafusion::common::assert_batches_sorted_eq;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn assert_unsupported_column_mapping_write(err: &DeltaTableError, operation: &str) {
    match err {
        DeltaTableError::UnsupportedColumnMapping {
            mode: ColumnMappingOperation::Write,
            operation: op,
        } => assert_eq!(op, operation),
        other => panic!("expected an UnsupportedColumnMapping write error, got: {other:?}"),
    }
}

#[cfg(feature = "datafusion")]
fn column_mapping_batch() -> arrow_array::RecordBatch {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![
        Field::new("Company Very Short", ArrowDataType::Utf8, true),
        Field::new("Super Name", ArrowDataType::Utf8, true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["BMS"])),
            Arc::new(StringArray::from(vec!["New Customer"])),
        ],
    )
    .unwrap()
}

fn simple_fields() -> Vec<StructField> {
    vec![StructField::nullable("id", DataType::INTEGER)]
}

async fn simple_table() -> TestResult<DeltaTable> {
    Ok(DeltaTable::new_in_memory()
        .create()
        .with_columns(simple_fields())
        .await?)
}

async fn copied_column_mapping_table() -> TestResult<(TempDir, PathBuf, DeltaTable)> {
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/tests/data/table_with_column_mapping");
    let temp_dir = tempfile::tempdir()?;
    fs_extra::dir::copy(&fixture, temp_dir.path(), &Default::default())?;
    let table_path = temp_dir.path().join("table_with_column_mapping");
    let table_url = Url::from_directory_path(table_path.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;

    Ok((temp_dir, table_path, table))
}

fn collect_data_files(root: &Path) -> TestResult<BTreeSet<PathBuf>> {
    fn visit(root: &Path, dir: &Path, files: &mut BTreeSet<PathBuf>) -> TestResult {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "_delta_log") {
                    continue;
                }
                visit(root, &path, files)?;
            } else {
                files.insert(path.strip_prefix(root)?.to_path_buf());
            }
        }
        Ok(())
    }

    let mut files = BTreeSet::new();
    visit(root, root, &mut files)?;
    Ok(files)
}

/// Physical partition column name baked into the fixture's `_delta_log` metadata.
const PHYSICAL_PARTITION_NAME: &str = "col-173b4db9-b5ad-427f-9e75-516aae37fbbb";

/// Reads the entire table back via DataFusion, returning all row batches.
#[cfg(feature = "datafusion")]
async fn read_all(table: &DeltaTable) -> TestResult<Vec<arrow_array::RecordBatch>> {
    use datafusion::prelude::SessionContext;

    let ctx = SessionContext::new();
    ctx.register_table("t", table.table_provider().await?)?;
    Ok(ctx.sql("SELECT * FROM t").await?.collect().await?)
}

/// Appending to a column-mapped table writes physical column names, keeps physical partition
/// keys in `partitionValues`, uses random-prefixed (non-Hive) paths, and round-trips the data
/// back under the logical schema.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_append_roundtrip() -> TestResult {
    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let before = collect_data_files(&table_path)?;

    let table = table.write(vec![column_mapping_batch()]).await?;

    // A new data file was written...
    let after = collect_data_files(&table_path)?;
    let new_files: Vec<_> = after.difference(&before).collect();
    assert_eq!(new_files.len(), 1, "exactly one new data file expected");
    // ...under a random prefix, not a Hive-style `col=value/` directory.
    let new_file = new_files[0].to_string_lossy();
    assert!(
        !new_file.contains('='),
        "column-mapped writes must not use Hive-style paths, got: {new_file}"
    );

    // The new commit records partition values under the physical column name (the logical name
    // still legitimately appears in commitInfo's operationParameters).
    let commit = std::fs::read_to_string(table_path.join("_delta_log/00000000000000000001.json"))?;
    assert!(
        commit.contains(PHYSICAL_PARTITION_NAME),
        "partitionValues should use the physical column name, commit: {commit}"
    );

    // Data reads back under the logical schema, including the appended row.
    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------------------+",
            "| Company Very Short | Super Name             |",
            "+--------------------+------------------------+",
            "| BME                | Timothy Lamb           |",
            "| BMS                | Anthony Johnson        |",
            "| BMS                | Mr. Daniel Ferguson MD |",
            "| BMS                | Nathan Bennett         |",
            "| BMS                | New Customer           |",
            "| BMS                | Stephanie Mcgrath      |",
            "+--------------------+------------------------+",
        ],
        &batches
    };

    Ok(())
}

/// Dropping a column on a column-mapped table is a metadata-only operation: the field leaves
/// the logical schema while every data file is left exactly as it was.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_drop_column_is_metadata_only() -> TestResult {
    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let before = collect_data_files(&table_path)?;
    let max_column_id_before = table
        .snapshot()?
        .metadata()
        .configuration()
        .get("delta.columnMapping.maxColumnId")
        .cloned();

    let table = table.drop_columns().with_columns(["Super Name"]).await?;

    // Nothing was rewritten, added, or removed on disk - this is the whole point of doing the
    // drop on a column-mapped table.
    assert_eq!(
        collect_data_files(&table_path)?,
        before,
        "dropping a column must not touch any data file"
    );

    // The dropped field is gone and the survivor keeps its original physical name.
    let schema = table.snapshot()?.schema();
    assert!(
        schema.field("Super Name").is_none(),
        "dropped column should be absent from the logical schema"
    );
    let survivor = schema.field("Company Very Short").unwrap();
    assert_eq!(
        survivor
            .metadata
            .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref()),
        Some(&MetadataValue::String(PHYSICAL_PARTITION_NAME.to_string())),
        "surviving columns must keep their physical name"
    );

    // Column id 2 is now unused, but the high-water mark must not be lowered or reused.
    assert_eq!(
        table
            .snapshot()?
            .metadata()
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .cloned(),
        max_column_id_before,
        "maxColumnId must never be decremented or reused"
    );

    // The surviving column still resolves through column mapping and returns every row.
    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+",
            "| Company Very Short |",
            "+--------------------+",
            "| BME                |",
            "| BMS                |",
            "| BMS                |",
            "| BMS                |",
            "| BMS                |",
            "+--------------------+",
        ],
        &batches
    };

    Ok(())
}

/// A partition column is encoded in the data file layout, so it cannot be dropped even on a
/// column-mapped table.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_drop_partition_column_is_rejected() -> TestResult {
    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let before = collect_data_files(&table_path)?;

    let err = table
        .drop_columns()
        .with_columns(["Company Very Short"])
        .await
        .unwrap_err();

    assert!(
        err.to_string().contains("partition column"),
        "expected a partition column rejection, got: {err}"
    );
    assert_eq!(
        collect_data_files(&table_path)?,
        before,
        "a rejected drop must not touch any data file"
    );

    Ok(())
}

/// A schema merge adds the new column under a new physical name: the existing files read it back
/// as null and the appended row keeps its value.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_schema_merge_roundtrip() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use deltalake_core::operations::write::SchemaMode;

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let before = table.snapshot()?.schema();

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Company Very Short", ArrowDataType::Utf8, true),
            Field::new("Super Name", ArrowDataType::Utf8, true),
            Field::new("extra", ArrowDataType::Int32, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["BMS"])),
            Arc::new(StringArray::from(vec!["New Customer"])),
            Arc::new(Int32Array::from(vec![1])),
        ],
    )?;
    let table = table
        .write(vec![batch])
        .with_schema_mode(SchemaMode::Merge)
        .await?;

    let schema = table.snapshot()?.schema();
    for name in ["Company Very Short", "Super Name"] {
        assert_eq!(schema.field(name), before.field(name));
    }
    assert_eq!(
        schema
            .field("extra")
            .and_then(StructField::column_mapping_id),
        Some(3)
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+------------------------+--------------------+-------+",
            "| Super Name             | Company Very Short | extra |",
            "+------------------------+--------------------+-------+",
            "| Anthony Johnson        | BMS                |       |",
            "| Mr. Daniel Ferguson MD | BMS                |       |",
            "| Nathan Bennett         | BMS                |       |",
            "| New Customer           | BMS                | 1     |",
            "| Stephanie Mcgrath      | BMS                |       |",
            "| Timothy Lamb           | BME                |       |",
            "+------------------------+--------------------+-------+",
        ],
        &batches
    };

    Ok(())
}

/// A schema overwrite that only changes the partitioning keeps every column id and physical
/// name.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_schema_overwrite_changes_partitioning() -> TestResult {
    use deltalake_core::operations::write::SchemaMode;
    use deltalake_core::protocol::SaveMode;

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let before = table.snapshot()?.schema();

    let table = table
        .write(vec![column_mapping_batch()])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .with_partition_columns(["Super Name"])
        .await?;

    let snapshot = table.snapshot()?;
    assert_eq!(snapshot.schema(), before);
    assert_eq!(snapshot.metadata().partition_columns(), &["Super Name"]);

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+--------------+",
            "| Company Very Short | Super Name   |",
            "+--------------------+--------------+",
            "| BMS                | New Customer |",
            "+--------------------+--------------+",
        ],
        &batches
    };

    Ok(())
}

/// Walks one column-mapped table through three writes: create with no partition columns, a schema
/// overwrite that adds `region` and makes it the partition column, then a schema overwrite that
/// moves the partitioning to `Company Very Short`. The full data set is read back after every
/// write, and the existing columns keep their ids throughout.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_partition_evolution_roundtrip() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use deltalake_core::operations::write::SchemaMode;
    use deltalake_core::protocol::SaveMode;

    let temp_dir = tempfile::tempdir()?;
    let table_url =
        Url::from_directory_path(temp_dir.path().join("partition_evolution_cm")).unwrap();

    // Create the table with three columns and no partition columns.
    let table = deltalake_core::DeltaTableBuilder::from_url(table_url)?
        .build()?
        .create()
        .with_columns([
            StructField::nullable("Company Very Short", DataType::STRING),
            StructField::nullable("Super Name", DataType::STRING),
            StructField::nullable("seats", DataType::INTEGER),
        ])
        .with_configuration([("delta.columnMapping.mode", Some("name"))])
        .await?;
    let before = table.snapshot()?.schema();
    assert!(table.snapshot()?.metadata().partition_columns().is_empty());

    // Write 1: append to the unpartitioned table.
    let table = table
        .write(vec![RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("Company Very Short", ArrowDataType::Utf8, true),
                Field::new("Super Name", ArrowDataType::Utf8, true),
                Field::new("seats", ArrowDataType::Int32, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["BMS", "BMS", "BME"])),
                Arc::new(StringArray::from(vec![
                    "Anthony Johnson",
                    "Nathan Bennett",
                    "Timothy Lamb",
                ])),
                Arc::new(Int32Array::from(vec![10, 4, 7])),
            ],
        )?])
        .await?;
    assert!(table.snapshot()?.metadata().partition_columns().is_empty());

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-----------------+-------+",
            "| Company Very Short | Super Name      | seats |",
            "+--------------------+-----------------+-------+",
            "| BME                | Timothy Lamb    | 7     |",
            "| BMS                | Anthony Johnson | 10    |",
            "| BMS                | Nathan Bennett  | 4     |",
            "+--------------------+-----------------+-------+",
        ],
        &batches
    };

    // Write 2: schema overwrite adds `region` and makes it the partition column. Partitioning
    // changes are only allowed on a full overwrite, so the batch carries the whole data set.
    let full_data = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Company Very Short", ArrowDataType::Utf8, true),
            Field::new("Super Name", ArrowDataType::Utf8, true),
            Field::new("seats", ArrowDataType::Int32, true),
            Field::new("region", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["BMS", "BMS", "BME", "BMS"])),
            Arc::new(StringArray::from(vec![
                "Anthony Johnson",
                "Nathan Bennett",
                "Timothy Lamb",
                "New Customer",
            ])),
            Arc::new(Int32Array::from(vec![10, 4, 7, 1])),
            Arc::new(StringArray::from(vec!["EU", "US", "US", "EU"])),
        ],
    )?;
    let table = table
        .write(vec![full_data.clone()])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .with_partition_columns(["region"])
        .await?;

    assert_eq!(
        table.snapshot()?.metadata().partition_columns(),
        &["region"]
    );
    let schema = table.snapshot()?.schema();
    for name in ["Company Very Short", "Super Name", "seats"] {
        assert_eq!(schema.field(name), before.field(name));
    }
    assert_eq!(
        schema
            .field("region")
            .and_then(StructField::column_mapping_id),
        Some(4)
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-----------------+-------+--------+",
            "| Company Very Short | Super Name      | seats | region |",
            "+--------------------+-----------------+-------+--------+",
            "| BME                | Timothy Lamb    | 7     | US     |",
            "| BMS                | Anthony Johnson | 10    | EU     |",
            "| BMS                | Nathan Bennett  | 4     | US     |",
            "| BMS                | New Customer    | 1     | EU     |",
            "+--------------------+-----------------+-------+--------+",
        ],
        &batches
    };

    // Write 3: overwrite again, moving the partitioning from `region` to `Company Very Short`.
    let table = table
        .write(vec![full_data])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .with_partition_columns(["Company Very Short"])
        .await?;

    assert_eq!(
        table.snapshot()?.metadata().partition_columns(),
        &["Company Very Short"]
    );
    let schema = table.snapshot()?.schema();
    for name in ["Company Very Short", "Super Name", "seats"] {
        assert_eq!(schema.field(name), before.field(name));
    }
    assert_eq!(
        schema
            .field("region")
            .and_then(StructField::column_mapping_id),
        Some(4)
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-----------------+-------+--------+",
            "| Company Very Short | Super Name      | seats | region |",
            "+--------------------+-----------------+-------+--------+",
            "| BME                | Timothy Lamb    | 7     | US     |",
            "| BMS                | Anthony Johnson | 10    | EU     |",
            "| BMS                | Nathan Bennett  | 4     | US     |",
            "| BMS                | New Customer    | 1     | EU     |",
            "+--------------------+-----------------+-------+--------+",
        ],
        &batches
    };

    Ok(())
}

#[cfg(feature = "datafusion")]
fn assert_partition_mismatch(err: &DeltaTableError) {
    assert!(
        err.to_string()
            .contains("Specified table partitioning does not match table partitioning"),
        "expected a partition mismatch rejection, got: {err}"
    );
}

/// Reopens the table and asserts that it is still exactly the partitioned base state: same
/// version, partition columns, schema, data files and rows.
#[cfg(feature = "datafusion")]
async fn assert_partitioned_base_state(
    table_url: &Url,
    table_path: &Path,
    version: deltalake_core::kernel::Version,
    schema: &deltalake_core::kernel::SchemaRef,
    files: &BTreeSet<PathBuf>,
) -> TestResult {
    let table = open_table(table_url.clone()).await?;
    assert_eq!(
        table.snapshot()?.version(),
        version,
        "a rejected write must not commit"
    );
    assert_eq!(
        table.snapshot()?.metadata().partition_columns(),
        &["region"]
    );
    assert_eq!(
        &table.snapshot()?.schema(),
        schema,
        "a rejected write must not change the schema"
    );
    assert_eq!(
        &collect_data_files(table_path)?,
        files,
        "a rejected write must not write data files"
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-----------------+-------+--------+",
            "| Company Very Short | Super Name      | seats | region |",
            "+--------------------+-----------------+-------+--------+",
            "| BME                | Timothy Lamb    | 7     | US     |",
            "| BMS                | Anthony Johnson | 10    | EU     |",
            "| BMS                | Nathan Bennett  | 4     | US     |",
            "+--------------------+-----------------+-------+--------+",
        ],
        &batches
    };
    Ok(())
}

/// A non-overwrite write that tries to change the partition columns is rejected before anything
/// is committed, whether or not it also evolves the schema. After each rejection the table keeps
/// its version, partitioning, schema, data files and rows, and a later valid append with schema
/// merge still succeeds.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_append_partition_change_is_rejected_without_side_effects() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use deltalake_core::operations::write::SchemaMode;
    use deltalake_core::protocol::SaveMode;

    let temp_dir = tempfile::tempdir()?;
    let table_path = temp_dir.path().join("append_partition_change_cm");
    let table_url = Url::from_directory_path(&table_path).unwrap();
    let table = deltalake_core::DeltaTableBuilder::from_url(table_url.clone())?
        .build()?
        .create()
        .with_columns([
            StructField::nullable("Company Very Short", DataType::STRING),
            StructField::nullable("Super Name", DataType::STRING),
            StructField::nullable("seats", DataType::INTEGER),
            StructField::nullable("region", DataType::STRING),
        ])
        .with_partition_columns(["region"])
        .with_configuration([("delta.columnMapping.mode", Some("name"))])
        .await?;

    let base = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Company Very Short", ArrowDataType::Utf8, true),
            Field::new("Super Name", ArrowDataType::Utf8, true),
            Field::new("seats", ArrowDataType::Int32, true),
            Field::new("region", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["BMS", "BMS", "BME"])),
            Arc::new(StringArray::from(vec![
                "Anthony Johnson",
                "Nathan Bennett",
                "Timothy Lamb",
            ])),
            Arc::new(Int32Array::from(vec![10, 4, 7])),
            Arc::new(StringArray::from(vec!["EU", "US", "US"])),
        ],
    )?;
    let table = table.write(vec![base.clone()]).await?;
    assert_eq!(
        table.snapshot()?.metadata().partition_columns(),
        &["region"]
    );

    let version = table.snapshot()?.version();
    let schema = table.snapshot()?.schema();
    let files = collect_data_files(&table_path)?;
    assert_partitioned_base_state(&table_url, &table_path, version, &schema, &files).await?;

    // Batch with a new `extra` column and one new row, used by the schema-evolving attempt and by
    // the final valid append.
    let new_customer = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Company Very Short", ArrowDataType::Utf8, true),
            Field::new("Super Name", ArrowDataType::Utf8, true),
            Field::new("seats", ArrowDataType::Int32, true),
            Field::new("region", ArrowDataType::Utf8, true),
            Field::new("extra", ArrowDataType::Int32, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["BMS"])),
            Arc::new(StringArray::from(vec!["New Customer"])),
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["EU"])),
            Arc::new(Int32Array::from(vec![5])),
        ],
    )?;

    // Attempt 1: append with schema merge that adds `extra` and changes the partitioning.
    let table = open_table(table_url.clone()).await?;
    let err = table
        .write(vec![new_customer.clone()])
        .with_save_mode(SaveMode::Append)
        .with_schema_mode(SchemaMode::Merge)
        .with_partition_columns(["Company Very Short"])
        .await
        .expect_err("append with schema merge must not change partition columns");
    assert_partition_mismatch(&err);
    assert_partitioned_base_state(&table_url, &table_path, version, &schema, &files).await?;

    // Attempt 2: plain append that changes the partitioning.
    let table = open_table(table_url.clone()).await?;
    let err = table
        .write(vec![base.clone()])
        .with_save_mode(SaveMode::Append)
        .with_partition_columns(["Company Very Short"])
        .await
        .expect_err("append must not change partition columns");
    assert_partition_mismatch(&err);
    assert_partitioned_base_state(&table_url, &table_path, version, &schema, &files).await?;

    // Attempt 3: plain append that drops all partitioning.
    let table = open_table(table_url.clone()).await?;
    let err = table
        .write(vec![base.clone()])
        .with_save_mode(SaveMode::Append)
        .with_partition_columns(std::iter::empty::<&str>())
        .await
        .expect_err("append must not remove partition columns");
    assert_partition_mismatch(&err);
    assert_partitioned_base_state(&table_url, &table_path, version, &schema, &files).await?;

    // The table is still usable: a valid append with schema merge, keeping `region` as the
    // partition column, commits and reads back in full.
    let table = open_table(table_url.clone()).await?;
    let table = table
        .write(vec![new_customer])
        .with_save_mode(SaveMode::Append)
        .with_schema_mode(SchemaMode::Merge)
        .with_partition_columns(["region"])
        .await?;
    assert_eq!(
        table.snapshot()?.metadata().partition_columns(),
        &["region"]
    );
    assert_eq!(table.snapshot()?.schema().fields().count(), 5);

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-----------------+-------+--------+-------+",
            "| Company Very Short | Super Name      | seats | region | extra |",
            "+--------------------+-----------------+-------+--------+-------+",
            "| BME                | Timothy Lamb    | 7     | US     |       |",
            "| BMS                | Anthony Johnson | 10    | EU     |       |",
            "| BMS                | Nathan Bennett  | 4     | US     |       |",
            "| BMS                | New Customer    | 1     | EU     | 5     |",
            "+--------------------+-----------------+-------+--------+-------+",
        ],
        &batches
    };

    Ok(())
}

/// A schema overwrite with other columns keeps the id and physical name of the column that
/// stays and gives the added column a new id.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_schema_overwrite_changes_columns() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use deltalake_core::operations::write::SchemaMode;
    use deltalake_core::protocol::SaveMode;

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let before = table.snapshot()?.schema();

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Company Very Short", ArrowDataType::Utf8, true),
            Field::new("extra", ArrowDataType::Int32, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["BMS"])),
            Arc::new(Int32Array::from(vec![1])),
        ],
    )?;
    let table = table
        .write(vec![batch])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .await?;

    let snapshot = table.snapshot()?;
    let schema = snapshot.schema();
    assert_eq!(
        schema.field("Company Very Short"),
        before.field("Company Very Short")
    );
    assert!(schema.field("Super Name").is_none());
    assert_eq!(
        schema
            .field("extra")
            .and_then(StructField::column_mapping_id),
        Some(3)
    );
    assert_eq!(
        snapshot
            .metadata()
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .map(String::as_str),
        Some("3")
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+-------+",
            "| Company Very Short | extra |",
            "+--------------------+-------+",
            "| BMS                | 1     |",
            "+--------------------+-------+",
        ],
        &batches
    };

    Ok(())
}

/// A schema overwrite with a predicate keeps the files the predicate does not match, so a column
/// with a new type keeps its id and physical name and those files stay readable.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_schema_overwrite_with_predicate_keeps_columns() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use datafusion::prelude::{col, lit};
    use deltalake_core::operations::write::SchemaMode;
    use deltalake_core::protocol::SaveMode;

    fn batch(id: &str, value: ArrayRef) -> TestResult<RecordBatch> {
        let schema = Schema::new(vec![
            Field::new("id", ArrowDataType::Utf8, true),
            Field::new("value", value.data_type().clone(), true),
        ]);
        Ok(RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringArray::from(vec![id])), value],
        )?)
    }

    let table = DeltaTable::new_in_memory()
        .create()
        .with_columns([
            StructField::nullable("id", DataType::STRING),
            StructField::nullable("value", DataType::INTEGER),
        ])
        .with_configuration([("delta.columnMapping.mode", Some("name"))])
        .await?;
    let table = table
        .write(vec![batch("A", Arc::new(Int32Array::from(vec![1])))?])
        .await?;
    let table = table
        .write(vec![batch("B", Arc::new(Int32Array::from(vec![2])))?])
        .await?;
    let before = table.snapshot()?.schema();

    let table = table
        .write(vec![batch("A", Arc::new(Int64Array::from(vec![10])))?])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .with_replace_where(col("id").eq(lit("A")))
        .await?;

    let schema = table.snapshot()?.schema();
    let value = schema.field("value").ok_or("value field is missing")?;
    assert_eq!(value.data_type(), &DataType::LONG);
    assert_eq!(
        Some(value.metadata()),
        before.field("value").map(StructField::metadata)
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+----+-------+",
            "| id | value |",
            "+----+-------+",
            "| A  | 10    |",
            "| B  | 2     |",
            "+----+-------+",
        ],
        &batches
    };

    Ok(())
}

#[tokio::test]
async fn column_mapping_guardrails_legacy_writers_reject() -> TestResult {
    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let table_url = Url::from_directory_path(table_path.canonicalize()?).unwrap();
    let arrow_schema = table.snapshot()?.snapshot().arrow_schema();

    let err = RecordBatchWriter::for_table(&table)
        .expect_err("record batch writer should reject column-mapped tables");
    assert_unsupported_column_mapping_write(&err, "RecordBatchWriter");

    let err =
        RecordBatchWriter::try_new_checked(table_url.as_str(), arrow_schema.clone(), None, None)
            .await
            .expect_err("checked record batch writer should reject column-mapped tables");
    assert_unsupported_column_mapping_write(&err, "RecordBatchWriter");

    let err =
        JsonWriter::for_table(&table).expect_err("json writer should reject column-mapped tables");
    assert_unsupported_column_mapping_write(&err, "JsonWriter");

    let err = JsonWriter::try_new(table_url, arrow_schema, None, None)
        .await
        .expect_err("json writer by URI should reject column-mapped tables");
    assert_unsupported_column_mapping_write(&err, "JsonWriter");

    Ok(())
}

/// UPDATE rewrites a column-mapped table and the change reads back under the logical schema.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_update_roundtrip() -> TestResult {
    use datafusion::prelude::lit;

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let (table, _metrics) = table
        .update()
        .with_update("Super Name", lit("Updated"))
        .await?;

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------+",
            "| Company Very Short | Super Name |",
            "+--------------------+------------+",
            "| BME                | Updated    |",
            "| BMS                | Updated    |",
            "| BMS                | Updated    |",
            "| BMS                | Updated    |",
            "| BMS                | Updated    |",
            "+--------------------+------------+",
        ],
        &batches
    };

    Ok(())
}

/// DELETE removes matching rows from a column-mapped table.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_delete_roundtrip() -> TestResult {
    use datafusion::prelude::{col, lit};

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let (table, _metrics) = table
        .delete()
        .with_predicate(col("Super Name").eq(lit("Timothy Lamb")))
        .await?;

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------------------+",
            "| Company Very Short | Super Name             |",
            "+--------------------+------------------------+",
            "| BMS                | Anthony Johnson        |",
            "| BMS                | Mr. Daniel Ferguson MD |",
            "| BMS                | Nathan Bennett         |",
            "| BMS                | Stephanie Mcgrath      |",
            "+--------------------+------------------------+",
        ],
        &batches
    };

    Ok(())
}

/// MERGE inserts a not-matched row into a column-mapped table.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_merge_roundtrip() -> TestResult {
    use datafusion::common::Column;
    use datafusion::logical_expr::Expr;
    use datafusion::prelude::SessionContext;

    // Build qualified column refs explicitly so the spaces in the column names don't trip up
    // identifier parsing.
    let target_name = Expr::Column(Column::new(Some("target"), "Super Name"));
    let source_name = Expr::Column(Column::new(Some("source"), "Super Name"));
    let source_company = Expr::Column(Column::new(Some("source"), "Company Very Short"));
    let source_super = Expr::Column(Column::new(Some("source"), "Super Name"));

    let (_temp_dir, _table_path, table) = copied_column_mapping_table().await?;
    let ctx = SessionContext::new();
    let source = ctx.read_batch(column_mapping_batch())?;

    let (table, _metrics) = table
        .merge(source, target_name.eq(source_name))
        .with_source_alias("source")
        .with_target_alias("target")
        .when_not_matched_insert(|insert| {
            insert
                .set("Company Very Short", source_company)
                .set("Super Name", source_super)
        })?
        .await?;

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------------------+",
            "| Company Very Short | Super Name             |",
            "+--------------------+------------------------+",
            "| BME                | Timothy Lamb           |",
            "| BMS                | Anthony Johnson        |",
            "| BMS                | Mr. Daniel Ferguson MD |",
            "| BMS                | Nathan Bennett         |",
            "| BMS                | New Customer           |",
            "| BMS                | Stephanie Mcgrath      |",
            "+--------------------+------------------------+",
        ],
        &batches
    };

    Ok(())
}

/// OPTIMIZE compacts and Z-orders a column-mapped table: the rewritten files carry the physical
/// column names and partition keys, and the data reads back unchanged.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_optimize_roundtrip() -> TestResult {
    use deltalake_core::operations::optimize::OptimizeType;
    use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    for optimize_type in [
        OptimizeType::Compact,
        OptimizeType::ZOrder(vec!["Super Name".to_string()]),
    ] {
        let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
        let table = table.write(vec![column_mapping_batch()]).await?;
        let table = table.write(vec![column_mapping_batch()]).await?;
        let expected = read_all(&table).await?;
        let before = collect_data_files(&table_path)?;

        let (table, metrics) = table.optimize().with_type(optimize_type).await?;
        assert!(metrics.num_files_added > 0 && metrics.num_files_removed > 1);

        // The rewritten files hold the physical column names, and their partition values too
        let after = collect_data_files(&table_path)?;
        let new_files: Vec<_> = after
            .difference(&before)
            .filter(|p| p.extension().is_some_and(|ext| ext == "parquet"))
            .collect();
        assert!(!new_files.is_empty());
        for file in new_files {
            let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(
                table_path.join(file),
            )?)?;
            for field in reader.schema().fields() {
                assert!(
                    field.name().starts_with("col-"),
                    "expected a physical column name, got {}",
                    field.name()
                );
            }
        }
        let commit =
            std::fs::read_to_string(table_path.join("_delta_log/00000000000000000003.json"))?;
        assert!(commit.contains(PHYSICAL_PARTITION_NAME), "commit: {commit}");

        // The rows are the same, whatever their order
        let rows = |batches: &[arrow_array::RecordBatch]| {
            let mut rows: Vec<String> =
                datafusion::arrow::util::pretty::pretty_format_batches(batches)
                    .unwrap()
                    .to_string()
                    .lines()
                    .map(str::to_string)
                    .collect();
            rows.sort();
            rows
        };
        assert_eq!(rows(&expected), rows(&read_all(&table).await?));
    }

    Ok(())
}

/// ADD COLUMN only commits metadata: the existing files read back with the new column as null.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_add_column_roundtrip() -> TestResult {
    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let before = collect_data_files(&table_path)?;

    let table = table
        .add_columns()
        .with_fields([StructField::nullable("new_col", DataType::STRING)])
        .await?;
    assert_eq!(before, collect_data_files(&table_path)?);

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------------------+---------+",
            "| Company Very Short | Super Name             | new_col |",
            "+--------------------+------------------------+---------+",
            "| BME                | Timothy Lamb           |         |",
            "| BMS                | Anthony Johnson        |         |",
            "| BMS                | Mr. Daniel Ferguson MD |         |",
            "| BMS                | Nathan Bennett         |         |",
            "| BMS                | Stephanie Mcgrath      |         |",
            "+--------------------+------------------------+---------+",
        ],
        &batches
    };

    Ok(())
}

/// Enabling column mapping on a table with data rewrites no data file. The rows written before
/// the change stay readable, and each kind of later commit gives the correct rows.
#[cfg(feature = "datafusion")]
#[rstest::rstest]
#[case::append("append", &["1 a Amsterdam", "2 b Berlin", "3 c Cairo"])]
#[case::update("update", &["2 b Berlin", "10 a Amsterdam"])]
#[case::delete("delete", &["2 b Berlin"])]
#[case::checkpoint("checkpoint", &["1 a Amsterdam", "2 b Berlin"])]
#[tokio::test]
async fn column_mapping_enable_on_existing_table_roundtrip(
    #[case] operation: &str,
    #[case] expected: &[&str],
) -> TestResult {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::{Int32Array, RecordBatch, StringArray, StructArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Fields, Schema};
    use datafusion::prelude::SessionContext;

    fn batch(ids: &[i32], parts: &[&str], cities: &[&str]) -> RecordBatch {
        let info_fields = Fields::from(vec![Field::new("city", ArrowDataType::Utf8, true)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("part", ArrowDataType::Utf8, true),
            Field::new("info", ArrowDataType::Struct(info_fields.clone()), true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(StringArray::from(parts.to_vec())),
                Arc::new(StructArray::new(
                    info_fields,
                    vec![Arc::new(StringArray::from(cities.to_vec()))],
                    None,
                )),
            ],
        )
        .unwrap()
    }

    /// Returns each row that matches `filter` as "id part city", in the order of `id`.
    async fn rows(table: &DeltaTable, filter: &str) -> TestResult<Vec<String>> {
        let ctx = SessionContext::new();
        ctx.register_table("t", table.table_provider().await?)?;
        let row = "arrow_cast(concat(id, ' ', part, ' ', info['city']), 'Utf8')";
        let sql = format!("SELECT {row} FROM t WHERE {filter} ORDER BY id");
        let batches = ctx.sql(&sql).await?.collect().await?;
        Ok(batches
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter().flatten())
            .map(str::to_string)
            .collect())
    }

    let temp_dir = tempfile::tempdir()?;
    let table_path = temp_dir.path().join("table");
    let table_url = Url::from_directory_path(&table_path).unwrap();
    let table = deltalake_core::DeltaTableBuilder::from_url(table_url.clone())?
        .build()?
        .write(vec![batch(&[1, 2], &["a", "b"], &["Amsterdam", "Berlin"])])
        .with_partition_columns(["part"])
        .await?;
    let before = collect_data_files(&table_path)?;

    let table = table
        .set_tbl_properties()
        .with_properties(HashMap::from([(
            "delta.columnMapping.mode".to_string(),
            "name".to_string(),
        )]))
        .await?;
    assert_eq!(before, collect_data_files(&table_path)?);
    // A row written before the change is found through its partition value, its statistics,
    // and its nested field.
    assert_eq!(
        rows(&table, "part = 'a' AND id = 1").await?,
        ["1 a Amsterdam"]
    );

    let table = match operation {
        "append" => table.write(vec![batch(&[3], &["c"], &["Cairo"])]).await?,
        "update" => {
            let update = table.update().with_predicate("id = 1");
            update.with_update("id", "10").await?.0
        }
        "delete" => table.delete().with_predicate("id = 1").await?.0,
        "checkpoint" => {
            deltalake_core::checkpoints::create_checkpoint(&table).await?;
            table
        }
        _ => unreachable!(),
    };
    assert_eq!(rows(&table, "true").await?, expected);
    // A table loaded from the log reads the same rows.
    assert_eq!(rows(&open_table(table_url).await?, "true").await?, expected);

    Ok(())
}

#[tokio::test]
async fn column_mapping_create_assigns_metadata() -> TestResult {
    let table = DeltaTable::new_in_memory()
        .create()
        .with_columns(simple_fields())
        .with_configuration([("delta.columnMapping.mode", Some("name"))])
        .await?;

    let snapshot = table.snapshot()?;
    assert_eq!(snapshot.protocol().min_reader_version(), 2);
    assert_eq!(snapshot.protocol().min_writer_version(), 5);

    let config = snapshot.metadata().configuration();
    assert_eq!(
        config.get("delta.columnMapping.mode").map(String::as_str),
        Some("name")
    );
    assert_eq!(
        config
            .get("delta.columnMapping.maxColumnId")
            .map(String::as_str),
        Some("1")
    );

    let schema = snapshot.schema();
    let field = schema
        .fields()
        .find(|f| f.name() == "id")
        .expect("id field exists");
    assert_eq!(
        field
            .metadata()
            .get(ColumnMetadataKey::ColumnMappingId.as_ref()),
        Some(&MetadataValue::Number(1))
    );
    match field
        .metadata()
        .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
    {
        Some(MetadataValue::String(name)) => assert!(
            name.starts_with("col-"),
            "physical name should be a generated col-<uuid>, got: {name}"
        ),
        other => panic!("expected a physicalName string, got: {other:?}"),
    }

    Ok(())
}

/// Create, write and read wit delta-rs round trip
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_create_write_read_roundtrip() -> TestResult {
    use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    for mode in ["name", "id"] {
        // Create on disk so the physical Parquet layout can be inspected directly.
        let temp_dir = tempfile::tempdir()?;
        let table_path = temp_dir.path().join("created_cm_table");
        let table_url = Url::from_directory_path(&table_path).unwrap();
        let table = deltalake_core::DeltaTableBuilder::from_url(table_url)?
            .build()?
            .create()
            .with_columns([
                StructField::nullable("Company Very Short", DataType::STRING),
                StructField::nullable("Super Name", DataType::STRING),
            ])
            .with_configuration([("delta.columnMapping.mode", Some(mode))])
            .await?;

        let table = table.write(vec![column_mapping_batch()]).await?;

        // The data is stored on disk under the physical `col-<uuid>` names, never the logical ones.
        let data_files = collect_data_files(&table_path)?;
        let parquet_rel = data_files
            .iter()
            .find(|p| p.extension().is_some_and(|ext| ext == "parquet"))
            .expect("a parquet data file was written");
        let on_disk_columns: Vec<String> = ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(table_path.join(parquet_rel))?,
        )?
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().to_string())
        .collect();
        // The on-disk parquet columns are exactly the physical names the create assigned
        let snapshot = table.snapshot()?;
        let schema = snapshot.schema();
        let physical_names: Vec<String> = schema
            .fields()
            .map(|field| {
                match field
                    .metadata()
                    .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
                {
                    Some(MetadataValue::String(name)) => name.clone(),
                    other => panic!(
                        "[{mode} mode] field '{}' lacks a physicalName annotation, got: {other:?}",
                        field.name()
                    ),
                }
            })
            .collect();
        assert_eq!(
            on_disk_columns, physical_names,
            "[{mode} mode] on-disk parquet columns must be exactly the assigned physical names"
        );

        // ...yet the data reads back under the logical schema.
        let batches = read_all(&table).await?;
        assert_batches_sorted_eq! {
            [
                "+--------------------+--------------+",
                "| Company Very Short | Super Name   |",
                "+--------------------+--------------+",
                "| BMS                | New Customer |",
                "+--------------------+--------------+",
            ],
            &batches
        };
    }

    Ok(())
}

#[tokio::test]
async fn column_mapping_guardrails_add_feature_still_allows_column_mapping() -> TestResult {
    simple_table()
        .await?
        .add_feature()
        .with_feature(TableFeatures::ColumnMapping)
        .with_allow_protocol_versions_increase(true)
        .await?;

    Ok(())
}

/// Writing change data to a column-mapped table is correct: the `_change_data` files use physical
/// column names, and a column-mapping-aware reader (here kernel's `TableChanges`) resolves them
/// back to the logical schema. This is the round-trip delta-rs's own (CM-unaware) `load_cdf`
/// cannot yet do — proving the write side is spec-correct independent of that reader gap.
#[cfg(feature = "datafusion")]
#[tokio::test(flavor = "multi_thread")]
async fn column_mapping_cdf_write_is_kernel_readable() -> TestResult {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use datafusion::prelude::{col, lit};
    use delta_kernel::committer::FileSystemCommitter;
    use delta_kernel::engine::arrow_data::ArrowEngineData;
    use delta_kernel::object_store::DynObjectStore;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::schema::{DataType as KernelDataType, StructField, StructType};
    use delta_kernel::table_changes::TableChanges;
    use delta_kernel::transaction::create_table::create_table;
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;

    // 1. Create a name-mode column-mapped table with CDF enabled (via kernel, which assigns the
    //    physical names/ids; delta-rs can't create CM tables yet).
    let tmp = tempfile::tempdir()?;
    let table_url = Url::from_directory_path(tmp.path()).unwrap();
    let store: Arc<DynObjectStore> = Arc::new(LocalFileSystem::new());
    let engine = Arc::new(
        DefaultEngineBuilder::new(store)
            .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
                tokio::runtime::Handle::current(),
            )))
            .build(),
    );
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", KernelDataType::INTEGER),
        StructField::nullable("value", KernelDataType::STRING),
    ])?);
    let _ = create_table(table_url.as_str(), schema, "delta-rs-test/1.0", true)
        .with_table_properties([
            ("delta.columnMapping.mode", "name"),
            ("delta.enableChangeDataFeed", "true"),
        ])
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?;

    // 2. Append two rows, then delete one — through delta-rs's column-mapping write path.
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowDataType::Int32, true),
        Field::new("value", ArrowDataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )?;
    let table = open_table(table_url.clone()).await?;
    let table = table.write(vec![batch]).await?;
    let (_table, _metrics) = table.delete().with_predicate(col("id").eq(lit(2))).await?;

    // 3. Read the change feed back via kernel (column-mapping aware) and assert the delete event
    //    surfaces under the LOGICAL schema with the correct value — proving physical->logical
    //    resolution of the physically-named _change_data file.
    let table_changes = TableChanges::try_new(table_url, engine.as_ref(), 0, None)?;
    let scan = table_changes.into_scan_builder().build()?;

    // Collect the deterministic change-feed columns (the feed also carries a non-deterministic
    // `_commit_timestamp`). Reading `id`/`value` by their LOGICAL names proves physical->logical
    // resolution of the physically-named files.
    let mut changes: Vec<(String, i32, String)> = Vec::new();
    for result in scan.execute(engine.clone())? {
        let batch: RecordBatch = ArrowEngineData::try_from_engine_data(result?)?.into();
        let change_type = arrow::compute::cast(
            batch.column_by_name("_change_type").unwrap(),
            &ArrowDataType::Utf8,
        )?;
        let change_type = change_type.as_string::<i32>();
        let ids = arrow::compute::cast(batch.column_by_name("id").unwrap(), &ArrowDataType::Int32)?;
        let ids = ids.as_primitive::<Int32Type>();
        let values =
            arrow::compute::cast(batch.column_by_name("value").unwrap(), &ArrowDataType::Utf8)?;
        let values = values.as_string::<i32>();
        for i in 0..batch.num_rows() {
            changes.push((
                change_type.value(i).to_string(),
                ids.value(i),
                values.value(i).to_string(),
            ));
        }
    }
    changes.sort();

    // The original insert of (1,'a'),(2,'b') and the delete of (2,'b').
    assert_eq!(
        changes,
        vec![
            ("delete".to_string(), 2, "b".to_string()),
            ("insert".to_string(), 1, "a".to_string()),
            ("insert".to_string(), 2, "b".to_string()),
        ]
    );

    Ok(())
}

/// Create an empty column-mapped table (schema: `id INT, value STRING`) via kernel `create_table`,
/// applying `properties` (which must include `delta.columnMapping.mode`). delta-rs can't create CM
/// tables yet, so this is how the round-trip tests obtain one to write against.
#[cfg(feature = "datafusion")]
async fn create_kernel_cm_table(properties: &[(&str, &str)]) -> TestResult<(TempDir, Url)> {
    use std::sync::Arc;

    use delta_kernel::committer::FileSystemCommitter;
    use delta_kernel::object_store::DynObjectStore;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::schema::{DataType as KernelDataType, StructField, StructType};
    use delta_kernel::transaction::create_table::create_table;
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;

    let tmp = tempfile::tempdir()?;
    let url = Url::from_directory_path(tmp.path()).unwrap();
    let store: Arc<DynObjectStore> = Arc::new(LocalFileSystem::new());
    let engine = DefaultEngineBuilder::new(store)
        .with_task_executor(Arc::new(TokioMultiThreadExecutor::new(
            tokio::runtime::Handle::current(),
        )))
        .build();
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", KernelDataType::INTEGER),
        StructField::nullable("value", KernelDataType::STRING),
    ])?);
    let _ = create_table(url.as_str(), schema, "delta-rs-test/1.0", true)
        .with_table_properties(properties.iter().copied())
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?;
    Ok((tmp, url))
}

/// A DataFusion `INSERT INTO` (the `DeltaDataSink` write path) must write physical column names on
/// a column-mapped table, so the inserted rows round-trip. Currently FAILS: `DeltaDataSink` builds
/// its `WriterConfig` from the logical schema and never applies the column-mapping rewrite, so the
/// rows are written under logical names and a column-mapping-aware scan reads them back as nulls.
#[cfg(feature = "datafusion")]
#[tokio::test(flavor = "multi_thread")]
async fn column_mapping_datafusion_insert_roundtrips() -> TestResult {
    use datafusion::prelude::SessionContext;

    let (_tmp, url) = create_kernel_cm_table(&[("delta.columnMapping.mode", "name")]).await?;

    let table = open_table(url.clone()).await?;
    let ctx = SessionContext::new();
    ctx.register_table("t", table.table_provider().await?)?;
    ctx.sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')")
        .await?
        .collect()
        .await?;

    // Reopen so the scan sees the committed insert, then read it back through the CM-aware path.
    let table = open_table(url).await?;
    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+----+-------+",
            "| id | value |",
            "+----+-------+",
            "| 1  | x     |",
            "| 2  | y     |",
            "+----+-------+",
        ],
        &batches
    };

    Ok(())
}

/// A merge with schema evolution adds the new column under a new id and physical name: the file
/// it does not rewrite reads the column back as null, the updated and inserted rows keep their
/// value.
#[cfg(feature = "datafusion")]
#[tokio::test(flavor = "multi_thread")]
async fn column_mapping_merge_schema_evolution_roundtrip() -> TestResult {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use datafusion::prelude::{SessionContext, col};

    let (_tmp, url) = create_kernel_cm_table(&[("delta.columnMapping.mode", "name")]).await?;
    let mut table = open_table(url).await?;

    let table_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowDataType::Int32, true),
        Field::new("value", ArrowDataType::Utf8, true),
    ]));
    // One file per row, so that the merge leaves the file of id 1 as it is.
    for (id, value) in [(1, "a"), (2, "b")] {
        let batch = RecordBatch::try_new(
            table_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![id])),
                Arc::new(StringArray::from(vec![value])),
            ],
        )?;
        table = table.write(vec![batch]).await?;
    }
    let before = table.snapshot()?.schema();

    let source_batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("value", ArrowDataType::Utf8, true),
            Field::new("extra", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![2, 3])),
            Arc::new(StringArray::from(vec!["x", "y"])),
            Arc::new(StringArray::from(vec!["updated", "inserted"])),
        ],
    )?;
    let source = SessionContext::new().read_batch(source_batch)?;

    let (table, _metrics) = table
        .merge(source, col("target.id").eq(col("source.id")))
        .with_source_alias("source")
        .with_target_alias("target")
        .with_merge_schema(true)
        .when_matched_update(|update| {
            update
                .update("value", col("source.value"))
                .update("extra", col("source.extra"))
        })?
        .when_not_matched_insert(|insert| {
            insert
                .set("id", col("source.id"))
                .set("value", col("source.value"))
                .set("extra", col("source.extra"))
        })?
        .await?;

    let snapshot = table.snapshot()?;
    let schema = snapshot.schema();
    for name in ["id", "value"] {
        assert_eq!(schema.field(name), before.field(name));
    }
    assert_eq!(
        schema
            .field("extra")
            .and_then(StructField::column_mapping_id),
        Some(3)
    );
    assert_eq!(
        snapshot
            .metadata()
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .map(String::as_str),
        Some("3")
    );

    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+----+-------+----------+",
            "| id | value | extra    |",
            "+----+-------+----------+",
            "| 1  | a     |          |",
            "| 2  | x     | updated  |",
            "| 3  | y     | inserted |",
            "+----+-------+----------+",
        ],
        &batches
    };

    Ok(())
}

/// DataFusion `INSERT INTO` a *string-partitioned* column-mapped table (the fixture is partitioned
/// by a String column under `name` mapping). Exercises the DataSink path where `read_schema()`
/// dict-encodes string partition columns while the stream is native — must still round-trip.
#[cfg(feature = "datafusion")]
#[tokio::test]
async fn column_mapping_datafusion_insert_into_partitioned() -> TestResult {
    use datafusion::prelude::SessionContext;

    let (_temp_dir, table_path, table) = copied_column_mapping_table().await?;
    let ctx = SessionContext::new();
    ctx.register_table("t", table.table_provider().await?)?;
    ctx.sql("INSERT INTO t VALUES ('BMS', 'Inserted Row')")
        .await?
        .collect()
        .await?;

    let table_url = Url::from_directory_path(table_path.canonicalize()?).unwrap();
    let table = open_table(table_url).await?;
    let batches = read_all(&table).await?;
    assert_batches_sorted_eq! {
        [
            "+--------------------+------------------------+",
            "| Company Very Short | Super Name             |",
            "+--------------------+------------------------+",
            "| BME                | Timothy Lamb           |",
            "| BMS                | Anthony Johnson        |",
            "| BMS                | Inserted Row           |",
            "| BMS                | Mr. Daniel Ferguson MD |",
            "| BMS                | Nathan Bennett         |",
            "| BMS                | Stephanie Mcgrath      |",
            "+--------------------+------------------------+",
        ],
        &batches
    };

    Ok(())
}
