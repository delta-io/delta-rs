use url::Url;

use crate::fs_common;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_null_partitions_from_checkpoint() {
    use deltalake_core::kernel::Add;
    use serde_json::json;
    use std::collections::HashMap;

    let mut table = fs_common::create_table_from_json(
        "../test/tests/data/read_null_partitions_from_checkpoint",
        json!({
            "type": "struct",
            "fields": [
                {"name":"id","type":"integer","metadata":{},"nullable":true},
                {"name":"color","type":"string","metadata":{},"nullable":true},
            ]
        }),
        vec!["color"],
        json!({}),
    )
    .await;

    let delta_log = table
        .table_url()
        .to_file_path()
        .expect("Failed to convert to file path")
        .join("_delta_log");

    let add = |partition: Option<String>| Add {
        partition_values: HashMap::from([("color".to_string(), partition)]),
        ..fs_common::add(0)
    };

    fs_common::commit_add(&mut table, &add(Some("red".to_string()))).await;
    fs_common::commit_add(&mut table, &add(None)).await;
    deltalake_core::checkpoints::create_checkpoint(&table)
        .await
        .unwrap();

    // remove 0 version log to explicitly show that metadata is read from cp
    std::fs::remove_file(delta_log.clone().join("00000000000000000000.json")).unwrap();

    let cp = delta_log
        .clone()
        .join("00000000000000000002.checkpoint.parquet");
    assert!(cp.exists());

    // verify that table loads from checkpoint and handles null partitions
    let table = deltalake_core::open_table(table.table_url().clone())
        .await
        .unwrap();
    assert_eq!(table.version(), Some(2));
}

#[cfg(feature = "datafusion")]
#[tokio::test]
async fn load_from_delta_8_0_table_with_special_partition() {
    use datafusion::physical_plan::SendableRecordBatchStream;
    use deltalake_core::DeltaTable;
    use futures::{StreamExt, future};

    let path = "../test/tests/data/delta-0.8.0-special-partition";
    let table = deltalake_core::open_table(
        Url::from_directory_path(std::fs::canonicalize(path).unwrap()).unwrap(),
    )
    .await
    .unwrap();

    let (_, stream): (DeltaTable, SendableRecordBatchStream) = table
        .scan_table()
        .with_columns(vec!["x", "y"])
        .await
        .unwrap();
    stream
        .for_each(|batch| {
            assert!(batch.is_ok());
            future::ready(())
        })
        .await;
}

#[cfg(feature = "datafusion")]
#[tokio::test]
async fn write_read_and_delete_hive_default_partition_literal_on_local_fs() {
    use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::prelude::SessionContext;
    use deltalake_core::{DeltaTable, NULL_PARTITION_VALUE_DATA_PATH, open_table};
    use futures::TryStreamExt;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("p", DataType::Utf8, true),
    ]));

    let collect_id_p = |batches: Vec<RecordBatch>| -> Vec<(i32, Option<String>)> {
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let ps =
                arrow::compute::cast(batch.column_by_name("p").unwrap(), &DataType::Utf8).unwrap();
            let ps = ps.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..batch.num_rows() {
                out.push((
                    ids.value(i),
                    (!ps.is_null(i)).then(|| ps.value(i).to_string()),
                ));
            }
        }
        out
    };

    let rows = [
        (1, Some("a")),
        (2, None),
        (3, Some(NULL_PARTITION_VALUE_DATA_PATH)),
        (4, Some("%5F_HIVE_DEFAULT_PARTITION__")),
    ];

    let tmp_dir = tempfile::tempdir().unwrap();
    let table_url = Url::from_directory_path(tmp_dir.path()).unwrap();

    let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
    let parts: Vec<Option<&str>> = rows.iter().map(|(_, p)| *p).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(parts)),
        ],
    )
    .unwrap();

    let table = DeltaTable::try_from_url(table_url.clone())
        .await
        .unwrap()
        .write(vec![batch])
        .with_partition_columns(["p"])
        .await
        .unwrap();

    let active_files: Vec<_> = table
        .get_active_add_actions_by_partitions(&[])
        .try_collect()
        .await
        .unwrap();
    assert_eq!(active_files.len(), 4);

    let by_partition: HashMap<Option<String>, String> = active_files
        .iter()
        .map(|f| (f.partition_values_map()["p"].clone(), f.path().into_owned()))
        .collect();
    assert_eq!(by_partition.len(), 4);
    let unique_paths: HashSet<&String> = by_partition.values().collect();
    assert_eq!(unique_paths.len(), 4);
    assert!(by_partition.contains_key(&Some("a".to_string())));
    assert!(by_partition.contains_key(&None));
    assert!(by_partition.contains_key(&Some(NULL_PARTITION_VALUE_DATA_PATH.to_string())));
    assert!(by_partition.contains_key(&Some("%5F_HIVE_DEFAULT_PARTITION__".to_string())));

    // Re-open from local disk to verify roundtrip through _delta_log + LocalFileSystem.
    let reopened = open_table(table_url).await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", reopened.table_provider().await.unwrap())
        .unwrap();

    let all_rows = collect_id_p(
        ctx.sql("SELECT id, p FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    assert_eq!(
        all_rows,
        vec![
            (1, Some("a".to_string())),
            (2, None),
            (3, Some(NULL_PARTITION_VALUE_DATA_PATH.to_string())),
            (4, Some("%5F_HIVE_DEFAULT_PARTITION__".to_string())),
        ]
    );

    let literal_rows = collect_id_p(
        ctx.sql("SELECT id, p FROM t WHERE p = '__HIVE_DEFAULT_PARTITION__'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    assert_eq!(
        literal_rows,
        vec![(3, Some(NULL_PARTITION_VALUE_DATA_PATH.to_string()))]
    );

    let null_rows = collect_id_p(
        ctx.sql("SELECT id, p FROM t WHERE p IS NULL")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    assert_eq!(null_rows, vec![(2, None)]);

    let escaped_rows = collect_id_p(
        ctx.sql("SELECT id, p FROM t WHERE p = '%5F_HIVE_DEFAULT_PARTITION__'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    assert_eq!(
        escaped_rows,
        vec![(4, Some("%5F_HIVE_DEFAULT_PARTITION__".to_string()))]
    );

    let (after_delete, _) = reopened
        .delete()
        .with_predicate("p = '__HIVE_DEFAULT_PARTITION__'")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", after_delete.table_provider().await.unwrap())
        .unwrap();
    let remaining = collect_id_p(
        ctx.sql("SELECT id, p FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    assert_eq!(
        remaining,
        vec![
            (1, Some("a".to_string())),
            (2, None),
            (4, Some("%5F_HIVE_DEFAULT_PARTITION__".to_string())),
        ]
    );
}
