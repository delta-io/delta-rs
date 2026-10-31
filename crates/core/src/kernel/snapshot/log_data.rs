use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::actions::{Metadata, Protocol};
use delta_kernel::engine::arrow_conversion::TryIntoKernel;
use delta_kernel::expressions::{Scalar, StructData};
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::table_properties::TableProperties;
use indexmap::IndexMap;

use super::super::scalars::ScalarExt;
use super::iterators::LogicalFileView;

pub(crate) trait PartitionsExt {
    fn hive_partition_path(&self) -> String;
}

impl PartitionsExt for IndexMap<String, Scalar> {
    fn hive_partition_path(&self) -> String {
        let sep = String::from('/');
        itertools::Itertools::intersperse(
            self.iter().map(|(k, v)| {
                let encoded = v.serialize_encoded();
                format!("{k}={encoded}")
            }),
            sep,
        )
        .collect()
    }
}

impl PartitionsExt for StructData {
    fn hive_partition_path(&self) -> String {
        let sep = String::from('/');
        itertools::Itertools::intersperse(
            self.fields().zip(self.values().iter()).map(|(k, v)| {
                let encoded = v.serialize_encoded();
                format!("{}={encoded}", k.name())
            }),
            sep,
        )
        .collect()
    }
}

impl<T: PartitionsExt> PartitionsExt for Arc<T> {
    fn hive_partition_path(&self) -> String {
        self.as_ref().hive_partition_path()
    }
}

/// Provides semanitc access to the log data.
///
/// This is a helper struct that provides access to the log data in a more semantic way
/// to avid the necessiity of knowing the exact layout of the underlying log data.
#[derive(Clone)]
pub struct LogDataHandler<'a> {
    data: &'a [RecordBatch],
    config: &'a TableConfiguration,
}

impl<'a> LogDataHandler<'a> {
    pub(crate) fn new(data: &'a [RecordBatch], config: &'a TableConfiguration) -> Self {
        Self { data, config }
    }

    pub(crate) fn table_configuration(&self) -> &'a TableConfiguration {
        self.config
    }

    pub(crate) fn table_properties(&self) -> &TableProperties {
        self.config.table_properties()
    }

    pub(crate) fn protocol(&self) -> &Protocol {
        self.config.protocol()
    }

    pub(crate) fn metadata(&self) -> &Metadata {
        self.config.metadata()
    }

    /// The number of files in the log data.
    /// Returns the total number of files represented across all underlying record batches.
    pub fn num_files(&self) -> usize {
        self.data.iter().map(|batch| batch.num_rows()).sum()
    }

    /// Iterate over each file as a [`LogicalFileView`] without materializing all of them at once.
    pub fn iter(&self) -> impl Iterator<Item = LogicalFileView> + '_ {
        self.data.iter().flat_map(|batch| {
            (0..batch.num_rows()).map(move |idx| LogicalFileView::new(batch.clone(), idx))
        })
    }
}

impl IntoIterator for LogDataHandler<'_> {
    type Item = LogicalFileView;
    type IntoIter = Box<dyn Iterator<Item = Self::Item>>;

    fn into_iter(self) -> Self::IntoIter {
        let owned = self.data.to_vec();
        Box::new(owned.into_iter().flat_map(|batch| {
            (0..batch.num_rows()).map(move |idx| LogicalFileView::new(batch.clone(), idx))
        }))
    }
}

#[cfg(feature = "datafusion")]
mod datafusion {
    use std::collections::HashSet;
    use std::sync::Arc;

    use ::datafusion::common::Column;
    use ::datafusion::common::scalar::ScalarValue;
    use ::datafusion::physical_optimizer::pruning::PruningStatistics;
    use arrow::compute::concat;
    use arrow_array::{Array, Float32Array, Float64Array, StringArray};
    use arrow_array::{ArrayRef, BooleanArray, UInt64Array};
    use arrow_schema::DataType as ArrowDataType;
    use delta_kernel::EvaluationHandler;
    use delta_kernel::expressions::Expression;
    use delta_kernel::schema::{DataType, PrimitiveType};
    use itertools::Itertools;

    use super::*;
    use crate::kernel::arrow::engine_ext::ExpressionEvaluatorExt as _;
    use crate::{DeltaResult, DeltaTableError};

    use crate::kernel::ARROW_HANDLER;
    use crate::kernel::scalars::create_escaped_binary_string;
    use crate::kernel::snapshot::ceil_timestamps;

    impl LogDataHandler<'_> {
        fn pick_stats(&self, column: &Column, stats_field: &'static str) -> Option<ArrayRef> {
            let schema = self.config.logical_schema();
            let field = schema.field(&column.name)?;
            // See issue #1214. Binary type does not support natural order which is required for Datafusion to prune
            if field.data_type() == &DataType::Primitive(PrimitiveType::Binary) {
                return None;
            }
            let expression = if self
                .config
                .metadata()
                .partition_columns()
                .contains(&column.name)
            {
                Expression::column(["partitionValues_parsed", &column.name])
            } else {
                let physical_name = field.physical_name(self.config.column_mapping_mode());
                Expression::column(["stats_parsed", stats_field, physical_name])
            };
            let data_type = match (stats_field, field.data_type()) {
                ("nullCount", DataType::Primitive(_)) => DataType::LONG,
                // Before #4581, delta-rs writers stored wrong null counts for lists and maps.
                ("nullCount", _) => return None,
                (_, data_type) => data_type.clone(),
            };
            // The materialized batches are the flattened file-level rows, not the nested log
            // schema, so derive the evaluator's input schema from the batch itself.
            let batch_schema = self.data.first()?.schema();
            let input_schema = Arc::new(batch_schema.as_ref().try_into_kernel().ok()?);
            let evaluator = ARROW_HANDLER
                .new_expression_evaluator(input_schema, expression.into(), data_type)
                .ok()?;

            let results: Vec<_> = self
                .data
                .iter()
                .map(|data| -> DeltaResult<_> {
                    Ok(evaluator.evaluate_arrow(data.clone())?.column(0).clone())
                })
                .try_collect()
                .ok()?;
            let concatenated = concat(
                &results
                    .iter()
                    .map(|result| result.as_ref())
                    .collect::<Vec<_>>(),
            )
            .ok()?;

            // Normalize -0.0 to 0.0 for float columns to prevent incorrect pruning.
            // DataFusion's ScalarValue::partial_cmp uses total_cmp, which orders -0.0 < 0.0.
            // When stats contain -0.0 as maxValues and the predicate is `col = 0`, the
            // pruning check `0 <= -0.0` evaluates to false, incorrectly pruning the file.
            // IEEE 754 and SQL treat -0.0 == 0.0, so normalizing is correct.
            match concatenated.data_type() {
                ArrowDataType::Float32 => {
                    let arr = concatenated
                        .as_any()
                        .downcast_ref::<arrow_array::Float32Array>()?;
                    let normalized: Float32Array = arr
                        .iter()
                        .map(|v| {
                            v.map(|x| {
                                if x == 0.0 && x.is_sign_negative() {
                                    0.0
                                } else {
                                    x
                                }
                            })
                        })
                        .collect();
                    Some(Arc::new(normalized))
                }
                ArrowDataType::Float64 => {
                    let arr = concatenated
                        .as_any()
                        .downcast_ref::<arrow_array::Float64Array>()?;
                    let normalized: Float64Array = arr
                        .iter()
                        .map(|v| {
                            v.map(|x| {
                                if x == 0.0 && x.is_sign_negative() {
                                    0.0
                                } else {
                                    x
                                }
                            })
                        })
                        .collect();
                    Some(Arc::new(normalized))
                }
                _ => Some(concatenated),
            }
        }

        /// Evaluate the raw partition values for a `Binary`-typed partition column.
        ///
        /// Unlike [`pick_stats`], this does NOT bail out for binary types: binary values do
        /// not support natural ordering (so `min_values`/`max_values` must stay `None`) but
        /// they *do* support exact-match comparison via [`PruningStatistics::contained`].
        fn pick_binary_partition_values(&self, column: &Column) -> Option<ArrayRef> {
            let schema = self.config.logical_schema();
            let field = schema.field(&column.name)?;
            if field.data_type() != &DataType::Primitive(PrimitiveType::Binary) {
                return None;
            }
            if !self
                .config
                .metadata()
                .partition_columns()
                .contains(&column.name)
            {
                return None;
            }
            let expression = Expression::column(["partitionValues_parsed", &column.name]);
            // The materialized batches are the flattened file-level rows, not the nested log
            // schema, so derive the evaluator's input schema from the batch itself.
            let batch_schema = self.data.first()?.schema();
            let input_schema = Arc::new(batch_schema.as_ref().try_into_kernel().ok()?);
            let evaluator = ARROW_HANDLER
                .new_expression_evaluator(
                    input_schema,
                    expression.into(),
                    field.data_type().clone(),
                )
                .ok()?;
            let results: Vec<_> = self
                .data
                .iter()
                .map(|data| -> DeltaResult<_> {
                    Ok(evaluator.evaluate_arrow(data.clone())?.column(0).clone())
                })
                .try_collect()
                .ok()?;
            concat(
                &results
                    .iter()
                    .map(|result| result.as_ref())
                    .collect::<Vec<_>>(),
            )
            .ok()
        }

        /// Evaluate whether each file's binary partition value is a member of `values`.
        ///
        /// Returns `false` for a file when its partition value is definitely NOT in `values`
        /// (safe to prune).  Returns `true` when it matches any value in the set, or when
        /// the partition value is null (conservative: keep the file).
        fn contained_binary(
            &self,
            column: &Column,
            values: &HashSet<ScalarValue>,
        ) -> Option<BooleanArray> {
            use arrow_array::BinaryArray;

            let partition_values = self.pick_binary_partition_values(column)?;
            let binary_arr = partition_values.as_any().downcast_ref::<BinaryArray>()?;

            // Binary partition values are serialized into the Delta log as unicode-escape
            // hex strings (e.g. b"aaa" → "\\u0061\\u0061\\u0061") by
            // `create_escaped_binary_string`, then parsed back into `Scalar::Binary` by
            // `PrimitiveType::parse_scalar` via `raw.to_string().into_bytes()`.
            // This means the stored bytes are the UTF-8 encoding of that escape string,
            // NOT the original raw bytes.  We must apply the same encoding to the predicate
            // scalars before comparing so that equality holds.
            //
            // Unwrap the dictionary wrapper that `_arrow_schema` adds to binary
            // partition columns.
            fn unwrap_binary_scalar(scalar: &ScalarValue) -> Option<Vec<u8>> {
                match scalar {
                    ScalarValue::Binary(Some(v)) | ScalarValue::LargeBinary(Some(v)) => {
                        Some(create_escaped_binary_string(v).into_bytes())
                    }
                    ScalarValue::Dictionary(_, inner) => unwrap_binary_scalar(inner),
                    _ => None,
                }
            }

            let encoded_values: Vec<Vec<u8>> =
                values.iter().filter_map(unwrap_binary_scalar).collect();
            let mut contains = Vec::with_capacity(binary_arr.len());
            for i in 0..binary_arr.len() {
                if binary_arr.is_null(i) {
                    // Null partition value: conservatively keep the file.
                    contains.push(true);
                } else {
                    let pv: &[u8] = binary_arr.value(i);
                    contains.push(encoded_values.iter().any(|encoded| encoded == pv));
                }
            }
            Some(BooleanArray::from(contains))
        }
    }

    impl PruningStatistics for LogDataHandler<'_> {
        /// return the minimum values for the named column, if known.
        /// Note: the returned array must contain `num_containers()` rows
        fn min_values(&self, column: &Column) -> Option<ArrayRef> {
            self.pick_stats(column, "minValues")
        }

        /// return the maximum values for the named column, if known.
        /// Note: the returned array must contain `num_containers()` rows.
        fn max_values(&self, column: &Column) -> Option<ArrayRef> {
            let max = self.pick_stats(column, "maxValues")?;
            if self
                .config
                .metadata()
                .partition_columns()
                .contains(&column.name)
            {
                return Some(max);
            }
            Some(ceil_timestamps(max))
        }

        /// return the number of containers (e.g. row groups) being
        /// pruned with these statistics
        fn num_containers(&self) -> usize {
            self.data.iter().map(|b| b.num_rows()).sum()
        }

        /// return the number of null values for the named column as an
        /// `Option<UInt64Array>`.
        ///
        /// Note: the returned array must contain `num_containers()` rows.
        fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
            if !self
                .config
                .metadata()
                .partition_columns()
                .contains(&column.name)
            {
                let counts = self.pick_stats(column, "nullCount")?;
                return arrow_cast::cast(counts.as_ref(), &ArrowDataType::UInt64).ok();
            }
            let partition_values = self.pick_stats(column, "__dummy__")?;
            let row_counts = self.row_counts()?;
            let row_counts = row_counts.as_any().downcast_ref::<UInt64Array>()?;
            let null_counts = row_counts.iter().enumerate().map(|(i, rows)| {
                if partition_values.is_null(i) {
                    rows
                } else {
                    Some(0)
                }
            });
            Some(Arc::new(UInt64Array::from_iter(null_counts)))
        }

        /// return the number of rows in each container as an `Option<UInt64Array>`.
        ///
        /// Note: the returned array must contain `num_containers()` rows
        fn row_counts(&self) -> Option<ArrayRef> {
            let batch_schema = self.data.first()?.schema();
            let input_schema = Arc::new(batch_schema.as_ref().try_into_kernel().ok()?);
            let evaluator = ARROW_HANDLER
                .new_expression_evaluator(
                    input_schema,
                    Expression::column(["stats_parsed", "numRecords"]).into(),
                    DataType::LONG,
                )
                .ok()?;

            let results: Vec<_> = self
                .data
                .iter()
                .map(|data| -> DeltaResult<_> {
                    let batch = evaluator.evaluate_arrow(data.clone())?;
                    Ok(arrow_cast::cast(batch.column(0), &ArrowDataType::UInt64)?)
                })
                .try_collect()
                .ok()?;

            concat(
                &results
                    .iter()
                    .map(|result| result.as_ref())
                    .collect::<Vec<_>>(),
            )
            .ok()
        }

        // This function is optional but will optimize partition column pruning
        fn contained(&self, column: &Column, value: &HashSet<ScalarValue>) -> Option<BooleanArray> {
            if value.is_empty()
                || !self
                    .config
                    .metadata()
                    .partition_columns()
                    .contains(&column.name)
            {
                return None;
            }

            // Binary partition columns support exact-match pruning but not range pruning
            // (no natural ordering).  Delegate to a dedicated path that bypasses the
            // ordering guard in `pick_stats`.  See issue #1214.
            let schema = self.config.logical_schema();
            if schema
                .field(&column.name)
                .map(|f| f.data_type() == &DataType::Primitive(PrimitiveType::Binary))
                .unwrap_or(false)
            {
                return self.contained_binary(column, value);
            }

            // Retrieve the partition values for the column
            let partition_values = self.pick_stats(column, "__dummy__")?;

            let partition_values = partition_values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or(DeltaTableError::generic(
                    "failed to downcast string result to StringArray.",
                ))
                .ok()?;

            let mut contains = Vec::with_capacity(partition_values.len());

            // TODO: this was inspired by parquet's BloomFilter pruning, decide if we should
            //  just convert to Vec<String> for a subset of column types and use .contains
            fn check_scalar(pv: &str, value: &ScalarValue) -> bool {
                match value {
                    ScalarValue::Utf8(Some(v))
                    | ScalarValue::Utf8View(Some(v))
                    | ScalarValue::LargeUtf8(Some(v)) => pv == v,

                    ScalarValue::Dictionary(_, inner) => check_scalar(pv, inner),
                    // FIXME: is this a good enough default or should we sync this with
                    //  expr_applicable_for_cols and bail out with None
                    _ => value.to_string() == pv,
                }
            }

            for i in 0..partition_values.len() {
                if partition_values.is_null(i) {
                    contains.push(false);
                } else {
                    contains.push(
                        value
                            .iter()
                            .any(|scalar| check_scalar(partition_values.value(i), scalar)),
                    );
                }
            }

            Some(BooleanArray::from(contains))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use delta_kernel::schema::DataType;
    use delta_kernel::schema::PrimitiveType;
    use delta_kernel::schema::StructField;
    use delta_kernel::schema::StructType;
    use pretty_assertions::assert_eq;

    #[test]
    fn test_partitionsext_structdata() {
        let partitions = StructData::try_new(
            Arc::new(
                StructType::try_new([
                    StructField::new("year", DataType::LONG, false),
                    StructField::new("month", DataType::LONG, false),
                    StructField::new("day", DataType::LONG, false),
                ])
                .unwrap(),
            ),
            vec![Scalar::Long(2025), Scalar::Long(1), Scalar::Long(1)],
        )
        .expect("Failed to make StructData");
        assert_eq!("year=2025/month=1/day=1", partitions.hive_partition_path());

        let partitions = StructData::try_new(
            Arc::new(
                StructType::try_new([StructField::new("year", DataType::LONG, true)]).unwrap(),
            ),
            vec![Scalar::Null(DataType::Primitive(PrimitiveType::Long))],
        )
        .expect("Failed to make StructData");
        assert_eq!(
            "year=__HIVE_DEFAULT_PARTITION__",
            partitions.hive_partition_path()
        );
    }

    #[test]
    fn test_partitionsext_indexmap() {
        let partitions: IndexMap<String, Scalar> = IndexMap::from([
            ("year".to_string(), Scalar::Long(2025)),
            ("month".to_string(), Scalar::Long(1)),
            ("day".to_string(), Scalar::Long(1)),
        ]);
        assert_eq!("year=2025/month=1/day=1", partitions.hive_partition_path());

        let partitions: IndexMap<String, Scalar> = IndexMap::from([(
            "year".to_string(),
            Scalar::Null(DataType::Primitive(PrimitiveType::String)),
        )]);
        assert_eq!(
            "year=__HIVE_DEFAULT_PARTITION__",
            partitions.hive_partition_path()
        );
    }
}

#[cfg(all(test, feature = "datafusion"))]
mod df_tests {
    use futures::TryStreamExt;

    use crate::delta_datafusion::files_matching_predicate;
    use ::datafusion::logical_expr::{Expr, col, lit};
    use std::path::Path;

    /// Paths of the files in a test table that `predicate` does not prune.
    async fn files_kept(table: &str, predicate: Expr) -> Vec<String> {
        let path = std::fs::canonicalize(Path::new("../test/tests/data").join(table)).unwrap();
        let table = crate::open_table(url::Url::from_directory_path(path).unwrap())
            .await
            .unwrap();
        let log_data = table.snapshot().unwrap().log_data();
        files_matching_predicate(log_data, &[predicate])
            .unwrap()
            .map(|add| add.path)
            .collect()
    }

    #[tokio::test]
    async fn prune_column_mapped_column() {
        let files = files_kept(
            "table_with_column_mapping",
            col("Super Name").eq(lit("Timothy Lamb")),
        )
        .await;
        assert_eq!(
            files,
            ["8v/part-00001-69b4a452-aeac-4ffa-bf5c-a0c2833d05eb.c000.zstd.parquet"]
        );
    }

    #[tokio::test]
    async fn prune_is_null_on_int_column() {
        let files = files_kept("delta-0.8.0", col("value").is_null()).await;
        assert!(files.is_empty());
    }

    #[tokio::test]
    async fn prune_is_null_on_partition_column() {
        let files = files_kept("delta-2.2.0-partitioned-types", col("c1").is_null()).await;
        assert!(files.is_empty());
    }

    #[tokio::test]
    async fn keep_null_partition_without_stats() {
        let files = files_kept("delta-0.8.0-null-partition", col("k").is_null()).await;
        assert_eq!(
            files,
            [
                "k=__HIVE_DEFAULT_PARTITION__/part-00001-8474ac85-360b-4f58-b3ea-23990c71b932.c000.snappy.parquet"
            ]
        );
    }

    #[tokio::test]
    async fn keep_list_with_null_element() {
        // One row `arr = [NULL]`, with the null count an older delta-rs writer gave it.
        let table = tempfile::tempdir().unwrap();
        std::fs::create_dir(table.path().join("_delta_log")).unwrap();
        std::fs::write(
            table.path().join("_delta_log/00000000000000000000.json"),
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"x","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"arr\",\"type\":{\"type\":\"array\",\"elementType\":\"integer\",\"containsNull\":true},\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":0}}
{"add":{"path":"a.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true,"stats":"{\"numRecords\":1,\"nullCount\":{\"arr\":1}}"}}
"#,
        )
        .unwrap();
        let files = files_kept(table.path().to_str().unwrap(), col("arr").is_not_null()).await;
        assert_eq!(files, ["a.parquet"]);
    }

    #[tokio::test]
    async fn read_delta_1_2_1_struct_stats_table() {
        let table_path = std::path::Path::new("../test/tests/data/delta-1.2.1-only-struct-stats");
        let table_uri =
            url::Url::from_directory_path(std::fs::canonicalize(table_path).unwrap()).unwrap();
        let table_from_struct_stats = crate::open_table(table_uri.clone()).await.unwrap();
        let table_from_json_stats = crate::open_table_with_version(table_uri, 1).await.unwrap();
        let log_store = table_from_struct_stats.log_store();

        let json_adds: Vec<_> = table_from_json_stats
            .snapshot()
            .unwrap()
            .snapshot()
            .file_views(&log_store, None)
            .try_collect()
            .await
            .unwrap();
        let json_action = json_adds
            .iter()
            .find(|f| {
                f.path().ends_with(
                    "part-00000-7a509247-4f58-4453-9202-51d75dee59af-c000.snappy.parquet",
                )
            })
            .unwrap();

        let struct_adds: Vec<_> = table_from_struct_stats
            .snapshot()
            .unwrap()
            .snapshot()
            .file_views(&log_store, None)
            .try_collect()
            .await
            .unwrap();
        let struct_action = struct_adds
            .iter()
            .find(|f| {
                f.path().ends_with(
                    "part-00000-7a509247-4f58-4453-9202-51d75dee59af-c000.snappy.parquet",
                )
            })
            .unwrap();

        assert_eq!(json_action.path(), struct_action.path());
        assert_eq!(
            json_action.partition_values(),
            struct_action.partition_values()
        );
        // assert_eq!(
        //     json_action.max_values().unwrap(),
        //     struct_action.max_values().unwrap()
        // );
        // assert_eq!(
        //     json_action.min_values().unwrap(),
        //     struct_action.min_values().unwrap()
        // );
    }

    #[tokio::test]
    async fn test_open_column_mapping_table() -> crate::DeltaResult<()> {
        let table_path = std::path::Path::new("../test/tests/data/table_with_column_mapping");
        let table_uri =
            url::Url::from_directory_path(std::fs::canonicalize(table_path).unwrap()).unwrap();
        let table = crate::open_table(table_uri).await?;
        let file_stats = table.snapshot().unwrap().snapshot.log_data();
        Ok(())
    }

    #[tokio::test]
    async fn df_stats_delta_1_2_1_struct_stats_table() {
        let table_path = std::path::Path::new("../test/tests/data/delta-1.2.1-only-struct-stats");
        let table_uri =
            url::Url::from_directory_path(std::fs::canonicalize(table_path).unwrap()).unwrap();
        let table_from_struct_stats = crate::open_table(table_uri).await.unwrap();

        let file_stats = table_from_struct_stats
            .snapshot()
            .unwrap()
            .snapshot
            .log_data();

        let col_stats: Vec<_> = file_stats.iter().filter_map(|f| f.stats()).collect();
        println!("{col_stats:?}");
    }
}
