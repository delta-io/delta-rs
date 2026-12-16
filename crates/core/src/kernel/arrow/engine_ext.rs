//! Utilities for interacting with Kernel APIs using Arrow data structures.
//!
use std::borrow::Cow;
use std::sync::Arc;

use arrow_schema::{
    DataType as ArrowDataType, Field, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use delta_kernel::arrow::array::BooleanArray;
use delta_kernel::arrow::compute::filter_record_batch;
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::expressions::{ColumnName, Scalar, StructData};
use delta_kernel::scan::ScanMetadata;
use delta_kernel::schema::{
    ArrayType, DataType, MapType, PrimitiveType, Schema, SchemaRef, StructField, StructType,
};
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::table_properties::{DataSkippingNumIndexedCols, TableProperties};
use delta_kernel::transforms::{SchemaTransform, transform_output_type};
use delta_kernel::{ExpressionEvaluator, KernelResult as DeltaResult};

use crate::errors::{DeltaResult as DeltaResultLocal, DeltaTableError};
use crate::kernel::{SCAN_ROW_ARROW_SCHEMA, StatsProjection};

/// Internal extension traits to the Kernel Snapshot.
///
/// These traits provide additional convenience functionality for working with Kernel snapshots.
/// Some of this may eventually be upstreamed as the kernel implementation matures.
pub(crate) trait SnapshotExt {
    /// Returns the expected file statistics schema for the snapshot.
    fn stats_schema(&self) -> DeltaResult<SchemaRef>;

    /// The expected schema for partition values
    fn partitions_schema(&self) -> DeltaResultLocal<Option<SchemaRef>>;

    /// The scheme expected for the data returned from a scan.
    ///
    /// This extends the raw schema. It keeps the raw `stats` JSON column and adds
    /// `stats_parsed` and `partitionValues_parsed`.
    fn scan_row_parsed_schema_arrow(&self) -> DeltaResultLocal<ArrowSchemaRef>;
}

impl SnapshotExt for TableConfiguration {
    fn stats_schema(&self) -> DeltaResult<SchemaRef> {
        let (source_schema, table_properties) = stats_inputs(self)?;
        Ok(Arc::new(stats_schema(
            &source_schema,
            table_properties.as_ref(),
        )))
    }

    fn partitions_schema(&self) -> DeltaResultLocal<Option<SchemaRef>> {
        Ok(partitions_schema(
            self.logical_schema().as_ref(),
            self.metadata().partition_columns(),
        )?
        .map(Arc::new))
    }

    fn scan_row_parsed_schema_arrow(&self) -> DeltaResultLocal<ArrowSchemaRef> {
        build_scan_row_parsed_schema_arrow(self.stats_schema()?, self.partitions_schema()?)
    }
}

impl SnapshotExt for Snapshot {
    fn stats_schema(&self) -> DeltaResult<SchemaRef> {
        self.table_configuration().stats_schema()
    }

    fn partitions_schema(&self) -> DeltaResultLocal<Option<SchemaRef>> {
        self.table_configuration().partitions_schema()
    }

    fn scan_row_parsed_schema_arrow(&self) -> DeltaResultLocal<ArrowSchemaRef> {
        StatsProjection::Full.parsed_scan_row_schema_arrow(self)
    }
}

fn build_scan_row_parsed_schema_arrow(
    stats_schema: SchemaRef,
    partition_schema: Option<SchemaRef>,
) -> DeltaResultLocal<ArrowSchemaRef> {
    let mut fields = SCAN_ROW_ARROW_SCHEMA.fields().to_vec();

    let stats_schema: ArrowSchema = stats_schema.as_ref().try_into_arrow()?;
    fields.push(Arc::new(Field::new(
        "stats_parsed",
        ArrowDataType::Struct(stats_schema.fields().to_owned()),
        true,
    )));

    if let Some(partition_schema) = partition_schema {
        let partition_schema: ArrowSchema = partition_schema.as_ref().try_into_arrow()?;
        fields.push(Arc::new(Field::new(
            "partitionValues_parsed",
            ArrowDataType::Struct(partition_schema.fields().to_owned()),
            false,
        )));
    }

    Ok(Arc::new(ArrowSchema::new(fields)))
}

fn partitions_schema(
    schema: &StructType,
    partition_columns: &[String],
) -> DeltaResultLocal<Option<StructType>> {
    if partition_columns.is_empty() {
        return Ok(None);
    }
    Ok(Some(StructType::try_new(
        partition_columns
            .iter()
            .map(|col| {
                schema.field(col).cloned().ok_or_else(|| {
                    DeltaTableError::Generic(format!("Partition column {col} not found in schema"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?,
    )?))
}

/// Returns the schema and table properties used to parse `Add.stats`.
///
/// Partition columns are excluded from the returned schema; see [`stats_source_schema`].
pub(crate) fn stats_inputs(
    table_configuration: &TableConfiguration,
) -> DeltaResult<(StructType, Cow<'_, TableProperties>)> {
    let source_schema = stats_source_schema(
        table_configuration.logical_schema().as_ref(),
        table_configuration.metadata().partition_columns(),
        table_configuration.column_mapping_mode(),
    )?;
    let table_properties = stats_table_properties(
        table_configuration.logical_schema().as_ref(),
        table_configuration.table_properties(),
        table_configuration.column_mapping_mode(),
    );
    Ok((source_schema, table_properties))
}

/// Returns the schema of columns that may legally appear inside `Add.stats`.
///
/// Partition columns are excluded intentionally: their stats belong in
/// `Add.partitionValues`, not `Add.stats`, even when table features materialize them in
/// parquet files. When column mapping is disabled, fields retain their logical names.
/// When column mapping is enabled (`Name` or `Id`), fields use their physical names.
fn stats_source_schema(
    logical_schema: &StructType,
    partition_columns: &[String],
    column_mapping_mode: ColumnMappingMode,
) -> DeltaResult<StructType> {
    let fields = logical_schema
        .fields()
        .filter(|field| !partition_columns.contains(field.name()))
        .map(|field| field.make_physical(column_mapping_mode))
        .collect::<DeltaResult<Vec<_>>>()?;
    StructType::try_new(fields)
}

/// Translates `dataSkippingStatsColumns` from logical to physical names.
///
/// Columns that cannot be resolved against `logical_schema` are dropped.
pub(crate) fn stats_table_properties<'a>(
    logical_schema: &StructType,
    table_properties: &'a TableProperties,
    column_mapping_mode: ColumnMappingMode,
) -> Cow<'a, TableProperties> {
    if column_mapping_mode == ColumnMappingMode::None
        || table_properties.data_skipping_stats_columns.is_none()
    {
        return Cow::Borrowed(table_properties);
    }

    let mut table_properties = table_properties.clone();
    table_properties.data_skipping_stats_columns =
        table_properties.data_skipping_stats_columns.map(|columns| {
            columns
                .iter()
                .filter_map(|column| {
                    physical_column_name(logical_schema, column, column_mapping_mode)
                })
                .collect()
        });
    Cow::Owned(table_properties)
}

/// Returns a physical column path, or `None` if the logical path cannot be resolved.
fn physical_column_name(
    logical_schema: &StructType,
    column: &ColumnName,
    column_mapping_mode: ColumnMappingMode,
) -> Option<ColumnName> {
    let mut path = column.path().iter().peekable();
    let mut physical_path = Vec::with_capacity(column.path().len());
    let mut current_struct = logical_schema;

    while let Some(field_name) = path.next() {
        let field = current_struct.field(field_name)?;
        physical_path.push(field.physical_name(column_mapping_mode).to_string());

        if path.peek().is_some() {
            let DataType::Struct(inner) = field.data_type() else {
                return None;
            };
            current_struct = inner;
        }
    }

    Some(ColumnName::new(physical_path))
}

/// Generates the expected schema for parsing `Add.stats`.
///
/// The input schema must already represent only columns that may legally appear
/// in `Add.stats`: use physical names when column mapping is enabled, and
/// exclude partition columns even if data files materialize them.
///
/// The base stats schema follows the current table configuration.
/// With `dataSkippingStatsColumns`, include only those columns. Column names may
/// refer to struct fields, which includes all child fields.
/// Without that setting, include the first `dataSkippingNumIndexedCols` leaf
/// fields, defaulting to 32. All fields are made nullable.
///
/// For the `nullCount` schema, we consider the whole base schema and convert all leaf fields
/// to data type LONG. Maps, arrays, and variant are considered leaf fields in this case.
///
/// For the min / max schemas, remove ineligible leaf fields from the base schema.
/// The field data type determines eligibility via
/// [`is_public_min_max_stats_eligible_primitive`].
///
/// The overall schema is then:
/// ```ignored
/// {
///    numRecords: long,
///    nullCount: <derived null count schema>,
///    minValues: <derived min/max schema>,
///    maxValues: <derived min/max schema>,
/// }
/// ```
pub(crate) fn stats_schema(
    stats_source_schema: &Schema,
    table_properties: &TableProperties,
) -> Schema {
    let mut fields = Vec::with_capacity(4);
    fields.push(StructField::nullable("numRecords", DataType::LONG));

    // Build the base stats schema by making fields nullable and applying table properties.
    let mut base_transform = BaseStatsTransform::new(table_properties);
    if let Some(base_schema) = base_transform.transform_struct(stats_source_schema) {
        let base_schema = base_schema.into_owned();

        // convert all leaf fields to data type LONG for null count
        let mut null_count_transform = NullCountStatsTransform;
        if let Some(null_count_schema) = null_count_transform.transform_struct(&base_schema) {
            fields.push(StructField::nullable(
                "nullCount",
                null_count_schema.into_owned(),
            ));
        };

        // include only min/max skipping eligible fields (data types)
        let mut min_max_transform = MinMaxStatsTransform;
        if let Some(min_max_schema) = min_max_transform.transform_struct(&base_schema) {
            let min_max_schema = min_max_schema.into_owned();
            fields.push(StructField::nullable("minValues", min_max_schema.clone()));
            fields.push(StructField::nullable("maxValues", min_max_schema));
        }
    }

    StructType::try_new(fields).expect("Failed to construct StructType for stats_schema")
}

// Convert a min/max stats schema into a nullcount schema (all leaf fields are LONG)
pub(crate) struct NullCountStatsTransform;
impl<'a> SchemaTransform<'a> for NullCountStatsTransform {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    fn transform_primitive(&mut self, _ptype: &'a PrimitiveType) -> Option<Cow<'a, PrimitiveType>> {
        Some(Cow::Owned(PrimitiveType::Long))
    }
    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        use Cow::*;

        if matches!(
            &field.data_type,
            DataType::Array(_) | DataType::Map(_) | DataType::Variant(_)
        ) {
            return Some(Cow::Owned(StructField {
                name: field.name.clone(),
                data_type: DataType::LONG,
                nullable: true,
                metadata: Default::default(),
            }));
        }

        match self.transform(&field.data_type)? {
            Borrowed(_) => Some(Borrowed(field)),
            dt => Some(Owned(StructField {
                name: field.name.clone(),
                data_type: dt.into_owned(),
                nullable: true,
                metadata: Default::default(),
            })),
        }
    }
}

/// Transforms a table schema into a base stats schema.
///
/// Base stats schema in this case refers the subsets of fields in the table schema
/// that may be considered for stats collection. Depending on the type of stats - min/max/nullcount/... -
/// additional transformations may be applied.
///
/// The concrete shape of the schema depends on the table configuration.
/// * `dataSkippingStatsColumns` - used to explicitly specify the columns
///   to be used for data skipping statistics. (takes precedence)
/// * `dataSkippingNumIndexedCols` - used to specify the number of columns
///   to be used for data skipping statistics. Defaults to 32.
///
/// All fields are nullable.
struct BaseStatsTransform {
    n_columns: Option<DataSkippingNumIndexedCols>,
    added_columns: u64,
    column_names: Option<Vec<ColumnName>>,
    path: Vec<String>,
}

impl BaseStatsTransform {
    fn new(props: &TableProperties) -> Self {
        // if data_skipping_stats_columns is specified, it takes precedence
        // over data_skipping_num_indexed_cols, even if that is also specified
        if let Some(columns_names) = &props.data_skipping_stats_columns {
            Self {
                n_columns: None,
                added_columns: 0,
                column_names: Some(columns_names.clone()),
                path: Vec::new(),
            }
        } else {
            Self {
                n_columns: Some(
                    props
                        .data_skipping_num_indexed_cols
                        .unwrap_or(DataSkippingNumIndexedCols::NumColumns(32)),
                ),
                added_columns: 0,
                column_names: None,
                path: Vec::new(),
            }
        }
    }
}

impl<'a> SchemaTransform<'a> for BaseStatsTransform {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    // Arrays, maps, and variants are opaque leaves for data skipping purposes:
    // we keep the field so it can carry a null count, but their inner schema
    // does not get traversed and its leaves do not count against
    // `dataSkippingNumIndexedCols`. This matches Delta/Spark, which excludes
    // nested fields inside arrays and maps from stats collection.
    // See delta-io/delta-rs#3172.
    fn transform_array(&mut self, atype: &'a ArrayType) -> Option<Cow<'a, ArrayType>> {
        Some(Cow::Borrowed(atype))
    }
    fn transform_map(&mut self, mtype: &'a MapType) -> Option<Cow<'a, MapType>> {
        Some(Cow::Borrowed(mtype))
    }
    fn transform_variant(&mut self, stype: &'a StructType) -> Option<Cow<'a, StructType>> {
        Some(Cow::Borrowed(stype))
    }

    fn transform_struct_field(&mut self, field: &'a StructField) -> Option<Cow<'a, StructField>> {
        use Cow::*;

        // Check if the number of columns is set and if the added columns exceed the limit.
        // In the constructor we assert this will always be None if column_names are specified.
        if let Some(DataSkippingNumIndexedCols::NumColumns(n_cols)) = self.n_columns
            && self.added_columns >= n_cols
        {
            return None;
        }

        self.path.push(field.name.clone());
        let data_type = field.data_type();

        // keep the field if it:
        // - is a struct field and we need to traverse its children
        // - OR it is referenced by the column names
        // - OR it is a primitive type / leaf field
        let should_include = matches!(data_type, DataType::Struct(_))
            || self
                .column_names
                .as_ref()
                .map(|ns| should_include_column(&ColumnName::new(&self.path), ns))
                .unwrap_or(true);

        if !should_include {
            self.path.pop();
            return None;
        }

        // increment count only for leaf columns.
        if !matches!(data_type, DataType::Struct(_)) {
            self.added_columns += 1;
        }

        let transformed = self.transform(&field.data_type);
        // Pop the path before potentially propagating a `None` result.
        self.path.pop();

        let field = match transformed? {
            Borrowed(_) if field.is_nullable() => Borrowed(field),
            data_type => Owned(StructField {
                name: field.name.clone(),
                data_type: data_type.into_owned(),
                nullable: true,
                metadata: Default::default(),
            }),
        };

        // exclude struct fields with no children
        if matches!(field.data_type(), DataType::Struct(dt) if dt.num_fields() == 0) {
            None
        } else {
            Some(field)
        }
    }
}

// Remove fields with data types that cannot provide min/max stats.
//
// Apply this only to schemas processed by `BaseStatsTransform`.
struct MinMaxStatsTransform;

impl<'a> SchemaTransform<'a> for MinMaxStatsTransform {
    transform_output_type!(|'a, T| Option<Cow<'a, T>>);

    // array and map fields are not eligible for data skipping, so filter them out.
    fn transform_array(&mut self, _: &'a ArrayType) -> Option<Cow<'a, ArrayType>> {
        None
    }
    fn transform_map(&mut self, _: &'a MapType) -> Option<Cow<'a, MapType>> {
        None
    }
    fn transform_variant(&mut self, _: &'a StructType) -> Option<Cow<'a, StructType>> {
        None
    }

    fn transform_primitive(&mut self, ptype: &'a PrimitiveType) -> Option<Cow<'a, PrimitiveType>> {
        if is_public_min_max_stats_eligible_primitive(ptype) {
            Some(Cow::Borrowed(ptype))
        } else {
            None
        }
    }
}

// Checks if a column should be included or traversed into.
//
// Returns true if the column name is included in the list of column names
// or if the column name is a prefix of any column name in the list
// or if the column name is a child of any column name in the list
pub(crate) fn should_include_column(column_name: &ColumnName, column_names: &[ColumnName]) -> bool {
    column_names.iter().any(|name| {
        name.as_ref().starts_with(column_name) || column_name.as_ref().starts_with(name)
    })
}

/// Returns true when a primitive belongs in the public min/max stats schema.
///
/// The public `Add.stats` min/max schema includes booleans. [`StatsProjection`]
/// applies a stricter scan projection before asking Delta Kernel to parse stats.
/// https://github.com/delta-io/delta/blob/143ab3337121248d2ca6a7d5bc31deae7c8fe4be/kernel/kernel-api/src/main/java/io/delta/kernel/internal/skipping/StatsSchemaHelper.java#L61
///
/// [`StatsProjection`]: crate::kernel::snapshot::StatsProjection
pub(crate) fn is_public_min_max_stats_eligible_primitive(data_type: &PrimitiveType) -> bool {
    #[cfg(not(feature = "nanosecond-timestamps"))]
    let matches_nanos = false;
    #[cfg(feature = "nanosecond-timestamps")]
    let matches_nanos = matches!(
        data_type,
        &PrimitiveType::TimestampNanos | &PrimitiveType::TimestampNanosNtz
    );
    #[cfg(not(feature = "float16-in-dev"))]
    let matches_f16 = false;
    #[cfg(feature = "float16-in-dev")]
    let matches_f16 = matches!(data_type, &PrimitiveType::Float16);
    matches!(
        data_type,
        &PrimitiveType::Byte
            | &PrimitiveType::Short
            | &PrimitiveType::Integer
            | &PrimitiveType::Long
            | &PrimitiveType::Float
            | &PrimitiveType::Double
            | &PrimitiveType::Boolean
            | &PrimitiveType::Date
            | &PrimitiveType::Timestamp
            | &PrimitiveType::TimestampNtz
            | &PrimitiveType::String
            | PrimitiveType::Decimal(_)
    ) || matches_nanos
        || matches_f16
}

pub(crate) fn rb_from_scan_meta(metadata: ScanMetadata) -> DeltaResult<RecordBatch> {
    let (underlying_data, selection_vector) = metadata.scan_files.into_parts();
    let batch = ArrowEngineData::try_from_engine_data(underlying_data)?.into();
    Ok(filter_record_batch(
        &batch,
        &BooleanArray::from(selection_vector),
    )?)
}

/// Internal extension trait for expression evaluators.
///
/// Provides conversion between Arrow [`RecordBatch`]es and
/// Kernel's [`ArrowEngineData`].
pub(crate) trait ExpressionEvaluatorExt {
    fn evaluate_arrow(&self, batch: RecordBatch) -> DeltaResult<RecordBatch>;
}

impl<T: ExpressionEvaluator + ?Sized> ExpressionEvaluatorExt for T {
    fn evaluate_arrow(&self, batch: RecordBatch) -> DeltaResult<RecordBatch> {
        let engine_data = ArrowEngineData::new(batch);
        Ok(ArrowEngineData::try_from_engine_data(T::evaluate(self, &engine_data)?)?.into())
    }
}

/// Extension trait for Kernel's [`StructData`].
///
/// StructData is the data structure contained in a Struct scalar.
/// The exposed API on kernels struct data is very minimal and does not allow
/// for conveniently probing the fields / values contained within [`StructData`].
///
/// This trait therefore adds convenience methods for accessing fields and values.
pub trait StructDataExt {
    /// Returns a reference to the field with the given name, if it exists.
    fn field(&self, name: &str) -> Option<&StructField>;

    /// Returns a reference to the value with the given index, if it exists.
    fn value(&self, index: usize) -> Option<&Scalar>;

    /// Returns the index of the field with the given name, if it exists.
    fn index_of(&self, name: &str) -> Option<usize>;
}

impl StructDataExt for StructData {
    fn field(&self, name: &str) -> Option<&StructField> {
        self.fields().find(|f| f.name() == name)
    }

    fn index_of(&self, name: &str) -> Option<usize> {
        self.fields().position(|f| f.name() == name)
    }

    fn value(&self, index: usize) -> Option<&Scalar> {
        self.values().get(index)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;

    use crate::test_utils::{
        build_test_table_configuration, column_mapping_test_field,
        column_mapping_test_field_with_type,
    };

    use delta_kernel::EvaluationHandler;
    use delta_kernel::arrow::array::Int32Array;
    use delta_kernel::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use delta_kernel::arrow::record_batch::RecordBatch;
    use delta_kernel::engine::arrow_conversion::TryIntoKernel;
    use delta_kernel::engine::arrow_expression::ArrowEvaluationHandler;
    use delta_kernel::expressions::*;
    use delta_kernel::schema::{ArrayType, DataType};
    use pretty_assertions::assert_eq;

    #[test]
    fn test_evaluate_arrow() {
        let handler = ArrowEvaluationHandler;

        let schema = Schema::new(vec![Field::new("a", ArrowDataType::Int32, false)]);
        let values = Int32Array::from(vec![1, 2, 3]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(values)]).unwrap();

        let expression = column_expr!("a");
        let expr = handler
            .new_expression_evaluator(
                Arc::new((&schema).try_into_kernel().unwrap()),
                expression.into(),
                DataType::INTEGER,
            )
            .unwrap();

        let result = expr.evaluate_arrow(batch);
        assert!(result.is_ok());
    }

    #[test]
    fn test_should_include_column() {
        let full_name = vec![ColumnName::new(["lvl1", "lvl2", "lvl3", "lvl4"])];
        let parent = ColumnName::new(["lvl1", "lvl2", "lvl3"]);
        assert!(should_include_column(&parent, &full_name));
        assert!(should_include_column(&full_name[0], &full_name));
        // child fields should also be included
        assert!(should_include_column(&full_name[0], &[parent]));

        let not_parent = ColumnName::new(["lvl1", "lvl2", "lvl3", "lvl5"]);
        assert!(!should_include_column(&not_parent, &full_name));
        let not_parent = ColumnName::new(["lvl1", "lvl3", "lvl4"]);
        assert!(!should_include_column(&not_parent, &full_name));

        let not_parent = ColumnName::new(["lvl1", "lvl2", "lvl4"]);
        assert!(!should_include_column(&not_parent, &full_name));
    }

    #[test]
    fn test_stats_schema_simple() {
        let properties: TableProperties = [("key", "value")].into();
        let file_schema =
            StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);
        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", file_schema.clone()),
            StructField::nullable("minValues", file_schema.clone()),
            StructField::nullable("maxValues", file_schema),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_with_non_eligible_field() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a nested logical schema with:
        // - top-level field "id" (LONG) - eligible for data skipping
        // - nested struct "metadata" containing:
        //   - "name" (STRING) - eligible for data skipping
        //   - "tags" (ARRAY) - NOT eligible for data skipping
        //   - "score" (DOUBLE) - eligible for data skipping

        // Create array type for a field that's not eligible for data skipping
        let array_type = DataType::Array(Box::new(ArrayType::new(DataType::STRING, false)));
        let metadata_struct = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("tags", array_type),
            StructField::nullable("score", DataType::DOUBLE),
        ])
        .unwrap();
        let file_schema = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable(
                "metadata",
                DataType::Struct(Box::new(metadata_struct.clone())),
            ),
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        let expected_null_nested = StructType::try_new([
            StructField::nullable("name", DataType::LONG),
            StructField::nullable("tags", DataType::LONG),
            StructField::nullable("score", DataType::LONG),
        ])
        .unwrap();
        let expected_null = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("metadata", DataType::Struct(Box::new(expected_null_nested))),
        ])
        .unwrap();

        let expected_nested = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("score", DataType::DOUBLE),
        ])
        .unwrap();
        let expected_fields = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("metadata", DataType::Struct(Box::new(expected_nested))),
        ])
        .unwrap();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", expected_null),
            StructField::nullable("minValues", expected_fields.clone()),
            StructField::nullable("maxValues", expected_fields.clone()),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_col_names() {
        let properties: TableProperties = [(
            "delta.dataSkippingStatsColumns".to_string(),
            "`user.info`.name".to_string(),
        )]
        .into();

        let user_struct = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("age", DataType::INTEGER),
        ])
        .unwrap();
        let file_schema = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("user.info", DataType::Struct(Box::new(user_struct.clone()))),
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        let expected_nested =
            StructType::try_new([StructField::nullable("name", DataType::STRING)]).unwrap();
        let expected_fields = StructType::try_new([StructField::nullable(
            "user.info",
            DataType::Struct(Box::new(expected_nested)),
        )])
        .unwrap();
        let null_count = NullCountStatsTransform
            .transform_struct(&expected_fields)
            .unwrap()
            .into_owned();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", null_count),
            StructField::nullable("minValues", expected_fields.clone()),
            StructField::nullable("maxValues", expected_fields.clone()),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    /// Fields listed in `dataSkippingStatsColumns` that follow a struct with no listed
    /// leaves must still be included in the stats schema.
    #[test]
    fn test_stats_schema_col_names_after_excluded_struct() {
        let properties: TableProperties = [(
            "delta.dataSkippingStatsColumns".to_string(),
            "a,b".to_string(),
        )]
        .into();

        let st = StructType::try_new([StructField::nullable("x", DataType::LONG)]).unwrap();
        let file_schema = StructType::try_new([
            StructField::nullable("a", DataType::LONG),
            StructField::nullable("st", DataType::Struct(Box::new(st))),
            StructField::nullable("b", DataType::LONG),
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        let expected_fields = StructType::try_new([
            StructField::nullable("a", DataType::LONG),
            StructField::nullable("b", DataType::LONG),
        ])
        .unwrap();
        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", expected_fields.clone()),
            StructField::nullable("minValues", expected_fields.clone()),
            StructField::nullable("maxValues", expected_fields),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_source_schema_excludes_partition_columns() {
        let logical_schema = StructType::try_new([
            StructField::nullable("p", DataType::INTEGER),
            StructField::nullable("a", DataType::INTEGER),
        ])
        .unwrap();

        let stats_schema =
            stats_source_schema(&logical_schema, &["p".to_string()], ColumnMappingMode::None)
                .unwrap();

        assert!(stats_schema.field("a").is_some());
        assert!(stats_schema.field("p").is_none());
    }

    #[test]
    fn test_stats_source_schema_applies_column_mapping_physical_names() {
        let logical_schema = StructType::try_new([
            column_mapping_test_field("p", "col_p", 1),
            column_mapping_test_field("a", "col_a", 2),
        ])
        .unwrap();

        for column_mapping_mode in [ColumnMappingMode::Name, ColumnMappingMode::Id] {
            let stats_schema =
                stats_source_schema(&logical_schema, &["p".to_string()], column_mapping_mode)
                    .unwrap();

            assert!(stats_schema.field("col_a").is_some());
            assert!(stats_schema.field("a").is_none());
            assert!(stats_schema.field("col_p").is_none());
            assert!(stats_schema.field("p").is_none());
        }
    }

    #[test]
    fn test_table_configuration_stats_schema_translates_stats_columns_to_physical_names() {
        // Use table property strings to exercise TableConfiguration parsing.
        for column_mapping_mode in ["name", "id"] {
            let logical_schema = StructType::try_new([
                column_mapping_test_field("p", "col_p", 1),
                column_mapping_test_field("a", "col_a", 2),
                column_mapping_test_field("b", "col_b", 3),
            ])
            .unwrap();
            let table_configuration = build_test_table_configuration(
                logical_schema,
                vec!["p".to_string()],
                HashMap::from([
                    (
                        "delta.columnMapping.mode".to_string(),
                        column_mapping_mode.to_string(),
                    ),
                    (
                        "delta.dataSkippingStatsColumns".to_string(),
                        "a".to_string(),
                    ),
                ]),
            );

            let stats_schema = table_configuration.stats_schema().unwrap();

            let min_values = match stats_schema.field("minValues").unwrap().data_type() {
                DataType::Struct(fields) => fields,
                other => panic!("expected minValues struct, got {other:?}"),
            };
            assert!(min_values.field("col_a").is_some());
            assert!(min_values.field("a").is_none());
            assert!(min_values.field("col_p").is_none());
            assert!(min_values.field("col_b").is_none());
        }
    }

    #[test]
    fn test_table_configuration_stats_schema_translates_nested_stats_columns_to_physical_names() {
        // Use table property strings to exercise TableConfiguration parsing.
        for column_mapping_mode in ["name", "id"] {
            let nested_schema = StructType::try_new([
                column_mapping_test_field("a", "col_a", 3),
                column_mapping_test_field("b", "col_b", 4),
            ])
            .unwrap();
            let logical_schema = StructType::try_new([
                column_mapping_test_field("p", "col_p", 1),
                column_mapping_test_field_with_type(
                    "s",
                    "col_s",
                    2,
                    DataType::Struct(Box::new(nested_schema)),
                ),
            ])
            .unwrap();
            let table_configuration = build_test_table_configuration(
                logical_schema,
                vec!["p".to_string()],
                HashMap::from([
                    (
                        "delta.columnMapping.mode".to_string(),
                        column_mapping_mode.to_string(),
                    ),
                    (
                        "delta.dataSkippingStatsColumns".to_string(),
                        "s.a".to_string(),
                    ),
                ]),
            );

            let stats_schema = table_configuration.stats_schema().unwrap();

            let min_values = match stats_schema.field("minValues").unwrap().data_type() {
                DataType::Struct(fields) => fields,
                other => panic!("expected minValues struct, got {other:?}"),
            };
            let nested_min_values = match min_values.field("col_s").unwrap().data_type() {
                DataType::Struct(fields) => fields,
                other => panic!("expected nested minValues struct, got {other:?}"),
            };
            assert!(nested_min_values.field("col_a").is_some());
            assert!(nested_min_values.field("a").is_none());
            assert!(nested_min_values.field("col_b").is_none());
            assert!(min_values.field("s").is_none());
            assert!(min_values.field("col_p").is_none());
        }
    }

    #[test]
    fn test_table_configuration_stats_schema_drops_stats_columns_with_non_struct_intermediate() {
        // Use table property strings to exercise TableConfiguration parsing.
        for column_mapping_mode in ["name", "id"] {
            let logical_schema = StructType::try_new([
                column_mapping_test_field("p", "col_p", 1),
                column_mapping_test_field("a", "col_a", 2),
            ])
            .unwrap();
            let table_configuration = build_test_table_configuration(
                logical_schema,
                vec!["p".to_string()],
                HashMap::from([
                    (
                        "delta.columnMapping.mode".to_string(),
                        column_mapping_mode.to_string(),
                    ),
                    (
                        "delta.dataSkippingStatsColumns".to_string(),
                        "a.b".to_string(),
                    ),
                ]),
            );

            let stats_schema = table_configuration.stats_schema().unwrap();

            assert!(stats_schema.field("nullCount").is_none());
            assert!(stats_schema.field("minValues").is_none());
            assert!(stats_schema.field("maxValues").is_none());
        }
    }

    #[test]
    fn test_table_configuration_stats_schema_num_indexed_cols_ignores_partition_columns() {
        let logical_schema = StructType::try_new([
            StructField::nullable("p", DataType::INTEGER),
            StructField::nullable("a", DataType::INTEGER),
        ])
        .unwrap();
        let table_configuration = build_test_table_configuration(
            logical_schema,
            vec!["p".to_string()],
            HashMap::from([(
                "delta.dataSkippingNumIndexedCols".to_string(),
                "1".to_string(),
            )]),
        );

        let stats_schema = table_configuration.stats_schema().unwrap();

        let min_values = match stats_schema.field("minValues").unwrap().data_type() {
            DataType::Struct(fields) => fields,
            other => panic!("expected minValues struct, got {other:?}"),
        };
        assert!(min_values.field("a").is_some());
        assert!(min_values.field("p").is_none());
        assert_eq!(1, min_values.fields().count());
    }

    #[test]
    fn test_stats_schema_n_cols() {
        let properties: TableProperties = [(
            "delta.dataSkippingNumIndexedCols".to_string(),
            "1".to_string(),
        )]
        .into();

        let logical_schema = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("age", DataType::INTEGER),
        ])
        .unwrap();

        let stats_schema = stats_schema(&logical_schema, &properties);

        let expected_fields =
            StructType::try_new([StructField::nullable("name", DataType::STRING)]).unwrap();
        let null_count = NullCountStatsTransform
            .transform_struct(&expected_fields)
            .unwrap()
            .into_owned();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", null_count),
            StructField::nullable("minValues", expected_fields.clone()),
            StructField::nullable("maxValues", expected_fields.clone()),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    /// Validate that the stats schema shows up with the fields that are needed
    ///
    /// The Delta Lake protocol does not specify that min/max fields should be dropped for any data
    /// types but instead that timestamps and strings may be truncated
    ///
    /// [related issue](https://github.com/delta-io/delta-rs/issues/4224)
    #[test]
    fn test_stats_schema_different_fields_in_null_vs_minmax() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a schema with fields that have different eligibility for min/max vs null count
        // - "id" (LONG) - eligible for both null count and min/max
        // - "is_active" (BOOLEAN) - eligible for null count and for min/max
        // - "metadata" (BINARY) - eligible for null count but NOT for min/max
        let file_schema = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("is_active", DataType::BOOLEAN),
            StructField::nullable("metadata", DataType::BINARY),
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        // Expected nullCount schema: all fields converted to LONG
        let expected_null_count = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("is_active", DataType::LONG),
            StructField::nullable("metadata", DataType::LONG),
        ])
        .unwrap();

        // Expected minValues/maxValues schema: only eligible fields (no binary)
        let expected_min_max = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("is_active", DataType::BOOLEAN),
        ])
        .unwrap();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", expected_null_count),
            StructField::nullable("minValues", expected_min_max.clone()),
            StructField::nullable("maxValues", expected_min_max),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_nested_different_fields_in_null_vs_minmax() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a nested schema where some nested fields are eligible for min/max and others aren't
        let user_struct = StructType::try_new([
            StructField::nullable("name", DataType::STRING), // eligible for min/max
            StructField::nullable("is_admin", DataType::BOOLEAN), // eligible for min/max
            StructField::nullable("age", DataType::INTEGER), // eligible for min/max
            StructField::nullable("profile_pic", DataType::BINARY), // NOT eligible for min/max
        ])
        .unwrap();

        let file_schema = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("user", DataType::Struct(Box::new(user_struct.clone()))),
            StructField::nullable("is_deleted", DataType::BOOLEAN), // eligible for min/max
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        // Expected nullCount schema: all fields converted to LONG, maintaining structure
        let expected_null_user = StructType::try_new([
            StructField::nullable("name", DataType::LONG),
            StructField::nullable("is_admin", DataType::LONG),
            StructField::nullable("age", DataType::LONG),
            StructField::nullable("profile_pic", DataType::LONG),
        ])
        .unwrap();
        let expected_null_count = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("user", DataType::Struct(Box::new(expected_null_user))),
            StructField::nullable("is_deleted", DataType::LONG),
        ])
        .unwrap();

        // Expected minValues/maxValues schema: only eligible fields
        let expected_minmax_user = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("is_admin", DataType::BOOLEAN),
            StructField::nullable("age", DataType::INTEGER),
        ])
        .unwrap();
        let expected_min_max = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("user", DataType::Struct(Box::new(expected_minmax_user))),
            StructField::nullable("is_deleted", DataType::BOOLEAN),
        ])
        .unwrap();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", expected_null_count),
            StructField::nullable("minValues", expected_min_max.clone()),
            StructField::nullable("maxValues", expected_min_max),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    #[test]
    fn test_stats_schema_only_non_eligible_fields() {
        let properties: TableProperties = [("key", "value")].into();

        // Create a schema with only fields that are NOT eligible for min/max skipping
        let file_schema = StructType::try_new([
            StructField::nullable("metadata", DataType::BINARY),
            StructField::nullable(
                "tags",
                DataType::Array(Box::new(ArrayType::new(DataType::STRING, false))),
            ),
        ])
        .unwrap();

        let stats_schema = stats_schema(&file_schema, &properties);

        // Expected nullCount schema: all fields converted to LONG
        let expected_null_count = StructType::try_new([
            StructField::nullable("metadata", DataType::LONG),
            StructField::nullable("tags", DataType::LONG),
        ])
        .unwrap();

        // Expected minValues/maxValues schema: empty since no fields are eligible
        // Since there are no eligible fields, minValues and maxValues should not be present
        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", expected_null_count),
            // No minValues or maxValues fields since no primitive fields are eligible
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema);
    }

    /// A struct whose leaves are all ineligible for min/max stats is dropped from
    /// `minValues`/`maxValues`. Keeping it as an empty struct produced zero-length struct
    /// arrays in `stats_parsed`. See delta-io/delta-rs#3237.
    #[test]
    fn test_stats_schema_drops_nested_struct_without_eligible_fields() {
        let properties: TableProperties = [("key", "value")].into();
        // `payload` holds a single binary leaf, so it has no min/max eligible leaf at all.
        let payload =
            StructType::try_new([StructField::nullable("data", DataType::BINARY)]).unwrap();
        let file_schema = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable("payload", DataType::Struct(Box::new(payload))),
        ])
        .unwrap();

        // `nullCount` counts every leaf, so it still carries `payload`.
        let null_count = StructType::try_new([
            StructField::nullable("id", DataType::LONG),
            StructField::nullable(
                "payload",
                DataType::Struct(Box::new(
                    StructType::try_new([StructField::nullable("data", DataType::LONG)]).unwrap(),
                )),
            ),
        ])
        .unwrap();
        // `payload` is absent here: it is dropped, not kept as an empty struct.
        let min_max_without_payload =
            StructType::try_new([StructField::nullable("id", DataType::LONG)]).unwrap();

        let expected = StructType::try_new([
            StructField::nullable("numRecords", DataType::LONG),
            StructField::nullable("nullCount", null_count),
            StructField::nullable("minValues", min_max_without_payload.clone()),
            StructField::nullable("maxValues", min_max_without_payload),
        ])
        .unwrap();

        assert_eq!(&expected, &stats_schema(&file_schema, &properties));
    }

    #[test]
    fn test_partitions_schema() -> DeltaResultLocal<()> {
        let logical_schema = StructType::try_new([
            StructField::nullable("name", DataType::STRING),
            StructField::nullable("age", DataType::INTEGER),
        ])
        .unwrap();

        let result = partitions_schema(&logical_schema, &[])?;
        assert_eq!(None, result);
        Ok(())
    }

    #[tokio::test]
    async fn test_partition_schema2() {
        let schema = StructType::try_new(vec![
            StructField::new("id", DataType::LONG, true),
            StructField::new("name", DataType::STRING, true),
            StructField::new("date", DataType::DATE, true),
        ])
        .unwrap();

        let partition_columns = vec!["date".to_string()];
        let expected =
            StructType::try_new(vec![StructField::new("date", DataType::DATE, true)]).unwrap();
        assert_eq!(
            partitions_schema(&schema, &partition_columns).unwrap(),
            Some(expected)
        );

        assert_eq!(partitions_schema(&schema, &[]).unwrap(), None);
    }
}
