use arrow::array::{Int32Array, StringArray};
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use arrow::record_batch::RecordBatch;
use delta_kernel::table_features::validate_schema_column_mapping;
use futures::TryStreamExt as _;
use rstest::rstest;

use crate::kernel::MetadataValue;
use crate::table::config::TableProperty;
use crate::writer::test_utils::TestResult;

use super::*;

fn int_field(name: &str) -> StructField {
    StructField::nullable(name, DataType::INTEGER)
}

fn string_field(name: &str) -> StructField {
    StructField::nullable(name, DataType::STRING)
}

/// The struct column `s` of `fields`.
fn s(fields: impl IntoIterator<Item = StructField>) -> StructField {
    StructField::nullable("s", StructType::try_new(fields).unwrap())
}

/// A table without column mapping and the columns `id`, which is not nullable, and `value`.
async fn table() -> DeltaResult<DeltaTable> {
    DeltaTable::new_in_memory()
        .create()
        .with_columns([
            StructField::not_null("id", DataType::INTEGER),
            string_field("value"),
        ])
        .await
}

/// A column-mapped table with the columns `id`, `value` and the struct `s` of the fields `a`
/// and `b`.
async fn column_mapped_table() -> DeltaResult<DeltaTable> {
    DeltaTable::new_in_memory()
        .create()
        .with_columns([
            int_field("id"),
            string_field("value"),
            s([int_field("a"), int_field("b")]),
        ])
        .with_configuration_property(TableProperty::ColumnMappingMode, Some("name"))
        .await
}

async fn replace_error(table: DeltaTable, columns: Vec<StructField>) -> String {
    table
        .replace_columns()
        .with_columns(columns)
        .await
        .unwrap_err()
        .to_string()
}

#[tokio::test]
async fn replace_columns_reorders_relaxes_and_comments_columns() -> TestResult {
    let table = table().await?;

    let table = table
        .replace_columns()
        .with_columns([
            string_field("value").with_metadata([("comment", "the value")]),
            int_field("id"),
        ])
        .await?;

    let schema = table.state()?.schema();
    assert_eq!(
        schema.fields().map(|field| field.name()).collect_vec(),
        ["value", "id"]
    );
    assert!(schema.field("id").unwrap().is_nullable());
    assert_eq!(
        schema.field("value").unwrap().metadata.get("comment"),
        Some(&MetadataValue::String("the value".to_string()))
    );

    let history: Vec<_> = table.history(Some(1)).try_collect().await?;
    assert_eq!(history[0].operation.as_deref(), Some("REPLACE COLUMNS"));
    let columns = &history[0].operation_parameters.as_ref().unwrap()["columns"];
    let columns: Vec<StructField> = serde_json::from_str(columns.as_str().unwrap())?;
    assert_eq!(
        columns.iter().map(StructField::name).collect_vec(),
        ["value", "id"]
    );
    Ok(())
}

#[tokio::test]
async fn replace_columns_with_the_columns_of_the_table_commits_nothing() -> TestResult {
    let table = table().await?;
    let columns = table.state()?.schema().fields().cloned().collect_vec();

    let replaced = table
        .clone()
        .replace_columns()
        .with_columns(columns)
        .await?;

    assert_eq!(replaced.version(), table.version());
    Ok(())
}

#[rstest]
#[case::columns(vec![string_field("value"), int_field("id"), s([int_field("a"), int_field("b")])])]
#[case::struct_fields(vec![int_field("id"), string_field("value"), s([int_field("b"), int_field("a")])])]
#[tokio::test]
async fn replace_columns_that_only_reorders_is_committed(
    #[case] columns: Vec<StructField>,
) -> TestResult {
    let table = column_mapped_table().await?;

    let table = table
        .replace_columns()
        .with_columns(columns.clone())
        .await?;

    assert_eq!(table.version(), Some(1));
    let names = |fields: &StructType| fields.field_names().cloned().collect_vec();
    let struct_names = |field: &StructField| match field.data_type() {
        DataType::Struct(fields) => names(fields),
        _ => panic!("s should be a struct"),
    };
    let schema = table.state()?.schema();
    assert_eq!(
        names(&schema),
        columns.iter().map(|c| c.name().clone()).collect_vec()
    );
    assert_eq!(
        struct_names(schema.field("s").unwrap()),
        struct_names(&columns[2])
    );
    Ok(())
}

#[tokio::test]
async fn replace_columns_adds_and_drops_fields_in_one_commit() -> TestResult {
    let table = column_mapped_table().await?;
    let before = table.state()?.schema();
    let a = ColumnName::new(["s", "a"]);
    let b = ColumnName::new(["s", "b"]);

    // `name` carries the annotations of the dropped `s.b`: a new column must not take over
    // the column id and physical name of another one.
    let mut name = string_field("name");
    name.metadata = before.field_at(&b)?.metadata.clone();
    let table = table
        .replace_columns()
        .with_columns([
            int_field("id"),
            string_field("value"),
            s([int_field("a")]),
            name,
        ])
        .await?;

    let snapshot = table.state()?;
    let schema = snapshot.schema();
    validate_schema_column_mapping(&schema, ColumnMappingMode::Name)?;
    assert_eq!(schema.field("id"), before.field("id"));
    assert_eq!(schema.field_at(&a)?, before.field_at(&a)?);
    assert!(schema.field_at(&b).is_err());
    assert_eq!(
        schema
            .field("name")
            .and_then(StructField::column_mapping_id),
        Some(6)
    );
    assert_eq!(
        snapshot.table_config().column_mapping_max_column_id,
        Some(6)
    );
    assert_eq!(table.version(), Some(1));
    Ok(())
}

#[tokio::test]
async fn replace_columns_requires_column_mapping_to_drop() -> TestResult {
    let err = replace_error(table().await?, vec![int_field("id")]).await;

    assert!(
        err.contains("'REPLACE COLUMNS that drops columns' requires column mapping"),
        "got: {err}"
    );
    Ok(())
}

/// The columns of [`column_mapped_table`] and `field`.
fn table_columns_and(field: StructField) -> Vec<StructField> {
    vec![
        int_field("id"),
        string_field("value"),
        s([int_field("a"), int_field("b")]),
        field,
    ]
}

#[rstest]
#[case::non_nullable_new_column(
    table_columns_and(StructField::not_null("name", DataType::STRING)),
    "Cannot add column 'name' as non-nullable"
)]
#[case::generated_new_column(
    table_columns_and(
        int_field("doubled").with_metadata([("delta.generationExpression", "id * 2")])
    ),
    "New columns cannot be a generated column"
)]
#[case::renamed_field(
    vec![int_field("id"), string_field("value"), s([int_field("a"), int_field("c")])],
    "it is ambiguous whether 's.b' is dropped and 's.c' is added"
)]
#[case::struct_without_fields(
    vec![int_field("id"), string_field("value"), s([])],
    "Cannot drop every field of 's'"
)]
#[case::new_struct_without_fields(
    table_columns_and(StructField::nullable("t", StructType::try_new([]).unwrap())),
    "Cannot add column 't' with a struct that has no fields"
)]
#[case::new_array_of_structs_without_fields(
    table_columns_and(StructField::nullable(
        "t",
        ArrayType::new(StructType::try_new([]).unwrap(), true)
    )),
    "Cannot add column 't' with a struct that has no fields"
)]
#[case::no_columns(vec![], "No columns provided")]
#[tokio::test]
async fn replace_columns_rejects_columns_that_the_table_cannot_take(
    #[case] columns: Vec<StructField>,
    #[case] expected: &str,
) -> TestResult {
    let err = replace_error(column_mapped_table().await?, columns).await;

    assert!(err.contains(expected), "expected: {expected}, got: {err}");
    Ok(())
}

/// A kind of data type, with one type of that kind.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Primitive,
    Struct,
    Array,
    Map,
    Variant,
}

impl Kind {
    fn data_type(self) -> DataType {
        match self {
            Kind::Primitive => DataType::INTEGER,
            Kind::Struct => StructType::try_new([int_field("x")]).unwrap().into(),
            Kind::Array => ArrayType::new(DataType::INTEGER, true).into(),
            Kind::Map => MapType::new(DataType::STRING, DataType::INTEGER, true).into(),
            Kind::Variant => DataType::unshredded_variant(),
        }
    }
}

/// Where a type sits in the column `c`.
#[derive(Clone, Copy, Debug)]
enum Position {
    Column,
    StructField,
    ArrayElement,
    MapKey,
    MapValue,
}

impl Position {
    /// The schema of a table whose column `c` holds `data_type` at this position. `nullable`
    /// tells if there can be nulls at this position, which a map key never allows.
    fn schema(self, data_type: DataType, nullable: bool) -> StructType {
        let column = match self {
            Position::Column => StructField::new("c", data_type, nullable),
            Position::StructField => s([StructField::new("f", data_type, nullable)]).with_name("c"),
            Position::ArrayElement => {
                StructField::nullable("c", ArrayType::new(data_type, nullable))
            }
            Position::MapKey => {
                StructField::nullable("c", MapType::new(data_type, DataType::STRING, true))
            }
            Position::MapValue => {
                StructField::nullable("c", MapType::new(DataType::STRING, data_type, nullable))
            }
        };
        StructType::try_new([column]).unwrap()
    }

    /// The name of this position in an error message.
    fn name(self) -> &'static str {
        match self {
            Position::Column => "c",
            Position::StructField => "c.f",
            Position::ArrayElement => "c.element",
            Position::MapKey => "c.key",
            Position::MapValue => "c.value",
        }
    }
}

/// Replace the type `current` at `position` with `new`: the type is kept when they are the
/// same, and any other type is rejected, since no data file is rewritten.
fn assert_only_the_same_type_is_accepted(position: Position, current: DataType, new: DataType) {
    let schema = position.schema(current.clone(), true);

    let result =
        ReplaceFields::default().replace_struct(&schema, &position.schema(new.clone(), true));

    if current == new {
        assert_eq!(result.unwrap(), schema);
    } else {
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Generic DeltaTable error: Cannot change the type of column '{}' from {current} \
                 to {new}",
                position.name()
            )
        );
    }
}

#[rstest]
fn replace_columns_accepts_only_the_same_kind_of_type(
    #[values(
        Position::Column,
        Position::StructField,
        Position::ArrayElement,
        Position::MapKey,
        Position::MapValue
    )]
    position: Position,
    #[values(Kind::Primitive, Kind::Struct, Kind::Array, Kind::Map, Kind::Variant)] current: Kind,
    #[values(Kind::Primitive, Kind::Struct, Kind::Array, Kind::Map, Kind::Variant)] new: Kind,
) {
    assert_only_the_same_type_is_accepted(position, current.data_type(), new.data_type());
}

fn decimal(precision: u8) -> DataType {
    DataType::decimal(precision, 2).unwrap()
}

/// This includes the changes that type widening allows, which is not supported.
#[rstest]
fn replace_columns_accepts_only_the_same_primitive_type(
    #[values(
        DataType::STRING,
        DataType::LONG,
        DataType::INTEGER,
        DataType::SHORT,
        DataType::BYTE,
        DataType::FLOAT,
        DataType::DOUBLE,
        DataType::BOOLEAN,
        DataType::BINARY,
        DataType::DATE,
        DataType::TIMESTAMP,
        DataType::TIMESTAMP_NTZ,
        decimal(10),
        decimal(12)
    )]
    current: DataType,
    #[values(
        DataType::STRING,
        DataType::LONG,
        DataType::INTEGER,
        DataType::SHORT,
        DataType::BYTE,
        DataType::FLOAT,
        DataType::DOUBLE,
        DataType::BOOLEAN,
        DataType::BINARY,
        DataType::DATE,
        DataType::TIMESTAMP,
        DataType::TIMESTAMP_NTZ,
        decimal(10),
        decimal(12)
    )]
    new: DataType,
) {
    assert_only_the_same_type_is_accepted(Position::Column, current, new);
}

#[rstest]
fn replace_columns_only_relaxes_nullability(
    #[values(
        Position::Column,
        Position::StructField,
        Position::ArrayElement,
        Position::MapValue
    )]
    position: Position,
    #[values(false, true)] current: bool,
    #[values(false, true)] new: bool,
) {
    let schema = |nullable: bool| position.schema(DataType::INTEGER, nullable);

    let result = ReplaceFields::default().replace_struct(&schema(current), &schema(new));

    if current && !new {
        assert_eq!(
            result.unwrap_err().to_string(),
            format!(
                "Generic DeltaTable error: Cannot change column '{}' from nullable to \
                 non-nullable",
                position.name()
            )
        );
    } else {
        assert_eq!(result.unwrap(), schema(new));
    }
}

#[tokio::test]
async fn replace_columns_drops_fields_in_arrays_and_maps() -> TestResult {
    let columns = |fields: &[&str]| {
        let element = || StructType::try_new(fields.iter().copied().map(int_field)).unwrap();
        vec![
            StructField::nullable("points", ArrayType::new(element(), true)),
            StructField::nullable("tags", MapType::new(DataType::STRING, element(), true)),
        ]
    };
    let table = DeltaTable::new_in_memory()
        .create()
        .with_columns(columns(&["x", "y"]))
        .with_configuration_property(TableProperty::ColumnMappingMode, Some("name"))
        .await?;

    let table = table
        .replace_columns()
        .with_columns(columns(&["x"]))
        .await?;

    let schema = table.state()?.schema();
    validate_schema_column_mapping(&schema, ColumnMappingMode::Name)?;
    let DataType::Array(points) = schema.field("points").unwrap().data_type() else {
        panic!("points should be an array");
    };
    let DataType::Map(tags) = schema.field("tags").unwrap().data_type() else {
        panic!("tags should be a map");
    };
    for element in [points.element_type(), tags.value_type()] {
        let DataType::Struct(fields) = element else {
            panic!("the structs should be kept");
        };
        assert_eq!(fields.fields().map(|f| f.name()).collect_vec(), ["x"]);
    }
    Ok(())
}

#[tokio::test]
async fn replace_columns_updates_what_depends_on_a_dropped_column() -> TestResult {
    let s = || s([int_field("a"), int_field("b")]);
    let table = DeltaTable::new_in_memory()
        .create()
        .with_columns([int_field("id"), string_field("value"), s()])
        .with_configuration_property(TableProperty::ColumnMappingMode, Some("name"))
        .with_configuration_property(TableProperty::DataSkippingStatsColumns, Some("id,value"))
        .await?
        .add_constraint()
        .with_constraint("value_not_empty", "value != ''")
        .with_constraint("id_below_a", "id < s.a")
        .await?;

    let err = replace_error(table.clone(), vec![string_field("value"), s()]).await;
    assert!(
        err.contains("Cannot drop column 'id': it is referenced by the check constraint"),
        "got: {err}"
    );

    let table = table
        .replace_columns()
        .with_columns([int_field("id"), s()])
        .await?;

    let snapshot = table.state()?;
    let configuration = snapshot.metadata().configuration();
    assert!(!configuration.contains_key("delta.constraints.value_not_empty"));
    assert!(configuration.contains_key("delta.constraints.id_below_a"));
    assert_eq!(
        configuration
            .get("delta.dataSkippingStatsColumns")
            .map(String::as_str),
        Some("id")
    );
    Ok(())
}

#[tokio::test]
async fn replace_columns_does_not_conflict_with_a_concurrent_delete() -> TestResult {
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int32, false),
            Field::new("value", ArrowDataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )?;
    let table = table().await?.write(vec![batch]).await?;
    let stale = table.clone();
    table.delete().with_predicate("id = 1").await?;

    // Replacing the columns reads no files, so the DELETE that removed a file must not
    // conflict with it.
    let table = stale
        .replace_columns()
        .with_columns([string_field("value"), int_field("id")])
        .await?;

    assert!(table.state()?.schema().field("id").unwrap().is_nullable());
    Ok(())
}
