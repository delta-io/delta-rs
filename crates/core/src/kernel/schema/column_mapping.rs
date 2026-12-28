//! Column mapping annotations of table schemas

use std::borrow::Cow;

use delta_kernel::table_features::{
    ColumnMappingMode, assign_column_mapping_metadata, find_max_column_id_in_schema,
    validate_schema_column_mapping,
};
use delta_kernel::transforms::{SchemaTransform, transform_output_type};

use super::{ArrayType, ColumnMetadataKey, DataType, MapType, StructField, StructType};
use crate::DeltaResult;

/// The table property with the largest column id the table has assigned so far.
pub(crate) const COLUMN_MAPPING_MAX_COLUMN_ID: &str = "delta.columnMapping.maxColumnId";

/// Every annotation that only means something on a column-mapped table.
const COLUMN_MAPPING_KEYS: [ColumnMetadataKey; 5] = [
    ColumnMetadataKey::ColumnMappingId,
    ColumnMetadataKey::ColumnMappingPhysicalName,
    ColumnMetadataKey::ColumnMappingNestedIds,
    ColumnMetadataKey::ParquetFieldId,
    ColumnMetadataKey::ParquetFieldNestedIds,
];

/// The annotations that are stored in the table schema.
const ASSIGNED_KEYS: [ColumnMetadataKey; 3] = [
    ColumnMetadataKey::ColumnMappingId,
    ColumnMetadataKey::ColumnMappingPhysicalName,
    ColumnMetadataKey::ColumnMappingNestedIds,
];

struct DropColumnMappingMetadata;

impl<'a> SchemaTransform<'a> for DropColumnMappingMetadata {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Cow<'a, StructField> {
        let mut field = self.recurse_into_struct_field(field).into_owned();
        for key in &COLUMN_MAPPING_KEYS {
            field.metadata.remove(key.as_ref());
        }
        Cow::Owned(field)
    }
}

/// Removes the column mapping annotations from every field, nested fields included.
pub(crate) fn drop_column_mapping_metadata(schema: &StructType) -> StructType {
    DropColumnMappingMetadata
        .transform_struct(schema)
        .into_owned()
}

/// Which fields of the current table schema hand their column id and physical name to the field
/// with the same path in the new schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColumnMappingReuse {
    /// Every field that is still there. The existing data files stay in the table, so their
    /// columns must keep resolving.
    Always,
    /// Only the fields whose type did not change. A field with a new type is a new column.
    UnchangedType,
}

/// Annotates `schema` for a column-mapped table whose schema is `current`.
///
/// The annotations on `schema` itself are ignored. Fields found in `current` take theirs from
/// there, as told by `reuse`. All other fields get a new column id, counted from the larger of
/// `max_column_id` and the ids in `current`, and a new physical name. Returns the schema with
/// the new `delta.columnMapping.maxColumnId`.
pub(crate) fn assign_column_mapping(
    schema: &StructType,
    current: &StructType,
    max_column_id: Option<i64>,
    mode: ColumnMappingMode,
    reuse: ColumnMappingReuse,
) -> DeltaResult<(StructType, i64)> {
    let schema = reuse_struct(schema, Some(current), reuse)?;
    let max_column_id = find_max_column_id_in_schema(current).max(max_column_id);
    assign_missing_column_mapping(&schema, max_column_id, mode)
}

/// Gives every field of `schema` that has no column id or physical name a new one.
///
/// The fields that are annotated keep their annotations. New column ids are counted from the
/// larger of `max_column_id` and the ids in `schema`. Returns the schema with the new
/// `delta.columnMapping.maxColumnId`.
pub(crate) fn assign_missing_column_mapping(
    schema: &StructType,
    max_column_id: Option<i64>,
    mode: ColumnMappingMode,
) -> DeltaResult<(StructType, i64)> {
    let mut max_id = find_max_column_id_in_schema(schema)
        .max(max_column_id)
        .unwrap_or(0);
    let schema = assign_column_mapping_metadata(schema, &mut max_id, false)?;
    validate_schema_column_mapping(&schema, mode)?;
    Ok((schema, max_id))
}

fn reuse_struct(
    schema: &StructType,
    current: Option<&StructType>,
    reuse: ColumnMappingReuse,
) -> DeltaResult<StructType> {
    let fields = schema
        .fields()
        .map(|field| {
            let current = current.and_then(|current| current.field(field.name()));
            reuse_field(field, current, reuse)
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(StructType::try_new(fields)?)
}

fn reuse_field(
    field: &StructField,
    current: Option<&StructField>,
    reuse: ColumnMappingReuse,
) -> DeltaResult<StructField> {
    let mut new_field = field.clone();
    for key in &COLUMN_MAPPING_KEYS {
        new_field.metadata.remove(key.as_ref());
    }
    new_field.data_type = reuse_type(
        field.data_type(),
        current.map(StructField::data_type),
        reuse,
    )?;

    let Some(current) = current else {
        return Ok(new_field);
    };
    let reused = match reuse {
        ColumnMappingReuse::Always => true,
        ColumnMappingReuse::UnchangedType => {
            reuse_type(current.data_type(), None, reuse)?
                == reuse_type(field.data_type(), None, reuse)?
        }
    };
    if reused {
        for key in &ASSIGNED_KEYS {
            if let Some(value) = current.metadata.get(key.as_ref()) {
                new_field
                    .metadata
                    .insert(key.as_ref().to_string().into(), value.clone());
            }
        }
    }
    Ok(new_field)
}

fn reuse_type(
    data_type: &DataType,
    current: Option<&DataType>,
    reuse: ColumnMappingReuse,
) -> DeltaResult<DataType> {
    Ok(match data_type {
        DataType::Struct(fields) => {
            let current = match current {
                Some(DataType::Struct(current)) => Some(current.as_ref()),
                _ => None,
            };
            DataType::Struct(Box::new(reuse_struct(fields, current, reuse)?))
        }
        DataType::Array(array) => {
            let current = match current {
                Some(DataType::Array(current)) => Some(current.element_type()),
                _ => None,
            };
            DataType::Array(Box::new(ArrayType::new(
                reuse_type(array.element_type(), current, reuse)?,
                array.contains_null(),
            )))
        }
        DataType::Map(map) => {
            let (current_key, current_value) = match current {
                Some(DataType::Map(current)) => {
                    (Some(current.key_type()), Some(current.value_type()))
                }
                _ => (None, None),
            };
            DataType::Map(Box::new(MapType::new(
                reuse_type(map.key_type(), current_key, reuse)?,
                reuse_type(map.value_type(), current_value, reuse)?,
                map.value_contains_null(),
            )))
        }
        other => other.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{column_mapping_test_field, column_mapping_test_field_with_type};

    fn current() -> StructType {
        let address =
            StructType::try_new([column_mapping_test_field("zip", "col-zip", 3)]).unwrap();
        StructType::try_new([
            column_mapping_test_field("id", "col-id", 1),
            column_mapping_test_field_with_type("address", "col-address", 2, address.into()),
        ])
        .unwrap()
    }

    fn nested<'a>(schema: &'a StructType, parent: &str, name: &str) -> Option<&'a StructField> {
        match schema.field(parent)?.data_type() {
            DataType::Struct(fields) => fields.field(name),
            _ => None,
        }
    }

    /// Fields of the current schema keep their annotations whatever the new schema carries, and
    /// added fields continue from the largest id.
    #[test]
    fn test_reuse_always() -> DeltaResult<()> {
        let current = current();
        let address = StructType::try_new([
            StructField::nullable("zip", DataType::LONG),
            StructField::nullable("city", DataType::STRING),
        ])?;
        let schema = StructType::try_new([
            column_mapping_test_field("id", "col-stale", 9),
            StructField::nullable("address", address),
            StructField::nullable("name", DataType::STRING),
        ])?;

        let (schema, max_id) = assign_column_mapping(
            &schema,
            &current,
            Some(5),
            ColumnMappingMode::Name,
            ColumnMappingReuse::Always,
        )?;

        assert_eq!(schema.field("id"), current.field("id"));
        assert_eq!(
            schema.field("address").map(StructField::metadata),
            current.field("address").map(StructField::metadata)
        );
        assert_eq!(
            nested(&schema, "address", "zip").map(StructField::metadata),
            nested(&current, "address", "zip").map(StructField::metadata)
        );
        assert_eq!(
            nested(&schema, "address", "city").and_then(StructField::column_mapping_id),
            Some(6)
        );
        assert_eq!(
            schema
                .field("name")
                .and_then(StructField::column_mapping_id),
            Some(7)
        );
        assert_eq!(max_id, 7);

        Ok(())
    }

    /// A field whose type changed is a new column, a field with the same type is not.
    #[test]
    fn test_reuse_unchanged_type() -> DeltaResult<()> {
        let current = current();
        let address = StructType::try_new([StructField::nullable("zip", DataType::STRING)])?;
        let schema = StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("address", address),
        ])?;

        let (schema, max_id) = assign_column_mapping(
            &schema,
            &current,
            None,
            ColumnMappingMode::Name,
            ColumnMappingReuse::UnchangedType,
        )?;

        assert_eq!(schema.field("id"), current.field("id"));
        assert_eq!(
            schema
                .field("address")
                .and_then(StructField::column_mapping_id),
            Some(4)
        );
        assert_eq!(
            nested(&schema, "address", "zip").and_then(StructField::column_mapping_id),
            Some(5)
        );
        assert_eq!(max_id, 5);

        Ok(())
    }
}
