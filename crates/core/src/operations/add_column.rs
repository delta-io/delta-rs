//! Add a new column to a table

use delta_kernel::schema::StructType;
use delta_kernel::table_features::ColumnMappingMode;
use futures::future::BoxFuture;
use itertools::Itertools;
use std::sync::Arc;

use crate::kernel::schema::column_mapping::{
    COLUMN_MAPPING_MAX_COLUMN_ID, assign_missing_column_mapping,
};
use crate::kernel::schema::merge_delta_struct;
use crate::kernel::transaction::CommitProperties;
use crate::kernel::{
    Action, ColumnMetadataKey, Metadata, MetadataExt as _, MetadataValue, Snapshot,
    SnapshotMetadataRef, StructField, resolve_snapshot,
};
use crate::logstore::LogStoreRef;
use crate::operations::{commit_actions_in_scope, schema_change_actions};
use crate::protocol::DeltaOperation;
use crate::{DeltaResult, DeltaTable, DeltaTableError};

/// Add new columns and/or nested fields to a table
pub struct AddColumnBuilder {
    /// A snapshot of the table's state
    snapshot: Option<Arc<Snapshot>>,
    /// Fields to add/merge into schema
    fields: Option<Vec<StructField>>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
}

impl AddColumnBuilder {
    /// Create a new builder
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<Arc<Snapshot>>) -> Self {
        Self {
            snapshot,
            log_store,
            fields: None,
            commit_properties: CommitProperties::default(),
        }
    }

    /// Specify the fields to be added
    pub fn with_fields(mut self, fields: impl IntoIterator<Item = StructField> + Clone) -> Self {
        self.fields = Some(fields.into_iter().collect());
        self
    }
    /// Additional metadata to be added to commit info
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }
}

/// Reject `fields` when one of them is a generated column: the rows that are already in the
/// table have no value for it.
pub(super) fn ensure_no_generated_columns<'a>(
    fields: impl IntoIterator<Item = &'a StructField>,
) -> DeltaResult<()> {
    let generation_expression = ColumnMetadataKey::GenerationExpression.as_ref();
    if fields.into_iter().any(|field| {
        matches!(
            field.metadata.get(generation_expression),
            Some(MetadataValue::String(_))
        )
    }) {
        return Err(DeltaTableError::Generic(
            "New columns cannot be a generated column".to_string(),
        ));
    }
    Ok(())
}

/// On a column-mapped table, give the fields of `schema` that have no column id and physical
/// name new ones, and record the largest column id in `metadata`.
///
/// Existing fields keep their column id and physical name, only the added fields get new ones.
pub(super) fn assign_column_mapping_to_added_fields(
    snapshot: &SnapshotMetadataRef<'_>,
    schema: StructType,
    metadata: Metadata,
) -> DeltaResult<(StructType, Metadata)> {
    let column_mapping_mode = snapshot.table_configuration.column_mapping_mode();
    if column_mapping_mode == ColumnMappingMode::None {
        return Ok((schema, metadata));
    }
    let (schema, max_id) = assign_missing_column_mapping(
        &schema,
        snapshot
            .table_configuration
            .table_properties()
            .column_mapping_max_column_id,
        column_mapping_mode,
    )?;
    let metadata =
        metadata.add_config_key(COLUMN_MAPPING_MAX_COLUMN_ID.to_string(), max_id.to_string())?;
    Ok((schema, metadata))
}

fn plan_add_column_actions(
    snapshot: SnapshotMetadataRef<'_>,
    fields: Vec<StructField>,
) -> DeltaResult<(Vec<Action>, DeltaOperation)> {
    let fields_right = &StructType::try_new(fields.clone())?;
    ensure_no_generated_columns(fields_right.fields())?;

    let table_schema = snapshot.table_configuration.logical_schema();
    let new_table_schema = merge_delta_struct(table_schema.as_ref(), fields_right)?;
    let (new_table_schema, metadata) = assign_column_mapping_to_added_fields(
        &snapshot,
        new_table_schema,
        snapshot.metadata.clone(),
    )?;

    let operation = DeltaOperation::AddColumn {
        fields: fields.into_iter().collect_vec(),
    };
    let actions = schema_change_actions(&snapshot, metadata, new_table_schema)?;

    Ok((actions, operation))
}

impl std::future::IntoFuture for AddColumnBuilder {
    type Output = DeltaResult<DeltaTable>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;
            let fields = match this.fields.clone() {
                Some(v) => v,
                None => return Err(DeltaTableError::Generic("No fields provided".to_string())),
            };
            let (actions, operation) = plan_add_column_actions(snapshot.metadata_state(), fields)?;

            commit_actions_in_scope(
                &this.log_store,
                &snapshot,
                this.commit_properties,
                actions,
                operation,
            )
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use delta_kernel::table_features::validate_schema_column_mapping;

    use super::*;
    use crate::kernel::DataType;

    /// Added fields, nested ones included, get the next column ids while existing fields keep
    /// theirs.
    #[tokio::test]
    async fn test_add_columns_assigns_column_mapping_metadata() -> DeltaResult<()> {
        let address = StructType::try_new([StructField::nullable("city", DataType::STRING)])?;
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns([
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("address", address),
            ])
            .with_configuration([("delta.columnMapping.mode", Some("name"))])
            .await?;
        let before = table.state()?.schema();

        let zip = StructType::try_new([StructField::nullable("zip", DataType::STRING)])?;
        let table = table
            .add_columns()
            .with_fields([
                StructField::nullable("address", zip),
                StructField::nullable("name", DataType::STRING),
            ])
            .await?;

        let snapshot = table.state()?;
        let schema = snapshot.schema();
        validate_schema_column_mapping(&schema, ColumnMappingMode::Name)?;
        assert_eq!(schema.field("id"), before.field("id"));
        assert_eq!(
            schema
                .field("name")
                .and_then(StructField::column_mapping_id),
            Some(5)
        );
        assert_eq!(
            snapshot
                .metadata()
                .configuration()
                .get("delta.columnMapping.maxColumnId")
                .map(String::as_str),
            Some("5")
        );

        Ok(())
    }
}
