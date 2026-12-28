//! Add a new column to a table

use delta_kernel::schema::StructType;
use delta_kernel::table_features::{
    ColumnMappingMode, assign_column_mapping_metadata, find_max_column_id_in_schema,
    validate_schema_column_mapping,
};
use futures::future::BoxFuture;
use itertools::Itertools;
use std::sync::Arc;

use crate::kernel::schema::merge_delta_struct;
use crate::kernel::transaction::CommitProperties;
use crate::kernel::{
    Action, EagerSnapshot, MetadataExt as _, ProtocolExt as _, SnapshotMetadataRef, StructField,
    StructTypeExt, resolve_snapshot,
};
use crate::logstore::LogStoreRef;
use crate::operations::commit_actions_in_scope;
use crate::protocol::DeltaOperation;
use crate::{DeltaResult, DeltaTable, DeltaTableError};

/// Add new columns and/or nested fields to a table
pub struct AddColumnBuilder {
    /// A snapshot of the table's state
    snapshot: Option<EagerSnapshot>,
    /// Fields to add/merge into schema
    fields: Option<Vec<StructField>>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
}

impl AddColumnBuilder {
    /// Create a new builder
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<EagerSnapshot>) -> Self {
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

fn plan_add_column_actions(
    snapshot: SnapshotMetadataRef<'_>,
    fields: Vec<StructField>,
) -> DeltaResult<(Vec<Action>, DeltaOperation)> {
    let mut metadata = snapshot.metadata.clone();
    let fields_right = &StructType::try_new(fields.clone())?;

    if !fields_right
        .get_generated_columns()
        .unwrap_or_default()
        .is_empty()
    {
        return Err(DeltaTableError::Generic(
            "New columns cannot be a generated column".to_string(),
        ));
    }

    let table_schema = snapshot.table_configuration.logical_schema();
    let mut new_table_schema = merge_delta_struct(table_schema.as_ref(), fields_right)?;

    // Existing fields keep their column id and physical name, only the added fields get new ones.
    let column_mapping_mode = snapshot.table_configuration.column_mapping_mode();
    if column_mapping_mode != ColumnMappingMode::None {
        let mut max_id = find_max_column_id_in_schema(&new_table_schema)
            .max(
                snapshot
                    .table_configuration
                    .table_properties()
                    .column_mapping_max_column_id,
            )
            .unwrap_or(0);
        new_table_schema = assign_column_mapping_metadata(&new_table_schema, &mut max_id, false)?;
        validate_schema_column_mapping(&new_table_schema, column_mapping_mode)?;
        metadata = metadata.add_config_key(
            "delta.columnMapping.maxColumnId".to_string(),
            max_id.to_string(),
        )?;
    }

    let current_protocol = snapshot.protocol;
    let new_protocol = current_protocol
        .clone()
        .apply_column_metadata_to_protocol(&new_table_schema)?
        .move_table_properties_into_features(metadata.configuration());

    let operation = DeltaOperation::AddColumn {
        fields: fields.into_iter().collect_vec(),
    };

    metadata = metadata.with_schema(Arc::new(new_table_schema))?;

    let mut actions = vec![metadata.into()];

    if current_protocol != &new_protocol {
        actions.push(new_protocol.into())
    }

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
            let (actions, operation) =
                plan_add_column_actions(snapshot.snapshot().metadata_state(), fields)?;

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
        let before = table.snapshot()?.schema();

        let zip = StructType::try_new([StructField::nullable("zip", DataType::STRING)])?;
        let table = table
            .add_columns()
            .with_fields([
                StructField::nullable("address", zip),
                StructField::nullable("name", DataType::STRING),
            ])
            .await?;

        let snapshot = table.snapshot()?;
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
