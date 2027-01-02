//! Replace the columns of a table.
//!
//! This implements the equivalent of `ALTER TABLE <table> REPLACE COLUMNS (<columns>)`.
//!
//! The new columns are matched with the columns of the table by name, and the fields of
//! structs in the same way, also inside arrays and maps:
//!
//! - A column in both keeps its type and its metadata. It can become nullable and get a new
//!   comment.
//! - A column that the table does not have is added, as [`AddColumnBuilder`] adds it. It must
//!   be nullable.
//! - A column that the new columns leave out is dropped, as [`DropColumnsBuilder`] drops it,
//!   which requires [column mapping].
//!
//! The columns take the order of the new columns. Like adding and dropping columns, this is a
//! metadata-only operation: no data file is rewritten.
//!
//! [`AddColumnBuilder`]: crate::operations::add_column::AddColumnBuilder
//! [`DropColumnsBuilder`]: crate::operations::drop_column::DropColumnsBuilder
//! [column mapping]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping

use std::sync::Arc;

use datafusion::catalog::Session;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{ArrayType, DataType, MapType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use futures::future::BoxFuture;
use itertools::Itertools as _;

use super::add_column::{assign_column_mapping_to_added_fields, ensure_no_generated_columns};
use super::drop_column::{display_name, plan_dropped_columns};
use crate::delta_datafusion::create_session;
use crate::kernel::schema::column_mapping::drop_column_mapping_metadata;
use crate::kernel::transaction::{CommitProperties, PROTOCOL};
use crate::kernel::{Action, Snapshot, SnapshotMetadataRef, resolve_snapshot};
use crate::logstore::LogStoreRef;
use crate::operations::{commit_actions_in_scope, schema_change_actions};
use crate::protocol::DeltaOperation;
use crate::table::state::DeltaTableState;
use crate::{DeltaResult, DeltaTable, DeltaTableError};

/// Replace the columns of a table with a new list of columns.
pub struct ReplaceColumnsBuilder {
    /// A snapshot of the table's state
    snapshot: Option<Arc<Snapshot>>,
    /// The columns that replace the ones of the table
    columns: Vec<StructField>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
    /// Datafusion session used to parse constraint / generated column expressions
    session: Option<Arc<dyn Session>>,
}

impl ReplaceColumnsBuilder {
    /// Create a new builder
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<Arc<Snapshot>>) -> Self {
        Self {
            columns: Vec::new(),
            snapshot,
            log_store,
            commit_properties: CommitProperties::default(),
            session: None,
        }
    }

    /// Specify the columns of the table, in their new order
    pub fn with_columns(mut self, columns: impl IntoIterator<Item = StructField>) -> Self {
        self.columns = columns.into_iter().collect();
        self
    }

    /// Additional metadata to be added to commit info
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }

    /// The Datafusion session state to use
    pub fn with_session(mut self, session: Arc<dyn Session>) -> Self {
        self.session = Some(session);
        self
    }
}

/// Builds the schema that the new columns give the table, and collects the fields they leave
/// out.
#[derive(Default)]
struct ReplaceFields {
    /// The path of the field being visited
    path: Vec<String>,
    /// The paths of the fields of the table schema that the new columns leave out
    dropped: Vec<ColumnName>,
    /// Whether the new columns give a struct other field names or another order of them
    field_names_changed: bool,
}

impl ReplaceFields {
    /// Visit the child `part` of the current field.
    fn visit_child<T>(&mut self, part: &str, visit: impl FnOnce(&mut Self) -> T) -> T {
        self.path.push(part.to_string());
        let result = visit(self);
        self.path.pop();
        result
    }

    /// The name of the field being visited, for error messages.
    fn name(&self) -> String {
        display_name(&ColumnName::new(&self.path))
    }

    fn replace_struct(
        &mut self,
        current: &StructType,
        new: &StructType,
    ) -> DeltaResult<StructType> {
        let fields = new
            .fields()
            .map(|field| {
                self.visit_child(field.name(), |this| match current.field(field.name()) {
                    Some(current) => this.replace_field(current, field),
                    None => this.add_field(field),
                })
            })
            .collect::<DeltaResult<Vec<_>>>()?;

        // The paths of the fields of `from` that `other` does not have.
        let missing = |from: &StructType, other: &StructType| {
            from.fields()
                .filter(|field| other.field(field.name()).is_none())
                .map(|field| ColumnName::new(self.path.iter().chain([field.name()])))
                .collect_vec()
        };
        let (added, dropped) = (missing(new, current), missing(current, new));
        // A renamed field looks the same as one that is dropped and another that is added, and
        // dropping it would lose its data.
        if !dropped.is_empty() && !added.is_empty() {
            return Err(DeltaTableError::Generic(format!(
                "Cannot replace columns: it is ambiguous whether '{}' is dropped and '{}' is \
                 added, or the columns are renamed. Drop and add columns in separate operations.",
                dropped.iter().map(display_name).join("', '"),
                added.iter().map(display_name).join("', '"),
            )));
        }
        self.dropped.extend(dropped);
        self.field_names_changed |= !current.field_names().eq(new.field_names());

        Ok(StructType::try_new(fields)?)
    }

    /// The field of the table schema `current` as the new columns describe it in `new`.
    fn replace_field(
        &mut self,
        current: &StructField,
        new: &StructField,
    ) -> DeltaResult<StructField> {
        self.ensure_nullability_is_kept_or_relaxed(current.is_nullable(), new.is_nullable())?;

        // Keep the metadata of the column, which holds its column mapping annotations.
        let mut field = current.clone();
        field.nullable = new.is_nullable();
        field.data_type = self.replace_type(current.data_type(), new.data_type())?;
        if let Some((key, comment)) = new.metadata.get_key_value("comment") {
            field.metadata.insert(key.clone(), comment.clone());
        }
        Ok(field)
    }

    /// The field `new`, which the table schema does not have.
    fn add_field(&self, new: &StructField) -> DeltaResult<StructField> {
        if !new.is_nullable() {
            return Err(DeltaTableError::Generic(format!(
                "Cannot add column '{}' as non-nullable: the rows in the table have no value \
                 for it",
                self.name()
            )));
        }
        // Parquet cannot store a struct without fields.
        if has_struct_without_fields(new.data_type()) {
            return Err(DeltaTableError::Generic(format!(
                "Cannot add column '{}' with a struct that has no fields; a struct must have at \
                 least one field",
                self.name()
            )));
        }
        Ok(new.clone())
    }

    fn replace_type(&mut self, current: &DataType, new: &DataType) -> DeltaResult<DataType> {
        Ok(match (current, new) {
            (DataType::Struct(current), DataType::Struct(new)) => {
                self.replace_struct(current, new)?.into()
            }
            (DataType::Array(current), DataType::Array(new)) => {
                let element = self.visit_child("element", |this| {
                    this.ensure_nullability_is_kept_or_relaxed(
                        current.contains_null(),
                        new.contains_null(),
                    )?;
                    this.replace_type(current.element_type(), new.element_type())
                })?;
                ArrayType::new(element, new.contains_null()).into()
            }
            (DataType::Map(current), DataType::Map(new)) => {
                let key = self.visit_child("key", |this| {
                    this.replace_type(current.key_type(), new.key_type())
                })?;
                let value = self.visit_child("value", |this| {
                    this.ensure_nullability_is_kept_or_relaxed(
                        current.value_contains_null(),
                        new.value_contains_null(),
                    )?;
                    this.replace_type(current.value_type(), new.value_type())
                })?;
                MapType::new(key, value, new.value_contains_null()).into()
            }
            (current, new) if current == new => current.clone(),
            (current, new) => {
                return Err(DeltaTableError::Generic(format!(
                    "Cannot change the type of column '{}' from {current} to {new}",
                    self.name()
                )));
            }
        })
    }

    /// The rows in the table may hold nulls for a nullable field, so it has to stay nullable.
    fn ensure_nullability_is_kept_or_relaxed(&self, current: bool, new: bool) -> DeltaResult<()> {
        if current && !new {
            return Err(DeltaTableError::Generic(format!(
                "Cannot change column '{}' from nullable to non-nullable",
                self.name()
            )));
        }
        Ok(())
    }
}

fn has_struct_without_fields(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => {
            fields.num_fields() == 0
                || fields
                    .fields()
                    .any(|field| has_struct_without_fields(field.data_type()))
        }
        DataType::Array(array) => has_struct_without_fields(array.element_type()),
        DataType::Map(map) => {
            has_struct_without_fields(map.key_type()) || has_struct_without_fields(map.value_type())
        }
        _ => false,
    }
}

/// Plan the actions for replacing the columns of the table with `columns`.
///
/// Returns `Ok(None)` when `columns` are the columns of the table already.
fn plan_replace_columns_actions(
    snapshot: SnapshotMetadataRef<'_>,
    columns: Vec<StructField>,
    session: Option<Arc<dyn Session>>,
) -> DeltaResult<Option<(Vec<Action>, DeltaOperation)>> {
    if columns.is_empty() {
        return Err(DeltaTableError::Generic(
            "No columns provided to replace the columns of the table".to_string(),
        ));
    }
    let table_schema = snapshot.table_configuration.logical_schema();
    // A column of the table keeps its column id and physical name, and a new column gets its
    // own, so the ones on `columns` are not used.
    let new_columns = drop_column_mapping_metadata(&StructType::try_new(columns.iter().cloned())?);

    let mut replace_fields = ReplaceFields::default();
    let schema = replace_fields.replace_struct(&table_schema, &new_columns)?;
    // The equality of schemas does not look at the order of the fields.
    if schema == *table_schema && !replace_fields.field_names_changed {
        return Ok(None);
    }

    let metadata = if replace_fields.dropped.is_empty() {
        snapshot.metadata.clone()
    } else {
        if snapshot.table_configuration.column_mapping_mode() == ColumnMappingMode::None {
            return Err(DeltaTableError::column_mapping_required(
                "REPLACE COLUMNS that drops columns",
            ));
        }
        let session = session.unwrap_or_else(|| Arc::new(create_session().into_inner().state()));
        // As for `DropColumnsBuilder`, the clustering columns of a snapshot cannot be read yet.
        plan_dropped_columns(&snapshot, &replace_fields.dropped, &[], session.as_ref())?.1
    };

    ensure_no_generated_columns(
        new_columns
            .fields()
            .filter(|field| table_schema.field(field.name()).is_none()),
    )?;
    let (schema, metadata) = assign_column_mapping_to_added_fields(&snapshot, schema, metadata)?;

    let actions = schema_change_actions(&snapshot, metadata, schema)?;
    Ok(Some((actions, DeltaOperation::ReplaceColumns { columns })))
}

impl std::future::IntoFuture for ReplaceColumnsBuilder {
    type Output = DeltaResult<DeltaTable>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;
            PROTOCOL.can_write_to(&snapshot)?;

            let Some((actions, operation)) = plan_replace_columns_actions(
                snapshot.metadata_state(),
                this.columns,
                this.session,
            )?
            else {
                return Ok(DeltaTable::new_with_state(
                    this.log_store,
                    DeltaTableState::new(snapshot),
                ));
            };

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
mod tests;
