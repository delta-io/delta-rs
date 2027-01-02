//! High level operations API to interact with Delta tables
//!
//! The operations module provides builders for several high level operations.
//! The specific builder structs allow fine-tuning the operations' behaviors
//! and will return an updated table potentially in conjunction with a
//! [data stream][datafusion::physical_plan::SendableRecordBatchStream],
//! if the operation returns data as well.
//!
//! These operations are available directly on [`DeltaTable`] via methods like
//! [`DeltaTable::create`], [`DeltaTable::write`], [`DeltaTable::merge`], etc.
use std::collections::HashMap;
#[cfg(feature = "datafusion")]
use std::num::NonZeroU64;
use std::sync::Arc;

#[cfg(feature = "datafusion")]
use arrow::array::RecordBatch;
#[cfg(feature = "datafusion")]
pub use datafusion::physical_plan::common::collect as collect_sendable_stream;
use delta_kernel::table_properties::{DataSkippingNumIndexedCols, TableProperties};
use url::Url;

use self::{
    add_column::AddColumnBuilder, add_feature::AddTableFeatureBuilder, create::CreateBuilder,
    drop_column_not_null::DropColumnNotNullBuilder, filesystem_check::FileSystemCheckBuilder,
    restore::RestoreBuilder, set_tbl_properties::SetTablePropertiesBuilder,
    update_field_metadata::UpdateFieldMetadataBuilder,
    update_table_metadata::UpdateTableMetadataBuilder, vacuum::VacuumBuilder,
};
#[cfg(feature = "datafusion")]
use self::{
    constraints::ConstraintBuilder, delete::DeleteBuilder, drop_column::DropColumnsBuilder,
    drop_constraints::DropConstraintBuilder, load::LoadBuilder, load_cdf::CdfLoadBuilder,
    merge::MergeBuilder, optimize::OptimizeBuilder, replace_columns::ReplaceColumnsBuilder,
    update::UpdateBuilder, write::WriteBuilder,
};
use crate::DeltaTable;
#[cfg(feature = "datafusion")]
use crate::delta_datafusion::Expression;
use crate::errors::{DeltaResult, DeltaTableError};
use crate::kernel::transaction::{CommitBuilder, CommitProperties};
use crate::kernel::{
    Action, Metadata, ProtocolExt as _, Snapshot, SnapshotMetadataRef, StructType,
};
use crate::logstore::{LogStoreRef, with_operation};
use crate::operations::generate::GenerateBuilder;
use crate::protocol::DeltaOperation;
use crate::table::builder::DeltaTableBuilder;
use crate::table::config::{DEFAULT_NUM_INDEX_COLS, TablePropertiesExt as _};

pub mod add_column;
pub mod add_feature;
pub mod convert_to_delta;
pub mod create;
pub mod drop_column_not_null;
pub mod drop_constraints;
pub mod filesystem_check;
pub mod generate;
pub mod restore;
pub mod update_field_metadata;
pub mod update_table_metadata;
pub mod vacuum;

#[cfg(feature = "datafusion")]
mod cdc;
#[cfg(feature = "datafusion")]
mod common;
#[cfg(feature = "datafusion")]
pub mod constraints;
#[cfg(feature = "datafusion")]
pub mod delete;
#[cfg(feature = "datafusion")]
pub mod drop_column;
#[cfg(feature = "datafusion")]
mod load;
#[cfg(feature = "datafusion")]
pub mod load_cdf;
#[cfg(feature = "datafusion")]
pub mod merge;
#[cfg(feature = "datafusion")]
pub mod optimize;
#[cfg(feature = "datafusion")]
pub mod replace_columns;
pub mod set_tbl_properties;
#[cfg(feature = "datafusion")]
pub mod update;
#[cfg(feature = "datafusion")]
pub mod write;

#[cfg(all(test, feature = "datafusion"))]
mod session_fallback_policy_tests;

/// Commit `actions` for `operation` inside an operation scope opened on `parent`, and return
/// the table at the new version, backed by `parent`.
///
/// This is the whole write path of the metadata operations, which compute their actions from a
/// snapshot before the scope opens.
pub(crate) async fn commit_actions_in_scope(
    parent: &LogStoreRef,
    snapshot: &Snapshot,
    commit_properties: CommitProperties,
    actions: Vec<Action>,
    operation: DeltaOperation,
) -> DeltaResult<DeltaTable> {
    let state = with_operation(parent, |log_store| async move {
        let mut commit = CommitBuilder::from(commit_properties).with_actions(actions);
        // These operations read no data files. Without a list of read files, the conflict
        // checker treats the commit as if it read every file, so a concurrent DELETE would
        // make it fail.
        // TODO(ion): add `DeltaOperation::reads_data()` and let the commit path give the
        // conflict checker an empty list for the operations that read no data.
        if matches!(
            operation,
            DeltaOperation::DropColumns { .. } | DeltaOperation::ReplaceColumns { .. }
        ) {
            commit = commit.with_read_files(Vec::new());
        }
        let commit = commit.build(Some(snapshot), log_store, operation).await?;
        Ok(commit.snapshot())
    })
    .await?;
    Ok(DeltaTable::new_with_state(parent.clone(), state))
}

/// The actions that give the table `schema`: `metadata` with that schema, and the protocol
/// when `schema` or the configuration of `metadata` needs a feature the table does not list.
pub(crate) fn schema_change_actions(
    snapshot: &SnapshotMetadataRef<'_>,
    metadata: Metadata,
    schema: StructType,
) -> DeltaResult<Vec<Action>> {
    let current_protocol = snapshot.protocol;
    let new_protocol = current_protocol
        .clone()
        .apply_column_metadata_to_protocol(&schema)?
        .move_table_properties_into_features(metadata.configuration());

    // `apply_column_metadata_to_protocol` and `move_table_properties_into_features` keep the
    // features in sets, so they can return them in a different order. Compare the versions and
    // the feature sets, so an unchanged protocol is not committed again.
    let protocol_changed = current_protocol.min_reader_version()
        != new_protocol.min_reader_version()
        || current_protocol.min_writer_version() != new_protocol.min_writer_version()
        || current_protocol.reader_features_set() != new_protocol.reader_features_set()
        || current_protocol.writer_features_set() != new_protocol.writer_features_set();

    let mut actions = vec![metadata.with_schema(Arc::new(schema))?.into()];
    if protocol_changed {
        actions.push(new_protocol.into())
    }
    Ok(actions)
}

impl DeltaTable {
    /// Create a new [`DeltaTable`] instance from a URL.
    ///
    /// ```
    /// use deltalake_core::DeltaTable;
    /// use url::Url;
    ///
    /// async {
    ///     let url = Url::parse("memory:///").unwrap();
    ///     let ops = DeltaTable::try_from_url(url).await.unwrap();
    /// };
    /// ```
    pub async fn try_from_url(uri: Url) -> DeltaResult<Self> {
        let mut table = DeltaTableBuilder::from_url(uri)?.build()?;
        // We allow for uninitialized locations, since we may want to create the table
        match table.load().await {
            Ok(_) => Ok(table),
            Err(DeltaTableError::NotATable(_)) => Ok(table),
            Err(err) => Err(err),
        }
    }

    /// Create a [`DeltaTable`] instance from URL with storage options
    pub async fn try_from_url_with_storage_options(
        uri: Url,
        storage_options: HashMap<String, String>,
    ) -> DeltaResult<Self> {
        let mut table = DeltaTableBuilder::from_url(uri)?
            .with_storage_options(storage_options)
            .build()?;
        // We allow for uninitialized locations, since we may want to create the table
        match table.load().await {
            Ok(_) => Ok(table),
            Err(DeltaTableError::NotATable(_)) => Ok(table),
            Err(err) => Err(err),
        }
    }

    /// Create a new Delta table at this location, returning a [`CreateBuilder`].
    #[must_use]
    pub fn create(&self) -> CreateBuilder {
        CreateBuilder::default().with_log_store(self.log_store())
    }

    /// Restore the table to an earlier version or timestamp, returning a [`RestoreBuilder`].
    #[must_use]
    pub fn restore(self) -> RestoreBuilder {
        RestoreBuilder::new(
            self.log_store(),
            self.state.clone().map(|state| state.snapshot),
        )
    }

    /// Vacuum stale files from delta table
    #[must_use]
    pub fn vacuum(self) -> VacuumBuilder {
        VacuumBuilder::new(
            self.log_store(),
            self.state.clone().map(|state| state.snapshot),
        )
    }

    /// Audit active files with files present on the filesystem
    #[must_use]
    pub fn filesystem_check(self) -> FileSystemCheckBuilder {
        FileSystemCheckBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Enable a table feature for a table
    #[must_use]
    pub fn add_feature(self) -> AddTableFeatureBuilder {
        AddTableFeatureBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Set table properties
    #[must_use]
    pub fn set_tbl_properties(self) -> SetTablePropertiesBuilder {
        SetTablePropertiesBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Add new columns
    #[must_use]
    pub fn add_columns(self) -> AddColumnBuilder {
        AddColumnBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Update field metadata
    #[must_use]
    pub fn update_field_metadata(self) -> UpdateFieldMetadataBuilder {
        UpdateFieldMetadataBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Drop the `NOT NULL` constraint on a column, making it nullable
    #[must_use]
    pub fn drop_column_not_null(self) -> DropColumnNotNullBuilder {
        DropColumnNotNullBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Update table metadata
    #[must_use]
    pub fn update_table_metadata(self) -> UpdateTableMetadataBuilder {
        UpdateTableMetadataBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Generate a symlink_format_manifest for other engines
    pub fn generate(self) -> GenerateBuilder {
        GenerateBuilder::new(self.log_store(), self.state.map(|s| s.snapshot))
    }
}

#[cfg(feature = "datafusion")]
impl DeltaTable {
    /// Read the table's data into Arrow record batches, returning a [`LoadBuilder`].
    #[must_use]
    pub fn scan_table(&self) -> LoadBuilder {
        LoadBuilder::new(
            self.log_store(),
            self.state.clone().map(|state| state.snapshot),
        )
    }

    /// Load a table with CDF Enabled
    #[must_use]
    pub fn scan_cdf(self) -> CdfLoadBuilder {
        CdfLoadBuilder::new(self.log_store(), self.state.map(|s| s.snapshot))
    }

    /// Write the given record batches to the table, returning a [`WriteBuilder`].
    #[must_use]
    pub fn write(self, batches: impl IntoIterator<Item = RecordBatch>) -> WriteBuilder {
        WriteBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
            .with_input_batches(batches)
    }

    /// Audit active files with files present on the filesystem
    #[must_use]
    pub fn optimize<'a>(self) -> OptimizeBuilder<'a> {
        OptimizeBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Delete data from Delta table
    #[must_use]
    pub fn delete(self) -> DeleteBuilder {
        DeleteBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Update data from Delta table
    #[must_use]
    pub fn update(self) -> UpdateBuilder {
        UpdateBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Update data from Delta table
    #[must_use]
    pub fn merge<E: Into<Expression>>(
        self,
        source: datafusion::prelude::DataFrame,
        predicate: E,
    ) -> MergeBuilder {
        MergeBuilder::new(
            self.log_store(),
            self.state.clone().map(|s| s.snapshot),
            predicate.into(),
            source,
        )
    }

    /// Add a check constraint to a table
    #[must_use]
    pub fn add_constraint(self) -> ConstraintBuilder {
        ConstraintBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Drops constraints from a table
    #[must_use]
    pub fn drop_constraints(self) -> DropConstraintBuilder {
        DropConstraintBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Drops columns, or fields nested inside them, from a table
    ///
    /// Requires column mapping to be enabled on the table.
    #[must_use]
    pub fn drop_columns(self) -> DropColumnsBuilder {
        DropColumnsBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }

    /// Replaces the columns of a table with a new list of columns
    ///
    /// Leaving out a column drops it, which requires column mapping to be enabled on the table.
    #[must_use]
    pub fn replace_columns(self) -> ReplaceColumnsBuilder {
        ReplaceColumnsBuilder::new(self.log_store(), self.state.clone().map(|s| s.snapshot))
    }
}

/// Get the num_idx_columns and stats_columns from the table configuration in the state
/// If table_config does not exist (only can occur in the first write action) it takes
/// the configuration that was passed to the writerBuilder.
pub fn get_num_idx_cols_and_stats_columns(
    config: Option<&TableProperties>,
    configuration: HashMap<String, Option<String>>,
) -> (DataSkippingNumIndexedCols, Option<Vec<String>>) {
    let (num_index_cols, stats_columns) = match &config {
        Some(conf) => (
            conf.num_indexed_cols(),
            conf.data_skipping_stats_columns
                .clone()
                .map(|v| v.iter().map(|v| v.to_string()).collect::<Vec<String>>()),
        ),
        _ => (
            configuration
                .get("delta.dataSkippingNumIndexedCols")
                .and_then(|v| {
                    v.as_deref()
                        .and_then(|vv| DataSkippingNumIndexedCols::try_from(vv).ok())
                })
                .unwrap_or(DataSkippingNumIndexedCols::NumColumns(
                    DEFAULT_NUM_INDEX_COLS,
                )),
            configuration
                .get("delta.dataSkippingStatsColumns")
                .and_then(|v| {
                    v.as_ref()
                        .map(|v| v.split(',').map(|s| s.to_string()).collect::<Vec<String>>())
                }),
        ),
    };
    (
        num_index_cols,
        stats_columns
            .clone()
            .map(|v| v.iter().map(|v| v.to_string()).collect::<Vec<String>>()),
    )
}

/// Get the target_file_size from the table configuration in the sates
/// If table_config does not exist (only can occur in the first write action) it takes
/// the configuration that was passed to the writerBuilder.
#[cfg(feature = "datafusion")]
pub(crate) fn get_target_file_size(
    config: Option<&TableProperties>,
    configuration: &HashMap<String, Option<String>>,
) -> NonZeroU64 {
    match &config {
        Some(conf) => conf.target_file_size(),
        _ => configuration
            .get("delta.targetFileSize")
            .and_then(|v| v.clone().and_then(|v| v.parse::<NonZeroU64>().ok()))
            .unwrap_or(crate::table::config::DEFAULT_TARGET_FILE_SIZE),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_num_idx_cols_and_stats_columns_parsing() {
        let cfg = |val: Option<&str>| {
            HashMap::from([(
                "delta.dataSkippingNumIndexedCols".to_string(),
                val.map(str::to_string),
            )])
        };

        assert_eq!(
            get_num_idx_cols_and_stats_columns(None, cfg(Some("-1"))).0,
            DataSkippingNumIndexedCols::AllColumns
        );
        assert_eq!(
            get_num_idx_cols_and_stats_columns(None, cfg(Some("40"))).0,
            DataSkippingNumIndexedCols::NumColumns(40)
        );
        assert_eq!(
            get_num_idx_cols_and_stats_columns(None, HashMap::new()).0,
            DataSkippingNumIndexedCols::NumColumns(DEFAULT_NUM_INDEX_COLS)
        );
        for malformed in [Some("-2"), Some("invalid"), None] {
            assert_eq!(
                get_num_idx_cols_and_stats_columns(None, cfg(malformed)).0,
                DataSkippingNumIndexedCols::NumColumns(DEFAULT_NUM_INDEX_COLS),
                "unexpected result for malformed/empty value {malformed:?}"
            );
        }
    }
}
