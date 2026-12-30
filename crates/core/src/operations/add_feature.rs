//! Enable table features

use delta_kernel::table_features::TableFeature;
use futures::future::BoxFuture;
use itertools::Itertools;

use crate::DeltaTable;
use crate::kernel::transaction::CommitProperties;
use crate::kernel::{Action, EagerSnapshot, SnapshotMetadataRef, TableFeatures, resolve_snapshot};
use crate::logstore::LogStoreRef;
use crate::operations::commit_actions_in_scope;
use crate::protocol::DeltaOperation;
use crate::{DeltaResult, DeltaTableError};

/// Enable table features for a table
pub struct AddTableFeatureBuilder {
    /// A snapshot of the table's state
    snapshot: Option<EagerSnapshot>,
    /// Name of the feature
    name: Vec<TableFeatures>,
    /// Allow protocol versions to be increased by setting features
    allow_protocol_versions_increase: bool,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Additional information to add to the commit
    commit_properties: CommitProperties,
}

impl AddTableFeatureBuilder {
    /// Create a new builder
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<EagerSnapshot>) -> Self {
        Self {
            name: vec![],
            allow_protocol_versions_increase: false,
            snapshot,
            log_store,
            commit_properties: CommitProperties::default(),
        }
    }

    /// Specify the features to be added
    pub fn with_feature<S: Into<TableFeatures>>(mut self, name: S) -> Self {
        self.name.push(name.into());
        self
    }

    /// Specify the features to be added
    pub fn with_features<S: Into<TableFeatures>>(mut self, name: Vec<S>) -> Self {
        self.name
            .extend(name.into_iter().map(Into::into).collect_vec());
        self
    }

    /// Specify if you want to allow protocol version to be increased
    pub fn with_allow_protocol_versions_increase(mut self, allow: bool) -> Self {
        self.allow_protocol_versions_increase = allow;
        self
    }

    /// Additional metadata to be added to commit info
    pub fn with_commit_properties(mut self, commit_properties: CommitProperties) -> Self {
        self.commit_properties = commit_properties;
        self
    }
}

fn plan_add_table_feature_actions(
    snapshot: SnapshotMetadataRef<'_>,
    name: &[TableFeatures],
    allow_protocol_versions_increase: bool,
) -> DeltaResult<(Vec<Action>, DeltaOperation)> {
    debug_assert!(!name.is_empty());

    let (reader_features, writer_features): (Vec<Option<TableFeature>>, Vec<Option<TableFeature>>) =
        name.iter().map(|v| v.to_reader_writer_features()).unzip();
    let reader_features = reader_features.into_iter().flatten().collect_vec();
    let writer_features = writer_features.into_iter().flatten().collect_vec();

    #[cfg(feature = "float16-in-dev")]
    if !crate::kernel::transaction::is_float16_enabled()
        && (reader_features.contains(&TableFeature::Float16Dev)
            || writer_features.contains(&TableFeature::Float16Dev))
    {
        return Err(
            crate::kernel::transaction::TransactionError::UnsupportedTableFeatures(vec![
                TableFeature::Float16Dev,
            ])
            .into(),
        );
    }

    let mut protocol = snapshot.protocol.clone();

    if !allow_protocol_versions_increase {
        if !reader_features.is_empty()
            && !writer_features.is_empty()
            && !(protocol.min_reader_version() == 3 && protocol.min_writer_version() == 7)
        {
            return Err(DeltaTableError::Generic("Table feature enables reader and writer feature, but reader is not v3, and writer not v7. Set allow_protocol_versions_increase or increase versions explicitly through set_tbl_properties".to_string()));
        } else if !reader_features.is_empty() && protocol.min_reader_version() < 3 {
            return Err(DeltaTableError::Generic("Table feature enables reader feature, but min_reader is not v3. Set allow_protocol_versions_increase or increase version explicitly through set_tbl_properties".to_string()));
        } else if !writer_features.is_empty() && protocol.min_writer_version() < 7 {
            return Err(DeltaTableError::Generic("Table feature enables writer feature, but min_writer is not v7. Set allow_protocol_versions_increase or increase version explicitly through set_tbl_properties".to_string()));
        }
    }

    // Apply reader and writer features directly to ProtocolInner to avoid
    // validation errors during intermediate conversions to kernel Protocol.
    // The trick is to apply reader-writer features to both collections at once.
    let mut inner = crate::kernel::models::actions::ProtocolInner::from_kernel(&protocol);

    // Identify features that are both reader and writer features
    let reader_writer_features: Vec<TableFeature> = reader_features
        .iter()
        .filter(|rf| writer_features.contains(rf))
        .cloned()
        .collect();

    let reader_only_features: Vec<TableFeature> = reader_features
        .iter()
        .filter(|rf| !writer_features.contains(rf))
        .cloned()
        .collect();

    let writer_only_features: Vec<TableFeature> = writer_features
        .iter()
        .filter(|wf| !reader_features.contains(wf))
        .cloned()
        .collect();

    // Handle reader-writer features specially: ensure they're in both collections
    if !reader_writer_features.is_empty() {
        inner = inner.append_reader_features(&reader_writer_features);
        inner = inner.append_writer_features(&reader_writer_features);
    }

    // Add reader-only features if any
    if !reader_only_features.is_empty() {
        inner = inner.append_reader_features(&reader_only_features);
    }

    // Add writer-only features if any
    if !writer_only_features.is_empty() {
        inner = inner.append_writer_features(&writer_only_features);
    }

    // Convert back to Protocol which will trigger validation with consistent state
    protocol = inner.as_kernel();

    let operation = DeltaOperation::AddFeature {
        name: name.to_vec(),
    };

    Ok((vec![protocol.into()], operation))
}

impl std::future::IntoFuture for AddTableFeatureBuilder {
    type Output = DeltaResult<DeltaTable>;

    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let snapshot = resolve_snapshot(&this.log_store, this.snapshot.clone(), None).await?;

            if this.name.is_empty() {
                return Err(DeltaTableError::Generic("No features provided".to_string()));
            }
            let (actions, operation) = plan_add_table_feature_actions(
                snapshot.snapshot().metadata_state(),
                &this.name,
                this.allow_protocol_versions_increase,
            )?;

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

#[cfg(feature = "datafusion")]
#[cfg(test)]
mod tests {
    use crate::{
        kernel::TableFeatures,
        writer::test_utils::{create_bare_table, get_record_batch},
    };
    use delta_kernel::KernelResult as DeltaResult;
    use delta_kernel::table_features::TableFeature;

    #[tokio::test]
    async fn add_feature() -> DeltaResult<()> {
        let batch = get_record_batch(None, false);
        let table = create_bare_table()
            .write(vec![batch.clone()])
            .await
            .unwrap();
        let result = table
            .add_feature()
            .with_feature(TableFeatures::ChangeDataFeed)
            .with_allow_protocol_versions_increase(true)
            .await
            .unwrap();

        assert!(
            &result
                .snapshot()
                .unwrap()
                .protocol()
                .writer_features()
                .unwrap_or_default()
                .contains(&TableFeature::ChangeDataFeed)
        );

        let result = result
            .add_feature()
            .with_feature(TableFeatures::DeletionVectors)
            .with_allow_protocol_versions_increase(true)
            .await
            .unwrap();

        let current_protocol = &result.snapshot().unwrap().protocol().clone();
        assert!(
            &current_protocol
                .writer_features()
                .unwrap_or_default()
                .contains(&TableFeature::DeletionVectors)
        );
        assert!(
            &current_protocol
                .reader_features()
                .unwrap_or_default()
                .contains(&TableFeature::DeletionVectors)
        );
        assert_eq!(result.version(), Some(2));
        Ok(())
    }

    #[tokio::test]
    async fn add_feature_disallowed_increase() -> DeltaResult<()> {
        let batch = get_record_batch(None, false);
        let table = create_bare_table()
            .write(vec![batch.clone()])
            .await
            .unwrap();
        let result = table
            .add_feature()
            .with_feature(TableFeatures::ChangeDataFeed)
            .await;

        assert!(result.is_err());
        Ok(())
    }
}
