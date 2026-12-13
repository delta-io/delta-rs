use std::collections::HashSet;

use delta_kernel::table_features::TableFeature;

use crate::kernel::transaction::{CommitBuilder, TransactionError};
use crate::kernel::{
    Action, DataType, Protocol, ProtocolExt as _, Remove, StructField, TableFeatures,
};
use crate::protocol::{DeltaOperation, SaveMode};
use crate::{DeltaResult, DeltaTable, DeltaTableError, TableProperty};

fn assert_protocol(
    protocol: &Protocol,
    min_reader: i32,
    min_writer: i32,
    reader_features: Option<&[TableFeature]>,
    writer_features: Option<&[TableFeature]>,
) {
    assert_eq!(protocol.min_reader_version(), min_reader);
    assert_eq!(protocol.min_writer_version(), min_writer);
    let to_set = |features: Option<&[TableFeature]>| {
        features.map(|items| items.iter().cloned().collect::<HashSet<_>>())
    };
    assert_eq!(protocol.reader_features_set(), to_set(reader_features));
    assert_eq!(protocol.writer_features_set(), to_set(writer_features));
}

async fn setup_dv_table(append_only: bool) -> DeltaResult<DeltaTable> {
    let mut create = DeltaTable::new_in_memory()
        .create()
        .with_columns([StructField::new("id", DataType::INTEGER, false)]);
    if append_only {
        create = create.with_configuration_property(TableProperty::AppendOnly, Some("true"));
    }
    let mut table = create.await?;
    if append_only {
        table = table
            .set_tbl_properties()
            .with_properties(
                [(
                    TableProperty::AppendOnly.as_ref().to_string(),
                    "false".to_string(),
                )]
                .into(),
            )
            .await?;
    }
    table
        .add_feature()
        .with_feature(TableFeatures::DeletionVectors)
        .with_allow_protocol_versions_increase(true)
        .await
}

async fn commit_remove(table: &DeltaTable) -> DeltaResult<()> {
    let remove = Remove {
        data_change: true,
        ..Default::default()
    };
    CommitBuilder::default()
        .with_actions(vec![Action::Remove(remove)])
        .build(
            Some(table.state()?),
            table.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn restore_to_table_features_version_after_downgrade() -> DeltaResult<()> {
    for downgrade in [false, true] {
        let table = setup_dv_table(false).await?;
        let (downgraded, _) = table
            .restore()
            .with_version_to_restore(0)
            .with_protocol_downgrade_allowed(true)
            .await?;
        assert_protocol(downgraded.state()?.protocol(), 1, 2, None, None);

        let (restored, _) = downgraded
            .restore()
            .with_version_to_restore(1)
            .with_protocol_downgrade_allowed(downgrade)
            .await?;
        let mut writer_features = vec![TableFeature::DeletionVectors];
        if !downgrade {
            // Merging with the (1, 2) version keeps the features that writer version 2 implies
            writer_features.extend([TableFeature::AppendOnly, TableFeature::Invariants]);
        }
        assert_protocol(
            restored.state()?.protocol(),
            3,
            7,
            Some(&[TableFeature::DeletionVectors]),
            Some(&writer_features),
        );
    }
    Ok(())
}

#[tokio::test]
async fn restore_merges_table_features_when_downgrade_disallowed() -> DeltaResult<()> {
    let table = setup_dv_table(false).await?;
    let (downgraded, _) = table
        .restore()
        .with_version_to_restore(0)
        .with_protocol_downgrade_allowed(true)
        .await?;
    let current = downgraded
        .add_feature()
        .with_feature(TableFeatures::TimestampWithoutTimezone)
        .with_allow_protocol_versions_increase(true)
        .await?;

    let (restored, _) = current
        .restore()
        .with_version_to_restore(1)
        .with_protocol_downgrade_allowed(false)
        .await?;
    let expected = [
        TableFeature::DeletionVectors,
        TableFeature::TimestampWithoutTimezone,
    ];
    assert_protocol(
        restored.state()?.protocol(),
        3,
        7,
        Some(&expected),
        Some(&expected),
    );
    Ok(())
}

#[tokio::test]
async fn restore_preserves_append_only_after_writer_v7_upgrade() -> DeltaResult<()> {
    let table = setup_dv_table(true).await?;
    let (restored, _) = table.restore().with_version_to_restore(0).await?;
    assert_protocol(
        restored.state()?.protocol(),
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[
            TableFeature::AppendOnly,
            TableFeature::DeletionVectors,
            TableFeature::Invariants,
        ]),
    );
    // Builds without datafusion can't write to tables with the `invariants` feature
    if cfg!(feature = "datafusion") {
        let err = commit_remove(&restored).await.unwrap_err();
        assert!(matches!(
            err,
            DeltaTableError::Transaction {
                source: TransactionError::DeltaTableAppendOnly
            }
        ));
    }
    Ok(())
}
