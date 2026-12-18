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
            Some(table.snapshot()?),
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
        assert_protocol(downgraded.snapshot()?.protocol(), 1, 2, None, None);

        let (restored, _) = downgraded
            .restore()
            .with_version_to_restore(1)
            .with_protocol_downgrade_allowed(downgrade)
            .await?;
        assert_protocol(
            restored.snapshot()?.protocol(),
            3,
            7,
            Some(&[TableFeature::DeletionVectors]),
            Some(&[TableFeature::DeletionVectors]),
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
        restored.snapshot()?.protocol(),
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
        restored.snapshot()?.protocol(),
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::AppendOnly, TableFeature::DeletionVectors]),
    );
    let err = commit_remove(&restored).await.unwrap_err();
    assert!(matches!(
        err,
        DeltaTableError::Transaction {
            source: TransactionError::DeltaTableAppendOnly
        }
    ));
    Ok(())
}

fn make_protocol(
    min_reader_version: i32,
    min_writer_version: i32,
    reader_features: Option<&[TableFeature]>,
    writer_features: Option<&[TableFeature]>,
) -> Protocol {
    Protocol::try_new(
        min_reader_version,
        min_writer_version,
        reader_features.map(<[TableFeature]>::to_vec),
        writer_features.map(<[TableFeature]>::to_vec),
    )
    .unwrap()
}

fn state<'a>(
    protocol: &'a Protocol,
    append_only: bool,
    schema: &'a delta_kernel::schema::StructType,
) -> super::protocol::RestoreProtocolState<'a> {
    super::protocol::RestoreProtocolState {
        protocol,
        append_only,
        schema,
    }
}

#[test]
fn resolve_restore_protocol_merges_and_upgrades_features() -> DeltaResult<()> {
    use delta_kernel::schema::{ColumnMetadataKey, MetadataValue, StructType};

    let plain_schema = StructType::try_new([StructField::new("id", DataType::INTEGER, false)])?;
    let invariant_field = StructField::new("id", DataType::INTEGER, false).with_metadata([(
        ColumnMetadataKey::Invariants.as_ref().to_string(),
        MetadataValue::String(r#"{"expression":{"expression":"id > 0"}}"#.to_string()),
    )]);
    let invariant_schema = StructType::try_new([invariant_field])?;

    let p_dv = make_protocol(
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::DeletionVectors]),
    );
    let p_cm_legacy = make_protocol(2, 5, None, None);
    let r_cm_legacy = super::protocol::resolve_restore_protocol(
        state(&p_dv, false, &plain_schema),
        state(&p_cm_legacy, false, &plain_schema),
        false,
    )?;
    assert_protocol(
        &r_cm_legacy,
        3,
        7,
        Some(&[TableFeature::DeletionVectors, TableFeature::ColumnMapping]),
        Some(&[
            TableFeature::DeletionVectors,
            TableFeature::CheckConstraints,
            TableFeature::ChangeDataFeed,
            TableFeature::GeneratedColumns,
            TableFeature::ColumnMapping,
        ]),
    );

    let p_r2_w7_cm = make_protocol(2, 7, None, Some(&[TableFeature::ColumnMapping]));
    let r_r2_w7_cm = super::protocol::resolve_restore_protocol(
        state(&p_r2_w7_cm, false, &plain_schema),
        state(&p_dv, false, &plain_schema),
        false,
    )?;
    assert_protocol(
        &r_r2_w7_cm,
        3,
        7,
        Some(&[TableFeature::DeletionVectors, TableFeature::ColumnMapping]),
        Some(&[TableFeature::DeletionVectors, TableFeature::ColumnMapping]),
    );

    let p_1_2 = make_protocol(1, 2, None, None);
    let p_1_7_cdf = make_protocol(1, 7, None, Some(&[TableFeature::ChangeDataFeed]));
    for downgrade in [false, true] {
        let r_1_7 = super::protocol::resolve_restore_protocol(
            state(&p_1_2, false, &plain_schema),
            state(&p_1_7_cdf, false, &plain_schema),
            downgrade,
        )?;
        assert_protocol(&r_1_7, 1, 7, None, Some(&[TableFeature::ChangeDataFeed]));
    }

    let p_empty_tf = make_protocol(3, 7, Some(&[]), Some(&[]));
    let r_empty = super::protocol::resolve_restore_protocol(
        state(&p_empty_tf, false, &plain_schema),
        state(&p_1_2, false, &plain_schema),
        false,
    )?;
    assert_protocol(&r_empty, 3, 7, Some(&[]), Some(&[]));

    let r_target_invariant = super::protocol::resolve_restore_protocol(
        state(&p_dv, false, &plain_schema),
        state(&p_1_2, false, &invariant_schema),
        false,
    )?;
    assert_protocol(
        &r_target_invariant,
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::DeletionVectors, TableFeature::Invariants]),
    );

    let r_current_append_only = super::protocol::resolve_restore_protocol(
        state(&p_1_2, true, &plain_schema),
        state(&p_dv, false, &plain_schema),
        false,
    )?;
    assert_protocol(
        &r_current_append_only,
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::DeletionVectors, TableFeature::AppendOnly]),
    );

    let r_current_invariant = super::protocol::resolve_restore_protocol(
        state(&p_1_2, false, &invariant_schema),
        state(&p_dv, false, &plain_schema),
        false,
    )?;
    assert_protocol(
        &r_current_invariant,
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::DeletionVectors, TableFeature::Invariants]),
    );

    let p_1_7_empty = make_protocol(1, 7, None, Some(&[]));
    let r_no_inject = super::protocol::resolve_restore_protocol(
        state(&p_dv, false, &plain_schema),
        state(&p_1_7_empty, true, &invariant_schema),
        false,
    )?;
    assert_protocol(
        &r_no_inject,
        3,
        7,
        Some(&[TableFeature::DeletionVectors]),
        Some(&[TableFeature::DeletionVectors]),
    );

    Ok(())
}

#[test]
fn resolve_restore_protocol_rejects_unsupported_versions() -> DeltaResult<()> {
    use delta_kernel::schema::StructType;

    let schema = StructType::try_new([StructField::new("id", DataType::INTEGER, false)])?;
    let p_1_2 = make_protocol(1, 2, None, None);
    let p_1_8 = make_protocol(1, 8, None, None);
    let p_4_2 = make_protocol(4, 2, None, None);

    for future in [&p_1_8, &p_4_2] {
        for downgrade in [false, true] {
            for (current, target) in [(&p_1_2, future), (future, &p_1_2)] {
                let err = super::protocol::resolve_restore_protocol(
                    state(current, false, &schema),
                    state(target, false, &schema),
                    downgrade,
                )
                .unwrap_err();
                assert!(
                    err.to_string().contains("Unsupported protocol version"),
                    "unexpected error: {err}"
                );
            }
        }
    }
    Ok(())
}
