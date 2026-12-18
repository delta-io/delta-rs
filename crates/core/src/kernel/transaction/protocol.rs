use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use delta_kernel::table_features::{ColumnMappingMode, TableFeature};
use delta_kernel::table_properties::TableProperties;

use super::{TableReference, TransactionError};
#[cfg(feature = "nanosecond-timestamps")]
use crate::kernel::contains_timestamp_nanos;
use crate::kernel::{
    Action, EagerSnapshot, Metadata, Protocol, ProtocolExt as _, Schema, contains_timestampntz,
    contains_variant,
};
use crate::protocol::DeltaOperation;
use crate::table::config::{EncryptionConfig, TablePropertiesExt as _};

use tracing::log::*;

static READER_V2: LazyLock<HashSet<TableFeature>> =
    LazyLock::new(|| HashSet::from_iter([TableFeature::ColumnMapping]));
static READER_V3: LazyLock<HashSet<TableFeature>> =
    LazyLock::new(|| HashSet::from_iter([TableFeature::DeletionVectors]));
#[cfg(feature = "datafusion")]
static WRITER_V2: LazyLock<HashSet<TableFeature>> =
    LazyLock::new(|| HashSet::from_iter([TableFeature::AppendOnly, TableFeature::Invariants]));
// Invariants cannot work in the default builds where datafusion is not present currently, this
// feature configuration ensures that the writer doesn't pretend otherwise
#[cfg(not(feature = "datafusion"))]
static WRITER_V2: LazyLock<HashSet<TableFeature>> =
    LazyLock::new(|| HashSet::from_iter([TableFeature::AppendOnly]));
static WRITER_V3: LazyLock<HashSet<TableFeature>> = LazyLock::new(|| {
    HashSet::from_iter([
        TableFeature::AppendOnly,
        TableFeature::Invariants,
        TableFeature::CheckConstraints,
    ])
});
static WRITER_V4: LazyLock<HashSet<TableFeature>> = LazyLock::new(|| {
    HashSet::from_iter([
        TableFeature::AppendOnly,
        TableFeature::Invariants,
        TableFeature::CheckConstraints,
        TableFeature::ChangeDataFeed,
        TableFeature::GeneratedColumns,
    ])
});
static WRITER_V5: LazyLock<HashSet<TableFeature>> = LazyLock::new(|| {
    HashSet::from_iter([
        TableFeature::AppendOnly,
        TableFeature::Invariants,
        TableFeature::CheckConstraints,
        TableFeature::ChangeDataFeed,
        TableFeature::GeneratedColumns,
        TableFeature::ColumnMapping,
    ])
});
static WRITER_V6: LazyLock<HashSet<TableFeature>> = LazyLock::new(|| {
    HashSet::from_iter([
        TableFeature::AppendOnly,
        TableFeature::Invariants,
        TableFeature::CheckConstraints,
        TableFeature::ChangeDataFeed,
        TableFeature::GeneratedColumns,
        TableFeature::ColumnMapping,
        TableFeature::IdentityColumns,
    ])
});

pub struct ProtocolChecker {
    reader_features: HashSet<TableFeature>,
    writer_features: HashSet<TableFeature>,
}

impl ProtocolChecker {
    /// Create a new protocol checker.
    pub fn new(
        reader_features: HashSet<TableFeature>,
        writer_features: HashSet<TableFeature>,
    ) -> Self {
        Self {
            reader_features,
            writer_features,
        }
    }

    pub fn default_reader_version(&self) -> i32 {
        1
    }

    pub fn default_writer_version(&self) -> i32 {
        2
    }

    /// Check append-only at the high level (operation level)
    pub fn check_append_only(&self, snapshot: &EagerSnapshot) -> Result<(), TransactionError> {
        if snapshot.table_properties().append_only() {
            return Err(TransactionError::DeltaTableAppendOnly);
        }
        Ok(())
    }

    fn check_can_write_feature(
        &self,
        snapshot: &EagerSnapshot,
        contains_feature: bool,
        feature: TableFeature,
    ) -> Result<(), TransactionError> {
        let required_features: Option<&[TableFeature]> =
            match snapshot.protocol().min_writer_version() {
                0..=6 => None,
                _ => snapshot.protocol().writer_features(),
            };

        if let Some(table_features) = required_features {
            if !table_features.contains(&feature) && contains_feature {
                return Err(TransactionError::TableFeaturesRequired(feature));
            }
        } else if contains_feature {
            return Err(TransactionError::TableFeaturesRequired(feature));
        }
        Ok(())
    }

    /// Check can write_timestamp_ntz
    pub fn check_can_write_timestamp_ntz(
        &self,
        snapshot: &EagerSnapshot,
        schema: &Schema,
    ) -> Result<(), TransactionError> {
        trace!(
            "checking if snapshot v{} can write timestampntz",
            snapshot.version()
        );
        self.check_can_write_feature(
            snapshot,
            contains_timestampntz(schema.fields()),
            TableFeature::TimestampWithoutTimezone,
        )
    }

    #[cfg(feature = "nanosecond-timestamps")]
    /// Check can write_timestamp_nanos.
    /// Requires both timestampNanos and timestampNtz features.
    pub fn check_can_write_timestamp_nanos(
        &self,
        snapshot: &EagerSnapshot,
        schema: &Schema,
    ) -> Result<(), TransactionError> {
        trace!(
            "checking if snapshot v{} can write timestampnanos",
            snapshot.version()
        );
        let contains_nanos = contains_timestamp_nanos(schema.fields());
        self.check_can_write_feature(snapshot, contains_nanos, TableFeature::TimestampNanos)?;
        self.check_can_write_feature(
            snapshot,
            contains_nanos,
            TableFeature::TimestampWithoutTimezone,
        )
    }

    /// Check can write variant
    pub fn check_can_write_variant(
        &self,
        snapshot: &EagerSnapshot,
        schema: &Schema,
    ) -> Result<(), TransactionError> {
        trace!(
            "checking if snapshot v{} can write variant",
            snapshot.version()
        );
        let contains_variant = contains_variant(schema.fields());
        let required_features: Option<&[TableFeature]> =
            match snapshot.protocol().min_writer_version() {
                0..=6 => None,
                _ => snapshot.protocol().writer_features(),
            };

        let has_variant_feature = |features: &[TableFeature]| {
            features.contains(&TableFeature::VariantType)
                || features.contains(&TableFeature::VariantTypePreview)
        };

        if let Some(table_features) = required_features {
            if !has_variant_feature(table_features) && contains_variant {
                return Err(TransactionError::TableFeaturesRequired(
                    TableFeature::VariantType,
                ));
            }
        } else if contains_variant {
            return Err(TransactionError::TableFeaturesRequired(
                TableFeature::VariantType,
            ));
        }

        Ok(())
    }

    /// Check if delta-rs can read form the given delta table.
    pub fn can_read_from(&self, snapshot: &dyn TableReference) -> Result<(), TransactionError> {
        self.can_read_from_protocol(snapshot.protocol())
    }

    pub fn can_read_from_protocol(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        trace!(
            "validating that min reader version {} can be read",
            protocol.min_reader_version()
        );

        let required_features: Option<HashSet<TableFeature>> = match protocol.min_reader_version() {
            0 | 1 => None,
            2 => Some(READER_V2.clone()),
            3 => protocol
                .reader_features_set()
                .or_else(|| Some(READER_V3.clone())),
            _ => protocol.reader_features_set(),
        };
        trace!("my reader features: {:?}", self.reader_features);
        trace!("desired reader features: {required_features:?}");
        if let Some(features) = required_features {
            let mut diff = features.difference(&self.reader_features).peekable();
            if diff.peek().is_some() {
                return Err(TransactionError::UnsupportedTableFeatures(
                    diff.cloned().collect(),
                ));
            }
        };
        Ok(())
    }

    /// Check if delta-rs can write to the given delta table.
    pub fn can_write_to(&self, snapshot: &dyn TableReference) -> Result<(), TransactionError> {
        // NOTE: writers must always support all required reader features
        self.can_read_from(snapshot)?;
        self.can_write_to_protocol(snapshot.protocol())
    }

    /// The writer-feature half of [`can_write_to`](Self::can_write_to): no reader checks.
    pub fn can_write_to_protocol(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        let min_writer_version = protocol.min_writer_version();

        let required_features: Option<HashSet<TableFeature>> = match min_writer_version {
            0 | 1 => None,
            2 => Some(WRITER_V2.clone()),
            3 => Some(WRITER_V3.clone()),
            4 => Some(WRITER_V4.clone()),
            5 => Some(WRITER_V5.clone()),
            6 => Some(WRITER_V6.clone()),
            _ => protocol.writer_features_set(),
        };

        trace!("my writer features: {:?}", self.writer_features);
        trace!("required writer features: {required_features:?}");

        if let Some(features) = required_features {
            let mut diff = features.difference(&self.writer_features).peekable();
            if diff.peek().is_some() {
                return Err(TransactionError::UnsupportedTableFeatures(
                    diff.cloned().collect(),
                ));
            }
        };
        Ok(())
    }

    /// Refuse `protocol` if it lists `parquetEncryption-dev` while this build cannot write
    /// encrypted files. For writers that upload before any commit check; every other
    /// feature is left to the commit.
    pub fn check_can_write_encrypted(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        let feature = TableFeature::ParquetEncryptionDev;
        let lists = |features: Option<HashSet<TableFeature>>| {
            features.is_some_and(|features| features.contains(&feature))
        };
        if !self.writer_features.contains(&feature)
            && (lists(protocol.reader_features_set()) || lists(protocol.writer_features_set()))
        {
            return Err(TransactionError::UnsupportedTableFeatures(vec![feature]));
        }
        Ok(())
    }

    /// The encryption checks of [`can_commit`](Self::can_commit) for a commit that creates
    /// the table (version 0), which has no snapshot to check against.
    pub fn can_create(
        &self,
        actions: &[Action],
        operation: &DeltaOperation,
    ) -> Result<(), TransactionError> {
        let Some(metadata) = actions.iter().find_map(|action| match action {
            Action::Metadata(metadata) => Some(metadata),
            _ => None,
        }) else {
            return Ok(());
        };
        check_encryption_change(None, metadata, operation)?;
        self.check_encrypted_adds(metadata.configuration(), actions)?;
        check_encryption_feature_kept(metadata.configuration(), actions)
    }

    /// Refuse data files (including change data files) committed under an encrypted
    /// `configuration` while this build cannot write encrypted files. This also covers
    /// commits labelled `Create`, which skip the write-feature check below, and hand-built
    /// ones.
    fn check_encrypted_adds(
        &self,
        configuration: &HashMap<String, String>,
        actions: &[Action],
    ) -> Result<(), TransactionError> {
        if !self
            .writer_features
            .contains(&TableFeature::ParquetEncryptionDev)
            && EncryptionConfig::is_configured(configuration)
            && actions
                .iter()
                .any(|action| matches!(action, Action::Add(_) | Action::Cdc(_)))
        {
            return Err(TransactionError::UnsupportedTableFeatures(vec![
                TableFeature::ParquetEncryptionDev,
            ]));
        }
        Ok(())
    }

    pub fn can_commit(
        &self,
        snapshot: &dyn TableReference,
        actions: &[Action],
        operation: &DeltaOperation,
    ) -> Result<(), TransactionError> {
        let new_metadata = actions.iter().find_map(|action| match action {
            Action::Metadata(metadata) => Some(metadata),
            _ => None,
        });
        // Create-or-replace removes every existing data file so does not require them to be
        // readable, and they may be encrypted even if encryption is not supported. Rather
        // than just check for a `Create` operation, also verify that all files are removed,
        // in case a hand-built commit uses a `Create` operation but does not remove all
        // existing files.
        let replaces_table = matches!(operation, DeltaOperation::Create { .. })
            && removes_every_file(snapshot, actions);
        if let Some(metadata) = new_metadata {
            check_encryption_change(
                (!replaces_table).then(|| snapshot.metadata().configuration()),
                metadata,
                operation,
            )?;
        }
        let configuration =
            new_metadata.map_or(snapshot.metadata().configuration(), |m| m.configuration());
        self.check_encrypted_adds(configuration, actions)?;
        check_encryption_feature_kept(configuration, actions)?;
        if replaces_table {
            // The old table's other protocol versions and features still must be ones
            // delta-rs supports.
            let ignoring_encryption = |result: Result<(), TransactionError>| match result {
                Err(TransactionError::UnsupportedTableFeatures(features)) => {
                    let features: Vec<_> = features
                        .into_iter()
                        .filter(|feature| *feature != TableFeature::ParquetEncryptionDev)
                        .collect();
                    if features.is_empty() {
                        Ok(())
                    } else {
                        Err(TransactionError::UnsupportedTableFeatures(features))
                    }
                }
                other => other,
            };
            ignoring_encryption(self.can_read_from_protocol(snapshot.protocol()))?;
            ignoring_encryption(self.can_write_to_protocol(snapshot.protocol()))?;
        } else {
            self.can_write_to(snapshot)?;
        }

        // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#append-only-tables
        let append_only_enabled = if snapshot.protocol().min_writer_version() < 2 {
            false
        } else if snapshot.protocol().min_writer_version() < 7 {
            snapshot.config().append_only()
        } else {
            snapshot
                .protocol()
                .writer_features()
                .ok_or(TransactionError::TableFeaturesRequired(
                    TableFeature::AppendOnly,
                ))?
                .contains(&TableFeature::AppendOnly)
                && snapshot.config().append_only()
        };
        if append_only_enabled {
            match operation {
                DeltaOperation::Restore { .. } | DeltaOperation::FileSystemCheck { .. } => {}
                _ => {
                    actions.iter().try_for_each(|action| match action {
                        Action::Remove(remove) if remove.data_change => {
                            Err(TransactionError::DeltaTableAppendOnly)
                        }
                        _ => Ok(()),
                    })?;
                }
            }
        }

        let enables_in_commit_timestamps = actions.iter().any(|action| {
            matches!(action, Action::Metadata(metadata) if metadata
                .configuration()
                .get("delta.enableInCommitTimestamps")
                .is_some_and(|value| value.eq_ignore_ascii_case("true")))
        });
        if enables_in_commit_timestamps
            && snapshot.config().enable_in_commit_timestamps != Some(true)
        {
            return Err(TransactionError::UnsupportedTableFeatures(vec![
                TableFeature::InCommitTimestamp,
            ]));
        }

        Ok(())
    }
}

/// The global protocol checker instance to validate table versions and features.
///
/// This instance is used by default in all transaction operations, since feature
/// support is not configurable but rather decided at compile time.
///
/// As we implement new features, we need to update this instance accordingly.
/// resulting version support is determined by the supported table feature set.
pub static INSTANCE: LazyLock<ProtocolChecker> = LazyLock::new(|| {
    let mut reader_features = HashSet::new();
    reader_features.insert(TableFeature::TimestampWithoutTimezone);
    reader_features.insert(TableFeature::DeletionVectors);
    reader_features.insert(TableFeature::VariantType);
    reader_features.insert(TableFeature::VariantTypePreview);
    reader_features.insert(TableFeature::V2Checkpoint);
    reader_features.insert(TableFeature::CatalogManaged);
    reader_features.insert(TableFeature::VacuumProtocolCheck);
    #[cfg(feature = "nanosecond-timestamps")]
    reader_features.insert(TableFeature::TimestampNanos);
    #[cfg(feature = "datafusion")]
    {
        reader_features.insert(TableFeature::ColumnMapping);
    }

    let mut writer_features = HashSet::new();
    writer_features.insert(TableFeature::AppendOnly);
    writer_features.insert(TableFeature::TimestampWithoutTimezone);
    #[cfg(feature = "nanosecond-timestamps")]
    writer_features.insert(TableFeature::TimestampNanos);
    writer_features.insert(TableFeature::VariantType);
    writer_features.insert(TableFeature::VariantTypePreview);
    writer_features.insert(TableFeature::V2Checkpoint);
    #[cfg(feature = "datafusion")]
    {
        writer_features.insert(TableFeature::ChangeDataFeed);
        writer_features.insert(TableFeature::Invariants);
        writer_features.insert(TableFeature::CheckConstraints);
        writer_features.insert(TableFeature::GeneratedColumns);
        writer_features.insert(TableFeature::ColumnMapping);
    }
    writer_features.insert(TableFeature::DeletionVectors);
    writer_features.insert(TableFeature::CatalogManaged);
    writer_features.insert(TableFeature::VacuumProtocolCheck);
    // Appends neither emit nor drop domain-metadata actions, so writing to a table that carries
    // them is compliant; the row-id high-water-mark upkeep that RowTracking would need is a
    // separate (still unsupported) feature.
    writer_features.insert(TableFeature::DomainMetadata);
    // Populated on commit by `maybe_set_in_commit_timestamp`.
    writer_features.insert(TableFeature::InCommitTimestamp);
    // writer_features.insert(TableFeature::IdentityColumns);
    // `checkpointProtection` is a writer-only feature which constrains checkpoint
    // creation and metadata cleanup, neither of which this crate performs when
    // writing. delta-rs only ever appends data, so it can safely claim support
    // (see https://github.com/delta-io/delta-rs/issues/4462).
    writer_features.insert(TableFeature::CheckpointProtection);

    ProtocolChecker::new(reader_features, writer_features)
});

/// Whether `actions` remove every active file of `snapshot`, as create-or-replace does.
/// `false` when the snapshot's files are not loaded, since that cannot be verified.
fn removes_every_file(snapshot: &dyn TableReference, actions: &[Action]) -> bool {
    let Ok(files) = snapshot
        .eager_snapshot()
        .snapshot()
        .try_materialized_log_data()
    else {
        return false;
    };
    let removed: HashSet<&str> = actions
        .iter()
        .filter_map(|action| match action {
            Action::Remove(remove) => Some(remove.path.as_str()),
            _ => None,
        })
        .collect();
    files
        .iter()
        .all(|file| removed.contains(file.path().as_ref()))
}

/// Refuse a Protocol action that drops `parquetEncryption-dev` while the table keeps
/// `delta.encryption.*` properties: engines without encryption support would then read
/// or write it as an ordinary table.
fn check_encryption_feature_kept(
    configuration: &HashMap<String, String>,
    actions: &[Action],
) -> Result<(), TransactionError> {
    if !EncryptionConfig::is_configured(configuration) {
        return Ok(());
    }
    let lists = |features: Option<HashSet<TableFeature>>| {
        features.is_some_and(|f| f.contains(&TableFeature::ParquetEncryptionDev))
    };
    for action in actions {
        if let Action::Protocol(protocol) = action
            && !(lists(protocol.reader_features_set()) && lists(protocol.writer_features_set()))
        {
            return Err(TransactionError::InvalidEncryptionConfig(
                "a table with 'delta.encryption.*' properties must list the \
                 'parquetEncryption-dev' reader and writer feature"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

/// Check the encryption configuration a commit installs on an existing table.
///
/// Encryption is set when a table is created, including create-or-replace, which removes
/// every data file in the same commit, and is frozen after that: turning it on or off and
/// changing `kms_id`, `footer_key`, `plaintext_footer` or `column_keys` are refused until
/// an operation exists that rewrites every data file under the new configuration in one
/// commit. Until then a later rewrite would re-emit old rows under a possibly weaker
/// configuration, and old plaintext files and log statistics would stay behind. The RFC
/// allows these changes, so this is implementation behaviour, to be relaxed later.
///
/// Restore is not exempt: restoring past a replace would re-add plaintext files.
/// `kms_configuration` is not frozen, and `column_keys` may lose the columns a schema
/// change removes, as the RFC requires. Configurations are compared as parsed values, a
/// new configuration must be valid, and a `delta.encryption.*` key the commit introduces
/// must be one this version knows.
///
/// `old_configuration` is `None` for a commit that creates the table or replaces it,
/// removing every data file.
fn check_encryption_change(
    old_configuration: Option<&HashMap<String, String>>,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> Result<(), TransactionError> {
    let invalid =
        |err: crate::DeltaTableError| TransactionError::InvalidEncryptionConfig(err.to_string());
    let refuse = |msg: String| Err(TransactionError::InvalidEncryptionConfig(msg));
    let new_configuration = metadata.configuration();
    let none = HashMap::new();
    let creates_table = old_configuration.is_none();
    let old_configuration = old_configuration.unwrap_or(&none);
    if !EncryptionConfig::is_configured(old_configuration)
        && !EncryptionConfig::is_configured(new_configuration)
    {
        return Ok(());
    }

    EncryptionConfig::check_known_properties(
        new_configuration
            .keys()
            .filter(|key| creates_table || !old_configuration.contains_key(*key)),
    )
    .map_err(invalid)?;
    // `CreateBuilder` validates a Create (and rewrites display names to physical ones)
    // before this; here is the only check for hand-built commits and schema changes,
    // which must use physical names.
    let schema = metadata.parse_schema().map_err(|err| invalid(err.into()))?;
    let column_mapping_mode = TableProperties::from(new_configuration.iter())
        .column_mapping_mode
        .unwrap_or(ColumnMappingMode::None);

    let old = if creates_table {
        None
    } else {
        EncryptionConfig::try_from_configuration(old_configuration)
            .map_err(|err| {
                TransactionError::InvalidEncryptionConfig(format!(
                    "the table's existing encryption configuration is invalid; recreate the \
                     table to replace it: {err}"
                ))
            })?
            .map(|old| old.without_columns_missing_from(&schema, column_mapping_mode))
            .transpose()
            .map_err(invalid)?
    };
    let new = EncryptionConfig::try_from_configuration(new_configuration).map_err(invalid)?;
    if let Some(new) = &new {
        new.validate_columns(&schema, metadata.partition_columns(), column_mapping_mode)
            .map_err(invalid)?;
    }

    let remedy = match operation {
        DeltaOperation::Restore { .. } => {
            "Restore cannot change a table's encryption configuration, because the restored \
             data files were written under the old one; to recover that data, read the table \
             at that version and write it into a new table"
        }
        _ => {
            "copy the data into a new table with the configuration you want, or recreate \
              this table with create-or-replace, which rewrites every data file"
        }
    };
    match (&old, &new) {
        (Some(_), None) => {
            return refuse(format!(
                "Encryption cannot be removed from a table; its data files would stay \
                 encrypted while new ones are written in plaintext. {remedy}"
            ));
        }
        (None, Some(_)) if !creates_table => {
            return refuse(format!(
                "Encryption can only be configured when a table is created; the data files \
                 already in this table would stay unencrypted. {remedy}"
            ));
        }
        (Some(old), Some(new)) => {
            if let Some(changed) = old.changed_frozen_property(new) {
                return refuse(format!(
                    "'{changed}' cannot be changed on an encrypted table; its data files \
                     would stay encrypted under the old configuration. {remedy}"
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::TableProperty;
    use crate::kernel::DataType as DeltaDataType;
    use crate::kernel::{Action, Add, Metadata, PrimitiveType, ProtocolInner, Remove, StructField};
    use crate::protocol::SaveMode;
    use crate::table::state::DeltaTableState;
    use crate::test_utils::{ActionFactory, TestSchemas};

    fn metadata_action(configuration: Option<HashMap<String, Option<String>>>) -> Metadata {
        ActionFactory::metadata(TestSchemas::simple(), None::<Vec<&str>>, configuration)
    }

    #[tokio::test]
    async fn test_can_commit_append_only() {
        let append_actions = vec![Action::Add(Add {
            path: "test".to_string(),
            data_change: true,
            ..Default::default()
        })];
        let append_op = DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
        };

        let change_actions = vec![
            Action::Add(Add {
                path: "test".to_string(),
                data_change: true,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "test".to_string(),
                data_change: true,
                ..Default::default()
            }),
        ];
        let change_op = DeltaOperation::Update { predicate: None };

        let neutral_actions = vec![
            Action::Add(Add {
                path: "test".to_string(),
                data_change: false,
                ..Default::default()
            }),
            Action::Remove(Remove {
                path: "test".to_string(),
                data_change: false,
                ..Default::default()
            }),
        ];
        let neutral_op = DeltaOperation::Update { predicate: None };

        let create_actions = |writer: i32, append: &str, feat: Vec<TableFeature>| {
            vec![
                Action::Protocol(
                    ProtocolInner {
                        min_reader_version: 1,
                        min_writer_version: writer,
                        writer_features: if writer == 7 {
                            Some(feat.into_iter().collect())
                        } else if feat.is_empty() {
                            None
                        } else {
                            Some(feat.into_iter().collect())
                        },
                        ..Default::default()
                    }
                    .as_kernel(),
                ),
                metadata_action(Some(HashMap::from([(
                    TableProperty::AppendOnly.as_ref().to_string(),
                    Some(append.to_string()),
                )])))
                .into(),
            ]
        };

        let checker = ProtocolChecker::new(HashSet::new(), WRITER_V2.clone());

        let actions = create_actions(1, "true", vec![]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );

        let actions = create_actions(2, "true", vec![]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_err()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );

        let actions = create_actions(2, "false", vec![]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );

        let actions = create_actions(7, "true", vec![TableFeature::AppendOnly]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_err()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );

        let actions = create_actions(7, "false", vec![TableFeature::AppendOnly]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );

        let actions = create_actions(7, "true", vec![]);
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
        let eager = snapshot.snapshot();
        assert!(
            checker
                .can_commit(eager, &append_actions, &append_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &change_actions, &change_op)
                .is_ok()
        );
        assert!(
            checker
                .can_commit(eager, &neutral_actions, &neutral_op)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_can_commit_accepts_domain_metadata_actions() {
        let snapshot = DeltaTableState::from_actions(vec![
            Action::Protocol(ProtocolInner::new(1, 1).as_kernel()),
            metadata_action(None).into(),
        ])
        .await
        .unwrap();
        let op = DeltaOperation::Update { predicate: None };
        let actions = vec![Action::DomainMetadata(crate::kernel::DomainMetadata {
            domain: "app.domain".to_string(),
            configuration: "{}".to_string(),
            removed: false,
        })];

        assert!(
            INSTANCE
                .can_commit(snapshot.snapshot(), &actions, &op)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn test_versions() {
        let checker_1 = ProtocolChecker::new(HashSet::new(), HashSet::new());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 1,
                    min_writer_version: 1,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_1 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_1 = snapshot_1.snapshot();
        assert!(checker_1.can_read_from(eager_1).is_ok());
        assert!(checker_1.can_write_to(eager_1).is_ok());

        let checker_2 = ProtocolChecker::new(READER_V2.clone(), HashSet::new());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 1,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_2 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_2 = snapshot_2.snapshot();
        assert!(checker_1.can_read_from(eager_2).is_err());
        assert!(checker_1.can_write_to(eager_2).is_err());
        assert!(checker_2.can_read_from(eager_1).is_ok());
        assert!(checker_2.can_read_from(eager_2).is_ok());
        assert!(checker_2.can_write_to(eager_2).is_ok());

        let checker_3 = ProtocolChecker::new(READER_V2.clone(), WRITER_V2.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 2,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_3 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_3 = snapshot_3.snapshot();
        assert!(checker_1.can_read_from(eager_3).is_err());
        assert!(checker_1.can_write_to(eager_3).is_err());
        assert!(checker_2.can_read_from(eager_3).is_ok());
        assert!(checker_2.can_write_to(eager_3).is_err());
        assert!(checker_3.can_read_from(eager_1).is_ok());
        assert!(checker_3.can_read_from(eager_2).is_ok());
        assert!(checker_3.can_read_from(eager_3).is_ok());
        assert!(checker_3.can_write_to(eager_3).is_ok());

        let checker_4 = ProtocolChecker::new(READER_V2.clone(), WRITER_V3.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 3,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_4 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_4 = snapshot_4.snapshot();
        assert!(checker_1.can_read_from(eager_4).is_err());
        assert!(checker_1.can_write_to(eager_4).is_err());
        assert!(checker_2.can_read_from(eager_4).is_ok());
        assert!(checker_2.can_write_to(eager_4).is_err());
        assert!(checker_3.can_read_from(eager_4).is_ok());
        assert!(checker_3.can_write_to(eager_4).is_err());
        assert!(checker_4.can_read_from(eager_1).is_ok());
        assert!(checker_4.can_read_from(eager_2).is_ok());
        assert!(checker_4.can_read_from(eager_3).is_ok());
        assert!(checker_4.can_read_from(eager_4).is_ok());
        assert!(checker_4.can_write_to(eager_4).is_ok());

        let checker_5 = ProtocolChecker::new(READER_V2.clone(), WRITER_V4.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 4,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_5 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_5 = snapshot_5.snapshot();
        assert!(checker_1.can_read_from(eager_5).is_err());
        assert!(checker_1.can_write_to(eager_5).is_err());
        assert!(checker_2.can_read_from(eager_5).is_ok());
        assert!(checker_2.can_write_to(eager_5).is_err());
        assert!(checker_3.can_read_from(eager_5).is_ok());
        assert!(checker_3.can_write_to(eager_5).is_err());
        assert!(checker_4.can_read_from(eager_5).is_ok());
        assert!(checker_4.can_write_to(eager_5).is_err());
        assert!(checker_5.can_read_from(eager_1).is_ok());
        assert!(checker_5.can_read_from(eager_2).is_ok());
        assert!(checker_5.can_read_from(eager_3).is_ok());
        assert!(checker_5.can_read_from(eager_4).is_ok());
        assert!(checker_5.can_read_from(eager_5).is_ok());
        assert!(checker_5.can_write_to(eager_5).is_ok());

        let checker_6 = ProtocolChecker::new(READER_V2.clone(), WRITER_V5.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 5,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_6 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_6 = snapshot_6.snapshot();
        assert!(checker_1.can_read_from(eager_6).is_err());
        assert!(checker_1.can_write_to(eager_6).is_err());
        assert!(checker_2.can_read_from(eager_6).is_ok());
        assert!(checker_2.can_write_to(eager_6).is_err());
        assert!(checker_3.can_read_from(eager_6).is_ok());
        assert!(checker_3.can_write_to(eager_6).is_err());
        assert!(checker_4.can_read_from(eager_6).is_ok());
        assert!(checker_4.can_write_to(eager_6).is_err());
        assert!(checker_5.can_read_from(eager_6).is_ok());
        assert!(checker_5.can_write_to(eager_6).is_err());
        assert!(checker_6.can_read_from(eager_1).is_ok());
        assert!(checker_6.can_read_from(eager_2).is_ok());
        assert!(checker_6.can_read_from(eager_3).is_ok());
        assert!(checker_6.can_read_from(eager_4).is_ok());
        assert!(checker_6.can_read_from(eager_5).is_ok());
        assert!(checker_6.can_read_from(eager_6).is_ok());
        assert!(checker_6.can_write_to(eager_6).is_ok());

        let checker_7 = ProtocolChecker::new(READER_V2.clone(), WRITER_V6.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner {
                    min_reader_version: 2,
                    min_writer_version: 6,
                    ..Default::default()
                }
                .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_7 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_7 = snapshot_7.snapshot();
        assert!(checker_1.can_read_from(eager_7).is_err());
        assert!(checker_1.can_write_to(eager_7).is_err());
        assert!(checker_2.can_read_from(eager_7).is_ok());
        assert!(checker_2.can_write_to(eager_7).is_err());
        assert!(checker_3.can_read_from(eager_7).is_ok());
        assert!(checker_3.can_write_to(eager_7).is_err());
        assert!(checker_4.can_read_from(eager_7).is_ok());
        assert!(checker_4.can_write_to(eager_7).is_err());
        assert!(checker_5.can_read_from(eager_7).is_ok());
        assert!(checker_5.can_write_to(eager_7).is_err());
        assert!(checker_6.can_read_from(eager_7).is_ok());
        assert!(checker_6.can_write_to(eager_7).is_err());
        assert!(checker_7.can_read_from(eager_1).is_ok());
        assert!(checker_7.can_read_from(eager_2).is_ok());
        assert!(checker_7.can_read_from(eager_3).is_ok());
        assert!(checker_7.can_read_from(eager_4).is_ok());
        assert!(checker_7.can_read_from(eager_5).is_ok());
        assert!(checker_7.can_read_from(eager_6).is_ok());
        assert!(checker_7.can_read_from(eager_7).is_ok());
        assert!(checker_7.can_write_to(eager_7).is_ok());
    }

    #[tokio::test]
    async fn test_minwriter_v4_with_cdf() {
        let checker_5 = ProtocolChecker::new(READER_V2.clone(), WRITER_V4.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner::new(2, 4)
                    .append_writer_features(vec![TableFeature::ChangeDataFeed])
                    .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_5 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_5 = snapshot_5.snapshot();
        assert!(checker_5.can_write_to(eager_5).is_ok());
    }

    /// Technically we do not yet support generated columns, but it is okay to "accept" writing to
    /// a column with minWriterVersion=4 and the generated columns feature as long as the
    /// `delta.generationExpression` isn't actually defined the write is still allowed
    #[tokio::test]
    async fn test_minwriter_v4_with_generated_columns() {
        let checker_5 = ProtocolChecker::new(READER_V2.clone(), WRITER_V4.clone());
        let actions = vec![
            Action::Protocol(
                ProtocolInner::new(2, 4)
                    .append_writer_features([TableFeature::GeneratedColumns])
                    .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot_5 = DeltaTableState::from_actions(actions).await.unwrap();
        let eager_5 = snapshot_5.snapshot();
        assert!(checker_5.can_write_to(eager_5).is_ok());
    }

    #[tokio::test]
    async fn test_minwriter_v4_with_generated_columns_and_expressions() {
        let checker_5 = ProtocolChecker::new(Default::default(), WRITER_V4.clone());
        let actions = vec![Action::Protocol(ProtocolInner::new(1, 4).as_kernel())];

        let table = crate::DeltaTable::new_in_memory()
            .create()
            .with_column(
                "value",
                DeltaDataType::Primitive(PrimitiveType::Integer),
                true,
                Some(HashMap::from([(
                    "delta.generationExpression".into(),
                    "x IS TRUE".into(),
                )])),
            )
            .with_actions(actions)
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await
            .expect("failed to make a version 4 table with EnableChangeDataFeed");
        let eager_5 = table
            .snapshot()
            .expect("Failed to get snapshot from test table");
        assert!(checker_5.can_write_to(eager_5).is_ok());
    }

    #[tokio::test]
    async fn test_variant_reader_writer_features_are_supported() {
        let checker = ProtocolChecker::new(
            HashSet::from_iter([TableFeature::VariantType, TableFeature::VariantTypePreview]),
            HashSet::from_iter([TableFeature::VariantType, TableFeature::VariantTypePreview]),
        );

        for feature in [TableFeature::VariantType, TableFeature::VariantTypePreview] {
            let actions = vec![
                Action::Protocol(
                    ProtocolInner::new(3, 7)
                        .append_reader_features([feature.clone()])
                        .append_writer_features([feature.clone()])
                        .as_kernel(),
                ),
                metadata_action(None).into(),
            ];
            let snapshot = DeltaTableState::from_actions(actions).await.unwrap();
            let eager = snapshot.snapshot();
            assert!(checker.can_read_from(eager).is_ok());
            assert!(checker.can_write_to(eager).is_ok());
        }
    }

    #[tokio::test]
    async fn test_minreader_v3_checks_explicit_reader_features() {
        let checker = ProtocolChecker::new(
            HashSet::from_iter([TableFeature::VariantType]),
            HashSet::from_iter([TableFeature::VariantType]),
        );

        let actions = vec![
            Action::Protocol(
                ProtocolInner::new(3, 7)
                    .append_reader_features([
                        TableFeature::VariantType,
                        TableFeature::VariantShreddingPreview,
                    ])
                    .append_writer_features([
                        TableFeature::VariantType,
                        TableFeature::VariantShreddingPreview,
                    ])
                    .as_kernel(),
            ),
            metadata_action(None).into(),
        ];
        let snapshot = DeltaTableState::from_actions(actions).await.unwrap();

        let err = checker.can_read_from(snapshot.snapshot()).unwrap_err();
        assert!(matches!(
            err,
            TransactionError::UnsupportedTableFeatures(features)
                if features == vec![TableFeature::VariantShreddingPreview]
        ));
    }

    #[tokio::test]
    async fn test_check_can_write_variant_requires_table_feature() {
        let checker = ProtocolChecker::new(
            HashSet::from_iter([TableFeature::VariantType]),
            HashSet::from_iter([TableFeature::VariantType]),
        );
        let schema = Schema::try_new(vec![StructField::new(
            "v",
            DeltaDataType::unshredded_variant(),
            true,
        )])
        .unwrap();

        let missing_feature = DeltaTableState::from_actions(vec![
            Action::Protocol(
                ProtocolInner::new(3, 7)
                    .append_reader_features([TableFeature::DeletionVectors])
                    .append_writer_features([TableFeature::DeletionVectors])
                    .as_kernel(),
            ),
            metadata_action(None).into(),
        ])
        .await
        .unwrap();
        assert!(
            checker
                .check_can_write_variant(missing_feature.snapshot(), &schema)
                .is_err()
        );

        let preview_feature = DeltaTableState::from_actions(vec![
            Action::Protocol(
                ProtocolInner::new(3, 7)
                    .append_reader_features([TableFeature::VariantTypePreview])
                    .append_writer_features([TableFeature::VariantTypePreview])
                    .as_kernel(),
            ),
            metadata_action(None).into(),
        ])
        .await
        .unwrap();
        assert!(
            checker
                .check_can_write_variant(preview_feature.snapshot(), &schema)
                .is_ok()
        );
    }

    /// An encrypted table whose snapshot `check_encryption_change` can be run against.
    async fn encrypted_table() -> crate::DeltaTable {
        use crate::operations::create::CreateBuilder;

        CreateBuilder::new()
            .with_location("memory:///")
            .with_columns(TestSchemas::simple().fields().cloned())
            .with_configuration_property(TableProperty::EncryptionKmsId, Some("test-kms"))
            .with_configuration_property(TableProperty::EncryptionFooterKey, Some("fk"))
            .with_configuration_property(
                TableProperty::EncryptionColumnKeys,
                Some("pii:value,modified"),
            )
            .with_configuration_property(
                TableProperty::EncryptionKmsConfiguration,
                Some(r#"{"endpoint":"a"}"#),
            )
            .await
            .unwrap()
    }

    fn set_properties() -> DeltaOperation {
        DeltaOperation::SetTableProperties {
            properties: HashMap::new(),
        }
    }

    /// A metadata commit with no `delta.encryption.*` property on either side is not an
    /// encryption change, so nothing about it is checked or reported as one.
    #[test]
    fn plaintext_metadata_skips_the_encryption_check() {
        let metadata: Metadata = serde_json::from_value(serde_json::json!({
            "id": "id",
            "format": { "provider": "parquet", "options": {} },
            "schemaString": "not a schema",
            "partitionColumns": [],
            "configuration": {},
        }))
        .unwrap();
        check_encryption_change(Some(&HashMap::new()), &metadata, &set_properties()).unwrap();
    }

    /// A build that cannot write encrypted files refuses data files under an encrypted
    /// configuration however the commit is labelled, including the commit that creates
    /// the table, which has no snapshot; that commit's configuration is validated too.
    #[tokio::test]
    async fn encrypted_tables_refuse_adds_from_hand_built_commits() {
        use crate::kernel::MetadataExt as _;
        use crate::protocol::SaveMode;
        use crate::table::config::ENCRYPTION_COLUMN_KEYS_PROP;

        let checker = ProtocolChecker::new(HashSet::new(), HashSet::new());
        let table = encrypted_table().await;
        let snapshot = table.snapshot().unwrap().snapshot();
        let metadata = snapshot.metadata().clone();
        let create = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: url::Url::parse("memory:///").unwrap(),
            protocol: snapshot.protocol().clone(),
            metadata: metadata.clone(),
        };
        let add = Action::Add(Add {
            path: "plain.parquet".to_string(),
            ..Default::default()
        });

        let cdc = Action::Cdc(crate::kernel::AddCDCFile {
            path: "_change_data/plain.parquet".to_string(),
            ..Default::default()
        });
        for actions in [
            vec![add.clone()],
            vec![Action::Metadata(metadata.clone()), add.clone()],
            vec![Action::Metadata(metadata.clone()), cdc],
        ] {
            let err = checker.can_commit(snapshot, &actions, &create).unwrap_err();
            assert!(
                matches!(err, TransactionError::UnsupportedTableFeatures(_)),
                "{err}"
            );
        }
        let err = checker
            .can_create(&[Action::Metadata(metadata.clone()), add], &create)
            .unwrap_err();
        assert!(
            matches!(err, TransactionError::UnsupportedTableFeatures(_)),
            "{err}"
        );
        // A Create with encryption configured is allowed if no files are added
        checker
            .can_create(&[Action::Metadata(metadata.clone())], &create)
            .unwrap();

        let overlapping = metadata
            .add_config_key(
                ENCRYPTION_COLUMN_KEYS_PROP.to_string(),
                "k1:value;k2:value".to_string(),
            )
            .unwrap();
        let err = checker
            .can_create(&[Action::Metadata(overlapping)], &create)
            .unwrap_err();
        assert!(
            matches!(err, TransactionError::InvalidEncryptionConfig(_)),
            "{err}"
        );

        assert!(create.read_whole_table());

        // A Protocol action may not drop the feature while the properties stay.
        let err = checker
            .can_commit(
                snapshot,
                &[Action::Protocol(ProtocolInner::new(1, 2).as_kernel())],
                &set_properties(),
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains("parquetEncryption-dev"), "{err}");
    }

    /// A `Create` label on a commit that keeps a data file is not a replace, so it cannot
    /// install encryption on, or change it for, the files that stay.
    #[tokio::test]
    async fn create_label_without_removing_every_file_does_not_replace() {
        use crate::kernel::MetadataExt as _;
        use crate::protocol::SaveMode;

        let table = crate::DeltaTable::new_in_memory()
            .create()
            .with_columns(TestSchemas::simple().fields().cloned())
            .with_actions([Action::Add(crate::test_utils::make_test_add(
                "plain.parquet",
                &[],
                0,
            ))])
            .await
            .unwrap();
        let snapshot = table.snapshot().unwrap().snapshot();
        let encrypted = snapshot
            .metadata()
            .clone()
            .add_config_key(
                TableProperty::EncryptionKmsId.as_ref().to_string(),
                "kms".to_string(),
            )
            .unwrap()
            .add_config_key(
                TableProperty::EncryptionFooterKey.as_ref().to_string(),
                "fk".to_string(),
            )
            .unwrap();
        let create = DeltaOperation::Create {
            mode: SaveMode::Overwrite,
            location: url::Url::parse("memory:///").unwrap(),
            protocol: snapshot.protocol().clone(),
            metadata: encrypted.clone(),
        };
        let err = INSTANCE
            .can_commit(snapshot, &[Action::Metadata(encrypted.clone())], &create)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("only be configured when a table is created"),
            "{err}"
        );

        let remove = Action::Remove(Remove {
            path: "plain.parquet".to_string(),
            data_change: true,
            ..Default::default()
        });
        INSTANCE
            .can_commit(snapshot, &[Action::Metadata(encrypted), remove], &create)
            .unwrap();
    }

    /// Changing the keys of an encrypted table would leave its existing files encrypted
    /// under the old ones, so only the KMS client configuration may change.
    #[tokio::test]
    async fn encryption_keys_cannot_change_on_an_encrypted_table() {
        use crate::kernel::MetadataExt as _;

        let table = encrypted_table().await;
        let snapshot = table.snapshot().unwrap().snapshot();
        let metadata = snapshot.metadata().clone();

        for (key, value) in [
            (TableProperty::EncryptionKmsId, "other-kms"),
            (TableProperty::EncryptionFooterKey, "fk2"),
            (TableProperty::EncryptionPlaintextFooter, "true"),
            (TableProperty::EncryptionColumnKeys, "pii:id"),
        ] {
            let changed = metadata
                .clone()
                .add_config_key(key.as_ref().to_string(), value.to_string())
                .unwrap();
            let err = check_encryption_change(
                Some(snapshot.metadata().configuration()),
                &changed,
                &set_properties(),
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("cannot be changed"), "{}: {err}", key.as_ref());
            assert!(err.contains(key.as_ref()), "{err}");
        }

        // The same configuration, and a different KMS endpoint, are fine.
        check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &metadata,
            &set_properties(),
        )
        .unwrap();
        let reconfigured = metadata
            .add_config_key(
                TableProperty::EncryptionKmsConfiguration
                    .as_ref()
                    .to_string(),
                r#"{"endpoint":"b"}"#.to_string(),
            )
            .unwrap();
        check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &reconfigured,
            &set_properties(),
        )
        .unwrap();
    }

    /// Dropping an encrypted column drops it from `column_keys`, as the RFC's schema-change
    /// rule requires; a commit that keeps naming it, or drops the last one, is refused.
    #[tokio::test]
    async fn dropping_an_encrypted_column_shrinks_column_keys() {
        use crate::kernel::{MetadataExt as _, StructType};
        use crate::table::config::ENCRYPTION_COLUMN_KEYS_PROP;

        let table = encrypted_table().await;
        let snapshot = table.snapshot().unwrap().snapshot();
        let without = |dropped: &[&str]| {
            StructType::try_new(
                TestSchemas::simple()
                    .fields()
                    .filter(|f| !dropped.contains(&f.name().as_str()))
                    .cloned(),
            )
            .unwrap()
        };
        let dropped_modified = snapshot
            .metadata()
            .clone()
            .with_schema(without(&["modified"]).into())
            .unwrap();
        let err = check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &dropped_modified,
            &set_properties(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("not in the table"), "{err}");

        let pruned = dropped_modified
            .add_config_key(
                ENCRYPTION_COLUMN_KEYS_PROP.to_string(),
                "pii:value".to_string(),
            )
            .unwrap();
        check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &pruned,
            &set_properties(),
        )
        .unwrap();

        let uniform = snapshot
            .metadata()
            .clone()
            .with_schema(without(&["value", "modified"]).into())
            .unwrap()
            .remove_config_key(ENCRYPTION_COLUMN_KEYS_PROP)
            .unwrap();
        let err = check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &uniform,
            &set_properties(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("uniform encryption"), "{err}");
    }

    /// Restore past a replace would re-add plaintext files, so it is refused like any other
    /// change.
    #[tokio::test]
    async fn restore_cannot_change_encryption() {
        use crate::kernel::MetadataExt as _;

        let table = encrypted_table().await;
        let snapshot = table.snapshot().unwrap().snapshot();
        let mut plaintext = snapshot.metadata().clone();
        for key in [
            TableProperty::EncryptionKmsId,
            TableProperty::EncryptionFooterKey,
            TableProperty::EncryptionColumnKeys,
            TableProperty::EncryptionKmsConfiguration,
        ] {
            plaintext = plaintext.remove_config_key(key.as_ref()).unwrap();
        }
        let rekeyed = snapshot
            .metadata()
            .clone()
            .add_config_key(
                TableProperty::EncryptionFooterKey.as_ref().to_string(),
                "fk-old".to_string(),
            )
            .unwrap();
        let restore = DeltaOperation::Restore {
            version: Some(0),
            datetime: None,
        };

        for changed in [&plaintext, &rekeyed] {
            let err = check_encryption_change(
                Some(snapshot.metadata().configuration()),
                changed,
                &restore,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("Restore cannot change"), "{err}");
            assert!(err.contains("write it into a new table"), "{err}");
        }
        // The same configuration restores fine.
        check_encryption_change(
            Some(snapshot.metadata().configuration()),
            snapshot.metadata(),
            &restore,
        )
        .unwrap();
    }

    /// Create-or-replace removes every data file without reading one, so a build that can
    /// neither read nor write encrypted tables can still replace one, with new keys or
    /// with none. Needs `datafusion`: an encrypted table is on writer version 7, which
    /// lists `invariants`, and a build without it cannot commit to such a table.
    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn create_or_replace_can_replace_an_encrypted_table() {
        use crate::operations::create::CreateBuilder;
        use crate::protocol::SaveMode;
        use crate::table::config::ENCRYPTION_FOOTER_KEY_PROP;

        let table = encrypted_table().await;
        let replace = || {
            CreateBuilder::new()
                .with_log_store(table.log_store())
                .with_columns(TestSchemas::simple().fields().cloned())
                .with_save_mode(SaveMode::Overwrite)
        };

        let rekeyed = replace()
            .with_configuration_property(TableProperty::EncryptionKmsId, Some("test-kms"))
            .with_configuration_property(TableProperty::EncryptionFooterKey, Some("fk2"))
            .await
            .unwrap();
        let configuration = rekeyed.snapshot().unwrap().metadata().configuration();
        assert_eq!(
            configuration
                .get(ENCRYPTION_FOOTER_KEY_PROP)
                .map(String::as_str),
            Some("fk2")
        );

        let plaintext = replace().await.unwrap();
        let configuration = plaintext.snapshot().unwrap().metadata().configuration();
        assert!(
            !EncryptionConfig::is_configured(configuration),
            "{configuration:?}"
        );
    }

    /// Reordering `column_keys` or spelling the `plaintext_footer` default is not a change.
    #[tokio::test]
    async fn reordered_encryption_properties_are_not_a_change() {
        use crate::kernel::MetadataExt as _;

        let table = encrypted_table().await;
        let snapshot = table.snapshot().unwrap().snapshot();
        let reordered = snapshot
            .metadata()
            .clone()
            .add_config_key(
                TableProperty::EncryptionColumnKeys.as_ref().to_string(),
                " pii : modified , value ".to_string(),
            )
            .unwrap()
            .add_config_key(
                TableProperty::EncryptionPlaintextFooter
                    .as_ref()
                    .to_string(),
                "false".to_string(),
            )
            .unwrap();
        check_encryption_change(
            Some(snapshot.metadata().configuration()),
            &reordered,
            &set_properties(),
        )
        .unwrap();
    }

    /// Another engine may have stored a `dataSkippingStatsColumns` naming an encrypted
    /// column (`value`). That is not an encryption change, so it does not block a commit
    /// that changes something else.
    #[tokio::test]
    async fn existing_stats_columns_naming_an_encrypted_column_do_not_block_commits() {
        use crate::kernel::MetadataExt as _;

        let table = encrypted_table().await;
        let existing = table
            .snapshot()
            .unwrap()
            .metadata()
            .clone()
            .add_config_key(
                TableProperty::DataSkippingStatsColumns.as_ref().to_string(),
                "id,value".to_string(),
            )
            .unwrap();
        let changed = existing
            .clone()
            .add_config_key(
                TableProperty::CheckpointInterval.as_ref().to_string(),
                "20".to_string(),
            )
            .unwrap();
        check_encryption_change(Some(existing.configuration()), &changed, &set_properties())
            .unwrap();
    }
}
