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
use crate::protocol::{DeltaOperation, SaveMode};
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

    /// Check if delta-rs can write data files under `protocol`, for callers without a
    /// snapshot or that upload before any commit check.
    pub fn can_write_to_new_protocol(&self, protocol: &Protocol) -> Result<(), TransactionError> {
        // NOTE: writers must always support all required reader features
        self.can_read_from_protocol(protocol)?;
        self.can_write_to_protocol(protocol)
    }

    /// Refuse `protocol` if it lists `parquetEncryption-dev` while this build cannot write
    /// encrypted files. For blind appends, which upload with the delta-rs writer and commit
    /// through kernel: every other feature is left to that commit.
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

    /// The checks of [`can_commit`](Self::can_commit) for a commit that creates the table
    /// (version 0), which has no snapshot to check against.
    pub fn can_create(
        &self,
        actions: &[Action],
        operation: &DeltaOperation,
    ) -> Result<(), TransactionError> {
        let commit = CommitActions::new(actions);
        if let Some(metadata) = commit.metadata {
            check_encryption_feature_kept(metadata.configuration(), commit.protocol)?;
            // No snapshot means version 0: this commit creates the table whatever its
            // operation.
            check_encryption_change(&HashMap::new(), true, metadata, operation)?;
        }
        if let Some(protocol) = commit.protocol {
            self.can_add_data_files(protocol, &commit)?;
        }
        Ok(())
    }

    /// Refuse data files (including change data files) committed under a `protocol` this
    /// build cannot write. A commit without data files passes, so a table with an
    /// unsupported feature can still be created or replaced as metadata only.
    fn can_add_data_files(
        &self,
        protocol: &Protocol,
        commit: &CommitActions<'_>,
    ) -> Result<(), TransactionError> {
        if !commit.adds_data_files {
            return Ok(());
        }
        self.can_write_to_new_protocol(protocol)
    }

    pub fn can_commit(
        &self,
        snapshot: &dyn TableReference,
        actions: &[Action],
        operation: &DeltaOperation,
    ) -> Result<(), TransactionError> {
        let commit = CommitActions::new(actions);
        let configuration = commit
            .metadata
            .map_or(snapshot.metadata().configuration(), |m| m.configuration());
        let protocol = commit.protocol.unwrap_or(snapshot.protocol());
        if commit.metadata.is_some() || commit.protocol.is_some() {
            check_encryption_feature_kept(configuration, Some(protocol))?;
        }
        if let Some(metadata) = commit.metadata {
            // Create-or-replace removes every existing data file, so nothing of the old
            // encryption configuration carries over.
            let replaces_table = matches!(
                operation,
                DeltaOperation::Create {
                    mode: SaveMode::Overwrite,
                    ..
                }
            );
            check_encryption_change(
                snapshot.metadata().configuration(),
                replaces_table,
                metadata,
                operation,
            )?;
        }

        // The check below only covers the snapshot's protocol: data files must also be
        // writable under the protocol this commit installs.
        self.can_add_data_files(protocol, &commit)?;
        self.can_write_to(snapshot)?;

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

/// What a commit's actions install, gathered in one pass.
#[derive(Default)]
struct CommitActions<'a> {
    protocol: Option<&'a Protocol>,
    metadata: Option<&'a Metadata>,
    /// Whether the commit carries `add` or `cdc` actions.
    adds_data_files: bool,
}

impl<'a> CommitActions<'a> {
    fn new(actions: &'a [Action]) -> Self {
        let mut commit = Self::default();
        for action in actions {
            match action {
                Action::Protocol(protocol) => {
                    commit.protocol.get_or_insert(protocol);
                }
                Action::Metadata(metadata) => {
                    commit.metadata.get_or_insert(metadata);
                }
                Action::Add(_) | Action::Cdc(_) => commit.adds_data_files = true,
                _ => {}
            }
        }
        commit
    }
}

/// Refuse a commit that leaves the table with `delta.encryption.*` properties under a
/// protocol without `parquetEncryption-dev`: engines without encryption support would then
/// read or write it as an ordinary table. `protocol` is the one in force after the commit,
/// `None` when a commit that creates the table carries none.
fn check_encryption_feature_kept(
    configuration: &HashMap<String, String>,
    protocol: Option<&Protocol>,
) -> Result<(), TransactionError> {
    let lists = |features: Option<HashSet<TableFeature>>| {
        features.is_some_and(|f| f.contains(&TableFeature::ParquetEncryptionDev))
    };
    if EncryptionConfig::is_configured(configuration)
        && !protocol.is_some_and(|protocol| {
            lists(protocol.reader_features_set()) && lists(protocol.writer_features_set())
        })
    {
        return Err(TransactionError::InvalidEncryptionConfig(
            "a table with 'delta.encryption.*' properties must list the \
             'parquetEncryption-dev' reader and writer feature"
                .to_string(),
        ));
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
/// `creates_table` is set for the commit that creates the table (version 0, whatever its
/// operation: a first write creates the table too) and for create-or-replace. Nothing of
/// `old_configuration` carries over then.
fn check_encryption_change(
    old_configuration: &HashMap<String, String>,
    creates_table: bool,
    metadata: &Metadata,
    operation: &DeltaOperation,
) -> Result<(), TransactionError> {
    let invalid =
        |err: crate::DeltaTableError| TransactionError::InvalidEncryptionConfig(err.to_string());
    let refuse = |msg: String| Err(TransactionError::InvalidEncryptionConfig(msg));

    let new_configuration = metadata.configuration();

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
        new.validate_stats_columns(
            new_configuration,
            &schema,
            metadata.partition_columns(),
            column_mapping_mode,
        )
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
        check_encryption_change(&HashMap::new(), false, &metadata, &set_properties()).unwrap();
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
        let protocol = Action::Protocol(snapshot.protocol().clone());
        let err = checker
            .can_create(
                &[protocol.clone(), Action::Metadata(metadata.clone()), add],
                &create,
            )
            .unwrap_err();
        assert!(
            matches!(err, TransactionError::UnsupportedTableFeatures(_)),
            "{err}"
        );
        // A Create with encryption configured is allowed if no files are added
        checker
            .can_create(&[protocol, Action::Metadata(metadata.clone())], &create)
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

    /// A hand-built commit that sets `delta.encryption.*` properties without a Protocol
    /// action is refused unless the table's protocol already lists the feature: an engine
    /// without encryption support would otherwise treat the table as an ordinary one.
    #[rstest::rstest]
    #[case::replace_of_a_plaintext_table(true)]
    #[case::create(false)]
    #[tokio::test]
    async fn encryption_properties_need_the_feature_in_the_protocol(#[case] table_exists: bool) {
        use crate::kernel::MetadataExt as _;

        let table = crate::DeltaTable::new_in_memory()
            .create()
            .with_columns(TestSchemas::simple().fields().cloned())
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
        let actions = [
            Action::Metadata(encrypted),
            Action::Add(Add {
                path: "plain.parquet".to_string(),
                ..Default::default()
            }),
        ];

        let result = if table_exists {
            INSTANCE.can_commit(snapshot, &actions, &create)
        } else {
            INSTANCE.can_create(&actions, &create)
        };
        let err = result
            .expect_err("encryption properties were committed without the table feature")
            .to_string();
        assert!(err.contains("parquetEncryption-dev"), "{err}");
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
                snapshot.metadata().configuration(),
                false,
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
            snapshot.metadata().configuration(),
            false,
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
            snapshot.metadata().configuration(),
            false,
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
            snapshot.metadata().configuration(),
            false,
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
            snapshot.metadata().configuration(),
            false,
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
            snapshot.metadata().configuration(),
            false,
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
                snapshot.metadata().configuration(),
                false,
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
            snapshot.metadata().configuration(),
            false,
            snapshot.metadata(),
            &restore,
        )
        .unwrap();
    }

    /// Create-or-replace is a commit to the existing table like any other: a build that
    /// cannot write encrypted tables cannot replace one.
    #[tokio::test]
    async fn create_or_replace_needs_support_for_the_replaced_table() {
        use crate::operations::create::CreateBuilder;
        use crate::protocol::SaveMode;

        let table = encrypted_table().await;
        // Moot once this build writes encrypted tables.
        if INSTANCE
            .can_write_to(table.snapshot().unwrap().snapshot())
            .is_ok()
        {
            return;
        }
        let err = CreateBuilder::new()
            .with_log_store(table.log_store())
            .with_columns(TestSchemas::simple().fields().cloned())
            .with_save_mode(SaveMode::Overwrite)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                crate::DeltaTableError::Transaction {
                    source: TransactionError::UnsupportedTableFeatures(_)
                }
            ),
            "{err:?}"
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
            snapshot.metadata().configuration(),
            false,
            &reordered,
            &set_properties(),
        )
        .unwrap();
    }
}
