//! Delta Table read and write implementation

use std::fmt;
use std::fmt::Formatter;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use delta_kernel::expressions::PredicateRef;
use futures::TryStreamExt;
use futures::future::ready;
use futures::stream::{BoxStream, once};
use object_store::path::Path;
use serde::de::{Error, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use url::Url;

use self::state::DeltaTableState;
use crate::kernel::{
    ActiveAddOptions, AddStatsPolicy, CommitInfo, DataCheck, EagerSnapshot, LogicalFileView,
    Snapshot, Version,
};
use crate::logstore::{LogStoreConfig, LogStoreRef, ObjectStoreRef};
use crate::partitions::FilterLiteral;
use crate::{DeltaResult, DeltaTableBuilder, DeltaTableError};

mod blind;
pub mod builder;
pub mod config;
pub mod state;

mod columns;

pub use blind::{BlindCommitOptions, BlindDeltaTable};

// Re-exposing for backwards compatibility
pub use columns::*;

/// In memory representation of a Delta Table
///
/// A DeltaTable is a purely logical concept that represents a dataset that can evolve over time.
/// To attain concrete information about a table a snapshot need to be loaded.
/// Most commonly this is the latest state of the table, but may also loaded for a specific
/// version or point in time.
#[derive(Clone)]
pub struct DeltaTable {
    /// The state of the table as of the most recent loaded Delta log entry.
    pub state: Option<DeltaTableState>,
    /// log store
    pub(crate) log_store: LogStoreRef,
}

impl Serialize for DeltaTable {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(None)?;
        seq.serialize_element(&self.state)?;
        seq.serialize_element(self.log_store.config())?;
        seq.end()
    }
}

impl<'de> Deserialize<'de> for DeltaTable {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct DeltaTableVisitor {}

        impl<'de> Visitor<'de> for DeltaTableVisitor {
            type Value = DeltaTable;

            fn expecting(&self, formatter: &mut Formatter) -> fmt::Result {
                formatter.write_str("struct DeltaTable")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let state = seq
                    .next_element()?
                    .ok_or_else(|| A::Error::invalid_length(0, &self))?;
                #[derive(Deserialize)]
                #[serde(untagged)]
                enum StorageOrLegacyConfig {
                    Storage(Box<LogStoreConfig>),
                    Legacy {
                        #[serde(rename = "requireFiles", alias = "require_files")]
                        _require_files: bool,
                    },
                }
                let storage_config = match seq
                    .next_element()?
                    .ok_or_else(|| A::Error::invalid_length(1, &self))?
                {
                    StorageOrLegacyConfig::Storage(config) => *config,
                    StorageOrLegacyConfig::Legacy { .. } => seq
                        .next_element()?
                        .ok_or_else(|| A::Error::invalid_length(2, &self))?,
                };
                let log_store = crate::logstore::logstore_for(
                    storage_config.location(),
                    storage_config.options().clone(),
                )
                .map_err(|_| A::Error::custom("Failed deserializing LogStore"))?;

                let table = DeltaTable { state, log_store };
                Ok(table)
            }
        }

        deserializer.deserialize_seq(DeltaTableVisitor {})
    }
}

impl DeltaTable {
    /// Create a new Delta Table struct without loading any data from backing storage.
    ///
    /// NOTE: This is for advanced users. If you don't know why you need to use this method, please
    /// call one of the `open_table` helper methods instead.
    pub fn new(log_store: LogStoreRef) -> Self {
        Self {
            state: None,
            log_store,
        }
    }

    /// Create a new [`DeltaTable`] instance, backed by an un-initialized in memory table
    ///
    /// Using this will not persist any changes beyond the lifetime of the table object.
    /// The main purpose of in-memory tables is for use in testing.
    ///
    /// ```
    /// use deltalake_core::DeltaTable;
    /// let table = DeltaTable::new_in_memory();
    /// ```
    pub fn new_in_memory() -> Self {
        let url = Url::parse("memory:///").unwrap();
        DeltaTableBuilder::from_url(url).unwrap().build().unwrap()
    }

    /// Create a new [`DeltaTable`] from a [`DeltaTableState`] without loading any
    /// data from backing storage.
    ///
    /// NOTE: This is for advanced users. If you don't know why you need to use this method,
    /// please call one of the `open_table` helper methods instead.
    pub(crate) fn new_with_state(log_store: LogStoreRef, state: DeltaTableState) -> Self {
        Self {
            state: Some(state),
            log_store,
        }
    }

    /// get a shared reference to the delta object store
    pub fn object_store(&self) -> ObjectStoreRef {
        self.log_store.object_store()
    }

    /// Check if the [`DeltaTable`] exists
    pub async fn verify_deltatable_existence(&self) -> DeltaResult<bool> {
        self.log_store.is_delta_table_location().await
    }

    /// The URI of the underlying data
    pub fn table_url(&self) -> &Url {
        self.log_store.root_url()
    }

    /// get a shared reference to the log store
    pub fn log_store(&self) -> LogStoreRef {
        self.log_store.clone()
    }

    /// returns the latest available version of the table
    pub async fn get_latest_version(&self) -> Result<Version, DeltaTableError> {
        self.log_store
            .get_latest_version(self.version().unwrap_or(0))
            .await
    }

    /// Currently loaded version of the table - if any.
    ///
    /// This will return the latest version of the table if it has been loaded.
    /// Returns `None` if the table has not been loaded.
    pub fn version(&self) -> Option<Version> {
        self.state.as_ref().map(|s| s.version())
    }

    /// Load DeltaTable with data from latest checkpoint
    pub async fn load(&mut self) -> Result<(), DeltaTableError> {
        self.update_incremental(None).await
    }

    /// Updates the DeltaTable to the most recent state committed to the transaction log by
    /// loading the last checkpoint and incrementally applying each version since.
    pub async fn update_state(&mut self) -> Result<(), DeltaTableError> {
        self.update_incremental(None).await
    }

    /// Updates the DeltaTable by incrementally applying newer versions, optionally bounded by
    /// `max_version`.
    ///
    /// This API is forward-only. Use [`DeltaTable::load_version`] to load an older version.
    pub async fn update_incremental(
        &mut self,
        max_version: Option<Version>,
    ) -> Result<(), DeltaTableError> {
        let Some(state) = self.state.as_mut() else {
            self.state = Some(DeltaTableState::try_new(&self.log_store, max_version).await?);
            return Ok(());
        };

        let current_version = state.version();
        if let Some(requested_version) = max_version
            && requested_version < current_version
        {
            return Err(DeltaTableError::VersionDowngrade {
                current_version,
                requested_version,
            });
        }

        state.update(&self.log_store, max_version).await?;
        Ok(())
    }

    /// Loads the DeltaTable state for the given version.
    pub async fn load_version(&mut self, version: Version) -> Result<(), DeltaTableError> {
        if let Some(snapshot) = &self.state
            && snapshot.version() > version
        {
            self.state = None;
        }
        self.update_incremental(Some(version)).await
    }

    /// Streams provenance information for each write to the table, newest commit first.
    ///
    /// The table history retention is based on the `logRetentionDuration` property of the Delta Table, 30 days by default.
    /// If `limit` is given, this returns the information of the latest `limit` commits made to this table. Otherwise,
    /// it returns all commits from the earliest commit.
    pub fn history(&self, limit: Option<usize>) -> BoxStream<'_, DeltaResult<CommitInfo>> {
        let Some(state) = self.state.as_ref() else {
            return Box::pin(once(ready(Err(DeltaTableError::NotInitialized))));
        };
        let log_store = self.log_store();
        Box::pin(
            once(async move {
                state
                    .snapshot()
                    .commit_infos(&log_store, limit, false)
                    .await
            })
            .try_flatten()
            .try_filter_map(|(_, info)| ready(Ok(info))),
        )
    }

    /// Streams the commit info of each write to the table together with the version of the
    /// commit it was read from, newest commit first.
    ///
    /// Unlike [`DeltaTable::history`], the stream is bounded at the version of the loaded table,
    /// so it never yields more than `limit` entries and never yields commits newer than the
    /// loaded table. Commits without a `commitInfo` action are still yielded, with `None` for
    /// the commit info.
    pub fn history_with_versions(
        &self,
        limit: Option<usize>,
    ) -> BoxStream<'_, DeltaResult<(Version, Option<CommitInfo>)>> {
        let Some(state) = self.state.as_ref() else {
            return Box::pin(once(ready(Err(DeltaTableError::NotInitialized))));
        };
        let log_store = self.log_store();
        Box::pin(
            once(async move { state.snapshot().commit_infos(&log_store, limit, true).await })
                .try_flatten(),
        )
    }

    #[cfg(test)]
    /// We have enough internal tests that just need to check the last commit of the table.
    ///
    /// This is a silly convenience function to reduce some copy-paste in tests
    pub(crate) async fn last_commit(&self) -> Result<CommitInfo, DeltaTableError> {
        let mut infos: Vec<_> = self.history(Some(1)).try_collect().await?;
        infos.pop().ok_or(DeltaTableError::Generic(
            "Somehow there is nothing in the history!".into(),
        ))
    }

    /// Stream all logical files matching the provided kernel [`Predicate`](delta_kernel::expressions::Predicate).
    ///
    /// Predicates over partition columns select files exactly. Predicates over
    /// data columns are evaluated against file statistics and select a superset:
    /// every file that may contain a matching row, including files without
    /// statistics for the referenced columns.
    pub fn get_active_add_actions_by_predicate(
        &self,
        predicate: Option<PredicateRef>,
    ) -> BoxStream<'_, DeltaResult<LogicalFileView>> {
        let Some(state) = self.state.as_ref() else {
            return Box::pin(futures::stream::once(async {
                Err(DeltaTableError::NotInitialized)
            }));
        };
        state.snapshot().file_views(&self.log_store, predicate)
    }

    /// Stream all logical files matching the provided conjunction (AND) of
    /// `(column, op, value)` partition filter literals.
    pub fn get_active_add_actions_by_partitions(
        &self,
        filters: &[FilterLiteral<'_>],
    ) -> BoxStream<'_, DeltaResult<LogicalFileView>> {
        let Some(state) = self.state.as_ref() else {
            return Box::pin(futures::stream::once(async {
                Err(DeltaTableError::NotInitialized)
            }));
        };

        if filters.is_empty() {
            return state.snapshot().file_views(&self.log_store, None);
        }

        let predicate = match crate::conjunction_to_kernel_predicate(
            filters,
            state.snapshot().schema().as_ref(),
        ) {
            Ok(predicate) => Arc::new(predicate),
            Err(err) => return Box::pin(once(ready(Err(err)))),
        };
        state
            .snapshot()
            .file_views(&self.log_store, Some(predicate))
    }

    /// Returns the file list tracked in current table state filtered by provided
    /// partition filter literals.
    pub async fn get_files_by_partitions(
        &self,
        filters: &[FilterLiteral<'_>],
    ) -> Result<Vec<Path>, DeltaTableError> {
        self.get_active_add_actions_by_partitions(filters)
            .map_ok(|add| add.object_store_path())
            .try_collect()
            .await
    }

    /// Return the file uris as strings for the partition(s)
    pub async fn get_file_uris_by_partitions(
        &self,
        filters: &[FilterLiteral<'_>],
    ) -> Result<Vec<String>, DeltaTableError> {
        self.get_active_add_actions_by_partitions(filters)
            .map_ok(|add| self.log_store.to_uri(&add.object_store_path()))
            .try_collect()
            .await
    }

    /// Returns the URIs for all active files present in the current table version.
    ///
    /// The files are read from the log on each call.
    pub async fn get_file_uris(&self) -> DeltaResult<impl Iterator<Item = String> + '_> {
        let state = self.state.as_ref().ok_or(DeltaTableError::NotInitialized)?;
        let paths: Vec<Path> = state
            .snapshot()
            .active_adds(
                self.log_store.as_ref(),
                ActiveAddOptions {
                    predicate: None,
                    stats: AddStatsPolicy::None,
                },
            )
            .map_ok(|add| add.object_store_path())
            .try_collect()
            .await?;
        Ok(paths.into_iter().map(|path| self.log_store.to_uri(&path)))
    }

    /// Read the active files of the currently loaded table version into memory.
    ///
    /// The returned [`EagerSnapshot`] gives synchronous access to the files, for example
    /// through [`EagerSnapshot::log_data`]. The table itself does not keep them.
    ///
    /// ## Errors
    ///
    /// Returns [`NotInitialized`](DeltaTableError::NotInitialized) if the table has not been initialized.
    pub async fn eager_snapshot(&self) -> DeltaResult<EagerSnapshot> {
        self.snapshot()?
            .eager_snapshot(self.log_store.as_ref())
            .await
    }

    /// Returns the currently loaded state snapshot.
    ///
    /// This method provides access to the currently loaded state of the Delta table.
    ///
    /// ## Returns
    ///
    /// A reference to the current state of the Delta table.
    ///
    /// ## Errors
    ///
    /// Returns [`NotInitialized`](DeltaTableError::NotInitialized) if the table has not been initialized.
    pub fn snapshot(&self) -> DeltaResult<&DeltaTableState> {
        self.state.as_ref().ok_or(DeltaTableError::NotInitialized)
    }

    /// Time travel Delta table to the latest version that's created at or before provided
    /// `datetime` argument.
    ///
    /// Commits made while in-commit timestamps are enabled are compared by their
    /// `inCommitTimestamp`, earlier commits by the modification time of their log file.
    pub async fn load_with_datetime(
        &mut self,
        datetime: DateTime<Utc>,
    ) -> Result<(), DeltaTableError> {
        let latest = Snapshot::try_new(self.log_store.as_ref(), None).await?;
        let version = latest
            .version_at_timestamp(self.log_store.as_ref(), datetime.timestamp_millis())
            .await?;
        self.load_version(version).await
    }
}

impl fmt::Display for DeltaTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        writeln!(f, "DeltaTable({})", self.table_url())?;
        writeln!(f, "\tversion: {:?}", self.version())
    }
}

impl std::fmt::Debug for DeltaTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(f, "DeltaTable <{}>", self.table_url())
    }
}

/// Normalize a given [Url] to **always** contain a trailing slash. This is critically important
/// for assumptions about [Url] equivalency and more importantly for **joining** on a Url`.
///
/// This function will also remove redundant slashes in the ]Url] path which can cause other
/// equivalency failures
///
/// ```ignore
///  left.join("_delta_log"); // produces `s3://bucket/prefix/_delta_log`
///  right.join("_delta_log"); // produces `s3://bucket/_delta_log`
/// ```
pub fn normalize_table_url(url: &Url) -> Url {
    let mut new_segments = vec![];
    for segment in url.path().split('/') {
        if !segment.is_empty() {
            new_segments.push(segment);
        }
    }
    // Add a trailing slash segment
    new_segments.push("");

    let mut url = url.clone();
    url.set_path(&new_segments.join("/"));
    url
}

#[cfg(test)]
mod tests {
    use arrow_ipc::writer::FileWriter;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::kernel::{DataType, PrimitiveType, StructField};
    use crate::operations::create::CreateBuilder;

    fn legacy_eager_snapshot_payload(snapshot: &crate::kernel::EagerSnapshot) -> serde_json::Value {
        let mut snapshot_value = serde_json::to_value(snapshot.snapshot()).unwrap();
        let snapshot_fields = snapshot_value
            .as_array_mut()
            .expect("snapshot serde should use a sequence");
        snapshot_fields.pop();

        let materialized_files = snapshot
            .snapshot()
            .materialized_files()
            .expect("expected materialized files for legacy eager snapshot payload");
        let bytes = if materialized_files.batches.is_empty() {
            Vec::new()
        } else {
            let mut buffer = vec![];
            let mut writer =
                FileWriter::try_new(&mut buffer, materialized_files.batches[0].schema().as_ref())
                    .unwrap();
            for batch in materialized_files.batches.iter() {
                writer.write(batch).unwrap();
            }
            writer.finish().unwrap();
            drop(writer);
            buffer
        };

        json!([snapshot_value, bytes])
    }

    #[test]
    fn test_normalize_table_url() {
        for (u, path) in [
            (Url::parse("s3://bucket/prefix/").unwrap(), "/prefix/"),
            (Url::parse("s3://bucket/prefix").unwrap(), "/prefix/"),
            (
                Url::parse("s3://bucket/prefix with space/").unwrap(),
                "/prefix%20with%20space/",
            ),
            (
                Url::parse("s3://bucket/special&chars/你好/😊").unwrap(),
                "/special&chars/%E4%BD%A0%E5%A5%BD/%F0%9F%98%8A/",
            ),
            (
                Url::parse("s3://bucket/prefix/with/redundant/slashes//").unwrap(),
                "/prefix/with/redundant/slashes/",
            ),
        ] {
            assert_eq!(
                normalize_table_url(&u).path(),
                path,
                "Failed to normalize: {}",
                u.as_str()
            );
        }
    }

    #[tokio::test]
    async fn table_round_trip() {
        let (dt, tmp_dir) = create_test_table().await;
        let bytes = serde_json::to_vec(&dt).unwrap();
        let actual: DeltaTable = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(actual.version(), dt.version());
        drop(tmp_dir);
    }

    #[tokio::test]
    async fn table_round_trip_preserves_legacy_eager_snapshot_payload() {
        let (dt, tmp_dir) = create_test_table().await;
        let mut value = serde_json::to_value(&dt).unwrap();
        let table_fields = value.as_array_mut().unwrap();
        let state = table_fields[0].as_object_mut().unwrap();
        state.insert(
            "snapshot".to_string(),
            legacy_eager_snapshot_payload(&dt.eager_snapshot().await.unwrap()),
        );

        let actual: DeltaTable = serde_json::from_value(value).unwrap();
        assert_eq!(
            actual
                .eager_snapshot()
                .await
                .unwrap()
                .log_data()
                .num_files(),
            dt.eager_snapshot().await.unwrap().log_data().num_files()
        );
        drop(tmp_dir);
    }

    #[test]
    fn table_deserializes_legacy_config_slot() {
        let snapshot: crate::kernel::EagerSnapshot = serde_json::from_str(include_str!(
            "../../tests/serde/eager_snapshot_pre_identity.json"
        ))
        .unwrap();
        let mut table = DeltaTable::new_in_memory();
        table.state = Some(DeltaTableState::new(snapshot));
        let mut value = serde_json::to_value(&table).unwrap();
        let config = json!({
            "requireFiles": true,
            "logBufferSize": 4,
            "logBatchSize": 1024,
            "skipStats": false,
        });
        value[0]["snapshot"][0]
            .as_array_mut()
            .unwrap()
            .insert(9, config.clone());
        value.as_array_mut().unwrap().insert(1, config);
        let actual: DeltaTable = serde_json::from_value(value).unwrap();
        assert_eq!(actual.version(), Some(1));
        assert_eq!(
            actual
                .snapshot()
                .unwrap()
                .snapshot()
                .try_materialized_log_data()
                .unwrap()
                .num_files(),
            1
        );
        assert_eq!(actual.table_url(), table.table_url());
    }

    /// Loading a table, adding a column, and appending data must not read the active files
    /// into the table state. `eager_snapshot` reads them and leaves the table state as it is.
    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn load_schema_change_and_append_do_not_hold_active_files() {
        use arrow_array::{Int32Array, RecordBatch, StringArray};

        fn holds_active_files(table: &DeltaTable) -> bool {
            let state = table.snapshot().unwrap();
            state.snapshot().has_materialized_files_for_test()
        }
        fn batch(table: &DeltaTable) -> RecordBatch {
            let schema = table.snapshot().unwrap().snapshot().arrow_schema();
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(StringArray::from(vec!["a"])),
                    Arc::new(StringArray::from(vec![None::<&str>])),
                ],
            )
            .unwrap()
        }

        let (dt, _tmp_dir) = create_test_table().await;
        let table = DeltaTableBuilder::from_url(dt.table_url().clone())
            .unwrap()
            .load()
            .await
            .unwrap();
        assert!(!holds_active_files(&table));

        let table = table
            .add_columns()
            .with_fields([StructField::new(
                "Extra".to_string(),
                DataType::Primitive(PrimitiveType::String),
                true,
            )])
            .await
            .unwrap();
        assert!(!holds_active_files(&table));

        let table = table.clone().write(vec![batch(&table)]).await.unwrap();
        let table = table.clone().write(vec![batch(&table)]).await.unwrap();
        assert_eq!(table.version(), Some(3));
        assert!(!holds_active_files(&table));

        let eager = table.eager_snapshot().await.unwrap();
        assert_eq!(eager.log_data().num_files(), 2);
        assert_eq!(table.get_file_uris().await.unwrap().count(), 2);
        assert!(!holds_active_files(&table));
    }

    /// Copying a table resets the modification times of its log files, so time travel by
    /// timestamp has to use the in-commit timestamps when the table has them enabled.
    #[tokio::test]
    async fn load_with_datetime_uses_in_commit_timestamps() -> DeltaResult<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        fs_extra::dir::copy(
            "../test/tests/data/table_with_ict",
            temp_dir.path(),
            &Default::default(),
        )
        .unwrap();
        let table_dir = temp_dir.path().join("table_with_ict");
        let copied_at = std::time::SystemTime::now();
        let in_commit_timestamps: Vec<i64> = (0..4)
            .map(|version| {
                let commit_path = table_dir.join(format!("_delta_log/{version:020}.json"));
                std::fs::File::options()
                    .write(true)
                    .open(&commit_path)
                    .unwrap()
                    .set_modified(copied_at)
                    .unwrap();
                let commit = std::fs::read_to_string(&commit_path).unwrap();
                let commit_info: serde_json::Value =
                    serde_json::from_str(commit.lines().next().unwrap()).unwrap();
                commit_info["commitInfo"]["inCommitTimestamp"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        let table_url = Url::from_directory_path(table_dir.canonicalize().unwrap()).unwrap();

        for (version, in_commit_timestamp) in in_commit_timestamps.into_iter().enumerate() {
            let mut table = DeltaTable::try_from_url(table_url.clone()).await?;
            table
                .load_with_datetime(DateTime::from_timestamp_millis(in_commit_timestamp).unwrap())
                .await?;
            assert_eq!(table.version(), Some(version as Version));
            table
                .load_with_datetime(
                    DateTime::from_timestamp_millis(in_commit_timestamp - 1).unwrap(),
                )
                .await?;
            assert_eq!(table.version(), Some(version.saturating_sub(1) as Version));
        }
        Ok(())
    }

    #[tokio::test]
    async fn history_with_max_limit_returns_all_commits() -> DeltaResult<()> {
        let table_dir = std::path::Path::new("../test/tests/data/simple_table_with_cdc");
        let table_url = Url::from_directory_path(table_dir.canonicalize().unwrap()).unwrap();
        let table = crate::open_table(table_url).await?;

        let history: Vec<_> = table.history(Some(usize::MAX)).try_collect().await?;
        assert_eq!(history.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn history_with_versions_uses_commit_file_versions() -> DeltaResult<()> {
        let temp_dir = tempfile::tempdir().unwrap();
        fs_extra::dir::copy(
            "../test/tests/data/simple_table_with_cdc",
            temp_dir.path(),
            &Default::default(),
        )
        .unwrap();
        let table_dir = temp_dir.path().join("simple_table_with_cdc");
        let table_url = Url::from_directory_path(table_dir.canonicalize().unwrap()).unwrap();
        let versions = |history: Vec<(Version, Option<CommitInfo>)>| -> Vec<Version> {
            history.into_iter().map(|(version, _)| version).collect()
        };

        let table = crate::open_table_with_version(table_url.clone(), 1).await?;
        let history = table.history_with_versions(None).try_collect().await?;
        assert_eq!(versions(history), vec![1, 0]);
        let history = table.history_with_versions(Some(1)).try_collect().await?;
        assert_eq!(versions(history), vec![1]);
        let history = table
            .history_with_versions(Some(usize::MAX))
            .try_collect()
            .await?;
        assert_eq!(versions(history), vec![1, 0]);

        let commit_path = table_dir.join(format!("_delta_log/{:020}.json", 1));
        let commit = std::fs::read_to_string(&commit_path).unwrap();
        let without_commit_info: String = commit
            .lines()
            .filter(|line| !line.contains("\"commitInfo\""))
            .map(|line| format!("{line}\n"))
            .collect();
        std::fs::write(&commit_path, without_commit_info).unwrap();

        let table = crate::open_table(table_url).await?;
        let history = table.history_with_versions(None).try_collect().await?;
        assert_eq!(versions(history), vec![2, 1, 0]);
        let history: Vec<(Version, Option<CommitInfo>)> =
            table.history_with_versions(Some(2)).try_collect().await?;
        assert!(history[1].1.is_none());
        assert_eq!(versions(history), vec![2, 1]);
        Ok(())
    }

    async fn create_test_table() -> (DeltaTable, TempDir) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let table_dir = tmp_dir.path().join("test_create");
        std::fs::create_dir(&table_dir).unwrap();

        let dt = CreateBuilder::new()
            .with_location(table_dir.to_str().unwrap())
            .with_table_name("Test Table Create")
            .with_comment("This table is made to test the create function for a DeltaTable")
            .with_columns(vec![
                StructField::new(
                    "Id".to_string(),
                    DataType::Primitive(PrimitiveType::Integer),
                    true,
                ),
                StructField::new(
                    "Name".to_string(),
                    DataType::Primitive(PrimitiveType::String),
                    true,
                ),
            ])
            .await
            .unwrap();
        (dt, tmp_dir)
    }
}
