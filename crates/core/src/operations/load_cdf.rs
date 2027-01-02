//! Module for reading the change datafeed of delta tables
//!
//! # Example
//! ```rust ignore
//! let table = open_table(Url::from_directory_path("/abs/path/to/table").unwrap())?;
//! let builder = CdfLoadBuilder::new(table.log_store(), table.state())
//!     .with_starting_version(3);
//!
//! let ctx = SessionContext::new();
//! let provider = DeltaCdfTableProvider::try_new(builder)?;
//! let df = ctx.read_table(provider).await?;

use crate::DeltaTableError;
use crate::datafile::ReaderProperties;
use crate::delta_datafusion::{
    DataFusionMixins, DeltaSessionExt, extract_partition_only_predicate,
};
use crate::errors::{ColumnMappingOperation, DeltaResult};
use crate::kernel::Snapshot;
use crate::kernel::transaction::PROTOCOL;
use crate::kernel::{Action, Add, AddCDCFile, CommitInfo, Version, resolve_snapshot};
use crate::logstore::{LogStore, LogStoreExt, LogStoreRef, get_actions};
use crate::{delta_datafusion::cdf::*, kernel::Remove};
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use chrono::{DateTime, Utc};
use datafusion::catalog::Session;
use datafusion::common::DFSchema;
use datafusion::common::ScalarValue;
use datafusion::datasource::memory::DataSourceExec;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::cache::default_cache::DefaultCache;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{PhysicalExpr, expressions};
use datafusion::physical_expr_common::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion_datasource::PartitionedFile;
use delta_kernel::table_features::ColumnMappingMode;
use object_store::path::Path;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;
use tracing::log;

type ScalarPartitionMap = HashMap<Vec<ScalarValue>, Vec<PartitionedFile>>;
const METADATA_CACHE_SIZE: usize = 1024 * 1024;

/// Builder for create a read of change data feeds for delta tables
#[derive(Clone)]
pub struct CdfLoadBuilder {
    /// A snapshot of the to-be-loaded table's state
    pub(crate) snapshot: Option<Arc<Snapshot>>,
    /// Delta object store for handling data files
    log_store: LogStoreRef,
    /// Version to read from
    starting_version: Option<Version>,
    /// Version to stop reading at
    ending_version: Option<Version>,
    /// Starting timestamp of commits to accept
    starting_timestamp: Option<DateTime<Utc>>,
    /// Ending timestamp of commits to accept
    ending_timestamp: Option<DateTime<Utc>>,
    /// Enable ending version or timestamp exceeding the last commit
    allow_out_of_range: bool,
    /// Optional logical predicate used ONLY to prune files by their partition
    /// values. This is never applied as a row-level filter, so any non-partition
    /// conjuncts are ignored here and row-level correctness must be enforced by a
    /// separate `FilterExec` wrapped around the resulting plan.
    filter: Option<Expr>,
    parquet_metadata_cache: Arc<CachedParquetFileReaderFactory>,
}

impl std::fmt::Debug for CdfLoadBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CdfLoadBuilder")
            .field("snapshot", &self.snapshot)
            .field("log_store", &self.log_store)
            .field("starting_version", &self.starting_version)
            .field("ending_version", &self.ending_version)
            .field("starting_timestamp", &self.starting_timestamp)
            .field("ending_timestamp", &self.ending_timestamp)
            .field("allow_out_of_range", &self.allow_out_of_range)
            .finish()
    }
}

impl CdfLoadBuilder {
    /// Create a new [`CdfLoadBuilder`]
    pub(crate) fn new(log_store: LogStoreRef, snapshot: Option<Arc<Snapshot>>) -> Self {
        let parquet_metadata_cache = Arc::new(CachedParquetFileReaderFactory::new(
            log_store.object_store(),
            Arc::new(DefaultCache::new(METADATA_CACHE_SIZE)),
        ));
        Self {
            snapshot,
            log_store,
            starting_version: None,
            ending_version: None,
            starting_timestamp: None,
            ending_timestamp: None,
            allow_out_of_range: false,
            filter: None,
            parquet_metadata_cache,
        }
    }

    /// Version to start at (version 0 if not provided)
    pub fn with_starting_version(mut self, starting_version: Version) -> Self {
        self.starting_version = Some(starting_version);
        self
    }

    /// Version (inclusive) to end at
    pub fn with_ending_version(mut self, ending_version: Version) -> Self {
        self.ending_version = Some(ending_version);
        self
    }

    /// Timestamp (inclusive) to end at
    pub fn with_ending_timestamp(mut self, timestamp: DateTime<Utc>) -> Self {
        self.ending_timestamp = Some(timestamp);
        self
    }

    /// Timestamp to start from
    pub fn with_starting_timestamp(mut self, timestamp: DateTime<Utc>) -> Self {
        self.starting_timestamp = Some(timestamp);
        self
    }

    /// Enable ending version or timestamp exceeding the last commit
    pub fn with_allow_out_of_range(mut self) -> Self {
        self.allow_out_of_range = true;
        self
    }

    /// A logical predicate used ONLY to prune files by their partition values.
    ///
    /// This does NOT apply a row-level filter: only the conjuncts that reference
    /// partition columns exclusively are used, and they merely decide which files
    /// to scan. Any data-column predicate is ignored for correctness purposes, so
    /// callers that need the rows actually filtered must wrap the resulting plan in
    /// a `FilterExec` (as `DeltaCdfTableProvider::scan` does). It is `pub(crate)`
    /// to prevent external callers from mistaking it for a row-level filter.
    pub(crate) fn with_partition_pruning_filter(mut self, filter: Expr) -> Self {
        self.filter = Some(filter);
        self
    }

    #[inline]
    fn timestamp_in_range(action: &Action, ts: DateTime<Utc>) -> bool {
        matches!(action, Action::CommitInfo(CommitInfo { in_commit_timestamp: Some(t), .. }) if ts.timestamp_millis() <= *t)
            || matches!(action, Action::CommitInfo(CommitInfo { timestamp: Some(t), .. }) if ts.timestamp_millis() <= *t)
    }

    async fn calculate_earliest_version(&self, snapshot: &Snapshot) -> DeltaResult<Version> {
        let ts = self.starting_timestamp.unwrap_or(DateTime::UNIX_EPOCH);
        for v in 0..snapshot.version() {
            if let Ok(actions) = self.read_commit_actions(v).await
                && actions
                    .iter()
                    .any(|action| Self::timestamp_in_range(action, ts))
            {
                return Ok(v);
            }
        }
        Ok(0)
    }

    async fn read_commit_actions(&self, version: Version) -> DeltaResult<Vec<Action>> {
        let bytes = self
            .log_store
            .read_commit_entry(version)
            .await?
            .ok_or(DeltaTableError::InvalidVersion(version))?;
        get_actions(version, &bytes)
    }

    /// Validate that change data feed was enabled at `version`.
    ///
    /// Reads the effective `delta.enableChangeDataFeed` table property as of
    /// `version` — i.e. from the last metaData action at or before it — rather
    /// than relying on a metaData action being present in the commit at
    /// `version` itself. Without this, a starting version whose commit carries
    /// no metaData action would silently surface rewritten files' remove/add
    /// pairs as delete/insert change rows even on tables that never had CDF
    /// enabled.
    async fn check_cdf_enabled_at_version(
        &self,
        snapshot: &crate::kernel::Snapshot,
        version: Version,
        end: Version,
    ) -> DeltaResult<()> {
        let start_snapshot = if version == snapshot.version() {
            snapshot
        } else {
            &crate::kernel::Snapshot::try_new(self.log_store.as_ref(), Some(version))
                .await
                .map_err(|e| {
                    DeltaTableError::generic(format!(
                        "Failed to resolve snapshot at version {version}: {e}"
                    ))
                })?
        };
        match start_snapshot.table_properties().enable_change_data_feed {
            Some(true) => Ok(()),
            Some(false) => Err(DeltaTableError::ChangeDataNotRecorded {
                version,
                start: version,
                end,
            }),
            None => Err(DeltaTableError::ChangeDataNotEnabled { version }),
        }
    }

    /// This is a rust version of https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/commands/cdc/CDCReader.scala#L418
    /// Which iterates through versions of the delta table collects the relevant actions / commit info and returns those
    /// groupings for later use. The scala implementation has a lot more edge case handling and read schema checking (and just error checking in general)
    /// than I have right now. I plan to extend the checks once we have a stable state of the initial implementation.
    async fn determine_files_to_read(
        &self,
        snapshot: &Snapshot,
        partition_pruning: Option<&PartitionPruningPredicate>,
    ) -> DeltaResult<(
        Vec<CdcDataSpec<AddCDCFile>>,
        Vec<CdcDataSpec<Add>>,
        Vec<CdcDataSpec<Remove>>,
        Vec<ResolvedPair>,
        HashMap<String, Version>,
    )> {
        if self.starting_version.is_none() && self.starting_timestamp.is_none() {
            return Err(DeltaTableError::NoStartingVersionOrTimestamp);
        }
        let start = if let Some(s) = self.starting_version {
            s
        } else {
            self.calculate_earliest_version(snapshot).await?
        };

        let mut change_files: Vec<CdcDataSpec<AddCDCFile>> = Vec::new();
        let mut add_files: Vec<CdcDataSpec<Add>> = Vec::new();
        let mut remove_files: Vec<CdcDataSpec<Remove>> = Vec::new();
        let mut resolved_pairs: Vec<ResolvedPair> = Vec::new();
        // path -> first version that referenced it, used by CdfErrorMappingExec
        // to attribute object-store NotFound errors to the originating commit
        // when VACUUM deleted the file past deletedFileRetentionDuration.
        let mut path_to_version: HashMap<String, Version> = HashMap::new();

        // Start from 0 since if start > latest commit, the returned commit is not a valid commit
        let latest_version = match self.log_store.get_latest_version(start).await {
            Ok(latest_version) => latest_version,
            Err(DeltaTableError::InvalidVersion(_)) if self.allow_out_of_range => {
                return Ok((
                    change_files,
                    add_files,
                    remove_files,
                    resolved_pairs,
                    path_to_version,
                ));
            }
            Err(e) => return Err(e),
        };

        let mut end = self.ending_version.unwrap_or(latest_version);

        if end > latest_version {
            end = latest_version;
        }

        if end < start {
            return if self.allow_out_of_range {
                Ok((
                    change_files,
                    add_files,
                    remove_files,
                    resolved_pairs,
                    path_to_version,
                ))
            } else {
                Err(DeltaTableError::ChangeDataInvalidVersionRange { start, end })
            };
        }
        if start > latest_version {
            return if self.allow_out_of_range {
                Ok((
                    change_files,
                    add_files,
                    remove_files,
                    resolved_pairs,
                    path_to_version,
                ))
            } else {
                Err(DeltaTableError::InvalidVersion(start))
            };
        }

        let starting_timestamp = self.starting_timestamp.unwrap_or(DateTime::UNIX_EPOCH);
        let ending_timestamp = self
            .ending_timestamp
            .unwrap_or(DateTime::from(SystemTime::now()));

        // Check that starting_timestamp is within boundaries of the latest version
        let mut latest_version_actions = self.read_commit_actions(latest_version).await?;
        let latest_version_commit = latest_version_actions
            .iter()
            .find(|a| matches!(a, Action::CommitInfo(_)));

        if let Some(Action::CommitInfo(commit_info)) = latest_version_commit
            && let Some(latest_timestamp) =
                commit_info.in_commit_timestamp.or(commit_info.timestamp)
            && starting_timestamp.timestamp_millis() > latest_timestamp
        {
            return if self.allow_out_of_range {
                Ok((
                    change_files,
                    add_files,
                    remove_files,
                    resolved_pairs,
                    path_to_version,
                ))
            } else {
                Err(DeltaTableError::ChangeDataTimestampGreaterThanCommit {
                    ending_timestamp: starting_timestamp,
                })
            };
        }

        log::debug!(
            "starting timestamp = {starting_timestamp:?}, ending timestamp = {ending_timestamp:?}"
        );
        log::debug!("starting version = {start}, ending version = {end:?}");

        let mut cdf_checked = false;
        for version in start..=end {
            let version_actions = if version == latest_version {
                std::mem::take(&mut latest_version_actions)
            } else {
                self.read_commit_actions(version).await?
            };

            let mut ts = 0;
            let mut cdc_actions = Vec::new();
            let mut add_actions = Vec::new();
            let mut remove_actions = Vec::new();
            if self.starting_timestamp.is_some() || self.ending_timestamp.is_some() {
                // TODO: fallback on other actions for timestamps because CommitInfo action is optional
                // theoretically.
                let version_commit = version_actions
                    .iter()
                    .find(|a| matches!(a, Action::CommitInfo(_)));

                // `inCommitTimestamp` replaces `commitInfo.timestamp` rather than
                // supplementing it, so only fall back when it is absent. Testing both in
                // turn lets a stale `timestamp` skip a commit whose in-commit timestamp
                // sits inside the requested window.
                if let Some(Action::CommitInfo(commit_info)) = version_commit
                    && let Some(t) = commit_info.in_commit_timestamp.or(commit_info.timestamp)
                    && (starting_timestamp.timestamp_millis() > t
                        || t > ending_timestamp.timestamp_millis())
                {
                    log::debug!(
                        "Version: {version} skipped, outside the requested timestamp range"
                    );
                    continue;
                }
            }

            // Validate the effective `delta.enableChangeDataFeed` property as of the
            // first version in the timestamp range. The per-commit metaData check
            // below only fires when that commit itself carries a metaData action,
            // which is not guaranteed (e.g. plain writes after the table was created).
            if !cdf_checked {
                self.check_cdf_enabled_at_version(snapshot, version, end)
                    .await?;
                cdf_checked = true;
            }

            for action in version_actions {
                match action {
                    Action::CommitInfo(ci) => {
                        ts = ci.in_commit_timestamp.or(ci.timestamp).unwrap_or(0)
                    }
                    Action::Cdc(f) => cdc_actions.push(f),
                    Action::Metadata(md) => {
                        log::info!("Metadata: {md:?}");
                        if let Some(key) = &md.configuration().get("delta.enableChangeDataFeed") {
                            let key = key.to_lowercase();
                            // Check here to ensure the CDC function is enabled for the first version of the read
                            // and check in subsequent versions only that it was not disabled.
                            if (version == start && key != "true") || key == "false" {
                                return Err(DeltaTableError::ChangeDataNotRecorded {
                                    version,
                                    start,
                                    end,
                                });
                            }
                        } else if version == start {
                            return Err(DeltaTableError::ChangeDataNotEnabled { version });
                        };
                    }
                    Action::Add(a) if a.data_change => add_actions.push(a),
                    Action::Remove(r) if r.data_change => remove_actions.push(r),
                    _ => {}
                }
            }

            if !cdc_actions.is_empty() {
                log::debug!(
                    "Located {} cdf actions for version: {version}",
                    cdc_actions.len(),
                );
                for a in &cdc_actions {
                    path_to_version.entry(a.path.clone()).or_insert(version);
                }
                change_files.push(CdcDataSpec::new(version, ts, cdc_actions))
            } else {
                let mut removes_by_path: HashMap<String, Remove> = remove_actions
                    .into_iter()
                    .map(|r| (r.path.clone(), r))
                    .collect();
                let mut unpaired_adds: Vec<Add> = Vec::with_capacity(add_actions.len());
                for add in add_actions {
                    if let Some(remove) = removes_by_path.remove(&add.path) {
                        path_to_version.entry(add.path.clone()).or_insert(version);
                        resolved_pairs.push(ResolvedPair {
                            version,
                            timestamp: ts,
                            rm_dv: remove.deletion_vector.clone(),
                            add,
                        });
                    } else {
                        unpaired_adds.push(add);
                    }
                }
                let remove_actions: Vec<Remove> = removes_by_path.into_values().collect();

                if !unpaired_adds.is_empty() {
                    log::debug!(
                        "Located {} add cdf actions for version: {version}",
                        unpaired_adds.len()
                    );
                    for a in &unpaired_adds {
                        path_to_version.entry(a.path.clone()).or_insert(version);
                    }
                    add_files.push(CdcDataSpec::new(version, ts, unpaired_adds));
                }

                if !remove_actions.is_empty() {
                    log::debug!(
                        "Located {} remove cdf actions for version: {version}",
                        remove_actions.len()
                    );
                    for r in &remove_actions {
                        path_to_version.entry(r.path.clone()).or_insert(version);
                    }
                    remove_files.push(CdcDataSpec::new(version, ts, remove_actions));
                }
            }
        }

        if let Some(partition_pruning) = partition_pruning {
            change_files = prune_specs_by_partition(change_files, partition_pruning)?;
            add_files = prune_specs_by_partition(add_files, partition_pruning)?;
            remove_files = prune_specs_by_partition(remove_files, partition_pruning)?;
        }

        Ok((
            change_files,
            add_files,
            remove_files,
            resolved_pairs,
            path_to_version,
        ))
    }

    #[inline]
    fn get_add_action_type() -> Option<ScalarValue> {
        Some(ScalarValue::Utf8(Some(String::from("insert"))))
    }

    #[inline]
    fn get_remove_action_type() -> Option<ScalarValue> {
        Some(ScalarValue::Utf8(Some(String::from("delete"))))
    }

    /// Extract the partition-only conjuncts of [`Self::filter`] and compile them
    /// into a physical predicate that can be evaluated against a file's
    /// `partitionValues`. Returns `None` when there is no filter, no partition
    /// columns, or no conjunct restricted to partition columns -- in which case
    /// the file set is left untouched and correctness still relies on the
    /// row-level `FilterExec`.
    ///
    /// Pruning is purely an optimization, so it **fails open**: if simplifying
    /// the predicate, building the partition schema, or compiling the physical
    /// expression fails for any reason, this logs at debug and returns `Ok(None)`
    /// rather than propagating the error. A pruning failure must never change the
    /// query result or error a read that would otherwise succeed.
    fn partition_pruning_predicate(
        &self,
        session: &dyn Session,
        schema: &arrow_schema::SchemaRef,
        partition_columns: &[String],
    ) -> DeltaResult<Option<PartitionPruningPredicate>> {
        let Some(filter) = self.filter.clone() else {
            return Ok(None);
        };
        if partition_columns.is_empty() {
            return Ok(None);
        }

        match self.try_build_partition_pruning_predicate(session, schema, partition_columns, filter)
        {
            Ok(predicate) => Ok(predicate),
            Err(e) => {
                // Fail open: pruning is an optimization. Keep every file and let
                // the row-level FilterExec enforce correctness.
                log::debug!(
                    "load_cdf: skipping partition pruning, failed to build pruning predicate: {e}"
                );
                Ok(None)
            }
        }
    }

    /// Fallible inner builder for [`Self::partition_pruning_predicate`]. Any error
    /// returned here is swallowed by the caller (pruning falls open), so it is
    /// safe for the steps below to propagate errors with `?`.
    fn try_build_partition_pruning_predicate(
        &self,
        session: &dyn Session,
        schema: &SchemaRef,
        partition_columns: &[String],
        filter: Expr,
    ) -> DeltaResult<Option<PartitionPruningPredicate>> {
        let Some((partition_predicate, referenced_columns)) =
            extract_partition_only_predicate(filter, partition_columns)?
        else {
            return Ok(None);
        };

        // Materialize only the partition columns the predicate actually references.
        // Coercing every partition column would waste work on columns the predicate
        // never reads, and a malformed/missing value in an unreferenced column would
        // make the file fail open and silently weaken pruning.
        let partition_fields = referenced_columns
            .iter()
            .map(|name| schema.field_with_name(name).cloned())
            .collect::<Result<Vec<_>, ArrowError>>()?;
        let partition_schema: SchemaRef = Arc::new(Schema::new(partition_fields));
        let df_schema: DFSchema = partition_schema.as_ref().clone().try_into()?;
        let predicate = session.create_physical_expr(partition_predicate, &df_schema)?;

        Ok(Some(PartitionPruningPredicate {
            predicate,
            partition_schema,
            table_schema: schema.clone(),
        }))
    }

    #[inline]
    fn create_data_source(
        &self,
        source: ParquetSource,
        groups: ScalarPartitionMap,
    ) -> Arc<DataSourceExec> {
        DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(self.log_store.object_store_url(), Arc::new(source))
                .with_file_groups(groups.into_values().map(FileGroup::from).collect())
                .build(),
        )
    }

    async fn create_file_groups<F: FileAction>(
        &self,
        schema: SchemaRef,
        specs: Vec<CdcDataSpec<F>>,
        table_partition_cols: &[String],
        action_type: Option<ScalarValue>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DeltaResult<ScalarPartitionMap> {
        let mut file_groups: ScalarPartitionMap = HashMap::new();

        for spec in specs {
            let spec_partition_values = create_spec_partition_values(&spec, action_type.as_ref())?;

            for action in spec.actions {
                let partition_values = table_partition_cols
                    .iter()
                    .map(|part| map_action_to_scalar(&action, part, schema.clone()))
                    .collect::<DeltaResult<Vec<ScalarValue>>>()?;

                let mut new_part_values = spec_partition_values.clone();
                new_part_values.extend(partition_values);
                let mut part_file =
                    partitioned_file(Path::parse(action.path())?, action.size()? as u64)
                        .with_partition_values(new_part_values.clone());

                if let Some(access_plan) = create_file_scan_plan(
                    Arc::clone(&self.log_store.engine()),
                    action,
                    self.log_store.table_root_url(),
                    Arc::clone(&self.parquet_metadata_cache),
                    metrics,
                )
                .await?
                {
                    part_file = part_file.with_extension(access_plan);
                }
                file_groups
                    .entry(new_part_values)
                    .or_default()
                    .push(part_file);
            }
        }
        Ok(file_groups)
    }

    /// Executes the scan with no metric set
    pub async fn build(
        &self,
        session: &dyn Session,
        filters: Option<&Arc<dyn PhysicalExpr>>,
    ) -> DeltaResult<Arc<dyn ExecutionPlan>> {
        self.build_with_metrics(session, filters, None).await
    }

    /// Executes the scan with a metric set to report
    pub async fn build_with_metrics(
        &self,
        session: &dyn Session,
        filters: Option<&Arc<dyn PhysicalExpr>>,
        metrics: Option<ExecutionPlanMetricsSet>,
    ) -> DeltaResult<Arc<dyn ExecutionPlan>> {
        let snapshot = resolve_snapshot(&self.log_store, self.snapshot.clone(), None).await?;
        PROTOCOL.can_read_from(&snapshot)?;
        if snapshot.table_configuration().column_mapping_mode() != ColumnMappingMode::None {
            return Err(DeltaTableError::unsupported_column_mapping(
                ColumnMappingOperation::Read,
                "CHANGE DATA FEED scans",
            ));
        }

        let partition_values = snapshot.metadata().partition_columns();
        let schema = snapshot.input_schema();

        let partition_pruning =
            self.partition_pruning_predicate(session, &schema, partition_values)?;
        let (cdc, add, remove, pairs, path_to_version) = self
            .determine_files_to_read(&snapshot, partition_pruning.as_ref())
            .await?;
        session.ensure_log_store_registered(self.log_store.as_ref())?;

        let schema_fields: Vec<Arc<Field>> = schema
            .fields()
            .into_iter()
            .filter(|f| !partition_values.contains(f.name()))
            .cloned()
            .collect();

        let this_partition_values = partition_values
            .iter()
            .map(|name| schema.field_with_name(name).map(|f| f.to_owned()))
            .collect::<Result<Vec<_>, ArrowError>>()?;

        // Setup for the Read Schemas of each kind of file, CDC files include commit action type so they need a slightly
        // different schema than standard add file reads
        let cdc_file_schema = create_cdc_schema(schema_fields.clone(), true);
        let add_remove_file_schema = create_cdc_schema(schema_fields, false);

        // Set up the mapping of partition columns to be projected into the final output batch
        // cdc for example has timestamp, version, and any table partitions mapped here.
        // add on the other hand has action type, timestamp, version and any additional table partitions because adds do
        // not include their actions
        let mut cdc_partition_cols = CDC_PARTITION_SCHEMA.clone();
        let mut add_remove_partition_cols = ADD_PARTITION_SCHEMA.clone();
        cdc_partition_cols.extend_from_slice(&this_partition_values);
        add_remove_partition_cols.extend_from_slice(&this_partition_values);

        let cdc_partition_fields: Vec<Arc<Field>> =
            cdc_partition_cols.into_iter().map(Arc::new).collect();
        let add_remove_partition_fields: Vec<Arc<Field>> = add_remove_partition_cols
            .into_iter()
            .map(Arc::new)
            .collect();

        let cdc_table_schema = TableSchema::builder(Arc::clone(&cdc_file_schema))
            .with_table_partition_cols(cdc_partition_fields)
            .build();
        let add_table_schema = TableSchema::builder(Arc::clone(&add_remove_file_schema))
            .with_table_partition_cols(add_remove_partition_fields.clone())
            .build();
        let remove_table_schema = TableSchema::builder(Arc::clone(&add_remove_file_schema))
            .with_table_partition_cols(add_remove_partition_fields)
            .build();
        let parquet_options = ReaderProperties::default().to_table_parquet_options(session);
        let metadata_size_hint = parquet_options.global.metadata_size_hint;

        let mut cdc_source = ParquetSource::new(cdc_table_schema)
            .with_table_parquet_options(parquet_options.clone())
            .with_parquet_file_reader_factory(self.parquet_metadata_cache.clone());
        let mut add_source = ParquetSource::new(add_table_schema)
            .with_table_parquet_options(parquet_options.clone())
            .with_parquet_file_reader_factory(self.parquet_metadata_cache.clone());
        let mut remove_source = ParquetSource::new(remove_table_schema)
            .with_table_parquet_options(parquet_options)
            .with_parquet_file_reader_factory(self.parquet_metadata_cache.clone());
        if let Some(hint) = metadata_size_hint {
            cdc_source = cdc_source.with_metadata_size_hint(hint);
            add_source = add_source.with_metadata_size_hint(hint);
            remove_source = remove_source.with_metadata_size_hint(hint);
        }

        // Set up the partition to physical file mapping, this is a mostly unmodified version of what is done in load
        let engine = self.log_store.engine();
        let metrics = metrics.unwrap_or_default();

        let cdc_file_groups = self
            .create_file_groups(schema.clone(), cdc, partition_values, None, &metrics)
            .await?;

        let mut add_file_groups = self
            .create_file_groups(
                schema.clone(),
                add,
                partition_values,
                Self::get_add_action_type(),
                &metrics,
            )
            .await?;

        let mut remove_file_groups = self
            .create_file_groups(
                schema.clone(),
                remove,
                partition_values,
                Self::get_remove_action_type(),
                &metrics,
            )
            .await?;

        extend_groups_with_pairs(
            schema.clone(),
            pairs,
            partition_values,
            &mut add_file_groups,
            &mut remove_file_groups,
            Arc::clone(&engine),
            self.log_store.table_root_url(),
            Arc::clone(&self.parquet_metadata_cache),
            &metrics,
        )
        .await?;

        if let Some(filters) = filters {
            cdc_source = cdc_source.with_predicate(Arc::clone(filters));
            add_source = add_source.with_predicate(Arc::clone(filters));
            remove_source = remove_source.with_predicate(Arc::clone(filters));
        }

        let cdc_scan = self.create_data_source(cdc_source, cdc_file_groups);
        let add_scan = self.create_data_source(add_source, add_file_groups);
        let remove_scan = self.create_data_source(remove_source, remove_file_groups);
        let union_scan = UnionExec::try_new(vec![cdc_scan, add_scan, remove_scan])?;

        // We project the union in the order of the input_schema + cdc cols at the end
        // This is to ensure the DeltaCdfTableProvider uses the correct schema construction.
        let mut fields = schema.fields().to_vec();
        for f in ADD_PARTITION_SCHEMA.clone() {
            fields.push(f.into());
        }
        let project_schema = Schema::new(fields);

        let union_schema = union_scan.schema();

        let expressions: Vec<(Arc<dyn PhysicalExpr>, String)> = project_schema
            .fields()
            .into_iter()
            .map(|f| -> (Arc<dyn PhysicalExpr>, String) {
                let field_name = f.name();
                let expr = Arc::new(expressions::Column::new(
                    field_name,
                    union_schema.index_of(field_name).unwrap(),
                ));
                (expr, field_name.to_owned())
            })
            .collect();

        let scan = Arc::new(ProjectionExec::try_new(expressions, union_scan)?);

        // Wrap the final scan with CdfErrorMappingExec so object-store NotFound
        // errors on data files vacuumed past `delta.deletedFileRetentionDuration`
        // surface as the typed `DeltaTableError::ChangeDataFileNotFound` with
        // version + retention guidance, instead of a raw ParquetError that gives
        // no hint about VACUUM or retention. See issue #3392.
        let retention_guidance = cdf_retention_guidance(&snapshot);
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(CdfErrorMappingExec::new(
            scan,
            Arc::new(path_to_version),
            retention_guidance,
        ));
        Ok(wrapped)
    }
}

/// ExecutionPlan wrapper that remaps object-store NotFound errors from the CDF
/// data-file scan to a typed `DeltaTableError::ChangeDataFileNotFound` with
/// version + retention context. All other errors pass through unchanged.
///
/// Context is supplied by the caller: a `path -> version` map built during
/// `determine_files_to_read` names which commit first referenced each file,
/// and a `retention_guidance` string names the current retention knobs with
/// concrete fix advice.
///
/// This is the companion to the typed error variant added in #4925; see the
/// discussion on issue #3392 for the design rationale (mapping at the plan
/// boundary vs inside the parquet reader factory).
#[derive(Debug)]
pub(crate) struct CdfErrorMappingExec {
    input: Arc<dyn ExecutionPlan>,
    path_to_version: Arc<HashMap<String, Version>>,
    retention_guidance: Arc<str>,
}

impl CdfErrorMappingExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        path_to_version: Arc<HashMap<String, Version>>,
        retention_guidance: String,
    ) -> Self {
        Self {
            input,
            path_to_version,
            retention_guidance: Arc::from(retention_guidance),
        }
    }
}

impl datafusion::physical_plan::DisplayAs for CdfErrorMappingExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(f, "CdfErrorMappingExec")
    }
}

impl ExecutionPlan for CdfErrorMappingExec {
    fn name(&self) -> &str {
        "CdfErrorMappingExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn replace_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.swap_remove(0),
            path_to_version: Arc::clone(&self.path_to_version),
            retention_guidance: Arc::clone(&self.retention_guidance),
        }))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            datafusion::physical_plan::ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::common::Result<datafusion::execution::SendableRecordBatchStream> {
        use futures::StreamExt;

        let stream = self.input.execute(partition, context)?;
        let schema = stream.schema();
        let path_to_version = Arc::clone(&self.path_to_version);
        let retention_guidance = Arc::clone(&self.retention_guidance);

        let mapped = stream.map(move |item| match item {
            Ok(batch) => Ok(batch),
            Err(err) => Err(remap_cdf_error(
                err,
                path_to_version.as_ref(),
                retention_guidance.as_ref(),
            )),
        });

        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, mapped),
        ))
    }

    fn apply_expressions(
        &self,
        _visit: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }
}

/// If `err` is (or wraps) an object-store NotFound on a path that appears in
/// `path_to_version`, convert it to the typed `ChangeDataFileNotFound` variant.
/// All other errors pass through unchanged.
fn remap_cdf_error(
    err: datafusion::common::DataFusionError,
    path_to_version: &HashMap<String, Version>,
    retention_guidance: &str,
) -> datafusion::common::DataFusionError {
    use datafusion::common::DataFusionError;
    use object_store::Error as ObjectStoreError;

    // Walk the error chain for an object-store NotFound.
    // DataFusionError::ObjectStore wraps a Box<object_store::Error>, so deref.
    let not_found_path: Option<String> = match &err {
        DataFusionError::ObjectStore(boxed) => match boxed.as_ref() {
            ObjectStoreError::NotFound { path, .. } => Some(path.clone()),
            _ => None,
        },
        DataFusionError::External(e) => {
            if let Some(os_err) = e.downcast_ref::<ObjectStoreError>()
                && let ObjectStoreError::NotFound { path, .. } = os_err
            {
                Some(path.clone())
            } else {
                None
            }
        }
        _ => None,
    };

    let Some(path) = not_found_path else {
        return err;
    };

    // Object-store paths may be absolute or relative; our map keys are the
    // relative paths from Add/Remove/AddCDCFile actions. Match by suffix.
    let version = path_to_version
        .iter()
        .find_map(|(k, v)| if path.ends_with(k) { Some(*v) } else { None })
        .unwrap_or(0);

    DataFusionError::External(Box::new(DeltaTableError::ChangeDataFileNotFound {
        version,
        path,
        retention_guidance: retention_guidance.to_string(),
    }))
}

/// Build a human-readable guidance string naming the current retention knobs,
/// for use in `DeltaTableError::ChangeDataFileNotFound.retention_guidance` when
/// a CDF scan hits an object-store NotFound on a file that `VACUUM` removed
/// past `delta.deletedFileRetentionDuration` while the referencing commit log
/// entry remained within `delta.logRetentionDuration`.
///
/// The exact mapping of raw object-store NotFound to this typed error is a
/// follow-up (see issue #3392 discussion): the mapping needs to happen inside
/// the execution-time stream, since the file read failure surfaces during
/// `ExecutionPlan::execute()` rather than at plan construction. This helper
/// exists so the error constructor already carries actionable context.
pub fn cdf_retention_guidance(snapshot: &EagerSnapshot) -> String {
    let config = snapshot.table_configuration().table_properties();
    let dfr = config
        .deleted_file_retention_duration
        .map(|d| format!("{:?}", d))
        .unwrap_or_else(|| "interval 7 days (default)".to_string());
    let lr = config
        .log_retention_duration
        .map(|d| format!("{:?}", d))
        .unwrap_or_else(|| "interval 30 days (default)".to_string());
    format!(
        "Current settings: deletedFileRetentionDuration={dfr}, logRetentionDuration={lr}. \
         To enable this CDF read, either (1) raise deletedFileRetentionDuration to match or \
         exceed logRetentionDuration before the next VACUUM, or (2) start the CDF read at a \
         later version whose data files are still within the deletedFileRetentionDuration window."
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::str::FromStr;

    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::Schema;
    use chrono::NaiveDateTime;
    use datafusion::common::assert_batches_sorted_eq;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::prelude::SessionContext;
    use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
    use itertools::Itertools;

    use crate::delta_datafusion::cdf::scan::DeltaCdfTableProvider;
    use crate::test_utils::TestSchemas;
    use crate::writer::test_utils::{
        TestResult, get_delta_schema, get_record_batch, setup_table_with_configuration,
    };
    use crate::{DeltaTable, TableProperty};
    use std::path::Path;
    use url::Url;

    /// Regression test for partition pruning in `load_cdf`.
    ///
    /// The cdf-table fixture is partitioned by `birthday`. A WHERE clause on `birthday`
    /// should narrow the physical plan's file_groups to only the matching partition.
    /// Until partition pruning is implemented, `determine_files_to_read` enumerates every
    /// Add/AddCDCFile/Remove action in the version range without consulting partition
    /// predicates, so all partitions' files end up in the plan and only a row-level
    /// FilterExec rescues correctness.
    #[tokio::test]
    async fn cdf_partition_predicate_prunes_file_groups() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;

        let builder = table.scan_cdf().with_starting_version(0);
        let provider = DeltaCdfTableProvider::try_new(builder)?;
        ctx.register_table("cdf", Arc::new(provider))?;

        let df = ctx
            .sql("SELECT * FROM cdf WHERE birthday = DATE '2023-12-25'")
            .await?;
        let plan = df.create_physical_plan().await?;
        let txt = displayable(plan.as_ref()).indent(true).to_string();

        let mut paths: Vec<&str> = txt
            .split(|c: char| c == ',' || c == '[' || c == ']' || c.is_whitespace())
            .filter(|s| s.contains("part-") && s.ends_with(".parquet"))
            .collect();
        paths.sort();
        paths.dedup();
        let non_matching: Vec<&&str> = paths
            .iter()
            .filter(|p| !p.contains("birthday=2023-12-25"))
            .collect();

        assert!(
            non_matching.is_empty(),
            "load_cdf should prune non-matching partitions, but found {} file(s) from other partitions:\n{}\n\nFull plan:\n{}",
            non_matching.len(),
            non_matching
                .iter()
                .map(|p| format!("  {p}"))
                .collect::<Vec<_>>()
                .join("\n"),
            txt,
        );
        Ok(())
    }

    /// Pruning files by partition value must not drop any matching change rows.
    #[tokio::test]
    async fn cdf_partition_predicate_keeps_matching_rows() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;

        let provider = DeltaCdfTableProvider::try_new(table.scan_cdf().with_starting_version(0))?;
        ctx.register_table("cdf", Arc::new(provider))?;

        let batches = ctx
            .sql("SELECT id, name, birthday, _change_type FROM cdf WHERE birthday = DATE '2023-12-25'")
            .await?
            .collect()
            .await?;

        assert_batches_sorted_eq! {
        [
            "+----+--------+------------+--------------+",
            "| id | name   | birthday   | _change_type |",
            "+----+--------+------------+--------------+",
            "| 10 | Borb   | 2023-12-25 | insert       |",
            "| 8  | Claire | 2023-12-25 | insert       |",
            "| 9  | Ada    | 2023-12-25 | insert       |",
            "+----+--------+------------+--------------+",
        ], &batches }
        Ok(())
    }

    /// Open the `cdf-table` fixture (partitioned by `birthday`) and register it as
    /// a CDF table provider so partition pruning can be exercised through SQL.
    async fn register_cdf_table(ctx: &SessionContext) -> TestResult {
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;
        let provider = DeltaCdfTableProvider::try_new(table.scan_cdf().with_starting_version(0))?;
        ctx.register_table("cdf", Arc::new(provider))?;
        Ok(())
    }

    async fn copied_column_mapping_cdf_table()
    -> Result<(tempfile::TempDir, DeltaTable), Box<dyn std::error::Error + 'static>> {
        let fixture = Path::new("../test/tests/data/table_with_column_mapping");
        let temp_dir = tempfile::tempdir()?;
        fs_extra::dir::copy(fixture, temp_dir.path(), &Default::default())?;
        let table_path = temp_dir.path().join("table_with_column_mapping");
        let log_path = table_path.join("_delta_log/00000000000000000000.json");
        let log = std::fs::read_to_string(&log_path)?;
        let updated_log = log.replace(
            "\"delta.columnMapping.mode\":\"name\"",
            "\"delta.enableChangeDataFeed\":\"true\",\"delta.columnMapping.mode\":\"name\"",
        );
        assert_ne!(
            log, updated_log,
            "expected column mapping table fixture metadata to contain column mapping mode"
        );
        std::fs::write(log_path, updated_log)?;

        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;
        Ok((temp_dir, table))
    }

    #[tokio::test]
    async fn test_load_int96_timestamps_outside_nanosecond_range() -> TestResult {
        let temp_dir = tempfile::tempdir()?;
        fs_extra::dir::copy(
            "../test/tests/data/table_with_edge_timestamps",
            temp_dir.path(),
            &Default::default(),
        )?;
        let table_path = temp_dir.path().join("table_with_edge_timestamps");
        std::fs::remove_file(table_path.join("_delta_log/00000000000000000000.crc"))?;
        let log_path = table_path.join("_delta_log/00000000000000000000.json");
        let log = std::fs::read_to_string(&log_path)?;
        let updated_log = log
            .replace("\"minWriterVersion\":2", "\"minWriterVersion\":4")
            .replace(
                "\"configuration\":{}",
                "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"}",
            );
        assert_ne!(log, updated_log);
        std::fs::write(log_path, updated_log)?;

        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;
        let ctx = SessionContext::new();
        let provider = DeltaCdfTableProvider::try_new(table.scan_cdf().with_starting_version(0))?;
        ctx.register_table("cdf", Arc::new(provider))?;
        let batches = ctx
            .sql("SELECT \"BIG_DATE\", \"SOME_VALUE\", _change_type FROM cdf")
            .await?
            .collect()
            .await?;

        assert_batches_sorted_eq! {
            [
                "+----------------------+------------+--------------+",
                "| BIG_DATE             | SOME_VALUE | _change_type |",
                "+----------------------+------------+--------------+",
                "| 9999-12-30T00:00:00Z | 2          | insert       |",
                "| 9999-12-31T00:00:00Z | 1          | insert       |",
                "+----------------------+------------+--------------+",
            ],
            &batches
        }
        Ok(())
    }

    #[tokio::test]
    async fn cdf_scan_rejects_column_mapping_tables() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let (_temp_dir, table) = copied_column_mapping_cdf_table().await?;

        let err = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect_err("cdf scan should reject column-mapped tables before planning files");

        match err {
            DeltaTableError::UnsupportedColumnMapping {
                mode: _,
                operation: _,
            } => {}
            _ => panic!("Unexpected error: {err:?}"),
        }

        Ok(())
    }

    /// Collect the distinct `birthday=YYYY-MM-DD` partition segments referenced by
    /// every parquet file (both `part-` add/remove files and `cdc-` change files)
    /// in a rendered physical plan. This reflects exactly which partitions survived
    /// file-group pruning.
    fn partitions_in_plan(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        let txt = displayable(plan.as_ref()).indent(true).to_string();
        let mut parts: Vec<String> = txt
            .split(|c: char| c == ',' || c == '[' || c == ']' || c.is_whitespace() || c == '/')
            .filter(|s| s.starts_with("birthday="))
            .map(|s| s.to_string())
            .collect();
        parts.sort();
        parts.dedup();
        parts
    }

    /// Build the physical plan for `query` against the registered `cdf` table and
    /// return the distinct partitions remaining in its file groups.
    async fn pruned_partitions(ctx: &SessionContext, query: &str) -> DeltaResult<Vec<String>> {
        let plan = ctx.sql(query).await?.create_physical_plan().await?;
        Ok(partitions_in_plan(&plan))
    }

    /// Equality on the partition column should keep only the `2023-12-23` partition,
    /// which is materialized as CDC files (`_change_data/birthday=2023-12-23/...`)
    /// for the update at version 1 in addition to the original add at version 0.
    #[tokio::test]
    async fn cdf_partition_predicate_prunes_to_cdc_partition() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions =
            pruned_partitions(&ctx, "SELECT * FROM cdf WHERE birthday = DATE '2023-12-23'").await?;
        assert_eq!(
            partitions,
            vec!["birthday=2023-12-23".to_string()],
            "equality on partition column must prune to the single matching CDC partition",
        );

        // Results must still be correct: the 2023-12-23 partition carries the
        // version-0 inserts and the version-1 update preimages.
        let batches = ctx
            .sql("SELECT id, name, birthday, _change_type FROM cdf WHERE birthday = DATE '2023-12-23'")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq! {
        [
            "+----+------+------------+-----------------+",
            "| id | name | birthday   | _change_type    |",
            "+----+------+------------+-----------------+",
            "| 2  | Bob  | 2023-12-23 | insert          |",
            "| 2  | Bob  | 2023-12-23 | update_preimage |",
            "| 3  | Dave | 2023-12-23 | insert          |",
            "| 3  | Dave | 2023-12-23 | update_preimage |",
            "| 4  | Kate | 2023-12-23 | insert          |",
            "| 4  | Kate | 2023-12-23 | update_preimage |",
            "+----+------+------------+-----------------+",
        ], &batches }
        Ok(())
    }

    /// The `2023-12-29` partition exercises the Remove-action fallback: version 3
    /// deletes id 7 via a `Remove` action (the partition also has version-2 adds
    /// and CDC files). Pruning to it must keep that Remove file so the `delete`
    /// change row is still produced.
    #[tokio::test]
    async fn cdf_partition_predicate_prunes_to_remove_fallback_partition() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions =
            pruned_partitions(&ctx, "SELECT * FROM cdf WHERE birthday = DATE '2023-12-29'").await?;
        assert_eq!(
            partitions,
            vec!["birthday=2023-12-29".to_string()],
            "equality on partition column must prune to the single matching partition, \
             including its Remove-action file",
        );

        // The delete (sourced from the version-3 Remove action) must survive.
        let batches = ctx
            .sql("SELECT id, name, birthday, _change_type FROM cdf WHERE birthday = DATE '2023-12-29'")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq! {
        [
            "+----+--------+------------+------------------+",
            "| id | name   | birthday   | _change_type     |",
            "+----+--------+------------+------------------+",
            "| 5  | Emily  | 2023-12-29 | update_postimage |",
            "| 6  | Carl   | 2023-12-29 | update_postimage |",
            "| 7  | Dennis | 2023-12-29 | delete           |",
            "| 7  | Dennis | 2023-12-29 | update_postimage |",
            "+----+--------+------------+------------------+",
        ], &batches }
        Ok(())
    }

    /// `IS NULL` on the partition column matches no partition (every partition has a
    /// concrete `birthday`), so all files should be pruned away and no rows returned.
    #[tokio::test]
    async fn cdf_partition_predicate_is_null_prunes_everything() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions =
            pruned_partitions(&ctx, "SELECT * FROM cdf WHERE birthday IS NULL").await?;
        assert!(
            partitions.is_empty(),
            "IS NULL on a fully-populated partition column must prune every partition, got {partitions:?}",
        );

        let batches = ctx
            .sql("SELECT * FROM cdf WHERE birthday IS NULL")
            .await?
            .collect()
            .await?;
        assert!(
            batches.iter().all(|b| b.num_rows() == 0),
            "IS NULL must return no rows",
        );
        Ok(())
    }

    /// `IN (...)` over partition values should keep exactly the listed partitions.
    #[tokio::test]
    async fn cdf_partition_predicate_in_list_prunes_to_listed_partitions() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions = pruned_partitions(
            &ctx,
            "SELECT * FROM cdf WHERE birthday IN (DATE '2023-12-22', DATE '2023-12-25')",
        )
        .await?;
        assert_eq!(
            partitions,
            vec![
                "birthday=2023-12-22".to_string(),
                "birthday=2023-12-25".to_string(),
            ],
            "IN list must keep exactly the listed partitions",
        );

        let batches = ctx
            .sql("SELECT id, name, birthday, _change_type FROM cdf WHERE birthday IN (DATE '2023-12-22', DATE '2023-12-25')")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq! {
        [
            "+----+--------+------------+------------------+",
            "| id | name   | birthday   | _change_type     |",
            "+----+--------+------------+------------------+",
            "| 1  | Steve  | 2023-12-22 | insert           |",
            "| 10 | Borb   | 2023-12-25 | insert           |",
            "| 2  | Bob    | 2023-12-22 | update_postimage |",
            "| 3  | Dave   | 2023-12-22 | update_postimage |",
            "| 4  | Kate   | 2023-12-22 | update_postimage |",
            "| 8  | Claire | 2023-12-25 | insert           |",
            "| 9  | Ada    | 2023-12-25 | insert           |",
            "+----+--------+------------+------------------+",
        ], &batches }
        Ok(())
    }

    /// An `OR` of two partition equalities should keep both matching partitions.
    #[tokio::test]
    async fn cdf_partition_predicate_or_keeps_both_partitions() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions = pruned_partitions(
            &ctx,
            "SELECT * FROM cdf WHERE birthday = DATE '2023-12-22' OR birthday = DATE '2023-12-25'",
        )
        .await?;
        assert_eq!(
            partitions,
            vec![
                "birthday=2023-12-22".to_string(),
                "birthday=2023-12-25".to_string(),
            ],
            "OR of partition equalities must keep both partitions",
        );
        Ok(())
    }

    /// `NOT (birthday = ...)` should keep every partition except the negated one.
    #[tokio::test]
    async fn cdf_partition_predicate_not_excludes_partition() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions = pruned_partitions(
            &ctx,
            "SELECT * FROM cdf WHERE NOT (birthday = DATE '2023-12-22')",
        )
        .await?;
        assert_eq!(
            partitions,
            vec![
                "birthday=2023-12-23".to_string(),
                "birthday=2023-12-24".to_string(),
                "birthday=2023-12-25".to_string(),
                "birthday=2023-12-29".to_string(),
            ],
            "NOT equality must keep every partition except the excluded one",
        );
        assert!(
            !partitions.contains(&"birthday=2023-12-22".to_string()),
            "the negated partition must be pruned away",
        );
        Ok(())
    }

    /// A range predicate (`>`/`<`) should keep only partitions inside the range.
    #[tokio::test]
    async fn cdf_partition_predicate_range_prunes_outside_bounds() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        // 2023-12-23 < birthday < 2023-12-29 leaves only 2023-12-24/25.
        let partitions = pruned_partitions(
            &ctx,
            "SELECT * FROM cdf WHERE birthday > DATE '2023-12-23' AND birthday < DATE '2023-12-29'",
        )
        .await?;
        assert_eq!(
            partitions,
            vec![
                "birthday=2023-12-24".to_string(),
                "birthday=2023-12-25".to_string(),
            ],
            "range predicate must keep only partitions strictly inside the bounds",
        );
        Ok(())
    }

    /// A predicate mixing a partition column and a data column must only prune on
    /// the partition part. The data conjunct (`id > 5`) is NOT a pruning criterion,
    /// so the partition must still be kept whole and correctness is left to the
    /// row-level `FilterExec`.
    #[tokio::test]
    async fn cdf_mixed_partition_and_data_predicate_only_prunes_partition() -> TestResult {
        let ctx = SessionContext::new();
        register_cdf_table(&ctx).await?;

        let partitions = pruned_partitions(
            &ctx,
            "SELECT * FROM cdf WHERE birthday = DATE '2023-12-24' AND id > 5",
        )
        .await?;
        // Only the partition conjunct prunes; the whole 2023-12-24 partition is kept
        // and no other partition leaks in because of the data predicate.
        assert_eq!(
            partitions,
            vec!["birthday=2023-12-24".to_string()],
            "mixed predicate must prune on the partition part only, keeping the matching partition whole",
        );

        // The data part is still applied by the row-level filter, so only id > 5 rows
        // from the 2023-12-24 partition are returned.
        let batches = ctx
            .sql("SELECT id, name, birthday, _change_type FROM cdf WHERE birthday = DATE '2023-12-24' AND id > 5")
            .await?
            .collect()
            .await?;
        assert_batches_sorted_eq! {
        [
            "+----+--------+------------+-----------------+",
            "| id | name   | birthday   | _change_type    |",
            "+----+--------+------------+-----------------+",
            "| 6  | Carl   | 2023-12-24 | insert          |",
            "| 6  | Carl   | 2023-12-24 | update_preimage |",
            "| 7  | Dennis | 2023-12-24 | insert          |",
            "| 7  | Dennis | 2023-12-24 | update_preimage |",
            "+----+--------+------------+-----------------+",
        ], &batches }
        Ok(())
    }

    /// A predicate on a non-partition column must not prune any files; the
    /// matching is left to the row-level filter, so every partition's files
    /// still appear in the plan.
    #[tokio::test]
    async fn cdf_non_partition_predicate_does_not_prune() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;

        let provider = DeltaCdfTableProvider::try_new(table.scan_cdf().with_starting_version(0))?;
        ctx.register_table("cdf", Arc::new(provider))?;

        let collect_paths = |txt: &str| -> Vec<String> {
            let mut paths: Vec<String> = txt
                .split(|c: char| c == ',' || c == '[' || c == ']' || c.is_whitespace())
                .filter(|s| s.contains("part-") && s.ends_with(".parquet"))
                .map(|s| s.to_string())
                .collect();
            paths.sort();
            paths.dedup();
            paths
        };

        let baseline_plan = ctx
            .sql("SELECT * FROM cdf")
            .await?
            .create_physical_plan()
            .await?;
        let baseline_paths =
            collect_paths(&displayable(baseline_plan.as_ref()).indent(true).to_string());

        let filtered_plan = ctx
            .sql("SELECT * FROM cdf WHERE id > 5")
            .await?
            .create_physical_plan()
            .await?;
        let filtered_paths =
            collect_paths(&displayable(filtered_plan.as_ref()).indent(true).to_string());

        assert_eq!(
            baseline_paths, filtered_paths,
            "non-partition predicate must not prune files"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_respect_ict() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdc_ict_table");
        let starting_timestamp = NaiveDateTime::from_str("2026-07-11T16:36:53.881")?;
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            // .with_starting_version(0)
            .with_starting_timestamp(starting_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;
        assert_batches_sorted_eq! {
                            [
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
            "| name  | age | birthyear | _change_type     | _commit_version | _commit_timestamp       |",
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
            "| Dan   | 14  | 1995      | delete           | 2               | 2026-07-12T16:36:52.175 |",
            "| Dave  | 22  | 1995      | delete           | 2               | 2026-07-12T16:36:52.175 |",
            "| Kate  | 36  | 1995      | update_preimage  | 3               | 2026-07-12T16:36:53.881 |",
            "| Kate  | 37  | 1995      | update_postimage | 3               | 2026-07-12T16:36:53.881 |",
            "| Steve | 40  | 1986      | update_preimage  | 3               | 2026-07-12T16:36:53.881 |",
            "| Steve | 41  | 1986      | update_postimage | 3               | 2026-07-12T16:36:53.881 |",
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_ict_in_range_is_not_skipped_by_stale_commit_timestamp() -> TestResult {
        // Version 1 of this table carries an `inCommitTimestamp` of 1683874206883
        // (2023-05-12) and a legacy `commitInfo.timestamp` of 1783874206883
        // (2026-07-12). A window holding the in-commit timestamp but not the legacy
        // one must still return version 1, because the in-commit timestamp is the
        // authoritative one once the table writes it.
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdc_ict_table");
        let starting_timestamp = NaiveDateTime::from_str("2023-05-01T00:00:00.000")?;
        let ending_timestamp = NaiveDateTime::from_str("2023-06-01T00:00:00.000")?;
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_timestamp(starting_timestamp.and_utc())
            .with_ending_timestamp(ending_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;
        assert_batches_sorted_eq! {
                            [
            "+-------+-----+-----------+--------------+-----------------+-------------------------+",
            "| name  | age | birthyear | _change_type | _commit_version | _commit_timestamp       |",
            "+-------+-----+-----------+--------------+-----------------+-------------------------+",
            "| Dan   | 14  | 1995      | insert       | 1               | 2023-05-12T06:50:06.883 |",
            "| Dave  | 22  | 1995      | insert       | 1               | 2023-05-12T06:50:06.883 |",
            "| Kate  | 36  | 1995      | insert       | 1               | 2023-05-12T06:50:06.883 |",
            "| Steve | 40  | 1986      | insert       | 1               | 2023-05-12T06:50:06.883 |",
            "+-------+-----+-----------+--------------+-----------------+-------------------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_start_at_latest_ict_is_not_rejected_by_stale_commit_timestamp() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdc_ict_table");
        let latest_in_commit_timestamp = NaiveDateTime::from_str("2026-07-12T16:36:53.881")?;
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_timestamp(latest_in_commit_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;
        assert_batches_sorted_eq! {
                            [
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
            "| name  | age | birthyear | _change_type     | _commit_version | _commit_timestamp       |",
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
            "| Kate  | 36  | 1995      | update_preimage  | 3               | 2026-07-12T16:36:53.881 |",
            "| Kate  | 37  | 1995      | update_postimage | 3               | 2026-07-12T16:36:53.881 |",
            "| Steve | 40  | 1986      | update_preimage  | 3               | 2026-07-12T16:36:53.881 |",
            "| Steve | 41  | 1986      | update_postimage | 3               | 2026-07-12T16:36:53.881 |",
            "+-------+-----+-----------+------------------+-----------------+-------------------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_load_local() -> TestResult {
        let ctx: SessionContext = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;
        assert_batches_sorted_eq! {
            [
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| id | name   | birthday   | _change_type     | _commit_version | _commit_timestamp       |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| 1  | Steve  | 2023-12-22 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 10 | Borb   | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 2  | Bob    | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 2  | Bob    | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 2  | Bob    | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 3  | Dave   | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 3  | Dave   | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 3  | Dave   | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 4  | Kate   | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 4  | Kate   | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 4  | Kate   | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 5  | Emily  | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 5  | Emily  | 2023-12-24 | update_preimage  | 2               | 2023-12-29T21:41:33.785 |",
                "| 5  | Emily  | 2023-12-29 | update_postimage | 2               | 2023-12-29T21:41:33.785 |",
                "| 6  | Carl   | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 6  | Carl   | 2023-12-24 | update_preimage  | 2               | 2023-12-29T21:41:33.785 |",
                "| 6  | Carl   | 2023-12-29 | update_postimage | 2               | 2023-12-29T21:41:33.785 |",
                "| 7  | Dennis | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 7  | Dennis | 2023-12-24 | update_preimage  | 2               | 2023-12-29T21:41:33.785 |",
                "| 7  | Dennis | 2023-12-29 | delete           | 3               | 2024-01-06T16:44:59.570 |",
                "| 7  | Dennis | 2023-12-29 | update_postimage | 2               | 2023-12-29T21:41:33.785 |",
                "| 8  | Claire | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 9  | Ada    | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_load_local_datetime() -> TestResult {
        let ctx = SessionContext::new();
        let starting_timestamp = NaiveDateTime::from_str("2023-12-22T17:10:21.675")?;
        let table_path = Path::new("../test/tests/data/cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .with_ending_timestamp(starting_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;

        assert_batches_sorted_eq! {
            [
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| id | name   | birthday   | _change_type     | _commit_version | _commit_timestamp       |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| 1  | Steve  | 2023-12-22 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 10 | Borb   | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 2  | Bob    | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 2  | Bob    | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 2  | Bob    | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 3  | Dave   | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 3  | Dave   | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 3  | Dave   | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 4  | Kate   | 2023-12-22 | update_postimage | 1               | 2023-12-22T17:10:21.675 |",
                "| 4  | Kate   | 2023-12-23 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 4  | Kate   | 2023-12-23 | update_preimage  | 1               | 2023-12-22T17:10:21.675 |",
                "| 5  | Emily  | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 6  | Carl   | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 7  | Dennis | 2023-12-24 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 8  | Claire | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "| 9  | Ada    | 2023-12-25 | insert           | 0               | 2023-12-22T17:10:18.828 |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
            ],
            &batches
        }
        Ok(())
    }

    #[tokio::test]
    async fn planning_latest_cdf_version_reads_one_commit() -> TestResult {
        use crate::test_utils::object_store::{
            RecordedObjectStoreOperation::Get, RecordedPathKind::Commit,
            drain_recorded_object_store_operations, recording_log_store,
        };
        use crate::test_utils::open_fs_path;

        let fixture = open_fs_path("../test/tests/data/cdf-table-non-partitioned");
        let (log_store, mut operations) = recording_log_store(fixture.log_store());
        let mut table = DeltaTable::new(log_store);
        table.load().await?;
        let latest = table.state()?.version();
        drain_recorded_object_store_operations(&mut operations).await;

        let ctx = SessionContext::new();
        let plan = table
            .scan_cdf()
            .with_starting_version(latest)
            .build(&ctx.state(), None)
            .await?;

        let operations = drain_recorded_object_store_operations(&mut operations).await;
        let commit_reads = operations
            .into_iter()
            .filter(|op| *op == Get(Commit))
            .count();
        assert_eq!(commit_reads, 1);
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_load_local_non_partitioned() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;

        assert_batches_sorted_eq! {
            ["+----+--------+------------+-------------------+---------------+--------------+----------------+------------------+-----------------+-------------------------+",
             "| id | name   | birthday   | long_field        | boolean_field | double_field | smallint_field | _change_type     | _commit_version | _commit_timestamp       |",
             "+----+--------+------------+-------------------+---------------+--------------+----------------+------------------+-----------------+-------------------------+",
             "| 7  | Dennis | 2024-04-14 | 6                 | true          | 3.14         | 1              | delete           | 3               | 2024-04-14T15:58:32.495 |",
             "| 3  | Dave   | 2024-04-15 | 2                 | true          | 3.14         | 1              | update_preimage  | 1               | 2024-04-14T15:58:29.393 |",
             "| 3  | Dave   | 2024-04-14 | 2                 | true          | 3.14         | 1              | update_postimage | 1               | 2024-04-14T15:58:29.393 |",
             "| 4  | Kate   | 2024-04-15 | 3                 | true          | 3.14         | 1              | update_preimage  | 1               | 2024-04-14T15:58:29.393 |",
             "| 4  | Kate   | 2024-04-14 | 3                 | true          | 3.14         | 1              | update_postimage | 1               | 2024-04-14T15:58:29.393 |",
             "| 2  | Bob    | 2024-04-15 | 1                 | true          | 3.14         | 1              | update_preimage  | 1               | 2024-04-14T15:58:29.393 |",
             "| 2  | Bob    | 2024-04-14 | 1                 | true          | 3.14         | 1              | update_postimage | 1               | 2024-04-14T15:58:29.393 |",
             "| 7  | Dennis | 2024-04-16 | 6                 | true          | 3.14         | 1              | update_preimage  | 2               | 2024-04-14T15:58:31.257 |",
             "| 7  | Dennis | 2024-04-14 | 6                 | true          | 3.14         | 1              | update_postimage | 2               | 2024-04-14T15:58:31.257 |",
             "| 5  | Emily  | 2024-04-16 | 4                 | true          | 3.14         | 1              | update_preimage  | 2               | 2024-04-14T15:58:31.257 |",
             "| 5  | Emily  | 2024-04-14 | 4                 | true          | 3.14         | 1              | update_postimage | 2               | 2024-04-14T15:58:31.257 |",
             "| 6  | Carl   | 2024-04-16 | 5                 | true          | 3.14         | 1              | update_preimage  | 2               | 2024-04-14T15:58:31.257 |",
             "| 6  | Carl   | 2024-04-14 | 5                 | true          | 3.14         | 1              | update_postimage | 2               | 2024-04-14T15:58:31.257 |",
             "| 1  | Alex   | 2024-04-14 | 1                 | true          | 3.14         | 1              | insert           | 4               | 2024-04-14T15:58:33.444 |",
             "| 2  | Alan   | 2024-04-15 | 1                 | true          | 3.14         | 1              | insert           | 4               | 2024-04-14T15:58:33.444 |",
             "| 1  | Steve  | 2024-04-14 | 1                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 2  | Bob    | 2024-04-15 | 1                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 3  | Dave   | 2024-04-15 | 2                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 4  | Kate   | 2024-04-15 | 3                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 5  | Emily  | 2024-04-16 | 4                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 6  | Carl   | 2024-04-16 | 5                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 7  | Dennis | 2024-04-16 | 6                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 8  | Claire | 2024-04-17 | 7                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 9  | Ada    | 2024-04-17 | 8                 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "| 10 | Borb   | 2024-04-17 | 99999999999999999 | true          | 3.14         | 1              | insert           | 0               | 2024-04-14T15:58:26.249 |",
             "+----+--------+------------+-------------------+---------------+--------------+----------------+------------------+-----------------+-------------------------+"],
            &batches
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_load_bad_version_range() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(4)
            .with_ending_version(1)
            .build(&ctx.state(), None)
            .await;

        assert!(table.is_err());
        assert!(matches!(
            table.unwrap_err(),
            DeltaTableError::ChangeDataInvalidVersionRange { .. }
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_load_version_out_of_range() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(5)
            .build(&ctx.state(), None)
            .await;

        assert!(table.is_err());
        assert!(matches!(
            table.unwrap_err(),
            DeltaTableError::InvalidVersion(5)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_load_version_out_of_range_with_flag() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(5)
            .with_allow_out_of_range()
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;

        assert!(batches.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_load_timestamp_out_of_range() -> TestResult {
        let ending_timestamp = NaiveDateTime::from_str("2033-12-22T17:10:21.675")?;
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_timestamp(ending_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await;

        assert!(table.is_err());
        assert!(matches!(
            table.unwrap_err(),
            DeltaTableError::ChangeDataTimestampGreaterThanCommit { .. }
        ));

        Ok(())
    }

    #[tokio::test]
    async fn test_load_timestamp_out_of_range_with_flag() -> TestResult {
        let ctx = SessionContext::new();
        let ending_timestamp = NaiveDateTime::from_str("2033-12-22T17:10:21.675")?;
        let table_path = Path::new("../test/tests/data/cdf-table-non-partitioned");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_timestamp(ending_timestamp.and_utc())
            .with_allow_out_of_range()
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;

        assert!(batches.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_load_non_cdf() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/simple_table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await;

        assert!(table.is_err());
        assert!(matches!(
            table.unwrap_err(),
            DeltaTableError::ChangeDataNotEnabled { .. }
        ));

        Ok(())
    }

    #[tokio::test]
    async fn cdf_rejects_reads_starting_before_it_was_enabled() -> TestResult {
        let table = DeltaTable::new_in_memory()
            .create()
            .with_columns(get_delta_schema().fields().cloned())
            .await?
            .write([get_record_batch(None, false)])
            .await?
            .set_tbl_properties()
            .with_properties(HashMap::from([(
                TableProperty::EnableChangeDataFeed.as_ref().to_string(),
                "true".to_string(),
            )]))
            .await?;

        let result = table
            .scan_cdf()
            .with_starting_version(1)
            .build(&SessionContext::new().state(), None)
            .await;

        assert!(matches!(
            result,
            Err(DeltaTableError::ChangeDataNotEnabled { version: 1 })
        ));
        Ok(())
    }

    /// Change `delta.enableChangeDataFeed`, then plan a read that starts at the next append.
    async fn scan_cdf_after_change(
        ctx: &SessionContext,
        from: Option<&str>,
        to: &str,
    ) -> DeltaResult<Arc<dyn ExecutionPlan>> {
        let table = setup_table_with_configuration(TableProperty::EnableChangeDataFeed, from)
            .await
            .set_tbl_properties()
            .with_properties(HashMap::from([(
                TableProperty::EnableChangeDataFeed.as_ref().to_string(),
                to.to_string(),
            )]))
            .await?;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let after_change = Utc::now();
        table
            .write([get_record_batch(None, false)])
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .with_starting_timestamp(after_change)
            .build(&ctx.state(), None)
            .await
    }

    #[tokio::test]
    async fn cdf_reads_from_a_timestamp_after_it_was_enabled() -> TestResult {
        let ctx = SessionContext::new();
        let plan = scan_cdf_after_change(&ctx, None, "true").await?;
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            get_record_batch(None, false).num_rows()
        );
        Ok(())
    }

    #[tokio::test]
    async fn cdf_rejects_a_timestamp_after_it_was_disabled() {
        let result = scan_cdf_after_change(&SessionContext::new(), Some("true"), "false").await;
        assert!(matches!(
            result,
            Err(DeltaTableError::ChangeDataNotRecorded { version: 2, .. })
        ));
    }

    #[tokio::test]
    async fn test_load_vacuumed_table() -> TestResult {
        let ending_timestamp = NaiveDateTime::from_str("2024-01-06T15:44:59.570")?;
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/checkpoint-cdf-table");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_timestamp(ending_timestamp.and_utc())
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table, ctx.task_ctx()).await?;

        assert_batches_sorted_eq! {
            [
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| id | name   | birthday   | _change_type     | _commit_version | _commit_timestamp       |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
                "| 11 | Ossama | 2024-12-30 | insert           | 4               | 2025-01-06T16:33:18.167 |",
                "| 11 | Ossama | 2024-12-30 | update_preimage  | 5               | 2025-01-06T16:38:19.623 |",
                "| 12 | Nick   | 2023-12-29 | insert           | 4               | 2025-01-06T16:33:18.167 |",
                "| 12 | Nick   | 2023-12-29 | update_preimage  | 5               | 2025-01-06T16:38:19.623 |",
                "| 12 | Ossama | 2024-12-30 | update_postimage | 5               | 2025-01-06T16:38:19.623 |",
                "| 13 | Nick   | 2023-12-29 | update_postimage | 5               | 2025-01-06T16:38:19.623 |",
                "| 13 | Ryan   | 2023-12-22 | insert           | 4               | 2025-01-06T16:33:18.167 |",
                "| 13 | Ryan   | 2023-12-22 | update_preimage  | 5               | 2025-01-06T16:38:19.623 |",
                "| 14 | Ryan   | 2023-12-22 | update_postimage | 5               | 2025-01-06T16:38:19.623 |",
                "| 14 | Zach   | 2023-12-25 | insert           | 4               | 2025-01-06T16:33:18.167 |",
                "| 14 | Zach   | 2023-12-25 | update_preimage  | 5               | 2025-01-06T16:38:19.623 |",
                "| 15 | Zach   | 2023-12-25 | update_postimage | 5               | 2025-01-06T16:38:19.623 |",
                "| 7  | Dennis | 2023-12-29 | delete           | 3               | 2024-01-06T16:44:59.570 |",
                "+----+--------+------------+------------------+-----------------+-------------------------+",
             ],
            &batches
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_use_remove_actions_for_deletions() -> TestResult {
        let delta_schema = TestSchemas::simple();
        let table: DeltaTable = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema.fields().cloned())
            .with_partition_columns(["id"])
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await?;
        assert_eq!(table.version(), Some(0));

        let schema: Arc<Schema> = Arc::new(delta_schema.try_into_arrow()?);

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("1"), Some("2"), Some("3")])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])),
                Arc::new(StringArray::from(vec![
                    Some("yes"),
                    Some("yes"),
                    Some("no"),
                ])),
            ],
        )?;

        let second_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("3")])),
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(StringArray::from(vec![Some("yes")])),
            ],
        )?;

        let table = table
            .write(vec![batch])
            .await
            .expect("Failed to write first batch");
        assert_eq!(table.version(), Some(1));

        let table = table
            .write([second_batch])
            .with_save_mode(crate::protocol::SaveMode::Overwrite)
            .await?;
        assert_eq!(table.version(), Some(2));

        let ctx = SessionContext::new();
        let cdf_scan = table
            .clone()
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await
            .expect("Failed to load CDF");

        let mut batches = collect(cdf_scan, ctx.task_ctx())
            .await
            .expect("Failed to collect batches");

        // The batches will contain a current _commit_timestamp which shouldn't be check_append_only
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();

        assert_batches_sorted_eq! {[
            "+-------+----------+----+--------------+-----------------+",
            "| value | modified | id | _change_type | _commit_version |",
            "+-------+----------+----+--------------+-----------------+",
            "| 1     | yes      | 1  | delete       | 2               |",
            "| 1     | yes      | 1  | insert       | 1               |",
            "| 10    | yes      | 3  | insert       | 2               |",
            "| 2     | yes      | 2  | delete       | 2               |",
            "| 2     | yes      | 2  | insert       | 1               |",
            "| 3     | no       | 3  | delete       | 2               |",
            "| 3     | no       | 3  | insert       | 1               |",
            "+-------+----------+----+--------------+-----------------+",
        ], &batches }

        let snapshot_bytes = table
            .log_store
            .read_commit_entry(2)
            .await?
            .expect("failed to get snapshot bytes");
        let version_actions = get_actions(2, &snapshot_bytes)?;

        let cdc_actions = version_actions
            .iter()
            .filter(|action| matches!(action, &&Action::Cdc(_)))
            .collect_vec();
        assert!(cdc_actions.is_empty());
        Ok(())
    }

    /// The fixture's only data file has three row groups of 100 rows each. Version 2 deletes
    /// rows 5, 150 and 299 with a deletion vector and version 3 deletes rows 99, 100 and 200,
    /// so every row group and both edges of each row group boundary are covered. The expected
    /// rows match Spark's `table_changes` for the same versions.
    #[tokio::test]
    async fn test_cdf_with_dv_on_multi_row_group_file() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-dv-multi-row-group");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri).await?;
        let builder = table.scan_cdf().with_starting_version(2);
        ctx.register_table("cdf", Arc::new(DeltaCdfTableProvider::try_new(builder)?))?;

        let batches = ctx
            .sql("SELECT id, _change_type, _commit_version FROM cdf")
            .await?
            .collect()
            .await?;

        assert_batches_sorted_eq! {[
            "+-----+--------------+-----------------+",
            "| id  | _change_type | _commit_version |",
            "+-----+--------------+-----------------+",
            "| 100 | delete       | 3               |",
            "| 150 | delete       | 2               |",
            "| 200 | delete       | 3               |",
            "| 299 | delete       | 2               |",
            "| 5   | delete       | 2               |",
            "| 99  | delete       | 3               |",
            "+-----+--------------+-----------------+",
        ], &batches }
        Ok(())
    }

    /// Regression test for <https://github.com/delta-io/delta-rs/issues/4864>:
    /// the CDF scan must apply the DataFusion session's
    /// `datafusion.execution.parquet.metadata_size_hint` to its `ParquetSource`s so
    /// the parquet reader prefetches the footer with a single hint-sized range read
    /// instead of first probing the footer length with a small (8-byte) request.
    #[tokio::test]
    async fn test_cdf_applies_parquet_metadata_size_hint() -> TestResult {
        use crate::delta_datafusion::DeltaSessionContext;
        use crate::test_utils::object_store::{
            RecordedObjectStoreOperation, RecordedPathKind, drain_recorded_object_store_operations,
            recording_log_store,
        };
        use futures::TryStreamExt as _;

        const METADATA_SIZE_HINT: u64 = 4321;

        let delta_schema = TestSchemas::simple();
        let table: DeltaTable = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema.fields().cloned())
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await?;

        let schema: Arc<Schema> = Arc::new(delta_schema.try_into_arrow()?);
        let num_rows = 50_000i32;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..num_rows).map(|i| i.to_string()),
                )),
                Arc::new(Int32Array::from_iter_values(0..num_rows)),
                Arc::new(StringArray::from_iter_values((0..num_rows).map(|_| "yes"))),
            ],
        )?;
        let table = table.write(vec![batch]).await?;
        let table = table
            .write(vec![RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from_iter_values(
                        (0..num_rows).map(|i| i.to_string()),
                    )),
                    Arc::new(Int32Array::from_iter_values(0..num_rows)),
                    Arc::new(StringArray::from_iter_values((0..num_rows).map(|_| "no"))),
                ],
            )?])
            .with_save_mode(crate::protocol::SaveMode::Overwrite)
            .await?;

        let (log_store, mut operations) = recording_log_store(table.log_store());
        let table = DeltaTable {
            state: table.state,
            log_store: log_store.clone(),
        };

        let session =
            DeltaSessionContext::new_with_session_overrides(&std::collections::HashMap::from([(
                "datafusion.execution.parquet.metadata_size_hint".to_string(),
                METADATA_SIZE_HINT.to_string(),
            )]))?
            .into_inner();

        let cdf_scan = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&session.state(), None)
            .await
            .expect("Failed to load CDF");
        let batches = collect(cdf_scan, session.task_ctx())
            .await
            .expect("Failed to collect CDF batches");
        assert!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>() > 0,
            "expected CDF rows"
        );

        // Sanity: every written parquet file must be larger than the hint, so a hinted
        // reader issues a bounded prefetch read of exactly `metadata_size_hint` bytes
        // ending at the end of the file.
        let parquet_sizes: Vec<u64> = log_store
            .object_store()
            .list(None)
            .try_filter_map(|meta| async move {
                Ok(meta
                    .location
                    .as_ref()
                    .ends_with(".parquet")
                    .then_some(meta.size))
            })
            .try_collect()
            .await?;
        assert!(!parquet_sizes.is_empty(), "expected written parquet files");
        assert!(
            parquet_sizes.iter().all(|&size| size > METADATA_SIZE_HINT),
            "test precondition: parquet files must be larger than the metadata size hint, got {parquet_sizes:?}"
        );
        // Sanity: delta-rs's parquet footer cache would need to read the last
        // `max(footer+8, 16KB)` bytes, so the files must be larger than that to keep the
        // prefetch-read assertion below unambiguous.
        const FOOTER_CACHE_MIN_TAIL_BYTES: u64 = 16 * 1024;
        assert!(
            parquet_sizes
                .iter()
                .all(|&size| size > FOOTER_CACHE_MIN_TAIL_BYTES),
            "test precondition: parquet files must be larger than the footer cache's \
             minimum tail read, got {parquet_sizes:?}"
        );

        let operations = drain_recorded_object_store_operations(&mut operations).await;
        let has_prefetch_read = operations.iter().any(|op| {
            let is_prefetch = |range: &std::ops::Range<u64>| {
                range.end - range.start == METADATA_SIZE_HINT && parquet_sizes.contains(&range.end)
            };
            match op {
                RecordedObjectStoreOperation::GetRange(
                    RecordedPathKind::Data | RecordedPathKind::Other,
                    range,
                ) => is_prefetch(range),
                RecordedObjectStoreOperation::GetRanges(
                    RecordedPathKind::Data | RecordedPathKind::Other,
                    ranges,
                ) => ranges.iter().any(is_prefetch),
                _ => false,
            }
        });
        assert!(
            has_prefetch_read,
            "CDF scans must propagate datafusion.execution.parquet.metadata_size_hint to the \
             ParquetSource (https://github.com/delta-io/delta-rs/issues/4864); recorded operations: {operations:?}"
        );

        Ok(())
    }

    /// Version 1 deletes ids 2 and 3 of the only file with a deletion vector. Version 2 removes
    /// that file and version 3 re-adds it, both without change data files, as Spark does for a
    /// partition DELETE and a RESTORE, so their change rows are the eight live ids.
    #[tokio::test]
    async fn test_cdf_unpaired_actions_with_deletion_vector() -> TestResult {
        use delta_kernel::actions::deletion_vector_writer::{
            KernelDeletionVector, StreamingDeletionVectorWriter,
        };
        use parquet::arrow::ArrowWriter;
        use serde_json::json;

        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join("_delta_log"))?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let data_file = std::fs::File::create(dir.path().join("part-0.parquet"))?;
        let mut writer = ArrowWriter::try_new(data_file, Arc::clone(&schema), None)?;
        writer.write(&RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )?)?;
        writer.close()?;

        let dv_path = dir.path().join("dv.bin");
        let mut dv_file = std::fs::File::create(&dv_path)?;
        let mut dv_writer = StreamingDeletionVectorWriter::new(&mut dv_file);
        let mut dv = KernelDeletionVector::new();
        dv.add_deleted_row_indexes([2, 3]);
        let written = dv_writer.write_deletion_vector(dv)?;
        dv_writer.finalize()?;

        let file = json!({
            "path": "part-0.parquet",
            "partitionValues": {},
            "size": std::fs::metadata(dir.path().join("part-0.parquet"))?.len(),
            "modificationTime": 0,
            "dataChange": true,
        });
        let mut file_with_dv = file.clone();
        file_with_dv["deletionVector"] = json!({
            "storageType": "p",
            "pathOrInlineDv": Url::from_file_path(dv_path).unwrap().as_str(),
            "offset": written.offset,
            "sizeInBytes": written.size_in_bytes,
            "cardinality": 2,
        });
        let table_schema = json!({"type": "struct", "fields": [
            {"name": "id", "type": "integer", "nullable": false, "metadata": {}}
        ]});
        let commits = [
            vec![
                json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
                    "readerFeatures": ["deletionVectors"],
                    "writerFeatures": ["deletionVectors", "changeDataFeed"]}}),
                json!({"metaData": {"id": "5f4b3c8e-2d1a-4e6f-9b7c-0a1b2c3d4e5f",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": table_schema.to_string(), "partitionColumns": [],
                    "configuration": {"delta.enableChangeDataFeed": "true",
                        "delta.enableDeletionVectors": "true"}}}),
                json!({"add": file}),
            ],
            vec![json!({"add": file_with_dv}), json!({"remove": file})],
            vec![json!({"remove": file_with_dv})],
            vec![json!({"add": file_with_dv})],
        ];
        for (version, actions) in commits.iter().enumerate() {
            let commit_info = json!({"commitInfo": {"timestamp": version}});
            std::fs::write(
                dir.path().join(format!("_delta_log/{version:020}.json")),
                std::iter::once(&commit_info)
                    .chain(actions)
                    .map(serde_json::Value::to_string)
                    .join(
                        "
",
                    ),
            )?;
        }

        let table_uri = Url::from_directory_path(dir.path()).unwrap();
        let builder = DeltaTable::try_from_url(table_uri)
            .await?
            .scan_cdf()
            .with_starting_version(1);
        let ctx = SessionContext::new();
        ctx.register_table("cdf", Arc::new(DeltaCdfTableProvider::try_new(builder)?))?;
        let batches = ctx
            .sql("SELECT id, _change_type, _commit_version FROM cdf")
            .await?
            .collect()
            .await?;

        assert_batches_sorted_eq! {[
            "+----+--------------+-----------------+",
            "| id | _change_type | _commit_version |",
            "+----+--------------+-----------------+",
            "| 0  | delete       | 2               |",
            "| 0  | insert       | 3               |",
            "| 1  | delete       | 2               |",
            "| 1  | insert       | 3               |",
            "| 2  | delete       | 1               |",
            "| 3  | delete       | 1               |",
            "| 4  | delete       | 2               |",
            "| 4  | insert       | 3               |",
            "| 5  | delete       | 2               |",
            "| 5  | insert       | 3               |",
            "| 6  | delete       | 2               |",
            "| 6  | insert       | 3               |",
            "| 7  | delete       | 2               |",
            "| 7  | insert       | 3               |",
            "| 8  | delete       | 2               |",
            "| 8  | insert       | 3               |",
            "| 9  | delete       | 2               |",
            "| 9  | insert       | 3               |",
            "+----+--------------+-----------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_load_cdf_with_escaped_partition_values() -> TestResult {
        let delta_schema = TestSchemas::simple();
        let table: DeltaTable = DeltaTable::new_in_memory()
            .create()
            .with_columns(delta_schema.fields().cloned())
            .with_partition_columns(["modified"])
            .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
            .await?;

        let schema: Arc<Schema> = Arc::new(delta_schema.try_into_arrow()?);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("1"), Some("2"), Some("3")])),
                Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])),
                Arc::new(StringArray::from(vec![
                    Some("a b"),
                    Some("a b"),
                    Some("2024-01-01 12:00:00"),
                ])),
            ],
        )?;
        let table = table.write(vec![batch]).await?;
        let (table, _) = table.delete().with_predicate("value = 1").await?;

        let ctx = SessionContext::new();
        let cdf_scan = table
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await?;
        let mut batches = collect(cdf_scan, ctx.task_ctx()).await?;
        let _: Vec<_> = batches.iter_mut().map(|b| b.remove_column(5)).collect();

        assert_batches_sorted_eq! {[
            "+----+-------+---------------------+--------------+-----------------+",
            "| id | value | modified            | _change_type | _commit_version |",
            "+----+-------+---------------------+--------------+-----------------+",
            "| 1  | 1     | a b                 | delete       | 2               |",
            "| 1  | 1     | a b                 | insert       | 1               |",
            "| 2  | 2     | a b                 | insert       | 1               |",
            "| 3  | 3     | 2024-01-01 12:00:00 | insert       | 1               |",
            "+----+-------+---------------------+--------------+-----------------+",
        ], &batches }
        Ok(())
    }

    #[tokio::test]
    async fn test_reading_cdf_with_dv() -> TestResult {
        let ctx = SessionContext::new();
        let table_path = Path::new("../test/tests/data/cdf-table-with-cdc-and-dvs");
        let table_uri = Url::from_directory_path(std::fs::canonicalize(table_path)?).unwrap();
        let table = DeltaTable::try_from_url(table_uri.clone())
            .await?
            .scan_cdf()
            .with_starting_version(0)
            .build(&ctx.state(), None)
            .await?;

        let batches = collect(table.clone(), ctx.task_ctx()).await?;

        assert_batches_sorted_eq!(
            vec![
                "+----+--------------------+------------------+-----------------+-------------------------+",
                "| id | comment            | _change_type     | _commit_version | _commit_timestamp       |",
                "+----+--------------------+------------------+-----------------+-------------------------+",
                "| 0  | new                | insert           | 25              | 2024-12-13T06:09:03.075 |",
                "| 1  | after-large-delete | insert           | 25              | 2024-12-13T06:09:03.075 |",
                "| 1  | initial            | insert           | 0               | 2024-12-13T06:07:53.501 |",
                "| 1  | initial            | update_preimage  | 9               | 2024-12-13T06:08:23.703 |",
                "| 1  | update1            | delete           | 10              | 2024-12-13T06:08:26.693 |",
                "| 1  | update1            | update_postimage | 9               | 2024-12-13T06:08:23.703 |",
                "| 10 | merge1-insert      | insert           | 18              | 2024-12-13T06:08:46.555 |",
                "| 11 |                    | delete           | 22              | 2024-12-13T06:08:57.892 |",
                "| 11 |                    | update_postimage | 20              | 2024-12-13T06:08:49.795 |",
                "| 11 | merge1-insert      | insert           | 18              | 2024-12-13T06:08:46.555 |",
                "| 11 | merge1-insert      | update_preimage  | 20              | 2024-12-13T06:08:49.795 |",
                "| 12 | merge2-insert      | insert           | 22              | 2024-12-13T06:08:57.892 |",
                "| 2  |                    | insert           | 25              | 2024-12-13T06:09:03.075 |",
                "| 2  | insert1            | insert           | 1               | 2024-12-13T06:08:01.544 |",
                "| 2  | insert1            | update_preimage  | 9               | 2024-12-13T06:08:23.703 |",
                "| 2  | update1            | update_postimage | 9               | 2024-12-13T06:08:23.703 |",
                "| 2  | update1            | update_preimage  | 12              | 2024-12-13T06:08:30.100 |",
                "| 2  | update2            | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 2  | update2            | update_postimage | 12              | 2024-12-13T06:08:30.100 |",
                "| 3  | insert1-delete1    | delete           | 2               | 2024-12-13T06:08:07.275 |",
                "| 3  | insert1-delete1    | insert           | 1               | 2024-12-13T06:08:01.544 |",
                "| 3  | insert1-delete1    | insert           | 4               | 2024-12-13T06:08:10.377 |",
                "| 3  | insert1-delete1    | update_preimage  | 9               | 2024-12-13T06:08:23.703 |",
                "| 3  | update1            | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 3  | update1            | update_postimage | 9               | 2024-12-13T06:08:23.703 |",
                "| 4  | insert1-delete2    | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 4  | insert1-delete2    | delete           | 5               | 2024-12-13T06:08:13.550 |",
                "| 4  | insert1-delete2    | insert           | 1               | 2024-12-13T06:08:01.544 |",
                "| 4  | insert1-delete2    | insert           | 7               | 2024-12-13T06:08:17.886 |",
                "| 5  | insert1-delete2    | delete           | 5               | 2024-12-13T06:08:13.550 |",
                "| 5  | insert1-delete2    | insert           | 1               | 2024-12-13T06:08:01.544 |",
                "| 5  | insert2            | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 5  | insert2            | insert           | 8               | 2024-12-13T06:08:20.269 |",
                "| 6  | insert3            | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 6  | insert3            | insert           | 14              | 2024-12-13T06:08:32.490 |",
                "| 7  | insert3            | delete           | 16              | 2024-12-13T06:08:37.690 |",
                "| 7  | insert3            | insert           | 14              | 2024-12-13T06:08:32.490 |",
                "| 8  | insert4            | delete           | 16              | 2024-12-13T06:08:37.690 |",
                "| 8  | insert4            | insert           | 15              | 2024-12-13T06:08:34.587 |",
                "| 9  | insert4            | insert           | 15              | 2024-12-13T06:08:34.587 |",
                "| 9  | insert4            | update_preimage  | 18              | 2024-12-13T06:08:46.555 |",
                "| 9  | merge1-update      | delete           | 24              | 2024-12-13T06:09:00.735 |",
                "| 9  | merge1-update      | update_postimage | 18              | 2024-12-13T06:08:46.555 |",
                "+----+--------------------+------------------+-----------------+-------------------------+",
            ],
            &batches
        );

        Ok(())
    }

    /// Unit test for the `ChangeDataFileNotFound` error variant added for #3392.
    ///
    /// Validates that the error carries actionable context (version + path +
    /// retention guidance) in its Display message so a user hitting the raw
    /// object-store NotFound during CDF read gets guidance on which retention
    /// knob to adjust rather than a bare parquet error.
    #[test]
    fn test_change_data_file_not_found_error_message_has_actionable_context() {
        let err = DeltaTableError::ChangeDataFileNotFound {
            version: 1,
            path: "part-00000-abc-c000.snappy.parquet".to_string(),
            retention_guidance: "Current settings: deletedFileRetentionDuration=5s, \
                 logRetentionDuration=10s. To enable this CDF read, either (1) raise \
                 deletedFileRetentionDuration to match or exceed logRetentionDuration \
                 before the next VACUUM, or (2) start the CDF read at a later version \
                 whose data files are still within the deletedFileRetentionDuration window."
                .to_string(),
        };

        let msg = format!("{err}");

        // Message must name the version so the user knows which commit the
        // missing file was first referenced from.
        assert!(
            msg.contains("version 1"),
            "error must name the version, got: {msg}"
        );
        // Message must name the missing path.
        assert!(
            msg.contains("part-00000-abc-c000.snappy.parquet"),
            "error must name the missing path, got: {msg}"
        );
        // Message must point at VACUUM so the user knows the proximate cause.
        assert!(
            msg.contains("VACUUM"),
            "error must mention VACUUM, got: {msg}"
        );
        // Message must mention both retention knobs so the user knows what to tune.
        assert!(
            msg.contains("deletedFileRetentionDuration"),
            "error must mention deletedFileRetentionDuration, got: {msg}"
        );
        assert!(
            msg.contains("logRetentionDuration"),
            "error must mention logRetentionDuration, got: {msg}"
        );
    }
}
