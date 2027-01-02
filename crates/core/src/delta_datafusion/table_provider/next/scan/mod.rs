//! Kernel-based Delta table scanning with optimized query execution.
//!
//! This module provides efficient table scanning using Delta Kernel, integrating with
//! DataFusion's query engine. It supports:
//!
//! - **Physical scan execution** ([`DeltaScanExec`]) - Reads Parquet data files and applies
//!   Delta protocol transformations (column mapping, deletion vectors, partition values)
//! - **Metadata-only scans** ([`DeltaScanMetaExec`]) - Answers queries like `COUNT(*)`
//!   using file statistics without reading data files
//! - **Predicate pushdown** - Pushes filters to both kernel file skipping and Parquet readers
//!   for efficient data pruning
//! - **Multi-store support** - Handles files across different object stores in a single query
//!
//! The scan planning process in [`plan`] determines which files to read and how to apply
//! predicates, while execution plans handle the actual data reading and transformation.

use std::{
    collections::{HashSet, VecDeque},
    pin::Pin,
    sync::Arc,
};

use arrow::datatypes::UInt16Type;
use arrow_array::{
    ArrayRef, DictionaryArray, RecordBatch, StringArray, StringViewArray, UInt16Array,
};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaBuilder, SchemaRef};
use dashmap::DashMap;
use datafusion::{
    catalog::Session,
    common::{
        ColumnStatistics, HashMap, Result, ScalarValue, Statistics, ToDFSchema,
        internal_datafusion_err, plan_err, stats::Precision,
    },
    datasource::physical_plan::{
        ParquetSource,
        parquet::{CachedParquetFileReaderFactory, metadata::DFParquetMetadata},
        wrap_partition_type_in_dict, wrap_partition_value_in_dict,
    },
    error::DataFusionError,
    execution::{
        cache::{cache_manager::FileMetadataCache, default_cache::DefaultCache},
        object_store::ObjectStoreUrl,
    },
    physical_expr::{Partitioning, conjunction, expressions::Column},
    physical_plan::{
        ExecutionPlan, PhysicalExpr,
        coalesce_partitions::CoalescePartitionsExec,
        empty::EmptyExec,
        metrics::{ExecutionPlanMetricsSet, Gauge, MetricBuilder},
        union::UnionExec,
    },
    prelude::Expr,
};
use datafusion_datasource::{
    PartitionedFile, TableSchema, compute_all_files_statistics, file::FileSource,
    file_groups::FileGroup, file_scan_config::FileScanConfigBuilder, source::DataSourceExec,
};
use datafusion_physical_expr_adapter::{
    BatchAdapter, BatchAdapterFactory, PhysicalExprAdapterFactory,
};
use delta_kernel::{
    Engine, Expression, engine::arrow_data::ArrowEngineData, expressions::StructData,
    scan::ScanMetadata, table_features::TableFeature,
};
use deltalake_kernel_executor::io::storage::to_partitioned_file;
use deltalake_kernel_executor::query::scan::expr_adapter::{
    DeltaPhysicalExprAdapterFactory, relax_schema_nested_nullability,
};
use futures::{Stream, StreamExt as _, TryStreamExt as _, future::ready};
use itertools::Itertools as _;
use object_store::ObjectMeta;
use parquet::arrow::RowNumber;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use tracing::debug;
use url::Url;

pub use self::exec::DeltaScanExec;
use self::exec::DvExecutionState;
pub(crate) use self::exec_meta::DeltaScanMetaExec;
pub(crate) use self::plan::{KernelScanPlan, ProjectedScanContract, supports_filters_pushdown};
use self::replay::{ScanFileContext, ScanFileStream};
pub(crate) use self::runtime_filter::RuntimeFileFilter;
use self::runtime_filter::RuntimeScanFilePruner;
use super::{FileSelection, ResolvedFileSelection};
use crate::{
    DeltaTableError,
    delta_datafusion::{
        DeltaScanConfig,
        engine::{AsObjectStoreUrl as _, to_datafusion_scalar},
        file_id::wrap_file_id_value,
        table_provider::next::DeletionVectorSelection,
    },
    kernel::LogicalFileView,
};

mod exec;
mod exec_meta;
mod plan;
mod replay;
mod runtime_filter;

type ScanMetadataStream = Pin<Box<dyn Stream<Item = Result<ScanMetadata, DeltaTableError>> + Send>>;
type PublicFileIdMap = HashMap<String, String>;
type PhysicalFileIdentityMap = HashMap<String, PhysicalFileIdentity>;
const PHYSICAL_POSITION_COLUMN: &str = "__delta_rs_physical_position";

#[derive(Clone, Debug, PartialEq, Eq)]
struct PhysicalFileIdentity {
    object_store_url: ObjectStoreUrl,
    object_meta: ObjectMeta,
}

struct ReplayedScanFiles {
    files: Vec<ScanFileContext>,
    transforms: HashMap<String, Arc<Expression>>,
    dvs: HashMap<String, Vec<bool>>,
    public_file_ids: PublicFileIdMap,
    metrics: ExecutionPlanMetricsSet,
    /// The `count_files_scanned` metric in `metrics`
    files_scanned: Gauge,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execution_plan(
    config: &DeltaScanConfig,
    session: &dyn Session,
    scan_plan: KernelScanPlan,
    stream: ScanMetadataStream,
    engine: Arc<dyn Engine>,
    limit: Option<usize>,
    file_selection: Option<&ResolvedFileSelection>,
    runtime_filter: Option<&RuntimeFileFilter>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(selection) = file_selection
        && selection.active_file_ids.is_empty()
    {
        return Ok(Arc::new(EmptyExec::new(
            scan_plan.contract.result_schema.clone(),
        )));
    }

    let replayed = replay_files(
        Arc::clone(&engine),
        &scan_plan,
        config.clone(),
        stream,
        file_selection,
        limit,
    )
    .await?;

    let file_id_field = scan_plan.contract.file_id_field.clone();
    // A runtime filter only skips files of a Parquet scan.
    if scan_plan.is_metadata_only()
        && !scan_plan.contract.retain_row_index
        && runtime_filter.is_none()
    {
        let map_file = |(file_index, f): (usize, &ScanFileContext)| {
            Ok((
                compact_internal_file_id(file_index),
                match &f.stats.num_rows {
                    Precision::Exact(n) => *n,
                    _ => {
                        return plan_err!(
                            "Expected exact row counts in file: {}",
                            super::redact_url_for_error(&f.meta.location)
                        );
                    }
                },
            ))
        };

        let maybe_file_rows = replayed
            .files
            .iter()
            .enumerate()
            .map(map_file)
            .try_collect::<_, VecDeque<_>, _>();
        if let Ok(file_rows) = maybe_file_rows {
            let retain_file_id = scan_plan.contract.retain_file_id;
            let ReplayedScanFiles {
                transforms,
                dvs,
                public_file_ids,
                metrics,
                ..
            } = replayed;
            let exec = DeltaScanMetaExec::new(
                Arc::new(scan_plan),
                vec![file_rows],
                Arc::new(transforms),
                Arc::new(dvs.into_iter().collect()),
                Arc::new(public_file_ids),
                retain_file_id.then_some(file_id_field),
                metrics,
            );
            return Ok(Arc::new(exec) as _);
        }
    }

    let file_pruner = runtime_filter.map(|filter| {
        Arc::new(RuntimeScanFilePruner::new(
            Arc::clone(filter),
            scan_plan.snapshot.clone(),
            config.clone(),
            engine,
            &replayed.files,
            replayed.files_scanned.clone(),
            // The file id is the partition column after the Parquet file columns
            Column::new(
                scan_plan.contract.file_id_field.name(),
                scan_plan.parquet_read_schema.fields().len(),
            ),
        ))
    });

    get_data_scan_plan(session, scan_plan, replayed, limit, file_pruner).await
}

/// Load deletion-vector keep masks for the selected files.
///
/// Drain [`ScanFileStream`] to start the DV loading tasks, then collect their
/// results through [`ReceiverStreamBuilder::build`]. A successful collection
/// waits for all DV tasks to finish.
pub(super) async fn replay_deletion_vectors(
    engine: Arc<dyn Engine>,
    scan_plan: &KernelScanPlan,
    config: &DeltaScanConfig,
    stream: ScanMetadataStream,
    file_selection: Option<&ResolvedFileSelection>,
) -> Result<Vec<DeletionVectorSelection>> {
    let mut stream = ScanFileStream::new(
        engine,
        &scan_plan.scan,
        config.clone(),
        file_selection.map(|selection| &selection.active_file_ids),
        stream,
    );
    while stream.try_next().await?.is_some() {}

    let dv_stream = stream.dv_stream.build();
    // A DV task must return a keep mask.
    let dvs: DashMap<_, _> = dv_stream
        .and_then(|(url, dv, num_records, cardinality)| {
            ready(match dv {
                Some(keep_mask) => validate_dv_mask(&keep_mask, num_records, cardinality, &url)
                    .and_then(|()| normalize_dv_keep_mask_for_api(keep_mask, num_records, &url))
                    .map(|mask| (url.to_string(), mask))
                    .map_err(DeltaTableError::from),
                None => Err(DeltaTableError::generic(
                    "Invariant violation: DV task spawned for file without deletion vector",
                )),
            })
        })
        .try_collect()
        .await?;

    let mut vectors: Vec<_> = dvs
        .into_iter()
        .map(|(filepath, keep_mask)| DeletionVectorSelection {
            filepath,
            keep_mask,
        })
        .collect();
    vectors.sort_unstable_by(|left, right| left.filepath.cmp(&right.filepath));
    Ok(vectors)
}

pub(super) async fn resolve_file_selection(
    selection: &FileSelection,
    scan_plan: &KernelScanPlan,
    stream: ScanMetadataStream,
) -> Result<ResolvedFileSelection> {
    let requested_file_ids =
        resolve_input_file_ids_on_blocking_pool(selection, scan_plan.scan.table_root()).await?;
    if requested_file_ids.is_empty() {
        return Ok(ResolvedFileSelection::new(
            HashSet::new(),
            Vec::new(),
            selection.missing_file_policy,
        ));
    }

    let mut missing_file_ids = requested_file_ids;
    let selected_active_file_ids = collect_selected_active_file_ids(
        scan_plan.scan.table_root(),
        stream,
        &mut missing_file_ids,
    )
    .await?;
    let mut missing_file_ids: Vec<_> = missing_file_ids.into_iter().collect();
    missing_file_ids.sort_unstable();

    let resolved = ResolvedFileSelection::new(
        selected_active_file_ids,
        missing_file_ids,
        selection.missing_file_policy,
    );
    resolved.validate_missing()?;
    Ok(resolved)
}

async fn resolve_input_file_ids_on_blocking_pool(
    selection: &FileSelection,
    table_root: &Url,
) -> Result<HashSet<String>> {
    let selection = selection.clone();
    let table_root = table_root.clone();
    tokio::task::spawn_blocking(move || selection.resolve_input_file_ids(&table_root))
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?
        .map_err(DataFusionError::from)
}

async fn collect_selected_active_file_ids(
    table_root: &Url,
    stream: ScanMetadataStream,
    missing_file_ids: &mut HashSet<String>,
) -> Result<HashSet<String>> {
    let mut selected_active_file_ids = HashSet::new();
    for_each_selected_file(table_root, stream, |file_url| {
        let file_id = file_url.to_string();
        if missing_file_ids.remove(&file_id) {
            selected_active_file_ids.insert(file_id);
        }
        !missing_file_ids.is_empty()
    })
    .await?;
    Ok(selected_active_file_ids)
}

/// Call `f` with the URL of each file that a kernel scan selects, until `f` returns `false`.
async fn for_each_selected_file(
    table_root: &Url,
    mut stream: ScanMetadataStream,
    mut f: impl FnMut(Url) -> bool,
) -> Result<()> {
    while let Some(scan_data) = stream.try_next().await? {
        let (data, mut selection_vector) = scan_data.scan_files.into_parts();
        let batch: RecordBatch = ArrowEngineData::try_from_engine_data(data)
            .map_err(DeltaTableError::from)?
            .into();
        // Delta Kernel may return a short selection vector. Missing entries are selected.
        selection_vector.resize(batch.num_rows(), true);

        for (idx, selected) in selection_vector.into_iter().enumerate() {
            if selected {
                let file_url = replay::parse_path(
                    table_root,
                    LogicalFileView::new(batch.clone(), idx).path_raw(),
                )?;
                if !f(file_url) {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

async fn replay_files(
    engine: Arc<dyn Engine>,
    scan_plan: &KernelScanPlan,
    scan_config: DeltaScanConfig,
    mut metadata_stream: ScanMetadataStream,
    file_selection: Option<&ResolvedFileSelection>,
    limit: Option<usize>,
) -> Result<ReplayedScanFiles> {
    let mut stream = ScanFileStream::new(
        engine,
        &scan_plan.scan,
        scan_config,
        file_selection.map(|selection| &selection.active_file_ids),
        &mut metadata_stream,
    );
    let mut files = Vec::new();
    // DataFusion passes a limit only if every filter is `Exact`, so all live rows count towards it.
    let mut remaining = limit;
    while remaining != Some(0)
        && let Some(batch) = stream.try_next().await?
    {
        for file in batch {
            // The deletion vectors of this batch are already loading, and each one needs its file.
            if remaining != Some(0) || file.deleted_rows.is_some() {
                let num_rows = file.stats.num_rows.get_value().copied().unwrap_or(0);
                let live_rows = num_rows.saturating_sub(file.deleted_rows.unwrap_or(0) as usize);
                remaining = remaining.map(|rows| rows.saturating_sub(live_rows));
                files.push(file);
            }
        }
    }

    let mut public_file_ids = PublicFileIdMap::default();
    if scan_plan.contract.retain_file_id {
        for (file_index, file) in files.iter().enumerate() {
            public_file_ids.insert(
                compact_internal_file_id(file_index),
                file.meta.location.to_string(),
            );
        }
    }

    // Intern equivalent transforms so files that share partition / column-mapping
    // behavior reuse one Expression allocation (#4523).
    let transforms = intern_scan_transforms(&mut files);

    let dv_stream = stream.dv_stream.build();
    // Stop the log replay, its task can hold a thread that loading the deletion vectors needs.
    drop(metadata_stream);
    let dvs_by_url: HashMap<_, _> = dv_stream
        .try_filter_map(|(url, dv, num_records, cardinality)| {
            ready(match dv {
                Some(mask) => validate_dv_mask(&mask, num_records, cardinality, &url)
                    .map(|()| Some((url.to_string(), mask)))
                    .map_err(DeltaTableError::from),
                None => Err(DeltaTableError::generic(
                    "Invariant violation: DV task returned no selection vector",
                )),
            })
        })
        .try_collect()
        .await?;
    let dvs = remap_deletion_vectors_to_internal_file_ids(&files, dvs_by_url)?;

    let metrics = ExecutionPlanMetricsSet::new();
    // A gauge, because a runtime filter can skip planned files.
    let files_scanned = MetricBuilder::new(&metrics).global_gauge("count_files_scanned");
    files_scanned.add(files.len());

    Ok(ReplayedScanFiles {
        files,
        transforms,
        dvs,
        public_file_ids,
        metrics,
        files_scanned,
    })
}

fn validate_dv_mask(
    mask: &[bool],
    num_records: Option<u64>,
    cardinality: i64,
    file_url: &Url,
) -> Result<()> {
    let deleted = u64::try_from(cardinality).map_err(|_| {
        DataFusionError::Plan(format!(
            "Negative deletion vector cardinality for file: {}",
            super::redact_url_for_error(file_url)
        ))
    })?;
    let actual = mask.iter().filter(|keep| !**keep).count() as u64;
    if deleted != actual
        || num_records.is_some_and(|count| deleted > count || mask.len() as u64 > count)
    {
        return plan_err!(
            "Deletion vector cardinality or mask exceeds physical row count for file: {}",
            super::redact_url_for_error(file_url)
        );
    }
    Ok(())
}

/// Pad a DV keep mask to `numRecords` for `deletion_vectors()`.
///
/// Kernel stops the mask at the highest deleted row. Fill trailing entries with `true`.
/// Return an error when `numRecords` is missing or shorter than the mask.
///
/// Scan execution uses physical positions without padding.
fn normalize_dv_keep_mask_for_api(
    mut mask: Vec<bool>,
    num_records: Option<u64>,
    file_url: &Url,
) -> Result<Vec<bool>> {
    let redacted_url = super::redact_url_for_error(file_url);
    let Some(num_records) = num_records else {
        return plan_err!(
            "Missing numRecords for file with deletion vector: {}",
            redacted_url
        );
    };
    let num_records = usize::try_from(num_records).map_err(|_| {
        DataFusionError::Execution(format!(
            "numRecords does not fit usize for file with deletion vector: {redacted_url}"
        ))
    })?;
    if mask.len() > num_records {
        return plan_err!(
            "Deletion vector mask length {} exceeds numRecords {} for file: {}",
            mask.len(),
            num_records,
            redacted_url
        );
    }
    mask.resize(num_records, true);
    Ok(mask)
}

fn validate_dv_parquet_metadata(
    metadata: &ParquetMetaData,
    log_count: Option<u64>,
    mask_len: usize,
    id: &str,
    file_id_name: &str,
) -> Result<u64> {
    let count = u64::try_from(metadata.file_metadata().num_rows()).map_err(|_| {
        DataFusionError::Plan(format!("negative Parquet row count for file id '{id}'"))
    })?;
    if count > i64::MAX as u64 || log_count.is_some_and(|n| n != count) {
        return plan_err!("Parquet and Delta physical row counts disagree for file id '{id}'");
    }
    let mut total = 0_u64;
    for (group_index, group) in metadata.row_groups().iter().enumerate() {
        let Ok(expected) = i32::try_from(group_index) else {
            return plan_err!(
                "Parquet row-group index {group_index} exceeds i32 for file id '{id}'"
            );
        };
        if group.ordinal() != Some(expected) {
            return plan_err!(
                "Parquet row-group ordinal is missing or inconsistent for file id '{id}'"
            );
        }
        let rows = u64::try_from(group.num_rows()).map_err(|_| {
            DataFusionError::Plan(format!(
                "negative Parquet row-group count for file id '{id}'"
            ))
        })?;
        total = total.checked_add(rows).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Parquet row-group count overflow for file id '{id}'"
            ))
        })?;
    }
    if total != count {
        return plan_err!("Parquet row groups disagree with footer count for file id '{id}'");
    }
    if metadata
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .any(|field| field.name() == PHYSICAL_POSITION_COLUMN || field.name() == file_id_name)
    {
        return plan_err!(
            "Parquet field collides with an internal DV scan column for file id '{id}'"
        );
    }
    if mask_len as u64 > count {
        return plan_err!("Deletion vector mask exceeds Parquet row count for file id '{id}'");
    }
    Ok(count)
}

async fn get_data_scan_plan(
    session: &dyn Session,
    scan_plan: KernelScanPlan,
    replayed: ReplayedScanFiles,
    limit: Option<usize>,
    file_pruner: Option<Arc<RuntimeScanFilePruner>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let ReplayedScanFiles {
        files,
        transforms,
        dvs,
        public_file_ids,
        metrics,
        ..
    } = replayed;
    let has_deletion_vectors = !dvs.is_empty();
    let mut partition_stats = HashMap::new();
    let log_counts: Vec<_> = files.iter().map(|file| file.num_records).collect();

    // Convert files into DataFusion `PartitionedFile`s grouped by object store.
    // Create one `DataSourceExec` plan for each store.
    // Add a compact scan file id as a partition value for file correlation.
    // The exec maps that id back to the public file path only when the file column is projected.
    let to_store_file = |(file_index, f): (usize, ScanFileContext)| {
        if let Some(part_stata) = &f.partitions {
            update_partition_stats(part_stata, &f.stats, &mut partition_stats)?;
        }
        let mut partitioned_file = to_partitioned_file(&f.meta)?;
        let file_value = wrap_file_id_value(compact_internal_file_id(file_index));
        // NOTE: `PartitionedFile::with_statistics` appends exact stats for partition columns based
        // on `partition_values`, so partition values must be set first.
        partitioned_file.partition_values = vec![file_value.clone()];
        if f.stats.column_statistics.is_empty() {
            // No predicate to prune on (#4522): keep only num_rows/total_byte_size, no
            // per-file column vector. Assign directly so `with_statistics` doesn't add a
            // partition-column entry; table-level column stats are rebuilt below.
            partitioned_file.statistics = Some(Arc::new(f.stats));
        } else {
            // Avoid doubling the stats Vec when `with_statistics` appends partition entries.
            let mut stats = f.stats;
            stats
                .column_statistics
                .reserve_exact(partitioned_file.partition_values.len());
            partitioned_file = partitioned_file.with_statistics(Arc::new(stats));
        }
        Ok::<_, DataFusionError>((f.meta.location.as_object_store_url(), partitioned_file))
    };

    let partitioned_files = files
        .into_iter()
        .enumerate()
        .map(to_store_file)
        .try_collect::<_, Vec<_>, _>()?;

    let mut dv_metadata_caches: HashMap<ObjectStoreUrl, Arc<FileMetadataCache>> = HashMap::new();
    let mut uses_dv_cache = vec![false; partitioned_files.len()];

    let dv_state = if has_deletion_vectors {
        let file_id_name = scan_plan.contract.file_id_field.name();
        if file_id_name == PHYSICAL_POSITION_COLUMN
            || scan_plan
                .parquet_read_schema
                .field_with_name(PHYSICAL_POSITION_COLUMN)
                .is_ok()
        {
            return plan_err!("physical position column conflicts with the scan schema");
        }
        let mut masks = dvs;
        let mut entries = HashMap::new();
        let mut identities = PhysicalFileIdentityMap::new();
        let mut footer_tasks = Vec::new();
        for (index, (store_url, file)) in partitioned_files.iter().enumerate() {
            let id = compact_internal_file_id(index);
            let mask = masks.remove(&id);
            if let Some(mask) = mask {
                uses_dv_cache[index] = true;
                dv_metadata_caches
                    .entry(store_url.clone())
                    .or_insert_with(|| Arc::new(DefaultCache::new(usize::MAX)));
                footer_tasks.push((
                    id.clone(),
                    store_url.clone(),
                    file.object_meta.clone(),
                    log_counts[index],
                    mask,
                ));
            } else {
                entries.insert(
                    id.clone(),
                    exec::DeletionVectorEntry {
                        keep_mask: None,
                        row_count: None,
                    },
                );
            }
            identities.insert(
                id,
                PhysicalFileIdentity {
                    object_store_url: store_url.clone(),
                    object_meta: file.object_meta.clone(),
                },
            );
        }
        if !masks.is_empty() {
            return plan_err!("Deletion vector was loaded for an unselected file");
        }
        let loaded = futures::stream::iter(footer_tasks)
            .map(|(id, store_url, object_meta, log_count, mask)| {
                let cache = Arc::clone(
                    dv_metadata_caches
                        .get(&store_url)
                        .expect("selected store must have a scan-local metadata cache"),
                );
                async move {
                    let store = session.runtime_env().object_store(&store_url)?;
                    let metadata = DFParquetMetadata::new(store.as_ref(), &object_meta)
                        .with_file_metadata_cache(Some(cache))
                        .with_page_index_policy(Some(PageIndexPolicy::Skip))
                        .fetch_metadata()
                        .await?;
                    let count = validate_dv_parquet_metadata(
                        &metadata,
                        log_count,
                        mask.len(),
                        &id,
                        file_id_name,
                    )?;
                    Ok::<_, DataFusionError>((
                        id,
                        exec::DeletionVectorEntry {
                            keep_mask: Some(mask),
                            row_count: Some(count),
                        },
                    ))
                }
            })
            .buffer_unordered(8)
            .try_collect::<Vec<_>>()
            .await?;
        entries.extend(loaded);
        DvExecutionState::Physical {
            entries: Arc::new(entries),
            physical_file_identities: Arc::new(identities),
        }
    } else {
        DvExecutionState::NotPresent
    };

    let files_by_store = partitioned_files
        .into_iter()
        .zip(uses_dv_cache)
        .map(|((store, file), uses_dv_cache)| ((store, uses_dv_cache), file))
        .into_group_map()
        .into_iter()
        .map(|((store, uses_dv_cache), files)| {
            let cache = uses_dv_cache.then(|| {
                dv_metadata_caches
                    .get(&store)
                    .expect("DV store must have a scan-local metadata cache")
                    .clone()
            });
            (store, files, has_deletion_vectors, cache)
        });

    // TODO(roeap); not sure exactly how row tracking is implemented in kernel right now
    // so leaving predicate as None for now until we are sure this is safe to do.
    let table_config = scan_plan.table_configuration();
    let predicate = if table_config.is_feature_enabled(&TableFeature::RowTracking) {
        None
    } else {
        scan_plan.parquet_predicate.as_ref()
    };
    let file_id_field = scan_plan.contract.file_id_field.clone();
    let pq_plan = get_read_plan(
        session,
        files_by_store,
        &scan_plan.parquet_read_schema,
        &scan_plan.parquet_predicate_schema,
        limit,
        &file_id_field,
        predicate,
        file_pruner.as_ref().map(|pruner| pruner.predicate()),
    )
    .await?;
    let pq_plan = if has_deletion_vectors && pq_plan.properties().partitioning.partition_count() > 1
    {
        Arc::new(CoalescePartitionsExec::new(pq_plan)) as Arc<dyn ExecutionPlan>
    } else {
        pq_plan
    };

    let transforms = Arc::new(transforms);
    let public_file_ids = Arc::new(public_file_ids);
    let exec = DeltaScanExec::new(
        Arc::new(scan_plan),
        pq_plan,
        Arc::clone(&transforms),
        dv_state,
        Arc::clone(&public_file_ids),
        partition_stats,
        metrics,
    )
    .with_file_pruner(file_pruner);

    Ok(Arc::new(exec))
}

fn update_partition_stats(
    data: &StructData,
    stats: &Statistics,
    part_stats: &mut HashMap<String, ColumnStatistics>,
) -> Result<()> {
    for (field, stat) in data.fields().zip(data.values().iter()) {
        let (null_count, value) = if stat.is_null() {
            (stats.num_rows, Precision::Absent)
        } else {
            (
                Precision::Exact(0),
                Precision::Exact(to_datafusion_scalar(stat).map_err(|e| {
                    DataFusionError::External(Box::new(e)).context(format!(
                        "failure during planning, when translating the partition value of column '{}'",
                        field.name()
                    ))
                })?),
            )
        };
        if let Some(part_stat) = part_stats.get_mut(field.name()) {
            part_stat.null_count = part_stat.null_count.add(&null_count);
            part_stat.min_value = part_stat.min_value.min(&value);
            part_stat.max_value = part_stat.max_value.max(&value);
        } else {
            part_stats.insert(
                field.name().clone(),
                ColumnStatistics {
                    null_count,
                    min_value: value.clone(),
                    max_value: value,
                    distinct_count: Precision::Absent,
                    sum_value: Precision::Absent,
                    byte_size: Precision::Absent,
                },
            );
        }
    }

    Ok(())
}

type FilesByStore = (
    ObjectStoreUrl,
    Vec<PartitionedFile>,
    bool,
    Option<Arc<FileMetadataCache>>,
);

/// Deduplicate equivalent per-file transforms by their materialized value.
///
/// Partitioned scans historically retained one [`Expression`] tree per file even when
/// many files shared the same partition values and column-mapping transform. Interning
/// keeps the compact file-id → transform map but shares the underlying allocations.
fn intern_scan_transforms(files: &mut [ScanFileContext]) -> HashMap<String, Arc<Expression>> {
    let mut interned = InternedTransforms::new();
    let mut transforms = HashMap::with_capacity(files.len());
    for (file_index, file) in files.iter_mut().enumerate() {
        let Some(transform) = file.transform.take() else {
            continue;
        };
        let shared = interned.intern(transform);
        transforms.insert(compact_internal_file_id(file_index), shared);
    }
    transforms
}

/// The transforms a scan has already shared, keyed by a hash of their serialized form.
///
/// Transforms are matched on that serialized form rather than on [`Expression`]'s `==`,
/// which compares floating-point literals by value: `-0.0` and `0.0` are equal there,
/// while Arrow keeps the sign bit, so sharing on `==` would materialize one file's
/// literal in another file's rows.
///
/// Keys are hashed so a scan compares each transform only with the transforms in one
/// bucket instead of with every transform seen before it, which matters for a table whose
/// files all have a different partition value. A hash match is confirmed by comparing
/// the serialized forms, so a collision cannot share two different transforms.
#[derive(Default)]
struct InternedTransforms {
    by_hash: HashMap<u64, Vec<Arc<Expression>>>,
}

impl InternedTransforms {
    fn new() -> Self {
        Self::default()
    }

    /// Return the already interned transform with the same materialized value as
    /// `transform`, recording `transform` when there is none.
    fn intern(&mut self, transform: Arc<Expression>) -> Arc<Expression> {
        // A transform whose form cannot be serialized has no comparable key, so it keeps
        // its own tree rather than being shared with anything.
        let Ok(key) = serde_json::to_string(transform.as_ref()) else {
            return transform;
        };
        // serde_json writes `inf`, `-inf` and `NaN` as `null`, so a key holding a
        // non-finite float literal no longer identifies its value: `Double(inf)` and
        // `Double(NaN)` would both become `{"Double":null}`. Such a transform keeps its own
        // tree; this only costs a missed share, never a wrong one.
        if key_has_non_finite_float(&key) {
            return transform;
        }
        let candidates = self.by_hash.entry(transform_key_hash(&key)).or_default();
        for candidate in candidates.iter() {
            if serde_json::to_string(candidate.as_ref()).is_ok_and(|seen| seen == key) {
                return Arc::clone(candidate);
            }
        }
        candidates.push(Arc::clone(&transform));
        transform
    }
}

/// Whether a transform's serialized form lost a non-finite float literal.
///
/// A finite `Float`/`Double` scalar always serializes as a number, so a `null` in their
/// place can only come from `inf`, `-inf` or `NaN`.
fn key_has_non_finite_float(key: &str) -> bool {
    key.contains(r#""Double":null"#) || key.contains(r#""Float":null"#)
}

fn transform_key_hash(key: &str) -> u64 {
    use std::hash::{Hash, Hasher};

    // A fixed hasher, so equal keys always land in the same bucket.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

fn compact_internal_file_id(file_index: usize) -> String {
    file_index.to_string()
}

/// The file index of an id from [`compact_internal_file_id`].
fn internal_file_index(file_id: &str) -> Option<usize> {
    file_id.parse().ok()
}

fn remap_deletion_vectors_to_internal_file_ids(
    files: &[ScanFileContext],
    mut dvs_by_url: HashMap<String, Vec<bool>>,
) -> Result<HashMap<String, Vec<bool>>> {
    let mut dvs = HashMap::new();
    for (file_index, file) in files.iter().enumerate() {
        if dvs_by_url.is_empty() {
            break;
        }
        if let Some(dv) = dvs_by_url.remove(file.meta.location.as_str()) {
            dvs.insert(compact_internal_file_id(file_index), dv);
        }
    }
    if let Some(file_url) = dvs_by_url.keys().next() {
        let redacted_url = Url::parse(file_url)
            .map(|url| super::redact_url_for_error(&url))
            .unwrap_or_else(|_| file_url.clone());
        return Err(internal_datafusion_err!(
            "missing internal file id mapping for file with deletion vector: {redacted_url}"
        ));
    }
    Ok(dvs)
}

fn public_file_id<'a>(
    public_file_ids: &'a PublicFileIdMap,
    internal_file_id: &str,
) -> Result<&'a str> {
    public_file_ids
        .get(internal_file_id)
        .map(String::as_str)
        .ok_or_else(|| {
            internal_datafusion_err!(
                "missing public file id mapping for internal file id '{internal_file_id}'"
            )
        })
}

fn file_id_array_for_value(
    file_id_field: &FieldRef,
    file_id: &str,
    row_count: usize,
) -> Result<ArrayRef> {
    let keys = UInt16Array::from(vec![0u16; row_count]);
    let values: ArrayRef = match file_id_field.data_type() {
        DataType::Dictionary(_, value_type) if value_type.as_ref() == &DataType::Utf8View => {
            if row_count == 0 {
                Arc::new(StringViewArray::from_iter_values(std::iter::empty::<&str>()))
            } else {
                Arc::new(StringViewArray::from_iter_values([file_id]))
            }
        }
        _ => {
            if row_count == 0 {
                Arc::new(StringArray::from(Vec::<Option<&str>>::new()))
            } else {
                Arc::new(StringArray::from(vec![Some(file_id)]))
            }
        }
    };

    let file_id_array: DictionaryArray<UInt16Type> = DictionaryArray::try_new(keys, values)?;
    Ok(Arc::new(file_id_array))
}

/// Maximum number of distinct values representable by DataFusion's default partition dictionary
/// encoding (`Dictionary<UInt16, _>`).
const MAX_PARTITION_DICT_CARDINALITY: usize = (u16::MAX as usize) + 1;

fn partitioned_files_to_file_groups(
    files: impl IntoIterator<Item = PartitionedFile>,
    target_partitions: usize,
) -> Vec<FileGroup> {
    partitioned_files_to_file_groups_with_limit(
        files,
        target_partitions,
        MAX_PARTITION_DICT_CARDINALITY,
    )
}

fn partitioned_files_to_file_groups_with_limit(
    files: impl IntoIterator<Item = PartitionedFile>,
    target_partitions: usize,
    max_files_per_group: usize,
) -> Vec<FileGroup> {
    // Each `PartitionedFile` is assigned to exactly one file group. DeltaScanStream stores
    // row ordinal counters per execution partition. Whole file ownership is required for
    // scan row ordinals, so files are distributed round robin rather than range split.
    //
    // The group count drives scan parallelism: one group is one execution partition, and
    // files within a group are read sequentially. A single group serializes every file
    // fetch, which is ruinous on remote stores with many small files. DataFusion's own
    // repartitioning does not help here: it declines below repartition_file_min_size and
    // would split files across streams, which row ordinals forbid.
    //
    // Partition values are dictionary encoded using a UInt16 key (DataFusion's default
    // `wrap_partition_type_in_dict`). Keep file groups small enough that the file-id partition
    // dictionary doesn't exceed the key space (one distinct value per file).
    let files = files.into_iter().collect_vec();
    if files.is_empty() {
        return Vec::new();
    }
    let group_count = target_partitions
        .max(1)
        .max(files.len().div_ceil(max_files_per_group))
        .min(files.len());
    let mut file_groups = vec![Vec::new(); group_count];
    for (index, file) in files.into_iter().enumerate() {
        file_groups[index % group_count].push(file);
    }
    let file_groups = file_groups.into_iter().map(FileGroup::new).collect_vec();

    #[cfg(debug_assertions)]
    {
        let mut owner_by_path = HashMap::new();
        for (partition, group) in file_groups.iter().enumerate() {
            for file in group.iter() {
                let path = file.object_meta.location.to_string();
                if let Some(previous_partition) = owner_by_path.insert(path.clone(), partition) {
                    debug_assert_eq!(
                        previous_partition, partition,
                        "file {path} was assigned to multiple scan partitions; row indexes require whole file ownership"
                    );
                }
            }
        }
    }

    file_groups
}

#[allow(clippy::too_many_arguments)]
async fn get_read_plan(
    state: &dyn Session,
    files_by_store: impl IntoIterator<Item = FilesByStore>,
    // Schema of physical file columns to read from Parquet (no Delta partitions, no file-id).
    //
    // This is also the schema used for Parquet pruning/pushdown. It may include view types
    // (e.g. Utf8View/BinaryView) depending on `DeltaScanConfig`.
    parquet_read_schema: &SchemaRef,
    // Predicate binding schema used to bind Parquet predicates, including the synthetic file id
    // column when the provider exposes it.
    parquet_predicate_schema: &SchemaRef,
    limit: Option<usize>,
    file_id_field: &FieldRef,
    predicate: Option<&Expr>,
    // Skips the files that the runtime file filter does not keep, see `RuntimeScanFilePruner`.
    // `predicate` is not set when the table has deletion vectors, because it can remove single
    // rows, and the deletion vector of a file must see all rows of that file. This predicate is
    // always set, because it keeps or removes a file with all its rows.
    file_predicate: Option<Arc<dyn PhysicalExpr>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut plans = Vec::new();

    // Relax nested-field nullability on the schema handed to the parquet source:
    // Delta's `nullable = false` is a write-time invariant, and Spark-written files
    // may mark nested fields optional. The logical schema is restored above the
    // parquet scan by DeltaScanExec's transforms.
    let parquet_read_schema = Arc::new(relax_schema_nested_nullability(parquet_read_schema));
    let parquet_read_schema = &parquet_read_schema;

    let pq_options = crate::datafile::ReaderProperties::default().to_table_parquet_options(state);
    let metadata_size_hint = pq_options.global.metadata_size_hint;

    let mut full_read_schema = SchemaBuilder::from(parquet_read_schema.as_ref().clone());
    full_read_schema.push(file_id_field.as_ref().clone().with_nullable(true));
    let full_read_schema = Arc::new(full_read_schema.finish());
    let parquet_predicate_df_schema = parquet_predicate_schema.clone().to_dfschema()?;
    let adapter_factory = Arc::new(DeltaPhysicalExprAdapterFactory);

    for (store_url, files, has_deletion_vectors, scan_cache) in files_by_store.into_iter() {
        let store = state.runtime_env().object_store(&store_url)?;
        let metadata_cache = scan_cache
            .unwrap_or_else(|| state.runtime_env().cache_manager.get_file_metadata_cache());
        let reader_factory = Arc::new(CachedParquetFileReaderFactory::new(store, metadata_cache));

        // NOTE: In the "next" provider, DataFusion's Parquet scan partition fields are file-id
        // only. Delta partition columns/values are injected via kernel transforms and handled
        // above Parquet, so they are not part of the Parquet partition schema here.
        let builder = TableSchema::builder(parquet_read_schema.clone())
            .with_table_partition_cols(vec![file_id_field.clone()]);
        let table_schema = if has_deletion_vectors {
            builder
                .with_virtual_columns(vec![Arc::new(
                    Field::new(PHYSICAL_POSITION_COLUMN, DataType::Int64, true)
                        .with_extension_type(RowNumber),
                )])
                .build()
        } else {
            builder.build()
        };
        let full_table_schema = table_schema.table_schema().clone();
        let mut file_source = ParquetSource::new(table_schema)
            .with_table_parquet_options(pq_options.clone())
            .with_parquet_file_reader_factory(reader_factory);
        if let Some(hint) = metadata_size_hint {
            file_source = file_source.with_metadata_size_hint(hint);
        }

        // TODO(roeap); we might be able to also push selection vectors into the read plan
        // by creating parquet access plans. However we need to make sure this does not
        // interfere with other delta features like row ids.
        if !has_deletion_vectors && let Some(pred) = predicate {
            match state.create_physical_expr(pred.clone(), &parquet_predicate_df_schema) {
                Ok(physical) => match adapter_factory
                    .create(parquet_predicate_schema.clone(), full_read_schema.clone())
                {
                    Ok(adapter) => match adapter.rewrite(physical) {
                        Ok(rewritten) => {
                            file_source = file_source
                                .with_predicate(rewritten)
                                .with_pushdown_filters(true);
                        }
                        Err(err) => {
                            debug!(
                                predicate = ?pred,
                                schema = ?parquet_predicate_schema,
                                error = %err,
                                "Skipping parquet predicate pushdown because predicate adaptation to the read schema failed"
                            );
                        }
                    },
                    Err(err) => {
                        debug!(
                            predicate = ?pred,
                            schema = ?parquet_predicate_schema,
                            error = %err,
                            "Skipping parquet predicate pushdown because predicate adapter creation failed"
                        );
                    }
                },
                Err(err) => {
                    debug!(
                        predicate = ?pred,
                        schema = ?parquet_predicate_schema,
                        error = %err,
                        "Skipping parquet predicate pushdown because predicate binding failed"
                    );
                }
            }
        }

        if let Some(file_predicate) = &file_predicate {
            let predicate = match file_source.filter() {
                Some(predicate) => conjunction([predicate, Arc::clone(file_predicate)]),
                None => Arc::clone(file_predicate),
            };
            file_source = file_source.with_predicate(predicate);
        }

        let file_groups =
            partitioned_files_to_file_groups(files, state.config().target_partitions());
        let full_table_width = full_table_schema.fields().len();
        // A limit can drop rows of the planned files, so their row count is not exact then.
        let (file_groups, mut statistics) =
            compute_all_files_statistics(file_groups, full_table_schema, true, limit.is_some())?;

        // Per-file column stats are omitted when there's no predicate (#4522); the merged
        // stat then has an empty column vector. Rebuild it as all-unknown full width so the
        // file source and `map_statistics` see the expected column count.
        if statistics.column_statistics.is_empty() && full_table_width > 0 {
            statistics.column_statistics = vec![ColumnStatistics::new_unknown(); full_table_width];
        }

        let file_group_count = file_groups.len();
        let builder = FileScanConfigBuilder::new(store_url, Arc::new(file_source))
            .with_file_groups(file_groups)
            .with_statistics(statistics)
            .with_limit(if has_deletion_vectors { None } else { limit })
            .with_expr_adapter(Some(adapter_factory.clone() as _));
        let builder = if has_deletion_vectors {
            builder
                .with_output_partitioning(Some(Partitioning::UnknownPartitioning(file_group_count)))
        } else {
            builder
        };
        let config = builder.build();

        plans.push(DataSourceExec::from_data_source(config) as Arc<dyn ExecutionPlan>);
    }

    Ok(match plans.len() {
        0 => Arc::new(EmptyExec::new(full_read_schema.clone())),
        1 => plans.remove(0),
        _ => UnionExec::try_new(plans)?,
    })
}

// Small helper to reuse some code between exec and exec_meta
// `batch` must hold one file's rows: partition values are read from the first row.
fn finalize_transformed_batch(
    batch: RecordBatch,
    scan_plan: &KernelScanPlan,
    file_id_col: Option<(ArrayRef, FieldRef)>,
    schema_adapter: &mut SchemaAdapter,
) -> Result<RecordBatch> {
    let result = if let Some(projection) = scan_plan.contract.result_projection.as_ref() {
        batch.project(projection)?
    } else {
        batch
    };
    // NOTE: most data is read properly typed already, however columns added via
    // literals in the transformations may need to be cast to the physical expected type.
    let result = if result.schema_ref().eq(&scan_plan.contract.result_schema) {
        result
    } else {
        // One value per file: wrap it once instead of casting every row.
        let partition_columns = scan_plan.snapshot.metadata().partition_columns();
        let mut fields = result.schema_ref().fields().to_vec();
        let mut columns = result.columns().to_vec();
        let mut wrapped = false;
        for (field, column) in fields.iter_mut().zip(columns.iter_mut()) {
            if !column.is_empty()
                && partition_columns.contains(field.name())
                && let Some((_, target)) =
                    scan_plan.contract.result_schema.fields().find(field.name())
                && target.data_type() == &wrap_partition_type_in_dict(column.data_type().clone())
            {
                let value = ScalarValue::try_from_array(column, 0)?;
                *column = wrap_partition_value_in_dict(value).to_array_of_size(column.len())?;
                *field = Arc::clone(target);
                wrapped = true;
            }
        }
        let result = if wrapped {
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?
        } else {
            result
        };
        let adapted = schema_adapter.adapt(result)?;
        if adapted.schema_ref().eq(&scan_plan.contract.result_schema) {
            adapted
        } else {
            // The batch adapter targets a nullability-relaxed schema (see
            // `expr_adapter`). Restamp to the strict logical schema; this
            // validates actual data nulls rather than declared nullability.
            crate::kernel::cast_record_batch(
                &adapted,
                scan_plan.contract.result_schema.clone(),
                false,
                false,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        }
    };
    if let Some((arr, field)) = file_id_col {
        let arr = if arr.data_type() != field.data_type() {
            let options = CastOptions {
                safe: true,
                ..Default::default()
            };
            cast_with_options(arr.as_ref(), field.data_type(), &options)?
        } else {
            arr
        };
        let mut columns = result.columns().to_vec();
        columns.push(arr);
        let mut fields = result.schema().fields().to_vec();
        fields.push(field);
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns,
        )?)
    } else {
        Ok(result)
    }
}

/// Caches a [`BatchAdapter`] for the most recently seen source schema, avoiding
/// repeated expression-tree construction when consecutive batches share the same
/// physical schema (the common case within a single file).
struct SchemaAdapter {
    factory: BatchAdapterFactory,
    /// Single-entry cache: the source schema for the currently cached adapter.
    cached_source: Option<SchemaRef>,
    cached_adapter: Option<BatchAdapter>,
}

impl SchemaAdapter {
    fn new(target_schema: SchemaRef) -> Self {
        Self {
            factory: BatchAdapterFactory::new(target_schema)
                .with_adapter_factory(Arc::new(DeltaPhysicalExprAdapterFactory)),
            cached_source: None,
            cached_adapter: None,
        }
    }

    /// Adapt the batch to the target schema, using a cached adapter when the
    /// source schema matches the previous call.
    fn adapt(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let source_schema = batch.schema();
        let can_reuse = matches!(
            (&self.cached_source, &self.cached_adapter),
            (Some(cached_source), Some(_)) if cached_source.eq(&source_schema)
        );
        let needs_rebuild = !can_reuse;
        if needs_rebuild {
            let adapter = self.factory.make_adapter(&source_schema)?;
            self.cached_source = Some(source_schema);
            self.cached_adapter = Some(adapter);
        }
        match self.cached_adapter.as_ref() {
            Some(adapter) => adapter.adapt_batch(&batch),
            None => plan_err!(
                "schema adapter cache entry missing for source schema: {:?}",
                batch.schema()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::AsArray;
    use arrow_array::Array;
    use arrow_array::{
        BinaryArray, BinaryViewArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions,
        StringArray, StringViewArray, StructArray,
    };
    use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
    use datafusion::{
        error::DataFusionError,
        physical_plan::collect,
        prelude::{col, lit},
    };
    use delta_kernel::FileMeta;
    use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
    use parquet::arrow::ArrowWriter;
    use url::Url;

    use crate::{
        assert_batches_sorted_eq,
        delta_datafusion::{
            DeltaScanConfig, MissingSelectedFilePolicy,
            engine::DataFusionEngine,
            session::create_session,
            table_provider::next::{FILE_ID_COLUMN_DEFAULT, FileSelection},
        },
        kernel::Snapshot,
        test_utils::{TestResult, TestTables},
    };

    use super::{plan::build_parquet_predicate_schema, *};

    #[test]
    fn test_partitioned_files_to_file_groups_respects_dictionary_cardinality_limit() {
        let files = (0..=MAX_PARTITION_DICT_CARDINALITY)
            .map(|i| PartitionedFile::new(format!("memory:///f{i}.parquet"), 0))
            .collect_vec();

        let groups = partitioned_files_to_file_groups(files, 1);
        assert_eq!(groups.len(), 2);
        assert!(
            groups
                .iter()
                .all(|g| g.len() <= MAX_PARTITION_DICT_CARDINALITY)
        );
        let total: usize = groups.iter().map(|g| g.len()).sum();
        assert_eq!(total, MAX_PARTITION_DICT_CARDINALITY + 1);
    }

    #[test]
    fn test_partitioned_files_to_file_groups_spreads_across_target_partitions() {
        let files = (0..10)
            .map(|i| PartitionedFile::new(format!("memory:///f{i}.parquet"), 0))
            .collect_vec();

        let groups = partitioned_files_to_file_groups(files, 4);
        assert_eq!(groups.len(), 4);
        let sizes = groups.iter().map(|g| g.len()).collect_vec();
        assert_eq!(sizes, vec![3, 3, 2, 2]);

        // never more groups than files
        let groups = partitioned_files_to_file_groups(
            (0..2)
                .map(|i| PartitionedFile::new(format!("memory:///g{i}.parquet"), 0))
                .collect_vec(),
            8,
        );
        assert_eq!(groups.len(), 2);

        assert!(partitioned_files_to_file_groups(Vec::new(), 4).is_empty());
    }

    #[test]
    fn test_dv_accepts_row_group_index_beyond_i16() -> TestResult {
        use parquet::file::metadata::{FileMetaData, RowGroupMetaData};
        use parquet::schema::types::{SchemaDescriptor, Type};

        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema").build()?,
        )));
        // Parquet row-group ordinals are i32, so indices past i16::MAX are valid.
        let groups = (0..=i32::from(i16::MAX) + 1)
            .map(|ordinal| {
                RowGroupMetaData::builder(Arc::clone(&schema))
                    .set_ordinal(ordinal)
                    .build()
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let metadata =
            ParquetMetaData::new(FileMetaData::new(1, 0, None, None, schema, None), groups);

        validate_dv_parquet_metadata(&metadata, None, 0, "f0", "file_id")?;
        Ok(())
    }

    #[tokio::test]
    async fn test_resolve_empty_file_selection_does_not_poll_metadata_stream() -> TestResult {
        let log_store = TestTables::Simple.table_builder()?.build_storage()?;
        let snapshot = Snapshot::try_new(&log_store, None).await?;
        let scan_plan =
            KernelScanPlan::try_new(&snapshot, None, &[], &DeltaScanConfig::default(), None)?;
        let stream: ScanMetadataStream = Box::pin(futures::stream::poll_fn(|_| {
            panic!("unexpected metadata stream poll for empty file selection")
        }));

        let resolved = resolve_file_selection(
            &FileSelection::from_file_paths(Vec::<String>::new()),
            &scan_plan,
            stream,
        )
        .await?;

        assert!(resolved.active_file_ids.is_empty());
        assert!(resolved.missing_file_ids.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_empty_resolved_file_selection_plan_does_not_poll_metadata_stream() -> TestResult {
        let log_store = TestTables::Simple.table_builder()?.build_storage()?;
        let snapshot = Snapshot::try_new(&log_store, None).await?;
        let scan_plan =
            KernelScanPlan::try_new(&snapshot, None, &[], &DeltaScanConfig::default(), None)?;
        let stream: ScanMetadataStream = Box::pin(futures::stream::poll_fn(|_| {
            panic!("unexpected metadata stream poll for empty file selection execution")
        }));
        let session = create_session().into_inner();
        let state = session.state();
        let engine = DataFusionEngine::new_from_session(&state);
        let selection = ResolvedFileSelection::new(
            std::collections::HashSet::new(),
            Vec::new(),
            MissingSelectedFilePolicy::Error,
        );

        let plan = execution_plan(
            &DeltaScanConfig::default(),
            &state,
            scan_plan,
            stream,
            engine,
            None,
            Some(&selection),
            None,
        )
        .await?;

        assert!(plan.is::<EmptyExec>());

        Ok(())
    }

    #[tokio::test]
    async fn test_limit_plan_does_not_poll_metadata_stream_once_covered() -> TestResult {
        let log_store = TestTables::LatestNotCheckpointed
            .table_builder()?
            .build_storage()?;
        let snapshot = Snapshot::try_new(&log_store, None).await?;
        let scan_plan =
            KernelScanPlan::try_new(&snapshot, None, &[], &DeltaScanConfig::default(), None)?;
        let session = create_session().into_inner();
        let state = session.state();
        let engine = DataFusionEngine::new_from_session(&state);
        // The newest commit adds a file with enough rows
        let newest = scan_plan.scan.scan_metadata(engine.clone()).take(1);
        let stream: ScanMetadataStream = Box::pin(newest.chain(futures::stream::poll_fn(|_| {
            panic!("unexpected metadata stream poll for a covered limit")
        })));

        let plan = execution_plan(
            &DeltaScanConfig::default(),
            &state,
            scan_plan,
            stream,
            engine,
            Some(1),
            None,
            None,
        )
        .await?;

        assert_eq!(plan.fetch(), Some(1));

        Ok(())
    }

    #[tokio::test]
    async fn test_scan_uses_compact_internal_file_id_partition_values() -> TestResult {
        let table = TestTables::Simple.table_builder()?.load().await?;
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = create_session().into_inner();

        let scan = provider.scan(&session.state(), None, &[], None).await?;
        let exec = scan
            .downcast_ref::<DeltaScanExec>()
            .expect("expected DeltaScanExec");
        let data_source = exec.children()[0]
            .downcast_ref::<DataSourceExec>()
            .expect("expected DataSourceExec child");
        let (file_scan_config, _) = data_source
            .downcast_to_file_source::<ParquetSource>()
            .expect("expected parquet file source");

        let internal_file_ids = file_scan_config
            .file_groups
            .iter()
            .flat_map(|group| group.iter())
            .map(|file| {
                file.partition_values
                    .first()
                    .and_then(|value| value.try_as_str().flatten())
                    .expect("file-id partition value")
            })
            .collect_vec();

        assert!(
            !internal_file_ids.is_empty(),
            "test fixture should plan at least one file"
        );
        for internal_file_id in internal_file_ids {
            assert!(
                internal_file_id.len() <= 20,
                "internal file id should be compact, got {internal_file_id:?}"
            );
            assert!(
                !internal_file_id.contains('/'),
                "internal file id should not carry a full file path, got {internal_file_id:?}"
            );
        }

        Ok(())
    }

    /// Regression test for <https://github.com/delta-io/delta-rs/issues/4864>:
    /// the DataFusion session's `datafusion.execution.parquet.metadata_size_hint`
    /// must be applied to the scan's `ParquetSource` so the parquet reader prefetches
    /// the footer with a single hint-sized range read instead of first probing the
    /// footer length with a small (8-byte) request.
    #[tokio::test]
    async fn test_scan_applies_parquet_metadata_size_hint() -> TestResult {
        use crate::delta_datafusion::DeltaSessionContext;
        use crate::delta_datafusion::engine::AsObjectStoreUrl as _;
        use crate::test_utils::object_store::{
            RecordedObjectStoreOperation, RecordedPathKind, drain_recorded_object_store_operations,
            recording_log_store,
        };
        use futures::TryStreamExt as _;

        // The hint must be small enough to actually prefetch the footer of the single
        // data file written below, yet large enough that delta-rs's parquet footer cache
        // would already have to read past the tail of the file if it were consulted with
        // the file's object size (`tail_bytes = max(footer+8, 16KB)`), so observing an
        // end-of-file range read of exactly `METADATA_SIZE_HINT` bytes can only come
        // from the parquet metadata prefetch.
        const METADATA_SIZE_HINT: u64 = 4096;
        const NUM_ROWS: i64 = 5000;

        let arrow_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int64Array::from_iter_values(0..NUM_ROWS))],
        )?;
        // Disable compression so the data file is guaranteed to be larger than the
        // footer cache's minimum tail read (`max(footer+8, 16KB)`).
        let writer_properties = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::UNCOMPRESSED)
            .build();
        let table = crate::DeltaTable::new_in_memory()
            .write(vec![batch])
            .with_writer_properties(writer_properties)
            .await?;

        let (log_store, mut operations) = recording_log_store(table.log_store());

        let session =
            DeltaSessionContext::new_with_session_overrides(&std::collections::HashMap::from([(
                "datafusion.execution.parquet.metadata_size_hint".to_string(),
                METADATA_SIZE_HINT.to_string(),
            )]))?
            .into_inner();
        // Register the recording store for the table's root URL so data-file reads flow
        // through it (the scan looks up stores in the runtime env by the files' fully
        // qualified store URLs).
        session.state().runtime_env().register_object_store(
            log_store.root_url().as_object_store_url().as_ref(),
            log_store.object_store(),
        );

        let provider = table.table_provider().await?;
        let scan = provider.scan(&session.state(), None, &[], None).await?;
        let batches = collect(scan, session.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            NUM_ROWS as usize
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
            "scans must propagate datafusion.execution.parquet.metadata_size_hint to the \
             ParquetSource (https://github.com/delta-io/delta-rs/issues/4864); recorded operations: {operations:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_scan_public_file_id_uses_file_path_with_compact_internal_ids() -> TestResult {
        let table = TestTables::Simple.table_builder()?.load().await?;
        let provider = table.table_provider().with_file_column("file_id").await?;
        let session = create_session().into_inner();

        session.register_table("delta_table", provider)?;

        let file_id_batches = session
            .sql("SELECT CAST(file_id AS STRING) AS file_id FROM delta_table LIMIT 1")
            .await?
            .collect()
            .await?;
        let file_id = file_id_batches[0].column(0).as_string_view().value(0);
        assert!(
            file_id.starts_with("file://") && file_id.ends_with(".parquet"),
            "public file id should remain a file path, got {file_id:?}"
        );

        let escaped_file_id = file_id.replace('\'', "''");
        let df = session
            .sql(&format!(
                "SELECT id FROM delta_table WHERE file_id = '{escaped_file_id}'"
            ))
            .await?;
        let filtered = df.collect().await?;

        assert!(filtered.iter().map(|batch| batch.num_rows()).sum::<usize>() > 0);
        assert!(filtered[0].schema().column_with_name("file_id").is_none());

        Ok(())
    }

    fn scan_file_context(file_url: &str) -> ScanFileContext {
        ScanFileContext {
            meta: FileMeta {
                location: Url::parse(file_url).expect("valid test URL"),
                last_modified: 0,
                size: 0,
            },
            transform: None,
            stats: Statistics::new_unknown(&Schema::empty()),
            num_records: None,
            deleted_rows: None,
            partitions: None,
        }
    }

    #[test]
    fn test_remap_deletion_vectors_to_internal_file_ids_uses_compact_keys() -> TestResult {
        let files = vec![
            scan_file_context("s3://bucket/very/long/path/first.parquet"),
            scan_file_context("s3://bucket/very/long/path/second.parquet"),
        ];
        let mut dvs_by_url = HashMap::new();
        dvs_by_url.insert(files[1].meta.location.to_string(), vec![true, false, true]);

        let dvs = remap_deletion_vectors_to_internal_file_ids(&files, dvs_by_url)?;

        assert!(dvs.contains_key("1"));
        assert!(!dvs.contains_key(files[1].meta.location.as_str()));
        assert_eq!(
            dvs.get("1").expect("compact dv key").as_slice(),
            &[true, false, true]
        );
        Ok(())
    }

    #[test]
    fn test_intern_scan_transforms_shares_equal_expressions() {
        use delta_kernel::expressions::Scalar;

        let shared_expr = Arc::new(Expression::literal(Scalar::Integer(7)));
        let other_expr = Arc::new(Expression::literal(Scalar::Integer(8)));

        let mut files = vec![
            {
                let mut f = scan_file_context("s3://bucket/part=a/f1.parquet");
                f.transform = Some(Arc::clone(&shared_expr));
                f
            },
            {
                let mut f = scan_file_context("s3://bucket/part=a/f2.parquet");
                // Equal content, distinct allocation — must intern onto the first Arc.
                f.transform = Some(Arc::new(Expression::literal(Scalar::Integer(7))));
                f
            },
            {
                let mut f = scan_file_context("s3://bucket/part=b/f3.parquet");
                f.transform = Some(Arc::clone(&other_expr));
                f
            },
            scan_file_context("s3://bucket/part=none/f4.parquet"),
        ];

        let transforms = intern_scan_transforms(&mut files);
        assert_eq!(transforms.len(), 3);
        assert!(files.iter().all(|f| f.transform.is_none()));

        let t0 = transforms.get("0").expect("file 0 transform");
        let t1 = transforms.get("1").expect("file 1 transform");
        let t2 = transforms.get("2").expect("file 2 transform");
        assert!(Arc::ptr_eq(t0, t1), "equal transforms must share one Arc");
        assert!(
            !Arc::ptr_eq(t0, t2),
            "distinct transforms must stay distinct"
        );
        assert_eq!(t0.as_ref(), &Expression::literal(Scalar::Integer(7)));
        assert_eq!(t2.as_ref(), &Expression::literal(Scalar::Integer(8)));
    }

    #[test]
    fn test_intern_scan_transforms_keeps_signed_zero_transforms_apart() {
        use delta_kernel::expressions::Scalar;

        let positive_zero = Arc::new(Expression::literal(Scalar::Double(0.0)));
        let negative_zero = Arc::new(Expression::literal(Scalar::Double(-0.0)));
        // Kernel compares float literals by value, so these two transforms compare equal
        // even though Arrow materializes a different sign bit for each of them.
        assert_eq!(positive_zero.as_ref(), negative_zero.as_ref());

        let mut files = vec![
            {
                let mut f = scan_file_context("s3://bucket/part=0.0/f1.parquet");
                f.transform = Some(Arc::clone(&positive_zero));
                f
            },
            {
                let mut f = scan_file_context("s3://bucket/part=-0.0/f2.parquet");
                f.transform = Some(negative_zero);
                f
            },
            {
                let mut f = scan_file_context("s3://bucket/part=0.0/f3.parquet");
                f.transform = Some(Arc::new(Expression::literal(Scalar::Double(0.0))));
                f
            },
        ];

        let transforms = intern_scan_transforms(&mut files);
        let positive = transforms.get("0").expect("file 0 transform");
        let negative = transforms.get("1").expect("file 1 transform");
        let positive_again = transforms.get("2").expect("file 2 transform");

        assert!(
            !Arc::ptr_eq(positive, negative),
            "+0.0 and -0.0 must not share one transform"
        );
        assert!(
            Arc::ptr_eq(positive, positive_again),
            "equal transforms must still share"
        );
        // The shared trees keep the literal bits each file materializes.
        assert_ne!(
            serde_json::to_string(positive.as_ref()).expect("serializable transform"),
            serde_json::to_string(negative.as_ref()).expect("serializable transform"),
        );
    }

    #[test]
    fn test_intern_scan_transforms_keeps_non_finite_float_transforms_apart() {
        use delta_kernel::expressions::Scalar;

        let literals = [
            Scalar::Double(f64::INFINITY),
            Scalar::Double(f64::NEG_INFINITY),
            Scalar::Double(f64::NAN),
            Scalar::Float(f32::INFINITY),
            Scalar::Float(f32::NAN),
        ];
        // serde_json encodes every one of these as `null`, so their serialized forms collide.
        assert!(
            literals
                .iter()
                .map(|value| serde_json::to_string(&Expression::literal(value.clone())).unwrap())
                .all(|key| key_has_non_finite_float(&key))
        );

        let mut files: Vec<ScanFileContext> = literals
            .iter()
            .chain(literals.iter())
            .enumerate()
            .map(|(index, value)| {
                let mut f = scan_file_context(&format!("s3://bucket/part={index}/f.parquet"));
                f.transform = Some(Arc::new(Expression::literal(value.clone())));
                f
            })
            .collect();

        let transforms = intern_scan_transforms(&mut files);
        assert_eq!(transforms.len(), 2 * literals.len());
        for (index, value) in literals.iter().chain(literals.iter()).enumerate() {
            let transform = transforms.get(&index.to_string()).expect("file transform");
            let Expression::Literal(materialized) = transform.as_ref() else {
                panic!("expected a literal transform, got {transform:?}");
            };
            // Compare bit patterns: `NaN != NaN`, and `inf`/`-inf` must not swap.
            match (materialized, value) {
                (Scalar::Double(got), Scalar::Double(want)) => {
                    assert_eq!(got.to_bits(), want.to_bits())
                }
                (Scalar::Float(got), Scalar::Float(want)) => {
                    assert_eq!(got.to_bits(), want.to_bits())
                }
                other => panic!("unexpected literal pair {other:?}"),
            }
            for (other_index, other) in transforms.iter() {
                if *other_index != index.to_string() {
                    assert!(
                        !Arc::ptr_eq(transform, other),
                        "non-finite float transforms must not be shared"
                    );
                }
            }
        }
    }

    #[test]
    fn test_intern_scan_transforms_scales_to_distinct_transforms() {
        use delta_kernel::expressions::Scalar;

        // A table whose files all carry a different partition value: every transform is
        // distinct, so interning must stay close to linear instead of comparing each
        // transform with all of its predecessors.
        const DISTINCT: usize = 2_000;
        let mut files: Vec<ScanFileContext> = (0..DISTINCT)
            .map(|value| {
                let mut f = scan_file_context(&format!("s3://bucket/part={value}/a.parquet"));
                f.transform = Some(Arc::new(Expression::literal(Scalar::Integer(value as i32))));
                f
            })
            .collect();
        // A second pass over the same values must reuse the interned trees.
        files.extend((0..DISTINCT).map(|value| {
            let mut f = scan_file_context(&format!("s3://bucket/part={value}/b.parquet"));
            f.transform = Some(Arc::new(Expression::literal(Scalar::Integer(value as i32))));
            f
        }));

        let transforms = intern_scan_transforms(&mut files);
        assert_eq!(transforms.len(), 2 * DISTINCT);
        for value in 0..DISTINCT {
            let first = transforms
                .get(&value.to_string())
                .expect("first pass transform");
            let second = transforms
                .get(&(value + DISTINCT).to_string())
                .expect("second pass transform");
            assert!(Arc::ptr_eq(first, second));
            assert_eq!(
                first.as_ref(),
                &Expression::literal(Scalar::Integer(value as i32))
            );
        }
        assert!(!Arc::ptr_eq(
            transforms.get("0").expect("value 0"),
            transforms.get("1").expect("value 1"),
        ));
    }

    #[test]
    fn test_remap_deletion_vectors_to_internal_file_ids_errors_for_unknown_url() {
        let files = vec![scan_file_context(
            "s3://bucket/very/long/path/first.parquet",
        )];
        let mut dvs_by_url = HashMap::new();
        dvs_by_url.insert(
            "s3://bucket/very/long/path/missing.parquet?X-Amz-Signature=secret-token".to_string(),
            vec![true],
        );

        let err = remap_deletion_vectors_to_internal_file_ids(&files, dvs_by_url).unwrap_err();
        let err = err.to_string();
        assert!(
            err.contains("missing internal file id mapping for file with deletion vector"),
            "unexpected error: {err}"
        );
        assert!(
            !err.contains("secret-token"),
            "error should redact URL query secrets: {err}"
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "row indexes require whole file ownership")]
    fn test_partitioned_files_to_file_groups_rejects_split_file_across_groups_in_debug() {
        let files = vec![
            PartitionedFile::new("memory:///same.parquet", 0),
            PartitionedFile::new("memory:///other.parquet", 0),
            PartitionedFile::new("memory:///same.parquet", 0),
        ];

        let _ = partitioned_files_to_file_groups_with_limit(files, 1, 1);
    }

    #[test]
    fn test_normalize_dv_keep_mask_for_api_pads_short_mask_with_true() {
        let url = Url::parse("file:///tmp/table/file.parquet").unwrap();
        let actual = normalize_dv_keep_mask_for_api(vec![true, false], Some(4), &url).unwrap();
        assert_eq!(actual, vec![true, false, true, true]);
    }

    #[test]
    fn test_normalize_dv_keep_mask_for_api_keeps_equal_length_mask() {
        let url = Url::parse("file:///tmp/table/file.parquet").unwrap();
        let mask = vec![true, false, true];
        let actual = normalize_dv_keep_mask_for_api(mask.clone(), Some(3), &url).unwrap();
        assert_eq!(actual, mask);
    }

    #[test]
    fn test_normalize_dv_keep_mask_for_api_pads_empty_mask_to_all_true() {
        let url = Url::parse("file:///tmp/table/file.parquet").unwrap();
        let actual = normalize_dv_keep_mask_for_api(Vec::new(), Some(3), &url).unwrap();
        assert_eq!(actual, vec![true, true, true]);
    }

    #[test]
    fn test_normalize_dv_keep_mask_for_api_errors_when_mask_longer_than_num_records() {
        let url =
            Url::parse("s3://user:secret@example.com/table/file.parquet?sig=token#frag").unwrap();
        let expected_url = super::super::redact_url_for_error(&url);
        let err = normalize_dv_keep_mask_for_api(vec![true, false, true], Some(2), &url)
            .expect_err("longer mask should error");
        let message = err.to_string();
        assert!(message.contains("exceeds numRecords"));
        assert!(message.contains(&expected_url));
        assert!(!message.contains("sig=token"));
        assert!(!message.contains("secret"));
    }

    #[test]
    fn test_normalize_dv_keep_mask_for_api_errors_when_num_records_missing() {
        let url =
            Url::parse("s3://user:secret@example.com/table/file.parquet?sig=token#frag").unwrap();
        let expected_url = super::super::redact_url_for_error(&url);
        let err = normalize_dv_keep_mask_for_api(vec![true], None, &url)
            .expect_err("missing numRecords should error");
        let message = err.to_string();
        assert!(message.contains("Missing numRecords"));
        assert!(message.contains(&expected_url));
        assert!(!message.contains("sig=token"));
        assert!(!message.contains("secret"));
    }

    #[cfg(target_pointer_width = "32")]
    #[test]
    fn test_normalize_dv_keep_mask_for_api_errors_when_num_records_overflow_usize() {
        // This branch is only reachable on 32-bit targets where u64 may exceed usize.
        let url = Url::parse("file:///tmp/table/file.parquet").unwrap();
        let overflow_num_records = (usize::MAX as u64) + 1;
        let err = normalize_dv_keep_mask_for_api(vec![true], Some(overflow_num_records), &url)
            .expect_err("numRecords that does not fit usize should error");
        assert!(err.to_string().contains("does not fit usize"));
    }

    #[test]
    fn test_schema_adapter_synthesizes_nullable_columns() {
        let source_schema = Arc::new(Schema::new(Fields::empty()));
        let source = RecordBatch::try_new_with_options(
            source_schema,
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let mut adapter = SchemaAdapter::new(target_schema.clone());
        let adapted = adapter.adapt(source).unwrap();

        assert_eq!(adapted.schema().as_ref(), target_schema.as_ref());
        assert_eq!(adapted.num_rows(), 2);
        let id = adapted
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id.null_count(), 2);
    }

    #[test]
    fn test_schema_adapter_missing_non_nullable_column_errors() {
        let source_schema = Arc::new(Schema::new(Fields::empty()));
        let source = RecordBatch::try_new_with_options(
            source_schema,
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let mut adapter = SchemaAdapter::new(target_schema);
        let err = adapter
            .adapt(source)
            .expect_err("missing non-nullable columns should error");
        match err {
            DataFusionError::Execution(msg) => {
                assert!(
                    msg.contains("Non-nullable column 'id'"),
                    "expected non-nullable missing-column error, got: {msg}"
                );
                assert!(
                    msg.contains("missing from the physical schema"),
                    "expected missing physical schema detail, got: {msg}"
                );
            }
            other => {
                panic!("expected execution error for missing non-nullable column, got: {other}")
            }
        }
    }

    #[test]
    fn test_schema_adapter_invalid_scalar_cast_errors() {
        let source_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, true)]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![Arc::new(StringArray::from(vec![Some("not-an-int")]))],
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let mut adapter = SchemaAdapter::new(target_schema);
        let err = adapter
            .adapt(source)
            .expect_err("invalid value cast should fail under DataFusion default cast semantics");
        match err.find_root() {
            DataFusionError::ArrowError(inner, _) => {
                assert!(
                    matches!(inner.as_ref(), ArrowError::CastError(_)),
                    "expected arrow cast error, got: {inner}"
                );
            }
            other => panic!("expected arrow cast error for invalid scalar cast, got: {other}"),
        }
    }

    #[test]
    fn test_schema_adapter_type_widening() {
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let mut adapter = SchemaAdapter::new(target_schema.clone());
        let adapted = adapter.adapt(source).unwrap();

        assert_eq!(adapted.schema().as_ref(), target_schema.as_ref());
        assert_eq!(adapted.num_rows(), 3);
        let id = adapted
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.values(), &[1i64, 2, 3]);
    }

    #[test]
    fn test_schema_adapter_overflow_cast_errors() {
        let source_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let source = RecordBatch::try_new(
            source_schema,
            vec![Arc::new(Int64Array::from(vec![i64::from(i32::MAX) + 1]))],
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let mut adapter = SchemaAdapter::new(target_schema);
        let err = adapter
            .adapt(source)
            .expect_err("overflow cast should fail under DataFusion default cast semantics");
        match err.find_root() {
            DataFusionError::ArrowError(inner, _) => {
                assert!(
                    matches!(inner.as_ref(), ArrowError::CastError(_)),
                    "expected arrow cast error, got: {inner}"
                );
            }
            other => panic!("expected arrow cast error for overflow cast, got: {other}"),
        }
    }

    #[test]
    fn test_schema_adapter_caches_across_calls() {
        let source_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let target_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut adapter = SchemaAdapter::new(target_schema);

        let batch1 = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let batch2 = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(Int32Array::from(vec![2]))],
        )
        .unwrap();

        let _ = adapter.adapt(batch1).unwrap();
        assert!(adapter.cached_source.is_some());

        // Second call with the same schema should hit the cache (no rebuild).
        let adapted = adapter.adapt(batch2).unwrap();
        assert_eq!(adapted.num_rows(), 1);
        let id = adapted
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id.values(), &[2i64]);
    }

    #[tokio::test]
    async fn test_parquet_plan() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let data = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, arrow_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_data.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_data.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&arrow_schema, &file_id_field);

        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+-------+-----------------------------+",
            "| id | value | __delta_rs_file_id__        |",
            "+----+-------+-----------------------------+",
            "| 1  | a     | memory:///test_data.parquet |",
            "| 2  | b     | memory:///test_data.parquet |",
            "| 3  | c     | memory:///test_data.parquet |",
            "+----+-------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        // respect limits
        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema,
            &parquet_predicate_schema,
            Some(1),
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+-------+-----------------------------+",
            "| id | value | __delta_rs_file_id__        |",
            "+----+-------+-----------------------------+",
            "| 1  | a     | memory:///test_data.parquet |",
            "+----+-------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        // extended schema with missing column
        let arrow_schema_extended = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
            Field::new("value2", DataType::Utf8, true),
        ]));
        let parquet_predicate_schema_extended =
            build_parquet_predicate_schema(&arrow_schema_extended, &file_id_field);
        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema_extended,
            &parquet_predicate_schema_extended,
            Some(1),
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+-------+--------+-----------------------------+",
            "| id | value | value2 | __delta_rs_file_id__        |",
            "+----+-------+--------+-----------------------------+",
            "| 1  | a     |        | memory:///test_data.parquet |",
            "+----+-------+--------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_plan_nested() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let nested_fields: Fields = vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]
        .into();
        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("nested", DataType::Struct(nested_fields.clone()), true),
        ]));
        let data = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StructArray::try_new(
                    nested_fields,
                    vec![
                        Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
                        Arc::new(StringArray::from(vec![Some("aa"), Some("bb"), Some("cc")])),
                    ],
                    None,
                )?),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, arrow_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_data.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_data.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&arrow_schema, &file_id_field);

        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+---------------+-----------------------------+",
            "| id | nested        | __delta_rs_file_id__        |",
            "+----+---------------+-----------------------------+",
            "| 1  | {a: a, b: aa} | memory:///test_data.parquet |",
            "| 2  | {a: b, b: bb} | memory:///test_data.parquet |",
            "| 3  | {a: c, b: cc} | memory:///test_data.parquet |",
            "+----+---------------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        let nested_fields_extended: Fields = vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Utf8, true),
        ]
        .into();
        let arrow_schema_extended = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "nested",
                DataType::Struct(nested_fields_extended.clone()),
                true,
            ),
        ]));
        let parquet_predicate_schema_extended =
            build_parquet_predicate_schema(&arrow_schema_extended, &file_id_field);
        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema_extended,
            &parquet_predicate_schema_extended,
            None,
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+--------------------+-----------------------------+",
            "| id | nested             | __delta_rs_file_id__        |",
            "+----+--------------------+-----------------------------+",
            "| 1  | {a: a, b: aa, c: } | memory:///test_data.parquet |",
            "| 2  | {a: b, b: bb, c: } | memory:///test_data.parquet |",
            "| 3  | {a: c, b: cc, c: } | memory:///test_data.parquet |",
            "+----+--------------------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    /// Reading a file that contains actual null values in a nested field declared
    /// non-nullable in the table schema must fail: the nullability relaxation in
    /// the expression adapter only accommodates Spark-style relaxed on-disk
    /// schemas, while the final `cast_record_batch` in
    /// `finalize_transformed_batch` validates the actual data.
    #[tokio::test]
    async fn test_scan_rejects_actual_nested_nulls() -> TestResult {
        let store_url = Url::parse("memory:///")?;
        let log_store =
            crate::logstore::logstore_for(&store_url, crate::logstore::StorageConfig::default())?;

        // Delta log schema: metadata_col.int_id is NOT nullable.
        let meta_type = crate::kernel::StructType::try_new(vec![crate::kernel::StructField::new(
            "int_id",
            crate::kernel::DataType::Primitive(crate::kernel::PrimitiveType::String),
            false,
        )])?;
        let table = crate::operations::create::CreateBuilder::new()
            .with_log_store(log_store.clone())
            .with_columns(vec![crate::kernel::StructField::new(
                "metadata_col",
                crate::kernel::DataType::Struct(Box::new(meta_type)),
                true,
            )])
            .await?;

        // Parquet file whose data contains an actual null in int_id, registered
        // via a raw Add action to bypass the delta-rs writer.
        let meta_fields = Fields::from(vec![Field::new("int_id", DataType::Utf8, true)]);
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "metadata_col",
            DataType::Struct(meta_fields.clone()),
            true,
        )]));
        let meta = StructArray::try_new(
            meta_fields,
            vec![Arc::new(StringArray::from(vec![Some("t1"), None])) as ArrayRef],
            None,
        )?;
        let batch = RecordBatch::try_new(file_schema.clone(), vec![Arc::new(meta)])?;

        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, file_schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        let size = buffer.len() as i64;

        let store = log_store.object_store();
        store
            .put(&Path::from("part-00000.parquet"), buffer.into())
            .await?;

        crate::kernel::transaction::CommitBuilder::default()
            .with_actions(vec![crate::kernel::Action::Add(crate::kernel::Add {
                path: "part-00000.parquet".to_string(),
                size,
                data_change: true,
                ..Default::default()
            })])
            .build(
                Some(table.state()?),
                log_store.clone(),
                crate::protocol::DeltaOperation::Write {
                    mode: crate::protocol::SaveMode::Append,
                    partition_by: None,
                    predicate: None,
                },
            )
            .await?;

        let snapshot = Snapshot::try_new(&log_store, None).await?;
        let provider = crate::delta_datafusion::table_provider::next::DeltaScan::builder()
            .with_snapshot(snapshot)
            .with_log_store(log_store)
            .await?;

        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store);
        session.register_table("delta_table", provider)?;

        let result = session
            .sql("SELECT * FROM delta_table")
            .await?
            .collect()
            .await;
        assert!(
            result.is_err(),
            "expected error when reading actual nulls in a non-nullable nested field, got: {result:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_plan_multiple_stores() -> TestResult {
        let store_1 = Arc::new(InMemory::new());
        let store_url_1 = Url::parse("first:///")?;
        let store_2 = Arc::new(InMemory::new());
        let store_url_2 = Url::parse("second:///")?;

        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url_1, store_1.clone());
        session
            .runtime_env()
            .register_object_store(&store_url_2, store_2.clone());

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
        ]));

        let data_1 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![Some("a")])),
            ],
        )?;
        let data_2 = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(StringArray::from(vec![Some("b")])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, arrow_schema.clone(), None)?;
        arrow_writer.write(&data_1)?;
        arrow_writer.close()?;
        let path = Path::from("test_data.parquet");
        store_1.put(&path, buffer.into()).await?;
        let mut file_1: PartitionedFile = store_1.head(&path).await?.into();
        file_1
            .partition_values
            .push(wrap_file_id_value("first:///test_data.parquet"));

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, arrow_schema.clone(), None)?;
        arrow_writer.write(&data_2)?;
        arrow_writer.close()?;
        let path = Path::from("test_data.parquet");
        store_2.put(&path, buffer.into()).await?;
        let mut file_2: PartitionedFile = store_2.head(&path).await?.into();
        file_2
            .partition_values
            .push(wrap_file_id_value("second:///test_data.parquet"));

        let files_by_store = vec![
            (store_url_1.as_object_store_url(), vec![file_1], false, None),
            (store_url_2.as_object_store_url(), vec![file_2], false, None),
        ];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&arrow_schema, &file_id_field);

        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            None,
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+-------+-----------------------------+",
            "| id | value | __delta_rs_file_id__        |",
            "+----+-------+-----------------------------+",
            "| 1  | a     | first:///test_data.parquet  |",
            "| 2  | b     | second:///test_data.parquet |",
            "+----+-------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_plan_predicate() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let arrow_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        let data = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, arrow_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_data.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_data.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&arrow_schema, &file_id_field);

        let predicate = col("id").eq(lit(2i32));
        let plan = get_read_plan(
            &session.state(),
            files_by_store.clone(),
            &arrow_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+-------+-----------------------------+",
            "| id | value | __delta_rs_file_id__        |",
            "+----+-------+-----------------------------+",
            "| 2  | b     | memory:///test_data.parquet |",
            "+----+-------+-----------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_predicate_pushdown_skips_pushdown_when_logical_rewrite_fails() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let parquet_read_schema =
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let logical_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("missing", DataType::Int32, false),
        ]));
        let data = RecordBatch::try_new(
            parquet_read_schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer =
            ArrowWriter::try_new(&mut buffer, parquet_read_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_rewrite_failure.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_rewrite_failure.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&logical_schema, &file_id_field);
        let predicate = col("missing").eq(lit(1i32));

        let plan = get_read_plan(
            &session.state(),
            files_by_store,
            &parquet_read_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        let expected = vec![
            "+----+----------------------------------------+",
            "| id | __delta_rs_file_id__                   |",
            "+----+----------------------------------------+",
            "| 1  | memory:///test_rewrite_failure.parquet |",
            "| 2  | memory:///test_rewrite_failure.parquet |",
            "| 3  | memory:///test_rewrite_failure.parquet |",
            "+----+----------------------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_predicate_pushdown_allows_view_literal_against_base_parquet_file() -> TestResult {
        use datafusion::scalar::ScalarValue;

        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        // Write a Parquet file with base types, but read it with a view-typed schema.
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let parquet_read_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let data = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    Some("bob"),
                    Some("charlie"),
                ])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, file_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_view_literal.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_view_literal.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&parquet_read_schema, &file_id_field);

        let predicate = col("name").eq(lit(ScalarValue::Utf8View(Some("bob".to_string()))));
        let plan = get_read_plan(
            &session.state(),
            files_by_store,
            &parquet_read_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;

        let expected = vec![
            "+----+------+-------------------------------------+",
            "| id | name | __delta_rs_file_id__                |",
            "+----+------+-------------------------------------+",
            "| 2  | bob  | memory:///test_view_literal.parquet |",
            "+----+------+-------------------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_predicate_pushdown_allows_sql_literal_against_view_schema() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        // Write a Parquet file with base types, but read it with a view-typed schema.
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let parquet_read_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let data = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    Some("bob"),
                    Some("charlie"),
                ])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, file_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_sql_literal.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_sql_literal.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&parquet_read_schema, &file_id_field);

        let predicate = col("name").eq(lit("bob"));
        let plan = get_read_plan(
            &session.state(),
            files_by_store,
            &parquet_read_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;

        let expected = vec![
            "+----+------+------------------------------------+",
            "| id | name | __delta_rs_file_id__               |",
            "+----+------+------------------------------------+",
            "| 2  | bob  | memory:///test_sql_literal.parquet |",
            "+----+------+------------------------------------+",
        ];
        assert_batches_sorted_eq!(&expected, &batches);

        Ok(())
    }

    #[tokio::test]
    async fn test_predicate_pushdown_allows_physical_column_mapping_names() -> TestResult {
        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let physical_name = "col-3877fd94-0973-4941-ac6b-646849a1ff65";
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(physical_name, DataType::Utf8, true),
        ]));
        let parquet_read_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(physical_name, DataType::Utf8View, true),
        ]));
        let data = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some("alice"),
                    Some("bob"),
                    Some("charlie"),
                ])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, file_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_column_mapping_pushdown.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values.push(wrap_file_id_value(
            "memory:///test_column_mapping_pushdown.parquet",
        ));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&parquet_read_schema, &file_id_field);

        let predicate = col(physical_name).eq(lit("bob"));
        let plan = get_read_plan(
            &session.state(),
            files_by_store,
            &parquet_read_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].num_columns(), 3);

        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 2);

        let name_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "bob");

        assert_eq!(batches[0].schema().field(1).name(), physical_name);
        assert_eq!(batches[0].schema().field(2).name(), FILE_ID_COLUMN_DEFAULT);

        Ok(())
    }

    #[tokio::test]
    async fn test_predicate_pushdown_allows_binaryview_literal_against_base_parquet_file()
    -> TestResult {
        use datafusion::scalar::ScalarValue;

        let store = Arc::new(InMemory::new());
        let store_url = Url::parse("memory:///")?;
        let session = Arc::new(create_session().into_inner());
        session
            .runtime_env()
            .register_object_store(&store_url, store.clone());

        let file_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("data", DataType::Binary, true),
        ]));
        let parquet_read_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("data", DataType::BinaryView, true),
        ]));
        let data = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"aaa".as_slice()),
                    Some(b"bbb".as_slice()),
                    Some(b"ccc".as_slice()),
                ])),
            ],
        )?;

        let mut buffer = Vec::new();
        let mut arrow_writer = ArrowWriter::try_new(&mut buffer, file_schema.clone(), None)?;
        arrow_writer.write(&data)?;
        arrow_writer.close()?;

        let path = Path::from("test_binary_view.parquet");
        store.put(&path, buffer.into()).await?;
        let mut file: PartitionedFile = store.head(&path).await?.into();
        file.partition_values
            .push(wrap_file_id_value("memory:///test_binary_view.parquet"));

        let files_by_store = vec![(store_url.as_object_store_url(), vec![file], false, None)];

        let file_id_field =
            crate::delta_datafusion::file_id::file_id_field(Some(FILE_ID_COLUMN_DEFAULT));
        let parquet_predicate_schema =
            build_parquet_predicate_schema(&parquet_read_schema, &file_id_field);

        let predicate = col("data").eq(lit(ScalarValue::BinaryView(Some(b"bbb".to_vec()))));
        let plan = get_read_plan(
            &session.state(),
            files_by_store,
            &parquet_read_schema,
            &parquet_predicate_schema,
            None,
            &file_id_field,
            Some(&predicate),
            None,
        )
        .await?;
        let batches = collect(plan, session.task_ctx()).await?;

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let id_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 2);

        let data_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert_eq!(data_col.value(0), b"bbb");

        assert_eq!(batches[0].num_columns(), 3);
        assert_eq!(batches[0].schema().field(2).name(), FILE_ID_COLUMN_DEFAULT);

        Ok(())
    }
}
