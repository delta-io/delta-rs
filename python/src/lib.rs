mod datafusion;
mod error;
mod features;
mod filesystem;
mod merge;
mod query;
mod reader;
mod schema;
mod tracing_otlp;
mod utils;
mod writer;

use arrow_schema::{ArrowError, SchemaRef};
use chrono::{DateTime, Duration, FixedOffset, Utc};
use datafusion_ffi::table_provider::FFI_TableProvider;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor as KernelDeletionVectorDescriptor;
use delta_kernel::expressions::{PredicateRef, Scalar};
use delta_kernel::schema::{MetadataValue, StructField};
use delta_kernel::table_features::TableFeature;
use delta_kernel::table_properties::{DataSkippingNumIndexedCols, TableProperties};
use deltalake::arrow::{
    self,
    datatypes::{DataType as ArrowDataType, Schema as ArrowSchema},
};
use deltalake::checkpoints::{cleanup_metadata, create_checkpoint};
use deltalake::datafusion::catalog::TableProvider;
use deltalake::datafusion::datasource::provider_as_source;
use deltalake::datafusion::logical_expr::LogicalPlanBuilder;
use deltalake::datafusion::prelude::SessionContext;
use deltalake::delta_datafusion::engine::AsObjectStoreUrl;
use deltalake::delta_datafusion::{
    DataFusionMixins, DeletionVectorSelection, DeltaCdfTableProvider, DeltaScanConfig,
    DeltaScanNext, DeltaSessionContext,
};
use pyo3_arrow::PyDataType;

use deltalake::arrow::array::{
    ArrayRef, BooleanBuilder, LargeStringBuilder, ListBuilder, RecordBatchIterator,
};
use deltalake::datafile::properties::{DEFAULT_PARQUET_PROPERTIES, OPTIMIZE_PARQUET_PROPERTIES};
use deltalake::delta_datafusion::create_session_state_with_spill_config;
use deltalake::delta_datafusion::expr::parse_sql_predicate_to_kernel;
use deltalake::errors::DeltaTableError;
use deltalake::kernel::scalars::ScalarExt;
use deltalake::kernel::transaction::{CommitBuilder, CommitProperties, TableReference};
use deltalake::kernel::{
    Action, Add, DeletionVectorDescriptor, EagerSnapshot, IsolationLevel, LogicalFileView,
    MetadataExt as _, Remove, StorageType, Transaction, Version,
};
use deltalake::logstore::LogStoreRef;
use deltalake::logstore::{IORuntime, ObjectStoreRef};
use deltalake::operations::convert_to_delta::{ConvertToDeltaBuilder, PartitionStrategy};
use deltalake::operations::optimize::OptimizeType;
use deltalake::operations::update_table_metadata::TableMetadataUpdate;
use deltalake::operations::vacuum::VacuumMode;
use deltalake::operations::write::WriteBuilder;
use deltalake::parquet::basic::{Compression, Encoding};
use deltalake::parquet::errors::ParquetError;
use deltalake::parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use deltalake::partitions::{
    FilterLiteral, FilterValue, conjunction_to_kernel_predicate, dnf_to_kernel_predicate,
    filter_literal,
};
use deltalake::protocol::log_compaction::compact_logs;
use deltalake::protocol::{DeltaOperation, SaveMode};
use deltalake::table::config::TablePropertiesExt as _;
use deltalake::table::state::DeltaTableState;
use deltalake::{DeltaResult, DeltaTable, DeltaTableBuilder, init_client_version};
use futures::TryStreamExt;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::pybacked::PyBackedStr;
use pyo3::types::{
    IntoPyDict, PyCapsule, PyDict, PyFrozenSet, PyMapping, PyMappingMethods, PyModule, PyTuple,
};
use pyo3::{Borrowed, IntoPyObjectExt, prelude::*};
use pyo3_arrow::export::{Arro3RecordBatchReader, Arro3Table};
use pyo3_arrow::{PyRecordBatchReader, PySchema as PyArrowSchema, PyTable};
use schema::PySchema;
use serde_json::{Map, Value};
use std::cmp::min;
use std::collections::{HashMap, HashSet};
use std::future::IntoFuture;
use std::num::NonZeroU64;
use std::str::FromStr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time;

use writer::maybe_lazy_cast_reader;

use crate::datafusion::TokioDeltaScan;
use crate::error::{DeltaProtocolError, PythonError, to_rt_err};
use crate::features::TableFeatures;
use crate::filesystem::FsConfig;
use crate::merge::PyMergeBuilder;
use crate::query::PyQueryBuilder;
use crate::reader::convert_stream_to_reader;
use crate::schema::{Field, schema_to_pyobject};
use crate::utils::rt;
use crate::writer::to_lazy_table;

#[global_allocator]
#[cfg(all(
    target_family = "unix",
    not(target_os = "emscripten"),
    not(target_os = "freebsd")
))]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[global_allocator]
#[cfg(any(not(target_family = "unix"), target_os = "emscripten"))]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

// On FreeBSD, neither jemallocator nor mimalloc is set as global allocator.
// jemallocator fails its dlsym(RTLD_NEXT, "pthread_create") init under
// FreeBSD's threading model (see python/Cargo.toml comment). The Rust
// system allocator is used by default; FreeBSD's libc malloc is
// jemalloc-derived already, so there is no performance regression.

#[derive(FromPyObject)]
enum PartitionFilterValue {
    Single(PyBackedStr),
    Multiple(Vec<PyBackedStr>),
}

/// One conjunction (AND group) of `(column, op, value)` filter tuples. The
/// Python side always sends filters as a list of these, i.e. in disjunctive
/// normal form; a lone conjunction arrives as a single-element list.
type PyFilterConjunction = Vec<(PyBackedStr, PyBackedStr, PartitionFilterValue)>;

/// The file pruning predicate of the listing APIs: a SQL string, or tuple
/// filters in disjunctive normal form.
#[derive(FromPyObject)]
enum PyFilePruningPredicate {
    Sql(String),
    Dnf(Vec<PyFilterConjunction>),
}

#[pyclass(module = "deltalake._internal", frozen)]
struct RawDeltaTable {
    /// The internal reference to the table is guarded by a Mutex to allow for re-using the same
    /// [DeltaTable] instance across multiple Python threads
    _table: Arc<Mutex<deltalake::DeltaTable>>,
    // storing the config additionally on the table helps us make pickling work.
    _config: FsConfig,
}

type CommitInfo = deltalake::kernel::models::CommitInfo;

/// Iterator over a table's commit infos, newest first, yielded as JSON strings.
///
/// A background task owns a clone of the table and pushes commit infos through a
/// bounded channel, so commit files are only read as Python consumes the iterator.
#[pyclass(module = "deltalake._internal", name = "CommitInfoIterator", frozen)]
struct CommitInfoIterator {
    latest_version: Version,
    state: Mutex<CommitInfoIteratorState>,
}

struct CommitInfoIteratorState {
    first: Option<CommitInfo>,
    rx: Option<tokio::sync::mpsc::Receiver<DeltaResult<CommitInfo>>>,
}

#[pymethods]
impl CommitInfoIterator {
    /// Version of the newest commit yielded by this iterator.
    #[getter]
    fn latest_version(&self) -> Version {
        self.latest_version
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<String>> {
        let commit = py.detach(|| -> PyResult<Option<CommitInfo>> {
            let mut state = self.state.lock().map_err(to_rt_err)?;
            if let Some(commit) = state.first.take() {
                return Ok(Some(commit));
            }
            let Some(rx) = state.rx.as_mut() else {
                return Ok(None);
            };
            match rt().block_on(rx.recv()) {
                Some(Ok(commit)) => Ok(Some(commit)),
                Some(Err(err)) => {
                    state.rx = None;
                    Err(PythonError::from(err).into())
                }
                None => {
                    state.rx = None;
                    Ok(None)
                }
            }
        })?;
        commit
            .map(|commit| serde_json::to_string(&commit).map_err(to_rt_err))
            .transpose()
    }
}

#[pyclass(frozen, get_all)]
struct RawDeltaTableMetaData {
    id: String,
    name: Option<String>,
    description: Option<String>,
    partition_columns: Vec<String>,
    created_time: Option<i64>,
    configuration: HashMap<String, String>,
    format_options: HashMap<String, String>,
}

type StringVec = Vec<String>;

const REQUIRED_DATAFUSION_PY_MAJOR: u32 = 56;
static FALLBACK_TASK_CTX_PROVIDER: OnceLock<Arc<SessionContext>> = OnceLock::new();
const MAX_OPTIMIZE_TARGET_SIZE: u64 = i64::MAX as u64;

/// Maximum number of file-level deletion vector entries per Arrow RecordBatch when returning
/// results from `DeltaTable.deletion_vectors()`.  Each entry is one (filepath, selection_vector)
/// pair, so this bounds memory per batch — not per row within a file's mask.
const DELETION_VECTOR_BATCH_SIZE: usize = 1024;

fn deletion_vector_schema() -> Arc<arrow::datatypes::Schema> {
    use arrow::datatypes::{DataType, Field, Schema};
    Arc::new(Schema::new(vec![
        // Use LargeUtf8 for filepath to be conservative about long fully-qualified URIs.
        // Python API docs intentionally expose this as `str`.
        Field::new("filepath", DataType::LargeUtf8, false),
        Field::new(
            "selection_vector",
            DataType::List(Arc::new(Field::new("item", DataType::Boolean, false))),
            false,
        ),
    ]))
}

fn parse_optimize_target_size(target_size: u64) -> PyResult<NonZeroU64> {
    let target_size = NonZeroU64::new(target_size).ok_or_else(|| {
        PyValueError::new_err(format!(
            "target_file_size must be between 1 and {MAX_OPTIMIZE_TARGET_SIZE}"
        ))
    })?;

    if target_size.get() > MAX_OPTIMIZE_TARGET_SIZE {
        return Err(PyValueError::new_err(format!(
            "target_file_size must be between 1 and {MAX_OPTIMIZE_TARGET_SIZE}"
        )));
    }

    Ok(target_size)
}

fn build_deletion_vector_batches(
    vectors: Vec<DeletionVectorSelection>,
    batch_size: usize,
) -> Result<Vec<arrow::record_batch::RecordBatch>, ArrowError> {
    use arrow::datatypes::{DataType, Field};

    if vectors.is_empty() {
        return Ok(vec![]);
    }

    let schema = deletion_vector_schema();
    let mut batches = Vec::new();
    let batch_size = batch_size.max(1);
    for chunk in vectors.chunks(batch_size) {
        let mut filepath_builder = LargeStringBuilder::new();
        let mut selection_vector_builder = ListBuilder::new(BooleanBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Boolean, false)));

        for dv in chunk {
            filepath_builder.append_value(&dv.filepath);
            for keep in &dv.keep_mask {
                selection_vector_builder.values().append_value(*keep);
            }
            selection_vector_builder.append(true);
        }

        let batch = arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(filepath_builder.finish()) as ArrayRef,
                Arc::new(selection_vector_builder.finish()) as ArrayRef,
            ],
        )?;
        batches.push(batch);
    }

    Ok(batches)
}

fn datafusion_python_version(py: Python<'_>) -> Option<String> {
    let importlib_metadata = PyModule::import(py, "importlib.metadata").ok()?;
    importlib_metadata
        .call_method1("version", ("datafusion",))
        .ok()?
        .extract()
        .ok()
}

fn datafusion_task_context_provider_from_session(
    session: Option<&Bound<'_, PyAny>>,
) -> PyResult<Option<datafusion_ffi::execution::FFI_TaskContextProvider>> {
    let Some(session) = session else {
        return Ok(None);
    };

    if !session.hasattr("__datafusion_task_context_provider__")? {
        return Ok(None);
    }

    let task_ctx_provider_obj = session
        .getattr("__datafusion_task_context_provider__")?
        .call0()?;
    let task_ctx_provider = task_ctx_provider_obj.cast::<PyCapsule>()?;

    let ptr = task_ctx_provider.pointer_checked(Some(c"datafusion_task_context_provider"))?;

    // SAFETY: pointer_checked validated the capsule name and non-null pointer.
    // The capsule contains an FFI_TaskContextProvider per the producer-side contract.
    let task_ctx_provider = unsafe {
        ptr.cast::<datafusion_ffi::execution::FFI_TaskContextProvider>()
            .as_ref()
    };
    Ok(Some(task_ctx_provider.clone()))
}

fn fallback_datafusion_task_context_provider() -> datafusion_ffi::execution::FFI_TaskContextProvider
{
    let ctx = FALLBACK_TASK_CTX_PROVIDER.get_or_init(|| Arc::new(SessionContext::new()));
    let task_ctx_provider = Arc::clone(ctx) as Arc<dyn datafusion_execution::TaskContextProvider>;
    datafusion_ffi::execution::FFI_TaskContextProvider::from(&task_ctx_provider)
}

/// Segmented impl for RawDeltaTable to avoid these methods being exposed via the pymethods macro.
///
/// In essence all these functions should be considered internal to the Rust code and not exposed
/// up to the Python layer
impl RawDeltaTable {
    /// Internal helper method which allows for acquiring the lock on the underlying
    /// [deltalake::DeltaTable] and then executing the given function parameter with the guarded
    /// reference
    ///
    /// This should only be used for read-only accesses (duh) and callers that need to modify the
    /// underlying instance should acquire the lock themselves.
    ///
    fn with_table<T>(&self, func: impl Fn(&deltalake::DeltaTable) -> PyResult<T>) -> PyResult<T> {
        match self._table.lock() {
            Ok(table) => func(&table),
            Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
        }
    }

    fn object_store(&self) -> PyResult<ObjectStoreRef> {
        self.with_table(|t| Ok(t.log_store().object_store().clone()))
    }

    fn cloned_state(&self) -> PyResult<EagerSnapshot> {
        self.with_table(|t| {
            t.snapshot()
                .map(|snapshot| snapshot.snapshot())
                .cloned()
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })
    }

    /// Resolve the file pruning predicate of the listing APIs into a kernel
    /// predicate.
    fn resolve_files_predicate(
        &self,
        predicate: Option<PyFilePruningPredicate>,
    ) -> PyResult<Option<PredicateRef>> {
        let resolved = match predicate {
            None => return Ok(None),
            Some(PyFilePruningPredicate::Dnf(filters)) if filters.is_empty() => return Ok(None),
            Some(PyFilePruningPredicate::Dnf(filters)) => {
                kernel_dnf_predicate(&filters, self.snapshot_schema()?.as_ref())
                    .map_err(PythonError::from)?
            }
            Some(PyFilePruningPredicate::Sql(sql)) => {
                let session = SessionContext::new();
                parse_sql_predicate_to_kernel(
                    &sql,
                    self.snapshot_schema()?.as_ref(),
                    &session.state(),
                )
                .map_err(PythonError::from)?
            }
        };
        Ok(Some(Arc::new(resolved)))
    }

    fn snapshot_schema(&self) -> PyResult<delta_kernel::schema::SchemaRef> {
        self.with_table(|t| Ok(t.snapshot().map_err(PythonError::from)?.schema().clone()))
    }

    /// Clone both the table handle and its snapshot state under a single lock acquisition.
    ///
    /// This avoids a TOCTOU gap that could occur if we called `with_table` and `cloned_state`
    /// separately (the snapshot could advance between the two calls).
    ///
    /// The full `DeltaTable` clone is needed so the caller can call
    /// `update_datafusion_session` (which registers object stores) outside the Mutex guard —
    /// holding the Mutex across async work would risk deadlocks.
    fn cloned_table_and_state(&self) -> PyResult<(deltalake::DeltaTable, EagerSnapshot)> {
        match self._table.lock() {
            Ok(table) => {
                let state = table
                    .snapshot()
                    .map(|snapshot| snapshot.snapshot())
                    .cloned()
                    .map_err(PythonError::from)
                    .map_err(PyErr::from)?;
                Ok((table.clone(), state))
            }
            Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
        }
    }

    fn log_store(&self) -> PyResult<LogStoreRef> {
        self.with_table(|t| Ok(t.log_store().clone()))
    }

    /// Deletion vectors of the live files at the paths touched by the transaction.
    fn live_deletion_vectors(
        state: &EagerSnapshot,
        log_store: &LogStoreRef,
        actions: &[Action],
    ) -> PyResult<HashMap<String, Option<DeletionVectorDescriptor>>> {
        let paths: HashSet<&str> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Add(add) => Some(add.path.as_str()),
                Action::Remove(remove) => Some(remove.path.as_str()),
                _ => None,
            })
            .collect();
        if paths.is_empty() {
            return Ok(HashMap::new());
        }

        let live = rt()
            .block_on(
                state
                    .file_views(log_store, None)
                    .try_filter_map(|file| {
                        let path = file.path();
                        let entry = paths
                            .contains(path.as_ref())
                            .then(|| (path.into_owned(), file.deletion_vector_descriptor()));
                        futures::future::ready(Ok(entry))
                    })
                    .try_collect(),
            )
            .map_err(PythonError::from)?;
        Ok(live)
    }

    fn set_state(&self, state: Option<DeltaTableState>) -> PyResult<()> {
        let mut original = self
            ._table
            .lock()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        original.state = state;
        Ok(())
    }
}

#[pymethods]
impl RawDeltaTable {
    #[new]
    #[pyo3(signature = (table_uri, version = None, storage_options = None))]
    fn new(
        py: Python,
        table_uri: &str,
        version: Option<Version>,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        py.detach(|| {
            let table_url = deltalake::table::builder::parse_table_uri(table_uri)
                .map_err(error::PythonError::from)?;
            let mut builder = deltalake::DeltaTableBuilder::from_url(table_url)
                .map_err(error::PythonError::from)?
                .with_io_runtime(IORuntime::default());
            let options = storage_options.clone().unwrap_or_default();
            if let Some(storage_options) = storage_options {
                builder = builder.with_storage_options(storage_options)
            }
            if let Some(version) = version {
                builder = builder.with_version(version)
            }

            let table = rt().block_on(builder.load()).map_err(PythonError::from)?;
            Ok(RawDeltaTable {
                _config: FsConfig {
                    root_url: table.table_url().clone(),
                    options,
                },
                _table: Arc::new(Mutex::new(table)),
            })
        })
    }

    #[pyo3(signature = (table_uri, storage_options = None))]
    #[staticmethod]
    pub fn is_deltatable(
        py: Python,
        table_uri: &str,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<bool> {
        let Some(mut builder) = deltalake::table::builder::parse_table_uri(table_uri)
            .ok()
            .and_then(|url| deltalake::DeltaTableBuilder::from_url(url).ok())
        else {
            return Ok(false);
        };
        if let Some(storage_options) = storage_options {
            builder = builder.with_storage_options(storage_options)
        }
        py.detach(|| {
            Ok(rt()
                .block_on(async {
                    match builder.build() {
                        Ok(table) => table.verify_deltatable_existence().await,
                        Err(err) => Err(err),
                    }
                })
                .map_err(PythonError::from)?)
        })
    }

    pub fn table_uri(&self) -> PyResult<String> {
        self.with_table(|t| Ok(t.table_url().to_string()))
    }

    pub fn version(&self) -> PyResult<Option<Version>> {
        self.with_table(|t| Ok(t.version()))
    }

    pub fn table_config(&self) -> (bool, usize, bool) {
        // Report the loading behavior retained for compatibility.
        let log_buffer_size = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            * 4;
        (false, log_buffer_size, false)
    }

    pub fn metadata(&self) -> PyResult<RawDeltaTableMetaData> {
        let metadata = self.with_table(|t| {
            let snapshot = t
                .snapshot()
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            Ok(snapshot.metadata().clone())
        })?;
        Ok(RawDeltaTableMetaData {
            id: metadata.id().to_string(),
            name: metadata.name().map(String::from),
            description: metadata.description().map(String::from),
            partition_columns: metadata.partition_columns().to_vec(),
            created_time: metadata.created_time(),
            configuration: metadata.configuration().clone(),
            format_options: metadata.format_options().clone(),
        })
    }

    pub fn protocol_versions(&self) -> PyResult<(i32, i32, Option<StringVec>, Option<StringVec>)> {
        let table_protocol = self.with_table(|t| {
            let snapshot = t
                .snapshot()
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            Ok(snapshot.protocol().clone())
        })?;
        Ok((
            table_protocol.min_reader_version(),
            table_protocol.min_writer_version(),
            table_protocol.writer_features().and_then(|features| {
                let empty_set = !features.is_empty();
                empty_set.then(|| {
                    features
                        .iter()
                        .map(|v| v.to_string())
                        .collect::<Vec<String>>()
                })
            }),
            table_protocol.reader_features().and_then(|features| {
                let empty_set = !features.is_empty();
                empty_set.then(|| {
                    features
                        .iter()
                        .map(|v| v.to_string())
                        .collect::<Vec<String>>()
                })
            }),
        ))
    }

    /// Load the internal [RawDeltaTable] with the table state from the specified `version`
    ///
    /// This will acquire the internal lock since it is a mutating operation!
    pub fn load_version(&self, py: Python, version: Version) -> PyResult<()> {
        py.detach(|| {
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                let mut table = self
                    ._table
                    .lock()
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                (*table)
                    .load_version(version)
                    .await
                    .map_err(PythonError::from)
                    .map_err(PyErr::from)
            })
        })
    }

    /// Retrieve the latest version from the internally loaded table state
    pub fn get_latest_version(&self, py: Python) -> PyResult<Version> {
        py.detach(|| {
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                match self._table.lock() {
                    Ok(table) => table
                        .get_latest_version()
                        .await
                        .map_err(PythonError::from)
                        .map_err(PyErr::from),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })
    }

    fn get_num_index_cols(&self) -> PyResult<i32> {
        self.with_table(|t| {
            let n_cols = t
                .snapshot()
                .map_err(PythonError::from)?
                .config()
                .num_indexed_cols();
            Ok(match n_cols {
                DataSkippingNumIndexedCols::NumColumns(n_cols) => n_cols as i32,
                DataSkippingNumIndexedCols::AllColumns => -1,
            })
        })
    }

    fn get_stats_columns(&self) -> PyResult<Option<Vec<String>>> {
        self.with_table(|t| {
            Ok(t.snapshot()
                .map_err(PythonError::from)?
                .config()
                .data_skipping_stats_columns
                .as_ref()
                .map(|v| v.iter().map(|s| s.to_string()).collect::<Vec<String>>()))
        })
    }

    pub fn load_with_datetime(&self, py: Python, ds: &str) -> PyResult<()> {
        py.detach(|| {
            let datetime =
                DateTime::<Utc>::from(DateTime::<FixedOffset>::parse_from_rfc3339(ds).map_err(
                    |err| PyValueError::new_err(format!("Failed to parse datetime string: {err}")),
                )?);
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                let mut table = self
                    ._table
                    .lock()
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
                (*table)
                    .load_with_datetime(datetime)
                    .await
                    .map_err(PythonError::from)
                    .map_err(PyErr::from)
            })
        })
    }

    #[pyo3(signature = (file_pruning_predicate=None))]
    pub fn files(
        &self,
        py: Python,
        file_pruning_predicate: Option<PyFilePruningPredicate>,
    ) -> PyResult<Vec<String>> {
        let filter = self.resolve_files_predicate(file_pruning_predicate)?;
        py.detach(|| {
            if let Some(filter) = filter {
                self.with_table(|t| {
                    rt().block_on(async {
                        t.get_active_add_actions_by_predicate(Some(filter.clone()))
                            .map_ok(|view| view.object_store_path().to_string())
                            .try_collect()
                            .await
                            .map_err(PythonError::from)
                            .map_err(PyErr::from)
                    })
                })
            } else {
                match self._table.lock() {
                    Ok(table) => Ok(table
                        .get_file_uris()
                        .map_err(PythonError::from)?
                        .map(|f| f.to_string())
                        .collect()),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            }
        })
    }

    #[pyo3(signature = (file_pruning_predicate=None))]
    pub fn file_uris(
        &self,
        file_pruning_predicate: Option<PyFilePruningPredicate>,
    ) -> PyResult<Vec<String>> {
        let filter = self.resolve_files_predicate(file_pruning_predicate)?;
        if let Some(filter) = filter {
            self.with_table(|t| {
                rt().block_on(async {
                    let paths: Vec<_> = t
                        .get_active_add_actions_by_predicate(Some(filter.clone()))
                        .map_ok(|view| view.object_store_path())
                        .try_collect()
                        .await
                        .map_err(PythonError::from)?;
                    Ok(paths
                        .iter()
                        .map(|path| t.log_store().to_uri(path))
                        .collect())
                })
            })
        } else {
            self.with_table(|t| {
                Ok(t.get_file_uris()
                    .map_err(PythonError::from)
                    .map_err(PyErr::from)?
                    .collect::<Vec<String>>())
            })
        }
    }

    #[getter]
    pub fn schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let schema = self.with_table(|t| {
            let snapshot = t
                .snapshot()
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            Ok(snapshot.schema().clone())
        })?;
        schema_to_pyobject(schema, py)
    }

    /// Run the Vacuum command on the Delta Table: list and delete files no longer referenced
    /// by the Delta table and are older than the retention threshold.
    #[pyo3(signature = (
        dry_run,
        retention_hours = None,
        enforce_retention_duration = true,
        commit_properties=None,
        post_commithook_properties=None,
        full = false,
        keep_versions = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    pub fn vacuum(
        &self,
        py: Python,
        dry_run: bool,
        retention_hours: Option<u64>,
        enforce_retention_duration: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
        full: bool,
        keep_versions: Option<Vec<Version>>,
    ) -> PyResult<Vec<String>> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .vacuum()
                .with_enforce_retention_duration(enforce_retention_duration)
                .with_dry_run(dry_run);

            if full {
                cmd = cmd.with_mode(VacuumMode::Full);
            }

            if let Some(retention_period) = retention_hours {
                cmd = cmd.with_retention_period(Duration::hours(retention_period as i64));
            }

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            if let Some(keep_versions_vec) = keep_versions {
                cmd = cmd.with_keep_versions(keep_versions_vec.as_slice());
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(metrics.files_deleted)
    }

    /// Run the UPDATE command on the Delta Table
    #[pyo3(signature = (
        updates,
        predicate=None,
        writer_properties=None,
        safe_cast = false,
        commit_properties = None,
        post_commithook_properties=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    pub fn update(
        &self,
        py: Python,
        updates: HashMap<String, String>,
        predicate: Option<String>,
        writer_properties: Option<PyWriterProperties>,
        safe_cast: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.update().with_safe_cast(safe_cast);

            if let Some(writer_props) = writer_properties {
                cmd = cmd.with_writer_properties(
                    set_writer_properties(writer_props, &DEFAULT_PARQUET_PROPERTIES)
                        .map_err(PythonError::from)?,
                );
            }

            for (col_name, expression) in updates {
                cmd = cmd.with_update(col_name.clone(), expression.clone());
            }

            if let Some(update_predicate) = predicate {
                cmd = cmd.with_predicate(update_predicate);
            }

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    /// Run compact optimize on the Delta Table while preserving partition-local file order.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        partition_filters = None,
        target_size = None,
        max_concurrent_tasks = None,
        max_spill_size = None,
        max_temp_directory_size = None,
        min_commit_interval = None,
        writer_properties=None,
        commit_properties=None,
        post_commithook_properties=None
    ))]
    #[allow(clippy::too_many_arguments)]
    pub fn compact_optimize(
        &self,
        py: Python,
        partition_filters: Option<PyFilterConjunction>,
        target_size: Option<u64>,
        max_concurrent_tasks: Option<usize>,
        max_spill_size: Option<usize>,
        max_temp_directory_size: Option<u64>,
        min_commit_interval: Option<u64>,
        writer_properties: Option<PyWriterProperties>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd =
                table
                    .optimize()
                    .with_max_concurrent_tasks(max_concurrent_tasks.unwrap_or_else(|| {
                        std::thread::available_parallelism()
                            .map(|n| n.get())
                            .unwrap_or(1)
                    }));

            if max_spill_size.is_some() || max_temp_directory_size.is_some() {
                let session =
                    create_session_state_with_spill_config(max_spill_size, max_temp_directory_size);
                cmd = cmd.with_session_state(Arc::new(session));
            }

            if let Some(target_size) = target_size {
                let target_size = parse_optimize_target_size(target_size)?;
                cmd = cmd.with_target_size(target_size);
            }
            if let Some(commit_interval) = min_commit_interval {
                cmd = cmd.with_min_commit_interval(time::Duration::from_secs(commit_interval));
            }

            if let Some(writer_props) = writer_properties {
                cmd = cmd.with_writer_properties(
                    set_writer_properties(writer_props, &OPTIMIZE_PARQUET_PROPERTIES)
                        .map_err(PythonError::from)?,
                );
            }

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            let partition_filters = partition_filters.unwrap_or_default();
            let converted_filters =
                convert_partition_filters(&partition_filters).map_err(PythonError::from)?;
            cmd = cmd.with_filters(&converted_filters);

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    /// Run z-order variation of optimize
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (z_order_columns,
        partition_filters = None,
        target_size = None,
        max_concurrent_tasks = None,
        max_spill_size = None,
        max_temp_directory_size = None,
        min_commit_interval = None,
        writer_properties=None,
        commit_properties=None,
        post_commithook_properties=None,
    ))]
    pub fn z_order_optimize(
        &self,
        py: Python,
        z_order_columns: Vec<String>,
        partition_filters: Option<PyFilterConjunction>,
        target_size: Option<u64>,
        max_concurrent_tasks: Option<usize>,
        max_spill_size: Option<usize>,
        max_temp_directory_size: Option<u64>,
        min_commit_interval: Option<u64>,
        writer_properties: Option<PyWriterProperties>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .clone()
                .optimize()
                .with_max_concurrent_tasks(max_concurrent_tasks.unwrap_or_else(|| {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(1)
                }))
                .with_type(OptimizeType::ZOrder(z_order_columns));

            if max_spill_size.is_some() || max_temp_directory_size.is_some() {
                let session =
                    create_session_state_with_spill_config(max_spill_size, max_temp_directory_size);
                cmd = cmd.with_session_state(Arc::new(session));
            }

            if let Some(target_size) = target_size {
                let target_size = parse_optimize_target_size(target_size)?;
                cmd = cmd.with_target_size(target_size);
            }
            if let Some(commit_interval) = min_commit_interval {
                cmd = cmd.with_min_commit_interval(time::Duration::from_secs(commit_interval));
            }

            if let Some(writer_props) = writer_properties {
                cmd = cmd.with_writer_properties(
                    set_writer_properties(writer_props, &OPTIMIZE_PARQUET_PROPERTIES)
                        .map_err(PythonError::from)?,
                );
            }

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            let partition_filters = partition_filters.unwrap_or_default();
            let converted_filters =
                convert_partition_filters(&partition_filters).map_err(PythonError::from)?;
            cmd = cmd.with_filters(&converted_filters);

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    #[pyo3(signature = (fields, commit_properties=None, post_commithook_properties=None))]
    pub fn add_columns(
        &self,
        py: Python,
        fields: Vec<Field>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.add_columns();

            let new_fields = fields
                .iter()
                .map(|v| v.inner.clone())
                .collect::<Vec<StructField>>();

            cmd = cmd.with_fields(new_fields);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (
        feature, allow_protocol_versions_increase, commit_properties=None, post_commithook_properties=None
    ))]
    pub fn add_feature(
        &self,
        py: Python,
        feature: Vec<TableFeatures>,
        allow_protocol_versions_increase: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .add_feature()
                .with_features(feature)
                .with_allow_protocol_versions_increase(allow_protocol_versions_increase);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (constraints, commit_properties=None, post_commithook_properties=None))]
    pub fn add_constraints(
        &self,
        py: Python,
        constraints: HashMap<String, String>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.add_constraint();

            cmd = cmd.with_constraints(constraints);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (name, raise_if_not_exists, commit_properties=None, post_commithook_properties=None))]
    pub fn drop_constraints(
        &self,
        py: Python,
        name: String,
        raise_if_not_exists: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .drop_constraints()
                .with_constraint(name)
                .with_raise_if_not_exists(raise_if_not_exists);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (column_name, commit_properties=None, post_commithook_properties=None))]
    pub fn drop_column_not_null(
        &self,
        py: Python,
        column_name: String,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.drop_column_not_null().with_column(column_name);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3()]
    pub fn generate(&self, py: Python) -> PyResult<()> {
        py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            rt().block_on(async { table.generate().await })
                .map_err(PythonError::from)?;
            Ok(())
        })
    }

    #[pyo3(signature = (
        starting_version = None,
        ending_version = None,
        starting_timestamp = None,
        ending_timestamp = None,
        columns = None,
        predicate = None,
        allow_out_of_range = false,
    ))]
    #[allow(clippy::too_many_arguments)]
    pub fn load_cdf(
        &self,
        py: Python,
        starting_version: Option<Version>,
        ending_version: Option<Version>,
        starting_timestamp: Option<String>,
        ending_timestamp: Option<String>,
        columns: Option<Vec<String>>,
        predicate: Option<String>,
        allow_out_of_range: bool,
    ) -> PyResult<Arro3RecordBatchReader> {
        py.detach(|| {
            let ctx = SessionContext::new();
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.scan_cdf();

            if let Some(sv) = starting_version {
                cmd = cmd.with_starting_version(sv);
            }
            if let Some(ev) = ending_version {
                cmd = cmd.with_ending_version(ev);
            }
            if let Some(st) = starting_timestamp {
                let starting_ts: DateTime<Utc> = DateTime::<Utc>::from_str(&st)
                    .map_err(|pe| PyValueError::new_err(pe.to_string()))?
                    .to_utc();
                cmd = cmd.with_starting_timestamp(starting_ts);
            }
            if let Some(et) = ending_timestamp {
                let ending_ts = DateTime::<Utc>::from_str(&et)
                    .map_err(|pe| PyValueError::new_err(pe.to_string()))?
                    .to_utc();
                cmd = cmd.with_ending_timestamp(ending_ts);
            }

            if allow_out_of_range {
                cmd = cmd.with_allow_out_of_range();
            }

            let table_provider: Arc<dyn TableProvider> =
                Arc::new(DeltaCdfTableProvider::try_new(cmd).map_err(PythonError::from)?);

            let table_name: String = "source".to_string();

            ctx.register_table(table_name.clone(), table_provider)
                .map_err(PythonError::from)?;
            let select_string = if let Some(columns) = columns {
                columns.join(", ")
            } else {
                "*".to_string()
            };

            let sql = if let Some(predicate) = predicate {
                format!("SELECT {select_string} FROM `{table_name}` WHERE ({predicate}) ")
            } else {
                format!("SELECT {select_string} FROM `{table_name}`")
            };

            let stream = rt()
                .block_on(async { ctx.sql(&sql).await?.execute_stream().await })
                .map_err(PythonError::from)?;

            let stream = convert_stream_to_reader(stream);
            Ok(stream.into())
        })
    }

    #[pyo3(signature = (columns=None, predicate=None))]
    pub fn scan(
        &self,
        py: Python,
        columns: Option<Vec<String>>,
        predicate: Option<String>,
    ) -> PyResult<Arro3RecordBatchReader> {
        let snapshot = self.cloned_state()?;
        let log_store = self.log_store()?;

        py.detach(|| {
            // Same session setup as PyQueryBuilder::register: a Delta-tuned context
            // with the table's object store registered so non-local storage works.
            let ctx = DeltaSessionContext::new().into_inner();
            ctx.register_object_store(log_store.root_url(), log_store.root_object_store());

            let config = DeltaScanConfig::new().with_wrap_partition_values(false);
            let provider =
                Arc::new(DeltaScanNext::new(snapshot.clone(), config).map_err(PythonError::from)?)
                    as Arc<dyn TableProvider>;

            let mut df = ctx.read_table(provider).map_err(PythonError::from)?;
            if let Some(predicate) = &predicate {
                let expr = snapshot
                    .parse_predicate_expression(predicate, &ctx.state())
                    .map_err(PythonError::from)?;
                df = df.filter(expr).map_err(PythonError::from)?;
            }
            if let Some(columns) = &columns {
                let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
                df = df.select_columns(&columns).map_err(PythonError::from)?;
            }

            let stream = rt()
                .block_on(df.execute_stream())
                .map_err(PythonError::from)?;
            Ok(convert_stream_to_reader(stream).into())
        })
    }

    pub fn deletion_vectors(&self, py: Python) -> PyResult<Arro3RecordBatchReader> {
        py.detach(|| {
            let (table, state) = self.cloned_table_and_state()?;

            // Fresh session — same pattern as load_cdf.  The session only needs
            // the table's object stores registered so the scan engine can read files.
            let ctx = SessionContext::new();
            let session_state = ctx.state();
            table
                .update_datafusion_session(&session_state)
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;

            let scan = DeltaScanNext::new(state, DeltaScanConfig::default())
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            let vectors = rt()
                .block_on(scan.deletion_vectors(&session_state))
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;

            let batches = build_deletion_vector_batches(vectors, DELETION_VECTOR_BATCH_SIZE)
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;

            let reader: Box<dyn deltalake::arrow::array::RecordBatchReader + Send> = Box::new(
                RecordBatchIterator::new(batches.into_iter().map(Ok), deletion_vector_schema()),
            );
            Ok(reader.into())
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        source,
        batch_schema,
        predicate,
        source_alias = None,
        target_alias = None,
        merge_schema = false,
        safe_cast = false,
        streamed_exec = false,
        max_spill_size = None,
        max_temp_directory_size = None,
        writer_properties = None,
        post_commithook_properties = None,
        commit_properties = None,
    ))]
    pub fn create_merge_builder(
        &self,
        py: Python,
        source: PyRecordBatchReader,
        batch_schema: PyArrowSchema,
        predicate: String,
        source_alias: Option<String>,
        target_alias: Option<String>,
        merge_schema: bool,
        safe_cast: bool,
        streamed_exec: bool,
        max_spill_size: Option<usize>,
        max_temp_directory_size: Option<u64>,
        writer_properties: Option<PyWriterProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
        commit_properties: Option<PyCommitProperties>,
    ) -> PyResult<PyMergeBuilder> {
        py.detach(|| {
            Ok(PyMergeBuilder::new(
                self.log_store()?,
                self.cloned_state()?,
                source,
                batch_schema,
                predicate,
                source_alias,
                target_alias,
                merge_schema,
                safe_cast,
                streamed_exec,
                max_spill_size,
                max_temp_directory_size,
                writer_properties,
                post_commithook_properties,
                commit_properties,
            )
            .map_err(PythonError::from)?)
        })
    }

    #[pyo3(signature=(
        merge_builder
    ))]
    pub fn merge_execute(
        &self,
        py: Python,
        merge_builder: &mut PyMergeBuilder,
    ) -> PyResult<String> {
        py.detach(|| {
            let (table, metrics) = merge_builder.execute().map_err(PythonError::from)?;
            self.set_state(table.state)?;
            Ok(metrics)
        })
    }

    // Run the restore command on the Delta Table: restore table to a given version or datetime
    #[pyo3(signature = (
        target, *, ignore_missing_files = false, protocol_downgrade_allowed = false, commit_properties=None, post_commithook_properties=None
    ))]
    pub fn restore(
        &self,
        py: Python,
        target: Option<&Bound<'_, PyAny>>,
        ignore_missing_files: bool,
        protocol_downgrade_allowed: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let mut version_to_restore = None;
        let mut datetime_to_restore = None;
        if let Some(val) = target {
            if let Ok(version) = val.extract::<Version>() {
                version_to_restore = Some(version);
            }
            if let Ok(ds) = val.extract::<PyBackedStr>() {
                let datetime = DateTime::<Utc>::from(
                    DateTime::<FixedOffset>::parse_from_rfc3339(ds.as_ref()).map_err(|err| {
                        PyValueError::new_err(format!("Failed to parse datetime string: {err}"))
                    })?,
                );
                datetime_to_restore = Some(datetime);
            }
        }

        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.restore();
            if let Some(version) = version_to_restore {
                cmd = cmd.with_version_to_restore(version)
            }
            if let Some(datetime) = datetime_to_restore {
                cmd = cmd.with_datetime_to_restore(datetime)
            }
            cmd = cmd.with_ignore_missing_files(ignore_missing_files);
            cmd = cmd.with_protocol_downgrade_allowed(protocol_downgrade_allowed);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    /// Run the History command on the Delta Table: Returns provenance information,
    /// including the operation, user, and so on, for each write to a table.
    ///
    /// Returns a lazy [CommitInfoIterator] whose `latest_version` is the version of
    /// the most recent commit it yields, captured under the same lock as the table
    /// snapshot so concurrent writes cannot shift the version numbering on the Python
    /// side. See https://github.com/delta-io/delta-rs/issues/4488.
    #[pyo3(signature = (limit=None))]
    pub fn history(&self, py: Python<'_>, limit: Option<usize>) -> PyResult<CommitInfoIterator> {
        let (table, latest_version) = {
            let table = self._table.lock().map_err(to_rt_err)?;
            let version = table.version().ok_or_else(|| {
                PyRuntimeError::new_err(
                    "table snapshot is not loaded; cannot determine history version",
                )
            })?;
            (table.clone(), version)
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        rt().spawn(async move {
            let mut commits = table.history(limit);
            while let Some(commit) = commits.try_next().await.transpose() {
                let failed = commit.is_err();
                if tx.send(commit).await.is_err() || failed {
                    break;
                }
            }
        });

        // The log listing includes commits newer than the snapshot, so it must finish
        // before returning; otherwise a later write would shift the version numbering.
        let (first, rx) = match py.detach(|| rt().block_on(rx.recv())) {
            Some(Ok(commit)) => (Some(commit), Some(rx)),
            Some(Err(err)) => return Err(PythonError::from(err).into()),
            None => (None, None),
        };
        Ok(CommitInfoIterator {
            latest_version,
            state: Mutex::new(CommitInfoIteratorState { first, rx }),
        })
    }

    /// Incrementally update the table snapshot to the latest committed version.
    ///
    /// Releases the Python GIL while the async table update runs.
    pub fn update_incremental(&self, py: Python) -> PyResult<()> {
        py.detach(|| {
            // `DeltaTable::update_incremental` mutates the cached table in place, and the
            // guard must live until the async update finishes.
            #[allow(clippy::await_holding_lock)]
            #[allow(deprecated)]
            rt().block_on(async {
                let mut table = self
                    ._table
                    .lock()
                    .map_err(|e| DeltaTableError::Generic(e.to_string()))?;
                (*table).update_incremental(None).await
            })
            .map_err(PythonError::from)
            .map_err(PyErr::from)
        })
    }

    #[pyo3(signature = (schema, file_pruning_predicate=None))]
    pub fn dataset_partitions<'py>(
        &self,
        py: Python<'py>,
        schema: PyArrowSchema,
        file_pruning_predicate: Option<PyFilePruningPredicate>,
    ) -> PyResult<Vec<(String, Option<Bound<'py, PyAny>>)>> {
        let path_set = if file_pruning_predicate.is_some() {
            Some(HashSet::<_>::from_iter(
                self.files(py, file_pruning_predicate)?.iter().cloned(),
            ))
        } else {
            None
        };
        let stats_cols = self.get_stats_columns()?;
        let num_index_cols = self.get_num_index_cols()?;

        let schema = schema.into_inner();

        let inclusion_stats_cols = if let Some(stats_cols) = stats_cols {
            stats_cols
        } else if num_index_cols == -1 {
            schema
                .fields()
                .iter()
                .map(|v| v.name().clone())
                .collect::<Vec<_>>()
        } else if num_index_cols >= 0 {
            let mut fields = vec![];
            for idx in 0..(min(num_index_cols as usize, schema.fields.len())) {
                fields.push(schema.field(idx).name().clone())
            }
            fields
        } else {
            return Err(PythonError::from(DeltaTableError::generic(
                "Couldn't construct list of fields for file stats expression gatherings",
            )))?;
        };

        self.cloned_state()?
            .log_data()
            .iter()
            .filter_map(|f| {
                let path = f.path().to_string();
                match &path_set {
                    Some(path_set) => path_set.contains(&path).then_some((path, f)),
                    None => Some((path, f)),
                }
            })
            .map(|(path, f)| {
                let expression =
                    filestats_to_expression_next(py, &schema, &inclusion_stats_cols, f)?;
                Ok((path, expression))
            })
            .collect()
    }

    #[pyo3(signature = (file_pruning_predicate=None))]
    fn get_active_partitions<'py>(
        &self,
        file_pruning_predicate: Option<PyFilePruningPredicate>,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyFrozenSet>> {
        let schema = self.with_table(|t| {
            let snapshot = t
                .snapshot()
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            Ok(snapshot.schema().clone())
        })?;
        let metadata = self.with_table(|t| {
            let snapshot = t
                .snapshot()
                .map_err(PythonError::from)
                .map_err(PyErr::from)?;
            Ok(snapshot.metadata().clone())
        })?;
        let column_names: HashSet<&str> =
            schema.fields().map(|field| field.name().as_str()).collect();
        let partition_columns: HashSet<&str> = metadata
            .partition_columns()
            .iter()
            .map(|col| col.as_str())
            .collect();

        if let Some(PyFilePruningPredicate::Dnf(filters)) = &file_pruning_predicate {
            let unknown_columns: Vec<&PyBackedStr> = filters
                .iter()
                .flatten()
                .map(|(column_name, _, _)| column_name)
                .filter(|column_name| {
                    let column_name: &'_ str = column_name.as_ref();
                    !column_names.contains(column_name)
                })
                .collect();
            if !unknown_columns.is_empty() {
                return Err(PyValueError::new_err(format!(
                    "Filters include columns that are not in table schema: {unknown_columns:?}"
                )));
            }
        }

        let filter = self.resolve_files_predicate(file_pruning_predicate)?;

        let partition_columns: Vec<&str> = partition_columns.into_iter().collect();
        let partition_column_keys: Vec<(&str, String)> = partition_columns
            .iter()
            .map(|col| {
                let physical_name = schema
                    .field(col)
                    .and_then(|field| {
                        field
                            .metadata()
                            .get("delta.columnMapping.physicalName")
                            .and_then(|value| match value {
                                MetadataValue::String(name) => Some(name.clone()),
                                _ => None,
                            })
                    })
                    .unwrap_or_else(|| (*col).to_string());
                (*col, physical_name)
            })
            .collect();

        let state = self.cloned_state()?;
        let log_store = self.log_store()?;
        let adds: Vec<_> = rt()
            .block_on(async { state.file_views(&log_store, filter).try_collect().await })
            .map_err(PythonError::from)?;
        let active_partitions: HashSet<Vec<(&str, Option<String>)>> = adds
            .iter()
            .flat_map(|add| {
                let partition_values = add.partition_values_map();
                Ok::<_, PythonError>(
                    partition_column_keys
                        .iter()
                        .map(|(logical_name, physical_name)| {
                            (
                                *logical_name,
                                partition_values
                                    .get(physical_name.as_str())
                                    .cloned()
                                    .flatten(),
                            )
                        })
                        .collect(),
                )
            })
            .collect();

        let active_partitions = active_partitions
            .into_iter()
            .map(|part| PyFrozenSet::new(py, part.iter()))
            .collect::<Result<Vec<Bound<'py, _>>, PyErr>>()?;
        PyFrozenSet::new(py, &active_partitions)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        actions,
        mode,
        partition_by,
        schema,
        partitions_filters=None,
        commit_properties=None,
        post_commithook_properties=None,
    ))]
    fn create_write_transaction(
        &self,
        py: Python,
        actions: Vec<PyFileAction>,
        mode: &str,
        partition_by: Vec<String>,
        schema: PyRef<PySchema>,
        partitions_filters: Option<PyFilterConjunction>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let schema = schema.as_ref().inner_type.clone();
        py.detach(|| {
            let mode = mode.parse().map_err(PythonError::from)?;

            let (state, log_store) = self.with_table(|t| {
                let snapshot = t.snapshot().map_err(PythonError::from)?;
                Ok((snapshot.snapshot().clone(), t.log_store().clone()))
            })?;
            let config = state.table_configuration();
            let deletion_vectors_supported = config.is_feature_supported(&TableFeature::DeletionVectors);
            let deletion_vectors_enabled = config.is_feature_enabled(&TableFeature::DeletionVectors);
            let existing_schema = state.schema();

            let mut commit_actions: Vec<Action> = actions
                .iter()
                .map(|action| match action {
                    PyFileAction::Add(add) => Action::Add(add.into()),
                    PyFileAction::Remove(remove) => Action::Remove(remove.into()),
                })
                .collect();

            let has_removes = commit_actions
                .iter()
                .any(|action| matches!(action, Action::Remove(_)));
            if has_removes && matches!(mode, SaveMode::Overwrite) {
                return Err(PyValueError::new_err(
                    "RemoveAction is not supported with mode='overwrite'; overwrite already removes the existing files that match the partition filters",
                ));
            }

            let live_deletion_vectors = if deletion_vectors_supported {
                Self::live_deletion_vectors(&state, &log_store, &commit_actions)?
            } else {
                if commit_actions.iter().any(|action| {
                    matches!(action, Action::Remove(remove) if remove.deletion_vector.is_some())
                }) {
                    return Err(PyValueError::new_err(
                        "Cannot remove a file with a deletion vector unless the table supports the deletionVectors feature",
                    ));
                }
                HashMap::new()
            };

            match mode {
                SaveMode::Overwrite => {
                    let partitions_filters = partitions_filters.unwrap_or_default();
                    let converted_filters = convert_partition_filters(&partitions_filters)
                        .map_err(PythonError::from)?;

                    let filter = if converted_filters.is_empty() {
                        None
                    } else {
                        Some(Arc::new(
                            conjunction_to_kernel_predicate(
                                &converted_filters,
                                state.schema().as_ref(),
                            )
                            .map_err(PythonError::from)?,
                        ) as PredicateRef)
                    };
                    let add_actions: Vec<_> = rt()
                        .block_on(async {
                            state.file_views(&log_store, filter).try_collect().await
                        })
                        .map_err(PythonError::from)?;

                    for old_add in add_actions {
                        let remove_action = Action::Remove(old_add.remove_action(true));
                        commit_actions.push(remove_action);
                    }

                    // Update metadata with new schema
                    if &schema != existing_schema.as_ref() {
                        let metadata = state
                            .metadata()
                            .clone()
                            .with_schema(&schema)
                            .map_err(DeltaTableError::from)
                            .map_err(PythonError::from)?;
                        commit_actions.push(Action::Metadata(metadata));
                    }
                }
                _ => {
                    // This should be unreachable from Python
                    if &schema != existing_schema.as_ref() {
                        DeltaProtocolError::new_err("Cannot change schema except in overwrite.");
                    }
                }
            }

            prepare_write_file_actions(
                &mut commit_actions,
                &live_deletion_vectors,
                deletion_vectors_enabled,
                mode,
            )
            .map_err(PyValueError::new_err)?;

            let operation = DeltaOperation::Write {
                mode,
                partition_by: Some(partition_by),
                predicate: None,
            };

            let properties =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
                    .unwrap_or_default();

            rt().block_on(
                CommitBuilder::from(properties)
                    .with_actions(commit_actions)
                    .build(Some(&state), log_store, operation)
                    .into_future(),
            )
            .map_err(PythonError::from)?;

            Ok(())
        })
    }

    pub fn create_checkpoint(&self, py: Python) -> PyResult<()> {
        py.detach(|| {
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                match self._table.lock() {
                    Ok(table) => create_checkpoint(&table)
                        .await
                        .map_err(PythonError::from)
                        .map_err(PyErr::from),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })?;

        Ok(())
    }

    #[pyo3(signature = (starting_version, ending_version))]
    pub fn compact_logs(
        &self,
        py: Python,
        starting_version: u64,
        ending_version: u64,
    ) -> PyResult<()> {
        py.detach(|| {
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                match self._table.lock() {
                    Ok(table) => compact_logs(&table, starting_version, ending_version)
                        .await
                        .map_err(PythonError::from)
                        .map_err(PyErr::from),
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })?;

        Ok(())
    }

    pub fn cleanup_metadata(&self, py: Python) -> PyResult<()> {
        let (_result, new_state) = py.detach(|| {
            #[allow(clippy::await_holding_lock)]
            rt().block_on(async {
                match self._table.lock() {
                    Ok(table) => {
                        let result = cleanup_metadata(&table)
                            .await
                            .map_err(PythonError::from)
                            .map_err(PyErr::from)?;

                        let new_state = if result > 0 {
                            Some(
                                DeltaTableState::try_new(&table.log_store(), table.version())
                                    .await
                                    .map_err(PythonError::from)?,
                            )
                        } else {
                            None
                        };

                        Ok((result, new_state))
                    }
                    Err(e) => Err(PyRuntimeError::new_err(e.to_string())),
                }
            })
        })?;

        if new_state.is_some() {
            self.set_state(new_state)?;
        }

        Ok(())
    }
    pub fn get_add_actions(&self, flatten: bool) -> PyResult<Arro3Table> {
        let table: PyTable = self.with_table(|t| -> PyResult<PyTable> {
            let state = t.snapshot().map_err(PythonError::from)?;
            let mut batches = state
                .add_actions_batches(flatten)
                .map_err(PythonError::from)?;

            // Preserve schema on empty tables by materializing a single empty batch.
            if batches.is_empty() {
                batches.push(
                    state
                        .add_actions_table(flatten)
                        .map_err(PythonError::from)?,
                );
            }

            let schema = batches[0].schema_ref().clone();
            PyTable::try_new(batches, schema)
        })?;
        Ok(table.into())
    }

    pub fn get_add_file_sizes(&self) -> PyResult<HashMap<String, i64>> {
        self.with_table(|t| {
            let log_store = t.log_store();
            let sizes: HashMap<String, i64> = rt()
                .block_on(async {
                    t.snapshot()?
                        .snapshot()
                        .file_views(&log_store, None)
                        .map_ok(|f| (f.path().to_string(), f.size()))
                        .try_collect()
                        .await
                })
                .map_err(PythonError::from)?;
            Ok(sizes)
        })
    }

    /// Run the delete command on the delta table: delete records following a predicate and return the delete metrics.
    #[pyo3(signature = (
        predicate = None, writer_properties=None, commit_properties=None, post_commithook_properties=None
    ))]
    pub fn delete(
        &self,
        py: Python,
        predicate: Option<String>,
        writer_properties: Option<PyWriterProperties>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.delete();
            if let Some(predicate) = predicate {
                cmd = cmd.with_predicate(predicate);
            }
            if let Some(writer_props) = writer_properties {
                cmd = cmd.with_writer_properties(
                    set_writer_properties(writer_props, &DEFAULT_PARQUET_PROPERTIES)
                        .map_err(PythonError::from)?,
                );
            }
            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    #[pyo3(signature = (
        properties,
        raise_if_not_exists,
        commit_properties=None,
        post_commithook_properties=None
    ))]
    pub fn set_table_properties(
        &self,
        py: Python,
        properties: HashMap<String, String>,
        raise_if_not_exists: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .set_tbl_properties()
                .with_properties(properties)
                .with_raise_if_not_exists(raise_if_not_exists);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (name, commit_properties=None, post_commithook_properties=None))]
    pub fn set_table_name(
        &self,
        py: Python,
        name: String,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let update = TableMetadataUpdate {
            name: Some(name),
            description: None,
        };
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.update_table_metadata().with_update(update);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (
        description,
        commit_properties=None,
        post_commithook_properties=None
    ))]
    pub fn set_table_description(
        &self,
        py: Python,
        description: String,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let update = TableMetadataUpdate {
            name: None,
            description: Some(description),
        };
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.update_table_metadata().with_update(update);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    /// Execute the File System Check command (FSCK) on the delta table: removes old reference to files that
    /// have been deleted or are malformed
    #[pyo3(signature = (dry_run = true, commit_properties = None, post_commithook_properties=None))]
    pub fn repair(
        &self,
        py: Python,
        dry_run: bool,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<String> {
        let (table, metrics) = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table.filesystem_check().with_dry_run(dry_run);

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties);
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(serde_json::to_string(&metrics).unwrap())
    }

    /// Get the latest transaction version for the given application ID.
    ///
    /// Returns `None` if the application ID is not found.
    ///
    /// Releases the Python GIL while the async transaction lookup runs.
    pub fn transaction_version(&self, py: Python, app_id: String) -> PyResult<Option<i64>> {
        py.detach(|| {
            // NOTE: this will simplify once we have moved logstore onto state.
            let log_store = self.log_store()?;
            let snapshot =
                self.with_table(|t| Ok(t.snapshot().map_err(PythonError::from)?.clone()))?;
            rt().block_on(snapshot.transaction_version(log_store.as_ref(), app_id))
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })
    }

    #[pyo3(signature = (field_name, metadata, commit_properties=None, post_commithook_properties=None))]
    pub fn set_column_metadata(
        &self,
        py: Python,
        field_name: &str,
        metadata: HashMap<String, String>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let table = self._table.lock().map_err(to_rt_err)?.clone();
            let mut cmd = table
                .update_field_metadata()
                .with_field_name(field_name)
                .with_metadata(
                    metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), MetadataValue::String(v.clone())))
                        .collect(),
                );

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                cmd = cmd.with_commit_properties(commit_properties)
            }

            rt().block_on(cmd.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;
        self.set_state(table.state)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        data,
        batch_schema,
        mode,
        schema_mode=None,
        partition_by=None,
        predicate=None,
        target_file_size=None,
        name=None,
        description=None,
        configuration=None,
        format_options=None,
        writer_properties=None,
        commit_properties=None,
        post_commithook_properties=None
    ))]
    fn write(
        &self,
        py: Python,
        data: PyRecordBatchReader,
        batch_schema: PyArrowSchema,
        mode: String,
        schema_mode: Option<String>,
        partition_by: Option<Vec<String>>,
        predicate: Option<String>,
        target_file_size: Option<u64>,
        name: Option<String>,
        description: Option<String>,
        configuration: Option<HashMap<String, Option<String>>>,
        format_options: Option<HashMap<String, String>>,
        writer_properties: Option<PyWriterProperties>,
        commit_properties: Option<PyCommitProperties>,
        post_commithook_properties: Option<PyPostCommitHookProperties>,
    ) -> PyResult<()> {
        let table = py.detach(|| {
            let save_mode = mode.parse().map_err(PythonError::from)?;

            let mut builder = WriteBuilder::new(
                self.log_store()?,
                self.with_table(|t| Ok(t.state.as_ref().map(|s| s.snapshot().clone())))?,
                // Take the Option<state> since it might be the first write,
                // triggered through `write_to_deltalake`
            )
            .with_save_mode(save_mode);

            let table_provider = to_lazy_table(maybe_lazy_cast_reader(
                data.into_reader()?,
                batch_schema.into_inner(),
            ))
            .map_err(PythonError::from)?;

            let plan = LogicalPlanBuilder::scan("source", provider_as_source(table_provider), None)
                .map_err(PythonError::from)?
                .build()
                .map_err(PythonError::from)?;

            builder = builder.with_input_plan(plan);

            if let Some(schema_mode) = schema_mode {
                builder = builder.with_schema_mode(schema_mode.parse().map_err(PythonError::from)?);
            }
            if let Some(partition_columns) = partition_by {
                builder = builder.with_partition_columns(partition_columns);
            }

            if let Some(writer_props) = writer_properties {
                builder = builder.with_writer_properties(
                    set_writer_properties(writer_props, &DEFAULT_PARQUET_PROPERTIES)
                        .map_err(PythonError::from)?,
                );
            }

            if let Some(name) = &name {
                builder = builder.with_table_name(name);
            };

            if let Some(description) = &description {
                builder = builder.with_description(description);
            };

            if let Some(predicate) = predicate {
                builder = builder.with_replace_where(predicate);
            };

            if let Some(target_file_size) = target_file_size {
                let target_file_size = NonZeroU64::new(target_file_size).ok_or_else(|| {
                    PyValueError::new_err("target_file_size must be greater than 0")
                })?;
                builder = builder.with_target_file_size(Some(target_file_size));
            };

            if let Some(config) = configuration {
                builder = builder.with_configuration(config);
            };

            if let Some(format_options) = format_options {
                builder = builder.with_format_options(format_options);
            };

            if let Some(commit_properties) =
                maybe_create_commit_properties(commit_properties, post_commithook_properties)
            {
                builder = builder.with_commit_properties(commit_properties);
            };

            rt().block_on(builder.into_future())
                .map_err(PythonError::from)
                .map_err(PyErr::from)
        })?;

        self.set_state(table.state)?;
        Ok(())
    }

    #[pyo3(signature = (session=None))]
    fn __datafusion_table_provider__<'py>(
        &self,
        py: Python<'py>,
        session: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let found_version = datafusion_python_version(py);
        let found_major = found_version
            .as_deref()
            .and_then(|version| version.split('.').next()?.parse().ok());
        if found_major != Some(REQUIRED_DATAFUSION_PY_MAJOR) {
            let found = found_version.unwrap_or_else(|| "not installed".to_string());
            return Err(PyRuntimeError::new_err(format!(
                "DataFusion Python integration requires datafusion=={required}.x (found: {found}).\n\n\
This deltalake build exports a DataFusion {required}.x FFI TableProvider; mismatched majors can segfault.\n\n\
Workaround (no DataFusion-Python required): use deltalake.QueryBuilder:\n\n\
    from deltalake import DeltaTable, QueryBuilder\n\n\
    dt = DeltaTable('path/to/table')\n\
    data = QueryBuilder().register('tbl', dt).execute('SELECT * FROM tbl')\n\n\
Install datafusion=={required}.* (matching major) to use DataFusion SessionContext registration, or keep using QueryBuilder.",
                required = REQUIRED_DATAFUSION_PY_MAJOR,
            )));
        }

        let handle = rt().handle();
        let table = self.with_table(|t| Ok(t.clone()))?;

        let log_store = table.log_store();
        let object_store_url = log_store.root_url().as_object_store_url();
        let object_store = log_store.root_object_store();

        let config = DeltaScanConfig::new().with_wrap_partition_values(false);
        let snapshot = table
            .snapshot()
            .map_err(PythonError::from)?
            .snapshot()
            .clone();
        let scan = DeltaScanNext::new(snapshot, config).map_err(PythonError::from)?;
        let tokio_scan = Arc::new(
            TokioDeltaScan::new(scan, handle.clone())
                .with_object_store(object_store_url, object_store),
        ) as Arc<dyn TableProvider>;
        let task_ctx_provider = datafusion_task_context_provider_from_session(session.as_ref())?
            .unwrap_or_else(fallback_datafusion_task_context_provider);
        let provider = FFI_TableProvider::new(
            tokio_scan,
            false,
            Some(handle.clone()),
            task_ctx_provider,
            None,
        );

        PyCapsule::new_with_value(py, provider, c"datafusion_table_provider")
    }
}

fn set_post_commithook_properties(
    mut commit_properties: CommitProperties,
    post_commithook_properties: PyPostCommitHookProperties,
) -> CommitProperties {
    commit_properties =
        commit_properties.with_create_checkpoint(post_commithook_properties.create_checkpoint);
    commit_properties = commit_properties
        .with_cleanup_expired_logs(post_commithook_properties.cleanup_expired_logs);
    commit_properties
}

/// Layer the Python `WriterProperties` over `base`, the operation's own default,
/// so unset knobs keep its compression and the delta-rs `created_by`.
fn set_writer_properties(
    writer_properties: PyWriterProperties,
    base: &WriterProperties,
) -> DeltaResult<WriterProperties> {
    let mut properties = base.clone().into_builder();
    let data_page_size_limit = writer_properties.data_page_size_limit;
    let dictionary_page_size_limit = writer_properties.dictionary_page_size_limit;
    let data_page_row_count_limit = writer_properties.data_page_row_count_limit;
    let write_batch_size = writer_properties.write_batch_size;
    let max_row_group_size = writer_properties.max_row_group_size;
    let max_row_group_bytes = writer_properties.max_row_group_bytes;
    let writer_version = writer_properties.writer_version;
    let compression = writer_properties.compression;
    let statistics_truncate_length = writer_properties.statistics_truncate_length;
    let default_column_properties = writer_properties.default_column_properties;
    let column_properties = writer_properties.column_properties;

    if let Some(data_page_size) = data_page_size_limit {
        properties = properties.set_data_page_size_limit(data_page_size);
    }
    if let Some(dictionary_page_size) = dictionary_page_size_limit {
        properties = properties.set_dictionary_page_size_limit(dictionary_page_size);
    }
    if let Some(data_page_row_count) = data_page_row_count_limit {
        properties = properties.set_data_page_row_count_limit(data_page_row_count);
    }
    if let Some(batch_size) = write_batch_size {
        properties = properties.set_write_batch_size(batch_size);
    }
    if let Some(row_group_size) = max_row_group_size {
        properties = properties.set_max_row_group_row_count(Some(row_group_size));
    }
    if let Some(row_group_bytes) = max_row_group_bytes {
        properties = properties.set_max_row_group_bytes(Some(row_group_bytes));
    }
    if let Some(truncate_length) = statistics_truncate_length {
        properties = properties.set_statistics_truncate_length(Some(truncate_length));
    }
    if let Some(writer_version) = writer_version {
        let version = WriterVersion::from_str(&writer_version)
            .map_err(|err| DeltaTableError::Generic(err.to_string()))?;
        properties = properties.set_writer_version(version);
    }

    if let Some(compression) = compression {
        let compress: Compression = compression
            .parse()
            .map_err(|err: ParquetError| DeltaTableError::Generic(err.to_string()))?;

        properties = properties.set_compression(compress);
    }

    if let Some(default_column_properties) = default_column_properties {
        if let Some(dictionary_enabled) = default_column_properties.dictionary_enabled {
            properties = properties.set_dictionary_enabled(dictionary_enabled);
        }
        if let Some(statistics_enabled) = default_column_properties.statistics_enabled {
            let enabled_statistics: EnabledStatistics = statistics_enabled
                .parse()
                .map_err(|err: String| DeltaTableError::Generic(err))?;

            properties = properties.set_statistics_enabled(enabled_statistics);
        }
        if let Some(encoding) = default_column_properties.encoding {
            properties = properties
                .set_encoding(Encoding::from_str(&encoding).map_err(DeltaTableError::from)?);
            properties = properties.set_dictionary_enabled(false);
        }
        if let Some(bloom_filter_properties) = default_column_properties.bloom_filter_properties {
            if let Some(set_bloom_filter_enabled) = bloom_filter_properties.set_bloom_filter_enabled
            {
                properties = properties.set_bloom_filter_enabled(set_bloom_filter_enabled);
            }
            if let Some(bloom_filter_fpp) = bloom_filter_properties.fpp {
                properties = properties.set_bloom_filter_fpp(bloom_filter_fpp);
            }
            if let Some(bloom_filter_ndv) = bloom_filter_properties.ndv {
                properties = properties.set_bloom_filter_max_ndv(bloom_filter_ndv);
            }
        }
    }
    if let Some(column_properties) = column_properties {
        for (column_name, column_prop) in column_properties {
            if let Some(column_prop) = column_prop {
                if let Some(dictionary_enabled) = column_prop.dictionary_enabled {
                    properties = properties.set_column_dictionary_enabled(
                        column_name.clone().into(),
                        dictionary_enabled,
                    );
                }
                if let Some(statistics_enabled) = column_prop.statistics_enabled {
                    let enabled_statistics: EnabledStatistics = statistics_enabled
                        .parse()
                        .map_err(|err: String| DeltaTableError::Generic(err))?;

                    properties = properties.set_column_statistics_enabled(
                        column_name.clone().into(),
                        enabled_statistics,
                    );
                }
                if let Some(encoding) = column_prop.encoding {
                    properties = properties.set_column_encoding(
                        column_name.clone().into(),
                        Encoding::from_str(&encoding).map_err(DeltaTableError::from)?,
                    );
                    properties =
                        properties.set_column_dictionary_enabled(column_name.clone().into(), false);
                }
                if let Some(bloom_filter_properties) = column_prop.bloom_filter_properties {
                    if let Some(set_bloom_filter_enabled) =
                        bloom_filter_properties.set_bloom_filter_enabled
                    {
                        properties = properties.set_column_bloom_filter_enabled(
                            column_name.clone().into(),
                            set_bloom_filter_enabled,
                        );
                    }
                    if let Some(bloom_filter_fpp) = bloom_filter_properties.fpp {
                        properties = properties.set_column_bloom_filter_fpp(
                            column_name.clone().into(),
                            bloom_filter_fpp,
                        );
                    }
                    if let Some(bloom_filter_ndv) = bloom_filter_properties.ndv {
                        properties = properties
                            .set_column_bloom_filter_max_ndv(column_name.into(), bloom_filter_ndv);
                    }
                }
            }
        }
    }
    Ok(properties.build())
}

/// Translate DNF filter tuples into a kernel predicate.
fn kernel_dnf_predicate(
    dnf: &[PyFilterConjunction],
    table_schema: &delta_kernel::schema::StructType,
) -> Result<delta_kernel::expressions::Predicate, DeltaTableError> {
    let dnf: Vec<Vec<FilterLiteral<'_>>> = dnf
        .iter()
        .map(|conjunction| convert_partition_filters(conjunction))
        .collect::<Result<_, _>>()?;
    dnf_to_kernel_predicate(&dnf, table_schema)
}

/// Parse raw `(column, op, value)` tuples into typed filter literals borrowing
/// from the Python-backed strings.
fn convert_partition_filters(
    partitions_filters: &[(PyBackedStr, PyBackedStr, PartitionFilterValue)],
) -> Result<Vec<FilterLiteral<'_>>, DeltaTableError> {
    partitions_filters
        .iter()
        .map(|(column, op, value)| {
            let value = match value {
                PartitionFilterValue::Single(v) => FilterValue::Scalar(v.as_ref()),
                PartitionFilterValue::Multiple(vs) => {
                    FilterValue::Set(vs.iter().map(|v| v.as_ref()).collect())
                }
            };
            filter_literal(column.as_ref(), op.as_ref(), value)
        })
        .collect()
}

fn maybe_create_commit_properties(
    maybe_commit_properties: Option<PyCommitProperties>,
    post_commithook_properties: Option<PyPostCommitHookProperties>,
) -> Option<CommitProperties> {
    if maybe_commit_properties.is_none() && post_commithook_properties.is_none() {
        return None;
    }
    let mut commit_properties = CommitProperties::default();

    if let Some(commit_props) = maybe_commit_properties {
        if let Some(metadata) = commit_props.custom_metadata {
            commit_properties = commit_properties.with_metadata(metadata.into_inner());
        };

        if let Some(max_retries) = commit_props.max_commit_retries {
            commit_properties = commit_properties.with_max_retries(max_retries);
        };

        if let Some(app_transactions) = commit_props.app_transactions {
            let app_transactions = app_transactions.iter().map(Transaction::from).collect();
            commit_properties = commit_properties.with_application_transactions(app_transactions);
        }
    }

    if let Some(post_commit_hook_props) = post_commithook_properties {
        commit_properties =
            set_post_commithook_properties(commit_properties, post_commit_hook_props)
    }
    Some(commit_properties)
}

fn scalar_to_py<'py>(value: &Scalar, py_date: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    use Scalar::*;

    let py = py_date.py();
    let val = match value {
        Null(_) => py.None(),
        Boolean(val) => val.into_py_any(py)?,
        Binary(val) => val.into_py_any(py)?,
        String(val) => val.into_py_any(py)?,
        Byte(val) => val.into_py_any(py)?,
        Short(val) => val.into_py_any(py)?,
        Integer(val) => val.into_py_any(py)?,
        Long(val) => val.into_py_any(py)?,
        Float(val) => val.into_py_any(py)?,
        Double(val) => val.into_py_any(py)?,
        Timestamp(_) => {
            // pyarrow needs an explicit UTC offset to cast the scalar value to
            // pa.timestamp("us", "UTC") or pa.timestamp("ns", "UTC"), and
            // serialize() already emits one (`...Z`) for timezone-aware
            // timestamps, so the value can be passed through as-is.
            value.serialize().into_py_any(py)?
        }
        #[cfg(feature = "nanosecond-timestamps")]
        TimestampNanos(_) => value.serialize().into_py_any(py)?,
        #[cfg(feature = "nanosecond-timestamps")]
        TimestampNanosNtz(_) => {
            let value = value.serialize();
            value.into_py_any(py)?
        }
        TimestampNtz(_) => {
            let value = value.serialize();
            value.into_py_any(py)?
        }
        // NOTE: PyArrow 13.0.0 lost the ability to cast from string to date32, so
        // we have to implement that manually.
        Date(_) => {
            let date = py_date.call_method1("fromisoformat", (value.serialize(),))?;
            date.into_py_any(py)?
        }
        Decimal(_) => value.serialize().into_py_any(py)?,
        Struct(data) => {
            let py_struct = PyDict::new(py);
            for (field, value) in data.fields().iter().zip(data.values().iter()) {
                py_struct.set_item(field.name(), scalar_to_py(value, py_date)?)?;
            }
            py_struct.into_py_any(py)?
        }
        Array(_val) => todo!("how should this be converted!"),
        Map(map) => {
            let py_map = PyDict::new(py);
            for (key, value) in map.pairs() {
                py_map.set_item(scalar_to_py(key, py_date)?, scalar_to_py(value, py_date)?)?;
            }
            py_map.into_py_any(py)?
        }
        IntervalYearMonth(_) | IntervalDayTime(_) => {
            unimplemented!("Interval* types are not currently supported by the `deltalake` package")
        }
    };

    Ok(val.into_bound(py))
}

/// Create expression that file statistics guarantee to be true.
///
/// PyArrow uses this expression to determine which Dataset fragments may be
/// skipped during a scan.
///
/// Partition values are translated to equality expressions (if they are valid)
/// or is_null expression otherwise. For example, if the partition is
/// {"date": "2021-01-01", "x": null}, then the expression is:
/// field(date) = "2021-01-01" AND x IS NULL
///
/// Statistics are translated into inequalities. If there are null values, then
/// they must be OR'd with is_null.
fn filestats_to_expression_next<'py>(
    py: Python<'py>,
    schema: &SchemaRef,
    stats_columns: &[String],
    file_info: LogicalFileView,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let ds = PyModule::import(py, "pyarrow.dataset")?;
    let py_field = ds.getattr("field")?;
    let pa = PyModule::import(py, "pyarrow")?;
    let py_date = Python::import(py, "datetime")?.getattr("date")?;
    let mut expressions = Vec::new();

    let cast_to_type = |column_name: &String, value: &Bound<'py, PyAny>, schema: &ArrowSchema| {
        let column_type = schema
            .field_with_name(column_name)
            .map_err(|_| {
                PyValueError::new_err(format!("Column not found in schema: {column_name}"))
            })?
            .data_type()
            .clone();
        let column_type = PyDataType::new(column_type).into_pyarrow(py)?;
        pa.call_method1("scalar", (value,))?
            .call_method1("cast", (column_type,))
    };

    if let Some(partitions_values) = file_info.partition_values() {
        for (column, value) in partitions_values
            .fields()
            .iter()
            .zip(partitions_values.values().iter())
        {
            let column = column.name().to_string();
            if !value.is_null() {
                // value is a string, but needs to be parsed into appropriate type
                let converted_value =
                    cast_to_type(&column, &scalar_to_py(value, &py_date)?, schema)?;
                expressions.push(
                    py_field
                        .call1((&column,))?
                        .call_method1("__eq__", (converted_value,)),
                );
            } else {
                expressions.push(py_field.call1((column,))?.call_method0("is_null"));
            }
        }
    }

    let mut has_nulls_set: HashSet<String> = HashSet::new();

    // NOTE: null_counts should always return a struct scalar.
    if let Some(Scalar::Struct(data)) = file_info.null_counts() {
        for (field, value) in data.fields().iter().zip(data.values().iter()) {
            let is_opaque_container_field = schema
                .field_with_name(field.name())
                .map(|field| is_opaque_container_arrow_type(field.data_type()))
                .unwrap_or(false);
            if stats_columns.contains(field.name())
                && !is_opaque_container_field
                && let Scalar::Long(val) = value
            {
                if *val == 0 {
                    expressions.push(py_field.call1((field.name(),))?.call_method0("is_valid"));
                } else if Some(*val as usize) == file_info.num_records() {
                    expressions.push(py_field.call1((field.name(),))?.call_method0("is_null"));
                } else {
                    has_nulls_set.insert(field.name().to_string());
                }
            }
        }
    }

    // NOTE: min_values should always return a struct scalar.
    if let Some(Scalar::Struct(data)) = file_info.min_values() {
        for (field, value) in data.fields().iter().zip(data.values().iter()) {
            if stats_columns.contains(field.name()) {
                match value {
                    // TODO: Handle nested field statistics.
                    Scalar::Struct(_) => {}
                    // No statistic for this column in this file, so no bound.
                    Scalar::Null(_) => {}
                    _ => {
                        let maybe_minimum =
                            cast_to_type(field.name(), &scalar_to_py(value, &py_date)?, schema);
                        if let Ok(minimum) = maybe_minimum {
                            let field_expr = py_field.call1((field.name(),))?;
                            let expr = field_expr.call_method1("__ge__", (minimum,));
                            let expr = if has_nulls_set.contains(field.name()) {
                                // col >= min_value OR col is null
                                let is_null_expr = field_expr.call_method0("is_null");
                                expr?.call_method1("__or__", (is_null_expr?,))
                            } else {
                                // col >= min_value
                                expr
                            };
                            expressions.push(expr);
                        }
                    }
                }
            }
        }
    }

    // NOTE: max_values should always return a struct scalar.
    if let Some(Scalar::Struct(data)) = file_info.max_values() {
        for (field, value) in data.fields().iter().zip(data.values().iter()) {
            if stats_columns.contains(field.name()) {
                match value {
                    // TODO: Handle nested field statistics.
                    Scalar::Struct(_) => {}
                    // No statistic for this column in this file, so no bound.
                    Scalar::Null(_) => {}
                    _ => {
                        let maybe_maximum =
                            cast_to_type(field.name(), &scalar_to_py(value, &py_date)?, schema);
                        if let Ok(maximum) = maybe_maximum {
                            let field_expr = py_field.call1((field.name(),))?;
                            let expr = field_expr.call_method1("__le__", (maximum,));
                            let expr = if has_nulls_set.contains(field.name()) {
                                // col <= max_value OR col is null
                                let is_null_expr = field_expr.call_method0("is_null");
                                expr?.call_method1("__or__", (is_null_expr?,))
                            } else {
                                // col <= max_value
                                expr
                            };
                            expressions.push(expr);
                        }
                    }
                }
            }
        }
    }

    if expressions.is_empty() {
        Ok(None)
    } else {
        expressions
            .into_iter()
            .reduce(|accum, item| accum?.call_method1("__and__", (item?,)))
            .transpose()
    }
}

fn is_opaque_container_arrow_type(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::List(_)
            | ArrowDataType::LargeList(_)
            | ArrowDataType::FixedSizeList(_, _)
            | ArrowDataType::Map(_, _)
    )
}

#[pyfunction]
fn rust_core_version() -> &'static str {
    deltalake::crate_version()
}

/// Initialize OpenTelemetry tracing with OTLP exporter
#[pyfunction]
#[pyo3(signature = (endpoint=None))]
fn init_tracing(endpoint: Option<&str>) -> PyResult<()> {
    tracing_otlp::init_otlp_tracing(endpoint)
        .map_err(|e| PyRuntimeError::new_err(format!("Failed to initialize tracing: {}", e)))
}

/// Shutdown OpenTelemetry tracing and flush remaining spans
#[pyfunction]
fn shutdown_tracing() -> PyResult<()> {
    tracing_otlp::shutdown_tracing();
    Ok(())
}

#[derive(FromPyObject)]
pub struct PyAddAction {
    path: String,
    size: i64,
    partition_values: HashMap<String, Option<String>>,
    modification_time: i64,
    data_change: bool,
    stats: Option<String>,
    #[pyo3(default)]
    deletion_vector: Option<PyDeletionVectorDescriptor>,
}

impl From<&PyAddAction> for Add {
    fn from(action: &PyAddAction) -> Self {
        Add {
            path: action.path.clone(),
            size: action.size,
            partition_values: action.partition_values.clone(),
            modification_time: action.modification_time,
            data_change: action.data_change,
            stats: action.stats.clone(),
            tags: None,
            deletion_vector: action.deletion_vector.clone().map(|dv| dv.0),
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
        }
    }
}

/// Returns the protocol `uniqueId` of a deletion vector: the storage type followed by the path
/// or inline data, plus `@<offset>` when an offset is present.
fn deletion_vector_unique_id(dv: &DeletionVectorDescriptor) -> String {
    match dv.offset {
        Some(offset) => format!("{}{}@{offset}", dv.storage_type, dv.path_or_inline_dv),
        None => format!("{}{}", dv.storage_type, dv.path_or_inline_dv),
    }
}

/// Checks the protocol requirements for an add that carries a deletion vector: the table must
/// enable deletion vectors and the add stats must include `numRecords`.
fn validate_deletion_vector_add(add: &Add, deletion_vectors_enabled: bool) -> Result<(), String> {
    if add.deletion_vector.is_none() {
        return Ok(());
    }
    if !deletion_vectors_enabled {
        return Err(format!(
            "Cannot add a file with a deletion vector unless the table supports the deletionVectors feature and sets delta.enableDeletionVectors=true: {}",
            add.path
        ));
    }
    let has_num_records = add
        .stats
        .as_deref()
        .and_then(|stats| serde_json::from_str::<Value>(stats).ok())
        .and_then(|stats| stats.get("numRecords").and_then(Value::as_i64))
        .is_some_and(|num_records| num_records >= 0);
    if !has_num_records {
        return Err(format!(
            "An add with a deletion vector must include numRecords in its stats: {}",
            add.path
        ));
    }
    Ok(())
}

/// Validates the file actions of a write transaction and fills in missing deletion vectors.
///
/// File identity is the path and deletion vector `uniqueId`. In `live_deletion_vectors`, a
/// present path mapped to `None` is a live file without a deletion vector.
fn prepare_write_file_actions(
    actions: &mut [Action],
    live_deletion_vectors: &HashMap<String, Option<DeletionVectorDescriptor>>,
    deletion_vectors_enabled: bool,
    mode: SaveMode,
) -> Result<(), String> {
    for action in actions.iter_mut() {
        let Action::Remove(remove) = action else {
            continue;
        };
        let Some(live) = live_deletion_vectors.get(&remove.path) else {
            continue;
        };
        match &remove.deletion_vector {
            None => remove.deletion_vector = live.clone(),
            Some(dv) => {
                let matches_live = live.as_ref().is_some_and(|live| {
                    deletion_vector_unique_id(live) == deletion_vector_unique_id(dv)
                });
                if !matches_live {
                    return Err(format!(
                        "Cannot remove a file with a deletion vector that does not match the live file: {}",
                        remove.path
                    ));
                }
            }
        }
    }

    let mut adds: HashMap<&str, Option<String>> = HashMap::new();
    let mut removes: HashMap<&str, Option<String>> = HashMap::new();
    for action in actions.iter() {
        match action {
            Action::Add(add) => {
                validate_deletion_vector_add(add, deletion_vectors_enabled)?;
                let unique_id = add.deletion_vector.as_ref().map(deletion_vector_unique_id);
                if adds.insert(&add.path, unique_id).is_some() {
                    return Err(format!(
                        "Cannot add the same file path more than once in one transaction: {}",
                        add.path
                    ));
                }
            }
            // Overwrite appends snapshot-derived removes after the supplied adds.
            Action::Remove(remove)
                if mode != SaveMode::Overwrite || adds.contains_key(remove.path.as_str()) =>
            {
                let unique_id = remove
                    .deletion_vector
                    .as_ref()
                    .map(deletion_vector_unique_id);
                if removes.insert(&remove.path, unique_id).is_some() {
                    return Err(format!(
                        "Cannot remove the same file path more than once in one transaction: {}",
                        remove.path
                    ));
                }
            }
            _ => {}
        }
    }

    for (path, added_id) in adds {
        if let Some(removed_id) = removes.get(path) {
            // Preserve overwrite's existing behavior for paths without deletion vectors.
            if &added_id == removed_id && (added_id.is_some() || mode != SaveMode::Overwrite) {
                return Err(format!(
                    "Cannot add and remove the same file path in one transaction unless their deletion vectors differ: {path}"
                ));
            }
        } else if let Some(live) = live_deletion_vectors.get(path)
            && added_id != live.as_ref().map(deletion_vector_unique_id)
        {
            return Err(format!(
                "Cannot change the deletion vector for {path} without an action to remove the live file"
            ));
        }
    }
    Ok(())
}

#[derive(FromPyObject)]
#[non_exhaustive]
pub enum PyFileAction {
    Remove(PyRemoveAction),
    Add(PyAddAction),
}

#[derive(FromPyObject)]
pub struct BloomFilterProperties {
    pub set_bloom_filter_enabled: Option<bool>,
    pub fpp: Option<f64>,
    pub ndv: Option<u64>,
}

#[derive(FromPyObject)]
pub struct ColumnProperties {
    pub dictionary_enabled: Option<bool>,
    pub statistics_enabled: Option<String>,
    pub bloom_filter_properties: Option<BloomFilterProperties>,
    pub encoding: Option<String>,
}

#[derive(FromPyObject)]
pub struct PyWriterProperties {
    data_page_size_limit: Option<usize>,
    dictionary_page_size_limit: Option<usize>,
    data_page_row_count_limit: Option<usize>,
    write_batch_size: Option<usize>,
    max_row_group_size: Option<usize>,
    max_row_group_bytes: Option<usize>,
    writer_version: Option<String>,
    statistics_truncate_length: Option<usize>,
    compression: Option<String>,
    default_column_properties: Option<ColumnProperties>,
    column_properties: Option<HashMap<String, Option<ColumnProperties>>>,
}

#[derive(FromPyObject)]
pub struct PyPostCommitHookProperties {
    create_checkpoint: bool,
    cleanup_expired_logs: Option<bool>,
}

#[derive(Clone)]
#[pyclass(
    name = "Transaction",
    module = "deltalake._internal",
    get_all,
    from_py_object
)]
pub struct PyTransaction {
    app_id: String,
    version: i64,
    last_updated: Option<i64>,
}

#[pymethods]
impl PyTransaction {
    #[new]
    #[pyo3(signature = (app_id, version, last_updated = None))]
    fn new(app_id: String, version: i64, last_updated: Option<i64>) -> Self {
        Self {
            app_id,
            version,
            last_updated,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "Transaction(app_id={}, version={}, last_updated={})",
            self.app_id,
            self.version,
            self.last_updated
                .map_or("None".to_owned(), |n| n.to_string())
        )
    }
}

impl From<Transaction> for PyTransaction {
    fn from(value: Transaction) -> Self {
        PyTransaction {
            app_id: value.app_id,
            version: value.version,
            last_updated: value.last_updated,
        }
    }
}

impl From<&PyTransaction> for Transaction {
    fn from(value: &PyTransaction) -> Self {
        Transaction {
            app_id: value.app_id.clone(),
            version: value.version,
            last_updated: value.last_updated,
        }
    }
}

#[derive(Clone)]
#[pyclass(
    name = "RemoveAction",
    module = "deltalake._internal",
    get_all,
    from_py_object
)]
pub struct PyRemoveAction {
    path: String,
    data_change: bool,
    deletion_timestamp: i64,
    size: Option<i64>,
    partition_values: Option<HashMap<String, Option<String>>>,
    deletion_vector: Option<PyDeletionVectorDescriptor>,
}

#[pymethods]
impl PyRemoveAction {
    #[new]
    #[pyo3(signature = (
        path,
        data_change,
        deletion_timestamp,
        size = None,
        partition_values = None,
        deletion_vector = None,
    ))]
    fn new(
        path: String,
        data_change: bool,
        deletion_timestamp: i64,
        size: Option<i64>,
        partition_values: Option<HashMap<String, Option<String>>>,
        deletion_vector: Option<PyDeletionVectorDescriptor>,
    ) -> Self {
        Self {
            path,
            data_change,
            deletion_timestamp,
            size,
            partition_values,
            deletion_vector,
        }
    }

    fn __repr__(&self) -> String {
        let partition_values = self.partition_values.as_ref().map_or_else(
            || "None".to_owned(),
            |values| {
                let mut entries: Vec<_> = values.iter().collect();
                entries.sort();
                let entries: Vec<String> = entries
                    .into_iter()
                    .map(|(key, value)| match value {
                        Some(value) => format!("'{key}': '{value}'"),
                        None => format!("'{key}': None"),
                    })
                    .collect();
                format!("{{{}}}", entries.join(", "))
            },
        );
        format!(
            "RemoveAction(path={}, data_change={}, deletion_timestamp={}, size={}, partition_values={}, deletion_vector={})",
            self.path,
            if self.data_change { "True" } else { "False" },
            self.deletion_timestamp,
            self.size.map_or("None".to_owned(), |n| n.to_string()),
            partition_values,
            self.deletion_vector
                .as_ref()
                .map_or("None".to_owned(), |dv| dv.__repr__()),
        )
    }
}

impl From<&PyRemoveAction> for Remove {
    fn from(action: &PyRemoveAction) -> Self {
        Remove {
            path: action.path.clone(),
            data_change: action.data_change,
            deletion_timestamp: Some(action.deletion_timestamp),
            extended_file_metadata: Some(
                action.size.is_some() && action.partition_values.is_some(),
            ),
            partition_values: action.partition_values.clone(),
            size: action.size,
            deletion_vector: action.deletion_vector.clone().map(|dv| dv.0),
            ..Default::default()
        }
    }
}

/// Builds a deletion vector descriptor, checking its fields the same way the kernel does when
/// reading one from the log.
fn new_deletion_vector_descriptor(
    storage_type: &str,
    path_or_inline_dv: String,
    size_in_bytes: i32,
    cardinality: i64,
    offset: Option<i32>,
) -> Result<DeletionVectorDescriptor, String> {
    let descriptor = DeletionVectorDescriptor {
        storage_type: StorageType::from_str(storage_type).map_err(|err| err.to_string())?,
        path_or_inline_dv,
        offset,
        size_in_bytes,
        cardinality,
    };
    KernelDeletionVectorDescriptor::try_from(descriptor.clone()).map_err(|err| err.to_string())?;
    Ok(descriptor)
}

/// Deletion vector descriptor of an `AddAction` or `RemoveAction`.
#[derive(Clone, PartialEq)]
#[pyclass(
    name = "DeletionVectorDescriptor",
    module = "deltalake._internal",
    eq,
    from_py_object
)]
pub struct PyDeletionVectorDescriptor(DeletionVectorDescriptor);

#[pymethods]
impl PyDeletionVectorDescriptor {
    #[new]
    #[pyo3(signature = (storage_type, path_or_inline_dv, size_in_bytes, cardinality, offset = None))]
    fn new(
        storage_type: &str,
        path_or_inline_dv: String,
        size_in_bytes: i32,
        cardinality: i64,
        offset: Option<i32>,
    ) -> PyResult<Self> {
        new_deletion_vector_descriptor(
            storage_type,
            path_or_inline_dv,
            size_in_bytes,
            cardinality,
            offset,
        )
        .map(Self)
        .map_err(PyValueError::new_err)
    }

    #[getter]
    fn storage_type(&self) -> String {
        self.0.storage_type.to_string()
    }

    #[getter]
    fn path_or_inline_dv(&self) -> String {
        self.0.path_or_inline_dv.clone()
    }

    #[getter]
    fn offset(&self) -> Option<i32> {
        self.0.offset
    }

    #[getter]
    fn size_in_bytes(&self) -> i32 {
        self.0.size_in_bytes
    }

    #[getter]
    fn cardinality(&self) -> i64 {
        self.0.cardinality
    }

    fn __repr__(&self) -> String {
        format!(
            "DeletionVectorDescriptor(storage_type={}, path_or_inline_dv={}, offset={}, size_in_bytes={}, cardinality={})",
            self.0.storage_type,
            self.0.path_or_inline_dv,
            self.0.offset.map_or("None".to_owned(), |n| n.to_string()),
            self.0.size_in_bytes,
            self.0.cardinality,
        )
    }
}

#[derive(Debug)]
struct PyCustomMetadata(Map<String, Value>);

impl PyCustomMetadata {
    fn into_inner(self) -> Map<String, Value> {
        self.0
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyCustomMetadata {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        let py = obj.py();
        let mapping = obj.cast::<PyMapping>().map_err(|_| {
            PyValueError::new_err("CommitProperties.custom_metadata must be a mapping")
        })?;
        let json_dumps = PyModule::import(py, "json")?.getattr("dumps")?;
        let kwargs = [("allow_nan", false)].into_py_dict(py)?;
        let mut metadata = Map::new();

        for item in mapping.items()? {
            let item = item.cast::<PyTuple>()?;
            let key = item.get_item(0)?;
            let value = item.get_item(1)?;
            let key = key.extract::<String>().map_err(|_| {
                PyValueError::new_err("CommitProperties.custom_metadata keys must be strings")
            })?;
            let value = py_to_json_metadata_value(&json_dumps, &kwargs, &value, &key)?;
            validate_reserved_commit_metadata(&key, &value)?;
            metadata.insert(key, value);
        }

        Ok(Self(metadata))
    }
}

fn py_to_json_metadata_value(
    json_dumps: &Bound<'_, PyAny>,
    kwargs: &Bound<'_, PyDict>,
    value: &Bound<'_, PyAny>,
    key: &str,
) -> PyResult<Value> {
    let value_json: String = json_dumps
        .call((value,), Some(kwargs))
        .and_then(|json| json.extract())
        .map_err(|err| {
            PyValueError::new_err(format!(
                "CommitProperties.custom_metadata value for '{key}' must be JSON-serializable: {err}"
            ))
        })?;

    serde_json::from_str(&value_json).map_err(|err| {
        PyValueError::new_err(format!(
            "CommitProperties.custom_metadata value for '{key}' must be valid JSON: {err}"
        ))
    })
}

fn validate_reserved_commit_metadata(key: &str, value: &Value) -> PyResult<()> {
    // Keep this match aligned with RESERVED_COMMIT_INFO_KEYS in core transaction metadata
    // normalization. Python raises ValueError before commit construction, while core
    // normalization keeps Rust callers compatible by logging and dropping invalid reserved data.
    match key {
        "timestamp" | "operation" | "engineInfo" => Err(PyValueError::new_err(format!(
            "CommitProperties.custom_metadata key '{key}' is generated by delta-rs and cannot be set"
        ))),
        "operationParameters" if !value.is_object() => Err(PyValueError::new_err(
            "CommitProperties.custom_metadata['operationParameters'] must be a JSON object",
        )),
        "readVersion" if value.as_u64().is_none() => Err(PyValueError::new_err(
            "CommitProperties.custom_metadata['readVersion'] must be a non-negative integer",
        )),
        "userId" | "userName" | "userMetadata" if !value.is_string() => Err(PyValueError::new_err(
            format!("CommitProperties.custom_metadata['{key}'] must be a string"),
        )),
        "isolationLevel" => {
            let valid = value
                .as_str()
                .is_some_and(|value| value.parse::<IsolationLevel>().is_ok());
            if valid {
                Ok(())
            } else {
                Err(PyValueError::new_err(
                    "CommitProperties.custom_metadata['isolationLevel'] must be a valid IsolationLevel string",
                ))
            }
        }
        "isBlindAppend" if !value.is_boolean() => Err(PyValueError::new_err(
            "CommitProperties.custom_metadata['isBlindAppend'] must be a boolean",
        )),
        _ => Ok(()),
    }
}

pub struct PyCommitProperties {
    custom_metadata: Option<PyCustomMetadata>,
    max_commit_retries: Option<usize>,
    app_transactions: Option<Vec<PyTransaction>>,
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyCommitProperties {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        Ok(Self {
            custom_metadata: obj.getattr("custom_metadata")?.extract()?,
            max_commit_retries: obj.getattr("max_commit_retries")?.extract()?,
            app_transactions: obj.getattr("app_transactions")?.extract()?,
        })
    }
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    table_uri,
    data,
    batch_schema,
    mode,
    schema_mode=None,
    partition_by=None,
    predicate=None,
    target_file_size=None,
    name=None,
    description=None,
    configuration=None,
    format_options=None,
    storage_options=None,
    writer_properties=None,
    commit_properties=None,
    post_commithook_properties=None,
))]
fn write_to_deltalake(
    py: Python,
    table_uri: String,
    data: PyRecordBatchReader,
    batch_schema: PyArrowSchema,
    mode: String,
    schema_mode: Option<String>,
    partition_by: Option<Vec<String>>,
    predicate: Option<String>,
    target_file_size: Option<u64>,
    name: Option<String>,
    description: Option<String>,
    configuration: Option<HashMap<String, Option<String>>>,
    format_options: Option<HashMap<String, String>>,
    storage_options: Option<HashMap<String, String>>,
    writer_properties: Option<PyWriterProperties>,
    commit_properties: Option<PyCommitProperties>,
    post_commithook_properties: Option<PyPostCommitHookProperties>,
) -> PyResult<()> {
    let raw_table: DeltaResult<RawDeltaTable> = py.detach(|| {
        let options = storage_options.clone().unwrap_or_default();
        let table_url = deltalake::table::builder::ensure_table_uri(&table_uri)?;
        let table = rt().block_on(DeltaTable::try_from_url_with_storage_options(
            table_url.clone(),
            options.clone(),
        ))?;

        let raw_table = RawDeltaTable {
            _table: Arc::new(Mutex::new(table)),
            _config: FsConfig {
                root_url: table_url,
                options,
            },
        };
        Ok(raw_table)
    });

    raw_table.map_err(PythonError::from)?.write(
        py,
        data,
        batch_schema,
        mode,
        schema_mode,
        partition_by,
        predicate,
        target_file_size,
        name,
        description,
        configuration,
        format_options,
        writer_properties,
        commit_properties,
        post_commithook_properties,
    )
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    table_uri,
    schema,
    partition_by,
    mode,
    raise_if_key_not_exists,
    name=None,
    description=None,
    configuration=None,
    storage_options=None,
    commit_properties=None,
    post_commithook_properties=None,
    format_options=None,
))]
fn create_deltalake(
    py: Python,
    table_uri: String,
    schema: PyRef<PySchema>,
    partition_by: Vec<String>,
    mode: String,
    raise_if_key_not_exists: bool,
    name: Option<String>,
    description: Option<String>,
    configuration: Option<HashMap<String, Option<String>>>,
    storage_options: Option<HashMap<String, String>>,
    commit_properties: Option<PyCommitProperties>,
    post_commithook_properties: Option<PyPostCommitHookProperties>,
    format_options: Option<HashMap<String, String>>,
) -> PyResult<()> {
    let schema = schema.as_ref().inner_type.clone();
    py.detach(|| {
        let table_url =
            deltalake::table::builder::ensure_table_uri(&table_uri).map_err(PythonError::from)?;
        let table = DeltaTableBuilder::from_url(table_url)
            .map_err(PythonError::from)?
            .with_storage_options(storage_options.unwrap_or_default())
            .build()
            .map_err(PythonError::from)?;

        let mode = mode.parse().map_err(PythonError::from)?;

        let mut builder = table
            .create()
            .with_columns(schema.fields().cloned())
            .with_save_mode(mode)
            .with_raise_if_key_not_exists(raise_if_key_not_exists)
            .with_partition_columns(partition_by);

        if let Some(name) = &name {
            builder = builder.with_table_name(name);
        };

        if let Some(description) = &description {
            builder = builder.with_comment(description);
        };

        if let Some(config) = configuration {
            builder = builder.with_configuration(config);
        };

        if let Some(format_options) = format_options {
            builder = builder.with_format_options(format_options);
        };

        if let Some(commit_properties) =
            maybe_create_commit_properties(commit_properties, post_commithook_properties)
        {
            builder = builder.with_commit_properties(commit_properties);
        };

        rt().block_on(builder.into_future())
            .map_err(PythonError::from)?;

        Ok(())
    })
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    table_uri,
    schema,
    add_actions,
    mode,
    partition_by,
    name=None,
    description=None,
    configuration=None,
    storage_options=None,
    commit_properties=None,
    post_commithook_properties=None
))]
fn create_table_with_add_actions(
    py: Python,
    table_uri: String,
    schema: PyRef<PySchema>,
    add_actions: Vec<PyAddAction>,
    mode: &str,
    partition_by: Vec<String>,
    name: Option<String>,
    description: Option<String>,
    configuration: Option<HashMap<String, Option<String>>>,
    storage_options: Option<HashMap<String, String>>,
    commit_properties: Option<PyCommitProperties>,
    post_commithook_properties: Option<PyPostCommitHookProperties>,
) -> PyResult<()> {
    let schema = schema.as_ref().inner_type.clone();

    py.detach(|| {
        // The created table enables deletion vectors only when its configuration does.
        let deletion_vectors_enabled = configuration.as_ref().is_some_and(|config| {
            let properties = TableProperties::from(
                config
                    .iter()
                    .filter_map(|(key, value)| Some((key.as_str(), value.as_deref()?))),
            );
            properties.enable_deletion_vectors == Some(true)
        });
        let add_actions: Vec<Add> = add_actions.iter().map(Add::from).collect();
        for add in &add_actions {
            validate_deletion_vector_add(add, deletion_vectors_enabled)
                .map_err(PyValueError::new_err)?;
        }

        let table_url =
            deltalake::table::builder::ensure_table_uri(&table_uri).map_err(PythonError::from)?;
        let table = DeltaTableBuilder::from_url(table_url)
            .map_err(PythonError::from)?
            .with_storage_options(storage_options.unwrap_or_default())
            .build()
            .map_err(PythonError::from)?;

        let mut builder = table
            .create()
            .with_columns(schema.fields().cloned())
            .with_partition_columns(partition_by)
            .with_actions(add_actions.into_iter().map(Action::Add))
            .with_save_mode(SaveMode::from_str(mode).map_err(PythonError::from)?);

        if let Some(name) = &name {
            builder = builder.with_table_name(name);
        };

        if let Some(description) = &description {
            builder = builder.with_comment(description);
        };

        if let Some(config) = configuration {
            builder = builder.with_configuration(config);
        };

        if let Some(commit_properties) =
            maybe_create_commit_properties(commit_properties, post_commithook_properties)
        {
            builder = builder.with_commit_properties(commit_properties);
        };

        rt().block_on(builder.into_future())
            .map_err(PythonError::from)?;

        Ok(())
    })
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    uri,
    partition_schema=None,
    partition_strategy=None,
    name=None,
    description=None,
    configuration=None,
    storage_options=None,
    collect_stats=true,
    commit_properties=None,
    post_commithook_properties=None,
))]
fn convert_to_deltalake(
    py: Python,
    uri: String,
    partition_schema: Option<PyRef<PySchema>>,
    partition_strategy: Option<String>,
    name: Option<String>,
    description: Option<String>,
    configuration: Option<HashMap<String, Option<String>>>,
    storage_options: Option<HashMap<String, String>>,
    collect_stats: bool,
    commit_properties: Option<PyCommitProperties>,
    post_commithook_properties: Option<PyPostCommitHookProperties>,
) -> PyResult<()> {
    let partition_schema = partition_schema.map(|s| s.as_ref().inner_type.clone());
    let table_url = deltalake::table::builder::ensure_table_uri(&uri).map_err(PythonError::from)?;
    py.detach(|| {
        let mut builder = ConvertToDeltaBuilder::new().with_location(table_url);

        if let Some(part_schema) = partition_schema {
            builder = builder.with_partition_schema(part_schema.fields().cloned());
        }

        if let Some(partition_strategy) = &partition_strategy {
            let strategy: PartitionStrategy =
                partition_strategy.parse().map_err(PythonError::from)?;
            builder = builder.with_partition_strategy(strategy);
        }

        if let Some(name) = &name {
            builder = builder.with_table_name(name);
        }

        if let Some(description) = &description {
            builder = builder.with_comment(description);
        }

        if let Some(config) = configuration {
            builder = builder.with_configuration(config);
        };

        if let Some(strg_options) = storage_options {
            builder = builder.with_storage_options(strg_options);
        };

        if !collect_stats {
            builder = builder.without_stats();
        };

        if let Some(commit_properties) =
            maybe_create_commit_properties(commit_properties, post_commithook_properties)
        {
            builder = builder.with_commit_properties(commit_properties);
        };

        rt().block_on(builder.into_future())
            .map_err(PythonError::from)?;
        Ok(())
    })
}

/// Enable or disable casting nanosecond timestamps to microseconds.
#[cfg(feature = "nanosecond-timestamps")]
#[pyfunction]
fn _set_cast_nanos_timestamps_to_micros(cast: bool) {
    deltalake::schema::cast::set_cast_nanos_timestamps_to_micros(cast);
}

#[pymodule(gil_used = true)]
// module name need to match project name
fn _internal(m: &Bound<'_, PyModule>) -> PyResult<()> {
    use crate::error::{CommitFailedError, DeltaError, SchemaMismatchError, TableNotFoundError};
    deltalake::aws::register_handlers(None);
    deltalake::azure::register_handlers(None);
    deltalake::gcp::register_handlers(None);
    deltalake::hdfs::register_handlers(None);
    deltalake_mount::register_handlers(None);
    deltalake::lakefs::register_handlers(None);
    deltalake::unity_catalog::register_handlers(None);
    deltalake::opendal::register_handlers(None);

    init_client_version(format!("py-{}", env!("CARGO_PKG_VERSION")).as_str());

    let py = m.py();
    m.add("DeltaError", py.get_type::<DeltaError>())?;
    m.add("CommitFailedError", py.get_type::<CommitFailedError>())?;
    m.add("DeltaProtocolError", py.get_type::<DeltaProtocolError>())?;
    m.add("TableNotFoundError", py.get_type::<TableNotFoundError>())?;
    m.add("SchemaMismatchError", py.get_type::<SchemaMismatchError>())?;

    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_function(pyo3::wrap_pyfunction!(rust_core_version, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(init_tracing, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(shutdown_tracing, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(create_deltalake, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(create_table_with_add_actions, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(write_to_deltalake, m)?)?;
    m.add_function(pyo3::wrap_pyfunction!(convert_to_deltalake, m)?)?;
    m.add_class::<RawDeltaTable>()?;
    m.add_class::<CommitInfoIterator>()?;
    m.add_class::<PyMergeBuilder>()?;
    m.add_class::<PyQueryBuilder>()?;
    m.add_class::<RawDeltaTableMetaData>()?;
    m.add_class::<PyTransaction>()?;
    m.add_class::<PyRemoveAction>()?;
    m.add_class::<PyDeletionVectorDescriptor>()?;
    // There are issues with submodules, so we will expose them flat for now
    // See also: https://github.com/PyO3/pyo3/issues/759
    m.add_class::<schema::PrimitiveType>()?;
    m.add_class::<schema::VariantType>()?;
    m.add_class::<schema::ArrayType>()?;
    m.add_class::<schema::MapType>()?;
    m.add_class::<schema::Field>()?;
    m.add_class::<schema::StructType>()?;
    m.add_class::<schema::PySchema>()?;
    m.add_class::<filesystem::DeltaFileSystemHandler>()?;
    m.add_class::<filesystem::ObjectInputFile>()?;
    m.add_class::<filesystem::ObjectOutputStream>()?;
    m.add_class::<features::TableFeatures>()?;

    m.add(
        "_NANOSECOND_TIMESTAMPS",
        cfg!(feature = "nanosecond-timestamps"),
    )?;
    #[cfg(feature = "nanosecond-timestamps")]
    {
        // Default is casting happens, since nanosecond timestamps will be
        // disabled at runtime by default as an experimental feature.
        _set_cast_nanos_timestamps_to_micros(true);
        m.add_function(pyo3::wrap_pyfunction!(
            _set_cast_nanos_timestamps_to_micros,
            m
        )?)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_deletion_vector_batches_chunks_rows() {
        let vectors = vec![
            DeletionVectorSelection {
                filepath: "f1".to_string(),
                keep_mask: vec![true, false],
            },
            DeletionVectorSelection {
                filepath: "f2".to_string(),
                keep_mask: vec![true],
            },
            DeletionVectorSelection {
                filepath: "f3".to_string(),
                keep_mask: vec![false, false, true],
            },
        ];
        let batches = build_deletion_vector_batches(vectors, 2).unwrap();

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 2);
        assert_eq!(batches[1].num_rows(), 1);
    }

    #[test]
    fn test_build_deletion_vector_batches_empty_returns_empty_vec() {
        let batches = build_deletion_vector_batches(vec![], 1024).unwrap();
        assert!(batches.is_empty());
    }

    #[test]
    fn test_deletion_vector_schema_uses_non_nullable_items() {
        let schema = deletion_vector_schema();
        let filepath_field = schema.field_with_name("filepath").unwrap();
        assert_eq!(
            filepath_field.data_type(),
            &arrow::datatypes::DataType::LargeUtf8
        );

        let selection_vector_field = schema.field_with_name("selection_vector").unwrap();
        let item_nullable = match selection_vector_field.data_type() {
            arrow::datatypes::DataType::List(item) => item.is_nullable(),
            other => panic!("expected list type, got {other:?}"),
        };
        assert!(!item_nullable);
    }

    fn dv(offset: Option<i32>) -> DeletionVectorDescriptor {
        DeletionVectorDescriptor {
            storage_type: StorageType::UuidRelativePath,
            path_or_inline_dv: "vBn[lx{q8@P<9BNH/isA".to_string(),
            offset,
            size_in_bytes: 36,
            cardinality: 2,
        }
    }

    fn add(path: &str, deletion_vector: Option<DeletionVectorDescriptor>) -> Action {
        Action::Add(Add {
            path: path.to_string(),
            stats: Some(r#"{"numRecords":10}"#.to_string()),
            deletion_vector,
            ..Default::default()
        })
    }

    fn remove(path: &str, deletion_vector: Option<DeletionVectorDescriptor>) -> Action {
        Action::Remove(Remove {
            path: path.to_string(),
            deletion_vector,
            ..Default::default()
        })
    }

    fn prepare(
        mut actions: Vec<Action>,
        live: &[(&str, Option<DeletionVectorDescriptor>)],
        enabled: bool,
    ) -> Result<Vec<Action>, String> {
        let live = live
            .iter()
            .map(|(path, dv)| (path.to_string(), dv.clone()))
            .collect();
        prepare_write_file_actions(&mut actions, &live, enabled, SaveMode::Append).map(|_| actions)
    }

    #[test]
    fn test_deletion_vector_unique_id() {
        assert_eq!(
            deletion_vector_unique_id(&dv(None)),
            "uvBn[lx{q8@P<9BNH/isA"
        );
        assert_eq!(
            deletion_vector_unique_id(&dv(Some(1))),
            "uvBn[lx{q8@P<9BNH/isA@1"
        );
    }

    #[test]
    fn test_prepare_rejects_same_path_add_and_remove_without_deletion_vectors() {
        let err = prepare(vec![add("a", None), remove("a", None)], &[], true).unwrap_err();
        assert!(err.contains("same file path"), "{err}");
    }

    #[test]
    fn test_prepare_allows_same_path_with_different_deletion_vectors() {
        prepare(vec![remove("a", None), add("a", Some(dv(None)))], &[], true).unwrap();
        prepare(
            vec![remove("a", Some(dv(Some(1)))), add("a", Some(dv(Some(2))))],
            &[],
            true,
        )
        .unwrap();
    }

    #[test]
    fn test_prepare_rejects_more_than_one_action_of_a_kind_per_path() {
        let adds = vec![add("a", None), add("a", Some(dv(None)))];
        assert!(
            prepare(adds, &[], true)
                .unwrap_err()
                .contains("add the same")
        );
        let removes = vec![remove("a", None), remove("a", Some(dv(None)))];
        assert!(
            prepare(removes, &[], true)
                .unwrap_err()
                .contains("remove the same")
        );
    }

    fn remove_deletion_vectors(actions: &[Action]) -> Vec<Option<DeletionVectorDescriptor>> {
        actions
            .iter()
            .map(|action| match action {
                Action::Remove(remove) => remove.deletion_vector.clone(),
                other => panic!("unexpected action {other:?}"),
            })
            .collect()
    }

    #[test]
    fn test_prepare_fills_in_live_deletion_vector_on_remove() {
        let actions = prepare(
            vec![remove("a", None), remove("b", None), remove("c", None)],
            &[("a", Some(dv(Some(1)))), ("b", None)],
            false,
        )
        .unwrap();
        assert_eq!(
            remove_deletion_vectors(&actions),
            vec![Some(dv(Some(1))), None, None]
        );
    }

    #[test]
    fn test_prepare_rejects_remove_deletion_vector_not_matching_live_file() {
        let actions = vec![remove("a", Some(dv(Some(2))))];
        let err = prepare(actions, &[("a", Some(dv(Some(1))))], true).unwrap_err();
        assert_eq!(
            err,
            "Cannot remove a file with a deletion vector that does not match the live file: a"
        );
    }

    #[test]
    fn test_prepare_rejects_remove_deletion_vector_when_live_file_has_none() {
        let err = prepare(vec![remove("a", Some(dv(None)))], &[("a", None)], true).unwrap_err();
        assert!(err.contains("does not match the live file"), "{err}");
    }

    #[test]
    fn test_prepare_keeps_remove_deletion_vector_matching_live_unique_id() {
        let explicit = DeletionVectorDescriptor {
            cardinality: 1,
            ..dv(Some(1))
        };
        let actions = vec![remove("a", Some(explicit.clone()))];
        let actions = prepare(actions, &[("a", Some(dv(Some(1))))], true).unwrap();
        assert_eq!(remove_deletion_vectors(&actions), vec![Some(explicit)]);
    }

    #[test]
    fn test_prepare_keeps_remove_deletion_vector_without_live_file() {
        let actions = prepare(vec![remove("a", Some(dv(Some(2))))], &[], true).unwrap();
        assert_eq!(remove_deletion_vectors(&actions), vec![Some(dv(Some(2)))]);
    }

    #[test]
    fn test_prepare_rejects_same_unique_id_after_fill_in() {
        let actions = vec![remove("a", None), add("a", Some(dv(Some(1))))];
        let err = prepare(actions, &[("a", Some(dv(Some(1))))], true).unwrap_err();
        assert!(err.contains("same file path"), "{err}");
    }

    #[test]
    fn test_prepare_requires_remove_when_changing_the_live_file_identity() {
        for (live, added) in [
            (None, Some(dv(Some(1)))),
            (Some(dv(Some(1))), Some(dv(Some(2)))),
            (Some(dv(Some(1))), None),
        ] {
            let err = prepare(vec![add("a", added)], &[("a", live)], true).unwrap_err();
            assert!(err.contains("remove the live file"), "{err}");
        }

        let descriptor = Some(dv(Some(1)));
        prepare(
            vec![add("a", descriptor.clone())],
            &[("a", descriptor)],
            true,
        )
        .unwrap();
    }

    #[test]
    fn test_prepare_compares_deletion_vectors_on_overwrite_generated_removes() {
        let descriptor = Some(dv(Some(1)));
        let mut actions = [add("a", descriptor.clone()), remove("a", descriptor)];
        let err =
            prepare_write_file_actions(&mut actions, &HashMap::new(), true, SaveMode::Overwrite)
                .unwrap_err();
        assert!(
            err.contains("unless their deletion vectors differ"),
            "{err}"
        );

        let mut actions = [add("a", None), remove("a", None)];
        prepare_write_file_actions(&mut actions, &HashMap::new(), true, SaveMode::Overwrite)
            .unwrap();
    }

    #[test]
    fn test_prepare_requires_enabled_deletion_vectors_for_add_only() {
        let err = prepare(vec![add("a", Some(dv(None)))], &[], false).unwrap_err();
        assert!(err.contains("delta.enableDeletionVectors"), "{err}");
        prepare(vec![remove("a", Some(dv(None)))], &[], false).unwrap();
    }

    #[test]
    fn test_prepare_requires_num_records_for_deletion_vector_add() {
        for stats in [
            None,
            Some("{}"),
            Some(r#"{"numRecords":-1}"#),
            Some(r#"{"numRecords":9223372036854775808}"#),
        ] {
            let mut action = add("a", Some(dv(None)));
            if let Action::Add(add) = &mut action {
                add.stats = stats.map(str::to_string);
            }
            let err = prepare(vec![action], &[], true).unwrap_err();
            assert!(err.contains("numRecords"), "{err}");
        }
    }

    #[test]
    fn test_new_deletion_vector_descriptor_validates_fields() {
        let path = "vBn[lx{q8@P<9BNH/isA";
        let descriptor = new_deletion_vector_descriptor("u", path.into(), 36, 2, Some(1));
        assert_eq!(descriptor.unwrap(), dv(Some(1)));
        assert!(new_deletion_vector_descriptor("x", path.into(), 36, 2, None).is_err());
        let err = new_deletion_vector_descriptor("i", "AAAA".into(), 4, 1, Some(1)).unwrap_err();
        assert!(err.contains("offset"), "{err}");
    }
}
