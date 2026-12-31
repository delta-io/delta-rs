# Rust 2.0.0 Migration Guide

This guide covers upgrading the Rust crates from `rust-v1.0.0` (and its 1.1.x patch
releases) to `rust-v2.0.0`. It does not cover the Python bindings.

Rust 2.0.0 moves to DataFusion 56, Arrow 60, object_store 0.14 and `buoyant_kernel` 0.32.
It also changes the public API: table state is loaded lazily, the commit and log store
hooks are replaced by operation-scoped log stores, and many public enums are now
`#[non_exhaustive]`. Most projects hit a limited set of compile errors. Each one is listed
below with its fix.

## Before you start

- Use Rust 1.100 or newer. The workspace `rust-version` is now `1.100`.
- Change your `deltalake` requirement to `2.0.0`.
- If your code depends directly on `arrow`, `parquet`, `datafusion` or `object_store`,
  move those to the versions 2.0.0 uses: arrow and parquet 60, datafusion 56, object_store
  0.14. Mismatched versions produce errors such as two different `RecordBatch` types.
- Run `cargo check --all-targets`. The compiler errors point at each item below.

## Cargo features

- The `datafusion` feature no longer enables DataFusion's default features. Codecs for
  compressed DataFusion file formats (gzip, bzip2, xz, zstd) now sit behind the new
  `compression` feature. Enable `compression` if you read compressed files through
  DataFusion. Parquet codecs are not affected.
- The `python` feature no longer enables `arrow/pyarrow`.
- The `cloud` feature enables `object_store/cloud-base` instead of `object_store/cloud`.
  This only matters if you also select object_store features yourself.

## Table state is lazy

`DeltaTable` no longer reads the active file list when it loads, when an operation
builder is created, or on commit. The table state holds a lazy `Snapshot`. Load the
eager snapshot only where you need the full file list or log data.

Renamed and changed items:

- `DeltaTable::snapshot()` is now `DeltaTable::state()`. The return type is unchanged,
  `DeltaResult<&DeltaTableState>`.
- `DeltaTable::get_file_uris()` is async.
- `DeltaTableState::log_data()` is removed. Use `DeltaTable::eager_snapshot()` instead.
- `DeltaTableState::snapshot()` returns `&Arc<Snapshot>`, not `&EagerSnapshot`. Code that
  called `EagerSnapshot` methods on it must call `eager_snapshot()` instead.
- `DeltaTableState::add_actions_table()` and `add_actions_batches()` are async and take the
  log store as their first argument.

New items:

- `DeltaTable::eager_snapshot()` is async and returns an `EagerSnapshot` with the active
  files loaded.
- `DeltaTable::history_with_versions()` returns commit info together with each commit's
  version.

Before and after:

```rust
// 1.x
let version = table.snapshot()?.version();
let uris: Vec<String> = table.get_file_uris()?.collect();
let batch = table.snapshot()?.add_actions_table(true)?;

// 2.0.0
let version = table.state()?.version();
let uris: Vec<String> = table.get_file_uris().await?.collect();
let eager = table.eager_snapshot().await?;
let batch = eager.add_actions_table(true)?;
let log_data = eager.log_data();
```

`DeltaTableState::add_actions_table` also still works, with the new async signature:

```rust
let log_store = table.log_store();
let batch = table
    .state()?
    .add_actions_table(log_store.as_ref(), true)
    .await?;
```

## Operation hooks and CustomExecuteHandler removed

The following are removed:

- The `CustomExecuteHandler` trait.
- `with_custom_execute_handler` on every operation builder (`WriteBuilder`, `MergeBuilder`,
  `OptimizeBuilder`, `VacuumBuilder`, `DeleteBuilder`, `UpdateBuilder`, `RestoreBuilder`,
  `CreateBuilder`, `ConvertToDeltaBuilder`, the constraint and column builders, and others).
- `CommitBuilder::with_operation_id`.
- `CommitBuilder::with_post_commit_hook_handler`.

`CommitBuilder::with_post_commit_hook` is still available. The Rust 1.1.0 guide
(`guide-rust-1.1.0.md`) describes this removal, but it shipped in 2.0.0, not 1.1.0.

Replace a custom handler with a wrapper around the log store that overrides
`LogStore::begin_operation`. Each writing operation calls it when it starts, and the
post-commit work of each commit (checkpoint and log cleanup) calls it again. Its
`OperationTransaction::finish` runs on success and `abort` runs on failure. The wrapper
applies to every operation on the table and does not receive an operation id. Keep
per-operation state in the value returned from `begin_operation`.

```rust
use std::sync::Arc;

use bytes::Bytes;
use deltalake::kernel::Version;
use deltalake::logstore::{
    Committer, LogStore, LogStoreConfig, LogStoreRef, ObjectStoreRef, OperationContext,
    OperationTransaction,
};
use deltalake::{DeltaResult, DeltaTable, DeltaTableBuilder};
use url::Url;

/// Runs hooks around every writing operation. `inner` must not isolate writes itself,
/// because this store replaces its `begin_operation`.
struct HookedLogStore {
    inner: LogStoreRef,
}

/// One value per scope. Keep per-operation state, such as an operation id, here.
struct Hooks;

#[async_trait::async_trait]
impl OperationTransaction for Hooks {
    async fn finish(&self, _dirty: bool) -> DeltaResult<()> {
        // Was `post_execute` and `after_post_commit_hook`.
        Ok(())
    }

    async fn abort(&self) -> DeltaResult<()> {
        // The operation failed or was dropped. Release what `begin_operation` acquired.
        Ok(())
    }
}

#[async_trait::async_trait]
impl LogStore for HookedLogStore {
    async fn begin_operation(&self) -> DeltaResult<Option<OperationContext>> {
        // Was `pre_execute` and `before_post_commit_hook`.
        Ok(Some(OperationContext {
            object_store: self.inner.object_store(),
            root_object_store: self.inner.root_object_store(),
            write_root: self.inner.write_root_url(),
            committer: self.inner.committer(),
            transaction: Arc::new(Hooks),
        }))
    }

    // Delegate the rest to `inner`.
    fn name(&self) -> String {
        self.inner.name()
    }

    async fn refresh(&self) -> DeltaResult<()> {
        self.inner.refresh().await
    }

    async fn read_commit_entry(&self, version: Version) -> DeltaResult<Option<Bytes>> {
        self.inner.read_commit_entry(version).await
    }

    async fn get_latest_version(&self, start_version: Version) -> DeltaResult<Version> {
        self.inner.get_latest_version(start_version).await
    }

    fn object_store(&self) -> ObjectStoreRef {
        self.inner.object_store()
    }

    fn root_object_store(&self) -> ObjectStoreRef {
        self.inner.root_object_store()
    }

    fn committer(&self) -> Arc<dyn Committer> {
        self.inner.committer()
    }

    fn config(&self) -> &LogStoreConfig {
        self.inner.config()
    }
}

/// Opens a table whose writing operations all run the hooks.
async fn open_with_hooks(url: Url) -> DeltaResult<DeltaTable> {
    let inner = DeltaTableBuilder::from_url(url)?.build_storage()?;
    let mut table = DeltaTable::new(Arc::new(HookedLogStore { inner }));
    table.load().await?;
    Ok(table)
}
```

### LakeFS

LakeFS log stores now isolate each operation themselves. Delete every
`LakeFSCustomExecuteHandler` and its wiring. The following are removed:

- `LakeFSCustomExecuteHandler` and the `execute` module.
- `LakeFSLogStore::pre_execute` and `LakeFSLogStore::commit_merge`.
- `LakeFSClient::set_transaction`, `get_transaction`, `clear_transaction` and
  `decompose_url`.
- `LakeFSOperationError::TransactionIdNotFound`.

`LakeFSClient` methods take string slices and drop the operation id:

- `create_branch(&Url, Uuid)` is now `create_branch(repo: &str, source_branch: &str,
  branch: &str)`.
- `commit(repo, branch, commit_message, allow_empty)` is now `commit(repo: &str, branch:
  &str, commit_message: &str, allow_empty: bool, access: BranchAccess)`.
- `merge(repo, target_branch, transaction_branch, commit_version, commit_message,
  allow_empty)` is now `merge(repo: &str, target_branch: &str, source_ref: &str,
  commit_message: &str, allow_empty: bool)`. It returns `Result<(), MergeError>` instead
  of `TransactionError`.
- `delete_branch` takes `repo: &str` and `branch: &str`.

### Other crates

- `deltalake-catalog-unity`: these public enums are now `#[non_exhaustive]`:
  `UnityCatalogError`, `UnityCatalogConfigKey`, `CredentialProvider`, `CatalogType`,
  `DataSourceFormat`, `TableType`, `ProvisioningState`, `IsolationMode`, `ColumnTypeName`,
  and the REST response enums in `models` (`GetTableResponse`, `GetSchemaResponse`,
  `ListCatalogsResponse`, `ListSchemasResponse`, `ListTableSummariesResponse`,
  `TableTempCredentialsResponse`). `DataSourceFormat` also has new discriminant values.
  Matches need a wildcard arm.
- `deltalake-catalog-glue`: `GlueError` is `#[non_exhaustive]`.
- `deltalake-mount`: `Error` is `#[non_exhaustive]`.
- `deltalake-lakefs`: see the LakeFS section above.
- `deltalake-opendal`: the `native-tls` feature no longer enables `rustls`. If you build
  with `default-features = false` and enable `native-tls`, add `rustls` yourself if you
  need it.
- `deltalake-aws`, `deltalake-azure`, `deltalake-gcp`, `deltalake-hdfs` and `deltalake`
  have no API changes that `cargo-semver-checks` reports. Their dependencies still moved
  to the 2.0.0 versions listed above.

## LogStore trait (custom implementations)

Skip this section unless your code implements `LogStore`.

- Remove `write_commit_entry`, `abort_commit_entry` and `transaction_url`. Commits go
  through a `Committer` returned by `LogStore::committer()`. The default is a file-system
  committer. Override `committer()` to commit somewhere else.
- `object_store()`, `root_object_store()` and `engine()` no longer take an
  `operation_id: Option<Uuid>` argument.
- `write_root_url()` is new and has a default.
- `begin_operation()`, `catalog_log_tail()`, `is_catalog_managed()` and `publish_logs()`
  are new and have defaults.
- Required methods are now `name`, `read_commit_entry`, `get_latest_version`,
  `object_store`, `root_object_store` and `config`.

```rust
// 1.x
fn object_store(&self, operation_id: Option<Uuid>) -> ObjectStoreRef { /* ... */ }

// 2.0.0
fn object_store(&self) -> ObjectStoreRef { /* ... */ }
```

Implementers of `TableReference` must add `snapshot()`, which is now required, and drop
`eager_snapshot()`.

## Checkpoint and log maintenance

The `operation_id` argument is removed from these functions. Each one now runs in its own
operation scope.

- `create_checkpoint(table, operation_id)` is now `create_checkpoint(table)`.
- `cleanup_metadata(table, operation_id)` is now `cleanup_metadata(&mut table)`. It returns
  `DeltaResult<usize>` as before. When it deletes log files it reloads the table state, so
  the table no longer refers to them.
- `compact_logs(table, start, end, operation_id)` is now `compact_logs(table, start, end)`.
- `create_checkpoint_from_table_url_and_cleanup(url, version, cleanup, operation_id)` is
  now `create_checkpoint_from_table_url_and_cleanup(url, version, cleanup)`.
- `cleanup_expired_logs_for(keep_version, log_store, cutoff, operation_id)` is now
  `cleanup_expired_logs_for(keep_version, log_store, cutoff)`.

```rust
use deltalake::checkpoints;

// 1.x: checkpoints::create_checkpoint(&table, None).await?;
//      checkpoints::cleanup_metadata(&table, None).await?;

// 2.0.0
checkpoints::create_checkpoint(&table).await?;
let deleted: usize = checkpoints::cleanup_metadata(&mut table).await?;
```

## Writer internals

The low-level writer types in `datafile::writer` take a `DeltaWriterProperties` instead of
separate size, batch and statistics arguments. These types changed:

- `WriterConfig::new` takes three arguments (schema, partition columns, writer properties).
- `PartitionWriterConfig::try_new` takes five arguments.
- `PartitionWriter::try_with_config` takes two arguments.
- `optimize::MergePlan::execute` takes five arguments.

Configure a `DeltaWriterProperties` with `with_target_file_size`, `with_write_batch_size`,
`with_stats_config` and `with_parquet_properties`.

Code that uses the operation builders (`WriteBuilder`, `MergeBuilder`, `OptimizeBuilder`)
does not use these types. Check your code with the compiler, because the signature checks
do not cover every type change.

## Public enums are `#[non_exhaustive]`

These public enums are now `#[non_exhaustive]`. Code that matches on them outside
`deltalake-core` must include a wildcard arm, `_ => ...`. Without it, the match fails to
compile.

- `Action`, `DeltaOperation`, `DeltaVersion`, `TableFeatures`, `SaveMode`, `WriteMode`,
  `SchemaMode`, `OutputMode`, `OptimizeType`, `VacuumMode`, `PlannerStrategy`,
  `IsolationLevel`, `StorageType`, `IORuntime`, `MissingSelectedFilePolicy`
- `DeltaTableError`, `TransactionError`, `CommitBuilderError`, `CommitConflictError`,
  `CommitOrBytes`, `DeltaConfigError`, `DataCatalogError`, `Error` (in `kernel::error`)
- `FilterOp`, `FilterValue`, `ColumnValueStat`, `ColumnCountStat`, `ColumnMappingOperation`
- `GlueError` in `deltalake-catalog-glue`

`TableFeatures` also has new discriminant values. Don't persist it through `as` casts.

## Struct and trait changes

- `CommitInfo` has a new public field, `txn_id: Option<String>`. Struct literals must
  set it, for example `txn_id: None`.
- `MetadataExt` is no longer dyn-compatible. Code that uses `dyn MetadataExt` must change.

## DataFusion engine internals

The DataFusion engine and plan executor moved into the new `deltalake-kernel-executor`
crate. `deltalake::delta_datafusion::engine::{DataFusionEngine, AsObjectStoreUrl}` still
resolve, so most code does not change. Add `deltalake-kernel-executor` as a dependency only
if you use its types directly.

## Upgrade checklist

1. Set the toolchain to Rust 1.100 or newer.
2. Change `deltalake` to `2.0.0`. Align `arrow`, `parquet`, `datafusion` and `object_store`
   with the versions 2.0.0 uses, if your code depends on them.
3. Add the `compression` feature if you read compressed DataFusion files.
4. Run `cargo check --all-targets`, and fix each error using the sections above.
5. Replace `snapshot()` with `state()`, add `.await` to `get_file_uris()` and
   `add_actions_*`, and use `eager_snapshot()` where you need the file list.
6. Remove `CustomExecuteHandler` and its builder calls. Wrap the log store if you still
   need per-operation hooks.
7. Add a wildcard arm to every match on the enums listed above.
8. Run your test suite. For production tables, run a read and a write against a
   staging copy first.

## Verification

The examples in this guide compile against `deltalake` 2.0.0 with the `datafusion`
feature. The list of changed items came from `cargo-semver-checks` 0.50 run against
`rust-v1.0.0` for `deltalake-core` and for every other published Rust crate, except
`deltalake-derive` (no public item changes in a grep of the source) and the new
`deltalake-kernel-executor`. The tool does not report every type-only change, so use
`cargo check` as the final check.
