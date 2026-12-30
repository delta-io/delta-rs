//! Add a commit entry to the Delta Table.
//! This module provides a unified interface for modifying commit behavior and attributes
//!
//! [`CommitProperties`] provides an unified client interface for all Delta operations.
//! Internally this is used to initialize a [`CommitBuilder`].
//!
//! For advanced use cases [`CommitBuilder`] can be used which allows
//! finer control over the commit process. The builder can be converted
//! into a future the yield either a [`PreparedCommit`] or a [`FinalizedCommit`].
//!
//! A [`PreparedCommit`] represents a temporary commit marker written to storage.
//! To convert to a [`FinalizedCommit`] an atomic rename is attempted. If the rename fails
//! then conflict resolution is performed and the atomic rename is tried for the latest version.
//!
//!<pre>
//!                                          Client Interface
//!        ┌─────────────────────────────┐
//!        │      Commit Properties      │
//!        │                             │
//!        │ Public commit interface for │
//!        │     all Delta Operations    │
//!        │                             │
//!        └─────────────┬───────────────┘
//!                      │
//! ─────────────────────┼────────────────────────────────────
//!                      │
//!                      ▼                  Advanced Interface
//!        ┌─────────────────────────────┐
//!        │       Commit Builder        │
//!        │                             │
//!        │   Advanced entry point for  │
//!        │     creating a commit       │
//!        └─────────────┬───────────────┘
//!                      │
//!                      ▼
//!     ┌───────────────────────────────────┐
//!     │                                   │
//!     │ ┌───────────────────────────────┐ │
//!     │ │        Prepared Commit        │ │
//!     │ │                               │ │
//!     │ │     Represents a temporary    │ │
//!     │ │   commit marker written to    │ │
//!     │ │           storage             │ │
//!     │ └──────────────┬────────────────┘ │
//!     │                │                  │
//!     │                ▼                  │
//!     │ ┌───────────────────────────────┐ │
//!     │ │       Finalize Commit         │ │
//!     │ │                               │ │
//!     │ │   Convert the commit marker   │ │
//!     │ │   to a commit using atomic    │ │
//!     │ │         operations            │ │
//!     │ │                               │ │
//!     │ └───────────────────────────────┘ │
//!     │                                   │
//!     └────────────────┬──────────────────┘
//!                      │
//!                      ▼
//!       ┌───────────────────────────────┐
//!       │          Post Commit          │
//!       │                               │
//!       │ Commit that was materialized  │
//!       │ to storage with post commit   │
//!       │      hooks to be executed     │
//!       └──────────────┬────────────────┘
//!                      │
//!                      ▼
//!       ┌───────────────────────────────┐
//!       │        Finalized Commit       │
//!       │                               │
//!       │ Commit that was materialized  │
//!       │         to storage            │
//!       │                               │
//!       └───────────────────────────────┘
//!</pre>
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use chrono::Utc;
use conflict_checker::ConflictChecker;
use delta_kernel::table_properties::TableProperties;
use futures::future::BoxFuture;
use object_store::Error as ObjectStoreError;
use object_store::ObjectStoreExt as _;
use object_store::path::Path;
use serde_json::Value;
use tracing::*;

use delta_kernel::table_features::TableFeature;
use serde::{Deserialize, Serialize};

use self::conflict_checker::{TransactionInfo, WinningCommitSummary};
use crate::errors::DeltaTableError;
use crate::kernel::{
    Action, Add, CommitInfo, EagerSnapshot, IsolationLevel, Metadata, Protocol, ProtocolExt,
    Transaction, Version,
};
use crate::logstore::ObjectStoreRef;
use crate::logstore::with_operation;
use crate::logstore::{
    CommitOrBytes, CommitResponse, Committer, LogStore, LogStoreRef, PayloadKind,
};
use crate::protocol::{DeltaOperation, operation_parameter_value};
use crate::protocol::{cleanup_expired_logs_for, create_checkpoint_for};
use crate::table::config::TablePropertiesExt as _;
use crate::table::state::DeltaTableState;
use crate::{DeltaResult, crate_version};

pub use self::conflict_checker::CommitConflictError;
pub use self::protocol::INSTANCE as PROTOCOL;
#[cfg(feature = "float16-in-dev")]
pub use self::protocol::{is_float16_enabled, set_float16_enabled};

#[cfg(test)]
pub(crate) mod application;
mod conflict_checker;
mod protocol;
#[cfg(feature = "datafusion")]
mod state;

const DELTA_LOG_FOLDER: &str = "_delta_log";
pub(crate) const DEFAULT_RETRIES: usize = 15;
// These keys map to typed CommitInfo fields used by common Spark compatible writers. They are not
// required by the protocol, but leaving them in flattened metadata can produce duplicate JSON keys.
// Keep this list aligned with validate_reserved_commit_metadata in python/src/lib.rs.
const RESERVED_COMMIT_INFO_KEYS: &[&str] = &[
    "timestamp",
    "userId",
    "userName",
    "operation",
    "operationParameters",
    "readVersion",
    "isolationLevel",
    "isBlindAppend",
    "engineInfo",
    "userMetadata",
    "txnId",
];

#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
/// Metrics describing the work performed to land a single commit.
#[serde(rename_all = "camelCase")]
pub struct CommitMetrics {
    /// Number of retries before a successful commit
    pub num_retries: u64,
}

#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
/// Metrics describing work performed by post-commit hooks (checkpointing, log cleanup).
#[serde(rename_all = "camelCase")]
pub struct PostCommitMetrics {
    /// Whether a new checkpoint was created as part of this commit
    pub new_checkpoint_created: bool,

    /// Number of log files cleaned up
    pub num_log_files_cleaned_up: u64,
}

#[derive(Default, Debug, PartialEq, Clone, Serialize, Deserialize)]
/// Aggregate metrics for a commit, combining commit-time and post-commit measurements.
#[serde(rename_all = "camelCase")]
pub struct Metrics {
    /// Number of retries before a successful commit
    pub num_retries: u64,

    /// Whether a new checkpoint was created as part of this commit
    pub new_checkpoint_created: bool,

    /// Number of log files cleaned up
    pub num_log_files_cleaned_up: u64,
}

/// Error raised while commititng transaction
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum TransactionError {
    /// Version already exists
    #[error("Tried committing existing table version: {0}")]
    VersionAlreadyExists(Version),

    /// Error returned when reading the delta log object failed.
    #[error("Error serializing commit log to json: {json_err}")]
    SerializeLogJson {
        /// Commit log record JSON serialization error.
        json_err: serde_json::error::Error,
    },

    /// Error returned when reading the delta log object failed.
    #[error("Log storage error: {}", .source)]
    ObjectStore {
        /// Storage error details when reading the delta log object failed.
        #[from]
        source: ObjectStoreError,
    },

    /// Error returned when a commit conflict occurred
    #[error("Failed to commit transaction: {0}")]
    CommitConflict(#[from] CommitConflictError),

    /// Error returned when maximum number of commit trioals is exceeded
    #[error("Failed to commit transaction: {0}")]
    MaxCommitAttempts(i32),

    /// The transaction includes Remove action with data change but Delta table is append-only
    #[error(
        "The transaction includes Remove action with data change but Delta table is append-only"
    )]
    DeltaTableAppendOnly,

    /// Error returned when unsupported table features are required
    #[error("Unsupported table features required: {0:?}")]
    UnsupportedTableFeatures(Vec<TableFeature>),

    /// Error returned when table features are required but not specified
    #[error("Table features must be specified, please specify: {0:?}")]
    TableFeaturesRequired(TableFeature),

    /// The transaction failed to commit due to an error in an implementation-specific layer.
    /// Currently used by DynamoDb-backed S3 log store when database operations fail.
    #[error("Transaction failed: {msg}")]
    LogStoreError {
        /// Detailed message for the commit failure.
        msg: String,
        /// underlying error in the log store transactional layer.
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    /// The application transactions of one commit have the same appId with two versions
    #[error(
        "Application transactions for one commit have appId {app_id} with two versions {first} and {second}"
    )]
    ConflictingAppTransactions {
        /// The appId the conflicting application transactions share.
        app_id: String,
        /// The version of the earlier application transaction.
        first: i64,
        /// The version of the later application transaction.
        second: i64,
    },
}

impl From<TransactionError> for DeltaTableError {
    fn from(err: TransactionError) -> Self {
        match err {
            TransactionError::VersionAlreadyExists(version) => {
                DeltaTableError::VersionAlreadyExists(version)
            }
            TransactionError::SerializeLogJson { json_err } => {
                DeltaTableError::SerializeLogJson { json_err }
            }
            TransactionError::ObjectStore { source } => DeltaTableError::ObjectStore { source },
            other => DeltaTableError::Transaction { source: other },
        }
    }
}

/// Error raised while committing a transaction
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum CommitBuilderError {}

impl From<CommitBuilderError> for DeltaTableError {
    fn from(err: CommitBuilderError) -> Self {
        DeltaTableError::CommitValidation { source: err }
    }
}

/// Reference to some structure that contains mandatory attributes for performing a commit.
pub trait TableReference: Send + Sync {
    /// Well known table configuration
    fn config(&self) -> &TableProperties;

    /// Get the table protocol of the snapshot
    fn protocol(&self) -> &Protocol;

    /// Get the table metadata of the snapshot
    fn metadata(&self) -> &Metadata;

    /// Try to cast this table reference to a `EagerSnapshot`
    fn eager_snapshot(&self) -> &EagerSnapshot;
}

impl TableReference for EagerSnapshot {
    fn protocol(&self) -> &Protocol {
        EagerSnapshot::protocol(self)
    }

    fn metadata(&self) -> &Metadata {
        EagerSnapshot::metadata(self)
    }

    fn config(&self) -> &TableProperties {
        self.table_properties()
    }

    fn eager_snapshot(&self) -> &EagerSnapshot {
        self
    }
}

impl TableReference for DeltaTableState {
    fn config(&self) -> &TableProperties {
        self.snapshot.config()
    }

    fn protocol(&self) -> &Protocol {
        self.snapshot.protocol()
    }

    fn metadata(&self) -> &Metadata {
        self.snapshot.metadata()
    }

    fn eager_snapshot(&self) -> &EagerSnapshot {
        &self.snapshot
    }
}

/// Data that was actually written to the log store.
#[derive(Debug)]
pub struct CommitData {
    /// The actions
    pub actions: Vec<Action>,
    /// The Operation
    pub operation: DeltaOperation,
    /// The Metadata
    pub app_metadata: HashMap<String, Value>,
    /// Application specific transaction
    pub app_transactions: Vec<Transaction>,
}

/// Moves reserved commit metadata into typed CommitInfo fields.
///
/// This prevents serde flatten from serializing duplicate commitInfo keys when callers pass fields
/// such as readVersion or operationParameters through custom metadata. Rust callers keep the
/// existing tolerant behavior: invalid reserved metadata is logged and dropped. Python validates
/// the same key set early in validate_reserved_commit_metadata and raises ValueError instead.
/// See issue 4443 for the Python custom metadata request that introduced this normalization path.
fn normalize_reserved_commit_metadata(
    commit_info: &mut CommitInfo,
    app_metadata: &mut HashMap<String, Value>,
) {
    match app_metadata.remove("operationParameters") {
        Some(Value::Object(operation_parameters)) => {
            let generated_parameters = commit_info
                .operation_parameters
                .get_or_insert_with(HashMap::new);
            for (key, value) in operation_parameters {
                generated_parameters
                    .entry(key)
                    .or_insert_with(|| operation_parameter_value(value));
            }
        }
        Some(value) => log_unexpected_reserved_metadata_type(
            "operationParameters",
            &value,
            "object with string-compatible values",
        ),
        None => {}
    }

    if let Some(value) = app_metadata.remove("readVersion") {
        if let Some(value) = value.as_u64() {
            if commit_info.read_version.is_none() {
                commit_info.read_version = Some(value);
            }
        } else {
            log_unexpected_reserved_metadata_type("readVersion", &value, "non-negative integer");
        }
    }

    promote_string_reserved_metadata(app_metadata, "userId", &mut commit_info.user_id);
    promote_string_reserved_metadata(app_metadata, "userName", &mut commit_info.user_name);
    promote_string_reserved_metadata(app_metadata, "userMetadata", &mut commit_info.user_metadata);

    if let Some(value) = app_metadata.remove("isolationLevel") {
        if let Some(value) = value
            .as_str()
            .and_then(|value| IsolationLevel::from_str(value).ok())
        {
            if commit_info.isolation_level.is_none() {
                commit_info.isolation_level = Some(value);
            }
        } else {
            log_unexpected_reserved_metadata_type(
                "isolationLevel",
                &value,
                "valid IsolationLevel string",
            );
        }
    }

    if let Some(value) = app_metadata.remove("isBlindAppend") {
        if let Some(value) = value.as_bool() {
            if commit_info.is_blind_append.is_none() {
                commit_info.is_blind_append = Some(value);
            }
        } else {
            log_unexpected_reserved_metadata_type("isBlindAppend", &value, "boolean");
        }
    }

    promote_string_reserved_metadata(app_metadata, "txnId", &mut commit_info.txn_id);

    for key in RESERVED_COMMIT_INFO_KEYS {
        app_metadata.remove(*key);
    }
}

fn promote_string_reserved_metadata(
    metadata: &mut HashMap<String, Value>,
    key: &'static str,
    target: &mut Option<String>,
) {
    let Some(value) = metadata.remove(key) else {
        return;
    };

    if let Value::String(value) = value {
        if target.is_none() {
            *target = Some(value);
        }
    } else {
        log_unexpected_reserved_metadata_type(key, &value, "string");
    }
}

fn log_unexpected_reserved_metadata_type(key: &str, value: &Value, expected: &str) {
    debug!(
        key,
        expected,
        actual = json_value_kind(value),
        "Ignoring reserved commit metadata key with unexpected type"
    );
}

fn json_value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn assign_commit_info_metadata(
    commit_info: &mut CommitInfo,
    app_metadata: &mut HashMap<String, Value>,
) {
    normalize_reserved_commit_metadata(commit_info, app_metadata);

    let mut existing_info = std::mem::take(&mut commit_info.info);
    normalize_reserved_commit_metadata(commit_info, &mut existing_info);
    // app_metadata is the override layer for flattened commit info. It fills missing typed fields
    // above, and wins over provided CommitInfo.info keys for custom fields.
    for (key, value) in existing_info {
        app_metadata.entry(key).or_insert(value);
    }
    debug_assert!(
        RESERVED_COMMIT_INFO_KEYS
            .iter()
            .all(|key| !app_metadata.contains_key(*key))
    );

    commit_info.info = app_metadata.clone();
}

/// Populate `commitInfo.inCommitTimestamp` when the table has the `InCommitTimestamp` writer
/// feature enabled. delta-rs otherwise leaves the field unset, which is invalid for such tables
/// (readers derive commit timestamps from it).
fn maybe_set_in_commit_timestamp(data: &mut CommitData, table_data: Option<&dyn TableReference>) {
    let has_ict = table_data
        .and_then(|t| t.protocol().writer_features_set())
        .map(|features| features.contains(&TableFeature::InCommitTimestamp))
        .unwrap_or(false);
    if !has_ict {
        return;
    }
    if let Some(Action::CommitInfo(commit_info)) = data
        .actions
        .iter_mut()
        .find(|action| matches!(action, Action::CommitInfo(_)))
    {
        commit_info.in_commit_timestamp = Some(Utc::now().timestamp_millis());
    }
}

impl CommitData {
    /// Create new data to be committed
    pub fn new(
        mut actions: Vec<Action>,
        operation: DeltaOperation,
        mut app_metadata: HashMap<String, Value>,
        app_transactions: Vec<Transaction>,
    ) -> Self {
        let mut index = actions
            .iter()
            .position(|action| matches!(action, Action::CommitInfo(..)))
            .unwrap_or(0);
        if index != 0 {
            actions[..=index].rotate_right(1);
            index = 0;
        }
        if let Some(Action::CommitInfo(commit_info)) = actions.get_mut(index) {
            // Callers that provide a CommitInfo action own generated typed fields such as
            // timestamp and engineInfo. Flattened app metadata overrides custom keys, and callers
            // may provide clientVersion for compatibility.
            assign_commit_info_metadata(commit_info, &mut app_metadata);
        } else {
            let mut commit_info = operation.get_commit_info();
            commit_info.timestamp = Some(Utc::now().timestamp_millis());
            // clientVersion is provenance metadata, but it is not reserved. Callers can override it
            // while engineInfo remains a generated typed CommitInfo field.
            app_metadata
                .entry("clientVersion".to_string())
                .or_insert(Value::String(format!("delta-rs.{}", crate_version())));

            assign_commit_info_metadata(&mut commit_info, &mut app_metadata);
            // commit info should be the first action to support in-commit timestamps.
            actions.insert(0, Action::CommitInfo(commit_info));
        }

        if let Some(Action::CommitInfo(commit_info)) = actions.get_mut(index)
            && commit_info.txn_id.is_none()
        {
            commit_info.txn_id = Some(uuid::Uuid::new_v4().to_string());
        }

        for txn in &app_transactions {
            actions.push(Action::Txn(txn.clone()))
        }

        CommitData {
            actions,
            operation,
            app_metadata,
            app_transactions,
        }
    }

    /// Obtain the byte representation of the commit.
    pub fn get_bytes(&self) -> Result<bytes::Bytes, TransactionError> {
        let mut jsons = Vec::<String>::new();
        for action in &self.actions {
            let json = serde_json::to_string(action)
                .map_err(|e| TransactionError::SerializeLogJson { json_err: e })?;
            jsons.push(json);
        }
        Ok(bytes::Bytes::from(jsons.join("\n")))
    }

    #[cfg(test)]
    fn commit_info(&self) -> Option<&CommitInfo> {
        self.actions.iter().find_map(|action| match action {
            Action::CommitInfo(info) => Some(info),
            _ => None,
        })
    }

    fn commit_info_mut(&mut self) -> Option<&mut CommitInfo> {
        self.actions.iter_mut().find_map(|action| match action {
            Action::CommitInfo(info) => Some(info),
            _ => None,
        })
    }

    fn update_commit_info(&mut self, num_retries: u64, prev_ict: Option<i64>) -> bool {
        let Some(info) = self.commit_info_mut() else {
            return false;
        };
        let mut changed = false;
        if num_retries > 0
            && let Some(Value::Object(metrics)) = info.info.get_mut("operationMetrics")
        {
            metrics.insert("num_retries".to_string(), num_retries.into());
            changed = true;
        }

        if info.in_commit_timestamp.is_some() || prev_ict.is_some() {
            let now = Utc::now().timestamp_millis();
            let ict = prev_ict.map_or(now, |prev| now.max(prev + 1));
            if info.in_commit_timestamp != Some(ict) {
                info.in_commit_timestamp = Some(ict);
                changed = true;
            }
        }
        changed
    }
}

#[derive(Clone, Debug, Copy)]
/// Properties for post commit hook.
pub struct PostCommitHookProperties {
    create_checkpoint: bool,
    /// Override the EnableExpiredLogCleanUp setting, if None config setting is used
    cleanup_expired_logs: Option<bool>,
}

#[derive(Clone, Debug)]
/// End user facing interface to be used by operations on the table.
/// Enable controlling commit behaviour and modifying metadata that is written during a commit.
pub struct CommitProperties {
    pub(crate) app_metadata: HashMap<String, Value>,
    pub(crate) app_transaction: Vec<Transaction>,
    max_retries: usize,
    create_checkpoint: bool,
    cleanup_expired_logs: Option<bool>,
}

impl Default for CommitProperties {
    fn default() -> Self {
        Self {
            app_metadata: Default::default(),
            app_transaction: Vec::new(),
            max_retries: DEFAULT_RETRIES,
            create_checkpoint: true,
            cleanup_expired_logs: None,
        }
    }
}

/// Fails when one appId appears with two versions. Exact repeats are not an error here.
fn check_app_transactions(txns: &[Transaction]) -> Result<(), TransactionError> {
    for (i, txn) in txns.iter().enumerate() {
        let earlier = txns
            .iter()
            .take(i)
            .find(|earlier| earlier.app_id == txn.app_id && earlier.version != txn.version);
        if let Some(earlier) = earlier {
            return Err(TransactionError::ConflictingAppTransactions {
                app_id: txn.app_id.clone(),
                first: earlier.version,
                second: txn.version,
            });
        }
    }
    Ok(())
}

impl CommitProperties {
    /// Specify metadata the be committed
    pub fn with_metadata(
        mut self,
        metadata: impl IntoIterator<Item = (String, serde_json::Value)>,
    ) -> Self {
        self.app_metadata = HashMap::from_iter(metadata);
        self
    }

    /// Specify maximum number of times to retry the transaction before failing to commit
    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Specify if it should create a checkpoint when the commit interval condition is met
    pub fn with_create_checkpoint(mut self, create_checkpoint: bool) -> Self {
        self.create_checkpoint = create_checkpoint;
        self
    }

    /// Add an application transaction to the commit. An exact repeat is dropped; the same appId
    /// with another version is an error.
    pub fn with_application_transaction(mut self, txn: Transaction) -> DeltaResult<Self> {
        let mut txns = std::mem::take(&mut self.app_transaction);
        txns.push(txn);
        self.set_app_transactions(txns)
    }

    /// Replace the application transactions of the commit. Exact repeats are dropped; one appId
    /// with two versions is an error.
    pub fn with_application_transactions(self, txns: Vec<Transaction>) -> DeltaResult<Self> {
        self.set_app_transactions(txns)
    }

    fn set_app_transactions(mut self, txns: Vec<Transaction>) -> DeltaResult<Self> {
        check_app_transactions(&txns)?;
        let mut kept: Vec<Transaction> = Vec::with_capacity(txns.len());
        for txn in txns {
            if !kept.iter().any(|k| k.app_id == txn.app_id) {
                kept.push(txn);
            }
        }
        self.app_transaction = kept;
        Ok(self)
    }

    /// Specify if it should clean up the logs when the logRetentionDuration interval is met
    pub fn with_cleanup_expired_logs(mut self, cleanup_expired_logs: Option<bool>) -> Self {
        self.cleanup_expired_logs = cleanup_expired_logs;
        self
    }
}

impl From<CommitProperties> for CommitBuilder {
    fn from(value: CommitProperties) -> Self {
        CommitBuilder {
            max_retries: value.max_retries,
            app_metadata: value.app_metadata,
            post_commit_hook: Some(PostCommitHookProperties {
                create_checkpoint: value.create_checkpoint,
                cleanup_expired_logs: value.cleanup_expired_logs,
            }),
            app_transaction: value.app_transaction,
            ..Default::default()
        }
    }
}

/// Prepare data to be committed to the Delta log and control how the commit is performed
pub struct CommitBuilder {
    actions: Vec<Action>,
    app_metadata: HashMap<String, Value>,
    app_transaction: Vec<Transaction>,
    max_retries: usize,
    post_commit_hook: Option<PostCommitHookProperties>,
    read_files: Option<Arc<[Add]>>,
}

impl Default for CommitBuilder {
    fn default() -> Self {
        CommitBuilder {
            actions: Vec::new(),
            app_metadata: HashMap::new(),
            app_transaction: Vec::new(),
            max_retries: DEFAULT_RETRIES,
            post_commit_hook: None,
            read_files: None,
        }
    }
}

impl<'a> CommitBuilder {
    /// Actions to be included in the commit
    pub fn with_actions(mut self, actions: Vec<Action>) -> Self {
        self.actions = actions;
        self
    }

    /// Metadata for the operation performed like metrics, user, and notebook
    pub fn with_app_metadata(mut self, app_metadata: HashMap<String, Value>) -> Self {
        self.app_metadata = app_metadata;
        self
    }

    /// Maximum number of times to retry the transaction before failing to commit
    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Specify all the post commit hook properties
    pub fn with_post_commit_hook(mut self, post_commit_hook: PostCommitHookProperties) -> Self {
        self.post_commit_hook = Some(post_commit_hook);
        self
    }

    /// Files read by the transaction, checked against files removed by concurrent commits.
    ///
    /// If not set, all files matching the operation's read predicate are treated as read, or all
    /// files in the table if there is none. Concurrently added files are still checked against
    /// the read predicate. Files not listed are not checked, so an incomplete list can let a
    /// conflicting commit through.
    pub fn with_read_files(mut self, read_files: impl Into<Arc<[Add]>>) -> Self {
        self.read_files = Some(read_files.into());
        self
    }

    /// Prepare a Commit operation using the configured builder
    ///
    /// `log_store` is the store the commit is written through. Inside an operation this is the
    /// operation-scoped store; a standalone commit writes through the table's store directly.
    pub fn build(
        self,
        table_data: Option<&'a dyn TableReference>,
        log_store: LogStoreRef,
        operation: DeltaOperation,
    ) -> PreCommit<'a> {
        let mut data = CommitData::new(
            self.actions,
            operation,
            self.app_metadata,
            self.app_transaction,
        );
        maybe_set_in_commit_timestamp(&mut data, table_data);
        PreCommit {
            log_store,
            table_data,
            max_retries: self.max_retries,
            data,
            post_commit_hook: self.post_commit_hook,
            read_files: self.read_files,
        }
    }
}

/// Represents a commit that has not yet started but all details are finalized
pub struct PreCommit<'a> {
    log_store: LogStoreRef,
    table_data: Option<&'a dyn TableReference>,
    data: CommitData,
    max_retries: usize,
    post_commit_hook: Option<PostCommitHookProperties>,
    read_files: Option<Arc<[Add]>>,
}

impl<'a> IntoFuture for PreCommit<'a> {
    type Output = DeltaResult<FinalizedCommit>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.into_prepared_commit_future().await?.await?.await })
    }
}

impl<'a> PreCommit<'a> {
    /// Prepare the commit but do not finalize it
    pub fn into_prepared_commit_future(self) -> BoxFuture<'a, DeltaResult<PreparedCommit<'a>>> {
        let this = self;

        // Write delta log entry as temporary file to storage. For the actual commit,
        // the temporary file is moved (atomic rename) to the delta log folder within `commit` function.
        async fn write_tmp_commit(
            log_entry: Bytes,
            store: ObjectStoreRef,
        ) -> DeltaResult<CommitOrBytes> {
            let token = uuid::Uuid::new_v4().to_string();
            let path = Path::from_iter([DELTA_LOG_FOLDER, &format!("_commit_{token}.json.tmp")]);
            store.put(&path, log_entry.into()).await?;
            Ok(CommitOrBytes::TmpCommit(path))
        }

        Box::pin(async move {
            check_app_transactions(&this.data.app_transactions)?;
            if let Some(table_reference) = this.table_data {
                PROTOCOL.can_commit(table_reference, &this.data.actions, &this.data.operation)?;
            }

            let log_entry = this.data.get_bytes()?;

            // The committer decides how the payload is prepared: conditional-put stores take the
            // bytes, rename-based stores need a temporary commit file first.
            let committer = this.log_store.committer();
            let commit_or_bytes = match committer.payload_kind() {
                PayloadKind::Bytes => CommitOrBytes::LogBytes(log_entry),
                PayloadKind::TmpCommit => {
                    write_tmp_commit(log_entry, this.log_store.object_store()).await?
                }
            };

            Ok(PreparedCommit {
                commit_or_bytes,
                committer,
                log_store: this.log_store,
                table_data: this.table_data,
                max_retries: this.max_retries,
                data: this.data,
                post_commit: this.post_commit_hook,
                read_files: this.read_files,
            })
        })
    }
}

/// Represents an inflight commit
pub struct PreparedCommit<'a> {
    commit_or_bytes: CommitOrBytes,
    committer: Arc<dyn Committer>,
    log_store: LogStoreRef,
    data: CommitData,
    table_data: Option<&'a dyn TableReference>,
    max_retries: usize,
    post_commit: Option<PostCommitHookProperties>,
    read_files: Option<Arc<[Add]>>,
}

impl PreparedCommit<'_> {
    /// The temporary commit file created
    pub fn commit_or_bytes(&self) -> &CommitOrBytes {
        &self.commit_or_bytes
    }
}

impl<'a> IntoFuture for PreparedCommit<'a> {
    type Output = DeltaResult<PostCommit>;
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let mut commit_or_bytes = this.commit_or_bytes;
            let committer = this.committer;
            let log_store = this.log_store;
            let mut data = this.data;
            let post_commit = this.post_commit;
            let max_retries = this.max_retries;
            let read_files = this.read_files;

            // The version of the most recent commit attempt. Every non-success exit aborts that
            // attempt so that temporary commit files and staged commit entries do not leak.
            let mut attempted_version: Version = 0;

            let result: DeltaResult<PostCommit> = async {
                let mut attempt_number: usize = 1;

                // Handle the case where table doesn't exist yet (initial table creation)
                let read_snapshot: EagerSnapshot = if let Some(table_data) = this.table_data {
                    table_data.eager_snapshot().clone()
                } else {
                    debug!("committing initial table version 0");
                    let mut response = committer.commit(0, commit_or_bytes.clone()).await;
                    // A conditional put may have succeeded before its response was lost.
                    // Check for our own commit before handling a competing creator.
                    if matches!(
                        response,
                        Ok(CommitResponse::Conflict { .. })
                            | Err(TransactionError::VersionAlreadyExists(_))
                    ) && let CommitOrBytes::LogBytes(bytes) = &commit_or_bytes
                        && log_store.read_commit_entry(0).await?.as_ref() == Some(bytes)
                    {
                        response = Ok(CommitResponse::Committed);
                    }
                    match response {
                        Ok(CommitResponse::Committed) => {
                            return Ok(PostCommit {
                                version: 0,
                                data,
                                create_checkpoint: false,
                                cleanup_expired_logs: None,
                                log_store,
                                table_data: None,
                                metrics: CommitMetrics { num_retries: 0 },
                            });
                        }
                        Ok(CommitResponse::Conflict { .. })
                        | Err(TransactionError::VersionAlreadyExists(_)) => {
                            // Table was created by another writer since the `table_data.is_none()`
                            // check. Load the current table state and continue with the retry loop.
                            debug!("version 0 already exists, loading table state for retry");
                            attempt_number = 2;
                            let latest_version: Version = log_store.get_latest_version(0).await?;
                            EagerSnapshot::try_new(log_store.as_ref(), Some(latest_version)).await?
                        }
                        Err(e) => return Err(e.into()),
                    }
                };

                let mut read_snapshot = read_snapshot;

                let commit_span = info_span!(
                    "commit_with_retries",
                    base_version = read_snapshot.version(),
                    max_retries = max_retries,
                    attempt = field::Empty,
                    target_version = field::Empty,
                    conflicts_checked = 0
                );

                async {
                    let total_retries = max_retries + 1;
                    // The version and bytes of the last attempt that was reported as a conflict.
                    // A put can land even though its response is lost, so that version may hold
                    // our own commit.
                    let mut unconfirmed_attempt: Option<(Version, Bytes)> = None;
                    while attempt_number <= total_retries {
                        Span::current().record("attempt", attempt_number);
                        let latest_version = log_store
                            .get_latest_version(read_snapshot.version())
                            .await?;

                        if latest_version > read_snapshot.version() {
                            // If max_retries are set to 0, do not try to use the conflict checker to resolve the conflict
                            // and throw immediately
                            if max_retries == 0 {
                                warn!(
                                    base_version = read_snapshot.version(),
                                    latest_version = latest_version,
                                    "table updated but max_retries is 0, failing immediately"
                                );
                                return Err(TransactionError::MaxCommitAttempts(
                                    max_retries as i32,
                                )
                                .into());
                            }
                            warn!(
                                base_version = read_snapshot.version(),
                                latest_version = latest_version,
                                versions_behind = latest_version - read_snapshot.version(),
                                "table updated during transaction, checking for conflicts"
                            );
                            let mut steps = latest_version - read_snapshot.version();
                            let mut conflicts_checked = 0;

                            // Need to check for conflicts with each version between the read_snapshot and
                            // the latest!
                            while steps != 0 {
                                conflicts_checked += 1;
                                let winning_version = (latest_version - steps) + 1;
                                let summary = WinningCommitSummary::try_new(
                                    log_store.as_ref(),
                                    latest_version - steps,
                                    winning_version,
                                )
                                .await?;
                                if unconfirmed_attempt
                                    == Some((winning_version, summary.bytes.clone()))
                                {
                                    warn!(
                                        version = winning_version,
                                        "version holds our own commit, treating it as committed"
                                    );
                                    return Ok(committed(
                                        winning_version,
                                        data,
                                        post_commit,
                                        log_store,
                                        read_snapshot,
                                        attempt_number - 1,
                                    ));
                                }
                                let conflict_read_set = read_snapshot
                                    .snapshot()
                                    .conflict_read_set(log_store.as_ref())
                                    .await?;
                                let transaction_info = TransactionInfo::try_new(
                                    conflict_read_set,
                                    data.operation.read_predicate(),
                                    &data.actions,
                                    data.operation.read_whole_table(),
                                )?
                                .with_read_files(read_files.as_deref());
                                let conflict_checker = ConflictChecker::new(
                                    transaction_info,
                                    summary,
                                    Some(&data.operation),
                                );

                                match conflict_checker.check_conflicts() {
                                    Ok(_) => {}
                                    Err(err) => {
                                        error!(
                                            conflicts_checked = conflicts_checked,
                                            error = %err,
                                            "conflict detected, aborting transaction"
                                        );
                                        return Err(TransactionError::CommitConflict(err).into());
                                    }
                                }
                                steps -= 1;
                            }
                            Span::current().record("conflicts_checked", conflicts_checked);
                            debug!(
                                conflicts_checked = conflicts_checked,
                                "all conflicts resolved, updating snapshot"
                            );
                            // Update snapshot to latest version after successful conflict check
                            read_snapshot
                                .update(&log_store, Some(latest_version))
                                .await?;
                        }
                        let version: Version = latest_version + 1;
                        attempted_version = version;
                        Span::current().record("target_version", version);

                        // Calculate current retry count (attempt 1 = 0 retries, attempt 2 = 1 retry, etc.)
                        let current_retries = (attempt_number - 1) as u64;

                        let prev_ict = read_snapshot
                            .snapshot()
                            .in_commit_timestamp(log_store.as_ref())
                            .await?;
                        let changed = data.update_commit_info(current_retries, prev_ict);

                        if changed {
                            match &mut commit_or_bytes {
                                CommitOrBytes::LogBytes(bytes) => *bytes = data.get_bytes()?,
                                CommitOrBytes::TmpCommit(path) => {
                                    log_store
                                        .object_store()
                                        .put(path, data.get_bytes()?.into())
                                        .await?;
                                }
                            }
                        }
                        let payload = commit_or_bytes.clone();

                        let sent_bytes = match &payload {
                            CommitOrBytes::LogBytes(bytes) => Some(bytes.clone()),
                            CommitOrBytes::TmpCommit(_) => None,
                        };

                        match committer.commit(version, payload).await {
                            Ok(CommitResponse::Committed) => {
                                return Ok(committed(
                                    version,
                                    data,
                                    post_commit,
                                    log_store,
                                    read_snapshot,
                                    attempt_number,
                                ));
                            }
                            Ok(CommitResponse::Conflict { .. })
                            | Err(TransactionError::VersionAlreadyExists(_)) => {
                                warn!(
                                    version = version,
                                    attempt = attempt_number,
                                    "version already exists, will retry"
                                );
                                unconfirmed_attempt = sent_bytes.map(|bytes| (version, bytes));
                                // If the version already exists, loop through again and re-check
                                // conflicts
                                attempt_number += 1;
                            }
                            Err(err) => {
                                error!(
                                    version = version,
                                    error = %err,
                                    "commit failed, aborting"
                                );
                                return Err(err.into());
                            }
                        }
                    }

                    // Out of attempts. The last one may still have landed with its response lost.
                    if let Some((version, bytes)) = unconfirmed_attempt
                        && log_store.read_commit_entry(version).await? == Some(bytes)
                    {
                        warn!(
                            version = version,
                            "version holds our own commit, treating it as committed"
                        );
                        return Ok(committed(
                            version,
                            data,
                            post_commit,
                            log_store,
                            read_snapshot,
                            attempt_number - 1,
                        ));
                    }

                    error!(
                        max_retries = max_retries,
                        "exceeded maximum commit attempts"
                    );
                    Err(TransactionError::MaxCommitAttempts(max_retries as i32).into())
                }
                .instrument(commit_span)
                .await
            }
            .await;

            match result {
                Ok(post_commit) => Ok(post_commit),
                Err(err) => {
                    if let Err(abort_err) =
                        committer.abort(attempted_version, commit_or_bytes).await
                    {
                        warn!(error = %abort_err, "failed to abort commit attempt");
                    }
                    Err(err)
                }
            }
        })
    }
}

/// Builds the result of a transaction that committed `version` on attempt `attempt_number`.
fn committed(
    version: Version,
    data: CommitData,
    post_commit: Option<PostCommitHookProperties>,
    log_store: LogStoreRef,
    read_snapshot: EagerSnapshot,
    attempt_number: usize,
) -> PostCommit {
    info!(
        version = version,
        num_retries = attempt_number - 1,
        "transaction committed successfully"
    );
    PostCommit {
        version,
        data,
        create_checkpoint: post_commit.map(|v| v.create_checkpoint).unwrap_or_default(),
        cleanup_expired_logs: post_commit
            .map(|v| v.cleanup_expired_logs)
            .unwrap_or_default(),
        log_store,
        table_data: Some(Box::new(read_snapshot)),
        metrics: CommitMetrics {
            num_retries: (attempt_number - 1) as u64,
        },
    }
}

/// Represents items for the post commit hook
pub struct PostCommit {
    /// The winning version number of the commit
    pub version: Version,
    /// The data that was committed to the log store
    pub data: CommitData,
    create_checkpoint: bool,
    cleanup_expired_logs: Option<bool>,
    log_store: LogStoreRef,
    table_data: Option<Box<dyn TableReference>>,
    metrics: CommitMetrics,
}

impl PostCommit {
    /// Runs the post commit activities
    async fn run_post_commit_hook(&self) -> DeltaResult<(DeltaTableState, PostCommitMetrics)> {
        if let Some(table) = &self.table_data {
            let mut snapshot = table.eager_snapshot().clone();
            if self.version != snapshot.version() {
                snapshot
                    .update(&self.log_store, Some(self.version))
                    .await
                    .map_err(|e| {
                        if !self.log_store.is_catalog_managed() {
                            return e;
                        }
                        DeltaTableError::Generic(format!(
                            "version {} was committed, but refreshing the table state failed: \
                             {e}. Reload the table instead of retrying the write",
                            self.version
                        ))
                    })?;
            }

            let mut state = DeltaTableState { snapshot };

            let cleanup_logs = if self.log_store.is_catalog_managed() {
                false
            } else if let Some(cleanup_logs) = self.cleanup_expired_logs {
                cleanup_logs
            } else {
                state.table_config().enable_expired_log_cleanup()
            };

            let mut new_checkpoint_created = false;
            let mut num_log_files_cleaned_up: u64 = 0;

            // Catalog-managed tables always publish so the catalog's unbackfilled count stays low.
            if self.create_checkpoint || cleanup_logs || self.log_store.is_catalog_managed() {
                let version = self.version;
                let create_checkpoint = self.create_checkpoint;
                let checkpoint_interval = state.config().checkpoint_interval().get();
                let cutoff_timestamp = Utc::now().timestamp_millis()
                    - state.table_config().log_retention_duration().as_millis() as i64;

                // File-only work runs in a sibling scope. The operation-scoped store forwards
                // `begin_operation` to its parent, so on an isolating backend this is a second
                // isolated write set that is published on success and discarded on error.
                let maintenance = with_operation(&self.log_store, |log_store| async move {
                    log_store.publish_logs(version).await?;
                    let mut checkpoint_created = false;
                    if create_checkpoint {
                        checkpoint_created =
                            maybe_create_checkpoint(checkpoint_interval, version, &log_store)
                                .await?;
                    }
                    let mut files_cleaned_up: u64 = 0;
                    if cleanup_logs {
                        files_cleaned_up =
                            cleanup_expired_logs_for(version, log_store.as_ref(), cutoff_timestamp)
                                .await? as u64;
                    }
                    Ok((checkpoint_created, files_cleaned_up))
                })
                .await;

                match maintenance {
                    Ok((checkpoint_created, files_cleaned_up)) => {
                        new_checkpoint_created = checkpoint_created;
                        num_log_files_cleaned_up = files_cleaned_up;
                    }
                    Err(err) => {
                        warn!(
                            error = %err,
                            "post-commit checkpoint or log cleanup failed; the commit itself is durable, continuing"
                        );
                    }
                }
                if num_log_files_cleaned_up > 0 {
                    state = DeltaTableState::try_new(&self.log_store, Some(self.version)).await?;
                }
            }

            Ok((
                state,
                PostCommitMetrics {
                    new_checkpoint_created,
                    num_log_files_cleaned_up,
                },
            ))
        } else {
            let state = DeltaTableState::try_new(&self.log_store, Some(self.version)).await?;
            Ok((
                state,
                PostCommitMetrics {
                    new_checkpoint_created: false,
                    num_log_files_cleaned_up: 0,
                },
            ))
        }
    }
}

/// Create a checkpoint for `version` when the table's checkpoint interval says so.
async fn maybe_create_checkpoint(
    checkpoint_interval: u64,
    version: Version,
    log_store: &LogStoreRef,
) -> DeltaResult<bool> {
    if (version + 1).is_multiple_of(checkpoint_interval) {
        create_checkpoint_for(version, log_store.as_ref()).await?;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// A commit that successfully completed
pub struct FinalizedCommit {
    /// The new table state after a commit
    pub snapshot: DeltaTableState,

    /// Version of the finalized commit
    pub version: Version,

    /// Metrics associated with the commit operation
    pub metrics: Metrics,
}

impl std::fmt::Debug for FinalizedCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FinalizedCommit")
            .field("version", &self.version)
            .field("metrics", &self.metrics)
            .finish()
    }
}

impl FinalizedCommit {
    /// The new table state after a commit
    pub fn snapshot(&self) -> DeltaTableState {
        self.snapshot.clone()
    }
    /// Version of the finalized commit
    pub fn version(&self) -> Version {
        self.version
    }
}

impl std::future::IntoFuture for PostCommit {
    type Output = DeltaResult<FinalizedCommit>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let this = self;

        Box::pin(async move {
            let (snapshot, post_commit_metrics) = this.run_post_commit_hook().await?;
            Ok(FinalizedCommit {
                snapshot,
                version: this.version,
                metrics: Metrics {
                    num_retries: this.metrics.num_retries,
                    new_checkpoint_created: post_commit_metrics.new_checkpoint_created,
                    num_log_files_cleaned_up: post_commit_metrics.num_log_files_cleaned_up,
                },
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::kernel::IsolationLevel;
    use crate::logstore::{LogStore, StorageConfig, default_logstore::DefaultLogStore};
    use crate::protocol::SaveMode;
    #[cfg(feature = "datafusion")]
    use crate::test_utils::lost_response_store::LostResponseStore;
    #[cfg(feature = "datafusion")]
    use crate::writer::test_utils::get_record_batch;
    use object_store::{PutPayload, memory::InMemory};
    use serde_json::json;
    use url::Url;

    #[test]
    fn update_commit_info_bumps_in_commit_timestamp_past_previous() {
        let mut data = CommitData::new(vec![], append(), HashMap::new(), vec![]);
        let provenance = data.commit_info().unwrap().timestamp;
        let future = Utc::now().timestamp_millis() + 3_600_000;
        assert!(data.update_commit_info(0, Some(future)));
        let info = data.commit_info().unwrap();
        assert_eq!(info.in_commit_timestamp, Some(future + 1));
        assert_eq!(info.timestamp, provenance);
    }

    #[test]
    fn update_commit_info_recomputes_stale_in_commit_timestamp_from_clock() {
        let mut data = CommitData::new(vec![], append(), HashMap::new(), vec![]);
        data.commit_info_mut().unwrap().in_commit_timestamp = Some(100);
        let before = Utc::now().timestamp_millis();
        assert!(data.update_commit_info(0, Some(50)));
        let ict = data.commit_info().unwrap().in_commit_timestamp.unwrap();
        assert!(ict >= before, "{ict} < {before}");
    }

    #[test]
    fn update_commit_info_records_retries_in_operation_metrics() {
        let metadata = HashMap::from([("operationMetrics".to_string(), json!({"num_files": 1}))]);
        let mut data = CommitData::new(vec![], append(), metadata, vec![]);
        assert!(!data.update_commit_info(0, None));
        assert!(data.update_commit_info(2, None));
        assert_eq!(
            data.commit_info().unwrap().info["operationMetrics"]["num_retries"],
            json!(2)
        );
    }

    /// Prepares an append commit with `props` and returns the txn actions in its log entry.
    async fn prepare_commit_with_properties(
        props: CommitProperties,
    ) -> DeltaResult<Vec<Transaction>> {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("mem://app_transactions").unwrap();
        let log_store = Arc::new(DefaultLogStore::new(
            store.clone(),
            store,
            crate::logstore::LogStoreConfig::new(&url, StorageConfig::default()),
        ));
        let prepared = CommitBuilder::from(props)
            .build(None, log_store, append())
            .into_prepared_commit_future()
            .await?;
        let CommitOrBytes::LogBytes(bytes) = prepared.commit_or_bytes else {
            panic!("the default log store prepares the commit as bytes");
        };
        Ok(std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .filter_map(|line| match serde_json::from_str(line).unwrap() {
                Action::Txn(txn) => Some(txn),
                _ => None,
            })
            .collect())
    }

    #[test]
    fn commit_properties_drop_repeated_app_transaction() {
        let props = CommitProperties::default()
            .with_application_transactions(vec![
                Transaction::new("app-a", 1),
                Transaction::new("app-b", 1),
                Transaction::new("app-a", 1),
            ])
            .unwrap();
        assert_eq!(
            props.app_transaction,
            vec![Transaction::new("app-a", 1), Transaction::new("app-b", 1)]
        );

        let props = CommitProperties::default()
            .with_application_transaction(Transaction::new("app-a", 1))
            .unwrap()
            .with_application_transaction(Transaction::new("app-a", 1))
            .unwrap();
        assert_eq!(props.app_transaction, vec![Transaction::new("app-a", 1)]);

        let props = CommitProperties::default()
            .with_application_transactions(vec![
                Transaction::new_with_last_update("app-a", 1, Some(1)),
                Transaction::new_with_last_update("app-a", 1, Some(2)),
            ])
            .unwrap();
        assert_eq!(
            props.app_transaction,
            vec![Transaction::new_with_last_update("app-a", 1, Some(1))]
        );
    }

    #[test]
    fn commit_properties_reject_app_id_with_two_versions() {
        let err = CommitProperties::default()
            .with_application_transactions(vec![
                Transaction::new("app-a", 1),
                Transaction::new("app-a", 2),
            ])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("appId app-a with two versions 1 and 2"),
            "{err}"
        );

        let err = CommitProperties::default()
            .with_application_transaction(Transaction::new("app-a", 1))
            .unwrap()
            .with_application_transaction(Transaction::new("app-a", 2))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("appId app-a with two versions 1 and 2"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn prepared_commit_rejects_app_id_with_two_versions() {
        let props = CommitProperties {
            app_transaction: vec![Transaction::new("app-a", 1), Transaction::new("app-a", 2)],
            ..Default::default()
        };
        let err = prepare_commit_with_properties(props).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("appId app-a with two versions 1 and 2"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_try_commit_transaction() {
        let store = Arc::new(InMemory::new());
        let url = Url::parse("mem://what/is/this").unwrap();
        let log_store = DefaultLogStore::new(
            store.clone(),
            store.clone(),
            crate::logstore::LogStoreConfig::new(&url, StorageConfig::default()),
        );
        let version_path = Path::from("_delta_log/00000000000000000000.json");
        store.put(&version_path, PutPayload::new()).await.unwrap();

        let committer = log_store.committer();
        let res = committer
            .commit(0, CommitOrBytes::LogBytes(PutPayload::new().into()))
            .await
            .unwrap();
        // conflicts if file version already exists
        assert_eq!(res, CommitResponse::Conflict { version: 0 });

        // succeeds for next version
        let res = committer
            .commit(1, CommitOrBytes::LogBytes(PutPayload::new().into()))
            .await
            .unwrap();
        assert_eq!(res, CommitResponse::Committed);
    }

    #[test]
    fn test_commit_with_retries_tracing_span() {
        let span = info_span!(
            "commit_with_retries",
            base_version = 5,
            max_retries = 10,
            attempt = field::Empty,
            target_version = field::Empty,
            conflicts_checked = 0
        );

        let metadata = span.metadata().expect("span should have metadata");
        assert_eq!(metadata.name(), "commit_with_retries");
        assert_eq!(metadata.level(), &Level::INFO);
        assert!(metadata.is_span());

        span.record("attempt", 1);
        span.record("target_version", 6);
        span.record("conflicts_checked", 2);
    }

    #[test]
    fn test_commit_properties_with_retries() {
        let props = CommitProperties::default()
            .with_max_retries(5)
            .with_create_checkpoint(false);

        assert_eq!(props.max_retries, 5);
        assert!(!props.create_checkpoint);
    }

    #[test]
    fn test_commit_metrics() {
        let metrics = CommitMetrics { num_retries: 3 };
        assert_eq!(metrics.num_retries, 3);
    }

    #[test]
    fn test_commit_data_client_version() {
        let no_metadata = CommitData::new(
            vec![],
            DeltaOperation::FileSystemCheck {},
            HashMap::new(),
            vec![],
        );
        assert_eq!(
            *no_metadata.app_metadata.get("clientVersion").unwrap(),
            json!(format!("delta-rs.{}", crate_version()))
        );

        let with_metadata = CommitData::new(
            vec![],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([("clientVersion".to_owned(), json!("test-client.0.0.1"))]),
            vec![],
        );
        assert_eq!(
            *with_metadata.app_metadata.get("clientVersion").unwrap(),
            json!("test-client.0.0.1")
        );
    }

    fn commit_info(data: &CommitData) -> &CommitInfo {
        match &data.actions[0] {
            Action::CommitInfo(info) => info,
            action => panic!("expected first action to be commitInfo, got {action:?}"),
        }
    }

    #[test]
    fn test_commit_data_strips_and_promotes_reserved_metadata() {
        let data = CommitData::new(
            vec![],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([
                ("readVersion".to_owned(), json!(7)),
                ("userId".to_owned(), json!("user-1")),
                ("userName".to_owned(), json!("Jane Doe")),
                ("userMetadata".to_owned(), json!("metadata")),
                ("isolationLevel".to_owned(), json!("SnapshotIsolation")),
                ("isBlindAppend".to_owned(), json!(true)),
                ("timestamp".to_owned(), json!(1)),
                ("operation".to_owned(), json!("CUSTOM OPERATION")),
                ("engineInfo".to_owned(), json!("custom-engine")),
                ("custom".to_owned(), json!({"kept": true})),
            ]),
            vec![],
        );

        let info = commit_info(&data);
        assert_eq!(info.read_version, Some(7));
        assert_eq!(info.user_id.as_deref(), Some("user-1"));
        assert_eq!(info.user_name.as_deref(), Some("Jane Doe"));
        assert_eq!(info.user_metadata.as_deref(), Some("metadata"));
        assert_eq!(
            info.isolation_level,
            Some(IsolationLevel::SnapshotIsolation)
        );
        assert_eq!(info.is_blind_append, Some(true));
        assert_eq!(info.operation.as_deref(), Some("FSCK"));
        assert_ne!(info.engine_info.as_deref(), Some("custom-engine"));
        assert_eq!(info.info.get("custom"), Some(&json!({"kept": true})));

        for key in [
            "timestamp",
            "userId",
            "userName",
            "operation",
            "operationParameters",
            "readVersion",
            "isolationLevel",
            "isBlindAppend",
            "engineInfo",
            "userMetadata",
        ] {
            assert!(
                !info.info.contains_key(key),
                "reserved key {key} must not remain in flattened commit info"
            );
        }
    }

    #[test]
    fn test_commit_data_merges_operation_parameters_generated_keys_win() {
        let data = CommitData::new(
            vec![],
            DeltaOperation::Write {
                mode: SaveMode::Overwrite,
                partition_by: Some(vec!["id".to_owned()]),
                predicate: None,
            },
            HashMap::from([(
                "operationParameters".to_owned(),
                json!({
                    "mode": "custom-mode",
                    "partitionBy": "custom-partitioning",
                    "customParameter": {"kept": true},
                    "customBoolean": true,
                    "customNumber": 7,
                }),
            )]),
            vec![],
        );

        let info = commit_info(&data);
        let operation_parameters = info
            .operation_parameters
            .as_ref()
            .expect("operation parameters should be present");
        assert_eq!(operation_parameters.get("mode"), Some(&json!("Overwrite")));
        assert_eq!(
            operation_parameters.get("partitionBy"),
            Some(&json!("[\"id\"]"))
        );
        assert_eq!(
            operation_parameters.get("customParameter"),
            Some(&json!("{\"kept\":true}"))
        );
        assert_eq!(
            operation_parameters.get("customBoolean"),
            Some(&json!("true"))
        );
        assert_eq!(operation_parameters.get("customNumber"), Some(&json!("7")));
        assert!(!info.info.contains_key("operationParameters"));
    }

    #[test]
    fn test_commit_data_normalizes_reserved_keys_from_existing_commit_info_info() {
        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo {
                info: HashMap::from([
                    ("userName".to_owned(), json!("shadow-user")),
                    (
                        "operationParameters".to_owned(),
                        json!({"custom": {"kept": true}}),
                    ),
                    ("custom".to_owned(), json!("kept")),
                ]),
                ..Default::default()
            })],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([("custom".to_owned(), json!("metadata-wins"))]),
            vec![],
        );

        let info = commit_info(&data);
        assert_eq!(info.user_name.as_deref(), Some("shadow-user"));
        let operation_parameters = info
            .operation_parameters
            .as_ref()
            .expect("operation parameters should be promoted");
        assert_eq!(
            operation_parameters.get("custom"),
            Some(&json!("{\"kept\":true}"))
        );
        assert_eq!(info.info.get("custom"), Some(&json!("metadata-wins")));
        assert!(!info.info.contains_key("userName"));
        assert!(!info.info.contains_key("operationParameters"));
    }

    #[test]
    fn test_commit_data_does_not_promote_reserved_metadata_over_typed_fields() {
        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo {
                user_name: Some("typed-user".to_owned()),
                read_version: Some(10),
                ..Default::default()
            })],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([
                ("userName".to_owned(), json!("metadata-user")),
                ("readVersion".to_owned(), json!(11)),
                ("custom".to_owned(), json!("kept")),
            ]),
            vec![],
        );

        let info = commit_info(&data);
        assert_eq!(info.user_name.as_deref(), Some("typed-user"));
        assert_eq!(info.read_version, Some(10));
        assert!(!info.info.contains_key("userName"));
        assert!(!info.info.contains_key("readVersion"));
        assert_eq!(info.info.get("custom"), Some(&json!("kept")));
    }

    #[test]
    fn test_commit_data_strips_wrong_typed_reserved_metadata_without_clobbering_typed_fields() {
        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo {
                user_name: Some("typed-user".to_owned()),
                read_version: Some(10),
                ..Default::default()
            })],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([
                ("userName".to_owned(), json!(123)),
                ("readVersion".to_owned(), json!("abc")),
                ("isBlindAppend".to_owned(), json!("not-a-bool")),
                ("custom".to_owned(), json!("kept")),
            ]),
            vec![],
        );

        let info = commit_info(&data);
        assert_eq!(info.user_name.as_deref(), Some("typed-user"));
        assert_eq!(info.read_version, Some(10));
        assert_eq!(info.info.get("custom"), Some(&json!("kept")));
        assert!(!info.info.contains_key("userName"));
        assert!(!info.info.contains_key("readVersion"));
        assert!(!info.info.contains_key("isBlindAppend"));
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn concurrent_create_recognizes_its_own_lost_commit_response() {
        let store = Arc::new(LostResponseStore::default());
        let url = Url::parse("memory:///lost_create").unwrap();
        let table = crate::DeltaTableBuilder::from_url(url.clone())
            .unwrap()
            .with_storage_backend(store.clone(), url)
            .build()
            .unwrap();
        store
            .lose_next_create
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let table = table
            .write(vec![get_record_batch(None, false)])
            .await
            .unwrap();
        assert_eq!(
            store.lost_responses(),
            vec![Path::from(
                "lost_create/_delta_log/00000000000000000000.json"
            )]
        );
        assert_eq!(table.version(), Some(0));
        assert!(
            table
                .log_store()
                .read_commit_entry(1)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Creates a table on a store that loses the response of the next commit put.
    #[cfg(feature = "datafusion")]
    async fn table_losing_next_commit_response() -> crate::DeltaTable {
        let store = Arc::new(LostResponseStore::default());
        let url = Url::parse("memory:///lost_response").unwrap();
        let table = crate::DeltaTableBuilder::from_url(url.clone())
            .unwrap()
            .with_storage_backend(store.clone(), url)
            .build()
            .unwrap()
            .write(vec![get_record_batch(None, false)])
            .await
            .unwrap();
        store
            .lose_next_create
            .store(true, std::sync::atomic::Ordering::SeqCst);
        table
    }

    /// Checks that the commit after the table creation is in the log once.
    #[cfg(feature = "datafusion")]
    async fn assert_committed_once(table: &crate::DeltaTable) {
        assert_eq!(table.version(), Some(1));
        let next_commit = table.log_store().read_commit_entry(2).await.unwrap();
        assert!(next_commit.is_none());
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn append_with_lost_commit_response_commits_once() {
        let table = table_losing_next_commit_response()
            .await
            .write(vec![get_record_batch(None, false)])
            .await
            .unwrap();
        assert_committed_once(&table).await;
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn delete_with_lost_commit_response_succeeds() {
        let (table, _metrics) = table_losing_next_commit_response()
            .await
            .delete()
            .with_predicate("id = 'A'")
            .await
            .unwrap();
        assert_committed_once(&table).await;
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn lost_commit_response_on_last_attempt_succeeds() {
        let table = table_losing_next_commit_response()
            .await
            .write(vec![get_record_batch(None, false)])
            .with_commit_properties(CommitProperties::default().with_max_retries(0))
            .await
            .unwrap();
        assert_committed_once(&table).await;
    }

    #[test]
    fn test_txn_id_generated_and_stable() {
        let data = CommitData::new(
            vec![],
            DeltaOperation::FileSystemCheck {},
            HashMap::new(),
            vec![],
        );

        let info = commit_info(&data);
        assert!(info.txn_id.is_some());
        let txn_id_1 = info.txn_id.clone();

        assert!(uuid::Uuid::parse_str(txn_id_1.as_ref().unwrap()).is_ok());
    }

    #[test]
    fn test_txn_id_caller_supplied() {
        let supplied_txn_id = "caller-supplied-txn-id";
        let data = CommitData::new(
            vec![],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([("txnId".to_owned(), json!(supplied_txn_id))]),
            vec![],
        );

        let info = commit_info(&data);
        assert_eq!(info.txn_id.as_deref(), Some(supplied_txn_id));
    }

    #[test]
    fn test_txn_id_generated_for_caller_commit_info() {
        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo::default())],
            DeltaOperation::FileSystemCheck {},
            HashMap::new(),
            vec![],
        );

        let info = commit_info(&data);
        assert!(uuid::Uuid::parse_str(info.txn_id.as_deref().unwrap()).is_ok());
    }

    #[test]
    fn test_txn_id_kept_on_caller_commit_info() {
        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo {
                txn_id: Some("typed-txn-id".to_owned()),
                ..Default::default()
            })],
            DeltaOperation::FileSystemCheck {},
            HashMap::new(),
            vec![],
        );
        assert_eq!(commit_info(&data).txn_id.as_deref(), Some("typed-txn-id"));

        let data = CommitData::new(
            vec![Action::CommitInfo(CommitInfo::default())],
            DeltaOperation::FileSystemCheck {},
            HashMap::from([("txnId".to_owned(), json!("app-txn-id"))]),
            vec![],
        );
        assert_eq!(commit_info(&data).txn_id.as_deref(), Some("app-txn-id"));
    }

    fn append() -> DeltaOperation {
        DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by: None,
            predicate: None,
        }
    }

    fn write_three_versions(dir: &std::path::Path) {
        use crate::test_utils::catalog_managed::{metadata_action, write_commits};
        let commit_info = json!({"commitInfo": {"timestamp": 0, "operation": "WRITE"}});
        write_commits(
            dir,
            &[
                vec![
                    commit_info.clone(),
                    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                    metadata_action(json!({})),
                ],
                vec![commit_info.clone()],
                vec![commit_info],
            ],
        );
    }

    #[tokio::test]
    async fn test_in_commit_timestamp_exceeds_previous_commit() {
        use crate::test_utils::catalog_managed::{metadata_action, write_commits};
        let previous = 4_102_444_800_000_i64;
        let dir = tempfile::tempdir().unwrap();
        write_commits(
            dir.path(),
            &[vec![
                json!({"commitInfo": {
                    "timestamp": previous,
                    "inCommitTimestamp": previous,
                    "operation": "CREATE TABLE"
                }}),
                json!({"protocol": {
                    "minReaderVersion": 1,
                    "minWriterVersion": 7,
                    "writerFeatures": ["inCommitTimestamp"]
                }}),
                metadata_action(json!({"delta.enableInCommitTimestamps": "true"})),
            ]],
        );
        let (table, _) = crate::test_utils::catalog_managed::open(dir.path(), false).await;

        CommitBuilder::default()
            .build(Some(table.snapshot().unwrap()), table.log_store(), append())
            .await
            .unwrap();

        let log_store = table.log_store();
        let committed = crate::kernel::Snapshot::try_new(log_store.as_ref(), Some(1))
            .await
            .unwrap();
        let ict = committed
            .in_commit_timestamp(log_store.as_ref())
            .await
            .unwrap();
        assert_eq!(ict, Some(previous + 1));
    }

    #[tokio::test]
    async fn test_post_commit_maintenance_failure_keeps_refreshed_catalog_managed_state() {
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        write_three_versions(dir.path());
        let (table, store) = crate::test_utils::catalog_managed::open(dir.path(), true).await;
        let store = store.unwrap();
        store.fail_publish.store(true, Ordering::SeqCst);

        let finalized =
            CommitBuilder::from(CommitProperties::default().with_create_checkpoint(true))
                .build(Some(table.snapshot().unwrap()), store, append())
                .await
                .expect("a failed publish/checkpoint must not fail a ratified commit");
        assert_eq!(finalized.version(), 3);
        assert_eq!(finalized.snapshot().version(), 3);
        assert!(!finalized.metrics.new_checkpoint_created);
    }

    #[tokio::test]
    async fn test_post_commit_refresh_failure_reports_the_committed_version() {
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        write_three_versions(dir.path());
        let (table, store) = crate::test_utils::catalog_managed::open(dir.path(), true).await;
        let store = store.unwrap();
        store.fail_catalog_tail.store(true, Ordering::SeqCst);

        let err = CommitBuilder::default()
            .build(Some(table.snapshot().unwrap()), store, append())
            .await
            .expect_err("stale state must not be returned as a finalized commit");
        let msg = err.to_string();
        assert!(msg.contains("version 3 was committed"), "{msg}");
        assert!(msg.contains("catalog unavailable"), "{msg}");
        let committed =
            std::fs::read_to_string(dir.path().join("_delta_log/00000000000000000003.json"))
                .unwrap();
        assert!(committed.contains("txnId"), "{committed}");
    }

    #[test]
    fn test_rr() {}
}
