//! Exceptions for the deltalake crate
use chrono::{DateTime, Utc};
use object_store::Error as ObjectStoreError;

use crate::kernel::Version;
use crate::kernel::transaction::{CommitBuilderError, TransactionError};

/// A result returned by delta-rs
pub type DeltaResult<T, E = DeltaTableError> = Result<T, E>;

/// Whether an unsupported column-mapping access was a read or a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnMappingOperation {
    /// A read-path operation.
    Read,
    /// A write-path operation.
    Write,
}

impl std::fmt::Display for ColumnMappingOperation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ColumnMappingOperation::Read => f.write_str("read"),
            ColumnMappingOperation::Write => f.write_str("write"),
        }
    }
}

/// Delta Table specific error
#[allow(missing_docs)]
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum DeltaTableError {
    #[error("Kernel error: {0}")]
    KernelError(#[from] delta_kernel::error::Error),

    /// Error returned when reading the delta log object failed.
    #[error("Failed to read delta log object: {}", .source)]
    ObjectStore {
        /// Storage error details when reading the delta log object failed.
        #[from]
        source: ObjectStoreError,
    },

    /// Error returned when parsing checkpoint parquet.
    #[error("Failed to parse parquet: {}", .source)]
    Parquet {
        /// Parquet error details returned when reading the checkpoint failed.
        #[from]
        source: parquet::errors::ParquetError,
    },

    /// Error returned when converting the schema in Arrow format failed.
    #[error("Failed to convert into Arrow schema: {}", .source)]
    Arrow {
        /// Arrow error details returned when converting the schema in Arrow format failed
        #[from]
        source: arrow::error::ArrowError,
    },

    /// Error returned when the log record has an invalid JSON.
    #[error("Invalid JSON in log record, version={}, line=`{}`, err=`{}`", .version, .line, .json_err)]
    InvalidJsonLog {
        /// JSON error details returned when parsing the record JSON.
        json_err: serde_json::error::Error,
        /// invalid log entry content.
        line: String,
        /// corresponding table version for the log file.
        version: Version,
    },

    /// Error returned when the log contains invalid stats JSON.
    #[error("Invalid JSON in file stats: {}", .json_err)]
    InvalidStatsJson {
        /// JSON error details returned when parsing the stats JSON.
        json_err: serde_json::error::Error,
    },

    /// Error returned when the DeltaTable has an invalid version.
    #[error("Invalid table version: {0}")]
    InvalidVersion(Version),

    /// Error returned when an operation requests an older version than the currently loaded one.
    #[error(
        "Cannot downgrade from version {current_version} to {requested_version}; use DeltaTable.load_version()"
    )]
    VersionDowngrade {
        /// The currently loaded version.
        current_version: Version,
        /// The requested older version.
        requested_version: Version,
    },

    /// Error returned when the datetime string is invalid for a conversion.
    #[error("Invalid datetime string: {}", .source)]
    InvalidDateTimeString {
        /// Parse error details returned of the datetime string parse error.
        #[from]
        source: chrono::ParseError,
    },

    /// Error returned when attempting to write bad data to the table
    #[error("{message}")]
    InvalidData {
        /// Action error details returned of the invalid action.
        message: String,
    },

    /// Error returned when it is not a DeltaTable.
    #[error("Not a Delta table: {0}")]
    NotATable(String),

    /// Error returned when no schema was found in the DeltaTable.
    #[error("No schema found, please make sure table is loaded.")]
    NoSchema,

    /// Error returned when writes are attempted with data that doesn't match the schema of the
    /// table
    #[error("Data does not match the schema or partitions of the table: {}", msg)]
    SchemaMismatch {
        /// Information about the mismatch
        msg: String,
    },

    /// Error returned when a partition is not formatted as a Hive Partition.
    #[error("This partition is not formatted with key=value: {}", .partition)]
    PartitionError {
        /// The malformed partition used.
        partition: String,
    },

    /// Error returned when a invalid partition filter was found.
    #[error("Invalid partition filter found: {}.", .partition_filter)]
    InvalidPartitionFilter {
        /// The invalid partition filter used.
        partition_filter: String,
    },

    /// Error returned when a line from log record is invalid.
    #[error("Failed to read line from log record")]
    Io {
        /// Source error details returned while reading the log record.
        #[from]
        source: std::io::Error,
    },

    /// Error raised while preparing a commit
    #[error("Commit actions are unsound: {source}")]
    CommitValidation {
        /// The source error
        source: CommitBuilderError,
    },

    /// Error raised while commititng transaction
    #[error("Transaction failed: {source}")]
    Transaction {
        /// The source error
        source: TransactionError,
    },

    /// Error returned when transaction is failed to be committed because given version already exists.
    #[error("Delta transaction failed, version {0} already exists.")]
    VersionAlreadyExists(Version),

    /// Error returned when user attempts to commit actions that don't belong to the next version.
    #[error("Delta transaction failed, version {0} does not follow {1}")]
    VersionMismatch(Version, Version),

    /// A Feature is missing to perform operation
    #[error("Delta-rs must be build with feature '{feature}' to support loading from: {url}.")]
    MissingFeature {
        /// Name of the missing feature
        feature: &'static str,
        /// Storage location url
        url: String,
    },

    /// A Feature is missing to perform operation
    #[error("Cannot infer storage location from: {0}")]
    InvalidTableLocation(String),

    /// Generic Delta Table error
    #[error("Log JSON serialization error: {json_err}")]
    SerializeLogJson {
        /// JSON serialization error
        json_err: serde_json::error::Error,
    },

    /// Generic Delta Table error
    #[error("Generic DeltaTable error: {0}")]
    Generic(String),

    /// Generic Delta Table error
    #[error("Generic error: {source}")]
    GenericError {
        /// Source error
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    #[error("Kernel: {source}")]
    Kernel {
        #[from]
        source: crate::kernel::Error,
    },

    #[error("Table metadata is invalid: {0}")]
    MetadataError(String),

    #[error("Table has not yet been initialized")]
    NotInitialized,

    #[error("Table has not yet been initialized with files, therefore {0} is not supported")]
    NotInitializedWithFiles(String),

    #[error("Change Data not enabled for version: {version}, Start: {start}, End: {end}")]
    ChangeDataNotRecorded {
        version: Version,
        start: Version,
        end: Version,
    },

    #[error("Reading a table version: {version} that does not have change data enabled")]
    ChangeDataNotEnabled { version: Version },

    #[error("Invalid version. Start version {start} is greater than end version {end}")]
    ChangeDataInvalidVersionRange { start: Version, end: Version },

    #[error("Starting timestamp {ending_timestamp} is greater than latest commit timestamp")]
    ChangeDataTimestampGreaterThanCommit { ending_timestamp: DateTime<Utc> },

    /// A data file referenced by a commit in the CDF read range is missing from
    /// object storage, typically because `VACUUM` removed it past
    /// `delta.deletedFileRetentionDuration` while `delta.logRetentionDuration`
    /// kept the referencing commit log entry around. CDF reads are bounded by
    /// `deletedFileRetentionDuration`; set it to span the CDF range you need, or
    /// start the CDF read at a later version.
    #[error(
        "Change data file for version {version} is missing from storage: {path}. \
         This file was likely removed by VACUUM. CDF reads are bounded by \
         `delta.deletedFileRetentionDuration` (currently stricter than \
         `delta.logRetentionDuration`). {retention_guidance}"
    )]
    ChangeDataFileNotFound {
        /// The commit version whose `add`/`remove`/`cdc` action referenced this path.
        version: Version,
        /// The missing object-store path.
        path: String,
        /// Human-readable guidance on how to adjust retention or the CDF range.
        retention_guidance: String,
    },

    #[error("No starting version or timestamp provided for CDC")]
    NoStartingVersionOrTimestamp,

    /// Error returned when an operation is attempted on a column-mapped table that does not
    /// yet support column mapping.
    #[error("Column mapping is not supported for {mode} operation '{operation}' yet")]
    UnsupportedColumnMapping {
        /// Whether the unsupported access was a read or a write.
        mode: ColumnMappingOperation,
        /// Human-readable description of the operation (e.g. "ADD COLUMN").
        operation: String,
    },

    /// Error returned when an operation that requires column mapping is attempted on a table
    /// that does not have it enabled.
    #[error(
        "Operation '{operation}' requires column mapping to be enabled on the table \
         (delta.columnMapping.mode = 'name' or 'id')"
    )]
    ColumnMappingRequired {
        /// Human-readable description of the operation (e.g. "DROP COLUMNS").
        operation: String,
    },
}

impl From<object_store::path::Error> for DeltaTableError {
    fn from(err: object_store::path::Error) -> Self {
        Self::GenericError {
            source: Box::new(err),
        }
    }
}

impl From<serde_json::Error> for DeltaTableError {
    fn from(value: serde_json::Error) -> Self {
        DeltaTableError::InvalidStatsJson { json_err: value }
    }
}

impl From<delta_kernel::KernelError> for DeltaTableError {
    fn from(err: delta_kernel::KernelError) -> Self {
        DeltaTableError::KernelError(delta_kernel::Error::Kernel(err))
    }
}

impl DeltaTableError {
    /// Crate a NotATable Error with message for given path.
    pub fn not_a_table(path: impl AsRef<str>) -> Self {
        let msg = format!(
            "No snapshot or version 0 found, perhaps {} is an empty dir?",
            path.as_ref()
        );
        Self::NotATable(msg)
    }

    /// Create a [Generic](DeltaTableError::Generic) error with the given message.
    pub fn generic(msg: impl ToString) -> Self {
        Self::Generic(msg.to_string())
    }

    /// Construct an [`UnsupportedColumnMapping`](DeltaTableError::UnsupportedColumnMapping) error.
    pub fn unsupported_column_mapping(
        mode: ColumnMappingOperation,
        operation: impl ToString,
    ) -> Self {
        Self::UnsupportedColumnMapping {
            mode,
            operation: operation.to_string(),
        }
    }

    /// Construct a [`ColumnMappingRequired`](DeltaTableError::ColumnMappingRequired) error.
    pub fn column_mapping_required(operation: impl ToString) -> Self {
        Self::ColumnMappingRequired {
            operation: operation.to_string(),
        }
    }
}
