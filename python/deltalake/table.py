from __future__ import annotations

import json
import math
import warnings
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Literal,
    NamedTuple,
    Union,
    cast,
)

from arro3.core import RecordBatchReader, Table
from arro3.core.types import (
    ArrowArrayExportable,
    ArrowSchemaExportable,
    ArrowStreamExportable,
)

from deltalake._internal import (
    PyMergeBuilder,
    RawDeltaTable,
    TableFeatures,
)
from deltalake._internal import create_deltalake as _create_deltalake
from deltalake._util import deprecate_positional_commit_args, encode_partition_value
from deltalake.exceptions import DeltaProtocolError
from deltalake.schema import Field as DeltaField
from deltalake.schema import Schema as DeltaSchema
from deltalake.session import _resolve_session_config
from deltalake.writer._conversion import _convert_arro3_schema_to_delta

if TYPE_CHECKING:
    import os

    import pandas as pd
    import pyarrow
    import pyarrow.fs as pa_fs
    from pyarrow.dataset import (
        Expression,
        ParquetReadOptions,
    )

    from deltalake.session import SessionConfig, SessionConfigValue
    from deltalake.transaction import (
        AddAction,
        CommitProperties,
        PostCommitHookProperties,
        RemoveAction,
    )
    from deltalake.writer.properties import WriterProperties


MAX_SUPPORTED_PYARROW_WRITER_VERSION = 7
NOT_SUPPORTED_PYARROW_WRITER_VERSIONS = [3, 4, 5, 6]
SUPPORTED_WRITER_FEATURES = {
    "appendOnly",
    "invariants",
    "timestampNtz",
    "v2Checkpoint",
    "variantType",
    "variantType-preview",
}

MAX_SUPPORTED_READER_VERSION = 3
NOT_SUPPORTED_READER_VERSION = -1
SUPPORTED_READER_FEATURES = {
    "timestampNtz",
    "v2Checkpoint",
    "variantType",
    "variantType-preview",
}

# Appended to the pyarrow engine's refusals of tables the datafusion engine reads.
_DATAFUSION_ENGINE_HINT = (
    ' Read the table with the datafusion engine instead: pass engine="datafusion" '
    "to to_pyarrow_table or to_pandas, or use DeltaTable.scan."
)

FSCK_METRICS_FILES_REMOVED_LABEL = "files_removed"

FilterLiteralType = tuple[str, str, Any]
FilterConjunctionType = list[FilterLiteralType]
FilterDNFType = list[FilterConjunctionType]
FilterType = Union[FilterConjunctionType, FilterDNFType]
PartitionFilterType = list[tuple[str, str, Union[str, list[str]]]]
FilePruningPredicateType = Union[str, FilterType]


def _merge_deprecated_filters(
    deprecated_name: str,
    deprecated_value: FilterType | None,
    file_pruning_predicate: FilePruningPredicateType | None,
) -> FilePruningPredicateType | None:
    if deprecated_value is None:
        return file_pruning_predicate
    if file_pruning_predicate is not None:
        raise ValueError(
            f"`{deprecated_name}` is deprecated; pass only `file_pruning_predicate`"
        )
    warnings.warn(
        f"`{deprecated_name}` is deprecated; pass the filters to "
        "`file_pruning_predicate` instead",
        DeprecationWarning,
        stacklevel=3,
    )
    return deprecated_value


def _encode_filter_conjunction(
    conjunction: FilterConjunctionType,
) -> PartitionFilterType:
    """Encode the values of one conjunction of filter tuples to their partition
    string form."""
    encoded: PartitionFilterType = []
    for field, op, value in conjunction:
        str_value: str | list[str]
        if isinstance(value, (list, tuple, set)):
            str_value = [encode_partition_value(val) for val in value]
        else:
            str_value = encode_partition_value(value)
        encoded.append((field, op, str_value))
    return encoded


def _warn_pyarrow_engine(method: str) -> None:
    warnings.warn(
        f"The pyarrow engine of {method} is deprecated and will be removed in a "
        'future release; pass engine="datafusion". The engines differ in edge '
        'cases: see the "Choosing an engine" section of the Querying Delta '
        "Tables docs before migrating.",
        DeprecationWarning,
        stacklevel=3,
    )


_SQL_FILTER_OPS = frozenset({"=", "==", "!=", "<", "<=", ">", ">=", "in", "not in"})


def _sql_identifier(name: str) -> str:
    """Double-quote an identifier so case survives and any name is legal."""
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float) and not math.isfinite(value):
        return f"'{value}'"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, bytes):
        return f"X'{value.hex()}'"
    escaped = encode_partition_value(value).replace("'", "''")
    return f"'{escaped}'"


def _sql_filter_literal(literal: FilterLiteralType) -> str:
    """Render one (column, op, value) tuple with the engine's declared
    semantics: `= None` is IS NULL, a None in an `in` list matches NULLs, and
    `not in` keeps SQL three-valued logic."""
    match literal:
        case tuple((str() as column, str() as op, value)) if op in _SQL_FILTER_OPS:
            pass
        case tuple((_, _, _)):
            raise ValueError(
                f"invalid filter {literal!r}; expected a string column and an "
                f"operator among =, !=, <, <=, >, >=, in, not in"
            )
        case _:
            raise ValueError(f"filter must be a (column, op, value) tuple: {literal!r}")

    ident = _sql_identifier(column)
    match op, value:
        case "not in", list() | tuple() | set() if not value:
            return "TRUE"
        case "not in", list() | tuple() | set():
            return f"{ident} NOT IN ({', '.join(_sql_literal(v) for v in value)})"
        case "in", list() | tuple() | set():
            non_null = [v for v in value if v is not None]
            has_null = len(non_null) != len(value)
            in_clause = f"{ident} IN ({', '.join(_sql_literal(v) for v in non_null)})"
            match non_null, has_null:
                case [], False:
                    return "FALSE"
                case [], True:
                    return f"{ident} IS NULL"
                case _, False:
                    return in_clause
                case _:
                    return f"({in_clause} OR {ident} IS NULL)"
        case (("in" | "not in"), _):
            raise ValueError(f"operator {op!r} takes a list of values: {literal!r}")
        case _, list() | tuple() | set():
            raise ValueError(f"operator {op!r} takes a single value: {literal!r}")
        case (("=" | "=="), None):
            return f"{ident} IS NULL"
        case "!=", None:
            return f"{ident} IS NOT NULL"
        case _, None:
            return f"{ident} {op} NULL"
        case "==", _:
            return f"{ident} = {_sql_literal(value)}"
        case _:
            return f"{ident} {op} {_sql_literal(value)}"


def _filters_to_sql_predicate(filters: FilterType) -> str:
    """Compile tuple filters to a DataFusion SQL predicate: a flat list is a
    conjunction (AND), a list of lists an OR across parenthesized ANDs."""
    conjunctions: FilterDNFType
    if all(isinstance(conjunction, list) for conjunction in filters):
        conjunctions = cast(FilterDNFType, filters)
    elif all(isinstance(literal, tuple) for literal in filters):
        conjunctions = [cast(FilterConjunctionType, filters)]
    else:
        raise ValueError(
            "filters must be a list of (column, op, value) tuples (a conjunction), "
            "or a list of such lists (an OR across conjunctions), not a mix of both"
        )
    parts = []
    for conjunction in conjunctions:
        if not conjunction:
            raise ValueError(
                "empty conjunction in filters; pass no filter to match all rows"
            )
        parts.append(" AND ".join(_sql_filter_literal(lit) for lit in conjunction))
    if len(parts) == 1:
        return parts[0]
    return " OR ".join(f"({part})" for part in parts)


class _KeywordArgDefault:
    """Sentinel that preserves the rendered default while tracking omission."""

    def __init__(self, value: Any) -> None:
        self.value = value

    def __repr__(self) -> str:
        return repr(self.value)


_DEFAULT_TRUE = _KeywordArgDefault(True)
_DEFAULT_FALSE = _KeywordArgDefault(False)
_DEFAULT_NONE = _KeywordArgDefault(None)


@dataclass(init=False)
class Metadata:
    """Create a Metadata instance."""

    def __init__(self, table: RawDeltaTable) -> None:
        self._metadata = table.metadata()

    @property
    def id(self) -> int:
        """Return the unique identifier of the DeltaTable."""
        return self._metadata.id

    @property
    def name(self) -> str:
        """Return the user-provided identifier of the DeltaTable."""
        return self._metadata.name

    @property
    def description(self) -> str:
        """Return the user-provided description of the DeltaTable."""
        return self._metadata.description

    @property
    def partition_columns(self) -> list[str]:
        """Return an array containing the names of the partitioned columns of the DeltaTable."""
        return self._metadata.partition_columns

    @property
    def created_time(self) -> int:
        """
        Return The time when this metadata instance was created, in milliseconds since the Unix epoch of the DeltaTable.
        """
        return self._metadata.created_time

    @property
    def configuration(self) -> dict[str, str]:
        """Return the DeltaTable properties."""
        return self._metadata.configuration

    @property
    def format_options(self) -> dict[str, str]:
        """Return the `format.options` map (e.g. Parquet writer options like CDC)."""
        return self._metadata.format_options

    def __str__(self) -> str:
        return (
            f"Metadata(id: {self._metadata.id}, name: {self._metadata.name}, "
            f"description: {self._metadata.description}, partition_columns: {self._metadata.partition_columns}, "
            f"created_time: {self.created_time}, configuration: {self._metadata.configuration})"
        )


class TableProperty(StrEnum):
    """Delta table property keys.

    Use these values as keys in the `configuration` argument to
    [write_deltalake][deltalake.write_deltalake] or
    [DeltaTable.create][deltalake.DeltaTable.create], or in the `properties`
    argument to
    [TableAlterer.set_table_properties][deltalake.table.TableAlterer.set_table_properties].

    See the [Delta Lake Table Properties Reference](https://docs.delta.io/table-properties/)
    for full protocol semantics.

    Example:
        ```python
        from deltalake import DeltaTable, TableProperty, write_deltalake

        write_deltalake(
            "path/to/table",
            data,
            configuration={TableProperty.APPEND_ONLY: "true"},
        )

        dt = DeltaTable("path/to/table")
        dt.alter.set_table_properties(
            {TableProperty.DELETED_FILE_RETENTION_DURATION: "interval 30 days"}
        )
        ```
    """

    APPEND_ONLY = "delta.appendOnly"
    """Set to `"true"` to make the table append-only, disallowing updates and deletes. Defaults to `"false"`."""
    AUTO_OPTIMIZE_AUTO_COMPACT = "delta.autoOptimize.autoCompact"
    """Set to `"true"` to mark the table for automatic compaction in engines that support auto-optimize."""
    AUTO_OPTIMIZE_OPTIMIZE_WRITE = "delta.autoOptimize.optimizeWrite"
    """Set to `"true"` to mark the table for optimized writes in engines that support auto-optimize."""
    CHECKPOINT_INTERVAL = "delta.checkpointInterval"
    """Number of commits between automatic checkpoints. Defaults to `"100"` in delta-rs."""
    CHECKPOINT_WRITE_STATS_AS_JSON = "delta.checkpoint.writeStatsAsJson"
    """Set to `"true"` to write per-file statistics as JSON in the `stats` column of checkpoints. Defaults to `"true"`."""
    CHECKPOINT_WRITE_STATS_AS_STRUCT = "delta.checkpoint.writeStatsAsStruct"
    """Set to `"true"` to write per-file statistics as a struct in `stats_parsed` and partition values in `partitionValues_parsed` of checkpoints."""
    # Deprecated: ignored since 1.0.0, checkpoint encoding is not configurable.
    CHECKPOINT_USE_RUN_LENGTH_ENCODING = "delta-rs.checkpoint.useRunLengthEncoding"
    """Deprecated and ignored since 1.0.0; checkpoint encoding is managed by delta-kernel and is not configurable."""
    CHECKPOINT_POLICY = "delta.checkpointPolicy"
    """Checkpoint format policy: `"classic"` (default) or `"v2"` for V2 checkpoints."""
    COLUMN_MAPPING_MODE = "delta.columnMapping.mode"
    """Column mapping mode: `"none"` (default), `"name"`, or `"id"`. Automatically upgrades the table protocol; existing tables can only transition from `"none"` to `"name"`."""
    DATA_SKIPPING_NUM_INDEXED_COLS = "delta.dataSkippingNumIndexedCols"
    """Number of leading columns for which data-skipping statistics are collected (`"-1"` for all columns). Defaults to `"32"`."""
    DATA_SKIPPING_STATS_COLUMNS = "delta.dataSkippingStatsColumns"
    """Comma-separated list of column names for which data-skipping statistics are collected. Takes precedence over `delta.dataSkippingNumIndexedCols`."""
    DELETED_FILE_RETENTION_DURATION = "delta.deletedFileRetentionDuration"
    """Minimum duration to keep logically removed data files before `vacuum` deletes them (calendar interval string, e.g. `"interval 30 days"`). Defaults to `"interval 1 week"`."""
    ENABLE_CHANGE_DATA_FEED = "delta.enableChangeDataFeed"
    """Set to `"true"` to enable Change Data Feed (CDF). Automatically upgrades the table protocol. Defaults to `"false"`."""
    ENABLE_DELETION_VECTORS = "delta.enableDeletionVectors"
    """Set to `"true"` to enable the deletion vectors table feature. Automatically upgrades the table protocol to reader version 3 and writer version 7. Defaults to `"false"`."""
    ISOLATION_LEVEL = "delta.isolationLevel"
    """Transaction isolation level for concurrent commits: `"Serializable"` or `"WriteSerializable"`."""
    LOG_RETENTION_DURATION = "delta.logRetentionDuration"
    """Duration to retain transaction log entries before metadata cleanup removes them (calendar interval string). Defaults to `"interval 30 days"`."""
    ENABLE_EXPIRED_LOG_CLEANUP = "delta.enableExpiredLogCleanup"
    """Set to `"true"` to automatically clean up expired transaction log files when checkpoints are written. Defaults to `"true"`."""
    MIN_READER_VERSION = "delta.minReaderVersion"
    """Minimum protocol reader version required to read the table (`"1"`, `"2"`, or `"3"`). Defaults to `"1"`."""
    MIN_WRITER_VERSION = "delta.minWriterVersion"
    """Minimum protocol writer version required to write to the table (`"2"` through `"7"`). Defaults to `"2"`."""
    RANDOMIZE_FILE_PREFIXES = "delta.randomizeFilePrefixes"
    """Set to `"true"` to prepend a random prefix to data file paths instead of partition paths in engines that support randomized file prefixes (not applied by `delta-rs` writes)."""
    RANDOM_PREFIX_LENGTH = "delta.randomPrefixLength"
    """Number of characters in the random file prefix when `delta.randomizeFilePrefixes` is `"true"` in engines that support randomized file prefixes (not applied by `delta-rs` writes)."""
    SET_TRANSACTION_RETENTION_DURATION = "delta.setTransactionRetentionDuration"
    """Duration to retain `SetTransaction` identifiers used for idempotent writes (calendar interval string)."""
    TARGET_FILE_SIZE = "delta.targetFileSize"
    """Target size in bytes as a positive integer string (e.g. `"104857600"` for 100 MiB) for data files written by writes and compaction. Defaults to `"104857600"` (100 MiB) in delta-rs."""
    TUNE_FILE_SIZES_FOR_REWRITES = "delta.tuneFileSizesForRewrites"
    """Set to `"true"` to mark the table for smaller target file sizes during rewrite operations (`MERGE`, `UPDATE`, `DELETE`) in engines that support auto-tuning."""


class _DeltaTableConfigBase(NamedTuple):
    without_files: bool
    log_buffer_size: int
    skip_stats: bool = False


class DeltaTableConfig(_DeltaTableConfigBase):
    def __new__(
        cls, without_files: bool, log_buffer_size: int, skip_stats: bool = False
    ) -> "DeltaTableConfig":
        """Create DeltaTableConfig with deprecation warning."""
        warnings.warn(
            "The DeltaTableConfig class is deprecated and will be removed in a future release. ",
            DeprecationWarning,
            stacklevel=2,
        )
        return super().__new__(cls, without_files, log_buffer_size, skip_stats)


class ProtocolVersions(NamedTuple):
    min_reader_version: int
    min_writer_version: int
    writer_features: list[str] | None
    reader_features: list[str] | None


@dataclass(init=False)
class DeltaTable:
    """Represents a Delta Table"""

    def __init__(
        self,
        table_uri: str | Path | os.PathLike[str],
        version: int | None = None,
        storage_options: dict[str, str] | None = None,
        without_files: bool = False,
        log_buffer_size: int | None = None,
        skip_stats: bool = False,
    ) -> None:
        """
        Create the Delta Table from a path with an optional version.
        Multiple StorageBackends are currently supported: AWS S3, Azure Data Lake Storage Gen2, Google Cloud Storage (GCS) and local URI.
        Depending on the storage backend used, you could provide options values using the ``storage_options`` parameter.

        Args:
            table_uri: the path of the DeltaTable
            version: version of the DeltaTable
            storage_options: a dictionary of the options to use for the storage backend
            without_files: Deprecated and ignored. Table loading does not read the active files; they are read from the log when an operation needs them.
            log_buffer_size: Deprecated and ignored. Log buffering is managed internally.
            skip_stats: Deprecated and ignored. Table loading retains file statistics.

        Note:
            **Catalog-managed commits (Unity Catalog, read path):** to read a
            catalog-managed table through Unity Catalog, open it by its
            ``uc://<catalog>.<schema>.<table>`` URI and pass
            ``{"catalog_managed": "true"}`` in ``storage_options``. The table
            is then resolved against the catalog — which supplies the ratified
            commit history and vends temporary storage credentials — instead of
            the filesystem, so reads reflect only commits the catalog has
            ratified (the filesystem may contain newer, not-yet-published
            commits). Requires a Unity Catalog access token via the
            ``DATABRICKS_ACCESS_TOKEN`` / ``UNITY_ACCESS_TOKEN`` environment
            variables. This mode is opt-in and read-only for now; catalog-managed
            writes are not yet supported. See
            https://docs.databricks.com/aws/en/tables/features/catalog-commits

            ```python
            dt = DeltaTable(
                "uc://main.sales.orders",
                storage_options={"catalog_managed": "true"},
            )
            ```

        """
        if without_files:
            warnings.warn(
                "The 'without_files' parameter is deprecated and ignored. "
                "Table loading does not read the active files; "
                "they are read from the log when an operation needs them.",
                DeprecationWarning,
                stacklevel=2,
            )
        if log_buffer_size is not None:
            warnings.warn(
                "The 'log_buffer_size' parameter is deprecated and ignored. "
                "Log buffering is managed internally.",
                DeprecationWarning,
                stacklevel=2,
            )
        if skip_stats:
            warnings.warn(
                "The 'skip_stats' parameter is deprecated and ignored. "
                "Table loading retains file statistics.",
                DeprecationWarning,
                stacklevel=2,
            )

        self._storage_options = storage_options
        self._table = RawDeltaTable(
            str(table_uri),
            version=version,
            storage_options=storage_options,
        )

    @property
    def table_config(self) -> DeltaTableConfig:
        warnings.warn(
            "The 'table_config' property is deprecated and will be removed in a future release. "
            "It reports effective defaults; deprecated constructor options are ignored.",
            DeprecationWarning,
            stacklevel=2,
        )
        return DeltaTableConfig(*self._table.table_config())

    @staticmethod
    def is_deltatable(
        table_uri: str | Path | os.PathLike[str],
        storage_options: dict[str, str] | None = None,
    ) -> bool:
        """
        Returns True if a Delta Table exists at specified path.
        Returns False otherwise.

        Args:
            table_uri: the path of the DeltaTable
            storage_options: a dictionary of the options to use for the
                storage backend
        """
        return RawDeltaTable.is_deltatable(str(table_uri), storage_options)

    @classmethod
    def create(
        cls,
        table_uri: str | Path,
        schema: DeltaSchema | ArrowSchemaExportable,
        mode: Literal["error", "append", "overwrite", "ignore"] = "error",
        partition_by: list[str] | str | None = None,
        name: str | None = None,
        description: str | None = None,
        configuration: Mapping[str, str | None] | None = None,
        storage_options: dict[str, str] | None = None,
        *args: Any,
        format_options: Mapping[str, str] | None = None,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        raise_if_key_not_exists: bool = cast(bool, _DEFAULT_TRUE),
    ) -> DeltaTable:
        """`CREATE` or `CREATE_OR_REPLACE` a delta table given a table_uri.

        Args:
            table_uri: URI of a table
            schema: Table schema
            mode: How to handle existing data. Default is to error if table already exists.
                If 'append', returns not support error if table exists.
                If 'overwrite', will `CREATE_OR_REPLACE` table.
                If 'ignore', will not do anything if table already exists. Defaults to "error".
            partition_by:  List of columns to partition the table by.
            name: User-provided identifier for this table.
            description: User-provided description for this table.
            configuration: A map containing table properties for the metadata action.
                Use [TableProperty][deltalake.TableProperty] for recognized Delta property keys.
            storage_options: Options passed to the object store crate.
            format_options: A map of Parquet format options stored on the metadata action,
                e.g. `contentDefinedChunking.enabled` to write data files with content-defined chunking.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            raise_if_key_not_exists: Whether to raise an error if `configuration` contains keys that are not
                recognized [TableProperty][deltalake.TableProperty] keys. Set to `False` to store custom metadata keys.

        Returns:
            DeltaTable: created delta table

        Example:
            ```python
            import pyarrow as pa

            from deltalake import DeltaTable

            dt = DeltaTable.create(
                table_uri="my_local_table",
                schema=pa.schema(
                    [pa.field("foo", pa.string()), pa.field("bar", pa.string())]
                ),
                mode="error",
                partition_by="bar",
            )
            ```
        """
        raise_if_key_not_exists_is_default = (
            cast(Any, raise_if_key_not_exists) is _DEFAULT_TRUE
        )
        if args:
            warnings.warn(
                "Passing commit arguments positionally to create() is deprecated "
                "and will be removed in a future release. Use keyword arguments instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            if len(args) > 3:
                raise TypeError("create() got unexpected positional arguments")
            if len(args) >= 1:
                if commit_properties is not None:
                    raise TypeError(
                        "create() got multiple values for 'commit_properties'"
                    )
                commit_properties = args[0]
            if len(args) >= 2:
                if post_commithook_properties is not None:
                    raise TypeError(
                        "create() got multiple values for 'post_commithook_properties'"
                    )
                post_commithook_properties = args[1]
            if len(args) == 3:
                if not raise_if_key_not_exists_is_default:
                    raise TypeError(
                        "create() got multiple values for 'raise_if_key_not_exists'"
                    )
                raise_if_key_not_exists = args[2]
                raise_if_key_not_exists_is_default = False
        if raise_if_key_not_exists_is_default:
            raise_if_key_not_exists = True
        if isinstance(partition_by, str):
            partition_by = [partition_by]

        if isinstance(table_uri, Path):
            table_uri = str(table_uri)

        if not isinstance(schema, DeltaSchema):
            schema = DeltaSchema.from_arrow(schema)

        _create_deltalake(
            table_uri,
            schema,
            partition_by or [],
            mode,
            raise_if_key_not_exists,
            name,
            description,
            configuration,
            storage_options,
            commit_properties,
            post_commithook_properties,
            format_options,
        )

        return cls(table_uri=table_uri, storage_options=storage_options)

    def version(self) -> int:
        """
        Get the version of the DeltaTable.

        Returns:
            The current version of the DeltaTable
        """
        return self._table.version()

    def partitions(
        self,
        partition_filters: FilterType | None = None,
        *,
        file_pruning_predicate: FilePruningPredicateType | None = None,
    ) -> list[dict[str, str]]:
        """
        Returns the partitions as a list of dicts.

        Example:
          `[{'month': '1', 'year': '2020', 'day': '1'}, ...]`

        Args:
            partition_filters: Deprecated. Pass tuple filters to `file_pruning_predicate` instead.
            file_pruning_predicate: A SQL predicate string or tuple filters; syntax and
                pruning semantics are described in `file_uris`.

        When a filter references a non-partition column, the result contains the
        partitions of every file that may hold matching rows, following the pruning
        semantics described in `file_uris`.
        """
        file_pruning_predicate = _merge_deprecated_filters(
            "partition_filters", partition_filters, file_pruning_predicate
        )

        partitions: list[dict[str, str]] = []
        for partition in self._table.get_active_partitions(
            self._encode_file_pruning_predicate(file_pruning_predicate)
        ):
            if not partition:
                continue
            partitions.append({k: v for (k, v) in partition})
        return partitions

    def file_uris(
        self,
        partition_filters: FilterType | None = None,
        *,
        file_pruning_predicate: FilePruningPredicateType | None = None,
    ) -> list[str]:
        """
        Get the list of files as absolute URIs, including the scheme (e.g. "s3://").

        Local files will be just plain absolute paths, without a scheme. (That is,
        no 'file://' prefix.)

        Files are selected with `file_pruning_predicate`, which takes either a SQL
        predicate string or tuple filters.

        **SQL predicates.** Any boolean SQL expression built from column comparisons
        (`=`, `!=`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`, `[NOT] IN`,
        `[NOT] BETWEEN`, `NOT`, `AND` and `OR`:

        ```python
        dt.file_uris(file_pruning_predicate="year = 2021 AND (month = 1 OR day > 15)")
        ```

        **Tuple filters.** Each filter is a `(column, op, value)` tuple. A flat list
        is a conjunction (AND) of its filters. A list of such lists is interpreted in
        disjunctive normal form: an OR across the inner AND groups.

        ```python
        dt.file_uris(file_pruning_predicate=[("year", "=", "2021"), ("month", "=", "12")])
        # year = 2021 AND month = 12

        dt.file_uris(file_pruning_predicate=[
            [("year", "=", "2021")],
            [("year", "=", "2020"), ("month", ">=", "10")],
        ])
        # year = 2021 OR (year = 2020 AND month >= 10)
        ```

        The supported ops are `=`, `!=`, `<`, `<=`, `>`, `>=`, `in`, and `not in`.
        For `in` and `not in`, the value must be a collection such as a list, a set
        or a tuple. Values may be Python primitives (str, int, float, bool, date,
        datetime); each is encoded to its partition string form and parsed against
        the column's type. Comparisons follow that type: on a string column,
        `("month", ">=", 12)` compares lexicographically, so `"4" >= "12"`. Use
        the empty string `''` to match a null partition value, or a SQL predicate
        with `IS NULL`.

        **Pruning semantics.** The predicate prunes files, not rows. Filters on
        partition columns select files exactly. Filters on other columns are
        evaluated against per-file min/max statistics and select a superset: every
        file that may contain a matching row is returned, files that provably
        contain none are dropped, and files without statistics for a referenced
        column are always retained. Filter the rows after reading when you need
        exact results. How much a data-column filter actually prunes depends on
        the data layout: min/max statistics only rule out files when similar
        values are colocated, so tables partitioned or z-ordered on the
        referenced column prune well, while uniformly distributed values may
        prune nothing.

        Args:
            partition_filters: Deprecated. Pass tuple filters to `file_pruning_predicate` instead.
            file_pruning_predicate: a SQL predicate string or tuple filters as described above

        Returns:
            list of the .parquet files with an absolute URI referenced for the current version of the DeltaTable
        """
        file_pruning_predicate = _merge_deprecated_filters(
            "partition_filters", partition_filters, file_pruning_predicate
        )
        return self._table.file_uris(
            self._encode_file_pruning_predicate(file_pruning_predicate)
        )

    def load_as_version(self, version: int | str | datetime) -> None:
        """
        Load/time travel a DeltaTable to a specified version number, or a timestamp version of the table. If a
        string is passed then the argument should be an RFC 3339 and ISO 8601 date and time string format.
        If a datetime object without a timezone is passed, the UTC timezone will be assumed.

        Args:
            version: the identifier of the version of the DeltaTable to load

        Example:
            **Use a version number**
            ```
            dt = DeltaTable("test_table")
            dt.load_as_version(1)
            ```

            **Use a datetime object**
            ```
            dt.load_as_version(datetime(2023, 1, 1))
            dt.load_as_version(datetime(2023, 1, 1, tzinfo=timezone.utc))
            ```

            **Use a datetime in string format**
            ```
            dt.load_as_version("2018-01-26T18:30:09Z")
            dt.load_as_version("2018-12-19T16:39:57-08:00")
            dt.load_as_version("2018-01-26T18:30:09.453+00:00")
            ```
        """
        if isinstance(version, int):
            self._table.load_version(version)
        elif isinstance(version, datetime):
            if version.tzinfo is None:
                version = version.replace(tzinfo=timezone.utc)
            self._table.load_with_datetime(version.isoformat())
        elif isinstance(version, str):
            self._table.load_with_datetime(version)
        else:
            raise TypeError(
                "Invalid datatype provided for version, only int, str or datetime are accepted."
            )

    def load_cdf(
        self,
        starting_version: int = 0,
        ending_version: int | None = None,
        starting_timestamp: str | None = None,
        ending_timestamp: str | None = None,
        columns: list[str] | None = None,
        predicate: str | None = None,
        allow_out_of_range: bool = False,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> RecordBatchReader:
        """
        Load the Change Data Feed (CDF) from the Delta table as a stream of record batches.

        Parameters:
            starting_version (int): The version of the Delta table to start reading CDF from.
            ending_version (int | None): The version to stop reading CDF at. If None, reads up to the latest version.
            starting_timestamp (str | None): An ISO 8601 timestamp to start reading CDF from. Ignored if starting_version is provided.
            ending_timestamp (str | None): An ISO 8601 timestamp to stop reading CDF at. Ignored if ending_version is provided.
            columns (list[str] | None): A list of column names to include in the output. If None, all columns are included.
            predicate (str | None): An optional SQL predicate to filter the output rows.
            allow_out_of_range (bool): If True, does not raise an error when specified versions or timestamps are outside the table's history.
            session_config (SessionConfig | Mapping | None): DataFusion session settings the read runs with, applied on top of DataFusion's defaults.

        Returns:
            RecordBatchReader: An Arrow RecordBatchReader that streams the resulting change data.

        Raises:
            ValueError: If input parameters are invalid or if the specified range is not found (unless allow_out_of_range is True).
        """
        return self._table.load_cdf(
            columns=columns,
            predicate=predicate,
            starting_version=starting_version,
            ending_version=ending_version,
            starting_timestamp=starting_timestamp,
            ending_timestamp=ending_timestamp,
            allow_out_of_range=allow_out_of_range,
            session_config=_resolve_session_config(session_config),
        )

    def scan(
        self,
        columns: list[str] | None = None,
        predicate: str | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> RecordBatchReader:
        """
        Lazily read the table with the built-in DataFusion engine.

        Returns an Arrow RecordBatchReader that streams batches as they are
        produced; consume it with anything arrow-native (pyarrow, duckdb,
        polars). Reads tables with column mapping or deletion vectors.
        Row order is not guaranteed.

        Parameters:
            columns: Column names to project. If None, all columns are read.
            predicate: SQL predicate evaluated per row by the engine; the
                result contains exactly the matching rows, unlike
                `file_pruning_predicate` on the file listing APIs, which only
                skips whole files. DataFusion SQL, parsed with the generic
                dialect and identifier normalization disabled, so unquoted
                column names match case sensitively.
            session_config: DataFusion session settings the read runs with,
                as a `SessionConfig` or a mapping of DataFusion configuration
                settings. They are applied on top of the deltalake defaults.

        Returns:
            RecordBatchReader: A lazy stream of record batches.

        Example:
            ```python
            from deltalake import DeltaTable

            dt = DeltaTable("tmp/my_table")
            reader = dt.scan(columns=["value"], predicate="year = '2021'")
            for batch in reader:
                ...
            ```
        """
        return self._table.scan(
            columns=columns,
            predicate=predicate,
            session_config=_resolve_session_config(session_config),
        )

    def deletion_vectors(self) -> RecordBatchReader:
        """
        Return deletion vectors for data files in this table.

        Returns:
            RecordBatchReader: A reader with two columns:

                - ``filepath (str)``: fully-qualified file URI.
                - ``selection_vector (list[bool])``: row keep mask where True means keep and False means deleted.

        Notes:
            Only files that have deletion vectors are returned.
            Deletion vectors are materialized in memory before being exposed as record batches.
        """
        return self._table.deletion_vectors()

    @property
    def table_uri(self) -> str:
        return self._table.table_uri()

    def schema(self) -> DeltaSchema:
        """
        Get the current schema of the DeltaTable.

        Returns:
            the current Schema registered in the transaction log
        """
        return self._table.schema

    def metadata(self) -> Metadata:
        """
        Get the current metadata of the DeltaTable.

        Returns:
            the current Metadata registered in the transaction log
        """
        return Metadata(self._table)

    def protocol(self) -> ProtocolVersions:
        """
        Get the reader and writer protocol versions of the DeltaTable.

        Returns:
            the current ProtocolVersions registered in the transaction log
        """
        return ProtocolVersions(*self._table.protocol_versions())

    def generate(self) -> None:
        """
        Generate symlink manifest for engines that cannot read native Delta Lake tables.

        The generate supports the fairly simple "GENERATE" operation which produces a
        [symlink_format_manifest](https://docs.delta.io/delta-utility/#generate-a-manifest-file) file
        when needed for an external engine such as Presto or BigQuery.

        The "symlink_format_manifest" is not something that has been well documented, but for
        enon-partitioned tables this will generate a `_symlink_format_manifest/manifest` file next to
        the `_delta_log`, for example:

        ```
        COVID-19_NYT
        ├── _delta_log
        │   ├── 00000000000000000000.crc
        │   └── 00000000000000000000.json
        ├── part-00000-a496f40c-e091-413a-85f9-b1b69d4b3b4e-c000.snappy.parquet
        ├── part-00001-9d9d980b-c500-4f0b-bb96-771a515fbccc-c000.snappy.parquet
        ├── part-00002-8826af84-73bd-49a6-a4b9-e39ffed9c15a-c000.snappy.parquet
        ├── part-00003-539aff30-2349-4b0d-9726-c18630c6ad90-c000.snappy.parquet
        ├── part-00004-1bb9c3e3-c5b0-4d60-8420-23261f58a5eb-c000.snappy.parquet
        ├── part-00005-4d47f8ff-94db-4d32-806c-781a1cf123d2-c000.snappy.parquet
        ├── part-00006-d0ec7722-b30c-4e1c-92cd-b4fe8d3bb954-c000.snappy.parquet
        ├── part-00007-4582392f-9fc2-41b0-ba97-a74b3afc8239-c000.snappy.parquet
        └── _symlink_format_manifest
            └── manifest
        ```
        """
        return self._table.generate()

    def history(self, limit: int | None = None) -> Iterator[dict[str, Any]]:
        """
        Run the history command on the DeltaTable.
        The operations are returned in reverse chronological order.

        The commit infos are read lazily as the iterator is consumed, so stopping
        early avoids reading the rest of the transaction log. The history is pinned
        to the table state at the time of the call. Wrap the result in ``list(...)``
        to materialize it.

        Args:
            limit: the commit info limit to return

        Returns:
            iterator over the commit infos registered in the transaction log
        """
        commits = self._table.history(limit)

        def _iter() -> Iterator[dict[str, Any]]:
            for version, commit_info_raw in commits:
                commit = (
                    json.loads(commit_info_raw) if commit_info_raw is not None else {}
                )
                commit["version"] = version
                yield commit

        return _iter()

    def count(self) -> int:
        """
        Get the approximate row count based on file statistics added to the Delta table.

        This requires that add actions have been added to the Delta table with
        per-file statistics enabled. Because this is an optional field this
        "count" will be less than or equal to the true row count of the table.
        Rows marked as deleted by deletion vectors are not counted.
        In order to get an exact number of rows a full table scan must happen

        Returns:
            The approximate number of rows for this specific table
        """
        actions = self.get_add_actions(flatten=True)
        # arro3's stubs incorrectly type to_pylist() as returning a NumPy array.
        # See https://github.com/kylebarron/arro3/issues/550
        num_records = cast(list[int | None], actions.column("num_records").to_pylist())
        deleted_rows: list[int | None]
        if "deletion_vector.cardinality" in actions.column_names:
            deleted_rows = cast(
                list[int | None],
                actions.column("deletion_vector.cardinality").to_pylist(),
            )
        else:
            deleted_rows = [None] * len(num_records)

        # Add action file statistics are optional and so while most modern
        # tables are _likely_ to have this information it is not guaranteed.
        return sum(
            records - (deleted or 0)
            for records, deleted in zip(num_records, deleted_rows)
            if records is not None
        )

    def vacuum(
        self,
        retention_hours: int | None = None,
        dry_run: bool = True,
        enforce_retention_duration: bool = True,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        full: bool = cast(bool, _DEFAULT_FALSE),
        keep_versions: list[int] | None = cast(list[int] | None, _DEFAULT_NONE),
    ) -> list[str]:
        """
        Run the Vacuum command on the Delta Table: list and delete files no longer referenced by the Delta table.
        Here "not referenced" means all removed files (from vacuum/delete/update/merge) older than the retention threshold,
        plus any files not mentioned in the logs (unless they start with underscore).

        Args:
            retention_hours: the retention threshold in hours. If None, the value of the
                `delta.deletedFileRetentionDuration` table property is used (default: 1 week).
                Set the property when creating the table via the `configuration` argument of
                `write_deltalake`, or on an existing table with
                `dt.alter.set_table_properties({TableProperty.DELETED_FILE_RETENTION_DURATION: "interval 30 days"})`.
            dry_run: when activated, list only the files, delete otherwise
            enforce_retention_duration: when disabled, accepts retention hours smaller than the value from `delta.deletedFileRetentionDuration`.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            full: when set to True, will perform a "full" vacuum and remove all files not referenced the transaction log.
                when False, it will only vacuum not referenced files since last log checkpoint (or since genesis if no checkpoint exists).
            keep_versions: An optional list of versions to keep. If provided, files from these versions will not be deleted.
        Returns:
            the list of files no longer referenced by the Delta Table and are older than the retention threshold.
        """
        full_is_default = cast(Any, full) is _DEFAULT_FALSE
        keep_versions_is_default = cast(Any, keep_versions) is _DEFAULT_NONE
        if args:
            warnings.warn(
                "Passing commit arguments positionally to vacuum() is deprecated "
                "and will be removed in a future release. Use keyword arguments instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            if len(args) > 4:
                raise TypeError("vacuum() got unexpected positional arguments")
            if len(args) >= 1:
                if post_commithook_properties is not None:
                    raise TypeError(
                        "vacuum() got multiple values for 'post_commithook_properties'"
                    )
                post_commithook_properties = args[0]
            if len(args) >= 2:
                if commit_properties is not None:
                    raise TypeError(
                        "vacuum() got multiple values for 'commit_properties'"
                    )
                commit_properties = args[1]
            if len(args) >= 3:
                if not full_is_default:
                    raise TypeError("vacuum() got multiple values for 'full'")
                full = args[2]
                full_is_default = False
            if len(args) == 4:
                if not keep_versions_is_default:
                    raise TypeError("vacuum() got multiple values for 'keep_versions'")
                keep_versions = args[3]
                keep_versions_is_default = False
        if full_is_default:
            full = False
        if keep_versions_is_default:
            keep_versions = None
        if retention_hours:
            if retention_hours < 0:
                raise ValueError("The retention periods should be positive.")

        return self._table.vacuum(
            dry_run,
            retention_hours,
            enforce_retention_duration,
            commit_properties,
            post_commithook_properties,
            full,
            keep_versions,
        )

    def update(
        self,
        updates: dict[str, str] | None = None,
        new_values: dict[str, int | float | str | datetime | bool | list[Any]]
        | None = None,
        predicate: str | None = None,
        writer_properties: WriterProperties | None = None,
        error_on_type_mismatch: bool = True,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> dict[str, Any]:
        """`UPDATE` records in the Delta Table that matches an optional predicate. Either updates or new_values needs
        to be passed for it to execute.
        If a datetime object without a timezone is passed in `new_values`, the UTC timezone will be assumed.

        Args:
            updates: a mapping of column name to update SQL expression. A name such as `s.a` sets the
                field `a` of the struct column `s`. The other fields of `s` keep their value.
            new_values: a mapping of column name to python datatype.
            predicate: a logical expression.
            writer_properties: Pass writer properties to the Rust parquet writer.
            error_on_type_mismatch: specify if update returns an error when update expressions fail to cast to target column types :default = True
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            session_config: DataFusion session settings the operation runs with, as a `SessionConfig` or a mapping of
                [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html). They are applied
                on top of the deltalake defaults.
        Returns:
            the metrics from update

        Example:
            **Update some row values with SQL predicate**

            This is equivalent to `UPDATE table SET deleted = true WHERE id = '3'`
            ```py
            from deltalake import write_deltalake, DeltaTable
            import pandas as pd
            df = pd.DataFrame(
                {"id": ["1", "2", "3"],
                "deleted": [False, False, False],
                "price": [10., 15., 20.]
                })
            write_deltalake("tmp", df)
            dt = DeltaTable("tmp")
            dt.update(predicate="id = '3'", updates = {"deleted": 'True'})

            {'num_added_files': 1, 'num_removed_files': 1, 'num_updated_rows': 1, 'num_copied_rows': 2, 'execution_time_ms': ..., 'scan_time_ms': ...}
            ```

            **Update all row values**

            This is equivalent to ``UPDATE table SET deleted = true, id = concat(id, '_old')``.
            ```py
            dt.update(updates = {"deleted": 'True', "id": "concat(id, '_old')"})

            {'num_added_files': 1, 'num_removed_files': 1, 'num_updated_rows': 3, 'num_copied_rows': 0, 'execution_time_ms': ..., 'scan_time_ms': ...}
            ```

            **Use Python objects instead of SQL strings**

            Use the `new_values` parameter instead of the `updates` parameter. For example,
            this is equivalent to ``UPDATE table SET price = 150.10 WHERE id = '1'``
            ```py
            dt.update(predicate="id = '1_old'", new_values = {"price": 150.10})

            {'num_added_files': 1, 'num_removed_files': 1, 'num_updated_rows': 1, 'num_copied_rows': 2, 'execution_time_ms': ..., 'scan_time_ms': ...}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "update",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        if updates is None and new_values is not None:
            updates = {}
            for key, value in new_values.items():
                if isinstance(value, (int, float, bool, list)):
                    value = str(value)
                elif isinstance(value, str):
                    value = "'" + value.replace("'", "''") + "'"
                elif isinstance(value, datetime):
                    if value.tzinfo is None:
                        value = value.replace(tzinfo=timezone.utc)
                    value = str(
                        int(value.timestamp() * 1000 * 1000)
                    )  # convert to microseconds
                else:
                    raise TypeError(
                        "Invalid datatype provided in new_values, only int, float, bool, list, str or datetime or accepted."
                    )
                updates[key] = value
        elif updates is not None and new_values is None:
            for key, value in updates.items():
                if not isinstance(value, str) or not isinstance(key, str):
                    raise TypeError(
                        f"The values of the updates parameter must all be SQL strings. Got {updates}. Did you mean to use the new_values parameter?"
                    )

        elif updates is not None and new_values is not None:
            raise ValueError(
                "Passing updates and new_values at same time is not allowed, pick one."
            )
        else:
            raise ValueError(
                "Either updates or new_values need to be passed to update the table."
            )
        metrics = self._table.update(
            updates,
            predicate,
            writer_properties,
            safe_cast=not error_on_type_mismatch,
            commit_properties=commit_properties,
            post_commithook_properties=post_commithook_properties,
            session_config=_resolve_session_config(session_config),
        )
        return json.loads(metrics)

    @property
    def optimize(
        self,
    ) -> TableOptimizer:
        """Namespace for all table optimize related methods.

        Returns:
            TableOptimizer: TableOptimizer Object
        """
        return TableOptimizer(self)

    @property
    def alter(
        self,
    ) -> TableAlterer:
        """Namespace for all table alter related methods.

        Returns:
            TableAlterer: TableAlterer Object
        """
        return TableAlterer(self)

    def merge(
        self,
        source: ArrowStreamExportable | ArrowArrayExportable,
        predicate: str,
        source_alias: str | None = None,
        target_alias: str | None = None,
        merge_schema: bool = False,
        error_on_type_mismatch: bool = True,
        writer_properties: WriterProperties | None = None,
        streamed_exec: bool = True,
        max_spill_size: int | None = None,
        max_temp_directory_size: int | None = None,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> TableMerger:
        """Pass the source data which you want to merge on the target delta table, providing a
        predicate in SQL query like format.

        MERGE casts update and insert expressions to the target column types. If
        ``error_on_type_mismatch`` is True, failed casts raise an error. If
        ``error_on_type_mismatch`` is False, failed casts become null for target columns that allow
        null values. Target columns that do not allow null values still fail the write constraint check.

        Args:
            source: source data
            predicate: SQL like predicate on how to merge
            source_alias: Alias for the source table
            target_alias: Alias for the target table
            merge_schema: Enable merge schema evolution for mismatch schema between source and target tables
            error_on_type_mismatch: specify if merge returns an error when update or insert expressions fail to cast to target column types :default = True
            writer_properties: Pass writer properties to the Rust parquet writer
            streamed_exec: Will execute MERGE using a LazyMemoryExec plan, this improves memory pressure for large source tables. With streamed_exec,
                the source is read once. The source statistics that skip target files are collected while the source is read, and are applied
                before the target is read.
            max_spill_size: Deprecated, use `session_config=SessionConfig().with_memory_limit(...)`.
                The maximum number of bytes allowed in memory before spilling to disk.
            max_temp_directory_size: Deprecated, use `session_config=SessionConfig().with_max_temp_directory_size(...)`.
                The maximum disk space for temporary spill files.
            commit_properties: properties for the commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            session_config: DataFusion session settings the operation runs with, as a `SessionConfig` or a mapping of
                [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html). They are applied
                on top of the deltalake defaults.
                Set a memory limit to avoid OOM when merging into large tables with a source table which touches a large number of files.

        Returns:
            TableMerger: TableMerger Object
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "merge",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )

        session_config = _resolve_session_config(
            session_config,
            max_spill_size=max_spill_size,
            max_temp_directory_size=max_temp_directory_size,
        )

        source = RecordBatchReader.from_arrow(source)
        compatible_delta_schema = _convert_arro3_schema_to_delta(source.schema)

        py_merge_builder = self._table.create_merge_builder(
            source=source,
            batch_schema=compatible_delta_schema,
            predicate=predicate,
            source_alias=source_alias,
            target_alias=target_alias,
            merge_schema=merge_schema,
            safe_cast=not error_on_type_mismatch,
            streamed_exec=streamed_exec,
            session_config=session_config,
            writer_properties=writer_properties,
            commit_properties=commit_properties,
            post_commithook_properties=post_commithook_properties,
        )
        return TableMerger(py_merge_builder, self._table)

    def restore(
        self,
        target: int | datetime | str,
        *,
        ignore_missing_files: bool = False,
        protocol_downgrade_allowed: bool = False,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> dict[str, Any]:
        """
        Restores table to a given version or datetime. See also [``load_as_version``](#deltalake.DeltaTable.load_as_version).
        If a datetime object without a timezone is passed, the UTC timezone will be assumed.

        Args:
            target: the expected version will restore, which represented by int, date str or datetime.
            ignore_missing_files: whether the operation carry on when some data files missing.
            protocol_downgrade_allowed: whether the operation when protocol version upgraded.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Returns:
            the metrics from restore.

        Example:
            Restore the table to version `1`.
            ```python
            dt = DeltaTable(table_path)
            dt.restore(1)
            ```
        """
        if isinstance(target, datetime):
            if target.tzinfo is None:
                target = target.replace(tzinfo=timezone.utc)
            metrics = self._table.restore(
                target.isoformat(),
                ignore_missing_files=ignore_missing_files,
                protocol_downgrade_allowed=protocol_downgrade_allowed,
                commit_properties=commit_properties,
                post_commithook_properties=post_commithook_properties,
            )
        else:
            metrics = self._table.restore(
                target,
                ignore_missing_files=ignore_missing_files,
                protocol_downgrade_allowed=protocol_downgrade_allowed,
                commit_properties=commit_properties,
                post_commithook_properties=post_commithook_properties,
            )
        return json.loads(metrics)

    def to_pyarrow_dataset(
        self,
        partitions: FilterType | None = None,
        filesystem: str | pa_fs.FileSystem | None = None,
        parquet_read_options: ParquetReadOptions | None = None,
        schema: pyarrow.Schema | None = None,
        as_large_types: bool = False,
        file_pruning_predicate: FilePruningPredicateType | None = None,
    ) -> "pyarrow.dataset.Dataset":
        """
        Build a PyArrow Dataset using data from the DeltaTable.

        Args:
            partitions: Deprecated. Pass tuple filters to `file_pruning_predicate` instead
            filesystem: A concrete implementation of the Pyarrow FileSystem or a fsspec-compatible interface. If None, the first file path will be used to determine the right FileSystem
            parquet_read_options: Optional read options for Parquet. Use this to handle INT96 to timestamp conversion for edge cases like 0001-01-01 or 9999-12-31
            schema: The schema to use for the dataset. If None, the schema of the DeltaTable will be used. This can be used to force reading of Parquet/Arrow datatypes
                that DeltaLake can't represent in it's schema (e.g. LargeString).
                If you only need to read the schema with large types (e.g. for compatibility with Polars) you may want to use the `as_large_types` parameter instead.
            as_large_types: get schema with all variable size types (list, binary, string) as large variants (with int64 indices).
                This is for compatibility with systems like Polars that only support the large versions of Arrow types.
                If `schema` is passed it takes precedence over this option.
            file_pruning_predicate: A SQL predicate string or tuple filters selecting the
                files to include; see the `file_uris` docstring for the syntax and
                pruning semantics

         More info on [pyarrow dataset ParquetReadOptions](https://arrow.apache.org/docs/python/generated/pyarrow.dataset.ParquetReadOptions.html).

        Example:
            ``deltalake`` will work with any storage compliant with [pyarrow.fs.FileSystem][pyarrow.fs.FileSystem], however the root of the filesystem has
            to be adjusted to point at the root of the Delta table. We can achieve this by wrapping the custom filesystem into
            a [pyarrow.fs.SubTreeFileSystem][pyarrow.fs.SubTreeFileSystem].
            ```
            import pyarrow.fs as fs
            from deltalake import DeltaTable

            table_uri = "s3://<bucket>/<path>"
            raw_fs, normalized_path = fs.FileSystem.from_uri(table_uri)
            filesystem = fs.SubTreeFileSystem(normalized_path, raw_fs)

            dt = DeltaTable(table_uri)
            ds = dt.to_pyarrow_dataset(filesystem=filesystem)
            ```

        Returns:
            the PyArrow dataset in PyArrow
        """
        file_pruning_predicate = _merge_deprecated_filters(
            "partitions", partitions, file_pruning_predicate
        )
        try:
            from pyarrow.dataset import (
                FileSystemDataset,
                ParquetFileFormat,
                ParquetFragmentScanOptions,
            )
        except ImportError:
            raise ImportError(
                "Pyarrow is required, install deltalake[pyarrow] for pyarrow read functionality."
            )
        table_protocol = self.protocol()
        if table_protocol.min_reader_version > MAX_SUPPORTED_READER_VERSION:
            raise DeltaProtocolError(
                f"The table's minimum reader version greater than the "
                f"maximum supported version {MAX_SUPPORTED_READER_VERSION} "
                f"with these reader features: {SUPPORTED_READER_FEATURES}"
            )
        if (
            table_protocol.min_reader_version >= 3
            and table_protocol.reader_features is not None
        ):
            missing_features = {*table_protocol.reader_features}.difference(
                SUPPORTED_READER_FEATURES
            )
            if len(missing_features) > 0:
                hint = (
                    _DATAFUSION_ENGINE_HINT
                    if missing_features <= {"columnMapping", "deletionVectors"}
                    else ""
                )
                raise DeltaProtocolError(
                    f"The table has set these reader features: {missing_features} "
                    "but these are not supported by the pyarrow engine." + hint
                )

        # minReaderVersion 2 tables carry column mapping without a
        # reader_features list, so the feature check alone misses them and the
        # scanner reads logical column names against physical parquet columns,
        # returning all nulls. Check the table configuration directly.
        column_mapping_mode = self.metadata().configuration.get(
            "delta.columnMapping.mode", "none"
        )
        if column_mapping_mode not in ("none",) or (
            table_protocol.reader_features
            and "columnMapping" in table_protocol.reader_features
        ):
            raise DeltaProtocolError(
                "The table requires reader feature 'columnMapping' "
                "but this is not supported using pyarrow Datasets."
                + _DATAFUSION_ENGINE_HINT
            )

        if (
            table_protocol.reader_features
            and "deletionVectors" in table_protocol.reader_features
        ):
            raise DeltaProtocolError(
                "The table requires reader feature 'deletionVectors' "
                "but this is not supported using pyarrow Datasets."
                + _DATAFUSION_ENGINE_HINT
            )

        import pyarrow
        import pyarrow.fs as pa_fs

        from deltalake.fs import DeltaStorageHandler

        if not filesystem:
            filesystem = pa_fs.PyFileSystem(
                DeltaStorageHandler.from_table(
                    self._table,
                    self._storage_options,
                    self._table.get_add_file_sizes(),
                )
            )

        format = ParquetFileFormat(
            read_options=parquet_read_options,
            default_fragment_scan_options=ParquetFragmentScanOptions(pre_buffer=True),
        )

        if schema is None:
            schema = pyarrow.schema(
                self.schema().to_arrow(as_large_types=as_large_types)
            )

        fragments = [
            format.make_fragment(
                file,
                filesystem=filesystem,
                partition_expression=part_expression,
            )
            for file, part_expression in self._table.dataset_partitions(
                schema, self._encode_file_pruning_predicate(file_pruning_predicate)
            )
        ]

        dictionary_columns = format.read_options.dictionary_columns or set()
        if dictionary_columns:
            for index, field in enumerate(schema):
                if field.name in dictionary_columns:
                    dict_field = field.with_type(
                        pyarrow.dictionary(pyarrow.int32(), field.type)
                    )
                    schema = schema.set(index, dict_field)

        return FileSystemDataset(fragments, schema, format, filesystem)

    def to_pyarrow_table(
        self,
        partitions: FilterType | None = None,
        columns: list[str] | None = None,
        filesystem: str | pa_fs.FileSystem | None = None,
        filters: str | FilterType | Expression | None = None,
        engine: Literal["pyarrow", "datafusion"] = "pyarrow",
    ) -> "pyarrow.Table":
        """
        Build a PyArrow Table using data from the DeltaTable.

        `filters` both prunes files and filters rows: each file's partition
        values and min/max statistics are attached to its dataset fragment, so
        files that cannot contain matching rows are never read, and the
        surviving rows are filtered exactly.

        With `engine="pyarrow"` (the deprecated default), this method is a thin
        wrapper over `to_pyarrow_dataset`. The unrolled chain is equivalent, and
        passing `file_pruning_predicate` there prunes during log replay, before
        any per-file fragment setup, which can matter on tables with very large
        file counts:

        ```python
        dt.to_pyarrow_table(columns=cols, filters=[("year", "=", "2021")])

        # equivalent, pruning pre-scan; the pruning predicate keeps whole
        # surviving files, pass filter= to to_table for exact rows
        dt.to_pyarrow_dataset(
            file_pruning_predicate="year = 2021"
        ).to_table(columns=cols)
        ```

        With `engine="datafusion"`, the built-in engine reads the table instead;
        it also reads tables the pyarrow engine cannot, such as those using
        column mapping or deletion vectors. Row order is not guaranteed. The
        engines differ in edge cases (NULL handling, duplicate projections); see
        the "Choosing an engine" section of the Querying Delta Tables docs.

        Args:
            partitions: Deprecated. Use `filters`, or `to_pyarrow_dataset` with `file_pruning_predicate`
            columns: The columns to project. This can be a list of column names to include (order and duplicates will be preserved)
            filesystem: A concrete implementation of the Pyarrow FileSystem or a fsspec-compatible interface. If None, the first file path will be used to determine the right FileSystem. `engine="pyarrow"` only
            filters: A SQL predicate string (`engine="datafusion"` only) or a disjunctive normal form (DNF) tuple predicate for filtering rows. `engine="pyarrow"` also accepts a pyarrow.dataset.Expression
            engine: The engine reading the table. The pyarrow engine is deprecated and will be removed in a future release
        """
        match engine:
            case "datafusion":
                return self._to_pyarrow_table_datafusion(
                    partitions=partitions,
                    columns=columns,
                    filesystem=filesystem,
                    filters=filters,
                )
            case "pyarrow":
                _warn_pyarrow_engine("to_pyarrow_table")
                return self._to_pyarrow_table_pyarrow(
                    partitions=partitions,
                    columns=columns,
                    filesystem=filesystem,
                    filters=filters,
                )
            case _:
                raise ValueError(
                    f"unknown engine {engine!r}; expected 'pyarrow' or 'datafusion'"
                )

    def _to_pyarrow_table_pyarrow(
        self,
        *,
        partitions: FilterType | None,
        columns: list[str] | None,
        filesystem: str | pa_fs.FileSystem | None,
        filters: str | FilterType | Expression | None,
    ) -> "pyarrow.Table":
        if isinstance(filters, str):
            raise ValueError('SQL string filters require engine="datafusion"')
        try:
            from pyarrow.parquet import filters_to_expression  # pyarrow >= 10.0.0
        except ImportError:
            raise ImportError(
                "Pyarrow is required, install deltalake[pyarrow] for pyarrow read functionality."
            )

        if partitions is not None:
            warnings.warn(
                "`partitions` is deprecated; use `filters` instead",
                DeprecationWarning,
                stacklevel=3,
            )
        if filters is not None:
            filters = filters_to_expression(filters)
        return self.to_pyarrow_dataset(
            file_pruning_predicate=partitions,
            filesystem=filesystem,
        ).to_table(columns=columns, filter=filters)

    def _to_pyarrow_table_datafusion(
        self,
        *,
        partitions: FilterType | None,
        columns: list[str] | None,
        filesystem: str | pa_fs.FileSystem | None,
        filters: str | FilterType | Expression | None,
        keep_top_level_views: bool = True,
    ) -> "pyarrow.Table":
        if partitions is not None:
            raise ValueError(
                "`partitions` is deprecated and not supported with "
                'engine="datafusion"; pass `filters` instead'
            )
        if filesystem is not None:
            raise ValueError(
                'filesystem is not supported with engine="datafusion"; pass '
                "storage_options to DeltaTable instead"
            )
        try:
            import pyarrow
        except ImportError:
            raise ImportError(
                "Pyarrow is required, install deltalake[pyarrow] for pyarrow read functionality."
            )

        predicate: str | None = None
        if isinstance(filters, str):
            predicate = filters
        elif isinstance(filters, list):
            predicate = _filters_to_sql_predicate(filters) if filters else None
        elif filters is not None:
            raise ValueError(
                'engine="datafusion" takes a SQL predicate string or tuple filters '
                "(a list of (column, op, value) tuples, or a list of such lists); "
                'pyarrow expressions require engine="pyarrow"'
            )

        reader = self._table.scan(columns=columns, predicate=predicate)
        table = pyarrow.RecordBatchReader.from_stream(reader).read_all()
        if table.num_columns == 0:
            # Casting to an empty schema loses the row count in PyArrow.
            return table
        target = pyarrow.schema(self.schema().to_arrow())
        if columns is not None:
            target = pyarrow.schema([target.field(name) for name in columns])
        if keep_top_level_views:
            view_types = (pyarrow.string_view(), pyarrow.binary_view())
            target = pyarrow.schema(
                [
                    logical_field.with_type(engine_field.type)
                    if engine_field.type in view_types
                    else logical_field
                    for logical_field, engine_field in zip(target, table.schema)
                ]
            )
        return table.cast(target)

    def to_pandas(
        self,
        partitions: FilterType | None = None,
        columns: list[str] | None = None,
        filesystem: str | pa_fs.FileSystem | None = None,
        filters: str | FilterType | Expression | None = None,
        types_mapper: Callable[[pyarrow.DataType], Any] | None = None,
        engine: Literal["pyarrow", "datafusion"] = "pyarrow",
    ) -> "pd.DataFrame":
        """
        Build a pandas dataframe using data from the DeltaTable.

        `filters` both prunes files and filters rows: each file's partition
        values and min/max statistics are attached to its dataset fragment, so
        files that cannot contain matching rows are never read, and the
        surviving rows are filtered exactly.

        With `engine="pyarrow"` (the deprecated default), this method is a thin
        wrapper over `to_pyarrow_dataset`. The unrolled chain is equivalent, and
        passing `file_pruning_predicate` there prunes during log replay, before
        any per-file fragment setup, which can matter on tables with very large
        file counts:

        ```python
        dt.to_pandas(columns=cols, filters=[("year", "=", "2021")])

        # equivalent, pruning pre-scan; the pruning predicate keeps whole
        # surviving files, pass filter= to to_table for exact rows
        dt.to_pyarrow_dataset(
            file_pruning_predicate="year = 2021"
        ).to_table(columns=cols).to_pandas()
        ```

        With `engine="datafusion"`, the built-in engine reads the table instead;
        it also reads tables the pyarrow engine cannot, such as those using
        column mapping or deletion vectors. Row order is not guaranteed. The
        engines differ in edge cases (NULL handling, duplicate projections); see
        the "Choosing an engine" section of the Querying Delta Tables docs.

        Args:
            partitions: Deprecated. Use `filters`, or `to_pyarrow_dataset` with `file_pruning_predicate`
            columns: The columns to project. This can be a list of column names to include (order and duplicates will be preserved)
            filesystem: A concrete implementation of the Pyarrow FileSystem or a fsspec-compatible interface. If None, the first file path will be used to determine the right FileSystem. `engine="pyarrow"` only
            filters: A SQL predicate string (`engine="datafusion"` only) or a disjunctive normal form (DNF) tuple predicate for filtering rows. `engine="pyarrow"` also accepts a pyarrow.dataset.Expression
            types_mapper: A function mapping a pyarrow DataType to a pandas ExtensionDtype
            engine: The engine reading the table. The pyarrow engine is deprecated and will be removed in a future release
        """
        match engine:
            case "datafusion":
                return self._to_pyarrow_table_datafusion(
                    partitions=partitions,
                    columns=columns,
                    filesystem=filesystem,
                    filters=filters,
                    keep_top_level_views=False,
                ).to_pandas(types_mapper=types_mapper)
            case "pyarrow":
                _warn_pyarrow_engine("to_pandas")
                return self._to_pyarrow_table_pyarrow(
                    partitions=partitions,
                    columns=columns,
                    filesystem=filesystem,
                    filters=filters,
                ).to_pandas(types_mapper=types_mapper)
            case _:
                raise ValueError(
                    f"unknown engine {engine!r}; expected 'pyarrow' or 'datafusion'"
                )

    def update_incremental(self) -> None:
        """
        Updates the DeltaTable to the latest version by incrementally applying
        newer versions.
        """
        self._table.update_incremental()

    def create_checkpoint(self) -> None:
        """
        Create a checkpoint at the current table version.
        """
        self._table.create_checkpoint()

    def compact_logs(self, starting_version: int, ending_version: int) -> None:
        """
        Create a compaction log for a given version range.
        """
        self._table.compact_logs(starting_version, ending_version)

    def cleanup_metadata(self) -> None:
        """
        Delete expired log files before current version from table. The table log retention is based on
        the `delta.logRetentionDuration` value, 30 days by default.
        """
        self._table.cleanup_metadata()

    def _encode_file_pruning_predicate(
        self, predicate: FilePruningPredicateType | None
    ) -> str | list[PartitionFilterType] | None:
        """Pass SQL strings through; normalize and encode tuple filters."""
        if predicate is None or isinstance(predicate, str):
            return predicate
        return self._stringify_partition_values(predicate)

    def _stringify_partition_values(
        self, partition_filters: FilterType | None
    ) -> list[PartitionFilterType] | None:
        """Normalize tuple filters to disjunctive normal form -- a list of
        conjunctions -- and encode every value to its partition string form."""
        if not partition_filters:
            return None
        conjunctions: FilterDNFType
        if all(isinstance(conjunction, list) for conjunction in partition_filters):
            conjunctions = cast(FilterDNFType, partition_filters)
        elif all(isinstance(literal, tuple) for literal in partition_filters):
            conjunctions = [cast(FilterConjunctionType, partition_filters)]
        else:
            raise ValueError(
                "filters must be a list of (column, op, value) tuples (a conjunction), "
                "or a list of such lists (an OR across conjunctions), not a mix of both"
            )
        for conjunction in conjunctions:
            if not conjunction:
                raise ValueError(
                    "empty conjunction in filters; pass no filter to match all files"
                )
        return [_encode_filter_conjunction(conjunction) for conjunction in conjunctions]

    def get_add_actions(self, flatten: bool = False) -> Table:
        """Return an Arrow table describing every file currently in the table.

        Each row corresponds to one data file (an *add* action in the
        Delta transaction log).  The returned columns always include:

        - ``path`` relative file path
        - ``size_bytes`` file size in bytes
        - ``modification_time`` last modification timestamp (ms)
        - ``num_records`` row count (when stats are available)

        When ``flatten=False`` (default), partition values and column
        statistics are returned as nested struct columns (``partition``,
        ``null_count``, ``min``, ``max``).

        If the table supports deletion vectors, a nested ``deletion_vector``
        column holds each file's deletion vector descriptor (null when the
        file has none). Its ``cardinality`` field is the number of deleted rows.

        When ``flatten=True``, those structs are flattened into
        top-level columns with dot-separated prefixes, e.g.
        ``partition.year``, ``null_count.value``, ``min.value``.

        Args:
            flatten: If True, flatten nested partition and statistics
                columns into dot-separated top-level columns.

        Returns:
            An arro3 Table containing one row per data file.

        Example:
            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("/tmp/my_table", data, partition_by=["x"])
            dt = DeltaTable("/tmp/my_table")

            # Default: partition values in a nested struct column
            actions = dt.get_add_actions()
            actions.column("path")
            actions.column("partition").field("x")

            # Flattened: partition values as top-level columns
            flat = dt.get_add_actions(flatten=True)
            flat.column("partition.x")
            ```
        """
        return self._table.get_add_actions(flatten)

    def delete(
        self,
        predicate: str | None = None,
        writer_properties: WriterProperties | None = None,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> dict[str, Any]:
        """Delete records from a Delta Table that satisfy a predicate.

        When a predicate is not provided then all records are deleted from the Delta
        Table. Otherwise a scan of the Delta table is performed to mark any files
        that contain records that satisfy the predicate. Once files are determined
        they are rewritten without the records.

        Args:
            predicate: a SQL where clause. If not passed, will delete all rows.
            writer_properties: Pass writer properties to the Rust parquet writer.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            session_config: DataFusion session settings the operation runs with, as a `SessionConfig` or a mapping of
                [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html). They are applied
                on top of the deltalake defaults.

        Returns:
            A metrics dict. The ``num_deleted_rows`` key is omitted when this library cannot determine the deleted row count without scanning data files.

        Example:
            ```python
            dt = DeltaTable("tmp/my-table")
            dt.delete("num > 2")
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "delete",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        metrics = self._table.delete(
            predicate,
            writer_properties,
            commit_properties,
            post_commithook_properties,
            _resolve_session_config(session_config),
        )
        return json.loads(metrics)

    def repair(
        self,
        dry_run: bool = False,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> dict[str, Any]:
        """Repair the Delta Table by auditing active files that do not exist in the underlying
        filesystem and removes them. This can be useful when there are accidental deletions or corrupted files.

        Active files are ones that have an add action in the log, but no corresponding remove action.
        This operation creates a new FSCK transaction containing a remove action for each of the missing
        or corrupted files.

        Args:
            dry_run: when activated, list only the files, otherwise add remove actions to transaction log. Defaults to False.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Returns:
            The metrics from repair (FSCK) action.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable('TEST')
            dt.repair(dry_run=False)
            ```
            Results in
            ```
            {'dry_run': False, 'files_removed': ['6-0d084325-6885-4847-b008-82c1cf30674c-0.parquet', 5-4fba1d3e-3e20-4de1-933d-a8e13ac59f53-0.parquet']}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "repair",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        metrics = self._table.repair(
            dry_run,
            commit_properties,
            post_commithook_properties,
        )
        deserialized_metrics = json.loads(metrics)
        deserialized_metrics[FSCK_METRICS_FILES_REMOVED_LABEL] = json.loads(
            deserialized_metrics[FSCK_METRICS_FILES_REMOVED_LABEL]
        )
        return deserialized_metrics

    def transaction_version(self, app_id: str) -> int | None:
        """
        Retrieve the latest transaction versions for the given application ID.

        Args:
            app_id (str): The application ID for which to retrieve the latest transaction version.

        Returns:
            int | None: The latest transaction version for the given application ID if it exists, otherwise None.
        """
        return self._table.transaction_version(app_id)

    def create_write_transaction(
        self,
        actions: list[AddAction | RemoveAction],
        mode: str,
        schema: DeltaSchema | ArrowSchemaExportable,
        partition_by: list[str] | str | None = None,
        partition_filters: FilterType | None = None,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Commit file actions to the table as a single transaction.

        Files referenced by an `AddAction` must already exist in the table location.
        A `RemoveAction` marks an existing file as removed and is only allowed with
        `mode="append"`; `mode="overwrite"` derives its own remove actions from the
        partition filters. A path cannot be both added and removed in the same
        transaction, and tables with `delta.appendOnly=true` reject remove actions
        that have `data_change=True`.

        Args:
            actions: `AddAction` and `RemoveAction` entries to commit together.
            mode: save mode of the write, `"append"` or `"overwrite"`.
            schema: schema of the files being added.
            partition_by: partition columns of the table.
            partition_filters: partitions to replace when `mode="overwrite"`.
            commit_properties: properties of the transaction commit.
            post_commithook_properties: properties for the post commit hook.
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "create_write_transaction",
                args,
                commit_properties,
                post_commithook_properties,
            )
        )
        if isinstance(partition_by, str):
            partition_by = [partition_by]

        if not isinstance(schema, DeltaSchema):
            schema = DeltaSchema.from_arrow(schema)

        self._table.create_write_transaction(
            actions,
            mode,
            partition_by or [],
            schema,
            partition_filters,
            commit_properties=commit_properties,
            post_commithook_properties=post_commithook_properties,
        )

    def __datafusion_table_provider__(self, session: Any | None = None) -> Any:
        """Return the DataFusion table provider PyCapsule interface.

        To support DataFusion features such as push down filtering, this function will return a PyCapsule
        interface that conforms to the FFI Table Provider required by DataFusion. From an end user perspective
        you should not need to call this function directly. Instead you can use ``register_table`` in
        the DataFusion SessionContext.

        Returns:
            A PyCapsule DataFusion TableProvider interface.

        Example:
            ```python
            from deltalake import DeltaTable, write_deltalake
            from datafusion import SessionContext
            import pyarrow as pa
            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            ctx = SessionContext()
            ctx.register_table("test", dt)
            ctx.table("test").show()
            ```
            Results in
            ```
            DataFrame()
            +----+----+----+
            | c3 | c1 | c2 |
            +----+----+----+
            | 4  | 6  | a  |
            | 6  | 5  | b  |
            | 5  | 4  | c  |
            +----+----+----+
            ```
        """
        return self._table.__datafusion_table_provider__(session)


class TableMerger:
    """API for various table `MERGE` commands."""

    def __init__(
        self,
        builder: PyMergeBuilder,
        table: RawDeltaTable,
    ) -> None:
        self._builder = builder
        self._table = table

    def _all_source_columns(self, except_cols: list[str] | None) -> dict[str, str]:
        """The assignments that set each target column from the source column with the same name.

        A source column that the target does not have is left out, unless the merge evolves the
        schema.
        """
        source_alias = self._builder.source_alias
        target_alias = self._builder.target_alias
        source_prefix = f"{source_alias}." if source_alias is not None else ""
        target_prefix = f"{target_alias}." if target_alias is not None else ""

        skip = set(except_cols or [])
        target_columns = {field.name for field in self._table.schema.fields}
        return {
            f"{target_prefix}`{col.name}`": f"{source_prefix}`{col.name}`"
            for col in self._builder.arrow_schema  # type: ignore[attr-defined]
            if col.name not in skip
            and (self._builder.merge_schema or col.name in target_columns)
        }

    def when_matched_update(
        self, updates: dict[str, str], predicate: str | None = None
    ) -> TableMerger:
        """Update a matched table row based on the rules defined by ``updates``.
        If a ``predicate`` is specified, then it must evaluate to true for the row to be updated.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            updates: a mapping of column name to update SQL expression. A name such as `s.a` sets the
                field `a` of the struct column `s`. The other fields of `s` keep their value.
            predicate:  SQL like predicate on when to update.

        Returns:
            TableMerger: TableMerger Object

        Example:
            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "1y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [1], "1y": [7]})

            (
                 dt.merge(
                     source=new_data,
                     predicate="target.x = source.x",
                     source_alias="source",
                     target_alias="target")
                 .when_matched_update(updates={"x": "source.x", "`1y`": "source.`1y`"})
                 .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 1, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 2, 'num_output_rows': 3, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas()
               x  y
            0  1  7
            1  2  5
            2  3  6
            ```
        """
        self._builder.when_matched_update(updates, predicate)
        return self

    def when_matched_update_all(
        self, predicate: str | None = None, except_cols: list[str] | None = None
    ) -> TableMerger:
        """Updating all source fields to target fields, source and target are required to have the same field names.
        If a ``predicate`` is specified, then it must evaluate to true for the row to be updated.
        If ``except_cols`` is specified, then the columns in the exclude list will not be updated.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            predicate: SQL like predicate on when to update all columns.
            except_cols: List of columns to exclude from update.
        Returns:
            TableMerger: TableMerger Object

        Example:
            ** Update all columns **

            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [1], "y": [7]})

            (
                dt.merge(
                    source=new_data,
                    predicate="target.x = source.x",
                    source_alias="source",
                    target_alias="target")
                .when_matched_update_all()
                .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 1, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 2, 'num_output_rows': 3, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas()
               x  y
            0  1  7
            1  2  5
            2  3  6
            ```

            ** Update all columns except `bar` **

            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"foo": [1, 2, 3], "bar": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"foo": [1], "bar": [7]})

            (
                dt.merge(
                    source=new_data,
                    predicate="target.foo = source.foo",
                    source_alias="source",
                    target_alias="target")
                .when_matched_update_all(except_cols=["bar"])
                .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 1, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 2, 'num_output_rows': 3, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas()
               foo  bar
            0  1    4
            1  2    5
            2  3    6
            ```
        """
        updates = self._all_source_columns(except_cols)

        self._builder.when_matched_update(updates, predicate)
        return self

    def when_matched_delete(self, predicate: str | None = None) -> TableMerger:
        """Delete a matched row from the table only if the given ``predicate`` (if specified) is
        true for the matched row. If not specified it deletes all matches.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
           predicate (str | None, Optional):  SQL like predicate on when to delete.

        Returns:
            TableMerger: TableMerger Object

        Example:
            **Delete on a predicate**

            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [2, 3], "deleted": [False, True]})

            (
                dt.merge(
                    source=new_data,
                    predicate='target.x = source.x',
                    source_alias='source',
                    target_alias='target')
                .when_matched_delete(
                    predicate="source.deleted = true")
                .execute()
            )
            {'num_source_rows': 2, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 0, 'num_target_rows_deleted': 1, 'num_target_rows_copied': 2, 'num_output_rows': 2, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas().sort_values("x", ignore_index=True)
               x  y
            0  1  4
            1  2  5
            ```

            **Delete all records that were matched**
            ```python
            dt = DeltaTable("tmp")
            (
                dt.merge(
                    source=new_data,
                    predicate='target.x = source.x',
                    source_alias='source',
                    target_alias='target')
                .when_matched_delete()
                .execute()
            )
            {'num_source_rows': 2, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 0, 'num_target_rows_deleted': 1, 'num_target_rows_copied': 1, 'num_output_rows': 1, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas()
               x  y
            0  1  4
            ```
        """
        self._builder.when_matched_delete(predicate)
        return self

    def when_not_matched_insert(
        self, updates: dict[str, str], predicate: str | None = None
    ) -> TableMerger:
        """Insert a new row to the target table based on the rules defined by ``updates``. If a
        ``predicate`` is specified, then it must evaluate to true for the new row to be inserted.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            updates (dict):  a mapping of column name to insert SQL expression. A name such as `s.a` sets the
                field `a` of the struct column `s`. The other fields of `s` are null.
            predicate (str | None, Optional): SQL like predicate on when to insert.

        Returns:
            TableMerger: TableMerger Object

        Example:
            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [4], "y": [7]})

            (
                dt.merge(
                    source=new_data,
                    predicate="target.x = source.x",
                    source_alias="source",
                    target_alias="target",)
                .when_not_matched_insert(
                    updates={
                        "x": "source.x",
                        "y": "source.y",
                    })
                .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 1, 'num_target_rows_updated': 0, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 3, 'num_output_rows': 4, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas().sort_values("x", ignore_index=True)
               x  y
            0  1  4
            1  2  5
            2  3  6
            3  4  7
            ```
        """
        self._builder.when_not_matched_insert(updates, predicate)
        return self

    def when_not_matched_insert_all(
        self, predicate: str | None = None, except_cols: list[str] | None = None
    ) -> TableMerger:
        """Insert a new row to the target table, updating all source fields to target fields. Source and target are
        required to have the same field names. If a ``predicate`` is specified, then it must evaluate to true for
        the new row to be inserted. If ``except_cols`` is specified, then the columns in the exclude list will not be inserted.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            predicate: SQL like predicate on when to insert.
            except_cols: List of columns to exclude from insert.

        Returns:
            TableMerger: TableMerger Object

        Example:
            **Insert all columns**

            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [4], "y": [7]})

            (
               dt.merge(
                   source=new_data,
                   predicate='target.x = source.x',
                   source_alias='source',
                   target_alias='target')
               .when_not_matched_insert_all()
               .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 1, 'num_target_rows_updated': 0, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 3, 'num_output_rows': 4, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas().sort_values("x", ignore_index=True)
               x  y
            0  1  4
            1  2  5
            2  3  6
            3  4  7
            ```

            ** Insert all columns except `bar` **

            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"foo": [1, 2, 3], "bar": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"foo": [4], "bar": [7]})

            (
               dt.merge(
                   source=new_data,
                   predicate='target.foo = source.foo',
                   source_alias='source',
                   target_alias='target')
               .when_not_matched_insert_all(except_cols=["bar"])
               .execute()
            )
            {'num_source_rows': 1, 'num_target_rows_inserted': 1, 'num_target_rows_updated': 0, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 3, 'num_output_rows': 4, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas().sort_values("foo", ignore_index=True)
               foo  bar
            0  1    4
            1  2    5
            2  3    6
            3  4    NaN
            ```
        """
        updates = self._all_source_columns(except_cols)

        self._builder.when_not_matched_insert(updates, predicate)
        return self

    def when_not_matched_by_source_update(
        self, updates: dict[str, str], predicate: str | None = None
    ) -> TableMerger:
        """Update a target row that has no matches in the source based on the rules defined by ``updates``.
        If a ``predicate`` is specified, then it must evaluate to true for the row to be updated.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            updates: a mapping of column name to update SQL expression. A name such as `s.a` sets the
                field `a` of the struct column `s`. The other fields of `s` keep their value.
            predicate: SQL like predicate on when to update.

        Returns:
            TableMerger: TableMerger Object

        Example:
            ```python
            from deltalake import DeltaTable, write_deltalake
            import pyarrow as pa

            data = pa.table({"x": [1, 2, 3], "y": [4, 5, 6]})
            write_deltalake("tmp", data)
            dt = DeltaTable("tmp")
            new_data = pa.table({"x": [2, 3, 4]})

            (
               dt.merge(
                   source=new_data,
                   predicate='target.x = source.x',
                   source_alias='source',
                   target_alias='target')
               .when_not_matched_by_source_update(
                   predicate = "y > 3",
                   updates = {"y": "0"})
               .execute()
            )
            {'num_source_rows': 3, 'num_target_rows_inserted': 0, 'num_target_rows_updated': 1, 'num_target_rows_deleted': 0, 'num_target_rows_copied': 2, 'num_output_rows': 3, 'num_target_files_added': 1, 'num_target_files_removed': 1, 'execution_time_ms': ..., 'scan_time_ms': ..., 'rewrite_time_ms': ...}

            dt.to_pandas().sort_values("x", ignore_index=True)
               x  y
            0  1  0
            1  2  5
            2  3  6
            ```
        """
        self._builder.when_not_matched_by_source_update(updates, predicate)
        return self

    def when_not_matched_by_source_delete(
        self, predicate: str | None = None
    ) -> TableMerger:
        """Delete a target row that has no matches in the source from the table only if the given
        ``predicate`` (if specified) is true for the target row.

        Note:
            Column names with special characters, such as numbers or spaces should be encapsulated
            in backticks: "target.`123column`" or "target.`my column`"

        Args:
            predicate:  SQL like predicate on when to delete when not matched by source.

        Returns:
            TableMerger: TableMerger Object
        """
        self._builder.when_not_matched_by_source_delete(predicate)
        return self

    def execute(self) -> dict[str, Any]:
        """Executes `MERGE` with the previously provided settings in Rust with Apache Datafusion query engine.

        Returns:
            Dict: metrics
        """
        metrics = self._table.merge_execute(self._builder)
        return json.loads(metrics)


class TableAlterer:
    """API for various table alteration commands."""

    def __init__(self, table: DeltaTable) -> None:
        self.table = table

    def add_feature(
        self,
        feature: TableFeatures | list[TableFeatures],
        allow_protocol_versions_increase: bool = False,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Add one or more table features to the table's protocol.

        Enabling a feature adds it to the protocol's `writer_features` (and
        `reader_features` for reader-writer features). Protocol version upgrades
        and added table features cannot be reversed.

        Note:
            Adding a feature only marks it as *supported* in the table protocol.
            Features controlled by table properties (such as `AppendOnly` or
            `ChangeDataFeed`) also require setting the corresponding
            [TableProperty][deltalake.TableProperty] to become active, or can be
            enabled directly through
            [set_table_properties][deltalake.table.TableAlterer.set_table_properties].

        Warning:
            Adding a feature that `delta-rs` does not support (such as
            `IdentityColumns`, `RowTracking`, or `IcebergCompatV1`) succeeds on
            this call because the feature is not yet active before the commit,
            but subsequent writes (or reads for unsupported reader features) in
            `delta-rs` will fail. See [TableFeatures][deltalake.TableFeatures]
            for the support status of each feature.

        Args:
            feature: One or more [TableFeatures][deltalake.TableFeatures] to add
                to the table protocol.
            allow_protocol_versions_increase: Allow the protocol to be implicitly
                upgraded to reader version 3 (for reader-writer features) and/or
                writer version 7 (for writer features). Defaults to `False`, so
                calling `add_feature` on a table below those versions raises an
                error unless this is set to `True` or the protocol was upgraded
                first with `set_table_properties`.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable, TableFeatures

            dt = DeltaTable("test_table")
            dt.alter.add_feature(
                TableFeatures.AppendOnly,
                allow_protocol_versions_increase=True,
            )
            ```

            **Check protocol**
            ```python
            dt.protocol()
            # ProtocolVersions(min_reader_version=1, min_writer_version=7, writer_features=['appendOnly'], reader_features=None)
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "add_feature", args, commit_properties, post_commithook_properties
            )
        )
        if isinstance(feature, TableFeatures):
            feature = [feature]
        self.table._table.add_feature(
            feature,
            allow_protocol_versions_increase,
            commit_properties,
            post_commithook_properties,
        )

    def add_columns(
        self,
        fields: DeltaField | list[DeltaField],
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """Add new columns and/or update the fields of a stuctcolumn

        Args:
            fields: fields to merge into schema
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake.schema import Field, PrimitiveType, StructType
            dt = DeltaTable("test_table")
            new_fields = [
                Field("baz", StructType([Field("bar", PrimitiveType("integer"))])),
                Field("bar", PrimitiveType("integer"))
            ]
            dt.alter.add_columns(
                new_fields
            )
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "add_columns", args, commit_properties, post_commithook_properties
            )
        )
        if isinstance(fields, DeltaField):
            fields = [fields]

        self.table._table.add_columns(
            fields,
            commit_properties,
            post_commithook_properties,
        )

    def add_constraint(
        self,
        constraints: dict[str, str],
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> None:
        """
        Add constraints to the table. Limited to `single constraint` at once.

        Args:
            constraints: mapping of constraint name to SQL-expression to evaluate on write
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            session_config: DataFusion session settings the check of the existing rows runs with, as a `SessionConfig` or
                a mapping of [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html).
                They are applied on top of the deltalake defaults.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table_constraints")
            dt.alter.add_constraint({
                "value_gt_5": "value > 5",
            })
            ```

            **Check configuration**
            ```
            dt.metadata().configuration
            {'delta.constraints.value_gt_5': 'value > 5'}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "add_constraint",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        self.table._table.add_constraints(
            constraints,
            commit_properties,
            post_commithook_properties,
            _resolve_session_config(session_config),
        )

    def drop_constraint(
        self,
        name: str,
        raise_if_not_exists: bool = True,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Drop constraints from a table. Limited to `single constraint` at once.

        Args:
            name: constraint name which to drop.
            raise_if_not_exists: set if should raise if not exists.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table_constraints")
            dt.metadata().configuration
            {'delta.constraints.value_gt_5': 'value > 5'}
            ```

            **Drop the constraint**
            ```python
            dt.alter.drop_constraint(name = "value_gt_5")
            ```

            **Configuration after dropping**
            ```python
            dt.metadata().configuration
            {}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "drop_constraint",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        self.table._table.drop_constraints(
            name,
            raise_if_not_exists,
            commit_properties,
            post_commithook_properties,
        )

    def drop_column_not_null(
        self,
        column_name: str,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Drop the ``NOT NULL`` constraint on a column, making it nullable.

        This is the equivalent of ``ALTER TABLE <table> ALTER COLUMN <name> DROP NOT NULL``.
        Only relaxing a column from non-nullable to nullable is supported.

        Args:
            column_name: the name of the column to make nullable.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table")
            dt.alter.drop_column_not_null("id")
            ```
        """
        self.table._table.drop_column_not_null(
            column_name,
            commit_properties,
            post_commithook_properties,
        )

    def drop_columns(
        self,
        column_names: str | list[str],
        raise_if_not_exists: bool = True,
        *,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Drop one or more columns, or fields nested inside them, from the table.

        This is the equivalent of ``ALTER TABLE <table> DROP COLUMNS (<names>)``. It is a
        metadata-only operation: the columns are removed from the table's schema while the
        existing data files are left untouched.

        Because of that, the table must have
        [column mapping](https://docs.delta.io/delta-column-mapping/) enabled
        (``delta.columnMapping.mode`` set to ``name`` or ``id``). Without column mapping the
        drop would require rewriting every data file, which is not supported, and the
        operation raises instead.

        A nested field is named by its path, such as ``"s.a"``. The element of an array is
        ``element``, and the key and value of a map are ``key`` and ``value``, so
        ``"points.element.x"`` names the field ``x`` of the structs in the array ``points``.
        A column name that contains a dot matches that column first; quote a name in a path
        with backticks, such as ``"`a.b`.c"``.

        A column cannot be dropped if it is a partition column, or if it is still referenced
        by an invariant or a generated column. A reference to a struct also references the
        fields inside it. A check constraint that only references dropped columns is dropped
        with them; one that also references a remaining column blocks the drop. Dropped
        columns, and any field nested inside them, are removed from
        ``delta.dataSkippingStatsColumns``. When no listed column is left, the property
        becomes an empty string, so stats are collected for no column. Dropping every column,
        or every field of a struct,
        is also rejected, since a table must keep at least one column and a struct at least
        one field.

        Args:
            column_names: the name or path of the column to drop, or a list of them.
            raise_if_not_exists: raise if a requested column does not exist.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table")
            dt.alter.drop_columns("legacy_column")
            dt.alter.drop_columns(["first_unused", "second_unused"])
            dt.alter.drop_columns("some_struct.unused_field")
            ```
        """
        if isinstance(column_names, str):
            column_names = [column_names]

        self.table._table.drop_columns(
            column_names,
            raise_if_not_exists,
            commit_properties,
            post_commithook_properties,
        )

    def set_table_properties(
        self,
        properties: dict[str, str],
        raise_if_not_exists: bool = True,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Set table properties on the Delta table.

        Use [TableProperty][deltalake.TableProperty] for recognized Delta table
        property keys. Setting properties that require protocol capabilities
        (such as `delta.enableChangeDataFeed`, `delta.enableDeletionVectors`,
        `delta.columnMapping.mode`, `delta.minReaderVersion`, or
        `delta.minWriterVersion`) automatically upgrades the table protocol.

        Args:
            properties: Mapping of table property keys (see
                [TableProperty][deltalake.TableProperty]) to string values.
            raise_if_not_exists: Whether to raise an error if a key is not a
                recognized [TableProperty][deltalake.TableProperty]. Set to
                `False` to store custom metadata keys. Defaults to `True`.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            import pandas as pd
            from deltalake import DeltaTable, TableProperty, write_deltalake

            df = pd.DataFrame(
                {
                    "id": ["1", "2", "3"],
                    "deleted": [False, False, False],
                    "price": [10.0, 15.0, 20.0],
                }
            )
            write_deltalake("tmp", df)

            dt = DeltaTable("tmp")
            dt.alter.set_table_properties(
                {TableProperty.ENABLE_CHANGE_DATA_FEED: "true"}
            )
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "set_table_properties",
                args,
                commit_properties,
                post_commithook_properties,
            )
        )
        self.table._table.set_table_properties(
            properties,
            raise_if_not_exists,
            commit_properties,
            post_commithook_properties,
        )

    def set_table_name(
        self,
        name: str,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Set the name of the table.

        Args:
            name: the name of the table
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table")
            dt.alter.set_table_name("new_table_name")
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "set_table_name", args, commit_properties, post_commithook_properties
            )
        )
        self.table._table.set_table_name(
            name, commit_properties, post_commithook_properties
        )

    def set_table_description(
        self,
        description: str,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Set the description of the table.

        Args:
            description: the description of the table
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.

        Example:
            ```python
            from deltalake import DeltaTable
            dt = DeltaTable("test_table")
            dt.alter.set_table_description("new_table_description")
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "set_table_description",
                args,
                commit_properties,
                post_commithook_properties,
            )
        )
        self.table._table.set_table_description(
            description, commit_properties, post_commithook_properties
        )

    def set_column_metadata(
        self,
        column: str,
        metadata: dict[str, str],
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
    ) -> None:
        """
        Update a field's metadata in a schema. If the metadata key does not exist, the entry is inserted.

        If the column name doesn't exist in the schema - an error is raised.

        Args:
            column: name of the column to update metadata for.
            metadata: the metadata to be added or modified on the column.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "set_column_metadata",
                args,
                commit_properties,
                post_commithook_properties,
            )
        )
        self.table._table.set_column_metadata(
            column, metadata, commit_properties, post_commithook_properties
        )


class TableOptimizer:
    """API for table optimization commands."""

    def __init__(self, table: DeltaTable) -> None:
        self.table = table

    def compact(
        self,
        partition_filters: FilterConjunctionType | None = None,
        target_size: int | None = None,
        max_concurrent_tasks: int | None = None,
        max_spill_size: int | None = None,
        max_temp_directory_size: int | None = None,
        min_commit_interval: int | timedelta | None = None,
        writer_properties: WriterProperties | None = None,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        max_deleted_rows_ratio: float | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> dict[str, Any]:
        """
        Compacts small files to reduce read overhead.

        This operation is eventually idempotent; repeated runs on an unchanged table
        converge to a stable layout, but a rewritten file that lands under the target
        size can still be merged again by a later run.

        Compaction keeps file order within each partition.

        The target size is approximate.

        If this operation runs with any operation other than append, it fails.

        Args:
            partition_filters: partition filters used to match files
            target_size: approximate target file size in bytes.
                            If not provided, this uses ``delta.targetFileSize`` or 100MB.
            max_concurrent_tasks: the maximum number of concurrent tasks to use for
                                    file compaction. Defaults to number of CPUs. More concurrent tasks can make compaction
                                    faster, but will also use more memory.
            max_spill_size: Deprecated, use `session_config=SessionConfig().with_memory_limit(...)`.
                                    The maximum number of bytes allowed in memory before spilling to disk.
            max_temp_directory_size: Deprecated, use `session_config=SessionConfig().with_max_temp_directory_size(...)`.
                                    The maximum disk space for temporary spill files.
            min_commit_interval: minimum interval in seconds or as timedeltas before a new commit is
                                    created. Interval is useful for long running executions. Set to 0 or timedelta(0), if you
                                    want a commit per partition.
            writer_properties: Pass writer properties to the Rust parquet writer.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            max_deleted_rows_ratio: rewrite files when more than this share of their rows is marked
                                    deleted by a deletion vector, even if they are already large. Must be
                                    between 0.0 and 1.0; 1.0 turns this off. Defaults to 0.05, the same as Spark.
            session_config: DataFusion session settings the operation runs with, as a `SessionConfig` or a mapping of
                [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html). They are applied
                on top of the deltalake defaults.

        Returns:
            optimize metrics

        Example:
            Use a timedelta object to specify the seconds, minutes or hours of the interval.
            ```python
            from deltalake import DeltaTable, write_deltalake
            from datetime import timedelta
            import pyarrow as pa

            write_deltalake("tmp", pa.table({"x": [1], "y": [4]}))
            write_deltalake("tmp", pa.table({"x": [2], "y": [5]}), mode="append")

            dt = DeltaTable("tmp")
            time_delta = timedelta(minutes=10)
            dt.optimize.compact(min_commit_interval=time_delta)
            {'numFilesAdded': 1, 'numFilesRemoved': 2, 'filesAdded': ..., 'filesRemoved': ..., 'partitionsOptimized': 1, 'numBatches': 2, 'totalConsideredFiles': 2, 'totalFilesSkipped': 0, 'plannerStrategy': 'preserveLocality', 'preservedStableOrder': True, 'preserveInsertionOrder': True, 'maxBinSpanFiles': 2}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "compact",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        if isinstance(min_commit_interval, timedelta):
            min_commit_interval = int(min_commit_interval.total_seconds())
        session_config = _resolve_session_config(
            session_config,
            max_spill_size=max_spill_size,
            max_temp_directory_size=max_temp_directory_size,
        )

        metrics = self.table._table.compact_optimize(
            _encode_filter_conjunction(partition_filters)
            if partition_filters
            else None,
            target_size,
            max_concurrent_tasks,
            session_config,
            min_commit_interval,
            writer_properties,
            commit_properties,
            post_commithook_properties,
            max_deleted_rows_ratio,
        )
        self.table.update_incremental()
        return json.loads(metrics)

    def z_order(
        self,
        columns: Iterable[str],
        partition_filters: FilterConjunctionType | None = None,
        target_size: int | None = None,
        max_concurrent_tasks: int | None = None,
        max_spill_size: int | None = None,
        max_temp_directory_size: int | None = None,
        min_commit_interval: int | timedelta | None = None,
        writer_properties: WriterProperties | None = None,
        *args: Any,
        commit_properties: CommitProperties | None = None,
        post_commithook_properties: PostCommitHookProperties | None = None,
        max_input_bytes_per_bin: int | None = None,
        session_config: SessionConfig | Mapping[str, SessionConfigValue] | None = None,
    ) -> dict[str, Any]:
        """
        Reorders the data using a Z-order curve to improve data skipping.

        This also performs compaction, so the same parameters as compact() apply.
        Z order rewrites file order.

        Args:
            columns: the columns to use for Z-ordering. There must be at least one column.
            partition_filters: partition filters used to match files
            target_size: approximate target file size in bytes.
                            If not provided, this uses ``delta.targetFileSize`` or 100MB.
            max_concurrent_tasks: the maximum number of concurrent tasks to use for
                                    file compaction. Defaults to number of CPUs. More concurrent tasks can make compaction
                                    faster, but will also use more memory.
            max_spill_size: Deprecated, use `session_config=SessionConfig().with_memory_limit(...)`.
                                    The maximum number of bytes allowed in memory before spilling to disk.
            max_temp_directory_size: Deprecated, use `session_config=SessionConfig().with_max_temp_directory_size(...)`.
                                    The maximum disk space for temporary spill files.
            min_commit_interval: minimum interval in seconds or as timedeltas before a new commit is
                                    created. Interval is useful for long running executions. Set to 0 or timedelta(0), if you
                                    want a commit per partition, or per bin when ``max_input_bytes_per_bin`` is set.
            writer_properties: Pass writer properties to the Rust parquet writer.
            commit_properties: properties of the transaction commit. If None, default values are used.
            post_commithook_properties: properties for the post commit hook. If None, default values are used.
            max_input_bytes_per_bin: if set, Z-order each partition in bins of at most this many input bytes
                                    instead of all at once. Each bin is sorted on its own, so bins can cover
                                    overlapping key ranges. Up to ``max_concurrent_tasks`` bins are sorted at
                                    the same time, so lower it as well if memory is the constraint. Fails if a
                                    single file is larger than this limit. With ``min_commit_interval`` set, earlier
                                    bins of a partition may be committed before a later bin fails, leaving the
                                    partition partly Z-ordered until the next run. A rewritten file can be
                                    larger than this limit, because each bin's output is written to the target
                                    size and sorted data can compress differently. A later run with the same
                                    limit can then fail on that file, including a retry after a bin failed with
                                    ``min_commit_interval`` set, so recovering can require raising the limit.
            session_config: DataFusion session settings the operation runs with, as a `SessionConfig` or a mapping of
                [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html). They are applied
                on top of the deltalake defaults.

        Returns:
            optimize metrics

        Example:
            Use a timedelta object to specify the seconds, minutes or hours of the interval.
            ```python
            from deltalake import DeltaTable, write_deltalake
            from datetime import timedelta
            import pyarrow as pa

            write_deltalake("tmp", pa.table({"x": [1], "y": [4]}))
            write_deltalake("tmp", pa.table({"x": [2], "y": [5]}), mode="append")

            dt = DeltaTable("tmp")
            time_delta = timedelta(minutes=10)
            dt.optimize.z_order(["x"], min_commit_interval=time_delta)
            {'numFilesAdded': 1, 'numFilesRemoved': 2, 'filesAdded': ..., 'filesRemoved': ..., 'partitionsOptimized': 0, 'numBatches': 1, 'totalConsideredFiles': 2, 'totalFilesSkipped': 0, 'plannerStrategy': 'zOrder', 'preservedStableOrder': False, 'preserveInsertionOrder': False, 'maxBinSpanFiles': 2}
            ```
        """
        commit_properties, post_commithook_properties = (
            deprecate_positional_commit_args(
                "z_order",
                args,
                commit_properties,
                post_commithook_properties,
                legacy_order=("post_commithook_properties", "commit_properties"),
            )
        )
        if isinstance(min_commit_interval, timedelta):
            min_commit_interval = int(min_commit_interval.total_seconds())
        session_config = _resolve_session_config(
            session_config,
            max_spill_size=max_spill_size,
            max_temp_directory_size=max_temp_directory_size,
        )

        metrics = self.table._table.z_order_optimize(
            list(columns),
            _encode_filter_conjunction(partition_filters)
            if partition_filters
            else None,
            target_size,
            max_concurrent_tasks,
            session_config,
            min_commit_interval,
            writer_properties,
            commit_properties,
            post_commithook_properties,
            max_input_bytes_per_bin,
        )
        self.table.update_incremental()
        return json.loads(metrics)
