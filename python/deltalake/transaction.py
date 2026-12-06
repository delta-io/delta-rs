from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from deltalake import Schema
from deltalake._internal import DeletionVectorDescriptor as DeletionVectorDescriptor
from deltalake._internal import RemoveAction as RemoveAction
from deltalake._internal import Transaction as Transaction
from deltalake._internal import (
    create_table_with_add_actions as _create_table_with_add_actions,
)
from deltalake._util import deprecate_positional_commit_args


@dataclass
class AddAction:
    """Register a data file that is already at the table location.

    Parameters
    ----------
    path
        Path of the data file.
    size
        Data file size in bytes.
    partition_values
        Partition column names and their values, if the table is partitioned.
    modification_time
        File modification time in milliseconds since the Unix epoch.
    data_change
        Whether the action changes the logical contents of the table.
    stats
        Per-file statistics as JSON. Include the physical row count in
        `numRecords` when supplying a deletion vector.
    deletion_vector
        Optional descriptor for a deletion vector supplied by the caller.
    """

    path: str
    size: int
    partition_values: Mapping[str, str | None]
    modification_time: int
    data_change: bool
    stats: str
    deletion_vector: DeletionVectorDescriptor | None = None


@dataclass(init=True)
class PostCommitHookProperties:
    """The post commit hook properties, only required for advanced usecases where you need to control this."""

    def __init__(
        self,
        create_checkpoint: bool = True,
        cleanup_expired_logs: bool | None = None,
    ) -> None:
        """Checkpoints are by default created based on the delta.checkpointInterval config setting.
        cleanup_expired_logs can be set to override the delta.enableExpiredLogCleanup, otherwise the
        config setting will be used to decide whether to clean up logs automatically by taking also
        the delta.logRetentionDuration into account.

        Args:
            create_checkpoint (bool, optional): to create checkpoints based on checkpoint interval. Defaults to True.
            cleanup_expired_logs (Optional[bool], optional): to clean up logs based on interval. Defaults to None.
        """
        self.create_checkpoint = create_checkpoint
        self.cleanup_expired_logs = cleanup_expired_logs


@dataclass(init=True)
class CommitProperties:
    """The commit properties. Controls the behaviour of the commit."""

    def __init__(
        self,
        custom_metadata: dict[str, Any] | None = None,
        max_commit_retries: int | None = None,
        app_transactions: list[Transaction] | None = None,
    ) -> None:
        """Custom metadata to be stored in the commit. Controls the number of retries for the commit.

        Args:
            custom_metadata: custom metadata that will be added to the transaction
                commit. Top level keys must be strings and values must be JSON
                serializable. Values such as NaN and Infinity are rejected.
                Reserved commit info keys have stricter requirements:
                "operationParameters" must be a JSON object; "readVersion" must
                be an integer greater than or equal to zero, not a float;
                "userId", "userName", and "userMetadata" must be strings;
                "isolationLevel" must be one of "Serializable",
                "WriteSerializable", or "SnapshotIsolation"; "isBlindAppend"
                must be a boolean. The generated keys "timestamp", "operation",
                and "engineInfo" cannot be set through custom metadata. Callers
                may set "clientVersion", and it is preserved when provided.
            max_commit_retries: maximum number of times to retry the transaction commit.
        """
        self.custom_metadata = custom_metadata
        self.max_commit_retries = max_commit_retries
        self.app_transactions = app_transactions


def create_table_with_add_actions(
    table_uri: str,
    schema: Schema,
    add_actions: list[AddAction],
    mode: Literal["error", "append", "overwrite", "ignore"] = "error",
    partition_by: list[str] | str | None = None,
    name: str | None = None,
    description: str | None = None,
    configuration: Mapping[str, str | None] | None = None,
    storage_options: dict[str, str] | None = None,
    *args: Any,
    commit_properties: CommitProperties | None = None,
    post_commithook_properties: PostCommitHookProperties | None = None,
) -> None:
    commit_properties, post_commithook_properties = deprecate_positional_commit_args(
        "create_table_with_add_actions",
        args,
        commit_properties,
        post_commithook_properties,
    )
    if isinstance(partition_by, str):
        partition_by = [partition_by]
    _create_table_with_add_actions(
        table_uri=table_uri,
        schema=schema,
        add_actions=add_actions,
        mode=mode,
        partition_by=partition_by or [],
        name=name,
        description=description,
        configuration=configuration,
        storage_options=storage_options,
        commit_properties=commit_properties,
        post_commithook_properties=post_commithook_properties,
    )
