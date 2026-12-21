from __future__ import annotations

import os
from typing import TYPE_CHECKING

from deltalake._internal import RawBlindDeltaTable
from deltalake.schema import Schema

if TYPE_CHECKING:
    from deltalake.transaction import AddAction


class BlindDeltaTable:
    """Append prewritten files without materializing the table's active-file list.

    This limited handle supports schema/version access and append commits.
    Open a new handle to observe commits made by other writers.

    Operations on the same handle are serialized: schema and version access
    wait for an ongoing commit. Waiting releases the Python GIL.
    """

    def __init__(
        self,
        table_uri: str | os.PathLike[str],
        *,
        storage_options: dict[str, str] | None = None,
        max_commit_retries: int | None = None,
    ) -> None:
        """Open an existing Delta table.

        Parameters
        ----------
        table_uri : str or os.PathLike[str]
            Table location.
        storage_options : dict[str, str], optional
            Options for the storage backend.
        max_commit_retries : int, optional
            Retries after the initial commit attempt for retryable I/O errors.
            Applies to every commit on this handle. Defaults to 14 (15 total
            attempts); 0 disables retries. Version conflicts return immediately.
            Storage-client retries are configured separately.

        Raises
        ------
        TableNotFoundError
            No Delta table exists at the location.
        """
        self._table = RawBlindDeltaTable(
            os.fspath(table_uri),
            storage_options=storage_options,
            max_commit_retries=max_commit_retries,
        )

    def schema(self) -> Schema:
        """Return the schema of this handle's current snapshot."""
        return self._table.schema()

    def version(self) -> int:
        """Return the version of this handle's current snapshot."""
        return self._table.version()

    def commit(self, add_actions: list[AddAction]) -> int:
        """Append already-written Parquet files in one atomic Delta commit.

        Parameters
        ----------
        add_actions : list[AddAction]
            Files with table-relative paths and accurate sizes, partition values
            and statistics. Each action must have ``data_change=True``. Their
            contents must satisfy the table's schema and protocol; this method
            does not read the files to validate them.

        Returns
        -------
        int
            Committed version. This handle advances to that version.

        Raises
        ------
        ValueError
            An action has ``data_change=False``.
        CommitFailedError
            A competing commit invalidated this snapshot. Reopen the table and
            reconsider the append against its current schema before retrying.

        Notes
        -----
        Currently only ``numRecords`` is retained from ``AddAction.stats``.
        ``max_commit_retries`` controls retryable I/O errors; commit conflicts
        return immediately.
        Repeated calls do not deduplicate files. Other errors can occur after
        log publication; reconcile the commit outcome before retrying.
        """
        return self._table.commit(add_actions)
