from __future__ import annotations

import os
from typing import TYPE_CHECKING

from deltalake._internal import RawBlindDeltaTable
from deltalake.schema import Schema

if TYPE_CHECKING:
    from deltalake.transaction import AddAction


class BlindDeltaTable:
    """Append prewritten files without loading the table's active-file list.

    Calls on one handle are serialized, releasing the GIL while waiting.
    Reopen to observe other writers' commits.
    """

    def __init__(
        self,
        table_uri: str | os.PathLike[str],
        *,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        """Open a Delta table; raises ``TableNotFoundError`` if absent.

        Parameters
        ----------
        table_uri : str or os.PathLike[str]
            Table location.
        storage_options : dict[str, str], optional
            Options for the storage backend.
        """
        self._table = RawBlindDeltaTable(
            os.fspath(table_uri), storage_options=storage_options
        )

    def schema(self) -> Schema:
        """Return the current snapshot's schema."""
        return self._table.schema()

    def version(self) -> int:
        """Return the current snapshot's version."""
        return self._table.version()

    def commit(self, add_actions: list[AddAction]) -> int:
        """Atomically append prewritten Parquet files.

        Parameters
        ----------
        add_actions : list[AddAction]
            Files with accurate metadata and ``data_change=True``. ``path`` may be
            relative to the table root, an absolute URI path, or a URL. Supply
            literal path characters; URI encoding is applied on commit.
            Files must match the table schema and protocol; contents are not read.

        Returns
        -------
        int
            Committed version; also updates this handle.

        Raises
        ------
        CommitFailedError
            The commit version already exists. If an earlier attempt hit a transient
            storage error, it may have been published: check the log at the
            reported version for these paths before appending them again.

        Notes
        -----
        Statistics follow the kernel schema; decoding errors raise ``DeltaError``
        before publication. Retryable I/O allows 15 attempts; conflicts fail
        immediately. Commits are not deduplicated. Errors can occur after
        publication, and retrying a published batch can duplicate data.
        Check the transaction log to verify the commit outcome before retrying.
        """
        return self._table.commit(add_actions)
