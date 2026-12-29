from __future__ import annotations

import warnings
from collections.abc import Mapping
from typing import Union

SessionConfigValue = Union[str, int, float, bool]


def _encode_value(key: str, value: SessionConfigValue) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    raise TypeError(
        f"session config value for '{key}' must be a str, int, float or bool, "
        f"got {type(value).__name__}"
    )


class SessionConfig:
    """Configuration of the DataFusion session an operation runs in.

    The settings are applied on top of the defaults deltalake tunes for Delta
    tables. A `SessionConfig` is immutable: every method returns a new config.

    Example:
        ```python
        from deltalake import SessionConfig, write_deltalake

        config = (
            SessionConfig()
            .with_target_partitions(1)
            .with_memory_limit(2 * 1024**3)
            .set("datafusion.execution.batch_size", 4096)
        )
        write_deltalake("tmp/my_table", data, session_config=config)
        ```

    Args:
        options: [DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html)
            keyed by their dotted name. Unknown names raise an error when the
            config is used.
    """

    __slots__ = ("_max_temp_directory_size", "_memory_limit", "_options")

    def __init__(self, options: Mapping[str, SessionConfigValue] | None = None) -> None:
        self._options: dict[str, str] = {}
        self._memory_limit: int | None = None
        self._max_temp_directory_size: int | None = None
        for key, value in (options or {}).items():
            if not isinstance(key, str):
                raise TypeError(
                    f"session config keys must be str, got {type(key).__name__}"
                )
            self._options[key] = _encode_value(key, value)

    def _copy(self) -> SessionConfig:
        new = SessionConfig()
        new._options = dict(self._options)
        new._memory_limit = self._memory_limit
        new._max_temp_directory_size = self._max_temp_directory_size
        return new

    @property
    def options(self) -> dict[str, str]:
        """The DataFusion configuration settings of this config."""
        return dict(self._options)

    @property
    def memory_limit(self) -> int | None:
        """The memory limit in bytes, or None for no limit."""
        return self._memory_limit

    @property
    def max_temp_directory_size(self) -> int | None:
        """The disk space limit for spill files in bytes, or None for DataFusion's default."""
        return self._max_temp_directory_size

    def set(self, key: str, value: SessionConfigValue) -> SessionConfig:
        """Set a [DataFusion configuration setting](https://datafusion.apache.org/user-guide/configs.html)
        by its dotted name, for example `datafusion.execution.batch_size`."""
        if not isinstance(key, str):
            raise TypeError(
                f"session config keys must be str, got {type(key).__name__}"
            )
        new = self._copy()
        new._options[key] = _encode_value(key, value)
        return new

    def with_target_partitions(self, target_partitions: int) -> SessionConfig:
        """Set the number of partitions DataFusion executes the operation with.

        Defaults to the number of CPU cores. With `1`, the plan has no
        repartitioning, which keeps the row order of the input and lowers
        memory use, at the cost of parallelism.
        """
        return self.set("datafusion.execution.target_partitions", target_partitions)

    def with_batch_size(self, batch_size: int) -> SessionConfig:
        """Set the number of rows of the record batches DataFusion produces."""
        return self.set("datafusion.execution.batch_size", batch_size)

    def with_round_robin_repartition(self, enabled: bool) -> SessionConfig:
        """Enable or disable the round robin repartitioning DataFusion adds to
        increase parallelism. Enabled by default."""
        return self.set("datafusion.optimizer.enable_round_robin_repartition", enabled)

    def with_memory_limit(self, max_bytes: int) -> SessionConfig:
        """Limit the memory the operation may use to `max_bytes`. Once the
        limit is reached, operators that support it spill to disk.

        Without a limit, memory use is unbounded.
        """
        new = self._copy()
        new._memory_limit = max_bytes
        return new

    def with_max_temp_directory_size(self, max_bytes: int) -> SessionConfig:
        """Limit the disk space used for temporary spill files to `max_bytes`."""
        new = self._copy()
        new._max_temp_directory_size = max_bytes
        return new

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SessionConfig):
            return NotImplemented
        return (
            self._options == other._options
            and self._memory_limit == other._memory_limit
            and self._max_temp_directory_size == other._max_temp_directory_size
        )

    def __hash__(self) -> int:
        return hash(
            (
                tuple(sorted(self._options.items())),
                self._memory_limit,
                self._max_temp_directory_size,
            )
        )

    def __repr__(self) -> str:
        return (
            f"SessionConfig(options={self._options!r}, "
            f"memory_limit={self._memory_limit!r}, "
            f"max_temp_directory_size={self._max_temp_directory_size!r})"
        )


def _resolve_session_config(
    session_config: SessionConfig | Mapping[str, SessionConfigValue] | None,
    *,
    max_spill_size: int | None = None,
    max_temp_directory_size: int | None = None,
) -> SessionConfig | None:
    """Normalize the `session_config` argument of an operation, folding the
    deprecated `max_spill_size` and `max_temp_directory_size` arguments into it."""
    config: SessionConfig | None
    if session_config is None or isinstance(session_config, SessionConfig):
        config = session_config
    elif isinstance(session_config, Mapping):
        config = SessionConfig(session_config)
    else:
        raise TypeError(
            "session_config must be a SessionConfig or a mapping of DataFusion "
            f"settings, got {type(session_config).__name__}"
        )

    if max_spill_size is not None:
        _warn_deprecated_argument("max_spill_size", "with_memory_limit")
        if config is not None and config.memory_limit is not None:
            raise ValueError(
                "`max_spill_size` is deprecated and conflicts with the memory "
                "limit of `session_config`; set only the latter"
            )
        config = (config or SessionConfig()).with_memory_limit(max_spill_size)

    if max_temp_directory_size is not None:
        _warn_deprecated_argument(
            "max_temp_directory_size", "with_max_temp_directory_size"
        )
        if config is not None and config.max_temp_directory_size is not None:
            raise ValueError(
                "`max_temp_directory_size` is deprecated and conflicts with the "
                "max temp directory size of `session_config`; set only the latter"
            )
        config = (config or SessionConfig()).with_max_temp_directory_size(
            max_temp_directory_size
        )

    return config


def _warn_deprecated_argument(name: str, replacement: str) -> None:
    warnings.warn(
        f"`{name}` is deprecated and will be removed in a future release; "
        f"pass `session_config=SessionConfig().{replacement}(...)` instead",
        DeprecationWarning,
        stacklevel=4,
    )
