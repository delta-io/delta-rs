import pathlib
from typing import Callable

import pytest
from arro3.core import Array, DataType, Field, Table

from deltalake import DeltaTable, QueryBuilder, SessionConfig, write_deltalake
from deltalake.exceptions import DeltaError
from deltalake.session import _resolve_session_config

BOGUS_KEY = "datafusion.execution.bogus_option"


def _table(ids: list[int]) -> Table:
    return Table(
        {"id": Array(ids, type=Field("id", DataType.int64(), nullable=True))},
    )


def test_session_config_is_immutable():
    base = SessionConfig({"datafusion.execution.batch_size": 10})
    changed = base.with_target_partitions(1).with_memory_limit(1024)

    assert base.options == {"datafusion.execution.batch_size": "10"}
    assert base.memory_limit is None
    assert changed.options == {
        "datafusion.execution.batch_size": "10",
        "datafusion.execution.target_partitions": "1",
    }
    assert changed.memory_limit == 1024


def test_session_config_encodes_values():
    config = (
        SessionConfig()
        .with_batch_size(4096)
        .with_round_robin_repartition(False)
        .set("datafusion.execution.time_zone", "UTC")
        .with_max_temp_directory_size(2048)
    )

    assert config.options == {
        "datafusion.execution.batch_size": "4096",
        "datafusion.optimizer.enable_round_robin_repartition": "false",
        "datafusion.execution.time_zone": "UTC",
    }
    assert config.max_temp_directory_size == 2048


def test_session_config_rejects_unsupported_value():
    with pytest.raises(TypeError, match="batch_size"):
        SessionConfig().set("datafusion.execution.batch_size", None)  # type: ignore[arg-type]


def test_resolve_session_config_accepts_mapping():
    assert _resolve_session_config(None) is None
    assert _resolve_session_config(
        {"datafusion.execution.batch_size": 7}
    ) == SessionConfig().with_batch_size(7)


def test_resolve_session_config_merges_deprecated_arguments():
    config = SessionConfig().with_batch_size(7).with_memory_limit(1024)

    with pytest.warns(DeprecationWarning, match="max_temp_directory_size"):
        resolved = _resolve_session_config(config, max_temp_directory_size=2048)

    assert resolved == config.with_max_temp_directory_size(2048)

    with pytest.warns(DeprecationWarning, match="max_spill_size"):
        resolved = _resolve_session_config(None, max_spill_size=1024)

    assert resolved == SessionConfig().with_memory_limit(1024)


def test_resolve_session_config_rejects_conflicting_deprecated_arguments():
    with (
        pytest.warns(DeprecationWarning),
        pytest.raises(ValueError, match="max_spill_size"),
    ):
        _resolve_session_config(
            SessionConfig().with_memory_limit(1024), max_spill_size=2048
        )

    with (
        pytest.warns(DeprecationWarning),
        pytest.raises(ValueError, match="max_temp_directory_size"),
    ):
        _resolve_session_config(
            SessionConfig().with_max_temp_directory_size(1024),
            max_temp_directory_size=2048,
        )


def test_query_builder_accepts_session_config():
    qb = QueryBuilder(
        SessionConfig()
        .set("datafusion.catalog.information_schema", True)
        .with_batch_size(7)
    )
    result = qb.execute(
        "select value from information_schema.df_settings "
        "where name = 'datafusion.execution.batch_size'"
    ).read_all()

    assert result["value"].to_pylist() == ["7"]


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param(
            lambda dt, config: write_deltalake(
                dt, _table([4]), mode="append", session_config=config
            ),
            id="write",
        ),
        pytest.param(
            lambda dt, config: write_deltalake(
                dt.table_uri, _table([4]), mode="append", session_config=config
            ),
            id="write_uri",
        ),
        pytest.param(
            lambda dt, config: dt.delete("id = 1", session_config=config), id="delete"
        ),
        pytest.param(
            lambda dt, config: dt.update({"id": "id + 1"}, session_config=config),
            id="update",
        ),
        pytest.param(
            lambda dt, config: (
                dt.merge(
                    _table([1]),
                    "t.id = s.id",
                    source_alias="s",
                    target_alias="t",
                    session_config=config,
                )
                .when_matched_delete()
                .execute()
            ),
            id="merge",
        ),
        pytest.param(
            lambda dt, config: dt.optimize.compact(session_config=config), id="compact"
        ),
        pytest.param(
            lambda dt, config: dt.optimize.z_order(["id"], session_config=config),
            id="z_order",
        ),
        pytest.param(
            lambda dt, config: dt.alter.add_constraint(
                {"id_positive": "id > 0"}, session_config=config
            ),
            id="add_constraint",
        ),
        pytest.param(
            lambda dt, config: dt.scan(session_config=config).read_all(), id="scan"
        ),
        pytest.param(
            lambda dt, config: dt.load_cdf(session_config=config).read_all(),
            id="load_cdf",
        ),
    ],
)
def test_operations_reject_unknown_session_setting(
    tmp_path: pathlib.Path,
    operation: Callable[[DeltaTable, dict[str, str]], object],
):
    write_deltalake(
        tmp_path,
        _table([1, 2, 3]),
        configuration={"delta.enableChangeDataFeed": "true"},
    )
    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError, match=BOGUS_KEY):
        operation(dt, {BOGUS_KEY: "1"})

    assert dt.version() == 0


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param(
            lambda dt, config: write_deltalake(
                dt,
                _table([1]),
                mode="overwrite",
                predicate="id = 1",
                session_config=config,
            ),
            id="write",
        ),
        pytest.param(
            lambda dt, config: dt.delete("id % 2 = 0", session_config=config),
            id="delete",
        ),
        pytest.param(
            lambda dt, config: dt.update(
                {"id": "id + 1"}, predicate="id % 2 = 0", session_config=config
            ),
            id="update",
        ),
        pytest.param(
            lambda dt, config: (
                dt.merge(
                    _table(list(range(5000))),
                    "t.id = s.id",
                    source_alias="s",
                    target_alias="t",
                    session_config=config,
                )
                .when_matched_update_all()
                .execute()
            ),
            id="merge",
        ),
        pytest.param(
            lambda dt, config: dt.optimize.z_order(["id"], session_config=config),
            id="z_order",
        ),
    ],
)
def test_operations_run_with_session_memory_limit(
    tmp_path: pathlib.Path,
    operation: Callable[[DeltaTable, SessionConfig], object],
):
    write_deltalake(tmp_path, _table(list(range(50_000))))
    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError, match="Resources exhausted|Not enough memory"):
        operation(dt, SessionConfig().with_memory_limit(1))

    assert dt.version() == 0


def test_scan_applies_session_config(tmp_path: pathlib.Path):
    write_deltalake(tmp_path, _table(list(range(10))))
    dt = DeltaTable(tmp_path)

    batches = list(dt.scan(session_config=SessionConfig().with_batch_size(2)))

    assert sum(batch.num_rows for batch in batches) == 10
    assert max(batch.num_rows for batch in batches) == 2


def test_load_cdf_applies_session_config(tmp_path: pathlib.Path):
    write_deltalake(
        tmp_path,
        _table(list(range(10))),
        configuration={"delta.enableChangeDataFeed": "true"},
    )
    dt = DeltaTable(tmp_path)

    batches = list(dt.load_cdf(session_config=SessionConfig().with_batch_size(2)))

    assert sum(batch.num_rows for batch in batches) == 10
    assert max(batch.num_rows for batch in batches) == 2


def test_merge_rejects_deprecated_argument_set_in_session_config(
    tmp_path: pathlib.Path,
):
    write_deltalake(tmp_path, _table([1, 2, 3]))
    dt = DeltaTable(tmp_path)

    with (
        pytest.warns(DeprecationWarning, match="max_spill_size"),
        pytest.raises(ValueError, match="max_spill_size"),
    ):
        dt.merge(
            _table([1]),
            "t.id = s.id",
            source_alias="s",
            target_alias="t",
            max_spill_size=1024,
            session_config=SessionConfig().with_memory_limit(2048),
        )
