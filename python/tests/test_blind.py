import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from urllib.parse import unquote, urlsplit

import pytest
from arro3.core import Array, DataType, Table
from arro3.io import write_parquet

from deltalake import BlindDeltaTable, DeltaTable, QueryBuilder
from deltalake.exceptions import CommitFailedError, DeltaError, TableNotFoundError
from deltalake.schema import Field, Schema, StructType
from deltalake.transaction import AddAction, Transaction


def _write_add(
    table_path: Path,
    path: str,
    ids: list[int],
    partition_values: dict[str, str | None] | None = None,
) -> AddAction:
    file_path = table_path / path
    file_path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(Table.from_pydict({"id": Array(ids, DataType.int64())}), file_path)
    return AddAction(
        path=path,
        size=file_path.stat().st_size,
        partition_values=partition_values or {},
        modification_time=1_700_000_000_000,
        data_change=True,
        stats=json.dumps({"numRecords": len(ids)}),
    )


def _read_ids(table_path: Path) -> list[int]:
    data = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_path))
        .execute("SELECT id FROM tbl ORDER BY id")
        .read_all()
    )
    return data["id"].to_pylist()


@pytest.mark.parametrize("as_uri", [False, True], ids=["path", "uri"])
def test_open_schema_and_version(tmp_path: Path, as_uri: bool):
    schema = Schema(
        [
            Field("id", "long"),
            Field("details", StructType([Field("name", "string")])),
        ]
    )
    DeltaTable.create(tmp_path, schema)

    table = BlindDeltaTable(
        tmp_path.as_uri() if as_uri else tmp_path, storage_options={}
    )

    assert table.version() == 0
    assert isinstance(table.schema(), Schema)
    assert table.schema() == schema


def test_storage_options_select_local_backend_root(tmp_path: Path):
    table_path = tmp_path / "table"
    schema = Schema([Field("id", "long")])
    DeltaTable.create(table_path, schema)

    table = BlindDeltaTable(
        "fs://localhost/table", storage_options={"opendal.root": str(tmp_path)}
    )

    assert table.schema() == schema
    assert table.version() == 0
    assert table.commit([_write_add(table_path, "part.parquet", [42])]) == 1
    assert DeltaTable(table_path).version() == 1
    assert _read_ids(table_path) == [42]


@pytest.mark.parametrize("path_kind", ["relative", "absolute-uri-path", "file-url"])
def test_commit_path_forms(tmp_path: Path, path_kind: str):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    add = _write_add(tmp_path, "nested/part space%3A.parquet", [42])
    file_uri = (tmp_path / add.path).as_uri()
    # Remove only the escaping added by as_uri(); commit takes literal characters.
    paths = {
        "relative": add.path,
        "absolute-uri-path": unquote(urlsplit(file_uri).path),
        "file-url": unquote(file_uri),
    }
    add = replace(add, path=paths[path_kind])

    version = BlindDeltaTable(tmp_path).commit([add])

    actions = [
        json.loads(line)
        for line in (tmp_path / "_delta_log" / f"{version:020}.json")
        .read_text()
        .splitlines()
    ]
    committed = next(action["add"] for action in actions if "add" in action)
    assert unquote(committed["path"]) == add.path
    assert _read_ids(tmp_path) == [42]


@pytest.mark.parametrize("partition", ["west", None], ids=["value", "null"])
def test_commit_prewritten_partitioned_file(tmp_path: Path, partition: str | None):
    schema = Schema([Field("id", "long"), Field("region", "string")])
    DeltaTable.create(tmp_path, schema, partition_by=["region"])
    table = BlindDeltaTable(tmp_path)
    directory = partition if partition is not None else "__HIVE_DEFAULT_PARTITION__"
    adds = [
        _write_add(
            tmp_path,
            f"region={directory}/part-{value}.parquet",
            [value],
            {"region": partition},
        )
        for value in [10, 20]
    ]

    version = table.commit(adds)

    assert version == 1
    assert table.version() == version
    actions = [
        json.loads(line)
        for line in (tmp_path / "_delta_log" / f"{version:020}.json")
        .read_text()
        .splitlines()
    ]
    committed = {
        action["add"]["path"]: action["add"] for action in actions if "add" in action
    }
    assert set(committed) == {add.path for add in adds}
    for add in adds:
        actual = committed[add.path]
        assert actual["size"] == add.size
        assert actual["partitionValues"] == add.partition_values
        assert actual["modificationTime"] == add.modification_time
        assert actual["dataChange"] is True
        assert json.loads(actual["stats"])["numRecords"] == 1
    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(tmp_path))
        .execute("SELECT id, region FROM tbl ORDER BY id")
        .read_all()
    )
    assert result["id"].to_pylist() == [10, 20]
    assert result["region"].to_pylist() == [partition, partition]


def test_conflict_then_reopen_and_retry(tmp_path: Path):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    winner = BlindDeltaTable(tmp_path)
    stale = BlindDeltaTable(tmp_path)
    first = _write_add(tmp_path, "first.parquet", [1])
    second = _write_add(tmp_path, "second.parquet", [2])
    assert winner.commit([first]) == 1
    winning_commit = (tmp_path / "_delta_log" / f"{1:020}.json").read_bytes()

    with pytest.raises(CommitFailedError):
        stale.commit([second])

    assert stale.version() == 0
    assert (tmp_path / "_delta_log" / f"{1:020}.json").read_bytes() == winning_commit
    assert not (tmp_path / "_delta_log" / f"{2:020}.json").exists()
    assert _read_ids(tmp_path) == [1]

    reopened = BlindDeltaTable(tmp_path)
    assert reopened.commit([second]) == 2
    assert reopened.version() == 2
    assert _read_ids(tmp_path) == [1, 2]


def test_commit_application_transactions(tmp_path: Path):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    table = BlindDeltaTable(tmp_path)
    add = _write_add(tmp_path, "part.parquet", [42])

    version = table.commit(
        [add],
        app_transactions=[Transaction("consumer-a", 42), Transaction("consumer-b", 0)],
    )

    assert version == 1
    assert table.version() == version
    actions = [
        json.loads(line)
        for line in (tmp_path / "_delta_log" / f"{version:020}.json")
        .read_text()
        .splitlines()
    ]
    assert [action["add"]["path"] for action in actions if "add" in action] == [
        add.path
    ]
    transactions = [action["txn"] for action in actions if "txn" in action]
    assert {txn["appId"]: txn["version"] for txn in transactions} == {
        "consumer-a": 42,
        "consumer-b": 0,
    }
    timestamp = next(
        action["commitInfo"]["timestamp"]
        for action in actions
        if "commitInfo" in action
    )
    assert all(txn["lastUpdated"] == timestamp for txn in transactions)
    for handle in [table, BlindDeltaTable(tmp_path)]:
        assert handle.transaction_version("consumer-a") == 42
        assert handle.transaction_version("consumer-b") == 0
        assert handle.transaction_version("unknown-consumer") is None
    assert _read_ids(tmp_path) == [42]


def test_transaction_version_after_conflict_requires_reopen(tmp_path: Path):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    winner = BlindDeltaTable(tmp_path)
    stale = BlindDeltaTable(tmp_path)
    add = _write_add(tmp_path, "part.parquet", [42])
    transactions = [Transaction("consumer", 42)]
    assert winner.commit([add], app_transactions=transactions) == 1
    log_path = tmp_path / "_delta_log" / f"{1:020}.json"
    winning_commit = log_path.read_bytes()

    with pytest.raises(CommitFailedError):
        stale.commit([add], app_transactions=transactions)

    assert stale.version() == 0
    assert stale.transaction_version("consumer") is None
    reopened = BlindDeltaTable(tmp_path)
    assert reopened.transaction_version("consumer") == 42
    assert reopened.version() == 1
    assert log_path.read_bytes() == winning_commit
    assert not (tmp_path / "_delta_log" / f"{2:020}.json").exists()
    assert _read_ids(tmp_path) == [42]


def test_application_transaction_last_updated_is_rejected(tmp_path: Path):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    table = BlindDeltaTable(tmp_path)
    add = _write_add(tmp_path, "part.parquet", [42])

    with pytest.raises(ValueError, match="last_updated"):
        table.commit(
            [add],
            app_transactions=[
                Transaction("consumer-a", 42),
                Transaction("consumer-b", 7, last_updated=1_700_000_000_000),
            ],
        )

    assert table.version() == 0
    assert table.transaction_version("consumer-a") is None
    assert table.transaction_version("consumer-b") is None
    assert not (tmp_path / "_delta_log" / f"{1:020}.json").exists()
    assert (
        table.commit(
            [add],
            app_transactions=[
                Transaction("consumer-a", 42),
                Transaction("consumer-b", 7),
            ],
        )
        == 1
    )
    assert _read_ids(tmp_path) == [42]


def test_missing_table(tmp_path: Path):
    with pytest.raises(TableNotFoundError):
        BlindDeltaTable(tmp_path / "missing")


@pytest.mark.parametrize(
    "changes, error, message",
    [
        pytest.param({"size": "invalid"}, TypeError, None, id="invalid-size"),
        pytest.param(
            {"data_change": False}, ValueError, "data_change=True", id="no-data-change"
        ),
    ],
)
def test_invalid_add_action_does_not_commit(tmp_path: Path, changes, error, message):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    table = BlindDeltaTable(tmp_path)
    add = _write_add(tmp_path, "part.parquet", [1])

    with pytest.raises(error, match=message):
        table.commit([replace(add, **changes)])

    assert table.version() == 0
    assert not (tmp_path / "_delta_log" / f"{1:020}.json").exists()
    assert table.commit([add]) == 1


def test_malformed_statistics_does_not_commit(tmp_path: Path):
    DeltaTable.create(tmp_path, Schema([Field("id", "long")]))
    table = BlindDeltaTable(tmp_path)
    first = _write_add(tmp_path, "first.parquet", [1])
    second = _write_add(tmp_path, "second.parquet", [2])
    log_dir = tmp_path / "_delta_log"
    original_log = {path.name: path.read_bytes() for path in log_dir.glob("*.json")}

    with pytest.raises(DeltaError) as error:
        table.commit([first, replace(second, stats="{not-json")])

    assert not isinstance(error.value, CommitFailedError)
    assert table.version() == 0
    assert {
        path.name: path.read_bytes() for path in log_dir.glob("*.json")
    } == original_log
    assert table.commit([first, second]) == 1
    assert table.version() == 1
    assert _read_ids(tmp_path) == [1, 2]


@pytest.mark.timeout(timeout=20, method="thread")
def test_shared_handle_serializes_commits(tmp_path: Path):
    schema = Schema([Field("id", "long")])
    DeltaTable.create(tmp_path, schema)
    table = BlindDeltaTable(tmp_path)
    adds = [_write_add(tmp_path, f"part-{value}.parquet", [value]) for value in [1, 2]]
    barrier = Barrier(2, timeout=5)

    def commit(add: AddAction) -> int:
        barrier.wait()
        assert table.schema() == schema
        version = table.commit([add])
        assert table.version() >= version
        return version

    with ThreadPoolExecutor(max_workers=2) as executor:
        versions = list(executor.map(commit, adds))

    assert sorted(versions) == [1, 2]
    assert table.version() == 2
    assert _read_ids(tmp_path) == [1, 2]
