"""Write-path tests against an existing column-mapped Delta table.

Most of these round-trips run against the
Spark-written, name-mode, string-partitioned fixture copied into a temp dir. They cover
append/overwrite/delete/merge under the logical schema (the data is stored under physical
``col-<uuid>`` names on disk) and schema evolution in writes and merges.
"""

import pathlib

import pytest
from arro3.core import Array, DataType, Table
from arro3.core import Field as ArrowField

from deltalake import DeltaTable, Field, TableFeatures, write_deltalake
from deltalake.exceptions import DeltaError
from deltalake.query import QueryBuilder


def _column_mapping_table(tmp_path: pathlib.Path) -> str:
    """Copy the Spark-written, name-mode, string-partitioned column-mapped fixture to a writable
    temp dir. delta-rs cannot create column-mapped tables yet, so the write round-trips below run
    against an existing one."""
    import shutil

    dst = tmp_path / "table_with_column_mapping"
    shutil.copytree("../crates/test/tests/data/table_with_column_mapping", dst)
    return str(dst)


def _cm_data(companies: list[str], names: list[str]) -> Table:
    """Build a logical-schema arro3 table matching the fixture's two string columns."""
    return Table(
        {
            "Company Very Short": Array(
                companies,
                ArrowField("Company Very Short", type=DataType.string(), nullable=True),
            ),
            "Super Name": Array(
                names, ArrowField("Super Name", type=DataType.string(), nullable=True)
            ),
        }
    )


def _cm_read(
    table_uri: str,
    order_by: str,
    columns: str = '"Company Very Short", "Super Name"',
) -> list[dict]:
    """Read `columns`, by default the fixture's two logical columns, back via QueryBuilder as a
    list of row dicts."""
    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute(f"select {columns} from tbl order by {order_by}")
        .read_all()
    )
    return result.to_struct_array().to_pylist()


def test_column_mapping_append_roundtrip(tmp_path: pathlib.Path):
    """Append to an existing column-mapped table and read it back via QueryBuilder under the
    logical schema (the data is written under physical names on disk)."""
    table_uri = _column_mapping_table(tmp_path)
    write_deltalake(table_uri, _cm_data(["BMS"], ["New Customer"]), mode="append")

    assert _cm_read(table_uri, '"Company Very Short", "Super Name"') == [
        {"Company Very Short": "BME", "Super Name": "Timothy Lamb"},
        {"Company Very Short": "BMS", "Super Name": "Anthony Johnson"},
        {"Company Very Short": "BMS", "Super Name": "Mr. Daniel Ferguson MD"},
        {"Company Very Short": "BMS", "Super Name": "Nathan Bennett"},
        {"Company Very Short": "BMS", "Super Name": "New Customer"},
        {"Company Very Short": "BMS", "Super Name": "Stephanie Mcgrath"},
    ]


def test_column_mapping_overwrite_roundtrip(tmp_path: pathlib.Path):
    """Overwrite a column-mapped table and read the replacement data back via QueryBuilder."""
    table_uri = _column_mapping_table(tmp_path)
    write_deltalake(
        table_uri, _cm_data(["BMS", "BME"], ["Solo", "Duo"]), mode="overwrite"
    )

    assert _cm_read(table_uri, '"Company Very Short"') == [
        {"Company Very Short": "BME", "Super Name": "Duo"},
        {"Company Very Short": "BMS", "Super Name": "Solo"},
    ]


def test_column_mapping_delete_roundtrip(tmp_path: pathlib.Path):
    """Delete from a column-mapped table and read the survivors back via QueryBuilder."""
    table_uri = _column_mapping_table(tmp_path)
    DeltaTable(table_uri).delete("\"Super Name\" = 'Timothy Lamb'")

    assert _cm_read(table_uri, '"Super Name"') == [
        {"Company Very Short": "BMS", "Super Name": "Anthony Johnson"},
        {"Company Very Short": "BMS", "Super Name": "Mr. Daniel Ferguson MD"},
        {"Company Very Short": "BMS", "Super Name": "Nathan Bennett"},
        {"Company Very Short": "BMS", "Super Name": "Stephanie Mcgrath"},
    ]


def test_column_mapping_merge_roundtrip(tmp_path: pathlib.Path):
    """Merge a not-matched row into a column-mapped table and read it back via QueryBuilder."""
    table_uri = _column_mapping_table(tmp_path)
    (
        DeltaTable(table_uri)
        .merge(
            source=_cm_data(["BMS"], ["Merged Row"]),
            predicate='t."Super Name" = s."Super Name"',
            source_alias="s",
            target_alias="t",
        )
        .when_not_matched_insert_all()
        .execute()
    )

    assert _cm_read(table_uri, '"Company Very Short", "Super Name"') == [
        {"Company Very Short": "BME", "Super Name": "Timothy Lamb"},
        {"Company Very Short": "BMS", "Super Name": "Anthony Johnson"},
        {"Company Very Short": "BMS", "Super Name": "Merged Row"},
        {"Company Very Short": "BMS", "Super Name": "Mr. Daniel Ferguson MD"},
        {"Company Very Short": "BMS", "Super Name": "Nathan Bennett"},
        {"Company Very Short": "BMS", "Super Name": "Stephanie Mcgrath"},
    ]


def test_column_mapping_add_columns(tmp_path: pathlib.Path):
    """Add a column to a column-mapped table: the existing rows read it back as null and a later
    append can write it."""
    table_uri = _column_mapping_table(tmp_path)
    DeltaTable(table_uri).alter.add_columns([Field("new_col", "integer")])

    configuration = DeltaTable(table_uri).metadata().configuration
    assert configuration["delta.columnMapping.maxColumnId"] == "3"

    data = Table(
        {
            "Company Very Short": Array(
                ["BMS"],
                ArrowField("Company Very Short", type=DataType.string(), nullable=True),
            ),
            "Super Name": Array(
                ["New Customer"],
                ArrowField("Super Name", type=DataType.string(), nullable=True),
            ),
            "new_col": Array(
                [1], ArrowField("new_col", type=DataType.int32(), nullable=True)
            ),
        }
    )
    write_deltalake(table_uri, data, mode="append")

    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute('select "Super Name", new_col from tbl order by "Super Name"')
        .read_all()
    )
    assert result.to_struct_array().to_pylist() == [
        {"Super Name": "Anthony Johnson", "new_col": None},
        {"Super Name": "Mr. Daniel Ferguson MD", "new_col": None},
        {"Super Name": "Nathan Bennett", "new_col": None},
        {"Super Name": "New Customer", "new_col": 1},
        {"Super Name": "Stephanie Mcgrath", "new_col": None},
        {"Super Name": "Timothy Lamb", "new_col": None},
    ]


def test_column_mapping_write_schema_merge(tmp_path: pathlib.Path):
    """A schema merge adds the new column: the existing rows read it back as null."""
    table_uri = _column_mapping_table(tmp_path)
    evolving = Table(
        {
            "Company Very Short": Array(
                ["BMS"],
                ArrowField("Company Very Short", type=DataType.string(), nullable=True),
            ),
            "Super Name": Array(
                ["New Customer"],
                ArrowField("Super Name", type=DataType.string(), nullable=True),
            ),
            "extra": Array(
                [1], ArrowField("extra", type=DataType.int32(), nullable=True)
            ),
        }
    )
    write_deltalake(table_uri, evolving, mode="append", schema_mode="merge")

    assert _cm_read(table_uri, '"Super Name"', '"Super Name", extra') == [
        {"Super Name": "Anthony Johnson", "extra": None},
        {"Super Name": "Mr. Daniel Ferguson MD", "extra": None},
        {"Super Name": "Nathan Bennett", "extra": None},
        {"Super Name": "New Customer", "extra": 1},
        {"Super Name": "Stephanie Mcgrath", "extra": None},
        {"Super Name": "Timothy Lamb", "extra": None},
    ]


@pytest.mark.parametrize("partition_by", [None, ["Super Name"]])
def test_column_mapping_write_schema_overwrite(
    tmp_path: pathlib.Path, partition_by: list[str] | None
):
    """A schema overwrite with the same columns keeps their ids and physical names, also when
    it changes the partitioning."""
    table_uri = _column_mapping_table(tmp_path)
    schema = DeltaTable(table_uri).schema()

    write_deltalake(
        table_uri,
        _cm_data(["BMS"], ["New Customer"]),
        mode="overwrite",
        schema_mode="overwrite",
        partition_by=partition_by,
    )

    table = DeltaTable(table_uri)
    assert table.schema() == schema
    if partition_by is not None:
        assert table.metadata().partition_columns == partition_by
    assert _cm_read(table_uri, '"Super Name"') == [
        {"Company Very Short": "BMS", "Super Name": "New Customer"},
    ]


def test_column_mapping_merge_schema_evolution(tmp_path: pathlib.Path):
    """A merge with schema evolution adds the new column: the existing rows read it back as
    null."""
    table_uri = _column_mapping_table(tmp_path)
    source = Table(
        {
            "Company Very Short": Array(
                ["BMS"],
                ArrowField("Company Very Short", type=DataType.string(), nullable=True),
            ),
            "Super Name": Array(
                ["Merged Row"],
                ArrowField("Super Name", type=DataType.string(), nullable=True),
            ),
            "extra": Array(
                [1], ArrowField("extra", type=DataType.int32(), nullable=True)
            ),
        }
    )
    (
        DeltaTable(table_uri)
        .merge(
            source=source,
            predicate='t."Super Name" = s."Super Name"',
            source_alias="s",
            target_alias="t",
            merge_schema=True,
        )
        .when_not_matched_insert_all()
        .execute()
    )

    assert _cm_read(table_uri, '"Super Name"', '"Super Name", extra') == [
        {"Super Name": "Anthony Johnson", "extra": None},
        {"Super Name": "Merged Row", "extra": 1},
        {"Super Name": "Mr. Daniel Ferguson MD", "extra": None},
        {"Super Name": "Nathan Bennett", "extra": None},
        {"Super Name": "Stephanie Mcgrath", "extra": None},
        {"Super Name": "Timothy Lamb", "extra": None},
    ]


def _new_column_mapping_table(tmp_path: pathlib.Path, configuration=None) -> str:
    table_uri = str(tmp_path / "new_column_mapping")
    write_deltalake(
        table_uri,
        _cm_data(["BME", "BMS"], ["Timothy Lamb", "Nathan Bennett"]),
        configuration={"delta.columnMapping.mode": "name", **(configuration or {})},
    )
    return table_uri


def test_create_overwrite_with_column_mapped_schema(tmp_path: pathlib.Path):
    """Overwriting a table with the schema read from a column-mapped table keeps the column ids
    and physical names when column mapping stays enabled."""
    table_uri = _new_column_mapping_table(tmp_path)
    schema = DeltaTable(table_uri).schema()

    table = DeltaTable.create(
        table_uri,
        schema=schema,
        mode="overwrite",
        configuration={"delta.columnMapping.mode": "name"},
    )

    assert table.schema() == schema
    assert table.metadata().configuration["delta.columnMapping.maxColumnId"] == "2"

    write_deltalake(table_uri, _cm_data(["BMS"], ["New Customer"]), mode="append")
    assert _cm_read(table_uri, '"Super Name"') == [
        {"Company Very Short": "BMS", "Super Name": "New Customer"},
    ]


def _assert_column_mapping_feature(table_uri: str) -> None:
    protocol = DeltaTable(table_uri).protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (3, 7)
    assert protocol.reader_features is not None
    assert protocol.writer_features is not None
    assert "columnMapping" in protocol.reader_features
    assert "columnMapping" in protocol.writer_features


@pytest.mark.parametrize(
    "enable_deletion_vectors",
    [
        lambda dt: dt.alter.set_table_properties(
            {"delta.enableDeletionVectors": "true"}
        ),
        lambda dt: dt.alter.add_feature(
            TableFeatures.DeletionVectors, allow_protocol_versions_increase=True
        ),
    ],
    ids=["set_table_properties", "add_feature"],
)
def test_column_mapping_kept_when_upgrading_to_table_features(
    tmp_path: pathlib.Path, enable_deletion_vectors
):
    table_uri = _new_column_mapping_table(tmp_path)

    enable_deletion_vectors(DeltaTable(table_uri))
    write_deltalake(table_uri, _cm_data(["BMT"], ["New Customer"]), mode="append")

    assert _cm_read(table_uri, '"Super Name"') == [
        {"Company Very Short": "BMS", "Super Name": "Nathan Bennett"},
        {"Company Very Short": "BMT", "Super Name": "New Customer"},
        {"Company Very Short": "BME", "Super Name": "Timothy Lamb"},
    ]
    _assert_column_mapping_feature(table_uri)


def test_create_column_mapping_table_with_deletion_vectors(tmp_path: pathlib.Path):
    table_uri = _new_column_mapping_table(
        tmp_path, {"delta.enableDeletionVectors": "true"}
    )

    assert _cm_read(table_uri, '"Super Name"') == [
        {"Company Very Short": "BMS", "Super Name": "Nathan Bennett"},
        {"Company Very Short": "BME", "Super Name": "Timothy Lamb"},
    ]
    _assert_column_mapping_feature(table_uri)
    assert "deletionVectors" in DeltaTable(table_uri).protocol().reader_features


def test_column_mapping_protocol_unchanged_without_table_features(
    tmp_path: pathlib.Path,
):
    table_uri = _new_column_mapping_table(tmp_path)

    DeltaTable(table_uri).alter.set_table_properties(
        {
            "delta.enableChangeDataFeed": "true",
            "delta.logRetentionDuration": "interval 2 days",
        }
    )

    protocol = DeltaTable(table_uri).protocol()
    assert (
        protocol.min_reader_version,
        protocol.min_writer_version,
        protocol.reader_features,
        protocol.writer_features,
    ) == (2, 5, None, None)


def test_enable_column_mapping_on_existing_table(tmp_path: pathlib.Path):
    """Enable name-mode column mapping on a table with data. The rows written before the change
    stay readable, and an append adds to them."""

    def data(ids: list[int], names: list[str]) -> Table:
        return Table(
            {
                "id": Array(
                    ids, ArrowField("id", type=DataType.int64(), nullable=True)
                ),
                "name": Array(
                    names, ArrowField("name", type=DataType.string(), nullable=True)
                ),
            }
        )

    table_uri = str(tmp_path / "enable_column_mapping")
    write_deltalake(table_uri, data([1, 2], ["a", "b"]))

    DeltaTable(table_uri).alter.set_table_properties(
        {"delta.columnMapping.mode": "name"}
    )
    write_deltalake(table_uri, data([3], ["c"]), mode="append")

    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute("select id, name from tbl order by id")
        .read_all()
    )
    assert result.to_struct_array().to_pylist() == [
        {"id": 1, "name": "a"},
        {"id": 2, "name": "b"},
        {"id": 3, "name": "c"},
    ]
    configuration = DeltaTable(table_uri).metadata().configuration
    assert configuration["delta.columnMapping.mode"] == "name"
    assert configuration["delta.columnMapping.maxColumnId"] == "2"


def test_column_mapping_drop_column(tmp_path: pathlib.Path):
    """Dropping a column on a column-mapped table removes it from the schema while the
    surviving column still reads back every row."""
    table_uri = _column_mapping_table(tmp_path)
    dt = DeltaTable(table_uri)

    dt.alter.drop_columns("Super Name")

    assert dt.schema().to_arrow().names == ["Company Very Short"]
    last_commit = next(dt.history(1))
    assert last_commit["operation"] == "DROP COLUMNS"
    assert last_commit["operationParameters"] == {"columns": '["Super Name"]'}

    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute('select "Company Very Short" from tbl order by "Company Very Short"')
        .read_all()
    )
    assert result.to_struct_array().to_pylist() == [
        {"Company Very Short": "BME"},
        {"Company Very Short": "BMS"},
        {"Company Very Short": "BMS"},
        {"Company Very Short": "BMS"},
        {"Company Very Short": "BMS"},
    ]


def test_column_mapping_drop_partition_column_rejected(tmp_path: pathlib.Path):
    """A partition column is encoded in the file layout, so it cannot be dropped."""
    table_uri = _column_mapping_table(tmp_path)
    dt = DeltaTable(table_uri)

    with pytest.raises(DeltaError, match="partition column"):
        dt.alter.drop_columns("Company Very Short")


def test_column_mapping_drop_all_columns_rejected(tmp_path: pathlib.Path):
    """A table must keep at least one column."""
    table_uri = _column_mapping_table(tmp_path)
    dt = DeltaTable(table_uri)

    with pytest.raises(DeltaError, match="at least one column"):
        dt.alter.drop_columns(["Company Very Short", "Super Name"])


def test_column_mapping_drop_missing_column(tmp_path: pathlib.Path):
    """A missing column raises by default, and is a no-op when raise_if_not_exists=False."""
    table_uri = _column_mapping_table(tmp_path)
    dt = DeltaTable(table_uri)
    version_before = dt.version()

    with pytest.raises(DeltaError, match="does_not_exist"):
        dt.alter.drop_columns("does_not_exist")

    dt.alter.drop_columns("does_not_exist", raise_if_not_exists=False)
    assert dt.version() == version_before
    assert dt.schema().to_arrow().names == ["Company Very Short", "Super Name"]


@pytest.mark.parametrize("z_order", [False, True])
def test_column_mapping_optimize_partitioned(tmp_path: pathlib.Path, z_order: bool):
    """Compact and Z-order rewrite the files of a partitioned column-mapped table: the rows read
    back unchanged and fewer files remain."""
    table_uri = _column_mapping_table(tmp_path)
    write_deltalake(table_uri, _cm_data(["BMS"], ["New Customer"]), mode="append")
    write_deltalake(table_uri, _cm_data(["BMS"], ["Newer Customer"]), mode="append")
    expected = _cm_read(table_uri, '"Company Very Short", "Super Name"')
    files_before = len(DeltaTable(table_uri).file_uris())

    table = DeltaTable(table_uri)
    if z_order:
        metrics = table.optimize.z_order(["Super Name"])
    else:
        metrics = table.optimize.compact()

    assert metrics["numFilesRemoved"] > metrics["numFilesAdded"] > 0
    assert len(DeltaTable(table_uri).file_uris()) < files_before
    assert _cm_read(table_uri, '"Company Very Short", "Super Name"') == expected


def test_column_mapping_optimize_enabled_on_existing_table(tmp_path: pathlib.Path):
    """Appends made before and after enabling column mapping are compacted together."""

    def data(ids: list[int], names: list[str]) -> Table:
        return Table(
            {
                "id": Array(
                    ids, ArrowField("id", type=DataType.int64(), nullable=True)
                ),
                "name": Array(
                    names, ArrowField("name", type=DataType.string(), nullable=True)
                ),
            }
        )

    table_uri = str(tmp_path / "optimize_column_mapping")
    write_deltalake(table_uri, data([1, 2], ["a", "b"]))
    DeltaTable(table_uri).alter.set_table_properties(
        {"delta.columnMapping.mode": "name"}
    )
    write_deltalake(table_uri, data([3], ["c"]), mode="append")
    write_deltalake(table_uri, data([4], ["d"]), mode="append")

    metrics = DeltaTable(table_uri).optimize.compact()

    assert metrics["numFilesRemoved"] == 3
    assert metrics["numFilesAdded"] == 1
    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute("select id, name from tbl order by id")
        .read_all()
    )
    assert result.to_struct_array().to_pylist() == [
        {"id": 1, "name": "a"},
        {"id": 2, "name": "b"},
        {"id": 3, "name": "c"},
        {"id": 4, "name": "d"},
    ]


@pytest.mark.pyarrow
def test_conflict_check_partition_predicate_with_column_mapping(
    tmp_path: pathlib.Path,
):
    """https://github.com/delta-io/delta-rs/issues/4979

    A delete predicated on a partition column must not panic when another
    writer appended a file after the table was loaded: the conflict checker
    looks up partition values by logical name while a column-mapped table
    keys them by physical name.
    """
    import pyarrow as pa

    table_path = tmp_path / "t"
    data = pa.table({"k": [1, 2], "p": ["a", "b"]})
    write_deltalake(
        table_path,
        data,
        partition_by=["p"],
        configuration={"delta.columnMapping.mode": "name"},
    )

    dt = DeltaTable(table_path)
    write_deltalake(table_path, pa.table({"k": [3], "p": ["b"]}), mode="append")

    # PanicException: called `Option::unwrap()` on a `None` value
    dt.delete("p = 'a'")

    rows = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_path))
        .execute("select k, p from tbl order by k")
        .read_all()
        .to_struct_array()
        .to_pylist()
    )
    assert rows == [{"k": 2, "p": "b"}, {"k": 3, "p": "b"}]
