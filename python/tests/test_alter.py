import pathlib
from typing import TYPE_CHECKING

import pytest
from arro3.core import Array, DataType, Field, Schema, Table

from deltalake import (
    CommitProperties,
    DeltaTable,
    PostCommitHookProperties,
    TableFeatures,
    write_deltalake,
)
from deltalake._internal import _FLOAT16_IN_DEV
from deltalake.exceptions import DeltaError
from deltalake.schema import Field as DeltaField
from deltalake.schema import PrimitiveType, StructType
from deltalake.schema import Schema as DeltaSchema

if TYPE_CHECKING:
    pass


def test_add_constraint(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price": "price >= 0"})

    last_action = next(dt.history(1))
    assert last_action["operation"] == "ADD CONSTRAINT"
    assert dt.version() == 1
    assert dt.metadata().configuration == {
        "delta.constraints.check_price": "price >= 0"
    }
    assert dt.protocol().min_writer_version == 3

    with pytest.raises(DeltaError):
        # Invalid constraint
        dt.alter.add_constraint({"check_price": "price < 0"})

    with pytest.raises(Exception):
        data = Table(
            {
                "id": Array(["1"], DataType.string()),
                "price": Array([-1], DataType.int64()),
                "sold": Array(list(range(1)), DataType.int32()),
                "deleted": Array([False] * 1, DataType.bool()),
            },
            schema=Schema(
                fields=[
                    Field("id", type=DataType.string(), nullable=True),
                    Field("price", type=DataType.int64(), nullable=True),
                    Field("sold", type=DataType.int32(), nullable=True),
                    Field("deleted", type=DataType.bool(), nullable=True),
                ]
            ),
        )

        write_deltalake(tmp_path, data, mode="append")


def test_add_constraint_roundtrip_metadata(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table, mode="append")

    dt = DeltaTable(tmp_path)

    commit_properties = CommitProperties(custom_metadata={"userName": "John Doe"})
    dt.alter.add_constraint(
        {"check_price2": "price >= 0"}, commit_properties=commit_properties
    )

    assert next(dt.history(1))["userName"] == "John Doe"


def test_drop_constraint(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price": "price >= 0"})
    assert dt.protocol().min_writer_version == 3
    dt.alter.drop_constraint(name="check_price")
    last_action = next(dt.history(1))
    assert last_action["operation"] == "DROP CONSTRAINT"
    assert dt.version() == 2
    assert dt.metadata().configuration == {}
    assert dt.protocol().min_writer_version == 3


def test_drop_constraint_invalid(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price": "price >= 0"})
    with pytest.raises(DeltaError):
        dt.alter.drop_constraint(name="invalid_constraint_name")

    assert dt.metadata().configuration == {
        "delta.constraints.check_price": "price >= 0"
    }
    assert dt.protocol().min_writer_version == 3


def test_drop_constraint_invalid_ignore(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price": "price >= 0"})
    dt.alter.drop_constraint(name="invalid_constraint_name", raise_if_not_exists=False)


def test_drop_constraint_roundtrip_metadata(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price2": "price >= 0"})
    commit_properties = CommitProperties(custom_metadata={"userName": "John Doe"})
    dt.alter.drop_constraint("check_price2", commit_properties=commit_properties)

    assert next(dt.history(1))["userName"] == "John Doe"


@pytest.mark.parametrize("min_writer_version", ["2", "3", "4", "5", "6", "7"])
def test_set_table_properties_min_writer_version(
    tmp_path: pathlib.Path,
    sample_table: Table,
    min_writer_version: str,
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)

    configuration = {"delta.minWriterVersion": min_writer_version}
    dt.alter.set_table_properties(configuration)

    protocol = dt.protocol()

    assert dt.metadata().configuration == configuration
    reader_version = 1
    # When setting min_writer_version to 7, the reader must at least be 2
    if int(min_writer_version) == 7:
        reader_version = 2
    assert protocol.min_reader_version == reader_version
    assert protocol.min_writer_version == int(min_writer_version)


def test_set_table_properties_invalid_min_writer_version(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    with pytest.raises(DeltaError):
        dt.alter.set_table_properties({"delta.minWriterVersion": "8"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {}
    assert protocol.min_reader_version == 1
    assert protocol.min_writer_version == 2


@pytest.mark.parametrize("min_reader_version", ["1", "2", "3"])
def test_set_table_properties_min_reader_version(
    tmp_path: pathlib.Path,
    sample_table: Table,
    min_reader_version: str,
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    configuration = {
        "delta.minReaderVersion": min_reader_version,
        "delta.minWriterVersion": "7",
    }
    dt.alter.set_table_properties(configuration)

    protocol = dt.protocol()
    assert dt.metadata().configuration == configuration
    # Any time the minWriterVersion is the minReaderVersion must be at least 2
    assert protocol.min_reader_version >= 2
    assert protocol.min_writer_version == 7


def test_set_table_properties_invalid_min_reader_version(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    with pytest.raises(DeltaError):
        dt.alter.set_table_properties({"delta.minReaderVersion": "8"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {}
    assert protocol.min_reader_version == 1
    assert protocol.min_writer_version == 2


def test_set_table_properties_enable_cdf(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    dt.alter.set_table_properties({"delta.enableChangeDataFeed": "true"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {"delta.enableChangeDataFeed": "true"}
    assert protocol.min_reader_version == 1
    assert protocol.min_writer_version == 4


def test_set_table_properties_enable_cdf_invalid(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    with pytest.raises(DeltaError):
        dt.alter.set_table_properties({"delta.enableChangeDataFeed": "wrong"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {}
    assert protocol.min_reader_version == 1
    assert protocol.min_writer_version == 2


def test_set_table_properties_enable_cdf_value_false(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    dt.alter.set_table_properties({"delta.enableChangeDataFeed": "false"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {"delta.enableChangeDataFeed": "false"}
    assert protocol.min_reader_version == 1
    assert protocol.min_writer_version == 2


def test_set_table_properties_enable_cdf_with_writer_version_bumped(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    dt.alter.set_table_properties(
        {"delta.enableChangeDataFeed": "true", "delta.minWriterVersion": "7"}
    )

    protocol = dt.protocol()
    assert dt.metadata().configuration == {
        "delta.enableChangeDataFeed": "true",
        "delta.minWriterVersion": "7",
    }
    assert protocol.min_reader_version == 2
    assert protocol.min_writer_version == 7
    assert "changeDataFeed" in protocol.writer_features  # type: ignore


def test_set_table_properties_enable_cdf_and_deletion_vectors(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    dt.alter.set_table_properties(
        {"delta.enableChangeDataFeed": "true", "delta.enableDeletionVectors": "true"}
    )

    protocol = dt.protocol()
    assert dt.metadata().configuration == {
        "delta.enableChangeDataFeed": "true",
        "delta.enableDeletionVectors": "true",
    }
    assert protocol.min_reader_version == 3
    assert protocol.min_writer_version == 7
    assert "changeDataFeed" in protocol.writer_features  # type: ignore
    assert "deletionVectors" in protocol.writer_features  # type: ignore
    assert "deletionVectors" in protocol.writer_features  # type: ignore


def test_convert_checkConstraints_to_feature_after_version_upgrade(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.add_constraint({"check_price": "price >= 0"})

    last_action = next(dt.history(1))
    assert last_action["operation"] == "ADD CONSTRAINT"
    assert dt.version() == 1
    assert dt.metadata().configuration == {
        "delta.constraints.check_price": "price >= 0"
    }
    assert dt.protocol().min_writer_version == 3

    dt.alter.set_table_properties({"delta.enableDeletionVectors": "true"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {
        "delta.constraints.check_price": "price >= 0",
        "delta.enableDeletionVectors": "true",
    }
    assert protocol.min_reader_version == 3
    assert protocol.min_writer_version == 7
    assert "checkConstraints" in protocol.writer_features  # type: ignore
    assert "deletionVectors" in protocol.writer_features  # type: ignore
    assert "deletionVectors" in protocol.reader_features  # type: ignore


def test_set_table_properties_enable_dv(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    dt.alter.set_table_properties({"delta.enableDeletionVectors": "true"})

    protocol = dt.protocol()
    assert dt.metadata().configuration == {"delta.enableDeletionVectors": "true"}
    assert protocol.min_reader_version == 3
    assert protocol.min_writer_version == 7
    assert "deletionVectors" in protocol.writer_features  # type: ignore
    assert "deletionVectors" in protocol.reader_features  # type: ignore


def _sort_fields(fields: list[Field]) -> list[DeltaField]:
    return list(sorted(iter(fields), key=lambda x: (x.name, str(x.type))))


def test_add_column_primitive(existing_sample_table: DeltaTable):
    current_fields = existing_sample_table.schema().fields

    new_fields_to_add = [
        DeltaField("foo", PrimitiveType("integer")),
        DeltaField("bar", PrimitiveType("float")),
    ]

    existing_sample_table.alter.add_columns(new_fields_to_add)
    new_fields = existing_sample_table.schema().fields

    assert _sort_fields(new_fields) == _sort_fields(
        [*current_fields, *new_fields_to_add]
    )


@pytest.mark.pyarrow
def test_add_field_in_struct_column(existing_table: DeltaTable):
    current_fields = existing_table.schema().fields

    new_fields_to_add = [
        DeltaField("struct", StructType([DeltaField("z", PrimitiveType("float"))])),
    ]

    existing_table.alter.add_columns(new_fields_to_add)
    new_fields = existing_table.schema().fields

    new_field = DeltaField(
        "struct",
        StructType(
            [
                DeltaField("x", PrimitiveType("long")),
                DeltaField("y", PrimitiveType("string")),
                DeltaField("z", PrimitiveType("float")),
            ]
        ),
    )
    assert _sort_fields(new_fields) == _sort_fields(
        [*[field for field in current_fields if field.name != "struct"], new_field]
    )


def test_add_timestamp_ntz_column(tmp_path: pathlib.Path, sample_table: Table):
    check_add_column_enables_features(
        tmp_path, sample_table, "timestamp_ntz", {"timestampNtz"}
    )


@pytest.mark.usefixtures("nanosecond_timestamps_enabled")
def test_add_timestamp_nanos_column(tmp_path: pathlib.Path, sample_table: Table):
    check_add_column_enables_features(
        tmp_path, sample_table, "timestamp_nanos", {"timestampNanos", "timestampNtz"}
    )


@pytest.mark.usefixtures("nanosecond_timestamps_enabled")
def test_add_timestamp_nanos_ntz_column(tmp_path: pathlib.Path, sample_table: Table):
    check_add_column_enables_features(
        tmp_path,
        sample_table,
        "timestamp_nanos_ntz",
        {"timestampNanos", "timestampNtz"},
    )


def test_add_float16_column_rejected_when_disabled(
    tmp_path: pathlib.Path, sample_table: Table
):
    if not _FLOAT16_IN_DEV:
        with pytest.raises(ValueError, match="invalid type string: float16"):
            PrimitiveType("float16")
        assert not hasattr(TableFeatures, "Float16Dev")
        return

    write_deltalake(tmp_path, sample_table, mode="append")
    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError):
        dt.alter.add_columns(DeltaField("f16_col", PrimitiveType("float16")))

    with pytest.raises(DeltaError):
        dt.alter.add_feature(
            TableFeatures.Float16Dev, allow_protocol_versions_increase=True
        )


@pytest.mark.usefixtures("float16_enabled")
def test_add_float16_column(tmp_path: pathlib.Path, sample_table: Table):
    check_add_column_enables_features(
        tmp_path, sample_table, "float16", {"float16-dev"}
    )


def check_add_column_enables_features(
    tmp_path: pathlib.Path,
    sample_table: Table,
    primitive_type: str,
    rw_feature: set[str],
):
    write_deltalake(
        tmp_path,
        sample_table,
        mode="append",
    )
    dt = DeltaTable(tmp_path)
    current_fields = dt.schema().fields

    new_fields_to_add = DeltaField("new_col", PrimitiveType(primitive_type))

    dt.alter.add_columns(new_fields_to_add)
    new_fields = dt.schema().fields
    new_protocol = dt.protocol()

    assert _sort_fields(new_fields) == _sort_fields(
        [*current_fields, new_fields_to_add]
    )
    assert new_protocol.min_reader_version == 3
    assert new_protocol.min_writer_version == 7
    assert set(new_protocol.reader_features) == rw_feature
    assert set(new_protocol.writer_features) == rw_feature


features = [
    TableFeatures.ChangeDataFeed,
    TableFeatures.DeletionVectors,
    TableFeatures.ColumnMapping,
    TableFeatures.TimestampWithoutTimezone,
    TableFeatures.V2Checkpoint,
    TableFeatures.AppendOnly,
    TableFeatures.AppendOnly,
    TableFeatures.Invariants,
    TableFeatures.CheckConstraints,
    TableFeatures.GeneratedColumns,
    TableFeatures.IdentityColumns,
    TableFeatures.RowTracking,
    TableFeatures.DomainMetadata,
    TableFeatures.IcebergCompatV1,
]

all_features = []
all_features.extend(features)
all_features.append(features)


@pytest.mark.pyarrow
@pytest.mark.parametrize("feature", all_features)
def test_add_feature_variations(existing_table: DeltaTable, feature):
    """Existing table already has timestampNtz so it's already at v3,7"""
    existing_table.alter.add_feature(
        feature=feature,
        allow_protocol_versions_increase=False,
    )
    last_action = next(existing_table.history(1))
    assert last_action["operation"] == "ADD FEATURE"
    assert existing_table.version() == 1


def test_add_features_disallowed_protocol_increase(existing_sample_table: DeltaTable):
    with pytest.raises(
        DeltaError,
        match="Generic DeltaTable error: Table feature enables writer feature, but min_writer is not v7. Set allow_protocol_versions_increase or increase version explicitly through set_tbl_properties",
    ):
        existing_sample_table.alter.add_feature(
            feature=TableFeatures.ChangeDataFeed,
            allow_protocol_versions_increase=False,
        )
    with pytest.raises(
        DeltaError,
        match="Generic DeltaTable error: Table feature enables reader and writer feature, but reader is not v3, and writer not v7. Set allow_protocol_versions_increase or increase versions explicitly through set_tbl_properties",
    ):
        existing_sample_table.alter.add_feature(
            feature=TableFeatures.DeletionVectors,
            allow_protocol_versions_increase=False,
        )


def test_add_features(existing_sample_table: DeltaTable):
    existing_sample_table.alter.add_feature(
        feature=features,
        allow_protocol_versions_increase=True,
    )
    protocol = existing_sample_table.protocol()

    assert sorted(protocol.reader_features) == sorted(  # type: ignore
        ["v2Checkpoint", "columnMapping", "deletionVectors", "timestampNtz"]
    )
    assert sorted(protocol.writer_features) == sorted(  # type: ignore
        [
            "appendOnly",
            "changeDataFeed",
            "checkConstraints",
            "columnMapping",
            "deletionVectors",
            "domainMetadata",
            "generatedColumns",
            "icebergCompatV1",
            "identityColumns",
            "invariants",
            "rowTracking",
            "timestampNtz",
            "v2Checkpoint",
        ]
    )  # type: ignore


def _non_null_table() -> Table:
    return Table(
        {
            "id": Array(["1", "2"], DataType.string()),
            "value": Array([10, 20], DataType.int64()),
        },
        schema=Schema(
            fields=[
                Field("id", type=DataType.string(), nullable=False),
                Field("value", type=DataType.int64(), nullable=True),
            ]
        ),
    )


def test_drop_column_not_null(tmp_path: pathlib.Path):
    write_deltalake(tmp_path, _non_null_table())

    dt = DeltaTable(tmp_path)
    fields_by_name = {field.name: field for field in dt.schema().fields}
    assert fields_by_name["id"].nullable is False

    dt.alter.drop_column_not_null("id")

    fields_by_name = {field.name: field for field in dt.schema().fields}
    assert fields_by_name["id"].nullable is True
    # Other columns are left untouched.
    assert fields_by_name["value"].nullable is True
    last_action = next(dt.history(1))
    assert last_action["operation"] == "CHANGE COLUMN"


def test_drop_column_not_null_roundtrip_metadata(tmp_path: pathlib.Path):
    write_deltalake(tmp_path, _non_null_table())

    dt = DeltaTable(tmp_path)

    commit_properties = CommitProperties(custom_metadata={"userName": "John Doe"})
    dt.alter.drop_column_not_null("id", commit_properties=commit_properties)

    assert next(dt.history(1))["userName"] == "John Doe"


def test_drop_column_not_null_unknown_column(tmp_path: pathlib.Path):
    write_deltalake(tmp_path, _non_null_table())

    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError):
        dt.alter.drop_column_not_null("does_not_exist")


def test_drop_column_not_null_already_nullable(tmp_path: pathlib.Path):
    write_deltalake(tmp_path, _non_null_table())

    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError):
        dt.alter.drop_column_not_null("value")


def test_drop_columns_requires_column_mapping(
    tmp_path: pathlib.Path, sample_table: Table
):
    """Without column mapping a drop would require rewriting every data file, so it is
    rejected. Column-mapped round-trips live in test_column_mapping.py."""
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    with pytest.raises(DeltaError, match="requires column mapping"):
        dt.alter.drop_columns("price")


def test_drop_columns_nested_field(tmp_path: pathlib.Path):
    dt = DeltaTable.create(
        tmp_path,
        schema=DeltaSchema(
            [
                DeltaField("id", PrimitiveType("integer")),
                DeltaField(
                    "some_struct",
                    StructType(
                        [
                            DeltaField("nested", PrimitiveType("integer")),
                            DeltaField("kept", PrimitiveType("integer")),
                        ]
                    ),
                ),
            ]
        ),
        configuration={"delta.columnMapping.mode": "name"},
    )

    dt.alter.drop_columns("some_struct.nested")

    some_struct = dt.schema().fields[1].type
    assert [field.name for field in some_struct.fields] == ["kept"]
    assert next(dt.history(1))["operationParameters"] == {
        "columns": '["some_struct.nested"]'
    }

    # A struct must keep at least one field.
    with pytest.raises(DeltaError, match="Cannot drop every field of 'some_struct'"):
        dt.alter.drop_columns("some_struct.kept")


def test_replace_columns(tmp_path: pathlib.Path):
    dt = DeltaTable.create(
        tmp_path,
        schema=DeltaSchema(
            [
                DeltaField("id", PrimitiveType("integer"), nullable=False),
                DeltaField("value", PrimitiveType("string")),
            ]
        ),
    )

    dt.alter.replace_columns(
        [
            DeltaField("value", PrimitiveType("string"), metadata={"comment": "new"}),
            DeltaField("id", PrimitiveType("integer"), nullable=True),
        ]
    )

    assert dt.schema().fields == [
        DeltaField("value", PrimitiveType("string"), metadata={"comment": "new"}),
        DeltaField("id", PrimitiveType("integer"), nullable=True),
    ]
    assert next(dt.history(1))["operation"] == "REPLACE COLUMNS"

    # A single field is a list of one column, and leaving out `id` drops it.
    with pytest.raises(DeltaError, match="requires column mapping"):
        dt.alter.replace_columns(DeltaField("value", PrimitiveType("string")))


def test_set_column_metadata(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    dt.alter.set_column_metadata("price", {"comment": "my comment"})

    fields_by_name = {field.name: field for field in dt.schema().fields}
    assert fields_by_name["price"].metadata == {"comment": "my comment"}

    with pytest.raises(DeltaError):
        # Can't set metadata for non existing column.
        dt.alter.set_column_metadata("non_existing_column", {"comment": "my comment"})


def test_set_table_name(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)

    initial_metadata = dt.metadata()
    assert initial_metadata.name is None

    dt.alter.set_table_name("my_awesome_table")
    updated_metadata = dt.metadata()

    assert updated_metadata.name == "my_awesome_table"

    assert dt.version() == 1

    last_action = next(dt.history(1))
    assert last_action["operation"] == "UPDATE TABLE METADATA"


def test_set_table_description(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)
    initial_metadata = dt.metadata()
    assert initial_metadata.description is None

    dt.alter.set_table_description("A wonderful sample table for testing")
    updated_metadata = dt.metadata()

    assert updated_metadata.description == "A wonderful sample table for testing"

    assert dt.version() == 1

    last_action = next(dt.history(1))
    assert last_action["operation"] == "UPDATE TABLE METADATA"


def test_set_table_metadata_with_post_commithook_properties(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(tmp_path, sample_table)
    dt = DeltaTable(tmp_path)
    post_commithook_properties = PostCommitHookProperties(cleanup_expired_logs=False)

    dt.alter.set_table_properties(
        {"delta.appendOnly": "false"},
        post_commithook_properties=post_commithook_properties,
    )
    dt.alter.set_table_name(
        "hook_enabled_table",
        post_commithook_properties=post_commithook_properties,
    )
    dt.alter.set_table_description(
        "table description with hook props",
        post_commithook_properties=post_commithook_properties,
    )

    metadata = dt.metadata()
    assert metadata.configuration["delta.appendOnly"] == "false"
    assert metadata.name == "hook_enabled_table"
    assert metadata.description == "table description with hook props"


def test_set_table_name_overwrite(tmp_path: pathlib.Path, sample_table: Table):
    """Test overwriting an existing table name."""
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)
    dt.alter.set_table_name("initial_name")
    dt.alter.set_table_name("new_name")
    updated_metadata = dt.metadata()

    assert updated_metadata.name == "new_name"


def test_set_table_description_overwrite(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)

    dt = DeltaTable(tmp_path)
    dt.alter.set_table_description("initial description")
    dt.alter.set_table_description("updated description")

    updated_metadata = dt.metadata()

    assert updated_metadata.description == "updated description"

    assert dt.version() == 2


def test_set_table_name_character_limit(tmp_path: pathlib.Path, sample_table: Table):
    write_deltalake(tmp_path, sample_table)
    dt = DeltaTable(tmp_path)

    name_255_chars = "x" * 255
    dt.alter.set_table_name(name_255_chars)
    assert dt.metadata().name == name_255_chars

    name_256_chars = "y" * 256
    with pytest.raises(
        DeltaError,
        match="Table metadata is invalid: name: Table name cannot be empty and cannot exceed 255 characters",
    ):
        dt.alter.set_table_name(name_256_chars)


def test_set_table_description_character_limit(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(tmp_path, sample_table)
    dt = DeltaTable(tmp_path)

    desc_4000_chars = "x" * 4000
    dt.alter.set_table_description(desc_4000_chars)
    assert dt.metadata().description == desc_4000_chars

    desc_4001_chars = "y" * 4001
    with pytest.raises(
        DeltaError,
        match="Table metadata is invalid: description: Table description cannot exceed 4000 characters",
    ):
        dt.alter.set_table_description(desc_4001_chars)


def test_set_table_metadata_name_none_should_raise_error(
    tmp_path: pathlib.Path, sample_table: Table
):
    write_deltalake(tmp_path, sample_table)
    dt = DeltaTable(tmp_path)

    with pytest.raises(
        DeltaError,
        match="Table metadata is invalid: name: Table name cannot be empty and cannot exceed 255 characters",
    ):
        dt.alter.set_table_name("")
