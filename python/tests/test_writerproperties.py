import pathlib
from dataclasses import asdict, replace

import pytest
from arro3.core import Table

from deltalake import (
    BloomFilterProperties,
    ColumnProperties,
    DeltaTable,
    WriterProperties,
    write_deltalake,
)
from deltalake.exceptions import DeltaError


def test_writer_properties_all_filled():
    wp = WriterProperties(
        data_page_size_limit=100,
        dictionary_page_size_limit=200,
        data_page_row_count_limit=300,
        write_batch_size=400,
        max_row_group_size=500,
        compression="SNAPPY",
        statistics_truncate_length=600,
        writer_version="PARQUET_2_0",
        max_row_group_bytes=1024,
        default_column_properties=ColumnProperties(
            dictionary_enabled=False,
        ),
        column_properties={
            "a": ColumnProperties(
                dictionary_enabled=True,
                statistics_enabled="CHUNK",
                bloom_filter_properties=BloomFilterProperties(
                    set_bloom_filter_enabled=True, fpp=0.2, ndv=30
                ),
            ),
            "b": ColumnProperties(
                dictionary_enabled=False,
                statistics_enabled="PAGE",
                bloom_filter_properties=BloomFilterProperties(
                    set_bloom_filter_enabled=False, fpp=0.2, ndv=30
                ),
                encoding="RLE",
            ),
        },
    )

    assert wp.default_column_properties.bloom_filter_properties is None
    assert wp.column_properties["a"].bloom_filter_properties.fpp == 0.2
    assert wp.writer_version == "PARQUET_2_0"
    assert wp.max_row_group_bytes == 1024


def test_writer_properties_compare_normalized_compression():
    gzip = WriterProperties(compression="GZIP")
    assert gzip == WriterProperties(compression="GZIP", compression_level=6)
    assert gzip != WriterProperties(compression="SNAPPY")


def test_writer_properties_compare_nested_settings():
    def properties(fpp: float) -> WriterProperties:
        return WriterProperties(
            column_properties={
                "a": ColumnProperties(
                    bloom_filter_properties=BloomFilterProperties(True, fpp=fpp)
                )
            }
        )

    assert properties(0.1) == properties(0.1)
    assert properties(0.1) != properties(0.2)


@pytest.mark.parametrize(
    "codec,level", [("GZIP", 0), ("BROTLI", 8), ("ZSTD", 12), ("SNAPPY", None)]
)
def test_writer_properties_copy_compression(codec, level):
    original = WriterProperties(compression=codec, compression_level=level)
    copied = replace(original, max_row_group_size=100)

    assert copied.compression == original.compression
    assert WriterProperties(**asdict(original)) == original


def test_writer_properties_replace_compression_level():
    original = WriterProperties(compression="GZIP")
    assert replace(original, compression_level=9).compression == "GZIP(9)"
    assert original.compression == "GZIP(6)"
    with pytest.raises(ValueError, match="Compression level"):
        replace(original, compression_level=10)


@pytest.mark.parametrize(
    "compression", ["GZIP(10)", "ZSTD(0)", "SNAPPY(1)", "GZIP(2)x"]
)
def test_writer_properties_invalid_stored_compression(compression):
    with pytest.raises(ValueError):
        WriterProperties(compression=compression)


def test_writer_properties_lower_case_compression():
    wp = WriterProperties(compression="snappy")  # type: ignore
    assert wp.compression == "SNAPPY"


@pytest.mark.parametrize(
    "compression,expected",
    [("GZIP", "GZIP(6)"), ("BROTLI", "BROTLI(1)"), ("ZSTD", "ZSTD(1)")],
)
def test_writer_properties_missing_compression_level(compression, expected):
    wp = WriterProperties(compression=compression)

    assert wp.compression == expected


@pytest.mark.parametrize(
    "compression,wrong_level",
    [
        ("GZIP", -1),
        ("GZIP", 11),
        ("GZIP", 10),
        ("BROTLI", -1),
        ("BROTLI", 12),
        ("ZSTD", 0),
        ("ZSTD", 23),
    ],
)
def test_writer_properties_incorrect_level_range(compression, wrong_level):
    with pytest.raises(ValueError):
        WriterProperties(compression=compression, compression_level=wrong_level)


def test_writer_properties_no_compression():
    with pytest.raises(ValueError):
        WriterProperties(compression_level=10)


@pytest.mark.parametrize("fpp", [1.1, float("nan")])
def test_invalid_fpp_value(fpp):
    with pytest.raises(ValueError):
        BloomFilterProperties(set_bloom_filter_enabled=True, fpp=fpp, ndv=30)


@pytest.mark.pyarrow
def test_write_with_writerproperties(
    tmp_path: pathlib.Path, sample_table: Table, writer_properties: WriterProperties
):
    import pyarrow.parquet as pq

    write_deltalake(tmp_path, sample_table, writer_properties=writer_properties)

    parquet_path = DeltaTable(tmp_path).file_uris()[0]
    metadata = pq.read_metadata(parquet_path)

    assert metadata.to_dict()["row_groups"][0]["columns"][0]["compression"] == "GZIP"


@pytest.mark.pyarrow
def test_write_with_writerproperties_keeps_delta_rs_defaults(
    tmp_path: pathlib.Path, sample_table: Table
):
    import pyarrow.parquet as pq

    # Setting one knob must not reset compression or the created_by tag.
    writer_properties = WriterProperties(max_row_group_size=1000)
    write_deltalake(tmp_path, sample_table, writer_properties=writer_properties)

    parquet_path = DeltaTable(tmp_path).file_uris()[0]
    metadata = pq.read_metadata(parquet_path)

    assert metadata.created_by.startswith("delta-rs")
    assert metadata.to_dict()["row_groups"][0]["columns"][0]["compression"] == "SNAPPY"


@pytest.mark.pyarrow
def test_optimize_with_writerproperties_keeps_optimize_default(
    tmp_path: pathlib.Path, sample_table: Table
):
    import pyarrow.parquet as pq

    write_deltalake(tmp_path, sample_table)
    write_deltalake(tmp_path, sample_table, mode="append")

    dt = DeltaTable(tmp_path)
    dt.optimize.compact(writer_properties=WriterProperties(max_row_group_size=1000))

    metadata = pq.read_metadata(DeltaTable(tmp_path).file_uris()[0])
    compression = metadata.to_dict()["row_groups"][0]["columns"][0]["compression"]
    assert compression == "ZSTD"


@pytest.mark.pyarrow
def test_write_with_writerproperties_encoding(
    tmp_path: pathlib.Path, sample_table: Table
):
    import pyarrow.parquet as pq

    writer_properties = WriterProperties(
        compression="ZSTD",
        column_properties={"price": ColumnProperties(encoding="DELTA_BINARY_PACKED")},
    )
    write_deltalake(tmp_path, sample_table, writer_properties=writer_properties)

    parquet_path = DeltaTable(tmp_path).file_uris()[0]
    metadata = pq.read_metadata(parquet_path)
    price_metadata = next(
        c
        for c in metadata.to_dict()["row_groups"][0]["columns"]
        if c["path_in_schema"] == "price"
    )
    assert "DELTA_BINARY_PACKED" in price_metadata["encodings"]

    sold_metadata = next(
        c
        for c in metadata.to_dict()["row_groups"][0]["columns"]
        if c["path_in_schema"] == "sold"
    )
    assert "RLE_DICTIONARY" in sold_metadata["encodings"]


@pytest.mark.pyarrow
def test_write_with_default_column_properties_encoding(tmp_path: pathlib.Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    writer_properties = WriterProperties(
        default_column_properties=ColumnProperties(
            encoding="DELTA_BINARY_PACKED",
        ),
    )

    write_deltalake(
        tmp_path, pa.table({"value": [1, 2, 3]}), writer_properties=writer_properties
    )

    parquet_path = DeltaTable(tmp_path).file_uris()[0]
    encodings = pq.read_metadata(parquet_path).row_group(0).column(0).encodings

    assert encodings == ("RLE", "DELTA_BINARY_PACKED")


@pytest.mark.pyarrow
@pytest.mark.parametrize("placement", ["per_column", "default"])
@pytest.mark.parametrize(
    "col_props",
    [
        ColumnProperties(),
        ColumnProperties(dictionary_enabled=True),
        ColumnProperties(encoding=None),
        ColumnProperties(encoding=None, dictionary_enabled=True),
    ],
    ids=[
        "empty",
        "dict_only_true",
        "encoding_none",
        "encoding_none_and_dict_true",
    ],
)
def test_column_properties_omitted_encoding_paths(
    tmp_path: pathlib.Path,
    sample_table: Table,
    placement: str,
    col_props: ColumnProperties,
):
    """
    Supreme Overkill
    Test for the edge cases where encoding is throwing AttributeError due to missing else.
    which lead to nothing being passed to the Rust writer instead of `None`.
    Kept it this to catch it in the future if something changes.
    """
    if placement == "per_column":
        writer_props = WriterProperties(
            compression="ZSTD",
            column_properties={"price": col_props},
        )
    else:
        writer_props = WriterProperties(
            compression="ZSTD",
            default_column_properties=col_props,
        )

    write_deltalake(tmp_path, sample_table, writer_properties=writer_props)

    dt = DeltaTable(tmp_path)
    read = dt.to_pyarrow_table()
    # Just check if it was created or not with the column name existing
    assert DeltaTable(tmp_path).version() >= 0
    assert len(DeltaTable(tmp_path).file_uris()) > 0
    assert "price" in read.column_names


def test_write_invalid_encoding_configuration():
    with pytest.raises(ValueError):
        WriterProperties(
            compression="ZSTD",
            column_properties={
                "price": ColumnProperties(encoding="RLE", dictionary_enabled=True)
            },
        )


def test_write_with_invalid_writer_version(tmp_path: pathlib.Path, sample_table: Table):
    with pytest.raises(DeltaError):
        write_deltalake(
            tmp_path,
            sample_table,
            writer_properties=WriterProperties(writer_version="PARQUET_3_0"),  # type: ignore
        )


@pytest.mark.pyarrow
def test_write_with_writerproperties_writer_version(
    tmp_path: pathlib.Path, sample_table: Table
):
    import pyarrow.parquet as pq

    write_deltalake(
        tmp_path,
        sample_table,
        writer_properties=WriterProperties(writer_version="PARQUET_2_0"),
    )

    parquet_path = DeltaTable(tmp_path).file_uris()[0]
    metadata = pq.read_metadata(parquet_path)
    # parquet-rs records the WriterVersion in the file metadata; pyarrow surfaces
    # PARQUET_2_0 as format version 2.6 (vs 1.0 for the PARQUET_1_0 default).
    assert metadata.format_version == "2.6"

    read = DeltaTable(tmp_path).to_pyarrow_table()
    assert read.num_rows == 5


@pytest.mark.pyarrow
def test_write_with_writerproperties_max_row_group_bytes(tmp_path: pathlib.Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    # Same shape as the core writer's byte-bound test: 10k int32 rows, 8 KiB.
    # 2x covers the approximate first row group.
    bound = 8 * 1024
    n_rows = 10_000
    table = pa.table({"v": pa.array(range(n_rows), type=pa.int32())})

    def write(name: str, writer_properties: WriterProperties) -> str:
        path = tmp_path / name
        write_deltalake(path, table, writer_properties=writer_properties)
        files = DeltaTable(path).file_uris()
        assert len(files) == 1
        return files[0]

    unbounded = pq.read_metadata(
        write("unbounded", WriterProperties(compression="UNCOMPRESSED"))
    )
    bounded_path = write(
        "bounded",
        WriterProperties(compression="UNCOMPRESSED", max_row_group_bytes=bound),
    )
    bounded = pq.read_metadata(bounded_path)

    assert unbounded.num_row_groups == 1
    assert bounded.num_row_groups > 1
    assert (
        sum(bounded.row_group(i).num_rows for i in range(bounded.num_row_groups))
        == n_rows
    )
    for i in range(bounded.num_row_groups):
        size = bounded.row_group(i).total_byte_size
        assert size <= 2 * bound, f"row group {i} is {size} uncompressed bytes"

    assert pq.read_table(bounded_path).column("v").to_pylist() == list(range(n_rows))
