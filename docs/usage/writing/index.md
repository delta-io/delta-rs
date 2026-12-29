# Writing Delta Tables

For overwrites and appends, use `write_deltalake`. If the table does not already exist, it will be created.
The `data` parameter will accept a Pandas DataFrame, a PyArrow Table, or
an iterator of PyArrow Record Batches.

``` python
>>> import pandas as pd
>>> from deltalake import write_deltalake
>>> df = pd.DataFrame({'x': [1, 2, 3]})
>>> write_deltalake('path/to/table', df)
```

Note: `write_deltalake` accepts a Pandas DataFrame, but will convert it to a Arrow table before writing. See caveats in `pyarrow:python/pandas`.

By default, writes create a new table and error if it already exists.
This is controlled by the `mode` parameter, which mirrors the behavior
of Spark's `pyspark.sql.DataFrameWriter.saveAsTable` DataFrame method. To overwrite pass in `mode='overwrite'` and to append pass in `mode='append'`:

``` python
>>> write_deltalake('path/to/table', df, mode='overwrite')
>>> write_deltalake('path/to/table', df, mode='append')
```

`write_deltalake` will raise `ValueError` if the schema of the data
passed to it differs from the existing table's schema. If you wish to
alter the schema as part of an overwrite pass in `schema_mode="overwrite"` or `schema_mode="merge"`.
`schema_mode="overwrite"` will completely overwrite the schema, even if columns are dropped; merge will append the new columns
and fill missing columns with `null`. `schema_mode="merge"` is also supported on append operations.

When replacing the entire table with `mode="overwrite"` and `schema_mode="overwrite"`,
you may also provide a different `partition_by` value to replace the table's
partition columns. This is only supported for full table overwrites. Overwrites
that use a `predicate` (also known as `replaceWhere`) must keep the existing
partition columns because they replace only a subset of the table.

## Appending already-written Parquet files

[`BlindDeltaTable`](../../api/transaction.md#deltalake.BlindDeltaTable) opens an
existing table without materializing its active-file list. It exposes schema and
version access and commits `AddAction` entries for files written separately:

```python
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from deltalake import BlindDeltaTable, DeltaTable, Field, Schema
from deltalake.transaction import AddAction, Transaction

with TemporaryDirectory() as directory:
    path = Path(directory)
    DeltaTable.create(path, schema=Schema([Field("id", "long")]))
    parquet_file = path / "part-00000.parquet"
    pq.write_table(pa.table({"id": [1, 2]}), parquet_file)
    file_info = parquet_file.stat()

    table = BlindDeltaTable(path)
    version = table.commit([
        AddAction(
            path=parquet_file.name,
            size=file_info.st_size,
            partition_values={},
            modification_time=int(file_info.st_mtime * 1000),
            data_change=True,
            stats=json.dumps({"numRecords": 2}),
        )
    ], app_transactions=[Transaction("consumer", 42)])
    assert table.version() == version
    assert BlindDeltaTable(path).transaction_version("consumer") == 42
```

The caller supplies files compatible with the table's schema, partitioning and
protocol; the commit does not read Parquet to validate them. Statistics follow
the kernel transaction's statistics schema, retaining row counts and supported
min/max values and null counts. Malformed JSON or undecodable fields fail before
log publication; invalid date, timestamp and decimal values become null. The
handle observes its own commits; open a new handle to see changes from other
writers. See the API reference for conflict and retry behavior.

The optional `app_transactions` records application versions atomically with the
files. Use a stable application ID and increasing batch versions, reusing the
same version for retries. After an uncertain error, reopen and check
`transaction_version("consumer")`: if the result is at least `42`, skip that
batch. Use a separate handle per concurrent writer, and check and commit on
that handle; on a conflict, reopen and check again. Markers do not automatically
deduplicate commits. Lookup returns `None`
when no marker is retained, including after expiration; configure transaction
retention to cover the recovery window. Leave `Transaction.last_updated` unset:
the kernel records the commit timestamp.

## Generated column expressions

delta-rs evaluates generated column expressions using
[DataFusion SQL semantics](https://datafusion.apache.org/user-guide/sql/index.html),
which can differ from Spark SQL. For an integer column `n` containing `7`,
`n / 2` uses integer division in delta-rs, producing `3.0` in a generated `double`
column, while Spark produces `3.5`. Use `CAST(n AS DOUBLE) / 2` for floating-point
division. Similarly, `concat(s, 'x')` produces `'x'` in delta-rs and `NULL` in Spark
when `s` is `NULL`.

When writing a table from multiple engines, choose and test expressions that
produce the same results in each engine, including their type and NULL handling.

## Overwriting part of the table data using a predicate

!!! note

    This predicate is often called a `replaceWhere` predicate

When you don’t specify the `predicate`, the overwrite save mode will replace
the entire table. Instead of replacing the entire table (which is costly!), you
may want to overwrite only the specific parts of the table that should be
changed. In this case, you can use a `predicate` to overwrite only the relevant
records or partitions. If the predicate and source data being written contain 
partitions that do not exist in the target table, they will be added to the 
target table.

!!! note

    Data written must conform to the same predicate, i.e. not contain any records that don't match the `predicate` condition,
    otherwise the operation will fail

{{ code_example('operations', 'replace_where', ['replaceWhere'])}}

## Using Writer Properties

You can customize the Rust Parquet writer by using the
[WriterProperties](../../api/delta_writer.md#deltalake.WriterProperties).
Additionally, you can apply extra configurations through the
[BloomFilterProperties](../../api/delta_writer.md#deltalake.BloomFilterProperties)
and [ColumnProperties](../../api/delta_writer.md#deltalake.ColumnProperties)
data classes.

`max_row_group_size` limits a row group by row count. `max_row_group_bytes`
limits it by approximate uncompressed size in bytes. When both are set, the
smaller limit closes the row group.

`WriterProperties` accepts a codec name such as `"GZIP"` or its stored form,
`"GZIP(6)"`. Copying settings with `dataclasses.replace` preserves the level
unless you override it with `compression_level`.

Here's how you can do it:
``` python
from deltalake import BloomFilterProperties, ColumnProperties, WriterProperties, write_deltalake
import pyarrow as pa

wp = WriterProperties(
        statistics_truncate_length=200,
        default_column_properties=ColumnProperties(
            bloom_filter_properties=BloomFilterProperties(True, 0.2, 30)
        ),
        column_properties={
            "value_non_bloom": ColumnProperties(bloom_filter_properties=None),
        },
    )

table_path = "/tmp/my_table"

data = pa.table(
        {
            "id": pa.array(["1", "1"], pa.string()),
            "value": pa.array([11, 12], pa.int64()),
            "value_non_bloom": pa.array([11, 12], pa.int64()),
        }
    )

write_deltalake(table_path, data, writer_properties=wp)
```

## Tuning writes with environment variables

Writer memory and concurrency can be tuned with `DELTARS_*` environment
variables; see [Environment variables](../environment-variables.md).

## Configuring the DataFusion session

`write_deltalake` and the other operations that run on the built-in DataFusion
engine (`merge`, `update`, `delete`, `optimize`, `add_constraint`, `scan`,
`load_cdf` and `QueryBuilder`) take a `session_config` argument. Pass a
[`SessionConfig`][deltalake.SessionConfig], or a dict of
[DataFusion configuration settings](https://datafusion.apache.org/user-guide/configs.html).
The settings are applied on top of the deltalake defaults.

```python
from deltalake import SessionConfig, write_deltalake

config = (
    SessionConfig()
    .with_target_partitions(1)  # no repartitioning: keeps the input row order
    .with_memory_limit(2 * 1024**3)
    .set("datafusion.execution.batch_size", 4096)
)
write_deltalake(table_path, data, mode="append", session_config=config)
```
