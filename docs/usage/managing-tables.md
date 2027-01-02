# Managing Delta Tables

## Vacuuming tables

Vacuuming a table will delete any files that have been marked for
deletion. This may make some past versions of a table invalid, so this
can break time travel. However, it will save storage space. Vacuum will
retain files in a certain window, by default one week, so time travel
will still work in shorter ranges.

Delta tables usually don't delete old files automatically, so vacuuming
regularly is considered good practice, unless the table is only appended
to.

Use `DeltaTable.vacuum` to perform the vacuum operation. Note that to prevent accidental deletion, the function performs a dry-run by default: it will only list the files to be deleted. Pass `dry_run=False` to actually delete files.

The retention window is controlled by the `delta.deletedFileRetentionDuration` table property and defaults to one week. Set it when creating the table:

=== "Python"
    ``` python
    from deltalake import write_deltalake, TableProperty

    write_deltalake(
        "../data/my_table",
        df,
        configuration={TableProperty.DELETED_FILE_RETENTION_DURATION: "interval 30 days"},
    )
    ```

or change it on an existing table:

=== "Python"
    ``` python
    dt.alter.set_table_properties(
        {TableProperty.DELETED_FILE_RETENTION_DURATION: "interval 30 days"}
    )
    ```

The value is an interval string such as `"interval 30 days"`. A longer retention keeps more history available for time travel but uses more storage. Choose a window that is longer than the longest-running job or streaming query against the table: if you run VACUUM while concurrent readers or writers are accessing the table, they may still reference files that VACUUM would then delete, and a streaming query should not stop for longer than this interval.

=== "Python"
    ``` python
    >>> dt = DeltaTable("../rust/tests/data/simple_table")
    >>> dt.vacuum()
    ['../rust/tests/data/simple_table/part-00006-46f2ff20-eb5d-4dda-8498-7bfb2940713b-c000.snappy.parquet',
    '../rust/tests/data/simple_table/part-00190-8ac0ae67-fb1d-461d-a3d3-8dc112766ff5-c000.snappy.parquet',
    '../rust/tests/data/simple_table/part-00164-bf40481c-4afd-4c02-befa-90f056c2d77a-c000.snappy.parquet',
    ...]
    >>> dt.vacuum(dry_run=False) # Don't run this unless you are sure!
    ```
=== "Rust"
    ```rust
    let delta_path = Url::from_directory_path("/rust/tests/data/simple_table").unwrap();
    let mut table = open_table(delta_path).await?;
    let (table, vacuum_metrics) = table.vacuum().with_dry_run(true).await?;
    println!("Files deleted: {:?}", vacuum_metrics.files_deleted);

    let (table, vacuum_metrics) = table.vacuum().with_dry_run(false).await?;
    ```

## Optimizing tables

Optimizing a table compacts small files into larger files to avoid the small file problem. This is especially important for tables that get small amounts of data appended to with high frequency. In addition to compacting small files, you can colocate similar data in the same files with Z Ordering, which allows for better file skipping and faster queries.

A table `dt = DeltaTable(...)` has two methods for optimizing it:

- `dt.optimize.compact()` for compacting small files,
- `dt.optimize.z_order()` to compact and apply Z Ordering.

See the section [Small file compaction](./optimize/small-file-compaction-with-optimize.md) for more information and a detailed example on `compact`, and the section [Z Order](./optimize/delta-lake-z-order.md) for more information on `z_order`.

=== "Python"
    ```python
    dt = DeltaTable(...)
    dt.optimize.compact()
    ```

=== "Rust"
    ```rust
    let delta_path = Url::from_directory_path("./data/simple_table").unwrap();
    let mut table = open_table(delta_path).await?;
    let (table, metrics) = table.optimize().with_type(OptimizeType::Compact).await?;
    ```

## Setting table properties

Table properties control Delta table behavior such as retention intervals, append-only enforcement, Change Data Feed, column mapping, and data skipping. You can set them when creating a table or update them on an existing table.

Use [`TableProperty`][deltalake.TableProperty] in Python (or `deltalake::TableProperty` in Rust) for recognized Delta table property keys instead of hard-coding string names. See the [`TableProperty`][deltalake.TableProperty] API reference for the full list of recognized keys and the [Delta Lake Table Properties Reference](https://docs.delta.io/table-properties/) for protocol semantics.

=== "Python"
    ```python
    from deltalake import DeltaTable, TableProperty, write_deltalake

    # Set properties when creating a new table
    write_deltalake(
        "../data/my_table",
        df,
        configuration={TableProperty.APPEND_ONLY: "true"},
    )

    # Update properties on an existing table
    dt = DeltaTable("../data/my_table")
    dt.alter.set_table_properties(
        {TableProperty.ENABLE_CHANGE_DATA_FEED: "true"}
    )

    # Inspect current table properties
    dt.metadata().configuration
    ```

=== "Rust"
    ```rust
    use std::collections::HashMap;
    use deltalake::{open_table, TableProperty};

    let delta_path = Url::from_directory_path("./data/simple_table").unwrap();
    let table = open_table(delta_path).await?;
    let table = table
        .set_tbl_properties()
        .with_properties(HashMap::from([(
            TableProperty::EnableChangeDataFeed.as_ref().to_string(),
            "true".to_string(),
        )]))
        .await?;
    ```

By default, `set_table_properties` and `DeltaTable.create` reject unrecognized property keys (`raise_if_not_exists=True` / `raise_if_key_not_exists=True`). Pass `False` to store custom, non-Delta metadata keys:

=== "Python"
    ```python
    dt.alter.set_table_properties(
        {"my.custom.property": "value"},
        raise_if_not_exists=False,
    )
    ```

Setting a property that requires protocol capabilities (such as `delta.enableChangeDataFeed`, `delta.enableDeletionVectors`, `delta.columnMapping.mode`, `delta.minReaderVersion`, or `delta.minWriterVersion`) automatically upgrades the table's protocol version in the same commit, and adds the corresponding table features when the table uses reader version 3 or writer version 7 (or when the property itself upgrades the table to those versions).

## Enabling table features

Starting with reader version 3 and writer version 7, the Delta Lake protocol tracks capabilities as explicit [table features](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-features) in the protocol action (`reader_features` and `writer_features`). Inspect a table's current protocol with `dt.protocol()`.

To register a feature in the protocol directly, pass one or more [`TableFeatures`][deltalake.TableFeatures] enum members to [`dt.alter.add_feature`][deltalake.table.TableAlterer.add_feature]:

=== "Python"
    ```python
    from deltalake import DeltaTable, TableFeatures

    dt = DeltaTable("../data/my_table")
    dt.alter.add_feature(
        TableFeatures.AppendOnly,
        allow_protocol_versions_increase=True,
    )
    dt.protocol()
    ```

=== "Rust"
    ```rust
    use deltalake::kernel::TableFeatures;
    use deltalake::open_table;

    let delta_path = Url::from_directory_path("./data/simple_table").unwrap();
    let table = open_table(delta_path).await?;
    let table = table
        .add_feature()
        .with_feature(TableFeatures::AppendOnly)
        .with_allow_protocol_versions_increase(true)
        .await?;
    ```

Keep the following protocol behaviors in mind when using `add_feature`:

- **Explicit protocol upgrade opt-in:** Unlike `set_table_properties`, `add_feature` defaults to `allow_protocol_versions_increase=False`. If the table is not already on reader version 3 (for reader-writer features) and/or writer version 7 (for writer features), pass `allow_protocol_versions_increase=True` or upgrade the protocol first through `set_table_properties`. Protocol upgrades and added features cannot be reversed.
- **Supported vs. active features:** `add_feature` declares that a feature is *supported* by the table's protocol, which does not by itself activate property-controlled features. For example, `TableFeatures.AppendOnly` still requires `delta.appendOnly = "true"` and `TableFeatures.ChangeDataFeed` still requires `delta.enableChangeDataFeed = "true"` to take effect. In most cases, setting the property via `set_table_properties` is simpler because it configures the property and upgrades the protocol together.

!!! warning "Unsupported features block subsequent operations"

    The [`TableFeatures`][deltalake.TableFeatures] enum includes Delta protocol features that `delta-rs` does not yet support for writing (such as `IdentityColumns`, `RowTracking`, and `IcebergCompatV1`). Calling `add_feature` for an unsupported feature succeeds on that commit because the feature is not yet active before the commit, after which subsequent writes (or reads for unsupported reader features) in `delta-rs` will fail with an unsupported table feature error.

    Check the [Delta Lake Feature table](../feature-table.md#table-features) and the [`TableFeatures`][deltalake.TableFeatures] API reference before enabling a feature.

