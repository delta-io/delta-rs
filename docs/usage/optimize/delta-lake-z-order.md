# Delta Lake Z Order

This section explains how to Z Order a Delta table.

Z Ordering colocates similar data in the same files, which allows for better file skipping and faster queries.

Suppose you have a table with `first_name`, `age`, and `country` columns.

If you Z Order the data by the `country` column, then individuals from the same country will be stored in the same files.  When you subsequently query the data for individuals from a given country, it will execute faster because more data can be skipped.

Here's how to Z Order a Delta table:

=== "Python"
    ```python
    dt = DeltaTable("tmp")
    dt.optimize.z_order(["country"])
    ```

=== "Rust"
    ```rust
    let table = open_table(delta_path_url).await?;    
    
    let (table, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["country".to_string()]))
        .await?;
    println!("{:?}", metrics);
    ```

## Z Ordering large partitions

By default, all files in a partition are Z Ordered together in one sort. If a partition is too large to sort with the memory and spill space you have, you can cap the input bytes sorted together. Files are then grouped into bins up to that limit, and each bin is Z Ordered on its own.

=== "Python"
    ```python
    dt.optimize.z_order(["country"], max_input_bytes_per_bin=8 * 1024**3)
    ```

=== "Rust"
    ```rust
    let (table, metrics) = table
        .optimize()
        .with_type(OptimizeType::ZOrder(vec!["country".to_string()]))
        .with_z_order_max_input_bytes_per_bin(NonZeroU64::new(8 * 1024 * 1024 * 1024).unwrap())
        .await?;
    ```

This trades some clustering for the ability to finish. Bins can cover overlapping value ranges, so queries may skip fewer files than after a whole partition Z Order. Up to `max_concurrent_tasks` bins are sorted at the same time, so lower it as well if memory is the constraint. The limit is measured in on-disk file sizes, not memory, and the operation fails if a single file is larger than the limit. With `min_commit_interval` set, earlier bins of a partition may be committed before a later bin fails, leaving the partition partly Z Ordered until the next run.

A rewritten file can be larger than the limit, because each bin's output is written to the target file size and sorted data can compress differently than its inputs. A later run with the same limit can then fail on that file. With `min_commit_interval` set this includes a retry after a bin failed, so recovering can require raising the limit.
