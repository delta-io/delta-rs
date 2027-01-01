# Delta late feature table

The following section outlines some core features like supported [storage backends](#cloud-integrations)
and [operations](#supported-operations) that can be performed against tables. The state of implementation
of features outlined in the Delta [protocol][protocol] is also [tracked](#protocol-support-level).

### Cloud Integrations

| Storage              | Rust | Python   |
|----------------------|:----:|:--------:|
| Local                |  ✅   |   ✅    |
| S3 - AWS             |  ✅   |   ✅    |
| S3 - MinIO           |  ✅   |   ✅    |
| S3 - R2              |  ✅   |   ✅    |
| Azure Blob           |  ✅   |   ✅    |
| Azure ADLS Gen2      |  ✅   |   ✅    |
| Microsoft OneLake    |  ✅   |   ✅    |
| Google Cloud Storage |  ✅   |   ✅    |
| HDFS                 |  ✅   |   ✅    |
| LakeFS               |  ✅   |   ✅    |

### Supported Operations

| Operation             | Rust | Python | Description                                      |
|-----------------------|:----:|:------:|--------------------------------------------------|
| Create                |  ✅   |   ✅    | Create a new table                             |
| Read                  |  ✅   |   ✅    | Read data from a table                         |
| Vacuum                |  ✅   |   ✅    | Remove unused files and log entries            |
| Delete - predicates   |  ✅   |   ✅    | Delete data based on a predicate               |
| Optimize - compaction |  ✅   |   ✅    | Harmonize the size of data file                |
| Optimize - Z-order    |  ✅   |   ✅    | Place similar data into the same file          |
| Merge                 |  ✅   |   ✅    | Merge a target Delta table with source data    |
| Update                |  ✅   |   ✅    | Update values from a table                     |
| Add Column            |  ✅   |   ✅    | Add new columns or nested fields               |
| Add Feature           |  ✅   |   ✅    | Enable delta table features                    |
| Add Constraints       |  ✅   |   ✅    | Set delta constraints, to verify data on write |
| Drop Constraints      |  ✅   |   ✅    | Removes delta constraints                      |
| Set Table Properties  |  ✅   |   ✅    | Set delta table properties                     |
| Convert to Delta      |  ✅   |   ✅    | Convert parquet table to delta table           |
| FS check              |  ✅   |   ✅    | Remove corrupted files from table              |
| Restore               |  ✅   |   ✅    | Restores table to previous version state       |

### Protocol Support Level

| Writer Version | Requirement                                   | Status |
|----------------|-----------------------------------------------|:------:|
| Version 2      | Append Only Tables                            |   ✅   |
| Version 2      | Column Invariants                             |   ✅   |
| Version 3      | Enforce `delta.checkpoint.writeStatsAsJson`   |   ✅   |
| Version 3      | Enforce `delta.checkpoint.writeStatsAsStruct` |   ✅   |
| Version 3      | CHECK constraints                             |   ✅   |
| Version 4      | Change Data Feed                              |   ✅   |
| Version 4      | Generated Columns                             |   ✅   |
| Version 5      | Column Mapping                                |   ✅   |
| Version 6      | Identity Columns                              |   -    |
| Version 7      | Table Features                                |   ✅   |

| Reader Version | Requirement                         | Status |
|----------------|-------------------------------------|--------|
| Version 2      | Column Mapping                      | ✅     |
| Version 3      | Table Features (requires writer V7) | ✅     |

#### Table Features

The table below tracks support for individual Delta protocol table features in `delta-rs` (protocol reader version 3 and writer version 7). See [Enabling table features](usage/managing-tables.md#enabling-table-features) and the [`TableFeatures`][deltalake.TableFeatures] API reference for Python usage.

| Feature                    | Protocol Name                          | Scope           | Read | Write | Notes                                                                                                                           |
|----------------------------|----------------------------------------|-----------------|:----:|:-----:|---------------------------------------------------------------------------------------------------------------------------------|
| Append-only Tables         | `appendOnly`                           | Writer          | N/A  |  ✅   | Enforced when `delta.appendOnly = "true"`                                                                                       |
| Column Invariants          | `invariants`                           | Writer          | N/A  |  ✅   | Requires `datafusion` feature (enabled in Python)                                                                               |
| CHECK Constraints          | `checkConstraints`                     | Writer          | N/A  |  ✅   | Requires `datafusion` feature (enabled in Python)                                                                               |
| Change Data Feed           | `changeDataFeed`                       | Writer          | N/A  |  ✅   | Requires `datafusion` feature (enabled in Python); CDF readable via `load_cdf()`                                                |
| Generated Columns          | `generatedColumns`                     | Writer          | N/A  |  ✅   | Requires `datafusion` feature (enabled in Python)                                                                               |
| Column Mapping             | `columnMapping`                        | Reader & Writer |  ✅  |  ✅   | Requires `datafusion` feature; in Python use `scan()` or `engine="datafusion"` (not supported by deprecated PyArrow engine)     |
| Deletion Vectors           | `deletionVectors`                      | Reader & Writer |  ✅  |  ✅   | Reads via DataFusion engine (`scan()` / `engine="datafusion"`, `deletion_vectors()`, `load_cdf()`); writes use copy-on-write (does not emit new deletion vectors); not supported by deprecated PyArrow engine or `generate()` |
| Timestamp without Timezone | `timestampNtz`                         | Reader & Writer |  ✅  |  ✅   |                                                                                                                                 |
| Timestamp Nanos            | `timestampNanos`                       | Reader & Writer |  ✅  |  ✅   | Experimental (`nanosecond-timestamps` Cargo feature); call `enable_nanosecond_timestamps()` in Python                           |
| Float16                    | `float16-dev`                          | Reader & Writer |  ✅  |  ✅   | Experimental (`float16-in-dev` Cargo feature); call `enable_float16()` in Python                                                |
| V2 Checkpoint              | `v2Checkpoint`                         | Reader & Writer |  ✅  |  ✅   |                                                                                                                                 |
| Variant Type               | `variantType`, `variantType-preview`   | Reader & Writer |  ✅  |  ✅   | Unshredded `VARIANT`                                                                                                            |
| Domain Metadata            | `domainMetadata`                       | Writer          | N/A  |  ✅   | Writes respect existing domain metadata conflicts without emitting or dropping domain metadata actions                          |
| VACUUM Protocol Check      | `vacuumProtocolCheck`                  | Reader & Writer |  ✅  |  ✅   |                                                                                                                                 |
| In-Commit Timestamps       | `inCommitTimestamp`                    | Writer          | N/A  |  ✅   | Populated on commit when already enabled on a table; enabling on an existing table is not supported                             |
| Checkpoint Protection      | `checkpointProtection`                 | Writer          | N/A  |  ✅   | Write compatible                                                                                                                |
| Catalog-Managed Tables     | `catalogManaged`                       | Reader & Writer |  ✅  |  ✅   | Unity Catalog reads in Python (`storage_options={"catalog_managed": "true"}`); catalog-managed commit writes in Rust            |
| Identity Columns           | `identityColumns`                      | Writer          | N/A  |   -   | Not supported; adding blocks subsequent writes                                                                                  |
| Row Tracking               | `rowTracking`                          | Writer          | N/A  |   -   | Not supported; adding blocks subsequent writes                                                                                  |
| Iceberg Compatibility V1   | `icebergCompatV1`                      | Writer          | N/A  |   -   | Not supported; adding blocks subsequent writes                                                                                  |

[protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
