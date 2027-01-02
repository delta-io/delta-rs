use std::collections::{HashMap, HashSet};
use std::fmt::{self, Display};
use std::str::FromStr;

use delta_kernel::schema::{DataType, StructField};
use delta_kernel::table_features::TableFeature;
use serde::{Deserialize, Deserializer, Serialize};

use crate::TableProperty;
use crate::kernel::{DeltaResult, error::Error};
use crate::kernel::{StructType, StructTypeExt, Version};

pub use delta_kernel::actions::{Metadata, Protocol};

/// Please don't use, this API will be leaving shortly!
///
/// Since the adoption of delta-kernel-rs we lost the direct ability to create [Metadata] actions
/// which is required for some use-cases.
///
/// Upstream tracked here: <https://github.com/delta-io/delta-kernel-rs/issues/1055>
pub fn new_metadata(
    schema: &StructType,
    partition_columns: impl IntoIterator<Item = impl ToString>,
    configuration: impl IntoIterator<Item = (impl ToString, impl ToString)>,
) -> DeltaResult<Metadata> {
    // this ugliness is a stop-gap until we resolve: https://github.com/delta-io/delta-kernel-rs/issues/1055
    let value = serde_json::json!({
        "id": uuid::Uuid::new_v4().to_string(),
        "name": None::<String>,
        "description": None::<String>,
        "format": { "provider": "parquet", "options": {} },
        "schemaString": serde_json::to_string(schema)?,
        "partitionColumns": partition_columns.into_iter().map(|c| c.to_string()).collect::<Vec<_>>(),
        "configuration": configuration.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<HashMap<_, _>>(),
        "createdTime": chrono::Utc::now().timestamp_millis(),
    });
    Ok(serde_json::from_value(value)?)
}

/// Extension trait for Metadata action
///
/// This trait is a stop-gap to adopt the Metadata action from delta-kernel-rs
/// while the update / mutation APIs are being implemented. It allows us to implement
/// additional APIs on the Metadata action and hide specifics of how we do the updates.
pub trait MetadataExt {
    /// Return a copy of the metadata with its unique table identifier replaced.
    fn with_table_id(self, table_id: String) -> DeltaResult<Metadata>;

    /// Return a copy of the metadata with the user-facing table name set.
    fn with_name(self, name: String) -> DeltaResult<Metadata>;

    /// Return a copy of the metadata with the table description set.
    fn with_description(self, description: String) -> DeltaResult<Metadata>;

    /// Return a copy of the metadata whose schema string is replaced with `schema`.
    fn with_schema(self, schema: &StructType) -> DeltaResult<Metadata>;

    /// Return a copy of the metadata with a single configuration key set to `value`.
    fn add_config_key(self, key: String, value: String) -> DeltaResult<Metadata>;

    /// Return a copy of the metadata with the given configuration key removed.
    fn remove_config_key(self, key: &str) -> DeltaResult<Metadata>;

    /// Replace the `format.options` map on this metadata.
    fn with_format_options(
        self,
        options: impl IntoIterator<Item = (impl ToString, impl ToString)>,
    ) -> DeltaResult<Metadata>;
}

impl MetadataExt for Metadata {
    fn with_table_id(self, table_id: String) -> DeltaResult<Metadata> {
        let value = serde_json::json!({
            "id": table_id,
            "name": self.name(),
            "description": self.description(),
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(&self.parse_schema().unwrap())?,
            "partitionColumns": self.partition_columns(),
            "configuration": self.configuration(),
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn with_name(self, name: String) -> DeltaResult<Metadata> {
        let value = serde_json::json!({
            "id": self.id(),
            "name": name,
            "description": self.description(),
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(&self.parse_schema().unwrap())?,
            "partitionColumns": self.partition_columns(),
            "configuration": self.configuration(),
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn with_description(self, description: String) -> DeltaResult<Metadata> {
        let value = serde_json::json!({
            "id": self.id(),
            "name": self.name(),
            "description": description,
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(&self.parse_schema().unwrap())?,
            "partitionColumns": self.partition_columns(),
            "configuration": self.configuration(),
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn with_schema(self, schema: &StructType) -> DeltaResult<Metadata> {
        let value = serde_json::json!({
            "id": self.id(),
            "name": self.name(),
            "description": self.description(),
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(schema)?,
            "partitionColumns": self.partition_columns(),
            "configuration": self.configuration(),
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn add_config_key(self, key: String, value: String) -> DeltaResult<Metadata> {
        let mut config = self.configuration().clone();
        config.insert(key, value);
        let value = serde_json::json!({
            "id": self.id(),
            "name": self.name(),
            "description": self.description(),
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(&self.parse_schema().unwrap())?,
            "partitionColumns": self.partition_columns(),
            "configuration": config,
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn remove_config_key(self, key: &str) -> DeltaResult<Metadata> {
        let mut config = self.configuration().clone();
        config.remove(key);
        let value = serde_json::json!({
            "id": self.id(),
            "name": self.name(),
            "description": self.description(),
            "format": { "provider": "parquet", "options": self.format_options() },
            "schemaString": serde_json::to_string(&self.parse_schema().unwrap())?,
            "partitionColumns": self.partition_columns(),
            "configuration": config,
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }

    fn with_format_options(
        self,
        options: impl IntoIterator<Item = (impl ToString, impl ToString)>,
    ) -> DeltaResult<Metadata> {
        let value = serde_json::json!({
            "id": self.id(),
            "name": self.name(),
            "description": self.description(),
            "format": {
                "provider": "parquet",
                "options": options
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<HashMap<String, String>>(),
            },
            "schemaString": serde_json::to_string(
                &self
                    .parse_schema()
                    .map_err(|e| Error::Generic(e.to_string()))?,
            )?,
            "partitionColumns": self.partition_columns(),
            "configuration": self.configuration(),
            "createdTime": self.created_time(),
        });
        Ok(serde_json::from_value(value)?)
    }
}

/// Checks if a datatype matches another type, or any of its inner fields match.
fn matches_datatype(dtype_to_check: &DataType, dtype: &DataType) -> bool {
    match dtype_to_check {
        to_check if dtype == to_check => true,
        DataType::Array(inner) => matches_datatype(inner.element_type(), dtype),
        DataType::Struct(inner) => inner
            .fields()
            .any(|f| matches_datatype(f.data_type(), dtype)),
        DataType::Map(inner) => {
            matches_datatype(inner.key_type(), dtype) || matches_datatype(inner.value_type(), dtype)
        }
        _ => false,
    }
}

/// checks if table contains timestamp_ntz in any field including nested fields.
pub fn contains_timestampntz<'a>(mut fields: impl Iterator<Item = &'a StructField>) -> bool {
    fields.any(|f| matches_datatype(f.data_type(), &DataType::TIMESTAMP_NTZ))
}

#[cfg(feature = "nanosecond-timestamps")]
/// checks if table contains timestamp_nanos or timestamp_nanos_ntz in any
/// field including nested fields. Both primitive types require the same
/// `timestampNanos` table feature.
pub fn contains_timestamp_nanos<'a>(mut fields: impl Iterator<Item = &'a StructField>) -> bool {
    fields.any(|f| {
        matches_datatype(f.data_type(), &DataType::TIMESTAMP_NANOS)
            || matches_datatype(f.data_type(), &DataType::TIMESTAMP_NANOS_NTZ)
    })
}

#[cfg(feature = "float16-in-dev")]
/// Checks if table contains `float16` in any field including nested fields.
pub fn contains_float16<'a>(mut fields: impl Iterator<Item = &'a StructField>) -> bool {
    fields.any(|f| matches_datatype(f.data_type(), &DataType::FLOAT16))
}

/// checks if table contains variant in any field including nested fields.
pub(crate) fn contains_variant<'a>(mut fields: impl Iterator<Item = &'a StructField>) -> bool {
    fn _check_type(dtype: &DataType) -> bool {
        match dtype {
            DataType::Variant(_) => true,
            DataType::Array(inner) => _check_type(inner.element_type()),
            DataType::Struct(inner) => inner.fields().any(|f| _check_type(f.data_type())),
            DataType::Map(inner) => {
                _check_type(inner.key_type()) || _check_type(inner.value_type())
            }
            _ => false,
        }
    }

    fields.any(|f| _check_type(f.data_type()))
}

/// Extension trait for delta-kernel Protocol action.
///
/// Allows us to extend the Protocol struct with additional methods
/// to update the protocol actions.
pub(crate) trait ProtocolExt {
    fn reader_features_set(&self) -> Option<HashSet<TableFeature>>;
    fn writer_features_set(&self) -> Option<HashSet<TableFeature>>;
    fn move_table_properties_into_features(
        self,
        configuration: &HashMap<String, String>,
    ) -> Protocol;
    fn apply_column_metadata_to_protocol(self, schema: &StructType) -> DeltaResult<Protocol>;
    fn apply_properties_to_protocol(
        self,
        new_properties: &HashMap<String, String>,
        raise_if_not_exists: bool,
    ) -> DeltaResult<Protocol>;
}

impl ProtocolExt for Protocol {
    fn reader_features_set(&self) -> Option<HashSet<TableFeature>> {
        self.reader_features()
            .map(|features| features.iter().cloned().collect())
    }

    fn writer_features_set(&self) -> Option<HashSet<TableFeature>> {
        self.writer_features()
            .map(|features| features.iter().cloned().collect())
    }

    fn move_table_properties_into_features(
        self,
        configuration: &HashMap<String, String>,
    ) -> Protocol {
        let mut inner = ProtocolInner::from_kernel(&self);
        inner = inner.move_table_properties_into_features(configuration);
        inner.as_kernel()
    }

    fn apply_column_metadata_to_protocol(self, schema: &StructType) -> DeltaResult<Protocol> {
        let mut inner = ProtocolInner::from_kernel(&self);
        inner = inner.apply_column_metadata_to_protocol(schema)?;
        Ok(inner.as_kernel())
    }

    fn apply_properties_to_protocol(
        self,
        new_properties: &HashMap<String, String>,
        raise_if_not_exists: bool,
    ) -> DeltaResult<Protocol> {
        let mut inner = ProtocolInner::from_kernel(&self);
        inner = inner.apply_properties_to_protocol(new_properties, raise_if_not_exists)?;
        Ok(inner.as_kernel())
    }
}

/// Features that legacy protocol versions above delta-rs's default `(1, 2)` imply, with the lowest
/// reader and writer versions that imply each one, as in the "Reader Version Requirements" and
/// "Writer Version Requirements" tables of PROTOCOL.md. `appendOnly` and `invariants` (writer
/// version 2) are left out so that tables upgraded from the default keep their current feature
/// lists; [`writer_features_for_version`] adds both when properties move a table to writer 7.
const LEGACY_IMPLIED_FEATURES: [(i32, i32, TableFeature); 5] = [
    (1, 3, TableFeature::CheckConstraints),
    (1, 4, TableFeature::ChangeDataFeed),
    (1, 4, TableFeature::GeneratedColumns),
    (2, 5, TableFeature::ColumnMapping),
    (1, 6, TableFeature::IdentityColumns),
];

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// Temporary Shim to facilitate adoption of kernel protocol.
///
/// This is more or less our old local implementation of protocol. We keep it around
/// to use the various update and translation methods defined in this struct and
/// use it to proxy updates to the kernel protocol action.
///
// TODO: Remove once we can use kernel protocol update APIs.
pub(crate) struct ProtocolInner {
    /// The minimum version of the Delta read protocol that a client must implement
    /// in order to correctly read this table
    pub min_reader_version: i32,
    /// The minimum version of the Delta write protocol that a client must implement
    /// in order to correctly write this table
    pub min_writer_version: i32,
    /// A collection of features that a client must implement in order to correctly
    /// read this table (exist only when minReaderVersion is set to 3)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reader_features: Option<HashSet<TableFeature>>,
    /// A collection of features that a client must implement in order to correctly
    /// write this table (exist only when minWriterVersion is set to 7)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub writer_features: Option<HashSet<TableFeature>>,
}

impl Default for ProtocolInner {
    fn default() -> Self {
        Self {
            min_reader_version: 1,
            min_writer_version: 2,
            reader_features: None,
            writer_features: None,
        }
    }
}

impl ProtocolInner {
    /// Create a new protocol action
    #[cfg(test)]
    pub(crate) fn new(min_reader_version: i32, min_writer_version: i32) -> Self {
        Self {
            min_reader_version,
            min_writer_version,
            reader_features: None,
            writer_features: None,
        }
    }

    pub(crate) fn from_kernel(value: &Protocol) -> ProtocolInner {
        // this ugliness is a stop-gap until we resolve: https://github.com/delta-io/delta-kernel-rs/issues/1055
        serde_json::from_value(serde_json::to_value(value).unwrap()).unwrap()
    }

    pub(crate) fn as_kernel(&self) -> Protocol {
        // this ugliness is a stop-gap until we resolve: https://github.com/delta-io/delta-kernel-rs/issues/1055
        serde_json::from_value(serde_json::to_value(self).unwrap())
            .expect("Failed to convert Protocol to a kernel implementation")
    }

    /// Moves a legacy reader protocol to reader version 3, listing the reader features that its
    /// version implied, so that moving to table features keeps them supported
    fn upgrade_to_reader_features(&mut self) {
        if self.min_reader_version >= 3 {
            return;
        }
        let supports_column_mapping = if self.min_reader_version < 2 {
            false
        } else if self.min_writer_version < 7 {
            self.min_writer_version >= 5
        } else {
            self.writer_features
                .as_ref()
                .is_some_and(|features| features.contains(&TableFeature::ColumnMapping))
        };
        let reader_features = self.reader_features.get_or_insert_with(HashSet::new);
        if supports_column_mapping {
            reader_features.insert(TableFeature::ColumnMapping);
        }
        self.min_reader_version = 3;
    }

    /// Moves a legacy writer protocol to writer version 7, listing the writer features that its
    /// versions implied, so that moving to table features keeps them supported
    fn upgrade_to_writer_features(&mut self) {
        if self.min_writer_version >= 7 {
            return;
        }
        let writer_features = self.writer_features.get_or_insert_with(HashSet::new);
        for (min_reader_version, min_writer_version, feature) in &LEGACY_IMPLIED_FEATURES {
            if self.min_writer_version < *min_writer_version {
                continue;
            }
            let reader_supports = if self.min_reader_version < 3 {
                self.min_reader_version >= *min_reader_version
            } else if *min_reader_version == 1 {
                true
            } else {
                self.reader_features
                    .as_ref()
                    .is_some_and(|features| features.contains(feature))
            };
            if reader_supports {
                writer_features.insert(feature.clone());
            }
        }
        self.min_writer_version = 7;
    }

    /// Append the reader features in the protocol action, automatically bumps min_reader_version
    pub fn append_reader_features(
        mut self,
        reader_features: impl IntoIterator<Item = impl Into<TableFeature>>,
    ) -> Self {
        let all_reader_features = reader_features
            .into_iter()
            .map(Into::into)
            .collect::<HashSet<_>>();
        if !all_reader_features.is_empty() {
            self.upgrade_to_reader_features();
            match self.reader_features {
                Some(mut features) => {
                    features.extend(all_reader_features);
                    self.reader_features = Some(features);
                }
                None => self.reader_features = Some(all_reader_features),
            };
        }
        self
    }

    /// Append the writer features in the protocol action, automatically bumps min_writer_version
    pub fn append_writer_features(
        mut self,
        writer_features: impl IntoIterator<Item = impl Into<TableFeature>>,
    ) -> Self {
        let all_writer_features = writer_features
            .into_iter()
            .map(|c| c.into())
            .collect::<HashSet<_>>();
        if !all_writer_features.is_empty() {
            self.upgrade_to_writer_features();
            match self.writer_features {
                Some(mut features) => {
                    features.extend(all_writer_features);
                    self.writer_features = Some(features);
                }
                None => self.writer_features = Some(all_writer_features),
            };
        }
        self
    }

    /// Converts existing properties into features if the reader_version is >=3 or writer_version >=7
    /// only converts features that are "true"
    pub fn move_table_properties_into_features(
        mut self,
        configuration: &HashMap<String, String>,
    ) -> Self {
        fn parse_bool(value: &str) -> bool {
            value.to_ascii_lowercase().parse::<bool>().is_ok_and(|v| v)
        }
        dbg!(&configuration);
        if self.min_writer_version >= 7 {
            // TODO: move this is in future to use delta_kernel::table_properties
            let mut converted_writer_features = configuration
                .iter()
                .filter(|(_, value)| value.to_ascii_lowercase().parse::<bool>().is_ok_and(|v| v))
                .filter_map(|(key, value)| match key.as_str() {
                    "delta.enableChangeDataFeed" if parse_bool(value) => {
                        Some(TableFeature::ChangeDataFeed)
                    }
                    "delta.enableTypeWidening" if parse_bool(value) => {
                        Some(TableFeature::TypeWidening)
                    }
                    "delta.appendOnly" if parse_bool(value) => Some(TableFeature::AppendOnly),
                    "delta.enableDeletionVectors" if parse_bool(value) => {
                        Some(TableFeature::DeletionVectors)
                    }
                    "delta.enableRowTracking" if parse_bool(value) => {
                        Some(TableFeature::RowTracking)
                    }
                    "delta.checkpointPolicy" if value == "v2" => Some(TableFeature::V2Checkpoint),
                    _ => None,
                })
                .collect::<HashSet<TableFeature>>();

            if configuration
                .keys()
                .any(|v| v.starts_with("delta.constraints."))
            {
                converted_writer_features.insert(TableFeature::CheckConstraints);
            }

            match self.writer_features {
                Some(mut features) => {
                    features.extend(converted_writer_features);
                    self.writer_features = Some(features);
                }
                None => self.writer_features = Some(converted_writer_features),
            }
        }
        if self.min_reader_version >= 3 {
            let converted_reader_features = configuration
                .iter()
                .filter_map(|(key, value)| match key.as_str() {
                    "delta.enableDeletionVectors" if parse_bool(value) => {
                        Some(TableFeature::DeletionVectors)
                    }
                    "delta.checkpointPolicy" if value == "v2" => Some(TableFeature::V2Checkpoint),
                    _ => None,
                })
                .collect::<HashSet<TableFeature>>();
            match self.reader_features {
                Some(mut features) => {
                    features.extend(converted_reader_features);
                    self.reader_features = Some(features);
                }
                None => self.reader_features = Some(converted_reader_features),
            }
        }
        self
    }

    /// Will apply the column metadata to the protocol by either bumping the version or setting
    /// features
    pub fn apply_column_metadata_to_protocol(mut self, schema: &StructType) -> DeltaResult<Self> {
        let generated_cols = schema.get_generated_columns()?;
        let invariants = schema.get_invariants()?;
        let contains_timestamp_ntz = self.contains_timestampntz(schema.fields());
        #[cfg(feature = "nanosecond-timestamps")]
        let contains_timestamp_nanos = self.contains_timestamp_nanos(schema.fields());
        let contains_variant = self.contains_variant(schema.fields());

        if contains_timestamp_ntz {
            self = self.enable_timestamp_ntz()
        }

        #[cfg(feature = "nanosecond-timestamps")]
        if contains_timestamp_nanos {
            // Per the protocol RFC, non-timezone timestamps need to be required
            // too, since there will eventually be a
            // nanoseconds-without-timezones primitive type too.
            self = self.enable_timestamp_nanos().enable_timestamp_ntz()
        }
        #[cfg(feature = "float16-in-dev")]
        if contains_float16(schema.fields()) {
            if !crate::kernel::transaction::is_float16_enabled() {
                return Err(Error::Generic(
                    "Unsupported table feature 'float16-dev': experimental float16 support is disabled"
                        .to_string(),
                ));
            }
            self = self.enable_float16();
        }
        if contains_variant {
            self = self.enable_variant_type()
        }

        if !generated_cols.is_empty() {
            self = self.enable_generated_columns()
        }

        if !invariants.is_empty() {
            self = self.enable_invariants()
        }

        Ok(self)
    }

    /// Will apply the properties to the protocol by either bumping the version or setting
    /// features
    pub fn apply_properties_to_protocol(
        mut self,
        new_properties: &HashMap<String, String>,
        raise_if_not_exists: bool,
    ) -> DeltaResult<Self> {
        let original_min_writer_version = self.min_writer_version;
        let mut parsed_properties: HashMap<TableProperty, String> = HashMap::new();

        for (key, value) in new_properties {
            if let Ok(parsed_key) = key.parse::<TableProperty>() {
                parsed_properties.insert(parsed_key, value.to_string());
            } else if raise_if_not_exists {
                return Err(Error::Generic(format!(
                    "Error parsing property '{key}':'{value}'",
                )));
            }
        }

        // Check and update delta.minWriterVersion.
        if let Some(min_writer_version) = parsed_properties.get(&TableProperty::MinWriterVersion) {
            let new_min_writer_version = min_writer_version.parse::<i32>();
            match new_min_writer_version {
                Ok(version) => match version {
                    7 => self.upgrade_to_writer_features(),
                    2..=6 => {
                        if version > self.min_writer_version {
                            self.min_writer_version = version
                        }
                    }
                    _ => {
                        return Err(Error::Generic(format!(
                            "delta.minWriterVersion = '{min_writer_version}' is invalid, valid values are ['2','3','4','5','6','7']"
                        )));
                    }
                },
                Err(_) => {
                    return Err(Error::Generic(format!(
                        "delta.minWriterVersion = '{min_writer_version}' is invalid, valid values are ['2','3','4','5','6','7']"
                    )));
                }
            }
        }

        // Check and update delta.minReaderVersion
        if let Some(min_reader_version) = parsed_properties.get(&TableProperty::MinReaderVersion) {
            let new_min_reader_version = min_reader_version.parse::<i32>();
            match new_min_reader_version {
                Ok(version) => match version {
                    3 => self.upgrade_to_reader_features(),
                    1..=2 => {
                        if version > self.min_reader_version {
                            self.min_reader_version = version
                        }
                    }
                    _ => {
                        return Err(Error::Generic(format!(
                            "delta.minReaderVersion = '{min_reader_version}' is invalid, valid values are ['1','2','3']"
                        )));
                    }
                },
                Err(_) => {
                    return Err(Error::Generic(format!(
                        "delta.minReaderVersion = '{min_reader_version}' is invalid, valid values are ['1','2','3']"
                    )));
                }
            }
        }

        // Check columnMappingMode and bump protocol or add reader/writerFeatures
        if let Some(mode) = parsed_properties.get(&TableProperty::ColumnMappingMode)
            && mode.as_str() != "none"
        {
            if self.min_reader_version >= 3 {
                self.reader_features
                    .get_or_insert_with(HashSet::new)
                    .insert(TableFeature::ColumnMapping);
            } else {
                self.min_reader_version = self.min_reader_version.max(2);
            }
            if self.min_writer_version >= 7 {
                self.writer_features
                    .get_or_insert_with(HashSet::new)
                    .insert(TableFeature::ColumnMapping);
            } else {
                self.min_writer_version = self.min_writer_version.max(5);
            }
        }

        // Check enableChangeDataFeed and bump protocol or add writerFeature if writer versions is >=7
        if let Some(enable_cdf) = parsed_properties.get(&TableProperty::EnableChangeDataFeed) {
            let if_enable_cdf = enable_cdf.to_ascii_lowercase().parse::<bool>();
            match if_enable_cdf {
                Ok(true) => {
                    if self.min_writer_version >= 7 {
                        match self.writer_features {
                            Some(mut features) => {
                                features.insert(TableFeature::ChangeDataFeed);
                                self.writer_features = Some(features);
                            }
                            None => {
                                self.writer_features =
                                    Some(HashSet::from([TableFeature::ChangeDataFeed]))
                            }
                        }
                    } else if self.min_writer_version <= 3 {
                        self.min_writer_version = 4
                    }
                }
                Ok(false) => {}
                _ => {
                    return Err(Error::Generic(format!(
                        "delta.enableChangeDataFeed = '{enable_cdf}' is invalid, valid values are ['true']"
                    )));
                }
            }
        }

        if let Some(enable_dv) = parsed_properties.get(&TableProperty::EnableDeletionVectors) {
            let if_enable_dv = enable_dv.to_ascii_lowercase().parse::<bool>();
            match if_enable_dv {
                Ok(true) => {
                    self.upgrade_to_reader_features();
                    self.upgrade_to_writer_features();
                    self.reader_features
                        .get_or_insert_with(HashSet::new)
                        .insert(TableFeature::DeletionVectors);
                    self.writer_features
                        .get_or_insert_with(HashSet::new)
                        .insert(TableFeature::DeletionVectors);
                }
                Ok(false) => {}
                _ => {
                    return Err(Error::Generic(format!(
                        "delta.enableDeletionVectors = '{enable_dv}' is invalid, valid values are ['true']"
                    )));
                }
            }
        }

        // Check enableTypeWidening and promote the protocol to writer table features.
        if let Some(enable_tw) = parsed_properties.get(&TableProperty::EnableTypeWidening) {
            let if_enable_tw = enable_tw.to_ascii_lowercase().parse::<bool>();
            match if_enable_tw {
                Ok(true) => {
                    self.upgrade_to_reader_features();
                    self.upgrade_to_writer_features();
                    self.writer_features
                        .get_or_insert_with(HashSet::new)
                        .insert(TableFeature::TypeWidening);
                    self.reader_features
                        .get_or_insert_with(HashSet::new)
                        .insert(TableFeature::TypeWidening);
                }
                Ok(false) => {}
                _ => {
                    return Err(Error::Generic(format!(
                        "delta.enableTypeWidening = '{enable_tw}' is invalid, valid values are ['true']"
                    )));
                }
            }
        }

        // If the minWriterVersion has been set to 7 then there are additional writer features
        // which must be applied
        if self.min_writer_version >= 7
            && original_min_writer_version < 7
            && let Some(features) = writer_features_for_version(self.min_writer_version)
        {
            self = self.append_writer_features(features);
            // When setting the minWriterVersion the minReaderVersion must necessarily come up to
            // version 2 if it's not already there
            if self.min_reader_version < 2 {
                self.min_reader_version = 2;
            }
        }
        // minReaderVersion 3 needs a readerFeatures list, but it lists only the features the table
        // uses, so it can be empty
        if self.min_reader_version >= 3 && self.reader_features.is_none() {
            self.reader_features = Some(HashSet::new());
        }
        Ok(self)
    }

    /// checks if table contains timestamp_ntz in any field including nested fields.
    fn contains_timestampntz<'a>(&self, fields: impl Iterator<Item = &'a StructField>) -> bool {
        contains_timestampntz(fields)
    }

    /// checks if table contains variant in any field including nested fields.
    fn contains_variant<'a>(&self, fields: impl Iterator<Item = &'a StructField>) -> bool {
        contains_variant(fields)
    }

    /// Enable timestamp_ntz in the protocol
    fn enable_timestamp_ntz(mut self) -> Self {
        self = self.append_reader_features([TableFeature::TimestampWithoutTimezone]);
        self = self.append_writer_features([TableFeature::TimestampWithoutTimezone]);
        self
    }

    #[cfg(feature = "nanosecond-timestamps")]
    /// checks if table contains timestamp_nanos in any field including nested fields.
    fn contains_timestamp_nanos<'a>(&self, fields: impl Iterator<Item = &'a StructField>) -> bool {
        contains_timestamp_nanos(fields)
    }

    #[cfg(feature = "nanosecond-timestamps")]
    /// Enable timestamp_nanos in the protocol
    fn enable_timestamp_nanos(mut self) -> Self {
        self = self.append_reader_features([TableFeature::TimestampNanos]);
        self = self.append_writer_features([TableFeature::TimestampNanos]);
        self
    }

    #[cfg(feature = "float16-in-dev")]
    /// Enable `float16-dev` in the protocol
    fn enable_float16(mut self) -> Self {
        self = self.append_reader_features([TableFeature::Float16Dev]);
        self = self.append_writer_features([TableFeature::Float16Dev]);
        self
    }

    /// Enable variantType in the protocol
    fn enable_variant_type(mut self) -> Self {
        self = self.append_reader_features([TableFeature::VariantType]);
        self = self.append_writer_features([TableFeature::VariantType]);
        self
    }

    /// Enabled generated columns
    fn enable_generated_columns(mut self) -> Self {
        if self.min_writer_version < 4 {
            self.min_writer_version = 4;
        }
        if self.min_writer_version >= 7 {
            self = self.append_writer_features([TableFeature::GeneratedColumns]);
        }
        self
    }

    /// Enabled generated columns
    fn enable_invariants(mut self) -> Self {
        if self.min_writer_version >= 7 {
            self = self.append_writer_features([TableFeature::Invariants]);
        }
        self
    }
}

/// High level table features
#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq, Hash)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum TableFeatures {
    /// Mapping of one column to another
    ColumnMapping,
    /// Deletion vectors for merge, update, delete
    DeletionVectors,
    /// timestamps without timezone support
    #[serde(rename = "timestampNtz")]
    TimestampWithoutTimezone,
    #[cfg(feature = "nanosecond-timestamps")]
    #[serde(rename = "timestampNanos")]
    /// Timestamps that are nanosecond resolution
    TimestampNanos,
    #[cfg(feature = "float16-in-dev")]
    #[serde(rename = "float16-dev")]
    /// Experimental `float16` primitive data type
    Float16Dev,
    /// version 2 of checkpointing
    V2Checkpoint,
    /// Append Only Tables
    AppendOnly,
    /// Table invariants
    Invariants,
    /// Check constraints on columns
    CheckConstraints,
    /// CDF on a table
    ChangeDataFeed,
    /// allow to change columns
    TypeWidening,
    /// Columns with generated values
    GeneratedColumns,
    /// ID Columns
    IdentityColumns,
    /// Row tracking on tables
    RowTracking,
    /// domain specific metadata
    DomainMetadata,
    /// Iceberg compatibility support
    IcebergCompatV1,
    /// Variant type support
    VariantType,
    /// Preview variant type support
    VariantTypePreview,
    /// Preview shredded variant support
    VariantShreddingPreview,
    /// Support for materializing partition column values into data files.
    MaterializePartitionColumns,
}

impl FromStr for TableFeatures {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "columnMapping" => Ok(TableFeatures::ColumnMapping),
            "deletionVectors" => Ok(TableFeatures::DeletionVectors),
            "timestampNtz" => Ok(TableFeatures::TimestampWithoutTimezone),
            #[cfg(feature = "nanosecond-timestamps")]
            "timestampNanos" => Ok(TableFeatures::TimestampNanos),
            #[cfg(feature = "float16-in-dev")]
            "float16-dev" => Ok(TableFeatures::Float16Dev),
            "v2Checkpoint" => Ok(TableFeatures::V2Checkpoint),
            "appendOnly" => Ok(TableFeatures::AppendOnly),
            "invariants" => Ok(TableFeatures::Invariants),
            "checkConstraints" => Ok(TableFeatures::CheckConstraints),
            "changeDataFeed" => Ok(TableFeatures::ChangeDataFeed),
            "typeWidening" => Ok(TableFeatures::TypeWidening),
            "generatedColumns" => Ok(TableFeatures::GeneratedColumns),
            "identityColumns" => Ok(TableFeatures::IdentityColumns),
            "rowTracking" => Ok(TableFeatures::RowTracking),
            "domainMetadata" => Ok(TableFeatures::DomainMetadata),
            "icebergCompatV1" => Ok(TableFeatures::IcebergCompatV1),
            "variantType" => Ok(TableFeatures::VariantType),
            "variantType-preview" => Ok(TableFeatures::VariantTypePreview),
            "variantShredding-preview" => Ok(TableFeatures::VariantShreddingPreview),
            "materializePartitionColumns" => Ok(TableFeatures::MaterializePartitionColumns),
            _ => Err(()),
        }
    }
}

impl AsRef<str> for TableFeatures {
    fn as_ref(&self) -> &str {
        match self {
            TableFeatures::ColumnMapping => "columnMapping",
            TableFeatures::DeletionVectors => "deletionVectors",
            TableFeatures::TimestampWithoutTimezone => "timestampNtz",
            #[cfg(feature = "nanosecond-timestamps")]
            TableFeatures::TimestampNanos => "timestampNanos",
            #[cfg(feature = "float16-in-dev")]
            TableFeatures::Float16Dev => "float16-dev",
            TableFeatures::V2Checkpoint => "v2Checkpoint",
            TableFeatures::AppendOnly => "appendOnly",
            TableFeatures::Invariants => "invariants",
            TableFeatures::CheckConstraints => "checkConstraints",
            TableFeatures::ChangeDataFeed => "changeDataFeed",
            TableFeatures::TypeWidening => "typeWidening",
            TableFeatures::GeneratedColumns => "generatedColumns",
            TableFeatures::IdentityColumns => "identityColumns",
            TableFeatures::RowTracking => "rowTracking",
            TableFeatures::DomainMetadata => "domainMetadata",
            TableFeatures::IcebergCompatV1 => "icebergCompatV1",
            TableFeatures::VariantType => "variantType",
            TableFeatures::VariantTypePreview => "variantType-preview",
            TableFeatures::VariantShreddingPreview => "variantShredding-preview",
            TableFeatures::MaterializePartitionColumns => "materializePartitionColumns",
        }
    }
}

impl fmt::Display for TableFeatures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_ref())
    }
}

impl From<&TableFeatures> for TableFeature {
    fn from(value: &TableFeatures) -> Self {
        TableFeature::from(value.as_ref())
    }
}

impl TableFeatures {
    /// Convert table feature to respective reader or/and write feature
    pub fn to_reader_writer_features(&self) -> (Option<TableFeature>, Option<TableFeature>) {
        let feature = TableFeature::from(self);
        // Classify features based on their type
        // Writer-only features
        match feature {
            TableFeature::AppendOnly
            | TableFeature::Invariants
            | TableFeature::CheckConstraints
            | TableFeature::ChangeDataFeed
            | TableFeature::GeneratedColumns
            | TableFeature::IdentityColumns
            | TableFeature::InCommitTimestamp
            | TableFeature::RowTracking
            | TableFeature::DomainMetadata
            | TableFeature::IcebergCompatV1
            | TableFeature::IcebergCompatV2
            | TableFeature::ClusteredTable
            | TableFeature::MaterializePartitionColumns => (None, Some(feature)),

            // ReaderWriter features
            TableFeature::CatalogManaged
            | TableFeature::CatalogOwnedPreview
            | TableFeature::ColumnMapping
            | TableFeature::DeletionVectors
            | TableFeature::TimestampWithoutTimezone
            | TableFeature::TypeWidening
            | TableFeature::TypeWideningPreview
            | TableFeature::V2Checkpoint
            | TableFeature::VacuumProtocolCheck
            | TableFeature::VariantType
            | TableFeature::VariantTypePreview
            | TableFeature::VariantShreddingPreview => (Some(feature.clone()), Some(feature)),

            // Optional ReaderWriter features
            #[cfg(feature = "nanosecond-timestamps")]
            TableFeature::TimestampNanos => (Some(feature.clone()), Some(feature)),
            #[cfg(feature = "float16-in-dev")]
            TableFeature::Float16Dev => (Some(feature.clone()), Some(feature)),

            // Unknown features
            TableFeature::Unknown(_) => (None, None),
            others => {
                panic!("This table has unsupported table features: {others:?}");
            }
        }
    }
}

///Storage type of deletion vector
#[derive(Serialize, Deserialize, Copy, Clone, Debug, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum StorageType {
    /// Stored at relative path derived from a UUID.
    #[serde(rename = "u")]
    #[default]
    UuidRelativePath,
    /// Stored as inline string.
    #[serde(rename = "i")]
    Inline,
    /// Stored at an absolute path.
    #[serde(rename = "p")]
    AbsolutePath,
}

impl FromStr for StorageType {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "u" => Ok(Self::UuidRelativePath),
            "i" => Ok(Self::Inline),
            "p" => Ok(Self::AbsolutePath),
            _ => Err(Error::DeletionVector(format!(
                "Unknown storage format: '{s}'."
            ))),
        }
    }
}

impl AsRef<str> for StorageType {
    fn as_ref(&self) -> &str {
        match self {
            Self::UuidRelativePath => "u",
            Self::Inline => "i",
            Self::AbsolutePath => "p",
        }
    }
}

impl Display for StorageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_ref())
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
/// Defines a deletion vector
pub struct DeletionVectorDescriptor {
    /// A single character to indicate how to access the DV. Legal options are: ['u', 'i', 'p'].
    pub storage_type: StorageType,

    /// Three format options are currently proposed:
    /// - If `storageType = 'u'` then `<random prefix - optional><base85 encoded uuid>`:
    ///   The deletion vector is stored in a file with a path relative to the data
    ///   directory of this Delta table, and the file name can be reconstructed from
    ///   the UUID. See Derived Fields for how to reconstruct the file name. The random
    ///   prefix is recovered as the extra characters before the (20 characters fixed length) uuid.
    /// - If `storageType = 'i'` then `<base85 encoded bytes>`: The deletion vector
    ///   is stored inline in the log. The format used is the `RoaringBitmapArray`
    ///   format also used when the DV is stored on disk and described in [Deletion Vector Format].
    /// - If `storageType = 'p'` then `<absolute path>`: The DV is stored in a file with an
    ///   absolute path given by this path, which has the same format as the `path` field
    ///   in the `add`/`remove` actions.
    ///
    /// [Deletion Vector Format]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#Deletion-Vector-Format
    pub path_or_inline_dv: String,

    /// Start of the data for this DV in number of bytes from the beginning of the file it is stored in.
    /// Always None (absent in JSON) when `storageType = 'i'`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<i32>,

    /// Size of the serialized DV in bytes (raw data size, i.e. before base85 encoding, if inline).
    pub size_in_bytes: i32,

    /// Number of rows the given DV logically removes from the file.
    pub cardinality: i64,
}

impl TryFrom<DeletionVectorDescriptor>
    for delta_kernel::actions::deletion_vector::DeletionVectorDescriptor
{
    type Error = delta_kernel::KernelError;

    fn try_from(dv: DeletionVectorDescriptor) -> Result<Self, Self::Error> {
        use delta_kernel::actions::deletion_vector::DeletionVectorStorageType;

        let storage_type = match dv.storage_type {
            StorageType::UuidRelativePath => DeletionVectorStorageType::PersistedRelative,
            StorageType::Inline => DeletionVectorStorageType::Inline,
            StorageType::AbsolutePath => DeletionVectorStorageType::PersistedAbsolute,
        };

        Self::try_new(
            storage_type,
            dv.path_or_inline_dv,
            dv.offset,
            dv.size_in_bytes,
            dv.cardinality,
        )
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
#[serde(rename_all = "camelCase")]
/// Defines an add action
pub struct Add {
    /// A relative path to a data file from the root of the table or an absolute path to a file
    /// that should be added to the table. The path is a URI as specified by
    /// [RFC 2396 URI Generic Syntax], which needs to be decoded to get the data file path.
    ///
    /// [RFC 2396 URI Generic Syntax]: https://www.ietf.org/rfc/rfc2396.txt
    #[serde(with = "serde_path")]
    pub path: String,

    /// A map from partition column to value for this logical file.
    pub partition_values: HashMap<String, Option<String>>,

    /// The size of this data file in bytes
    pub size: i64,

    /// The time this logical file was created, as milliseconds since the epoch.
    pub modification_time: i64,

    /// When `false` the logical file must already be present in the table or the records
    /// in the added file must be contained in one or more remove actions in the same version.
    pub data_change: bool,

    /// Contains [statistics] (e.g., count, min/max values for columns) about the data in this logical file.
    ///
    /// [statistics]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md#Per-file-Statistics
    pub stats: Option<String>,

    /// Map containing metadata about this logical file.
    pub tags: Option<HashMap<String, Option<String>>>,

    #[serde(skip_serializing_if = "Option::is_none")]
    /// Information about deletion vector (DV) associated with this add action
    pub deletion_vector: Option<DeletionVectorDescriptor>,

    /// Default generated Row ID of the first row in the file. The default generated Row IDs
    /// of the other rows in the file can be reconstructed by adding the physical index of the
    /// row within the file to the base Row ID
    pub base_row_id: Option<i64>,

    /// First commit version in which an add action with the same path was committed to the table.
    pub default_row_commit_version: Option<i64>,

    /// The name of the clustering implementation
    pub clustering_provider: Option<String>,
}

/// Represents a tombstone (deleted file) in the Delta log.
#[derive(Serialize, Deserialize, Debug, Clone, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Remove {
    /// A relative path to a data file from the root of the table or an absolute path to a file
    /// that should be removed from the table. The path is a URI as specified by
    /// [RFC 2396 URI Generic Syntax], which needs to be decoded to get the data file path.
    ///
    /// [RFC 2396 URI Generic Syntax]: https://www.ietf.org/rfc/rfc2396.txt
    #[serde(with = "serde_path")]
    pub path: String,

    /// When `false` the records in the removed file must be contained
    /// in one or more add file actions in the same version
    pub data_change: bool,

    /// The time the deletion occurred, represented as milliseconds since the epoch
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletion_timestamp: Option<i64>,

    /// When true the fields `partition_values`, `size`, and `tags` are present
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extended_file_metadata: Option<bool>,

    /// A map from partition column to value for this logical file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_values: Option<HashMap<String, Option<String>>>,

    /// The size of this data file in bytes
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<i64>,

    /// Map containing metadata about this logical file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, Option<String>>>,

    /// Information about deletion vector (DV) associated with this remove action
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletion_vector: Option<DeletionVectorDescriptor>,

    /// Default generated Row ID of the first row in the file. The default generated Row IDs
    /// of the other rows in the file can be reconstructed by adding the physical index of the
    /// row within the file to the base Row ID
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_row_id: Option<i64>,

    /// First commit version in which an add action with the same path was committed to the table.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_row_commit_version: Option<i64>,
}

/// Delta AddCDCFile action that describes a parquet CDC data file.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AddCDCFile {
    /// A relative path, from the root of the table, or an
    /// absolute path to a CDC file
    #[serde(with = "serde_path")]
    pub path: String,

    /// The size of this file in bytes
    pub size: i64,

    /// A map from partition column to value for this file
    pub partition_values: HashMap<String, Option<String>>,

    /// Should always be set to false because they do not change the underlying data of the table
    pub data_change: bool,

    /// Map containing metadata about this file
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, Option<String>>>,
}

/// Action used by streaming systems to track progress using application-specific versions to
/// enable idempotency.
#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Transaction {
    /// A unique identifier for the application performing the transaction.
    pub app_id: String,

    /// An application-specific numeric identifier for this transaction.
    pub version: i64,

    /// The time when this transaction action was created in milliseconds since the Unix epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_updated: Option<i64>,
}

impl Transaction {
    /// Create a new application transactions. See [`Txn`] for details.
    pub fn new(app_id: impl ToString, version: i64) -> Self {
        Self::new_with_last_update(app_id, version, None)
    }

    /// Create a new application transactions. See [`Txn`] for details.
    pub fn new_with_last_update(
        app_id: impl ToString,
        version: i64,
        last_updated: Option<i64>,
    ) -> Self {
        Transaction {
            app_id: app_id.to_string(),
            version,
            last_updated,
        }
    }
}

/// The commitInfo is a fairly flexible action within the delta specification, where arbitrary data can be stored.
/// However, the reference implementation as well as delta-rs store useful information that may for instance
/// allow us to be more permissive in commit conflict resolution.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommitInfo {
    /// Timestamp in millis when the commit was created
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,

    /// Same as timestamp above, but cooler
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_commit_timestamp: Option<i64>,

    /// Id of the user invoking the commit
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,

    /// Name of the user invoking the commit
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_name: Option<String>,

    /// The operation performed during the
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,

    /// Parameters used for table operation
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_parameters: Option<HashMap<String, serde_json::Value>>,

    /// Version of the table when the operation was started
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_version: Option<Version>,

    /// The isolation level of the commit; `None` if absent or not a level this crate models
    #[serde(
        default,
        deserialize_with = "deserialize_isolation_level",
        skip_serializing_if = "Option::is_none"
    )]
    pub isolation_level: Option<IsolationLevel>,

    /// TODO
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_blind_append: Option<bool>,

    /// Delta engine which created the commit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine_info: Option<String>,

    /// Unique identifier of the transaction that created the commit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_id: Option<String>,

    /// Additional provenance information for the commit
    #[serde(flatten, default)]
    pub info: HashMap<String, serde_json::Value>,

    /// User defined metadata
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_metadata: Option<String>,
}

/// `commitInfo` may hold any valid JSON (PROTOCOL.md), and other engines write isolation levels
/// this crate does not model, so an unrecognized value reads as `None` rather than an error.
fn deserialize_isolation_level<'de, D>(deserializer: D) -> Result<Option<IsolationLevel>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(value.and_then(|value| IsolationLevel::deserialize(value).ok()))
}

/// The domain metadata action contains a configuration (string) for a named metadata domain
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DomainMetadata {
    /// Identifier for this domain (system or user-provided)
    pub domain: String,

    /// String containing configuration for the metadata domain
    pub configuration: String,

    /// When `true` the action serves as a tombstone
    pub removed: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
/// This action is only allowed in checkpoints following V2 spec. It describes the details about the checkpoint.
pub struct CheckpointMetadata {
    /// The flavor of the V2 checkpoint. Allowed values: "flat".
    pub flavor: String,

    /// Map containing any additional metadata about the v2 spec checkpoint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, Option<String>>>,
}

/// The sidecar action references a sidecar file which provides some of the checkpoint's file actions.
/// This action is only allowed in checkpoints following V2 spec.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Sidecar {
    /// The name of the sidecar file (not a path).
    /// The file must reside in the _delta_log/_sidecars directory.
    pub file_name: String,

    /// The size of the sidecar file in bytes
    pub size_in_bytes: i64,

    /// The time this sidecar file was created, as milliseconds since the epoch.
    pub modification_time: i64,

    /// Type of sidecar. Valid values are: "fileaction".
    /// This could be extended in future to allow different kinds of sidecars.
    #[serde(rename = "type")]
    pub sidecar_type: String,

    /// Map containing any additional metadata about the checkpoint sidecar file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, Option<String>>>,
}

#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
/// The isolation level applied during transaction
#[derive(Default)]
#[non_exhaustive]
pub enum IsolationLevel {
    /// The strongest isolation level. It ensures that committed write operations
    /// and all reads are Serializable. Operations are allowed as long as there
    /// exists a serial sequence of executing them one-at-a-time that generates
    /// the same outcome as that seen in the table. For the write operations,
    /// the serial sequence is exactly the same as that seen in the table’s history.
    #[default]
    Serializable,

    /// A weaker isolation level than Serializable. It ensures only that the write
    /// operations (that is, not reads) are serializable. However, this is still stronger
    /// than Snapshot isolation. WriteSerializable is the default isolation level because
    /// it provides great balance of data consistency and availability for most common operations.
    WriteSerializable,

    /// SnapshotIsolation is a guarantee that all reads made in a transaction will see a consistent
    /// snapshot of the database (in practice it reads the last committed values that existed at the
    /// time it started), and the transaction itself will successfully commit only if no updates
    /// it has made conflict with any concurrent updates made since that snapshot.
    SnapshotIsolation,
}

// Spark assumes Serializable as default isolation level
// https://github.com/delta-io/delta/blob/abb171c8401200e7772b27e3be6ea8682528ac72/core/src/main/scala/org/apache/spark/sql/delta/OptimisticTransaction.scala#L1023

impl AsRef<str> for IsolationLevel {
    fn as_ref(&self) -> &str {
        match self {
            Self::Serializable => "Serializable",
            Self::WriteSerializable => "WriteSerializable",
            Self::SnapshotIsolation => "SnapshotIsolation",
        }
    }
}

impl FromStr for IsolationLevel {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "serializable" => Ok(Self::Serializable),
            "writeserializable" | "write_serializable" => Ok(Self::WriteSerializable),
            "snapshotisolation" | "snapshot_isolation" => Ok(Self::SnapshotIsolation),
            _ => Err(Error::Generic("Invalid string for IsolationLevel".into())),
        }
    }
}

pub(crate) mod serde_path {
    use std::str::Utf8Error;

    use percent_encoding::percent_decode_str;
    use percent_encoding_rfc3986::{AsciiSet, CONTROLS, utf8_percent_encode};
    use serde::{self, Deserialize, Deserializer, Serialize, Serializer};

    pub fn deserialize<'de, D>(deserializer: D) -> Result<String, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        decode_path(&s).map_err(serde::de::Error::custom)
    }

    pub fn serialize<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let encoded = encode_path(value);
        String::serialize(&encoded, serializer)
    }

    pub const _DELIMITER: &str = "/";
    /// The path delimiter as a single byte
    pub const _DELIMITER_BYTE: u8 = _DELIMITER.as_bytes()[0];

    /// Characters we want to encode.
    ///
    /// Paths are URIs, so the hierarchy delimiter stays literal. Partition values are single
    /// strings and go through the stricter set in [`crate::kernel::scalars`] instead.
    const INVALID: &AsciiSet = &CONTROLS
        // The delimiter we are reserving for internal hierarchy
        // .add(DELIMITER_BYTE)
        // RFC 2396 excludes the space from URIs and CONTROLS does not cover it, see #4304
        .add(b' ')
        // Characters AWS recommends avoiding for object keys
        // https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingMetadata.html
        .add(b'\\')
        .add(b'{')
        .add(b'^')
        .add(b'}')
        .add(b'%')
        .add(b'`')
        .add(b']')
        .add(b'"')
        .add(b'>')
        .add(b'[')
        // .add(b'~')
        .add(b'<')
        .add(b'#')
        .add(b'|')
        // Characters Google Cloud Storage recommends avoiding for object names
        // https://cloud.google.com/storage/docs/naming-objects
        .add(b'\r')
        .add(b'\n')
        .add(b'*')
        .add(b'?');

    pub(crate) fn encode_path(path: &str) -> String {
        utf8_percent_encode(path, INVALID).to_string()
    }

    // rfc3986's percent_decode_str is fallible, so decoding stays on the url spec crate.
    pub fn decode_path(path: &str) -> Result<String, Utf8Error> {
        Ok(percent_decode_str(path).decode_utf8()?.to_string())
    }
}

/// Determine required writer features for a given writer version
pub(crate) fn writer_features_for_version(
    writer_version: i32,
) -> Option<Vec<delta_kernel::table_features::TableFeature>> {
    if writer_version >= 7 {
        // For writer version 7+, include common features
        Some(vec![
            delta_kernel::table_features::TableFeature::Invariants,
            delta_kernel::table_features::TableFeature::AppendOnly,
        ])
    } else {
        // No special features needed for older versions
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::PrimitiveType;

    #[test]
    fn test_primitive() {
        let types: PrimitiveType = serde_json::from_str("\"string\"").unwrap();
        println!("{types:?}");
    }

    fn nested_in_maps(dtype: DataType) -> Vec<DataType> {
        use delta_kernel::schema::{ArrayType, MapType};
        let map_key = DataType::Map(Box::new(MapType::new(
            dtype.clone(),
            DataType::STRING,
            true,
        )));
        let map_value = DataType::Map(Box::new(MapType::new(DataType::STRING, dtype, true)));
        let array_of_map = DataType::Array(Box::new(ArrayType::new(map_value.clone(), true)));
        vec![map_key, map_value, array_of_map]
    }

    #[test]
    fn test_contains_timestampntz_in_map() {
        for dtype in nested_in_maps(DataType::TIMESTAMP_NTZ) {
            let field = StructField::nullable("c", dtype.clone());
            assert!(contains_timestampntz(std::iter::once(&field)), "{dtype:?}");
        }
        let field = StructField::nullable("c", nested_in_maps(DataType::TIMESTAMP).remove(0));
        assert!(!contains_timestampntz(std::iter::once(&field)));
    }

    #[cfg(feature = "nanosecond-timestamps")]
    #[test]
    fn test_contains_timestamp_nanos_in_map() {
        for dtype in nested_in_maps(DataType::TIMESTAMP_NANOS_NTZ) {
            let field = StructField::nullable("c", dtype.clone());
            assert!(
                contains_timestamp_nanos(std::iter::once(&field)),
                "{dtype:?}"
            );
        }
    }

    #[cfg(feature = "float16-in-dev")]
    #[test]
    fn test_contains_float16() {
        use delta_kernel::schema::{ArrayType, MapType};

        let fields = [StructField::nullable("x", DataType::FLOAT16)];
        assert!(contains_float16(fields.iter()));
        let fields = [StructField::nullable(
            "xs",
            ArrayType::new(DataType::FLOAT16, true),
        )];
        assert!(contains_float16(fields.iter()));
        let fields = [StructField::nullable(
            "m",
            MapType::new(DataType::STRING, DataType::FLOAT16, true),
        )];
        assert!(contains_float16(fields.iter()));
        let fields = [StructField::nullable(
            "s",
            StructType::try_new([StructField::nullable("inner", DataType::FLOAT16)]).unwrap(),
        )];
        assert!(contains_float16(fields.iter()));

        let fields = [
            StructField::nullable("a", DataType::FLOAT),
            StructField::nullable("b", ArrayType::new(DataType::DOUBLE, true)),
        ];
        assert!(!contains_float16(fields.iter()));
    }

    #[cfg(feature = "float16-in-dev")]
    #[test]
    fn test_float16_table_feature_name() {
        let feature = TableFeatures::from_str("float16-dev").unwrap();
        assert_eq!(feature, TableFeatures::Float16Dev);
        assert_eq!(feature.as_ref(), "float16-dev");
        assert_eq!(
            feature.to_reader_writer_features(),
            (
                Some(TableFeature::Float16Dev),
                Some(TableFeature::Float16Dev)
            )
        );
    }

    #[cfg(feature = "float16-in-dev")]
    #[serial_test::serial(float16_flag)]
    #[test]
    fn test_apply_column_metadata_float16_runtime_toggle() {
        struct ResetGuard;
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                crate::kernel::transaction::set_float16_enabled(true);
            }
        }
        let _guard = ResetGuard;

        let schema = StructType::try_new([StructField::nullable("x", DataType::FLOAT16)]).unwrap();

        crate::kernel::transaction::set_float16_enabled(false);
        let err = ProtocolInner::default()
            .apply_column_metadata_to_protocol(&schema)
            .unwrap_err();
        assert!(err.to_string().contains("float16-dev"), "{err}");

        crate::kernel::transaction::set_float16_enabled(true);
        let protocol = ProtocolInner::default()
            .apply_column_metadata_to_protocol(&schema)
            .unwrap()
            .as_kernel();
        assert!(
            protocol
                .reader_features()
                .unwrap_or_default()
                .contains(&TableFeature::Float16Dev)
        );
        assert!(
            protocol
                .writer_features()
                .unwrap_or_default()
                .contains(&TableFeature::Float16Dev)
        );
    }

    #[test]
    fn test_deserialize_protocol() {
        // protocol json data
        let raw = serde_json::json!(
            {
              "minReaderVersion": 3,
              "minWriterVersion": 7,
              "readerFeatures": ["catalogOwned"],
              "writerFeatures": ["catalogOwned", "invariants", "appendOnly"]
            }
        );
        let protocol: Protocol = serde_json::from_value(raw).unwrap();
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert_eq!(
            protocol.reader_features(),
            Some(vec![TableFeature::Unknown("catalogOwned".to_owned())].as_slice())
        );
        assert_eq!(
            protocol.writer_features(),
            Some(
                vec![
                    TableFeature::Unknown("catalogOwned".to_owned()),
                    TableFeature::Invariants,
                    TableFeature::AppendOnly
                ]
                .as_slice()
            )
        );
    }

    #[test]
    fn test_serialize_add_path_encodes_space() {
        let add = Add {
            path: "year=2021/part 0.parquet".to_string(),
            ..Default::default()
        };

        let value = serde_json::to_value(&add).unwrap();
        assert_eq!(value["path"], "year=2021/part%200.parquet");
    }

    #[test]
    fn test_serialize_remove_and_cdc_path_encodes_space() {
        let remove = Remove {
            path: "part 1.parquet".to_string(),
            ..Default::default()
        };
        let cdc = AddCDCFile {
            path: "_change_data/part 2.parquet".to_string(),
            ..Default::default()
        };

        assert_eq!(
            serde_json::to_value(&remove).unwrap()["path"],
            "part%201.parquet"
        );
        assert_eq!(
            serde_json::to_value(&cdc).unwrap()["path"],
            "_change_data/part%202.parquet"
        );
    }

    #[test]
    fn test_serialize_path_preserves_hive_partition_delimiters() {
        // A path is a multi segment URI, so encoding the delimiter or the `=` of a hive style
        // directory would point the action at a file that does not exist.
        let add = Add {
            path: "year=2020/month=2/day=3/part-00000-abc.snappy.parquet".to_string(),
            ..Default::default()
        };

        let value = serde_json::to_value(&add).unwrap();
        assert_eq!(
            value["path"],
            "year=2020/month=2/day=3/part-00000-abc.snappy.parquet"
        );
    }

    #[test]
    fn test_serialize_round_trips_spark_written_path() {
        // Spark writes this path, see crates/test/tests/data/multi_partitioned_2.
        // Re-serializing it has to reproduce the same string, because kernel matches removes
        // against adds on the raw path rather than the decoded one.
        let path = "bool=false/time=1970-01-02%2008%253A45%253A00/amount=12.000000000000000000/part-00000-12004196-1e98-4a42-a622-a12f05a4578e.c000.snappy.parquet";
        let raw = serde_json::json!({
            "path": path,
            "partitionValues": {},
            "size": 0,
            "modificationTime": 0,
            "dataChange": true
        });

        let add: Add = serde_json::from_value(raw).unwrap();
        assert_eq!(serde_json::to_value(&add).unwrap()["path"], path);
    }

    #[test]
    fn test_deserialize_path_accepts_unencoded_space() {
        // Commits written before spaces were encoded have to keep decoding to the same path.
        let raw = serde_json::json!({
            "path": "city=New York/part-00000-abc.parquet",
            "partitionValues": {},
            "size": 0,
            "modificationTime": 0,
            "dataChange": true
        });

        let add: Add = serde_json::from_value(raw).unwrap();
        assert_eq!(add.path, "city=New York/part-00000-abc.parquet");
    }

    #[test]
    fn test_apply_properties_column_mapping_legacy_versions() {
        let protocol: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 1,
            "minWriterVersion": 2,
        }))
        .unwrap();
        let config = HashMap::from([("delta.columnMapping.mode".to_string(), "name".to_string())]);

        let protocol = protocol
            .apply_properties_to_protocol(&config, true)
            .unwrap();

        assert_eq!(protocol.min_reader_version(), 2);
        assert_eq!(protocol.min_writer_version(), 5);
    }

    #[test]
    fn test_apply_properties_column_mapping_table_features() {
        // On a table-features protocol (reader v3 / writer v7), column mapping is a ReaderWriter
        // feature and must be declared in both the reader and writer feature lists.
        let protocol: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": [],
            "writerFeatures": [],
        }))
        .expect("Failed to initialize a new Protocol");
        let config = HashMap::from([("delta.columnMapping.mode".to_string(), "name".to_string())]);

        let protocol = protocol
            .apply_properties_to_protocol(&config, true)
            .expect("Failed to apply properties to protocol");

        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(
            protocol
                .reader_features()
                .unwrap()
                .contains(&TableFeature::ColumnMapping),
            "readerFeatures should contain ColumnMapping, got: {:?}",
            protocol.reader_features()
        );
        assert!(
            protocol
                .writer_features()
                .unwrap()
                .contains(&TableFeature::ColumnMapping),
            "writerFeatures should contain ColumnMapping, got: {:?}",
            protocol.writer_features()
        );
    }

    #[test]
    fn test_apply_properties_does_not_add_unused_variant_type() {
        // Reader v3 / writer v7 alone must not declare variantType: readers without Variant
        // support refuse any table that lists it (#4835). Variant columns enable it from the schema.
        let timestamp_ntz: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["timestampNtz"],
            "writerFeatures": ["timestampNtz"],
        }))
        .unwrap();
        let legacy: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 1,
            "minWriterVersion": 2,
        }))
        .unwrap();
        let cases = [
            (timestamp_ntz, HashMap::new()),
            (
                legacy,
                HashMap::from([
                    ("delta.minReaderVersion".to_string(), "3".to_string()),
                    ("delta.minWriterVersion".to_string(), "7".to_string()),
                ]),
            ),
        ];

        for (protocol, config) in cases {
            let protocol = protocol
                .apply_properties_to_protocol(&config, true)
                .unwrap();

            assert_eq!(protocol.min_reader_version(), 3);
            assert_eq!(protocol.min_writer_version(), 7);
            for features in [protocol.reader_features(), protocol.writer_features()] {
                assert!(
                    !features.is_some_and(|f| f.contains(&TableFeature::VariantType)),
                    "variantType should not be added without a variant column, got: {features:?}"
                );
            }
        }
    }

    #[test]
    fn test_apply_properties_column_mapping_independent_reader_writer() {
        let protocol: Protocol = serde_json::from_value(serde_json::json!({
            "minReaderVersion": 1,
            "minWriterVersion": 7,
            "writerFeatures": [],
        }))
        .unwrap();
        let config = HashMap::from([("delta.columnMapping.mode".to_string(), "name".to_string())]);

        let protocol = protocol
            .apply_properties_to_protocol(&config, true)
            .unwrap();

        assert_eq!(protocol.min_reader_version(), 2);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(
            protocol
                .writer_features()
                .as_ref()
                .is_some_and(|f| f.contains(&TableFeature::ColumnMapping)),
            "writerFeatures should be upgraded to include ColumnMapping, got: {protocol:?}",
        );
        assert!(
            !protocol
                .writer_features()
                .unwrap()
                .contains(&TableFeature::Invariants),
            "writerFeatures should NOT include Invariants, got: {:?}",
            protocol.writer_features()
        );
        assert!(
            !protocol
                .reader_features()
                .map(|f| f.contains(&TableFeature::ColumnMapping))
                .unwrap_or(false),
            "reader side should remain legacy, got: {:?}",
            protocol.reader_features()
        );
    }

    /// Builds the reader 3 / writer 7 protocol that lists exactly the given features, to spell out
    /// the protocol an upgrade to table features is expected to produce
    fn table_features_protocol(
        reader_features: impl IntoIterator<Item = TableFeature>,
        writer_features: impl IntoIterator<Item = TableFeature>,
    ) -> ProtocolInner {
        ProtocolInner {
            min_reader_version: 3,
            min_writer_version: 7,
            reader_features: Some(reader_features.into_iter().collect()),
            writer_features: Some(writer_features.into_iter().collect()),
        }
    }

    /// Table properties that enable deletion vectors, the most common way a legacy protocol is
    /// moved to table features, for passing to `apply_properties_to_protocol`
    fn enable_deletion_vectors() -> HashMap<String, String> {
        HashMap::from([(
            "delta.enableDeletionVectors".to_string(),
            "true".to_string(),
        )])
    }

    #[test]
    fn test_enable_deletion_vectors_keeps_legacy_implied_features() {
        use TableFeature::*;
        let writer_4_features = [
            AppendOnly,
            Invariants,
            CheckConstraints,
            ChangeDataFeed,
            GeneratedColumns,
            DeletionVectors,
        ];
        let table_features =
            table_features_protocol([DeletionVectors], [AppendOnly, Invariants, DeletionVectors]);
        let cases = [
            ((1, 2), table_features.clone()),
            (
                (1, 3),
                table_features_protocol(
                    [DeletionVectors],
                    [AppendOnly, Invariants, CheckConstraints, DeletionVectors],
                ),
            ),
            (
                (1, 4),
                table_features_protocol([DeletionVectors], writer_4_features.clone()),
            ),
            (
                (1, 5),
                table_features_protocol([DeletionVectors], writer_4_features.clone()),
            ),
            (
                (2, 5),
                table_features_protocol(
                    [ColumnMapping, DeletionVectors],
                    writer_4_features.clone().into_iter().chain([ColumnMapping]),
                ),
            ),
            (
                (2, 6),
                table_features_protocol(
                    [ColumnMapping, DeletionVectors],
                    writer_4_features
                        .clone()
                        .into_iter()
                        .chain([ColumnMapping, IdentityColumns]),
                ),
            ),
        ];
        let cases = cases
            .into_iter()
            .map(|((reader, writer), expected)| (ProtocolInner::new(reader, writer), expected))
            .chain([(table_features.clone(), table_features)]);

        for (protocol, expected) in cases {
            let upgraded = protocol
                .clone()
                .apply_properties_to_protocol(&enable_deletion_vectors(), true)
                .unwrap();
            assert_eq!(upgraded, expected, "upgrading {protocol:?}");
            let upgraded_again = upgraded
                .apply_properties_to_protocol(&enable_deletion_vectors(), true)
                .unwrap();
            assert_eq!(upgraded_again, expected, "upgrading {protocol:?} twice");
        }
    }

    #[test]
    fn test_every_table_features_upgrade_keeps_column_mapping() {
        let column_mapped = || ProtocolInner::new(2, 5);
        let min_versions = HashMap::from([
            ("delta.minReaderVersion".to_string(), "3".to_string()),
            ("delta.minWriterVersion".to_string(), "7".to_string()),
        ]);
        let timestamp_ntz_schema =
            StructType::try_new([StructField::new("ts", DataType::TIMESTAMP_NTZ, true)]).unwrap();
        let upgrades = [
            column_mapped()
                .append_reader_features([TableFeature::DeletionVectors])
                .append_writer_features([TableFeature::DeletionVectors]),
            column_mapped()
                .apply_column_metadata_to_protocol(&timestamp_ntz_schema)
                .unwrap(),
            column_mapped()
                .apply_properties_to_protocol(&min_versions, true)
                .unwrap(),
            ProtocolInner {
                min_reader_version: 2,
                min_writer_version: 7,
                reader_features: None,
                writer_features: Some(HashSet::from([TableFeature::ColumnMapping])),
            }
            .apply_properties_to_protocol(&enable_deletion_vectors(), true)
            .unwrap(),
        ];

        for upgraded in upgrades {
            assert_eq!(
                (upgraded.min_reader_version, upgraded.min_writer_version),
                (3, 7)
            );
            for features in [&upgraded.reader_features, &upgraded.writer_features] {
                assert!(
                    features
                        .as_ref()
                        .is_some_and(|f| f.contains(&TableFeature::ColumnMapping)),
                    "columnMapping missing from {upgraded:?}"
                );
            }
        }

        let writer_only = column_mapped().append_writer_features([TableFeature::AppendOnly]);
        assert_eq!(writer_only.min_reader_version, 2);
        assert_eq!(writer_only.reader_features, None);
        assert!(
            writer_only
                .writer_features
                .as_ref()
                .is_some_and(|f| f.contains(&TableFeature::ColumnMapping)),
            "columnMapping missing from {writer_only:?}"
        );
    }

    #[test]
    fn test_legacy_protocol_without_table_features_upgrade_is_unchanged() {
        let properties = HashMap::from([
            ("delta.enableChangeDataFeed".to_string(), "true".to_string()),
            ("delta.appendOnly".to_string(), "true".to_string()),
        ]);
        let unchanged = ProtocolInner::new(2, 5)
            .apply_properties_to_protocol(&properties, true)
            .unwrap()
            .move_table_properties_into_features(&properties);
        assert_eq!(unchanged, ProtocolInner::new(2, 5));
    }

    // #[test]
    // fn test_deletion_vector_read() {
    //     let store = Arc::new(LocalFileSystem::new());
    //     let path =
    //         std::fs::canonicalize(PathBuf::from("../deltalake-test/tests/data/table-with-dv-small/")).unwrap();
    //     let parent = url::Url::from_directory_path(path).unwrap();
    //     let root = object_store::path::Path::from(parent.path());
    //     let fs_client = Arc::new(ObjectStoreFileSystemClient::new(
    //         store,
    //         root,
    //         Arc::new(TokioBackgroundExecutor::new()),
    //     ));
    //
    //     let example = dv_example();
    //     let tree_map = example.read(fs_client, parent).unwrap();
    //
    //     let expected: Vec<u64> = vec![0, 9];
    //     let found = tree_map.iter().collect::<Vec<_>>();
    //     assert_eq!(found, expected)
    // }
    #[test]
    fn test_set_table_properties_does_not_add_unused_writer_features() {
        let mut proto = ProtocolInner::new(3, 7);
        proto.writer_features = Some(HashSet::from([TableFeature::TimestampWithoutTimezone]));
        proto.reader_features = Some(HashSet::from([TableFeature::TimestampWithoutTimezone]));

        let mut props = HashMap::new();
        props.insert("my.prop".to_string(), "1".to_string());

        let result = proto.apply_properties_to_protocol(&props, false).unwrap();

        assert_eq!(result.min_writer_version, 7);
        assert_eq!(
            result.writer_features.unwrap(),
            HashSet::from([TableFeature::TimestampWithoutTimezone])
        );
    }

    #[test]
    fn test_action_commit_info_unknown_isolation_level_is_none() {
        let action: crate::kernel::Action = serde_json::from_str(
            r#"{"commitInfo":{"operation":"WRITE","isolationLevel":"ReadCommitted","isBlindAppend":true}}"#,
        )
        .unwrap();
        let crate::kernel::Action::CommitInfo(info) = action else {
            panic!("expected a commitInfo action");
        };
        assert_eq!(info.isolation_level, None);
        assert!(!info.info.contains_key("isolationLevel"));
        assert_eq!(info.operation.as_deref(), Some("WRITE"));
        assert_eq!(info.is_blind_append, Some(true));
    }

    #[test]
    fn test_commit_info_known_isolation_levels() {
        for (name, expected) in [
            ("Serializable", IsolationLevel::Serializable),
            ("WriteSerializable", IsolationLevel::WriteSerializable),
            ("SnapshotIsolation", IsolationLevel::SnapshotIsolation),
        ] {
            let info: CommitInfo =
                serde_json::from_value(serde_json::json!({ "isolationLevel": name })).unwrap();
            assert_eq!(info.isolation_level, Some(expected));
        }
    }
}
