use std::cmp::max;
use std::collections::HashSet;

use delta_kernel::table_features::TableFeature;

use super::RestoreError;
use crate::DeltaResult;
use crate::kernel::{Protocol, ProtocolExt as _, ProtocolInner, StructType, StructTypeExt as _};

const MAX_SUPPORTED_READER_VERSION: i32 = 3;
const MAX_SUPPORTED_WRITER_VERSION: i32 = 7;

#[derive(Clone, Copy)]
pub(super) struct RestoreProtocolState<'a> {
    pub(super) protocol: &'a Protocol,
    pub(super) append_only: bool,
    pub(super) schema: &'a StructType,
}

fn protocol_to_inner(protocol: &Protocol) -> ProtocolInner {
    ProtocolInner {
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        reader_features: protocol.reader_features_set(),
        writer_features: protocol.writer_features_set(),
    }
}

fn validate_supported_protocol_versions(reader: i32, writer: i32) -> DeltaResult<()> {
    if !(1..=MAX_SUPPORTED_READER_VERSION).contains(&reader)
        || !(1..=MAX_SUPPORTED_WRITER_VERSION).contains(&writer)
    {
        return Err(RestoreError::UnsupportedProtocolVersion(reader, writer).into());
    }
    Ok(())
}

fn union_features(
    left: Option<&HashSet<TableFeature>>,
    right: Option<&HashSet<TableFeature>>,
) -> HashSet<TableFeature> {
    left.into_iter()
        .flatten()
        .chain(right.into_iter().flatten())
        .cloned()
        .collect()
}

pub(super) fn resolve_restore_protocol(
    current: RestoreProtocolState<'_>,
    target: RestoreProtocolState<'_>,
    protocol_downgrade_allowed: bool,
) -> DeltaResult<Protocol> {
    validate_supported_protocol_versions(
        current.protocol.min_reader_version(),
        current.protocol.min_writer_version(),
    )?;
    validate_supported_protocol_versions(
        target.protocol.min_reader_version(),
        target.protocol.min_writer_version(),
    )?;

    if protocol_downgrade_allowed {
        return Ok(target.protocol.clone());
    }

    let min_reader_version = max(
        current.protocol.min_reader_version(),
        target.protocol.min_reader_version(),
    );
    let min_writer_version = max(
        current.protocol.min_writer_version(),
        target.protocol.min_writer_version(),
    );

    let mut current_inner = protocol_to_inner(current.protocol);
    let mut target_inner = protocol_to_inner(target.protocol);

    let reader_features = if min_reader_version == MAX_SUPPORTED_READER_VERSION {
        current_inner.upgrade_to_reader_features();
        target_inner.upgrade_to_reader_features();
        Some(union_features(
            current_inner.reader_features.as_ref(),
            target_inner.reader_features.as_ref(),
        ))
    } else {
        None
    };

    let writer_features = if min_writer_version == MAX_SUPPORTED_WRITER_VERSION {
        current_inner.upgrade_to_writer_features();
        target_inner.upgrade_to_writer_features();
        let mut merged = union_features(
            current_inner.writer_features.as_ref(),
            target_inner.writer_features.as_ref(),
        );
        for side in [current, target] {
            if (2..MAX_SUPPORTED_WRITER_VERSION).contains(&side.protocol.min_writer_version()) {
                if side.append_only {
                    merged.insert(TableFeature::AppendOnly);
                }
                if !side.schema.get_invariants()?.is_empty() {
                    merged.insert(TableFeature::Invariants);
                }
            }
        }
        Some(merged)
    } else {
        None
    };

    Protocol::try_new(
        min_reader_version,
        min_writer_version,
        reader_features,
        writer_features,
    )
    .map_err(|err| RestoreError::InvalidProtocol(err.to_string()).into())
}
