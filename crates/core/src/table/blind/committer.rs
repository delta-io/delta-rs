//! Filesystem committer that recognizes its own commit after a lost response.

use std::cell::RefCell;

use arrow::array::{Array, AsArray};
use delta_kernel::committer::{
    CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator,
};
use serde::Deserialize;
use tracing::warn;
use url::Url;

/// Wraps the kernel's [`FileSystemCommitter`] for a single transaction.
///
/// A put can land even though its response is lost. The retried put then finds the file and
/// reports a conflict with our own commit. The kernel writes a unique `txnId` for every attempt,
/// so a conflicting commit that holds one of ours is treated as committed.
#[derive(Debug, Default)]
pub(super) struct BlindCommitter {
    inner: FileSystemCommitter,
    /// The `txnId` of every attempt. Any of them may have landed.
    attempted_txn_ids: RefCell<Vec<String>>,
}

impl BlindCommitter {
    /// Returns the size of the commit file at `path` if one of our attempts wrote it.
    fn own_commit_size(&self, engine: &dyn Engine, path: &Url) -> KernelResult<Option<u64>> {
        let file = (path.clone(), None);
        let bytes = match engine.storage_handler().read_small_file(file) {
            Ok(bytes) => bytes,
            Err(KernelError::FileNotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        let is_own = written_txn_id(&bytes)
            .is_some_and(|txn_id| self.attempted_txn_ids.borrow().contains(&txn_id));
        Ok(is_own.then_some(bytes.len() as u64))
    }
}

impl Committer for BlindCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        mut actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        // The kernel puts the commitInfo action first.
        let commit_info = actions
            .next()
            .transpose()?
            .ok_or_else(|| KernelError::generic("Commit has no actions"))?;
        let txn_id = generated_txn_id(&commit_info)
            .ok_or_else(|| KernelError::generic("Commit does not start with a txnId"))?;
        self.attempted_txn_ids.borrow_mut().push(txn_id);
        let actions = Box::new(std::iter::once(Ok(commit_info)).chain(actions));

        let path = commit_metadata.published_commit_path()?;
        let timestamp = commit_metadata.in_commit_timestamp();
        let response = self.inner.commit(engine, actions, commit_metadata)?;
        if let CommitResponse::Conflict { version } = response
            && let Some(size) = self.own_commit_size(engine, &path)?
        {
            warn!(
                version,
                "version holds our own commit, treating it as committed"
            );
            return Ok(CommitResponse::Committed {
                file_meta: FileMeta::new(path, timestamp, size),
            });
        }
        Ok(response)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// Returns the `txnId` that the kernel generated for an attempt.
fn generated_txn_id(commit_info: &FilteredEngineData) -> Option<String> {
    let data = commit_info.data().any_ref();
    let batch = data.downcast_ref::<ArrowEngineData>()?.record_batch();
    let txn_ids = batch
        .column_by_name("commitInfo")?
        .as_struct_opt()?
        .column_by_name("txnId")?
        .as_string_opt::<i32>()?;
    (txn_ids.len() == 1 && txn_ids.is_valid(0)).then(|| txn_ids.value(0).to_owned())
}

/// Returns the `txnId` of a commit file that starts with a commitInfo action, as ours do.
fn written_txn_id(commit: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct FirstAction {
        commit_info: CommitInfo,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CommitInfo {
        txn_id: String,
    }

    let first_line = commit.split(|byte| *byte == b'\n').next()?;
    let action: FirstAction = serde_json::from_slice(first_line).ok()?;
    Some(action.commit_info.txn_id)
}
