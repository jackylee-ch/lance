// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use lance_core::{Error, Result, utils::deletion::DeletionVector};
use lance_table::io::deletion::write_deletion_file;

use crate::FileFragment;
use crate::io::deletion::inline_deletions_max_bytes;

impl FileFragment {
    /// Stage deletions by physical row offset, merging with existing deletions.
    ///
    /// Returns `None` when the entire fragment is deleted. Publish the resulting
    /// metadata with a delete transaction to make the changes visible.
    pub async fn extend_deletions(
        self,
        new_deletions: impl IntoIterator<Item = u32>,
    ) -> Result<Option<Self>> {
        let read_version = self.table().version_id();
        self.extend_deletions_at_version(new_deletions, read_version)
            .await
    }

    /// Merge offsets read from a private snapshot into a deletion file belonging
    /// to the committed version on which its transaction is pinned.
    #[doc(hidden)]
    pub async fn extend_deletions_at_version(
        self,
        new_deletions: impl IntoIterator<Item = u32>,
        read_version: u64,
    ) -> Result<Option<Self>> {
        let mut deletion_vector = self
            .get_deletion_vector()
            .await?
            .unwrap_or_default()
            .as_ref()
            .clone();

        deletion_vector.extend(new_deletions);

        self.write_deletions_at_version(deletion_vector, read_version)
            .await
    }

    #[doc(hidden)]
    pub async fn write_deletions(self, deletion_vector: DeletionVector) -> Result<Option<Self>> {
        let read_version = self.table().version_id();
        self.write_deletions_at_version(deletion_vector, read_version)
            .await
    }

    async fn write_deletions_at_version(
        mut self,
        deletion_vector: DeletionVector,
        read_version: u64,
    ) -> Result<Option<Self>> {
        let physical_rows = self.physical_rows().await?;
        // Check every offset, not just vectors as long as the fragment: a short
        // vector with an offset past the end would otherwise be written and
        // counted as a deleted row.
        let examples: Vec<u32> = deletion_vector
            .iter()
            .filter(|x| *x as usize >= physical_rows)
            .take(5)
            .collect();
        if !examples.is_empty() {
            return Err(Error::invalid_input(format!(
                "Deletion vector includes rows that aren't in the fragment. \
            Offsets are out of range for fragment {} with {} physical rows; \
            Deletion vector length: {}; Examples: {:?}",
                self.metadata().id,
                physical_rows,
                deletion_vector.len(),
                examples
            )));
        }
        // Every offset is in range, so a full-length vector deletes every row.
        if deletion_vector.len() == physical_rows {
            return Ok(None);
        }

        let deletion_file = write_deletion_file(
            &self.table().state.base,
            self.metadata().id,
            read_version,
            &deletion_vector,
            self.table().state.object_store.as_ref(),
            inline_deletions_max_bytes(self.table().manifest())?,
        )
        .await?;
        self.metadata_mut().deletion_file = deletion_file;

        Ok(Some(self))
    }
}
