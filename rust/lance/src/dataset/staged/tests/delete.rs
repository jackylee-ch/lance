// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use arrow_array::types::UInt64Type;
use lance_table_runtime::io::deletion::INLINE_DELETIONS_MAX_BYTES_CONFIG_KEY;

#[rstest]
#[tokio::test]
async fn delete_reads_prior_appends_and_publishes_once(
    #[values(false, true)] stable: bool,
    #[values("0", "4096")] inline_bytes: &str,
) {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable,
            ..Default::default()
        })
        .execute(vec![id_batch([1, 2])])
        .await
        .unwrap();
    dataset
        .update_config([(INLINE_DELETIONS_MAX_BYTES_CONFIG_KEY, inline_bytes)])
        .await
        .unwrap();
    let original = dataset.version_id();
    let mut tx = dataset.begin_transaction().await.unwrap();
    tx.append(vec![id_batch([11, 12, 13])]).await.unwrap();
    tx.append(vec![id_batch([20])]).await.unwrap();
    let mut before = tx.scan().unwrap();
    before.with_row_id();
    assert_eq!(tx.delete("id IN (1, 11, 20)").await.unwrap(), 3);
    assert_eq!(tx.delete("id IN (1, 11, 20)").await.unwrap(), 0);
    assert_eq!(tx.delete("id = 13").await.unwrap(), 1);
    tx.append(vec![id_batch([30])]).await.unwrap();
    let old_rows = before.try_into_batch().await.unwrap();
    assert_eq!(
        old_rows["id"].as_primitive::<Int32Type>().values().as_ref(),
        [1, 2, 11, 12, 13, 20]
    );
    let private_rows = tx
        .scan()
        .unwrap()
        .with_row_id()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(
        private_rows["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        [2, 12, 30]
    );
    let old_row_ids = old_rows["_rowid"].as_primitive::<UInt64Type>().values();
    let row_ids = private_rows["_rowid"].as_primitive::<UInt64Type>().values();
    assert_eq!(&row_ids[..2], &[old_row_ids[1], old_row_ids[3]]);
    assert_eq!(
        ids(&Dataset::open(dir.as_str()).await.unwrap()).await,
        [1, 2]
    );
    let published = tx.commit().await.unwrap();
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(published.version_id(), original + 1);
    assert_eq!(reopened.version_id(), published.version_id());
    assert_eq!(
        reopened
            .scan()
            .with_row_id()
            .try_into_batch()
            .await
            .unwrap(),
        private_rows
    );
    let files: Vec<_> = reopened
        .manifest
        .fragments
        .iter()
        .filter_map(|f| f.deletion_file.as_ref())
        .collect();
    assert_eq!(files.len(), 2);
    for file in &files {
        assert_eq!(file.read_version, original);
        assert_eq!(file.is_inline(), inline_bytes != "0");
    }
    if inline_bytes == "0" {
        assert!(files[0].path.is_none());
        assert!(files[1].path.is_some());
    }
}

#[rstest]
#[case::matching("id = 11", 1)]
#[case::no_match("id = 50", 0)]
#[tokio::test]
async fn successful_delete_pins_publication(#[case] predicate: &str, #[case] count: u64) {
    let dir = TempStrDir::default();
    let (dataset, mut tx) = table_with_staged_append(dir.as_str()).await;
    assert_eq!(tx.delete(predicate).await.unwrap(), count);
    let mut writer = dataset.begin_transaction().await.unwrap();
    writer.append(vec![id_batch([50])]).await.unwrap();
    let winner = writer.commit().await.unwrap();
    let error = tx.commit().await.unwrap_err();
    assert!(
        matches!(&error, Error::RetryableCommitConflict { version, .. } if *version == dataset.version_id()),
        "{error}"
    );
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), winner.version_id());
    assert_eq!(ids(&reopened).await, [0, 1, 2, 3, 50]);
}

#[tokio::test]
async fn delete_uses_committed_index_and_scans_new_fragments() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .execute(vec![id_batch([1, 2])])
        .await
        .unwrap();
    dataset
        .create_index(
            &["id"],
            lance_index::IndexType::BTree,
            None,
            &lance_index::scalar::ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
    let mut tx = dataset.begin_transaction().await.unwrap();
    tx.append(vec![id_batch([2, 3])]).await.unwrap();
    let mut scan = tx.scan().unwrap();
    scan.with_row_id().project(&[lance_core::ROW_ID]).unwrap();
    scan.filter("id = 2").unwrap();
    let plan = scan.explain_plan(false).await.unwrap();
    assert!(plan.contains("ScalarIndexQuery"), "{plan}");
    assert_eq!(tx.delete("id = 2").await.unwrap(), 2);
    tx.commit().await.unwrap();
    assert_eq!(
        ids(&Dataset::open(dir.as_str()).await.unwrap()).await,
        [1, 3]
    );
}

#[tokio::test]
async fn failed_predicate_preserves_blind_append_and_abort_is_private() {
    let dir = TempStrDir::default();
    let (dataset, mut tx) = table_with_staged_append(dir.as_str()).await;
    assert!(tx.delete("missing_column = 1").await.is_err());
    let mut writer = dataset.begin_transaction().await.unwrap();
    writer.append(vec![id_batch([40])]).await.unwrap();
    let winner = writer.commit().await.unwrap();
    let published = tx.commit().await.unwrap();
    assert_eq!(published.version_id(), winner.version_id() + 1);
    assert_eq!(ids(&published).await, [0, 1, 2, 3, 10, 11, 40]);

    let mut empty = published.begin_transaction().await.unwrap();
    assert_eq!(empty.delete("false").await.unwrap(), 0);
    assert_eq!(
        empty.commit().await.unwrap().version_id(),
        published.version_id()
    );
    let mut aborted = published.begin_transaction().await.unwrap();
    assert_eq!(aborted.delete("true").await.unwrap(), 7);
    assert_eq!(
        aborted
            .scan()
            .unwrap()
            .try_into_batch()
            .await
            .unwrap()
            .num_rows(),
        0
    );
    aborted.abort();
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), published.version_id());
    assert_eq!(ids(&reopened).await, ids(&published).await);
}

#[tokio::test]
async fn delete_all_counts_fragments_without_row_count_metadata() {
    let dir = TempStrDir::default();
    let (mut dataset, _) = table_with_staged_append(dir.as_str()).await;
    let manifest = Arc::make_mut(&mut dataset.manifest);
    manifest.writer_version = None;
    Arc::make_mut(&mut manifest.fragments)[0].physical_rows = None;
    let result = DeleteBuilder::new(Arc::new(dataset), "true")
        .execute_uncommitted()
        .await
        .unwrap();
    assert_eq!(result.num_deleted_rows, 4);
    assert!(
        matches!(result.transaction.operation, Operation::Delete { deleted_fragment_ids, .. } if deleted_fragment_ids == [0, 1])
    );
}
