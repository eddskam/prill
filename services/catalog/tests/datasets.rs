mod support;

use crucible_proto::catalog::v1 as pb;
use support::*;
use tonic::Code;

#[tokio::test]
async fn upload_creates_versions_and_pages_samples() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;

    let v1 = upload(&mut c, upload_messages(header_new(&alice, "arith"), &jsonl(30, true))).await.unwrap();
    assert_eq!((v1.version, v1.sample_count), (1, 30));
    assert_eq!(v1.sha256.len(), 64);

    // The original file is kept byte-for-byte in object storage.
    let key = catalog::storage::DatasetStore::key_for(v1.dataset_id.parse().unwrap(), v1.id.parse().unwrap());
    assert_eq!(t.store.get(&key).await.unwrap().as_ref(), jsonl(30, true).as_slice());

    let v2 = upload(&mut c, upload_messages(header_existing(&alice, &v1.dataset_id), &jsonl(5, false)))
        .await
        .unwrap();
    assert_eq!((v2.version, v2.sample_count, v2.dataset_id.as_str()), (2, 5, v1.dataset_id.as_str()));

    let detail = c
        .get_dataset(pb::GetDatasetRequest { caller: Some(alice.clone()), id: v1.dataset_id.clone() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(detail.dataset.unwrap().latest_version, 2);
    assert_eq!(detail.versions.iter().map(|v| v.version).collect::<Vec<_>>(), vec![2, 1]);

    // Page through v1's 30 samples, 12 at a time.
    let mut ordinals = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = c
            .list_samples(pb::ListSamplesRequest {
                caller: Some(alice.clone()),
                dataset_version_id: v1.id.clone(),
                page: Some(pb::PageRequest { limit: 12, cursor: cursor.clone() }),
            })
            .await
            .unwrap()
            .into_inner();
        ordinals.extend(page.samples.iter().map(|s| s.ordinal));
        if page.next_cursor.is_empty() {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(ordinals, (0..30).collect::<Vec<u32>>());
}

#[tokio::test]
async fn datasets_are_private_to_their_owner() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    let bob = t.member("bob@example.com").await;
    let admin = t.admin().await;

    let v1 = upload(&mut c, upload_messages(header_new(&alice, "private"), &jsonl(3, true))).await.unwrap();

    let get = |caller: &pb::Caller| pb::GetDatasetRequest {
        caller: Some(caller.clone()),
        id: v1.dataset_id.clone(),
    };
    assert_eq!(c.get_dataset(get(&bob)).await.unwrap_err().code(), Code::NotFound);
    assert!(c.get_dataset(get(&admin)).await.is_ok(), "admins can see every dataset");

    let err = upload(&mut c, upload_messages(header_existing(&bob, &v1.dataset_id), &jsonl(1, true)))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let bob_list = c
        .list_datasets(pb::ListDatasetsRequest { caller: Some(bob.clone()), page: None })
        .await
        .unwrap()
        .into_inner();
    assert!(bob_list.datasets.is_empty());

    // Same name is fine for a different owner, not for the same one.
    assert!(upload(&mut c, upload_messages(header_new(&bob, "private"), &jsonl(1, true))).await.is_ok());
    let dup =
        upload(&mut c, upload_messages(header_new(&alice, "private"), &jsonl(1, true))).await.unwrap_err();
    assert_eq!(dup.code(), Code::AlreadyExists);
}

#[tokio::test]
async fn incomplete_or_invalid_uploads_commit_nothing() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    let body = jsonl(3, true);

    // No finish message: a dropped connection must not commit a truncated file.
    let mut no_finish = upload_messages(header_new(&alice, "a"), &body);
    no_finish.pop();
    assert_eq!(upload(&mut c, no_finish).await.unwrap_err().code(), Code::InvalidArgument);

    // Finish claims more bytes than were sent.
    let mut lying = upload_messages(header_new(&alice, "a"), &body);
    *lying.last_mut().unwrap() = finish(body.len() + 10);
    assert!(upload(&mut c, lying).await.unwrap_err().message().contains("truncated"));

    // Bad JSONL reports line numbers.
    let bad = b"{\"input\":\"ok\"}\n{oops}\n".to_vec();
    let err = upload(&mut c, upload_messages(header_new(&alice, "a"), &bad)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("line 2"), "{}", err.message());

    // Over the size limit.
    let huge = jsonl(MAX_UPLOAD / 10, true);
    let err = upload(&mut c, upload_messages(header_new(&alice, "a"), &huge)).await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Header must come first.
    let err = upload(&mut c, vec![chunk(&body), finish(body.len())]).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM dataset_versions").fetch_one(&t.pool).await.unwrap();
    assert_eq!(n, 0, "no failed upload may leave a version behind");
}

#[tokio::test]
async fn concurrent_uploads_get_distinct_versions() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    let v1 = upload(&mut c, upload_messages(header_new(&alice, "race"), &jsonl(2, true))).await.unwrap();

    let uploads = (0..8).map(|_| {
        let mut c = t.client();
        let msgs = upload_messages(header_existing(&alice, &v1.dataset_id), &jsonl(2, true));
        tokio::spawn(async move { upload(&mut c, msgs).await.unwrap().version })
    });
    let mut versions: Vec<u32> =
        futures::future::join_all(uploads).await.into_iter().map(Result::unwrap).collect();
    versions.sort_unstable();
    assert_eq!(versions, (2..=9).collect::<Vec<u32>>());
}

#[tokio::test]
async fn dataset_list_paginates_newest_first() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let alice = t.member("alice@example.com").await;
    for i in 0..5 {
        upload(&mut c, upload_messages(header_new(&alice, &format!("ds{i}")), &jsonl(1, true)))
            .await
            .unwrap();
    }
    let first = c
        .list_datasets(pb::ListDatasetsRequest {
            caller: Some(alice.clone()),
            page: Some(pb::PageRequest { limit: 3, cursor: String::new() }),
        })
        .await
        .unwrap()
        .into_inner();
    let second = c
        .list_datasets(pb::ListDatasetsRequest {
            caller: Some(alice.clone()),
            page: Some(pb::PageRequest { limit: 3, cursor: first.next_cursor.clone() }),
        })
        .await
        .unwrap()
        .into_inner();
    let names: Vec<_> = first.datasets.iter().chain(&second.datasets).map(|d| d.name.as_str()).collect();
    assert_eq!(names, ["ds4", "ds3", "ds2", "ds1", "ds0"]);
    assert!(second.next_cursor.is_empty());
}
