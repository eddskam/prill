//! Guests, the storage cap, and the clean-up of guests whose time is up.

mod support;

use std::time::Duration;

use catalog::config::Limits;
use catalog::guests;
use prill_proto::catalog::v1 as pb;
use support::*;
use tonic::Code;

async fn guest(c: &TestCatalog) -> pb::Caller {
    let u = c.client().create_guest(pb::CreateGuestRequest {}).await.unwrap().into_inner();
    assert_eq!(u.role, pb::Role::Member as i32);
    pb::Caller { user_id: u.id, role: u.role, expires_at_ms: u.expires_at_ms }
}

async fn expire(c: &TestCatalog, who: &pb::Caller) {
    sqlx::query("UPDATE users SET expires_at = now() - interval '2 hours' WHERE id = $1::uuid")
        .bind(&who.user_id)
        .execute(&c.pool)
        .await
        .unwrap();
}

async fn count(c: &TestCatalog, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
        .fetch_one(&c.pool)
        .await
        .unwrap()
}

async fn eval(c: &TestCatalog, caller: &pb::Caller, version: &str) -> Result<pb::EvalVersion, tonic::Status> {
    let req = pb::CreateEvalRequest {
        caller: Some(caller.clone()),
        name: "e".into(),
        description: String::new(),
        spec: Some(pb::EvalSpec {
            dataset_version_id: version.into(),
            prompt_template: "{{input}}".into(),
            scorer_type: pb::ScorerType::ExactMatch as i32,
            scorer_config_json: String::new(),
        }),
    };
    c.client().create_eval(req).await.map(|r| r.into_inner())
}

#[tokio::test]
async fn guests_last_a_day_and_have_no_password() {
    let limits = Limits { max_guests: Some(2), ..Limits::default() };
    let c = TestCatalog::start_limited(limits).await;
    let a = guest(&c).await;
    let left = a.expires_at_ms - chrono::Utc::now().timestamp_millis();
    assert!((86_000_000..=86_400_000).contains(&left), "{left} ms");

    let me = c.client().get_user(pb::GetUserRequest { id: a.user_id.clone() }).await.unwrap().into_inner();
    assert!(me.email.ends_with("@guest.invalid"), "{}", me.email);
    for password in ["", "dummy-password-for-timing"] {
        let req = pb::VerifyCredentialsRequest { email: me.email.clone(), password: password.into() };
        assert_eq!(c.client().verify_credentials(req).await.unwrap_err().code(), Code::Unauthenticated);
    }

    // Full until a guest's time is up.
    guest(&c).await;
    let err = c.client().create_guest(pb::CreateGuestRequest {}).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("demo is full"), "{}", err.message());
    expire(&c, &a).await;
    guest(&c).await;
}

#[tokio::test]
async fn expired_guests_are_deleted_with_everything_they_own() {
    let c = TestCatalog::start().await;
    let (gone, stays, member) = (guest(&c).await, guest(&c).await, c.member("m@example.com").await);
    let mut files = Vec::new();
    for who in [&gone, &stays, &member] {
        let v =
            upload(&mut c.client(), upload_messages(header_new(who, "d"), &jsonl(3, true))).await.unwrap();
        upload(&mut c.client(), upload_messages(header_existing(who, &v.dataset_id), &jsonl(4, true)))
            .await
            .unwrap();
        eval(&c, who, &v.id).await.unwrap();
        files.push(catalog::storage::DatasetStore::key_for(
            v.dataset_id.parse().unwrap(),
            v.id.parse().unwrap(),
        ));
    }

    // Not while its hour of grace lasts.
    expire(&c, &gone).await;
    let day = Duration::from_secs(24 * 60 * 60);
    assert_eq!(guests::delete_expired(&c.pool, &c.store, day).await.unwrap(), 0);
    assert_eq!(guests::delete_expired(&c.pool, &c.store, guests::GRACE).await.unwrap(), 1);

    let left = [
        ("users", 2),
        ("datasets", 2),
        ("dataset_versions", 4),
        ("samples", 14),
        ("evals", 2),
        ("eval_versions", 2),
    ];
    for (table, n) in left {
        assert_eq!(count(&c, table).await, n, "{table}");
    }
    assert!(c.store.get(&files[0]).await.is_err(), "the guest's file is gone");
    assert!(c.store.get(&files[1]).await.is_ok());
    assert!(c.store.get(&files[2]).await.is_ok());
    assert_eq!(guests::delete_expired(&c.pool, &c.store, guests::GRACE).await.unwrap(), 0);
}

#[tokio::test]
async fn admins_lists_leave_guests_out_and_nothing_lasting_builds_on_their_data() {
    let c = TestCatalog::start().await;
    let (guest, member, admin) = (guest(&c).await, c.member("m@example.com").await, c.admin().await);
    let theirs =
        upload(&mut c.client(), upload_messages(header_new(&guest, "g"), &jsonl(1, true))).await.unwrap();
    let kept =
        upload(&mut c.client(), upload_messages(header_new(&member, "m"), &jsonl(1, true))).await.unwrap();
    eval(&c, &guest, &theirs.id).await.unwrap();
    eval(&c, &member, &kept.id).await.unwrap();

    let datasets = |who: &pb::Caller| {
        let (mut client, caller) = (c.client(), Some(who.clone()));
        async move {
            let r = client.list_datasets(pb::ListDatasetsRequest { caller, page: None }).await.unwrap();
            r.into_inner().datasets.into_iter().map(|d| d.name).collect::<Vec<_>>()
        }
    };
    assert_eq!(datasets(&admin).await, ["m"]);
    assert_eq!(datasets(&guest).await, ["g"]);
    let evals = c.client().list_evals(pb::ListEvalsRequest { caller: Some(admin.clone()), page: None }).await;
    assert_eq!(evals.unwrap().into_inner().evals.len(), 1);

    // An admin's eval on a guest's dataset would stop the guest's deletion.
    assert_eq!(eval(&c, &admin, &theirs.id).await.unwrap_err().code(), Code::FailedPrecondition);
    eval(&c, &admin, &kept.id).await.unwrap();
}

#[tokio::test]
async fn members_storage_is_capped_even_when_uploads_race() {
    let file = jsonl(20, true);
    let limits = Limits { storage_bytes_per_user: Some(file.len() as u64 * 2 + 10), ..Limits::default() };
    let c = TestCatalog::start_limited(limits).await;
    let member = c.member("m@example.com").await;

    // Room for two of these. Six at once: each looks before it reads the
    // file, but only two may commit.
    let uploads = (0..6).map(|i| {
        let (mut client, msgs) = (c.client(), upload_messages(header_new(&member, &format!("d{i}")), &file));
        async move { upload(&mut client, msgs).await }
    });
    let results = futures::future::join_all(uploads).await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 2);
    for e in results.into_iter().filter_map(Result::err) {
        assert_eq!(e.code(), Code::ResourceExhausted);
        assert!(e.message().contains("of storage"), "{}", e.message());
    }
    assert_eq!(count(&c, "dataset_versions").await, 2);

    // Admins aren't limited.
    let admin = c.admin().await;
    for i in 0..3 {
        upload(&mut c.client(), upload_messages(header_new(&admin, &format!("d{i}")), &file)).await.unwrap();
    }
}
