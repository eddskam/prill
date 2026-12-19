mod support;

use prill_proto::catalog::v1 as pb;
use support::TestCatalog;
use tonic::Code;

#[tokio::test]
async fn register_verify_and_reject_bad_credentials() {
    let t = TestCatalog::start().await;
    let mut c = t.client();

    let user = c
        .create_user(pb::CreateUserRequest {
            email: " Ada@Example.com ".into(),
            password: "password123".into(),
            role: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(user.email, "ada@example.com");
    assert_eq!(user.role, pb::Role::Member as i32);

    let verified = c
        .verify_credentials(pb::VerifyCredentialsRequest {
            email: "ADA@example.com".into(),
            password: "password123".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(verified.id, user.id);

    let wrong = c
        .verify_credentials(pb::VerifyCredentialsRequest {
            email: "ada@example.com".into(),
            password: "nope-nope".into(),
        })
        .await
        .unwrap_err();
    let unknown = c
        .verify_credentials(pb::VerifyCredentialsRequest {
            email: "who@example.com".into(),
            password: "password123".into(),
        })
        .await
        .unwrap_err();
    // Same code and message: callers can't probe which emails exist.
    assert_eq!(wrong.code(), Code::Unauthenticated);
    assert_eq!((wrong.code(), wrong.message()), (unknown.code(), unknown.message()));

    let dup = c
        .create_user(pb::CreateUserRequest {
            email: "ada@EXAMPLE.com".into(),
            password: "password123".into(),
            role: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(dup.code(), Code::AlreadyExists);

    let admin = c
        .create_user(pb::CreateUserRequest {
            email: "boss@example.com".into(),
            password: "password123".into(),
            role: pb::Role::Admin as i32,
        })
        .await
        .unwrap_err();
    assert_eq!(admin.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn provider_models_are_admin_managed() {
    let t = TestCatalog::start().await;
    let mut c = t.client();
    let member = t.member("m@example.com").await;
    let admin = t.admin().await;

    let req = |caller: &pb::Caller| pb::CreateProviderModelRequest {
        caller: Some(caller.clone()),
        provider: pb::Provider::Anthropic as i32,
        model_name: "claude-sonnet-5-5".into(),
        display_name: String::new(),
        rpm_limit: 1000,
        tpm_limit: 400_000,
        price_in_micros_per_mtok: 3_000_000,
        price_out_micros_per_mtok: 15_000_000,
    };

    assert_eq!(c.create_provider_model(req(&member)).await.unwrap_err().code(), Code::PermissionDenied);

    let model = c.create_provider_model(req(&admin)).await.unwrap().into_inner();
    assert_eq!(model.display_name, "claude-sonnet-5-5", "display name defaults to model name");
    assert!(model.enabled);
    assert_eq!(c.create_provider_model(req(&admin)).await.unwrap_err().code(), Code::AlreadyExists);

    let mut bad = req(&admin);
    bad.model_name = "other".into();
    bad.rpm_limit = 0;
    assert_eq!(c.create_provider_model(bad).await.unwrap_err().code(), Code::InvalidArgument);

    let updated = c
        .update_provider_model(pb::UpdateProviderModelRequest {
            caller: Some(admin.clone()),
            id: model.id.clone(),
            rpm_limit: Some(50),
            enabled: Some(false),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.rpm_limit, 50);
    assert_eq!(updated.tpm_limit, 400_000, "unset fields are unchanged");
    assert!(!updated.enabled);

    let visible = c
        .list_provider_models(pb::ListProviderModelsRequest { include_disabled: false })
        .await
        .unwrap()
        .into_inner();
    assert!(visible.models.iter().all(|m| m.id != model.id));
    let all = c
        .list_provider_models(pb::ListProviderModelsRequest { include_disabled: true })
        .await
        .unwrap()
        .into_inner();
    assert!(all.models.iter().any(|m| m.id == model.id));
}

#[tokio::test]
async fn rate_limits_are_mirrored_to_redis() {
    use std::sync::Arc;
    use testcontainers_modules::redis::Redis;
    use testcontainers_modules::testcontainers::ImageExt;
    use testcontainers_modules::testcontainers::runners::AsyncRunner;

    let redis = Redis::default().with_tag("7.4-alpine").start().await.expect("start redis");
    let url = format!("redis://127.0.0.1:{}", redis.get_host_port_ipv4(6379).await.unwrap());
    let limits = Arc::new(catalog::limits::LimitMirror::new(Some(&url)).unwrap());
    let t = TestCatalog::start_with(limits.clone()).await;
    let admin = t.admin().await;
    let mut c = t.client();
    let get = |id: String| {
        let url = url.clone();
        async move {
            let mut conn =
                redis::Client::open(url).unwrap().get_multiplexed_async_connection().await.unwrap();
            redis::cmd("GET")
                .arg(prill_common::flags::model_limits(&id))
                .query_async::<Option<String>>(&mut conn)
                .await
                .unwrap()
        }
    };

    // Written on create and on every change.
    let model = c
        .create_provider_model(pb::CreateProviderModelRequest {
            caller: Some(admin.clone()),
            provider: pb::Provider::Openai as i32,
            model_name: "gpt-test".into(),
            display_name: String::new(),
            rpm_limit: 500,
            tpm_limit: 200_000,
            price_in_micros_per_mtok: 1,
            price_out_micros_per_mtok: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(get(model.id.clone()).await.as_deref(), Some("500 200000"));
    c.update_provider_model(pb::UpdateProviderModelRequest {
        caller: Some(admin.clone()),
        id: model.id.clone(),
        rpm_limit: Some(50),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(get(model.id.clone()).await.as_deref(), Some("50 200000"));

    // A lost key (Redis restarted empty, say) comes back on resync.
    let mut conn =
        redis::Client::open(url.as_str()).unwrap().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("FLUSHALL").query_async::<()>(&mut conn).await.unwrap();
    assert_eq!(limits.resync(&t.pool).await.unwrap(), 1);
    assert_eq!(get(model.id).await.as_deref(), Some("50 200000"));
}
