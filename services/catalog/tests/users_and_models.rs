mod support;

use crucible_proto::catalog::v1 as pb;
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
