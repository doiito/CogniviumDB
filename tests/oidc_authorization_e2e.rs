#[path = "oidc_test_support/mod.rs"]
mod oidc_test_support;

use std::time::{Duration, Instant};

use cognivium_auth_token::SignatureAlgorithmRegistry;
use cognivium_oidc_jwks::{FetchKind, FetchRequest, OidcConfig, OidcFetch, ProductionOidcFetch};
use cognivium_testkit::signed_token::TestIssuer;
use oidc_test_support::{
    AUDIENCE, Daemon, ResponseMode, TlsIdp, available_address, bounded_file, client, configuration,
    key_values, production_refresh, request, token, wait_generation, wait_status, write_private,
};
use serde_json::json;

async fn readiness(client: &reqwest::Client, daemon: &mut Daemon) -> u16 {
    daemon.wait_for_exit_check().await;
    oidc_test_support::health(client, daemon.address(), "ready")
        .await
        .status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_tls_rejects_transport_binding_and_key_adversaries() {
    let root = oidc_test_support::persistent_temp();
    let idp = TlsIdp::start().await;
    let issuer = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "matrix-key");
    idp.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&idp, root.path()).await.is_ok());

    for mode in [
        ResponseMode::Redirect,
        ResponseMode::WrongIssuer,
        ResponseMode::WrongJwksUri,
        ResponseMode::OversizedBody,
        ResponseMode::OversizedHeader,
        ResponseMode::Encoded,
        ResponseMode::NoStore,
    ] {
        idp.set_mode(mode);
        let error = production_refresh(&idp, root.path()).await.unwrap_err();
        assert!(!error.contains("localhost"));
        assert!(!error.contains("wrong-issuer.invalid"));
        assert!(!error.contains("redirect.invalid"));
    }

    idp.set_mode(ResponseMode::Normal);
    let mut private_key = issuer.jwks()["keys"][0].clone();
    private_key["d"] = json!("private-key-marker");
    idp.set_jwks(vec![private_key]);
    let error = production_refresh(&idp, root.path()).await.unwrap_err();
    assert!(!error.contains("private-key-marker"));

    let wrong_name =
        TlsIdp::start_with(&tokio_rustls::rustls::version::TLS13, "wrong-name.invalid").await;
    let issuer = TestIssuer::random_for(1, wrong_name.issuer(), AUDIENCE, "wrong-name-key");
    wrong_name.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&wrong_name, root.path()).await.is_err());

    let tls12 = TlsIdp::start_with(&tokio_rustls::rustls::version::TLS12, "localhost").await;
    let issuer = TestIssuer::random_for(1, tls12.issuer(), AUDIENCE, "tls12-key");
    tls12.set_jwks(key_values(&[&issuer]));
    assert!(production_refresh(&tls12, root.path()).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_tls_oidc_rotation_staleness_recovery_and_restart() {
    let root = oidc_test_support::persistent_temp();
    let idp = TlsIdp::start().await;
    let first = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-1");
    let second = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-2");
    let unknown = TestIssuer::random_for(1, idp.issuer(), AUDIENCE, "oidc-key-unknown");
    idp.set_jwks(key_values(&[&first]));
    write_private(&root.path().join("ca.pem"), idp.ca_pem().as_bytes());
    let configuration_path = root.path().join("oidc.json");
    let initial_configuration = configuration(&idp, root.path(), 101);
    write_private(&configuration_path, &initial_configuration);

    let algorithms = SignatureAlgorithmRegistry::production().unwrap();
    let parsed = OidcConfig::from_json(&initial_configuration, &algorithms).unwrap();
    let fetcher = ProductionOidcFetch::new(
        parsed.refresh(),
        parsed.network().address_scope(),
        Some(idp.ca_pem().as_bytes()),
    )
    .unwrap();
    let probe = fetcher
        .fetch(
            FetchRequest::new(
                FetchKind::Discovery,
                parsed.issuers().next().unwrap().discovery_url().clone(),
                None,
            )
            .unwrap(),
        )
        .await;
    assert!(
        probe.is_ok(),
        "production fetch probe failed: {:?}; idp state: {}",
        probe.err(),
        idp.state_debug()
    );

    let mut address = available_address();
    let client = client();
    let first_token = token(&first, "first-agent");
    let second_token = token(&second, "second-agent");
    let unknown_token = token(&unknown, "unknown-agent");
    let mut daemon = Daemon::start(root.path(), address, &configuration_path, "first");
    let initial = wait_status(
        &mut daemon,
        &client,
        first_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(initial["authorization"]["configurationGeneration"], 101);

    daemon.stop();
    address = available_address();
    let mut daemon = Daemon::start(
        root.path(),
        address,
        &configuration_path,
        "cached-revalidation",
    );
    wait_status(
        &mut daemon,
        &client,
        first_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let body = wait_status(
            &mut daemon,
            &client,
            first_token.expose(),
            200,
            Duration::from_secs(3),
        )
        .await;
        if body["authorization"]["oidcDiscoveryNotModified"]
            .as_u64()
            .unwrap_or(0)
            >= 1
            && body["authorization"]["oidcJwksNotModified"]
                .as_u64()
                .unwrap_or(0)
                >= 1
            && body["authorization"]["oidcRefreshSuccesses"]
                .as_u64()
                .unwrap_or(0)
                >= 1
            && body["authorization"]["oidcCachePublications"]
                .as_u64()
                .unwrap_or(0)
                >= 1
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "conditional revalidation timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let requests_before_unknown = idp.request_count();
    assert_eq!(
        request(&client, address, unknown_token.expose())
            .await
            .status,
        401
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(idp.request_count(), requests_before_unknown);

    idp.set_jwks(key_values(&[&first, &second]));
    write_private(&configuration_path, &configuration(&idp, root.path(), 102));
    let overlap = wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(overlap["authorization"]["configurationGeneration"], 102);
    assert_eq!(
        request(&client, address, first_token.expose()).await.status,
        200
    );

    idp.set_jwks(key_values(&[&second]));
    let current_configuration = configuration(&idp, root.path(), 103);
    write_private(&configuration_path, &current_configuration);
    let rotated = wait_generation(
        &mut daemon,
        &client,
        second_token.expose(),
        103,
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(rotated["authorization"]["configurationGeneration"], 103);
    assert_eq!(
        request(&client, address, first_token.expose()).await.status,
        401
    );

    write_private(&configuration_path, b"{invalid-local-configuration}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while readiness(&client, &mut daemon).await != 503 {
        assert!(
            Instant::now() < deadline,
            "invalid local source did not fail closed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    write_private(&configuration_path, &current_configuration);
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;

    idp.set_unavailable(true);
    assert_eq!(
        request(&client, address, second_token.expose())
            .await
            .status,
        200
    );
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        503,
        Duration::from_secs(40),
    )
    .await;
    assert_eq!(readiness(&client, &mut daemon).await, 503);
    idp.set_unavailable(false);
    wait_status(
        &mut daemon,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(10),
    )
    .await;

    daemon.stop();
    idp.set_unavailable(true);
    let second_address = available_address();
    let mut restarted = Daemon::start(
        root.path(),
        second_address,
        &configuration_path,
        "restarted",
    );
    let restarted_metrics = wait_status(
        &mut restarted,
        &client,
        second_token.expose(),
        200,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        restarted_metrics["authorization"]["configurationGeneration"],
        103
    );
    assert_eq!(readiness(&client, &mut restarted).await, 200);
    restarted.stop();

    let issuer_marker = idp.issuer();
    for marker in [
        first_token.expose(),
        second_token.expose(),
        unknown_token.expose(),
        configuration_path.to_str().unwrap(),
        issuer_marker.as_str(),
    ] {
        for log in [
            root.path().join("first.log"),
            root.path().join("cached-revalidation.log"),
            root.path().join("restarted.log"),
        ] {
            assert!(
                !bounded_file(&log).contains(marker),
                "secret or endpoint marker leaked into daemon log"
            );
        }
    }
}
