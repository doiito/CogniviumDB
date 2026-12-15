use super::scheduling::{Gate, Release};
use super::*;
use crate::api::{
    Action, AuthorizationDenial, AuthorizationProvider, AuthorizedPrincipal, DenialReason,
    RequestSecurityContext,
};
use cognivium_envelope_crypto::ObjectKind;
use std::sync::atomic::{AtomicBool, AtomicU64};

#[derive(Debug)]
pub(super) struct Live {
    epoch: AtomicU64,
    mode: AtomicU64,
    pub(super) available: AtomicBool,
    expiry: AtomicU64,
}
impl Live {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            epoch: AtomicU64::new(1),
            mode: AtomicU64::new(0),
            available: AtomicBool::new(true),
            expiry: AtomicU64::new(0),
        })
    }
    pub(super) fn reset(&self) {
        self.mode.store(0, Ordering::SeqCst);
        self.available.store(true, Ordering::SeqCst);
    }
}
impl AuthorizationProvider for Live {
    fn authorize(
        &self,
        credential: &[u8],
        _: &RequestSecurityContext,
        now: u64,
    ) -> std::result::Result<AuthorizedPrincipal, AuthorizationDenial> {
        if credential != b"retention-admin" {
            return Err(AuthorizationDenial::new(DenialReason::InvalidCredential));
        }
        if !self.available.load(Ordering::SeqCst) {
            return Err(AuthorizationDenial::new(DenialReason::ProviderUnavailable));
        }
        let mode = self.mode.load(Ordering::SeqCst);
        if mode == 7 {
            panic!("actual live Retention authorizer unwind before WAL");
        }
        let expiry = self.expiry.load(Ordering::SeqCst);
        if expiry != 0 && now >= expiry {
            return Err(AuthorizationDenial::new(DenialReason::Expired));
        }
        if mode == 4 {
            return Err(AuthorizationDenial::new(DenialReason::Expired));
        }
        Ok(AuthorizedPrincipal::new(
            "system".into(),
            if mode == 1 {
                "changed-subject"
            } else {
                "live-retention-admin"
            }
            .into(),
            if mode == 2 {
                0
            } else {
                Action::RetentionManage.bit()
            },
            if mode == 3 { 2 } else { 1 },
            [if mode == 5 { 9 } else { 8 }; 32],
        )
        .with_credential_expiry((expiry != 0).then_some(expiry)))
    }
    fn policy_generation(&self) -> u64 {
        1
    }
    fn query_identity_epoch(&self) -> Option<[u8; 32]> {
        Some([self.epoch.load(Ordering::SeqCst) as u8; 32])
    }
    fn is_available(&self) -> bool {
        self.available.load(Ordering::SeqCst)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn live_original_credentials_and_epoch_are_rechecked_off_engine_after_actual_kms_before_wal()
{
    let _physical = physical();
    for build in [false, true] {
        for mode in 0..8 {
            let f = Fixture::new(false, None, !build);
            let auth = Live::new();
            let router =
                encrypted_database_router_with_authorizer(f.db.clone(), auth.clone(), 128 * 1024);
            if build {
                registered(&router).await;
            } else {
                f.db.ingest(
                    "tenant",
                    "actual-rotation-prefix",
                    crate::engine::tests::input(),
                )
                .unwrap();
            }
            let head = f.db.commit_seq().unwrap();
            let gate = Arc::new(Gate::default());
            let release = Release(gate.clone());
            let entered = gate.clone();
            let once = AtomicBool::new(true);
            f.provider.set(move |context, generate| {
                if generate
                    && context[64]
                        == if build {
                            ObjectKind::Scratch as u8
                        } else {
                            ObjectKind::Wal as u8
                        }
                    && once.swap(false, Ordering::SeqCst)
                {
                    entered.enter();
                }
            });
            let path = if build { BUILD } else { REGISTER };
            let body = if build {
                r#"{"deadline_ms":30000}"#
            } else {
                REGISTER_BODY
            };
            let request = tokio::spawn(router.clone().oneshot(post(
                path,
                "retention-admin",
                "live-final-check",
                body,
            )));
            gate.wait().await;
            assert!(f.db.runtime.test_retention_engine_available());
            if mode == 0 {
                auth.epoch.fetch_add(1, Ordering::SeqCst);
            } else if mode == 6 {
                auth.available.store(false, Ordering::SeqCst);
            } else {
                auth.mode.store(mode, Ordering::SeqCst);
            }
            release.0.release();
            let response = request.await.unwrap().unwrap();
            assert_eq!(
                response.status(),
                if mode == 7 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::FORBIDDEN
                },
                "build={build} mode={mode}"
            );
            drop(response);
            assert_eq!(f.db.commit_seq().unwrap(), head);
            f.db.ready().unwrap();
            auth.reset();
            let retried = parsed(
                send(&router, path, "live-final-check", body).await,
                StatusCode::OK,
            )
            .await;
            assert_eq!(retried["commit_seq"], head + 1);
            assert_eq!(retried["idempotent_replay"], false);
            let record = f.db.runtime.test_integration_record(head + 1).unwrap();
            assert_eq!(record.audit.subject, "live-retention-admin");
            assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        }
    }
}

#[tokio::test]
async fn actual_http_durable_registration_and_ready_finish_after_revocation_or_original_credential_expiry()
 {
    let _physical = physical();
    for building in [false, true] {
        for expire in [false, true] {
            let f = Fixture::new(false, None, false);
            let auth = Live::new();
            let router =
                encrypted_database_router_with_authorizer(f.db.clone(), auth.clone(), 128 * 1024);
            if building {
                registered(&router).await;
            }
            let head = f.db.commit_seq().unwrap();
            if expire {
                auth.expiry.store(
                    u64::try_from(crate::engine::now_millis()).unwrap() + 5000,
                    Ordering::SeqCst,
                );
            }
            let observed = Arc::new(AtomicBool::new(false));
            let hit = observed.clone();
            let revoked = auth.clone();
            let probe =
                f.db.runtime
                    .test_retention_durable_scope(Arc::new(move |deadline| {
                        hit.store(true, Ordering::SeqCst);
                        if expire {
                            std::thread::sleep(deadline.remaining());
                        } else {
                            revoked.available.store(false, Ordering::SeqCst);
                        }
                    }));
            let path = if building { BUILD } else { REGISTER };
            let body = if building {
                r#"{"deadline_ms":30000}"#
            } else {
                REGISTER_BODY
            };
            let response = send(&router, path, "durable-auth-change", body).await;
            assert!(observed.load(Ordering::SeqCst));
            assert_eq!(f.db.commit_seq().unwrap(), head + 1);
            f.db.ready().unwrap();
            let status = response.status();
            let diagnostic = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            if expire {
                // The full build's original physical observation performs its
                // final deadline check after the durable tail. Preserve that
                // ledger/error contract; registration has no such outer scope.
                assert_eq!(
                    status,
                    if building {
                        StatusCode::SERVICE_UNAVAILABLE
                    } else {
                        StatusCode::REQUEST_TIMEOUT
                    },
                    "building={building} expire={expire} response={}",
                    String::from_utf8_lossy(&diagnostic)
                );
                let error: Value = serde_json::from_slice(&diagnostic).unwrap();
                assert_eq!(
                    error["code"],
                    if building {
                        "IO_OPERATION_DEADLINE"
                    } else {
                        "DEADLINE_EXCEEDED"
                    }
                );
                if building {
                    let progress: Value = serde_json::from_str(
                        error["details"]["retention_build_progress_v1"]
                            .as_str()
                            .unwrap(),
                    )
                    .unwrap();
                    assert!(progress["io"]["completed_write_bytes"].as_u64().unwrap() > 0);
                    assert!(progress["io"]["metadata_operations"].as_u64().unwrap() > 0);
                }
            } else {
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "building={building} expire={expire} response={}",
                    String::from_utf8_lossy(&diagnostic)
                );
            }
            drop((diagnostic, probe));
            auth.reset();
            auth.expiry.store(0, Ordering::SeqCst);
            let replay = parsed(
                send(&router, path, "durable-auth-change", body).await,
                StatusCode::OK,
            )
            .await;
            assert_eq!(replay["idempotent_replay"], true);
            assert_eq!(replay["commit_seq"], head + 1);
        }
    }
}
