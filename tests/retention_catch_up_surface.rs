//! Must compile against the public API, without private fixture access.
use cogniviumdb::{
    Database, Deadline, RetentionCatchUpRequest, RetentionCatchUpResponse,
    RetentionCaughtUpGeneration, RetentionManageScope,
};

#[allow(dead_code)]
fn prepare<'a>(
    db: &'a Database,
    scope: &RetentionManageScope,
) -> cogniviumdb::Result<RetentionCaughtUpGeneration<'a>> {
    db.catch_up_retention_generation(
        "system",
        &RetentionCatchUpRequest {
            generation: 1,
            limits: Default::default(),
        },
        scope,
        Deadline::unbounded(),
    )
}

#[allow(dead_code)]
fn observe(
    handle: &RetentionCaughtUpGeneration<'_>,
) -> cogniviumdb::Result<RetentionCatchUpResponse> {
    handle.response()
}

#[test]
fn explicit_generation_and_finite_defaults_are_public() {
    let request = RetentionCatchUpRequest {
        generation: 1,
        limits: Default::default(),
    };
    request.validate().unwrap();
}
