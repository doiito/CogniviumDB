use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) use cognivium_testkit::signed_token::{TestIssuer, unix_seconds};

pub(crate) fn unix_millis() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_millis(),
    )
    .expect("current Unix millisecond fits i64")
}
