use crate::endpoint::BodyPolicy;
use crate::{Endpoint, HttpMethod};

macro_rules! fixed {
    ($name:ident, $suffix:literal, $key:literal) => {
        impl Endpoint {
            pub fn $name() -> Self {
                Self::fixed(
                    HttpMethod::Post,
                    concat!("/v1/retention/catch-up", $suffix),
                    $key,
                    BodyPolicy::Required,
                )
            }
        }
    };
}
fixed!(catch_up_retention_generation, "", false);
fixed!(retention_catch_up_status, "/status", false);
fixed!(advance_retention_catch_up_session, "/advance", false);
fixed!(activate_retention_catch_up_session, "/activate", true);
fixed!(rollback_retention_catch_up_session, "/rollback", true);
fixed!(refresh_retention_catch_up_session, "/refresh", false);
fixed!(cancel_retention_catch_up_session, "/cancel", false);
