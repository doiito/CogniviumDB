#![forbid(unsafe_code)]

use std::ffi::{OsStr, OsString};

pub const BUILD_INFO_ARGUMENT: &str = "--allocator-build-info";

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
pub const BUILD_IDENTITY: &str = concat!(
    "cognivium-process-allocator-v1 ",
    "family=mimalloc wrapper=0.1.52 source=3.3.2 tls=local-dynamic target-env=musl"
);

#[cfg(all(not(feature = "musl-mimalloc"), target_env = "musl"))]
pub const BUILD_IDENTITY: &str = concat!(
    "cognivium-process-allocator-v1 ",
    "family=system wrapper=none source=rust-std tls=system target-env=musl"
);

#[cfg(not(target_env = "musl"))]
pub const BUILD_IDENTITY: &str = concat!(
    "cognivium-process-allocator-v1 ",
    "family=system wrapper=none source=rust-std tls=system target-env=gnu"
);

#[cfg(all(feature = "musl-mimalloc", target_env = "musl"))]
pub use mimalloc::MiMalloc;

#[must_use]
pub fn is_build_info_request(arguments: impl IntoIterator<Item = OsString>) -> bool {
    let mut arguments = arguments.into_iter();
    arguments.next().is_some()
        && arguments.next().as_deref() == Some(OsStr::new(BUILD_INFO_ARGUMENT))
        && arguments.next().is_none()
}

#[must_use]
pub fn emit_build_info_if_requested() -> bool {
    if !is_build_info_request(std::env::args_os()) {
        return false;
    }
    println!("{BUILD_IDENTITY}");
    true
}

#[cfg(test)]
mod tests {
    use super::{BUILD_IDENTITY, BUILD_INFO_ARGUMENT, is_build_info_request};
    use std::ffi::OsString;

    #[test]
    fn build_info_request_must_be_exact_and_standalone() {
        assert!(is_build_info_request([
            OsString::from("cogniviumd"),
            OsString::from(BUILD_INFO_ARGUMENT),
        ]));
        assert!(!is_build_info_request([OsString::from("cogniviumd")]));
        assert!(!is_build_info_request([
            OsString::from("cogniviumd"),
            OsString::from(BUILD_INFO_ARGUMENT),
            OsString::from("unexpected"),
        ]));
        assert!(!is_build_info_request([
            OsString::from("cogniviumd"),
            OsString::from("--allocator-build-info=1"),
        ]));
    }

    #[test]
    fn build_identity_is_bounded_and_complete() {
        assert!(BUILD_IDENTITY.len() <= 160);
        assert!(BUILD_IDENTITY.starts_with("cognivium-process-allocator-v1 "));
        for field in ["family=", "wrapper=", "source=", "tls=", "target-env="] {
            assert!(BUILD_IDENTITY.contains(field));
        }
    }
}
