//! Preserve the original governance observer mode through the shared test tool.
use crate::engine::test_native_wait::sampler;

pub(super) fn enabled() -> bool {
    std::env::var_os("COGNIVIUM_GOV_REAPER_DIAGNOSTIC").is_some_and(|value| value == "1")
}

pub(super) type Report = sampler::Report;

pub(super) struct Sampler(sampler::Sampler);

impl Sampler {
    pub(super) fn start() -> Option<Self> {
        sampler::Sampler::start(
            enabled(),
            "governance-large-reaper",
            "reaper-native-observer",
        )
        .map(Self)
    }

    pub(super) fn finish(self) -> Report {
        self.0.finish()
    }
}
