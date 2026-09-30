#![forbid(unsafe_code)]

#[cfg(not(unix))]
compile_error!("cognivium-soak-process requires Unix process groups and signals");

mod capture;
mod config;
mod error;
mod executor;
mod process;
mod request_store;

pub use config::{ProcessExecutorConfig, ProcessLimits};
pub use executor::ProcessExecutor;

#[cfg(test)]
mod tests;
