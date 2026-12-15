#[cfg(any(test, feature = "fault-injection"))]
const PROCESS_FAULT_ENV: &str = "COGNIVIUM_REPLICATION_ENCRYPTED_PROCESS_FAULT";
#[cfg(any(test, feature = "fault-injection"))]
const PROCESS_FAULT_ACTION_ENV: &str = "COGNIVIUM_REPLICATION_ENCRYPTED_PROCESS_FAULT_ACTION";

#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn process_crash(point: &'static str) {
    if std::env::var(PROCESS_FAULT_ENV).as_deref() == Ok(point) {
        std::process::exit(86);
    }
}

#[cfg(not(any(test, feature = "fault-injection")))]
pub(crate) const fn process_crash(_: &'static str) {}

#[cfg(any(test, feature = "fault-injection"))]
pub(crate) fn process_fault(point: &'static str) -> cognivium_common::Result<()> {
    if std::env::var(PROCESS_FAULT_ENV).as_deref() != Ok(point) {
        return Ok(());
    }
    match std::env::var(PROCESS_FAULT_ACTION_ENV).as_deref() {
        Ok("error") => Err(cognivium_common::StableError::new(
            "REPLICATION_ENCRYPTED_INJECTED",
            "encrypted replication injected publication failure",
        )),
        Ok("panic") => panic!("encrypted replication injected publication panic"),
        Ok("term") => signal_self(rustix::process::Signal::TERM),
        Ok("kill") => signal_self(rustix::process::Signal::KILL),
        _ => std::process::exit(86),
    }
}

#[cfg(any(test, feature = "fault-injection"))]
fn signal_self(signal: rustix::process::Signal) -> cognivium_common::Result<()> {
    rustix::process::kill_process(rustix::process::getpid(), signal).map_err(|_| {
        cognivium_common::StableError::new(
            "REPLICATION_ENCRYPTED_INJECTED",
            "encrypted replication process signal injection failed",
        )
    })?;
    std::process::abort()
}

#[cfg(not(any(test, feature = "fault-injection")))]
pub(crate) const fn process_fault(_: &'static str) -> cognivium_common::Result<()> {
    Ok(())
}

#[cfg(test)]
pub(crate) const fn process_fault_env() -> &'static str {
    PROCESS_FAULT_ENV
}

#[cfg(test)]
pub(crate) const fn process_fault_action_env() -> &'static str {
    PROCESS_FAULT_ACTION_ENV
}
