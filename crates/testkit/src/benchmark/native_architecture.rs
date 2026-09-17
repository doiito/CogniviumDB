//! Native x86-64/ARM64 evidence shared by architecture-sensitive gates.

use std::io;

use serde::{Deserialize, Serialize};

use super::command;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeArchitectureEvidence {
    pub target: String,
    pub kernel_machine: String,
    pub rust_host: String,
    pub normalized_target: String,
    pub normalized_kernel: String,
    pub normalized_rust_host: String,
    pub native: bool,
}

impl NativeArchitectureEvidence {
    pub fn capture() -> io::Result<Self> {
        let target = std::env::consts::ARCH.to_owned();
        let kernel_machine = command("uname", &["-m"])?;
        let compiler = command("rustc", &["-vV"])?;
        let rust_host = compiler
            .lines()
            .find_map(|line| line.strip_prefix("host: "))
            .ok_or_else(|| io::Error::other("rustc version omits its host target"))?
            .to_owned();
        Self::from_raw(target, kernel_machine, rust_host)
    }

    pub fn from_raw(
        target: impl Into<String>,
        kernel_machine: impl Into<String>,
        rust_host: impl Into<String>,
    ) -> io::Result<Self> {
        let target = target.into();
        let kernel_machine = kernel_machine.into();
        let rust_host = rust_host.into();
        let normalized_target = normalize_architecture(&target)
            .ok_or_else(|| io::Error::other("unsupported compilation target architecture"))?;
        let normalized_kernel = normalize_architecture(&kernel_machine)
            .ok_or_else(|| io::Error::other("unsupported kernel architecture"))?;
        let rust_architecture = rust_host
            .split('-')
            .next()
            .ok_or_else(|| io::Error::other("Rust host architecture is missing"))?;
        let normalized_rust_host = normalize_architecture(rust_architecture)
            .ok_or_else(|| io::Error::other("unsupported Rust host architecture"))?;
        let native =
            normalized_target == normalized_kernel && normalized_target == normalized_rust_host;
        Ok(Self {
            target,
            kernel_machine,
            rust_host,
            normalized_target: normalized_target.into(),
            normalized_kernel: normalized_kernel.into(),
            normalized_rust_host: normalized_rust_host.into(),
            native,
        })
    }

    pub fn require_native(&self) -> io::Result<&str> {
        if !self.native
            || self.normalized_target != self.normalized_kernel
            || self.normalized_target != self.normalized_rust_host
        {
            return Err(io::Error::other(
                "target, kernel and Rust host are not the same native architecture",
            ));
        }
        Ok(&self.normalized_target)
    }
}

pub fn normalize_architecture(value: &str) -> Option<&'static str> {
    match value {
        "x86_64" | "amd64" | "x86-64" => Some("x86-64"),
        "aarch64" | "arm64" => Some("arm64"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aliases_are_normalized_and_cross_architecture_hosts_are_not_native() {
        let native =
            NativeArchitectureEvidence::from_raw("x86_64", "amd64", "x86_64-unknown-linux-gnu")
                .unwrap();
        assert_eq!(native.require_native().unwrap(), "x86-64");

        let cross =
            NativeArchitectureEvidence::from_raw("aarch64", "x86_64", "x86_64-unknown-linux-gnu")
                .unwrap();
        assert!(!cross.native);
        assert!(cross.require_native().is_err());
        assert!(
            NativeArchitectureEvidence::from_raw("riscv64", "riscv64", "riscv64-unknown-linux-gnu")
                .is_err()
        );
    }
}
