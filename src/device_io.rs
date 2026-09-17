use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_integrity_tree::IntegrityTreeRegistry;
use cognivium_resource_governor::{
    DeviceIdentity, DeviceIoGovernor, DeviceIoRegistry, DeviceIoRegistrySnapshot, IoGovernorConfig,
};

use crate::error::{Error, Result};

const DEFAULT_REGISTRY_DEVICES: usize = 64;

pub trait DeviceIdentityResolver: Debug + Send + Sync {
    /// Resolves one existing, real directory to a stable scheduling domain.
    fn identify_directory(&self, path: &Path) -> Result<DeviceIdentity>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FilesystemDeviceIdentityResolver;

impl DeviceIdentityResolver for FilesystemDeviceIdentityResolver {
    fn identify_directory(&self, path: &Path) -> Result<DeviceIdentity> {
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
            return Err(Error::InvalidInput(format!(
                "device identity path must be a real directory: {}",
                path.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            DeviceIdentity::parse(format!("unix-dev:{}", metadata.dev())).map_err(registry_error)
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            Err(Error::InvalidInput(
                "default device identity resolution is unsupported on this platform".into(),
            ))
        }
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseRuntime {
    registry: DeviceIoRegistry,
    resolver: Arc<dyn DeviceIdentityResolver>,
    integrity_registry: Arc<IntegrityTreeRegistry>,
}

impl DatabaseRuntime {
    pub fn new(registry: DeviceIoRegistry, resolver: Arc<dyn DeviceIdentityResolver>) -> Self {
        Self {
            registry,
            resolver,
            integrity_registry: Arc::new(IntegrityTreeRegistry::with_builtins()),
        }
    }

    pub fn with_integrity_tree_registry(
        mut self,
        registry: Arc<IntegrityTreeRegistry>,
    ) -> Result<Self> {
        if registry.is_empty() {
            return Err(Error::InvalidInput(
                "integrity tree registry must not be empty".into(),
            ));
        }
        self.integrity_registry = registry;
        Ok(self)
    }

    pub fn with_registry_capacity(max_devices: usize) -> Result<Self> {
        let registry = DeviceIoRegistry::new(max_devices).map_err(registry_error)?;
        Ok(Self::new(
            registry,
            Arc::new(FilesystemDeviceIdentityResolver),
        ))
    }

    pub fn snapshot(&self) -> Result<DeviceIoRegistrySnapshot> {
        self.registry.snapshot().map_err(registry_error)
    }

    pub(crate) fn acquire_existing_directory(
        &self,
        path: &Path,
        config: &IoGovernorConfig,
    ) -> Result<DeviceIoGovernor> {
        let identity = self.resolver.identify_directory(path)?;
        self.registry
            .acquire(identity, config)
            .map_err(registry_error)
    }

    pub(crate) fn acquire_target_directory(
        &self,
        path: &Path,
        config: &IoGovernorConfig,
    ) -> Result<DeviceIoGovernor> {
        let existing = nearest_existing_directory(path)?;
        self.acquire_existing_directory(&existing, config)
    }

    pub(crate) fn integrity_tree_registry(&self) -> Arc<IntegrityTreeRegistry> {
        self.integrity_registry.clone()
    }
}

impl Default for DatabaseRuntime {
    fn default() -> Self {
        Self::with_registry_capacity(DEFAULT_REGISTRY_DEVICES)
            .expect("default device runtime capacity is valid")
    }
}

fn nearest_existing_directory(path: &Path) -> Result<PathBuf> {
    let mut candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    loop {
        match std::fs::symlink_metadata(&candidate) {
            Ok(metadata) => {
                if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
                    return Err(Error::InvalidInput(format!(
                        "device identity ancestor must be a real directory: {}",
                        candidate.display()
                    )));
                }
                return Ok(candidate);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !candidate.pop() {
                    return Err(Error::InvalidInput(
                        "device identity path has no existing directory ancestor".into(),
                    ));
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn registry_error(error: cognivium_common::StableError) -> Error {
    if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("{}: {}", error.code, error.message))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::{IoClass, IoOutcome, IoRequest, WorkloadId};

    #[test]
    fn runtime_reuses_same_filesystem_domain_and_keeps_snapshot_sorted() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let runtime = DatabaseRuntime::default();
        let config = IoGovernorConfig::default();
        let first_io = runtime
            .acquire_existing_directory(first.path(), &config)
            .unwrap();
        let second_io = runtime
            .acquire_target_directory(&second.path().join("future/nested"), &config)
            .unwrap();
        first_io
            .acquire_default(IoRequest::new(IoClass::Maintenance, WorkloadId(1), 7))
            .unwrap()
            .finish(7, IoOutcome::Success)
            .unwrap();
        assert_eq!(
            second_io.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total,
            7
        );
        let snapshot = runtime.snapshot().unwrap();
        assert_eq!(snapshot.registered_devices, 1);
        assert!(
            snapshot.devices[0]
                .identity
                .as_str()
                .starts_with("unix-dev:")
        );
    }

    #[cfg(unix)]
    #[test]
    fn default_resolver_rejects_symlink_and_non_directory() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let link = root.path().join("link");
        symlink(root.path(), &link).unwrap();
        let resolver = FilesystemDeviceIdentityResolver;
        assert!(resolver.identify_directory(&link).is_err());
        let file = root.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(resolver.identify_directory(&file).is_err());
    }

    #[test]
    fn registry_capacity_is_exposed_without_an_implicit_global() {
        #[derive(Debug)]
        struct PathResolver;

        impl DeviceIdentityResolver for PathResolver {
            fn identify_directory(&self, path: &Path) -> Result<DeviceIdentity> {
                DeviceIdentity::parse(path.display().to_string()).map_err(registry_error)
            }
        }

        let runtime =
            DatabaseRuntime::new(DeviceIoRegistry::new(1).unwrap(), Arc::new(PathResolver));
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        runtime
            .acquire_existing_directory(first.path(), &IoGovernorConfig::default())
            .unwrap();
        assert!(
            runtime
                .acquire_existing_directory(second.path(), &IoGovernorConfig::default())
                .is_err()
        );
        assert_eq!(runtime.snapshot().unwrap().max_devices, 1);
    }
}
