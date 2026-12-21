use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_envelope_crypto::KeyProvider;
use cognivium_index_ordered::OrderedIdentityProviderRegistry;
use cognivium_integrity_tree::IntegrityTreeRegistry;
use cognivium_resource_governor::{
    DeviceIdentity, DeviceIoGovernor, DeviceIoOperationLimits, DeviceIoRegistry,
    DeviceIoRegistrySnapshot, IoGovernorConfig,
};

use crate::error::{Error, Result};

const DEFAULT_REGISTRY_DEVICES: usize = 64;
const DEFAULT_UNOBSERVED_RESOLUTION_OPERATIONS: u64 = 64;

mod resolution;
pub use resolution::{
    DEVICE_IDENTITY_RESOLUTION_RECEIPT_VERSION, DeviceIdentityResolutionContext,
    DeviceIdentityResolutionReceipt, DeviceIdentityResolver, FilesystemDeviceIdentityResolver,
};

#[derive(Debug, Clone)]
pub(crate) struct ResolvedOperationDevice {
    identity: DeviceIdentity,
    governor: DeviceIoGovernor,
    receipt: DeviceIdentityResolutionReceipt,
}

impl ResolvedOperationDevice {
    pub(crate) fn governor(&self) -> &DeviceIoGovernor {
        &self.governor
    }

    pub(crate) fn identity(&self) -> &DeviceIdentity {
        &self.identity
    }

    pub(crate) fn receipt(&self) -> DeviceIdentityResolutionReceipt {
        self.receipt
    }
}

#[derive(Debug, Clone)]
pub struct DatabaseRuntime {
    pub(crate) binary_bge_m3_projections: bool,
    registry: DeviceIoRegistry,
    resolver: Arc<dyn DeviceIdentityResolver>,
    integrity_registry: Arc<IntegrityTreeRegistry>,
    ordered_identity_registry: Arc<OrderedIdentityProviderRegistry>,
    encryption_key_provider: Option<EncryptionKeyProviderBinding>,
    operation_device: Option<OperationDeviceBinding>,
    #[cfg(feature = "fault-injection")]
    replication_generation_faults: Option<cognivium_replication_local::FaultController>,
}

#[derive(Clone)]
struct EncryptionKeyProviderBinding(Arc<dyn KeyProvider>);

impl std::fmt::Debug for EncryptionKeyProviderBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EncryptionKeyProvider([REDACTED])")
    }
}

#[derive(Debug, Clone)]
struct OperationDeviceBinding {
    identity: DeviceIdentity,
    governor: DeviceIoGovernor,
}

impl DatabaseRuntime {
    /// Store explicitly paired BGE-M3 projections in lossless binary form when
    /// smaller. Applies to new local writes. Readers support mixed histories.
    pub fn with_binary_bge_m3_projections(mut self) -> Self {
        self.binary_bge_m3_projections = true;
        self
    }

    pub fn new(registry: DeviceIoRegistry, resolver: Arc<dyn DeviceIdentityResolver>) -> Self {
        Self {
            binary_bge_m3_projections: false,
            registry,
            resolver,
            integrity_registry: Arc::new(IntegrityTreeRegistry::with_builtins()),
            ordered_identity_registry: Arc::new(
                OrderedIdentityProviderRegistry::with_builtins()
                    .expect("built-in ordered identity provider registry is valid"),
            ),
            encryption_key_provider: None,
            operation_device: None,
            #[cfg(feature = "fault-injection")]
            replication_generation_faults: None,
        }
    }

    pub(crate) fn with_resolved_operation_device(
        mut self,
        identity: DeviceIdentity,
        config: &IoGovernorConfig,
        governor: DeviceIoGovernor,
    ) -> Result<Self> {
        if self.operation_device.is_some() || governor.config() != config {
            return Err(Error::InvalidInput(
                "operation device is already bound or its policy differs".into(),
            ));
        }
        let registered = self
            .registry
            .acquire(identity.clone(), config)
            .map_err(registry_error)?;
        if !registered.shares_domain(&governor) {
            return Err(Error::InvalidInput(
                "operation device does not share the registered scheduling domain".into(),
            ));
        }
        self.operation_device = Some(OperationDeviceBinding { identity, governor });
        Ok(self)
    }

    pub(crate) fn resolve_operation_device(
        &self,
        path: &Path,
        config: &IoGovernorConfig,
        limits: DeviceIoOperationLimits,
        deadline: Deadline,
    ) -> Result<ResolvedOperationDevice> {
        let limits = limits.validate().map_err(registry_error)?;
        let context = DeviceIdentityResolutionContext::bootstrap(
            limits.maximum_metadata_operations,
            deadline,
        )?;
        let identity = self.resolver.identify_directory(path, &context)?;
        let receipt = context.finish_bootstrap()?;
        let governor = self
            .registry
            .acquire(identity.clone(), config)
            .map_err(registry_error)?;
        Ok(ResolvedOperationDevice {
            identity,
            governor,
            receipt,
        })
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

    pub fn with_ordered_identity_registry(
        mut self,
        registry: Arc<OrderedIdentityProviderRegistry>,
    ) -> Result<Self> {
        if registry.is_empty().map_err(registry_error)? {
            return Err(Error::InvalidInput(
                "ordered identity provider registry must not be empty".into(),
            ));
        }
        self.ordered_identity_registry = registry;
        Ok(self)
    }

    pub fn with_encryption_key_provider(mut self, provider: Arc<dyn KeyProvider>) -> Result<Self> {
        if self.encryption_key_provider.is_some() {
            return Err(Error::InvalidInput(
                "encryption key provider is already bound".into(),
            ));
        }
        self.encryption_key_provider = Some(EncryptionKeyProviderBinding(provider));
        Ok(self)
    }

    #[cfg(feature = "fault-injection")]
    pub fn with_replication_generation_faults(
        mut self,
        faults: cognivium_replication_local::FaultController,
    ) -> Result<Self> {
        if self.replication_generation_faults.is_some() {
            return Err(Error::InvalidInput(
                "replication generation fault controller is already bound".into(),
            ));
        }
        self.replication_generation_faults = Some(faults);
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
        if let Some(binding) = &self.operation_device {
            let context = DeviceIdentityResolutionContext::governed(
                &binding.governor,
                Deadline::after(Duration::from_millis(config.default_wait_millis)),
            );
            let identity = self.resolver.identify_directory(path, &context)?;
            if binding.identity != identity || binding.governor.config() != config {
                return Err(Error::InvalidInput(
                    "operation requested an unbound device or I/O policy".into(),
                ));
            }
            return Ok(binding.governor.clone());
        }
        let context = DeviceIdentityResolutionContext::bootstrap(
            DEFAULT_UNOBSERVED_RESOLUTION_OPERATIONS,
            Deadline::after(Duration::from_millis(config.default_wait_millis)),
        )?;
        let identity = self.resolver.identify_directory(path, &context)?;
        context.finish_bootstrap()?;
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

    pub(crate) fn ordered_identity_registry(&self) -> Arc<OrderedIdentityProviderRegistry> {
        self.ordered_identity_registry.clone()
    }

    pub(crate) fn encryption_key_provider(&self) -> Option<Arc<dyn KeyProvider>> {
        self.encryption_key_provider
            .as_ref()
            .map(|binding| binding.0.clone())
    }

    #[cfg(feature = "fault-injection")]
    pub(crate) fn replication_generation_faults(
        &self,
    ) -> Option<cognivium_replication_local::FaultController> {
        self.replication_generation_faults.clone()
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
    use cognivium_common::{Deadline, SharedMemoryBudget};
    use cognivium_resource_governor::{
        IoClass, IoOutcome, IoRequest, OPERATION_OBSERVER_MEMORY_BYTES, WorkloadId,
    };
    use std::time::Duration;

    fn operation_limits(maximum_metadata_operations: u64) -> DeviceIoOperationLimits {
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 8,
            maximum_metadata_operations,
        }
    }

    #[test]
    fn operation_runtime_routes_only_its_bound_device_domain() {
        #[derive(Debug)]
        struct NameResolver;

        impl DeviceIdentityResolver for NameResolver {
            fn identify_directory(
                &self,
                path: &Path,
                context: &DeviceIdentityResolutionContext<'_>,
            ) -> Result<DeviceIdentity> {
                context.metadata_operation(|| std::fs::symlink_metadata("."))?;
                DeviceIdentity::parse(path.display().to_string()).map_err(registry_error)
            }
        }

        let runtime =
            DatabaseRuntime::new(DeviceIoRegistry::new(2).unwrap(), Arc::new(NameResolver));
        let config = IoGovernorConfig::default();
        let first = Path::new("first");
        let resolved = runtime
            .resolve_operation_device(
                first,
                &config,
                operation_limits(2),
                Deadline::after(Duration::from_secs(2)),
            )
            .unwrap();
        let original = resolved.governor().clone();
        let memory = SharedMemoryBudget::new(OPERATION_OBSERVER_MEMORY_BYTES);
        let (observed, receipt) = original
            .observe_operation_with_bootstrap_metadata(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 8,
                    maximum_metadata_operations: 2,
                },
                Deadline::after(Duration::from_secs(2)),
                resolved.receipt().metadata_operations,
            )
            .unwrap();
        let scoped = runtime
            .clone()
            .with_resolved_operation_device(resolved.identity().clone(), &config, observed.clone())
            .unwrap();
        scoped
            .acquire_existing_directory(first, &config)
            .unwrap()
            .acquire_default(IoRequest::new(IoClass::Maintenance, WorkloadId(1), 7))
            .unwrap()
            .finish(7, IoOutcome::Success)
            .unwrap();
        assert_eq!(receipt.receipt().unwrap().completed_data_bytes, 7);
        assert_eq!(receipt.receipt().unwrap().metadata_operations, 2);
        assert_eq!(receipt.receipt().unwrap().bootstrap_metadata_operations, 1);
        assert!(
            scoped
                .acquire_existing_directory(Path::new("second"), &config)
                .is_err()
        );
        assert!(
            scoped
                .clone()
                .with_resolved_operation_device(resolved.identity().clone(), &config, observed)
                .is_err()
        );
        assert!(
            runtime
                .with_resolved_operation_device(
                    resolved.identity().clone(),
                    &config,
                    DeviceIoGovernor::new(config.clone()).unwrap()
                )
                .is_err()
        );
    }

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
        let context =
            DeviceIdentityResolutionContext::bootstrap(1, Deadline::after(Duration::from_secs(1)))
                .unwrap();
        assert!(resolver.identify_directory(&link, &context).is_err());
        let file = root.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        let context =
            DeviceIdentityResolutionContext::bootstrap(1, Deadline::after(Duration::from_secs(1)))
                .unwrap();
        assert!(resolver.identify_directory(&file, &context).is_err());
    }

    #[test]
    fn registry_capacity_is_exposed_without_an_implicit_global() {
        #[derive(Debug)]
        struct PathResolver;

        impl PathResolver {
            fn identity(path: &Path) -> Result<DeviceIdentity> {
                let basename =
                    path.file_name()
                        .and_then(|name| name.to_str())
                        .ok_or_else(|| {
                            Error::InvalidInput(
                                "test device path must have a non-empty UTF-8 basename".to_owned(),
                            )
                        })?;
                DeviceIdentity::parse(basename.to_owned()).map_err(registry_error)
            }
        }

        impl DeviceIdentityResolver for PathResolver {
            fn identify_directory(
                &self,
                path: &Path,
                context: &DeviceIdentityResolutionContext<'_>,
            ) -> Result<DeviceIdentity> {
                context.metadata_operation(|| std::fs::symlink_metadata("."))?;
                Self::identity(path)
            }
        }

        let runtime =
            DatabaseRuntime::new(DeviceIoRegistry::new(1).unwrap(), Arc::new(PathResolver));
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        assert_ne!(
            PathResolver::identity(first.path()).unwrap(),
            PathResolver::identity(second.path()).unwrap()
        );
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

    #[test]
    fn operation_resolution_is_bounded_before_resolver_execution() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingResolver(Arc<AtomicUsize>);

        impl DeviceIdentityResolver for CountingResolver {
            fn identify_directory(
                &self,
                _path: &Path,
                context: &DeviceIdentityResolutionContext<'_>,
            ) -> Result<DeviceIdentity> {
                self.0.fetch_add(1, Ordering::Relaxed);
                context.metadata_operation(|| std::fs::symlink_metadata("."))?;
                DeviceIdentity::parse("counted").map_err(registry_error)
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let runtime = DatabaseRuntime::new(
            DeviceIoRegistry::new(1).unwrap(),
            Arc::new(CountingResolver(calls.clone())),
        );
        let error = runtime
            .resolve_operation_device(
                Path::new("unused"),
                &IoGovernorConfig::default(),
                operation_limits(0),
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
        assert_eq!(calls.load(Ordering::Relaxed), 0);

        let error = runtime
            .resolve_operation_device(
                Path::new("unused"),
                &IoGovernorConfig::default(),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 0,
                    maximum_metadata_operations: 1,
                },
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
        assert_eq!(calls.load(Ordering::Relaxed), 0);

        let resolved = runtime
            .resolve_operation_device(
                Path::new("unused"),
                &IoGovernorConfig::default(),
                operation_limits(1),
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(resolved.receipt().metadata_operations, 1);
        assert_eq!(resolved.receipt().failed_operations, 0);
        assert!(resolved.receipt().complete);

        let error = runtime
            .resolve_operation_device(
                Path::new("unused"),
                &IoGovernorConfig::default(),
                operation_limits(1),
                Deadline::after(Duration::ZERO),
            )
            .unwrap_err();
        assert!(matches!(error, Error::DeadlineExceeded));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn pure_configuration_resolver_completes_without_fabricated_metadata() {
        #[derive(Debug)]
        struct ConfiguredResolver;

        impl DeviceIdentityResolver for ConfiguredResolver {
            fn identify_directory(
                &self,
                _path: &Path,
                _context: &DeviceIdentityResolutionContext<'_>,
            ) -> Result<DeviceIdentity> {
                DeviceIdentity::parse("configured-device").map_err(registry_error)
            }
        }

        let runtime = DatabaseRuntime::new(
            DeviceIoRegistry::new(1).unwrap(),
            Arc::new(ConfiguredResolver),
        );
        let resolved = runtime
            .resolve_operation_device(
                Path::new("not-observed"),
                &IoGovernorConfig::default(),
                operation_limits(1),
                Deadline::after(Duration::from_secs(1)),
            )
            .unwrap();
        assert_eq!(resolved.receipt().metadata_operations, 0);
        assert_eq!(resolved.receipt().failed_operations, 0);
        assert!(resolved.receipt().complete);
    }

    #[test]
    fn bootstrap_limit_rejects_the_next_metadata_call_before_execution() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct TwoCallResolver(Arc<AtomicUsize>);

        impl DeviceIdentityResolver for TwoCallResolver {
            fn identify_directory(
                &self,
                _path: &Path,
                context: &DeviceIdentityResolutionContext<'_>,
            ) -> Result<DeviceIdentity> {
                for _ in 0..2 {
                    context.metadata_operation(|| {
                        self.0.fetch_add(1, Ordering::Relaxed);
                        std::fs::symlink_metadata(".")
                    })?;
                }
                DeviceIdentity::parse("two-call").map_err(registry_error)
            }
        }

        let executed = Arc::new(AtomicUsize::new(0));
        let runtime = DatabaseRuntime::new(
            DeviceIoRegistry::new(1).unwrap(),
            Arc::new(TwoCallResolver(executed.clone())),
        );
        assert!(matches!(
            runtime.resolve_operation_device(
                Path::new("unused"),
                &IoGovernorConfig::default(),
                operation_limits(1),
                Deadline::after(Duration::from_secs(1)),
            ),
            Err(Error::Backpressure { ref code, .. }) if code == "DEVICE_IDENTITY_RESOLUTION_LIMIT"
        ));
        assert_eq!(executed.load(Ordering::Relaxed), 1);
    }
}
