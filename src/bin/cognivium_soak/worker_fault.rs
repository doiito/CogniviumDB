use std::path::Path;

use cognivium_backup_local::{BackupLimits, BackupManifest};
use cogniviumdb::{Database, DatabaseConfig};

#[cfg(not(feature = "fault-injection"))]
use crate::durable_generation::GenerationHooks;
use crate::error::Result;

#[cfg(feature = "fault-injection")]
mod enabled {
    use std::fmt::Debug;
    use std::path::PathBuf;

    use clap::{Args, ValueEnum};
    use cognivium_backup_local::{
        FaultController as BackupFaultController, FaultPoint as BackupFaultPoint,
    };
    use cognivium_recovery_pack_local::{
        FaultController as PackFaultController, FaultPoint as PackFaultPoint,
    };
    use cognivium_storage_local::FaultPoint as StorageFaultPoint;
    use cognivium_testkit::fault::{FaultAction, FaultController};
    use cognivium_wal::{FaultController as WalFaultController, FaultPoint as WalFaultPoint};
    use serde::de::DeserializeOwned;

    use super::*;
    use crate::durable_generation::{
        GenerationFaultController, GenerationFaultPoint, GenerationHooks,
    };
    use crate::error::AppError;

    const STORAGE_PUBLICATION_POINTS: [StorageFaultPoint; 9] = [
        StorageFaultPoint::ManifestCreated,
        StorageFaultPoint::ManifestWritten,
        StorageFaultPoint::BeforeFileSync,
        StorageFaultPoint::FileSynced,
        StorageFaultPoint::BeforeReplace,
        StorageFaultPoint::ManifestReplaced,
        StorageFaultPoint::DirectorySynced,
        StorageFaultPoint::BeforeInstall,
        StorageFaultPoint::Installed,
    ];

    #[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum BusinessFaultPoint {
        IngestCommitted,
        CheckpointCompleted,
        BackupCompleted,
        RestoreCompleted,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
    pub enum WorkerFaultDomain {
        Business,
        IngestWal,
        CheckpointStorage,
        CheckpointPack,
        CheckpointWal,
        BackupPublisher,
        BackupGeneration,
        RestorePublisher,
        RestoreGeneration,
    }

    impl WorkerFaultDomain {
        const fn name(self) -> &'static str {
            match self {
                Self::Business => "business",
                Self::IngestWal => "ingest_wal",
                Self::CheckpointStorage => "checkpoint_storage",
                Self::CheckpointPack => "checkpoint_pack",
                Self::CheckpointWal => "checkpoint_wal",
                Self::BackupPublisher => "backup_publisher",
                Self::BackupGeneration => "backup_generation",
                Self::RestorePublisher => "restore_publisher",
                Self::RestoreGeneration => "restore_generation",
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
    pub enum WorkerFaultAction {
        Error,
        Panic,
        Exit,
        Pause,
    }

    #[derive(Debug, Clone, Args, Default)]
    pub struct WorkerFaultArgs {
        #[arg(long, hide = true, value_enum)]
        pub soak_fault_domain: Option<WorkerFaultDomain>,
        #[arg(long, hide = true)]
        pub soak_fault_point: Option<String>,
        #[arg(long, hide = true, value_enum)]
        pub soak_fault_action: Option<WorkerFaultAction>,
        #[arg(long, hide = true, default_value_t = 1)]
        pub soak_fault_occurrence: usize,
        #[arg(long, hide = true, value_name = "ABSOLUTE_PATH")]
        pub soak_fault_ready: Option<PathBuf>,
    }

    #[derive(Debug, Clone)]
    struct FaultSpec {
        domain: WorkerFaultDomain,
        point: String,
        action: WorkerFaultAction,
        occurrence: usize,
        ready: Option<PathBuf>,
    }

    #[derive(Debug, Default)]
    pub struct WorkerFaultRuntime {
        business: FaultController<BusinessFaultPoint>,
        ingest_wal: Option<WalFaultController>,
        checkpoint_storage: Option<(StorageFaultPoint, FaultSpec)>,
        checkpoint_pack: Option<(PackFaultController, PackFaultPoint, FaultSpec)>,
        checkpoint_wal: Option<(WalFaultPoint, FaultSpec)>,
        backup_publisher: Option<BackupFaultController>,
        backup_generation: Option<GenerationFaultController>,
        restore_publisher: Option<BackupFaultController>,
        restore_generation: Option<GenerationFaultController>,
    }

    impl WorkerFaultRuntime {
        pub fn from_args(args: &crate::cli::WorkerArgs) -> Result<Self> {
            let Some(domain) = args.faults.soak_fault_domain else {
                if args.faults.soak_fault_point.is_some()
                    || args.faults.soak_fault_action.is_some()
                    || args.faults.soak_fault_ready.is_some()
                    || args.faults.soak_fault_occurrence != 1
                {
                    return Err(AppError::invalid(
                        "worker fault arguments require --soak-fault-domain",
                    ));
                }
                return Ok(Self::default());
            };
            let point = args
                .faults
                .soak_fault_point
                .clone()
                .ok_or_else(|| AppError::invalid("worker fault point is required"))?;
            let action = args
                .faults
                .soak_fault_action
                .ok_or_else(|| AppError::invalid("worker fault action is required"))?;
            if args.faults.soak_fault_occurrence == 0 {
                return Err(AppError::invalid(
                    "worker fault occurrence must be positive",
                ));
            }
            if action == WorkerFaultAction::Pause && args.faults.soak_fault_ready.is_none() {
                return Err(AppError::invalid("pause fault requires --soak-fault-ready"));
            }
            if action != WorkerFaultAction::Pause && args.faults.soak_fault_ready.is_some() {
                return Err(AppError::invalid(
                    "fault ready marker is only valid for pause",
                ));
            }
            let spec = FaultSpec {
                domain,
                point,
                action,
                occurrence: args.faults.soak_fault_occurrence,
                ready: args.faults.soak_fault_ready.clone(),
            };
            let mut runtime = Self::default();
            runtime.arm(spec)?;
            Ok(runtime)
        }

        fn arm(&mut self, spec: FaultSpec) -> Result<()> {
            match spec.domain {
                WorkerFaultDomain::Business => {
                    let point = parse_point::<BusinessFaultPoint>(&spec.point)?;
                    arm_controller(&self.business, point, &spec)?;
                }
                WorkerFaultDomain::IngestWal => {
                    let point = parse_point::<WalFaultPoint>(&spec.point)?;
                    require_member(point, &WalFaultPoint::APPEND, "ingest WAL")?;
                    let controller = WalFaultController::default();
                    arm_controller(&controller, point, &spec)?;
                    self.ingest_wal = Some(controller);
                }
                WorkerFaultDomain::CheckpointStorage => {
                    let point = parse_point::<StorageFaultPoint>(&spec.point)?;
                    require_member(point, &STORAGE_PUBLICATION_POINTS, "checkpoint storage")?;
                    self.checkpoint_storage = Some((point, spec));
                }
                WorkerFaultDomain::CheckpointPack => {
                    let point = parse_point::<PackFaultPoint>(&spec.point)?;
                    require_member(point, &PackFaultPoint::ALL, "checkpoint pack")?;
                    let controller = PackFaultController::default();
                    self.checkpoint_pack = Some((controller, point, spec));
                }
                WorkerFaultDomain::CheckpointWal => {
                    let point = parse_point::<WalFaultPoint>(&spec.point)?;
                    require_member(point, &WalFaultPoint::RETENTION, "checkpoint WAL")?;
                    self.checkpoint_wal = Some((point, spec));
                }
                WorkerFaultDomain::BackupPublisher => {
                    let point = parse_point::<BackupFaultPoint>(&spec.point)?;
                    require_member(point, &BackupFaultPoint::ALL, "backup publisher")?;
                    let controller = BackupFaultController::default();
                    arm_controller(&controller, point, &spec)?;
                    self.backup_publisher = Some(controller);
                }
                WorkerFaultDomain::BackupGeneration => {
                    let point = parse_point::<GenerationFaultPoint>(&spec.point)?;
                    require_member(point, &GenerationFaultPoint::ALL, "backup generation")?;
                    let controller = GenerationFaultController::default();
                    arm_controller(&controller, point, &spec)?;
                    self.backup_generation = Some(controller);
                }
                WorkerFaultDomain::RestorePublisher => {
                    let point = parse_point::<BackupFaultPoint>(&spec.point)?;
                    require_member(point, &BackupFaultPoint::ALL, "restore publisher")?;
                    let controller = BackupFaultController::default();
                    arm_controller(&controller, point, &spec)?;
                    self.restore_publisher = Some(controller);
                }
                WorkerFaultDomain::RestoreGeneration => {
                    let point = parse_point::<GenerationFaultPoint>(&spec.point)?;
                    require_member(point, &GenerationFaultPoint::ALL, "restore generation")?;
                    let controller = GenerationFaultController::default();
                    arm_controller(&controller, point, &spec)?;
                    self.restore_generation = Some(controller);
                }
            }
            Ok(())
        }

        pub fn configure_database(&self, config: &mut DatabaseConfig) {
            config.wal_faults = self.ingest_wal.clone();
            config.recovery_pack_faults = self
                .checkpoint_pack
                .as_ref()
                .map(|(controller, _, _)| controller.clone());
        }

        pub fn before_checkpoint(&self, database: &Database) -> Result<()> {
            if let Some((point, spec)) = &self.checkpoint_storage {
                arm_controller(&database.publication_faults(), *point, spec)?;
            }
            if let Some((controller, point, spec)) = &self.checkpoint_pack {
                arm_controller(controller, *point, spec)?;
            }
            if let Some((point, spec)) = &self.checkpoint_wal {
                arm_controller(&database.wal_faults()?, *point, spec)?;
            }
            Ok(())
        }

        pub fn hit_business(&self, point: BusinessFaultPoint) -> Result<()> {
            self.business.hit(point)?;
            Ok(())
        }

        pub fn ingest_committed(&self) -> Result<()> {
            self.hit_business(BusinessFaultPoint::IngestCommitted)
        }

        pub fn checkpoint_completed(&self) -> Result<()> {
            self.hit_business(BusinessFaultPoint::CheckpointCompleted)
        }

        pub fn backup_completed(&self) -> Result<()> {
            self.hit_business(BusinessFaultPoint::BackupCompleted)
        }

        pub fn restore_completed(&self) -> Result<()> {
            self.hit_business(BusinessFaultPoint::RestoreCompleted)
        }

        pub fn backup_generation_hooks(&self) -> GenerationHooks {
            self.backup_generation
                .clone()
                .map(GenerationHooks::new)
                .unwrap_or_default()
        }

        pub fn restore_generation_hooks(&self) -> GenerationHooks {
            self.restore_generation
                .clone()
                .map(GenerationHooks::new)
                .unwrap_or_default()
        }

        pub fn backup(&self, database: &Database, output: &Path) -> Result<BackupManifest> {
            match &self.backup_publisher {
                Some(controller) => Ok(database.backup_with_faults(output, controller.clone())?),
                None => Ok(database.backup(output)?),
            }
        }

        pub fn seed(
            &self,
            source: &Path,
            output: &Path,
            limits: &BackupLimits,
        ) -> Result<BackupManifest> {
            match &self.restore_publisher {
                Some(controller) => Ok(cognivium_backup_local::seed_verified_snapshot_with_faults(
                    source,
                    output,
                    limits,
                    controller.clone(),
                )?),
                None => Ok(cognivium_backup_local::seed_verified_snapshot(
                    source, output, limits,
                )?),
            }
        }
    }

    fn parse_point<T: DeserializeOwned>(point: &str) -> Result<T> {
        serde_json::from_value(serde_json::Value::String(point.to_owned()))
            .map_err(|_| AppError::invalid(format!("unknown worker fault point {point}")))
    }

    fn require_member<P: Copy + Eq>(point: P, allowed: &[P], domain: &str) -> Result<()> {
        if !allowed.contains(&point) {
            return Err(AppError::invalid(format!(
                "fault point is not valid for {domain}"
            )));
        }
        Ok(())
    }

    fn arm_controller<P>(controller: &FaultController<P>, point: P, spec: &FaultSpec) -> Result<()>
    where
        P: Copy + Eq + Debug,
    {
        match spec.action {
            WorkerFaultAction::Error => {
                controller.arm(point, spec.occurrence, FaultAction::Error)?;
            }
            WorkerFaultAction::Panic => {
                controller.arm(point, spec.occurrence, FaultAction::Panic)?;
            }
            WorkerFaultAction::Exit => {
                controller.arm(point, spec.occurrence, FaultAction::Exit)?;
            }
            WorkerFaultAction::Pause => {
                let marker = spec
                    .ready
                    .clone()
                    .ok_or_else(|| AppError::invalid("pause marker is missing"))?;
                let mut payload = serde_json::to_vec(&serde_json::json!({
                    "pid":std::process::id(),
                    "domain":spec.domain.name(),
                    "point":spec.point,
                    "occurrence":spec.occurrence,
                }))?;
                payload.push(b'\n');
                controller.arm_pause(point, spec.occurrence, marker, payload)?;
            }
        }
        Ok(())
    }
}

#[cfg(feature = "fault-injection")]
pub use enabled::{WorkerFaultArgs, WorkerFaultRuntime};

#[cfg(not(feature = "fault-injection"))]
#[derive(Debug, Default)]
pub struct WorkerFaultRuntime {}

#[cfg(not(feature = "fault-injection"))]
impl WorkerFaultRuntime {
    pub fn from_args(_args: &crate::cli::WorkerArgs) -> Result<Self> {
        Ok(Self {})
    }

    pub fn configure_database(&self, _config: &mut DatabaseConfig) {}

    pub fn before_checkpoint(&self, _database: &Database) -> Result<()> {
        Ok(())
    }

    pub fn ingest_committed(&self) -> Result<()> {
        Ok(())
    }

    pub fn checkpoint_completed(&self) -> Result<()> {
        Ok(())
    }

    pub fn backup_completed(&self) -> Result<()> {
        Ok(())
    }

    pub fn restore_completed(&self) -> Result<()> {
        Ok(())
    }

    pub fn backup_generation_hooks(&self) -> GenerationHooks {
        GenerationHooks::default()
    }

    pub fn restore_generation_hooks(&self) -> GenerationHooks {
        GenerationHooks::default()
    }

    pub fn backup(&self, database: &Database, output: &Path) -> Result<BackupManifest> {
        Ok(database.backup(output)?)
    }

    pub fn seed(
        &self,
        source: &Path,
        output: &Path,
        limits: &BackupLimits,
    ) -> Result<BackupManifest> {
        Ok(cognivium_backup_local::seed_verified_snapshot(
            source, output, limits,
        )?)
    }
}

#[cfg(all(test, not(feature = "fault-injection")))]
mod default_tests {
    use super::*;

    #[test]
    fn default_worker_runtime_is_zero_sized_and_has_no_injected_hooks() {
        assert_eq!(std::mem::size_of::<WorkerFaultRuntime>(), 0);
        let runtime = WorkerFaultRuntime::default();
        runtime.ingest_committed().unwrap();
        runtime.checkpoint_completed().unwrap();
        runtime.backup_completed().unwrap();
        runtime.restore_completed().unwrap();
        let mut config = DatabaseConfig::new("/unused-soak-default-test");
        let before = format!("{config:?}");
        runtime.configure_database(&mut config);
        assert_eq!(format!("{config:?}"), before);
    }
}
