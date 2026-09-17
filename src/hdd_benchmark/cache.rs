//! Verified cache preparation for physical-media benchmark scenarios.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::Digest;
use rustix::fs::FlockOperation;

use crate::{Error, Result};

pub const COLD_CACHE_OPT_IN_TOKEN: &str = "I_UNDERSTAND_GLOBAL_PAGE_CACHE_EVICTION";
const READ_BUFFER_BYTES: usize = 1024 * 1024;
const MAX_CACHE_FILES: usize = 1_000_000;
const MAX_SYSFS_LEAVES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheFileSpec {
    pub path: PathBuf,
    pub bytes: u64,
    pub digest: Digest,
}

#[derive(Debug, Clone)]
pub struct CachePlan {
    root: PathBuf,
    files: Vec<CacheFileSpec>,
    prepared_bytes: u64,
    content_digest: Digest,
}

impl CachePlan {
    pub fn new(root: impl AsRef<Path>, mut files: Vec<CacheFileSpec>) -> Result<Self> {
        if files.is_empty() || files.len() > MAX_CACHE_FILES {
            return Err(invalid("cache plan file count is outside hard bounds"));
        }
        let root = fs::canonicalize(root)?;
        let metadata = fs::metadata(&root)?;
        if !metadata.is_dir() {
            return Err(invalid("cache plan root is not a directory"));
        }
        files.sort_by(|left, right| left.path.cmp(&right.path));
        if files.windows(2).any(|pair| pair[0].path == pair[1].path) {
            return Err(invalid("cache plan contains a duplicate path"));
        }
        let mut prepared_bytes = 0_u64;
        let mut digest = blake3::Hasher::new();
        digest.update(b"cognivium:hdd-cache-plan:v1\0");
        for file in &files {
            validate_digest(&file.digest)?;
            if file.bytes == 0 || !file.path.is_absolute() || !file.path.starts_with(&root) {
                return Err(invalid("cache plan file is empty or outside its root"));
            }
            prepared_bytes = prepared_bytes
                .checked_add(file.bytes)
                .ok_or_else(|| invalid("cache plan byte count overflows"))?;
            let relative = file
                .path
                .strip_prefix(&root)
                .map_err(|_| invalid("cache plan file is outside its root"))?;
            if relative.as_os_str().is_empty()
                || relative
                    .components()
                    .any(|component| !matches!(component, std::path::Component::Normal(_)))
            {
                return Err(invalid("cache plan contains a noncanonical path"));
            }
            let relative = relative
                .to_str()
                .ok_or_else(|| invalid("cache plan path is not UTF-8"))?;
            digest.update(&(relative.len() as u64).to_le_bytes());
            digest.update(relative.as_bytes());
            digest.update(&file.bytes.to_le_bytes());
            digest.update(file.digest.value.as_bytes());
        }
        Ok(Self {
            root,
            files,
            prepared_bytes,
            content_digest: Digest::from_blake3_bytes(*digest.finalize().as_bytes()),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn files(&self) -> &[CacheFileSpec] {
        &self.files
    }

    pub const fn prepared_bytes(&self) -> u64 {
        self.prepared_bytes
    }

    pub fn content_digest(&self) -> &Digest {
        &self.content_digest
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheReceipt {
    pub controller: &'static str,
    pub success: bool,
    pub sequence: u64,
    pub prepared_bytes: u64,
    pub physical_read_sectors: u64,
    pub boot_id_digest: Digest,
    pub content_digest: Digest,
}

pub trait PreparedCache: fmt::Debug + Send {
    fn finish(self: Box<Self>) -> Result<CacheReceipt>;
}

pub trait CacheController: fmt::Debug + Send + Sync {
    fn controller_id(&self) -> &'static str;
    fn prepare(&self, plan: &CachePlan) -> Result<Box<dyn PreparedCache>>;
}

pub trait BlockReadSampler: fmt::Debug + Send + Sync {
    fn read_sectors(&self) -> Result<u64>;
}

#[derive(Debug, Default)]
pub struct ZeroBlockReadSampler;

impl BlockReadSampler for ZeroBlockReadSampler {
    fn read_sectors(&self) -> Result<u64> {
        Ok(0)
    }
}

#[derive(Debug, Clone)]
pub struct LinuxSysfsBlockReadSampler {
    stat_paths: Vec<PathBuf>,
}

impl LinuxSysfsBlockReadSampler {
    pub fn new(major_minor: &[String]) -> Result<Self> {
        if major_minor.is_empty() || major_minor.len() > MAX_SYSFS_LEAVES {
            return Err(invalid("leaf block device count is outside hard bounds"));
        }
        let mut names = major_minor.to_vec();
        names.sort();
        names.dedup();
        if names.len() != major_minor.len()
            || names.iter().any(|name| {
                name.is_empty()
                    || name.len() > 32
                    || name
                        .bytes()
                        .any(|byte| !(byte.is_ascii_digit() || byte == b':'))
                    || name.matches(':').count() != 1
            })
        {
            return Err(invalid("leaf block device identity is invalid"));
        }
        Ok(Self {
            stat_paths: names
                .into_iter()
                .map(|name| PathBuf::from(format!("/sys/dev/block/{name}/stat")))
                .collect(),
        })
    }
}

impl BlockReadSampler for LinuxSysfsBlockReadSampler {
    fn read_sectors(&self) -> Result<u64> {
        self.stat_paths.iter().try_fold(0_u64, |total, path| {
            let value = fs::read_to_string(path)?;
            if value.len() > 4096 {
                return Err(invalid("block stat exceeds its hard bound"));
            }
            let sectors = value
                .split_ascii_whitespace()
                .nth(2)
                .ok_or_else(|| invalid("block stat omits sectors read"))?
                .parse::<u64>()
                .map_err(|_| invalid("block stat sectors read is invalid"))?;
            total
                .checked_add(sectors)
                .ok_or_else(|| invalid("block sectors read overflows"))
        })
    }
}

#[derive(Debug)]
pub struct WarmVerifiedPreread {
    sequence: AtomicU64,
    sampler: Arc<dyn BlockReadSampler>,
}

impl WarmVerifiedPreread {
    pub fn new(sampler: Box<dyn BlockReadSampler>) -> Self {
        Self {
            sequence: AtomicU64::new(0),
            sampler: Arc::from(sampler),
        }
    }
}

impl CacheController for WarmVerifiedPreread {
    fn controller_id(&self) -> &'static str {
        "warm_verified_preread_v1"
    }

    fn prepare(&self, plan: &CachePlan) -> Result<Box<dyn PreparedCache>> {
        verify_plan_files(plan, false)?;
        let before_sectors = self.sampler.read_sectors()?;
        let sequence = next_sequence(&self.sequence)?;
        Ok(Box::new(CacheSession {
            controller: self.controller_id(),
            sequence,
            prepared_bytes: plan.prepared_bytes,
            content_digest: plan.content_digest.clone(),
            boot_id_digest: boot_id_digest()?,
            before_sectors,
            require_physical_read: false,
            sampler: Arc::clone(&self.sampler),
            _lock: None,
        }))
    }
}

pub trait PageCacheEvictor: fmt::Debug + Send + Sync {
    fn evict(&self) -> Result<()>;
}

#[derive(Debug, Default)]
pub struct LinuxProcDropCaches;

impl PageCacheEvictor for LinuxProcDropCaches {
    fn evict(&self) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            if !rustix::process::geteuid().is_root() {
                return Err(Error::Forbidden);
            }
            require_initial_mount_namespace()?;
            let mut drop_caches = OpenOptions::new()
                .write(true)
                .open("/proc/sys/vm/drop_caches")?;
            drop_caches.write_all(b"3\n")?;
            drop_caches.flush()?;
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        {
            Err(invalid("cold cache controller requires Linux"))
        }
    }
}

#[derive(Debug)]
pub struct LinuxColdCacheController {
    sequence: AtomicU64,
    lock_path: PathBuf,
    sampler: Arc<dyn BlockReadSampler>,
    evictor: Box<dyn PageCacheEvictor>,
}

impl LinuxColdCacheController {
    pub fn new(
        opt_in_token: &str,
        host_exclusive: bool,
        lock_path: impl Into<PathBuf>,
        sampler: Box<dyn BlockReadSampler>,
    ) -> Result<Self> {
        Self::with_evictor(
            opt_in_token,
            host_exclusive,
            lock_path,
            sampler,
            Box::<LinuxProcDropCaches>::default(),
        )
    }

    pub fn with_evictor(
        opt_in_token: &str,
        host_exclusive: bool,
        lock_path: impl Into<PathBuf>,
        sampler: Box<dyn BlockReadSampler>,
        evictor: Box<dyn PageCacheEvictor>,
    ) -> Result<Self> {
        if opt_in_token != COLD_CACHE_OPT_IN_TOKEN || !host_exclusive {
            return Err(Error::Forbidden);
        }
        let lock_path = lock_path.into();
        if !lock_path.is_absolute() || lock_path.file_name().is_none() {
            return Err(invalid("cold cache lock path must be absolute"));
        }
        Ok(Self {
            sequence: AtomicU64::new(0),
            lock_path,
            sampler: Arc::from(sampler),
            evictor,
        })
    }
}

impl CacheController for LinuxColdCacheController {
    fn controller_id(&self) -> &'static str {
        "linux_drop_caches_v1"
    }

    fn prepare(&self, plan: &CachePlan) -> Result<Box<dyn PreparedCache>> {
        let lock = ExclusiveLock::acquire(&self.lock_path)?;
        let boot_before = boot_id_digest()?;
        verify_plan_files(plan, true)?;
        self.evictor.evict()?;
        let boot_after = boot_id_digest()?;
        if boot_before != boot_after {
            return Err(invalid("host boot identity changed during cache eviction"));
        }
        let before_sectors = self.sampler.read_sectors()?;
        let sequence = next_sequence(&self.sequence)?;
        Ok(Box::new(CacheSession {
            controller: self.controller_id(),
            sequence,
            prepared_bytes: plan.prepared_bytes,
            content_digest: plan.content_digest.clone(),
            boot_id_digest: boot_after,
            before_sectors,
            require_physical_read: true,
            sampler: Arc::clone(&self.sampler),
            _lock: Some(lock),
        }))
    }
}

#[derive(Debug)]
struct CacheSession {
    controller: &'static str,
    sequence: u64,
    prepared_bytes: u64,
    content_digest: Digest,
    boot_id_digest: Digest,
    before_sectors: u64,
    require_physical_read: bool,
    sampler: Arc<dyn BlockReadSampler>,
    _lock: Option<ExclusiveLock>,
}

impl PreparedCache for CacheSession {
    fn finish(self: Box<Self>) -> Result<CacheReceipt> {
        if boot_id_digest()? != self.boot_id_digest {
            return Err(invalid(
                "host boot identity changed during benchmark sample",
            ));
        }
        let physical_read_sectors = self
            .sampler
            .read_sectors()?
            .checked_sub(self.before_sectors)
            .ok_or_else(|| invalid("block sectors read regressed during benchmark sample"))?;
        if self.require_physical_read && physical_read_sectors == 0 {
            return Err(invalid("cold cache sample observed no physical leaf reads"));
        }
        Ok(CacheReceipt {
            controller: self.controller,
            success: true,
            sequence: self.sequence,
            prepared_bytes: self.prepared_bytes,
            physical_read_sectors,
            boot_id_digest: self.boot_id_digest.clone(),
            content_digest: self.content_digest.clone(),
        })
    }
}

#[derive(Debug)]
struct ExclusiveLock(File);

impl ExclusiveLock {
    fn acquire(path: &Path) -> Result<Self> {
        if let Ok(metadata) = fs::symlink_metadata(path)
            && metadata.file_type().is_symlink()
        {
            return Err(invalid("cold cache lock path is a symlink"));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        rustix::fs::flock(&file, FlockOperation::NonBlockingLockExclusive)
            .map_err(io::Error::from)?;
        Ok(Self(file))
    }
}

impl Drop for ExclusiveLock {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self.0, FlockOperation::Unlock);
    }
}

fn verify_plan_files(plan: &CachePlan, sync_filesystem: bool) -> Result<()> {
    let mut buffer = vec![0_u8; READ_BUFFER_BYTES];
    let mut synced_one_filesystem = false;
    for expected in &plan.files {
        let before = fs::symlink_metadata(&expected.path)?;
        if !before.file_type().is_file() || before.file_type().is_symlink() {
            return Err(invalid("cache plan member is not a regular file"));
        }
        let canonical = fs::canonicalize(&expected.path)?;
        if !canonical.starts_with(&plan.root) {
            return Err(invalid("cache plan member resolves outside its root"));
        }
        let mut file = File::open(&expected.path)?;
        let opened = file.metadata()?;
        require_same_file(&before, &opened)?;
        if opened.len() != expected.bytes {
            return Err(invalid("cache plan member length changed"));
        }
        let mut hasher = blake3::Hasher::new();
        let mut bytes = 0_u64;
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            bytes = bytes
                .checked_add(read as u64)
                .ok_or_else(|| invalid("cache preparation byte count overflows"))?;
            hasher.update(&buffer[..read]);
        }
        if bytes != expected.bytes
            || Digest::from_blake3_bytes(*hasher.finalize().as_bytes()) != expected.digest
        {
            return Err(invalid(
                "cache plan member content differs from its manifest",
            ));
        }
        if sync_filesystem {
            file.sync_all()?;
            if !synced_one_filesystem {
                #[cfg(target_os = "linux")]
                rustix::fs::syncfs(&file).map_err(io::Error::from)?;
                synced_one_filesystem = true;
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn require_same_file(before: &fs::Metadata, opened: &fs::Metadata) -> Result<()> {
    if before.dev() != opened.dev() || before.ino() != opened.ino() {
        return Err(invalid("cache plan member changed while it was opened"));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn require_same_file(_before: &fs::Metadata, _opened: &fs::Metadata) -> Result<()> {
    Err(invalid("physical HDD cache verification requires Linux"))
}

fn next_sequence(sequence: &AtomicU64) -> Result<u64> {
    sequence
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_add(1)
        })
        .map(|previous| previous + 1)
        .map_err(|_| invalid("cache controller sequence overflows"))
}

fn boot_id_digest() -> Result<Digest> {
    #[cfg(target_os = "linux")]
    {
        let value = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let value = value.trim();
        if value.len() != 36
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        {
            return Err(invalid("Linux boot identity is invalid"));
        }
        Ok(Digest::blake3(value.as_bytes()))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err(invalid("physical HDD cache verification requires Linux"))
    }
}

#[cfg(target_os = "linux")]
fn require_initial_mount_namespace() -> Result<()> {
    let current = fs::metadata("/proc/self/ns/mnt")?;
    let initial = fs::metadata("/proc/1/ns/mnt")?;
    if current.dev() != initial.dev() || current.ino() != initial.ino() {
        return Err(Error::Forbidden);
    }
    Ok(())
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid("cache plan digest is invalid"));
    }
    Ok(())
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct IncrementingSampler(AtomicU64);

    impl BlockReadSampler for IncrementingSampler {
        fn read_sectors(&self) -> Result<u64> {
            Ok(self.0.fetch_add(8, Ordering::Relaxed))
        }
    }

    #[derive(Debug)]
    struct CountingEvictor(AtomicUsize);

    impl PageCacheEvictor for CountingEvictor {
        fn evict(&self) -> Result<()> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[test]
    fn warm_preread_verifies_content_and_records_io_window() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.bin");
        fs::write(&path, b"persistent fixture").unwrap();
        let plan = plan(directory.path(), &path, b"persistent fixture");
        let controller = WarmVerifiedPreread::new(Box::new(IncrementingSampler(AtomicU64::new(4))));
        let receipt = controller.prepare(&plan).unwrap().finish().unwrap();
        assert_eq!(receipt.controller, "warm_verified_preread_v1");
        assert_eq!(receipt.sequence, 1);
        assert_eq!(receipt.prepared_bytes, 18);
        assert_eq!(receipt.physical_read_sectors, 8);
        assert_eq!(receipt.content_digest, *plan.content_digest());
    }

    #[test]
    fn content_mutation_fails_before_a_session_is_returned() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.bin");
        fs::write(&path, b"first").unwrap();
        let plan = plan(directory.path(), &path, b"first");
        fs::write(&path, b"other").unwrap();
        let controller = WarmVerifiedPreread::new(Box::<ZeroBlockReadSampler>::default());
        assert!(matches!(
            controller.prepare(&plan),
            Err(Error::InvalidInput(message)) if message.contains("content differs")
        ));
    }

    #[test]
    fn cold_controller_requires_consent_and_physical_progress() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.bin");
        fs::write(&path, b"cold fixture").unwrap();
        let plan = plan(directory.path(), &path, b"cold fixture");
        assert!(matches!(
            LinuxColdCacheController::with_evictor(
                "wrong",
                true,
                directory.path().join("lock"),
                Box::new(IncrementingSampler(AtomicU64::new(0))),
                Box::new(CountingEvictor(AtomicUsize::new(0))),
            ),
            Err(Error::Forbidden)
        ));
        let controller = LinuxColdCacheController::with_evictor(
            COLD_CACHE_OPT_IN_TOKEN,
            true,
            directory.path().join("lock"),
            Box::new(IncrementingSampler(AtomicU64::new(10))),
            Box::new(CountingEvictor(AtomicUsize::new(0))),
        )
        .unwrap();
        let receipt = controller.prepare(&plan).unwrap().finish().unwrap();
        assert_eq!(receipt.controller, "linux_drop_caches_v1");
        assert_eq!(receipt.physical_read_sectors, 8);
    }

    #[test]
    fn plan_rejects_duplicate_and_outside_members() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.bin");
        fs::write(&path, b"fixture").unwrap();
        let spec = CacheFileSpec {
            path: path.clone(),
            bytes: 7,
            digest: Digest::blake3(b"fixture"),
        };
        assert!(CachePlan::new(directory.path(), vec![spec.clone(), spec]).is_err());
        let outside = tempfile::NamedTempFile::new().unwrap();
        assert!(
            CachePlan::new(
                directory.path(),
                vec![CacheFileSpec {
                    path: outside.path().to_path_buf(),
                    bytes: outside.as_file().metadata().unwrap().len().max(1),
                    digest: Digest::blake3(b"outside"),
                }]
            )
            .is_err()
        );
    }

    fn plan(root: &Path, path: &Path, bytes: &[u8]) -> CachePlan {
        CachePlan::new(
            root,
            vec![CacheFileSpec {
                path: path.to_path_buf(),
                bytes: bytes.len() as u64,
                digest: Digest::blake3(bytes),
            }],
        )
        .unwrap()
    }
}
