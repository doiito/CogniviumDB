use super::codec::{HEAD_BYTES, Head, MARKER_BYTES};
use super::task::{Task, io};
use super::*;
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use rustix::fs::{Mode, OFlags};
use std::{fs, io::ErrorKind, os::unix::fs::MetadataExt, path::Component};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ObservedHead {
    pub head: Head,
    identity: Identity,
    tenant_identity: Identity,
    lock_identity: Identity,
}
impl ObservedHead {
    pub fn successor(self, next: Self) -> Result<()> {
        if self.tenant_identity != next.tenant_identity || self.lock_identity != next.lock_identity
        {
            return Err(AnchorError::IdentityChanged);
        }
        codec::successor(self.head, next.head)?;
        if self.head == next.head && self.identity != next.identity {
            return Err(AnchorError::IdentityChanged);
        }
        Ok(())
    }
}
#[derive(Debug)]
pub(super) struct Root {
    file: File,
    path: PathBuf,
    identity: Identity,
    marker: Identity,
    lock: Identity,
}
#[derive(Debug)]
struct Tenant {
    file: File,
    name: String,
    identity: Identity,
    lock: OwnedFileLock,
    lock_identity: Identity,
}
#[derive(Debug, Clone, Copy)]
pub struct AnchorPublication {
    pub revision: u64,
    pub digest: [u8; 32],
    pub state: AnchorState,
    pub already_current: bool,
}
pub(super) struct ForwardPublication<'a> {
    pub target: AnchorState,
    pub proof: &'a VerifiedSecuritySuccession,
}
fn private(file: &File, directory: bool, maximum: u64, t: &mut Task<'_>) -> Result<Identity> {
    let m = t.meta(|| file.metadata())?;
    if m.uid() != rustix::process::geteuid().as_raw()
        || m.mode() & 0o7777 != if directory { 0o700 } else { 0o600 }
        || (directory && !m.is_dir())
        || (!directory && (!m.is_file() || m.nlink() != 1 || m.len() > maximum))
    {
        return Err(AnchorError::InvalidSource);
    }
    Ok(Identity {
        device: m.dev(),
        inode: m.ino(),
    })
}
fn member(
    dir: &File,
    name: &str,
    directory: bool,
    create: bool,
    t: &mut Task<'_>,
) -> Result<Option<File>> {
    t.meta(|| {
        let flags = if directory {
            OFlags::RDONLY | OFlags::DIRECTORY
        } else {
            OFlags::RDWR
        };
        let flags = flags
            | OFlags::CLOEXEC
            | OFlags::NOFOLLOW
            | if create {
                OFlags::CREATE | OFlags::EXCL
            } else {
                OFlags::empty()
            };
        match rustix::fs::openat(dir, name, flags, Mode::from_raw_mode(0o600)).map_err(io) {
            Ok(fd) => Ok(Some(File::from(fd))),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    })
}
fn required(dir: &File, name: &str, directory: bool, t: &mut Task<'_>) -> Result<File> {
    member(dir, name, directory, false, t)?.ok_or(AnchorError::TenantUnavailable)
}
fn lock(
    dir: &File,
    create: bool,
    t: &mut Task<'_>,
    hooks: &faults::Hooks,
    root: bool,
) -> Result<(OwnedFileLock, Identity)> {
    let file = match member(dir, "LOCK", false, false, t)? {
        Some(f) => f,
        None if create => {
            let f = member(dir, "LOCK", false, true, t)?.ok_or(AnchorError::SourceUnavailable)?;
            hooks.hit(if root {
                faults::FaultPoint::RootLockCreated
            } else {
                faults::FaultPoint::TenantLockCreated
            })?;
            f
        }
        None => return Err(AnchorError::InvalidSource),
    };
    let id = private(&file, false, 0, t)?;
    let lock = t
        .meta(
            || match OwnedFileLock::try_acquire(file, FileLockMode::Exclusive) {
                Ok(lock) => Ok(Some(lock)),
                Err(std::fs::TryLockError::WouldBlock) => Ok(None),
                Err(error) => Err(std::io::Error::other(error.to_string())),
            },
        )?
        .ok_or(AnchorError::Busy)?;
    let current = required(dir, "LOCK", false, t)?;
    if private(&current, false, 0, t)? != id {
        return Err(AnchorError::IdentityChanged);
    }
    if create {
        t.meta(|| lock.as_file().sync_all())?;
        hooks.hit(if root {
            faults::FaultPoint::RootLockFileSynced
        } else {
            faults::FaultPoint::TenantLockFileSynced
        })?;
        t.meta(|| dir.sync_all())?;
        hooks.hit(if root {
            faults::FaultPoint::RootLockDirectorySynced
        } else {
            faults::FaultPoint::TenantLockDirectorySynced
        })?;
    }
    Ok((lock, id))
}
fn read<const N: usize>(
    dir: &File,
    name: &str,
    t: &mut Task<'_>,
) -> Result<Option<([u8; N], Identity)>> {
    let Some(mut f) = member(dir, name, false, false, t)? else {
        return Ok(None);
    };
    let id = private(&f, false, N as u64, t)?;
    let before = t.meta(|| f.metadata())?;
    if before.len() != N as u64 {
        return Err(AnchorError::InvalidSource);
    }
    let mut bytes = [0; N];
    t.read(&mut f, &mut bytes)?;
    let after = t.meta(|| f.metadata())?;
    let current = required(dir, name, false, t)?;
    if private(&current, false, N as u64, t)? != id
        || before.mtime() != after.mtime()
        || before.mtime_nsec() != after.mtime_nsec()
        || before.ctime() != after.ctime()
        || before.ctime_nsec() != after.ctime_nsec()
        || before.len() != after.len()
    {
        return Err(AnchorError::IdentityChanged);
    }
    Ok(Some((bytes, id)))
}
fn scan(
    dir: &File,
    t: &mut Task<'_>,
    mut visitor: impl FnMut(&str, &mut Task<'_>) -> Result<()>,
) -> Result<()> {
    let mut entries = t.meta(|| rustix::fs::Dir::read_from(dir).map_err(io))?;
    loop {
        let entry = t.meta(|| entries.read().transpose().map_err(io))?;
        let Some(entry) = entry else { break };
        let name = entry
            .file_name()
            .to_str()
            .map_err(|_| AnchorError::InvalidSource)?;
        if name != "." && name != ".." {
            visitor(name, t)?;
        }
    }
    Ok(())
}
fn write_temporary(
    dir: &File,
    name: &str,
    bytes: &[u8],
    t: &mut Task<'_>,
    hooks: &faults::Hooks,
    points: [faults::FaultPoint; 4],
) -> Result<()> {
    let mut file = match member(dir, name, false, false, t)? {
        Some(f) => {
            private(&f, false, bytes.len() as u64, t)?;
            f
        }
        None => member(dir, name, false, true, t)?.ok_or(AnchorError::SourceUnavailable)?,
    };
    private(&file, false, bytes.len() as u64, t)?;
    hooks.hit(points[0])?;
    t.meta(|| file.set_len(0))?;
    hooks.hit(points[1])?;
    t.write(&mut file, bytes)?;
    hooks.hit(points[2])?;
    t.meta(|| file.sync_all())?;
    hooks.hit(points[3])?;
    // Do not install an unlinked/replaced descriptor after a hook or syscall.
    let current = required(dir, name, false, t)?;
    if private(&current, false, bytes.len() as u64, t)?
        != private(&file, false, bytes.len() as u64, t)?
    {
        return Err(AnchorError::IdentityChanged);
    }
    Ok(())
}
fn rename(dir: &File, temporary: &str, name: &str, t: &mut Task<'_>) -> Result<()> {
    // A late metadata wrapper may already have renamed. From this point every
    // failure must be classified as an uncertain publication.
    t.meta(|| rustix::fs::renameat(dir, temporary, dir, name).map_err(io))
        .map_err(|_| AnchorError::PublicationUncertain)
}
impl Root {
    pub fn open(
        config: &DirectoryAnchorConfig,
        t: &mut Task<'_>,
        initialize: bool,
        hooks: &faults::Hooks,
    ) -> Result<Self> {
        let path = &config.source;
        if !valid_identity(&config.authority)
            || config.freshness.is_zero()
            || config.freshness > MAXIMUM_FRESHNESS
            || !path.is_absolute()
            || path.as_os_str().len() > 4096
            || !path
                .components()
                .all(|c| matches!(c, Component::RootDir | Component::Normal(_)))
            || !config.database_root.is_absolute()
        {
            return Err(AnchorError::InvalidConfiguration);
        }
        let canonical = t.meta(|| fs::canonicalize(path))?;
        let database = t.meta(|| fs::canonicalize(&config.database_root))?;
        if !t.meta(|| fs::metadata(&database))?.is_dir() {
            return Err(AnchorError::InvalidConfiguration);
        }
        if canonical != *path
            || canonical.starts_with(&database)
            || database.starts_with(&canonical)
        {
            return Err(AnchorError::InvalidConfiguration);
        }
        let file = t.meta(|| {
            rustix::fs::openat(
                rustix::fs::CWD,
                path,
                OFlags::DIRECTORY | OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                Mode::empty(),
            )
            .map(File::from)
            .map_err(io)
        })?;
        let identity = private(&file, true, 0, t)?;
        let _initial_capacity = if initialize {
            Some(t.capacity(&file, config.emergency_reserve_bytes)?)
        } else {
            None
        };
        let (_guard, lock_id) = lock(&file, initialize, t, hooks, true)?;
        let marker = match read::<MARKER_BYTES>(&file, "AUTHORITY", t)? {
            Some((bytes, id)) => {
                if bytes != codec::marker(&config.authority) {
                    return Err(AnchorError::InvalidSource);
                }
                id
            }
            None if initialize => {
                scan(&file, t, |n, _| {
                    if matches!(n, "LOCK" | "AUTHORITY.tmp") {
                        Ok(())
                    } else {
                        Err(AnchorError::InvalidSource)
                    }
                })?;
                let _capacity = t.capacity(&file, config.emergency_reserve_bytes)?;
                write_temporary(
                    &file,
                    "AUTHORITY.tmp",
                    &codec::marker(&config.authority),
                    t,
                    hooks,
                    [
                        faults::FaultPoint::AuthorityTemporaryCreated,
                        faults::FaultPoint::AuthorityTemporaryTruncated,
                        faults::FaultPoint::AuthorityWritten,
                        faults::FaultPoint::AuthorityFileSynced,
                    ],
                )?;
                if member(&file, "AUTHORITY", false, false, t)?.is_some() {
                    return Err(AnchorError::IdentityChanged);
                }
                hooks.hit(faults::FaultPoint::AuthorityBeforeRename)?;
                let current = t.meta(|| fs::symlink_metadata(path))?;
                if current.file_type().is_symlink()
                    || current.dev() != identity.device
                    || current.ino() != identity.inode
                    || t.meta(|| fs::canonicalize(path))? != *path
                    || private(&required(&file, "LOCK", false, t)?, false, 0, t)? != lock_id
                    || member(&file, "AUTHORITY", false, false, t)?.is_some()
                {
                    return Err(AnchorError::IdentityChanged);
                }
                rename(&file, "AUTHORITY.tmp", "AUTHORITY", t)?;
                hooks
                    .hit(faults::FaultPoint::AuthorityRenamed)
                    .map_err(|_| AnchorError::PublicationUncertain)?;
                t.meta(|| file.sync_all())
                    .map_err(|_| AnchorError::PublicationUncertain)?;
                hooks
                    .hit(faults::FaultPoint::AuthorityDirectorySynced)
                    .map_err(|_| AnchorError::PublicationUncertain)?;
                private(
                    &required(&file, "AUTHORITY", false, t)?,
                    false,
                    MARKER_BYTES as u64,
                    t,
                )?
            }
            None => return Err(AnchorError::InvalidSource),
        };
        let root = Self {
            file,
            path: canonical,
            identity,
            marker,
            lock: lock_id,
        };
        root.count_tenants(t)?;
        root.verify(&config.authority, t)?;
        Ok(root)
    }
    pub fn verify(&self, authority: &str, t: &mut Task<'_>) -> Result<()> {
        let path = t.meta(|| fs::symlink_metadata(&self.path))?;
        if path.file_type().is_symlink()
            || path.dev() != self.identity.device
            || path.ino() != self.identity.inode
            || t.meta(|| fs::canonicalize(&self.path))? != self.path
            || private(&self.file, true, 0, t)? != self.identity
        {
            return Err(AnchorError::IdentityChanged);
        }
        let (bytes, id) =
            read::<MARKER_BYTES>(&self.file, "AUTHORITY", t)?.ok_or(AnchorError::InvalidSource)?;
        if id != self.marker || bytes != codec::marker(authority) {
            return Err(AnchorError::IdentityChanged);
        }
        let f = required(&self.file, "LOCK", false, t)?;
        if private(&f, false, 0, t)? != self.lock {
            return Err(AnchorError::IdentityChanged);
        }
        Ok(())
    }
    fn count_tenants(&self, t: &mut Task<'_>) -> Result<usize> {
        let mut count = 0;
        scan(&self.file, t, |n, t| {
            if matches!(n, "LOCK" | "AUTHORITY" | "AUTHORITY.tmp") {
                let file = required(&self.file, n, false, t)?;
                private(
                    &file,
                    false,
                    if n == "LOCK" { 0 } else { MARKER_BYTES as u64 },
                    t,
                )?;
                return Ok(());
            }
            if n.len() != 64
                || !n
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(AnchorError::InvalidSource);
            }
            count += 1;
            if count > MAXIMUM_TENANTS {
                return Err(AnchorError::CapacityExceeded);
            }
            let d = required(&self.file, n, true, t)?;
            if private(&d, true, 0, t)?.device != self.identity.device {
                return Err(AnchorError::IdentityChanged);
            }
            Ok(())
        })?;
        Ok(count)
    }
    fn tenant(
        &self,
        tenant: &str,
        create: bool,
        t: &mut Task<'_>,
        hooks: &faults::Hooks,
    ) -> Result<Tenant> {
        let name = blake3::Hash::from_bytes(codec::key(tenant))
            .to_hex()
            .to_string();
        let file = match member(&self.file, &name, true, false, t)? {
            Some(f) => f,
            None if create => {
                if self.count_tenants(t)? == MAXIMUM_TENANTS {
                    return Err(AnchorError::CapacityExceeded);
                }
                t.meta(|| {
                    rustix::fs::mkdirat(&self.file, name.as_str(), Mode::from_raw_mode(0o700))
                        .map_err(io)
                })?;
                hooks.hit(faults::FaultPoint::TenantDirectoryCreated)?;
                t.meta(|| self.file.sync_all())?;
                hooks.hit(faults::FaultPoint::TenantDirectorySynced)?;
                required(&self.file, &name, true, t)?
            }
            None => return Err(AnchorError::TenantUnavailable),
        };
        let id = private(&file, true, 0, t)?;
        if id.device != self.identity.device {
            return Err(AnchorError::IdentityChanged);
        }
        let (lock, lock_id) = lock(&file, create, t, hooks, false)?;
        let mut count = 0;
        scan(&file, t, |n, t| {
            count += 1;
            if count > 6
                || !matches!(
                    n,
                    "LOCK" | "SEED" | "SEED.tmp" | "READY" | "HEAD" | "HEAD.tmp"
                )
            {
                Err(AnchorError::InvalidSource)
            } else {
                let f = required(&file, n, false, t)?;
                private(
                    &f,
                    false,
                    if matches!(n, "LOCK" | "READY") {
                        0
                    } else {
                        HEAD_BYTES as u64
                    },
                    t,
                )?;
                Ok(())
            }
        })?;
        let d = Tenant {
            file,
            name,
            identity: id,
            lock,
            lock_identity: lock_id,
        };
        d.verify(self, t)?;
        Ok(d)
    }
    pub fn refresh(
        &self,
        authority: &str,
        tenant: &str,
        known: Option<ObservedHead>,
        t: &mut Task<'_>,
    ) -> Result<ObservedHead> {
        let d = self.tenant(tenant, false, t, &faults::Hooks::default())?;
        d.ready(t)?;
        let h = d
            .head(authority, tenant, t)?
            .ok_or(AnchorError::InvalidSource)?;
        if let Some(k) = known {
            k.successor(h)?;
        }
        if known != Some(h) {
            t.require_write()?;
            let head = required(&d.file, "HEAD", false, t)?;
            t.meta(|| head.sync_all())?;
            let ready = required(&d.file, "READY", false, t)?;
            t.meta(|| ready.sync_all())?;
            t.meta(|| d.file.sync_all())?;
            t.meta(|| self.file.sync_all())?;
            if d.head(authority, tenant, t)? != Some(h) {
                return Err(AnchorError::IdentityChanged);
            }
        }
        d.verify(self, t)?;
        Ok(h)
    }
    pub fn pending_seed(
        &self,
        authority: &str,
        tenant: &str,
        t: &mut Task<'_>,
    ) -> Result<Option<AnchorState>> {
        let d = match self.tenant(tenant, false, t, &faults::Hooks::default()) {
            Ok(d) => d,
            Err(AnchorError::TenantUnavailable) => return Ok(None),
            Err(e) => return Err(e),
        };
        if let Some(ready) = member(&d.file, "READY", false, false, t)? {
            private(&ready, false, 0, t)?;
            return Ok(None);
        }
        let Some((bytes, _)) = read::<HEAD_BYTES>(&d.file, "SEED", t)? else {
            return Ok(None);
        };
        let seed = codec::decode(authority, tenant, &bytes)?;
        if seed.revision != 1
            || d.head(authority, tenant, t)?
                .is_some_and(|h| h.head != seed)
        {
            return Err(AnchorError::InvalidSource);
        }
        d.verify(self, t)?;
        Ok(Some(seed.state))
    }
    pub fn bootstrap(
        &self,
        config: &DirectoryAnchorConfig,
        tenant: &str,
        state: AnchorState,
        known: Option<ObservedHead>,
        t: &mut Task<'_>,
        hooks: &faults::Hooks,
    ) -> Result<(ObservedHead, bool)> {
        let (root_lock, id) = lock(&self.file, false, t, hooks, true)?;
        if id != self.lock {
            return Err(AnchorError::IdentityChanged);
        }
        let _capacity = t.capacity(&self.file, config.emergency_reserve_bytes)?;
        let d = self.tenant(tenant, true, t, hooks)?;
        let expected = codec::encode(&config.authority, tenant, 1, state)?;
        let seed = read::<HEAD_BYTES>(&d.file, "SEED", t)?;
        if let Some((b, _)) = &seed
            && *b != expected
        {
            return Err(AnchorError::Changed);
        }
        let current = d.head(&config.authority, tenant, t)?;
        if known.is_some() && current.is_none() {
            return Err(AnchorError::SuccessionRejected);
        }
        if let Some(old) = current
            && (old.head.state != state || old.head.revision != 1)
        {
            return Err(AnchorError::Changed);
        }
        let ready = member(&d.file, "READY", false, false, t)?;
        if let Some(f) = ready {
            private(&f, false, 0, t)?;
            if current.is_none() || seed.is_none() {
                return Err(AnchorError::InvalidSource);
            }
        }
        if seed.is_none() {
            if current.is_some() {
                return Err(AnchorError::InvalidSource);
            }
            write_temporary(
                &d.file,
                "SEED.tmp",
                &expected,
                t,
                hooks,
                [
                    faults::FaultPoint::SeedTemporaryCreated,
                    faults::FaultPoint::SeedTemporaryTruncated,
                    faults::FaultPoint::SeedWritten,
                    faults::FaultPoint::SeedFileSynced,
                ],
            )?;
            d.verify(self, t)?;
            hooks.hit(faults::FaultPoint::SeedBeforeRename)?;
            self.verify(&config.authority, t)?;
            d.verify(self, t)?;
            if member(&d.file, "SEED", false, false, t)?.is_some() {
                return Err(AnchorError::IdentityChanged);
            }
            rename(&d.file, "SEED.tmp", "SEED", t)?;
            hooks
                .hit(faults::FaultPoint::SeedRenamed)
                .map_err(|_| AnchorError::PublicationUncertain)?;
            t.meta(|| d.file.sync_all())?;
            hooks.hit(faults::FaultPoint::SeedDirectorySynced)?;
        }
        if current.is_none() {
            d.install(self, &expected, t, hooks, |t| {
                self.verify(&config.authority, t)?;
                if d.head(&config.authority, tenant, t)?.is_some() {
                    return Err(AnchorError::IdentityChanged);
                }
                Ok(())
            })?;
        }
        let complete = (|| {
            let ready = match member(&d.file, "READY", false, false, t)? {
                Some(f) => f,
                None => {
                    let f = member(&d.file, "READY", false, true, t)?
                        .ok_or(AnchorError::SourceUnavailable)?;
                    hooks.hit(faults::FaultPoint::ReadyCreated)?;
                    f
                }
            };
            private(&ready, false, 0, t)?;
            t.meta(|| ready.sync_all())?;
            hooks.hit(faults::FaultPoint::ReadyFileSynced)?;
            d.ready(t)?;
            t.meta(|| d.file.sync_all())?;
            hooks.hit(faults::FaultPoint::ReadyDirectorySynced)?;
            t.meta(|| self.file.sync_all())?;
            hooks.hit(faults::FaultPoint::RegistrationRootSynced)?;
            d.verify(self, t)?;
            if private(root_lock.as_file(), false, 0, t)? != self.lock {
                return Err(AnchorError::IdentityChanged);
            }
            let h = d
                .head(&config.authority, tenant, t)?
                .ok_or(AnchorError::InvalidSource)?;
            if let Some(k) = known {
                k.successor(h)?;
            }
            Ok((h, current.is_some()))
        })();
        complete.map_err(|_| AnchorError::PublicationUncertain)
    }
    pub fn publish(
        &self,
        config: &DirectoryAnchorConfig,
        tenant: &str,
        forward: ForwardPublication<'_>,
        known: Option<ObservedHead>,
        t: &mut Task<'_>,
        hooks: &faults::Hooks,
    ) -> Result<(ObservedHead, bool)> {
        let ForwardPublication { target, proof } = forward;
        let d = self.tenant(tenant, false, t, &faults::Hooks::default())?;
        d.ready(t)?;
        let old = d
            .head(&config.authority, tenant, t)?
            .ok_or(AnchorError::InvalidSource)?;
        if let Some(k) = known {
            k.successor(old)?;
        }
        if !proof.matches_tenant(tenant) || proof.target() != target.security {
            return Err(AnchorError::SuccessionRejected);
        }
        if old.head.state == target {
            // An uncertain previous rename may have committed this exact target.
            // Confirm durability, never follow another writer's different target.
            let f = required(&d.file, "HEAD", false, t)?;
            t.meta(|| f.sync_all())?;
            t.meta(|| d.file.sync_all())?;
            if known.is_none() {
                t.meta(|| self.file.sync_all())?;
            }
            d.verify(self, t)?;
            return Ok((old, true));
        }
        if proof.base() != Some(old.head.state.security)
            || target.policy_generation < old.head.state.policy_generation
            || (target.policy_generation == old.head.state.policy_generation
                && target.policy_digest != old.head.state.policy_digest)
            || proof
                .steps()
                .last()
                .is_none_or(|s| s.policy_digest != target.policy_digest)
        {
            return Err(AnchorError::SuccessionRejected);
        }
        let revision = old
            .head
            .revision
            .checked_add(1)
            .ok_or(AnchorError::SuccessionRejected)?;
        let bytes = codec::encode(&config.authority, tenant, revision, target)?;
        let next = codec::decode(&config.authority, tenant, &bytes)?;
        codec::successor(old.head, next)?;
        let _capacity = t.capacity(&d.file, config.emergency_reserve_bytes)?;
        d.install(self, &bytes, t, hooks, |t| {
            self.verify(&config.authority, t)?;
            if d.head(&config.authority, tenant, t)? != Some(old) {
                return Err(AnchorError::IdentityChanged);
            }
            Ok(())
        })?;
        if known.is_none() {
            t.meta(|| self.file.sync_all())
                .map_err(|_| AnchorError::PublicationUncertain)?;
        }
        let actual = d
            .head(&config.authority, tenant, t)
            .map_err(|_| AnchorError::PublicationUncertain)?
            .ok_or(AnchorError::PublicationUncertain)?;
        if actual.head != next {
            return Err(AnchorError::PublicationUncertain);
        }
        Ok((actual, false))
    }
}
impl Tenant {
    fn verify(&self, root: &Root, t: &mut Task<'_>) -> Result<()> {
        let current = required(&root.file, &self.name, true, t)?;
        if private(&current, true, 0, t)? != self.identity
            || private(&self.file, true, 0, t)? != self.identity
        {
            return Err(AnchorError::IdentityChanged);
        }
        let f = required(&self.file, "LOCK", false, t)?;
        if private(&f, false, 0, t)? != self.lock_identity
            || private(self.lock.as_file(), false, 0, t)? != self.lock_identity
        {
            return Err(AnchorError::IdentityChanged);
        }
        Ok(())
    }
    fn ready(&self, t: &mut Task<'_>) -> Result<()> {
        private(&required(&self.file, "READY", false, t)?, false, 0, t)?;
        let seed = required(&self.file, "SEED", false, t)?;
        private(&seed, false, HEAD_BYTES as u64, t)?;
        if t.meta(|| seed.metadata())?.len() != HEAD_BYTES as u64 {
            return Err(AnchorError::InvalidSource);
        }
        Ok(())
    }
    fn head(
        &self,
        authority: &str,
        tenant: &str,
        t: &mut Task<'_>,
    ) -> Result<Option<ObservedHead>> {
        read::<HEAD_BYTES>(&self.file, "HEAD", t)?
            .map(|(b, identity)| {
                codec::decode(authority, tenant, &b).map(|head| ObservedHead {
                    head,
                    identity,
                    tenant_identity: self.identity,
                    lock_identity: self.lock_identity,
                })
            })
            .transpose()
    }
    fn install(
        &self,
        root: &Root,
        bytes: &[u8],
        t: &mut Task<'_>,
        hooks: &faults::Hooks,
        validate: impl FnOnce(&mut Task<'_>) -> Result<()>,
    ) -> Result<()> {
        let (temporary, name) = ("HEAD.tmp", "HEAD");
        write_temporary(
            &self.file,
            temporary,
            bytes,
            t,
            hooks,
            [
                faults::FaultPoint::TemporaryCreated,
                faults::FaultPoint::TemporaryTruncated,
                faults::FaultPoint::Written,
                faults::FaultPoint::FileSynced,
            ],
        )?;
        self.verify(root, t)?;
        hooks.hit(faults::FaultPoint::BeforeRename)?;
        self.verify(root, t)?;
        validate(t)?;
        rename(&self.file, temporary, name, t)?;
        let finish = (|| {
            hooks.hit(faults::FaultPoint::Renamed)?;
            t.meta(|| self.file.sync_all())?;
            hooks.hit(faults::FaultPoint::DirectorySynced)?;
            self.verify(root, t)?;
            t.check()
        })();
        finish.map_err(|_| AnchorError::PublicationUncertain)
    }
}
