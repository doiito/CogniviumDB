//! The original physical owner, with a separately published logical head.
use super::super::DatabaseLock;
#[cfg(not(unix))]
use super::super::database_lock_owner::DatabaseRootLease as WalRootLease;
#[cfg(unix)]
use super::super::database_lock_owner::ExclusiveDatabaseRootLease as WalRootLease;
use crate::engine::{Error, Result};
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_wal::EncryptedWalRuntime;
use std::{
    ops::{Deref, DerefMut},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, TryLockError,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
};

const READY: u8 = 0;
const RESERVED: u8 = 1;
const RUNNING: u8 = 2;
const DURABLE: u8 = 3;
const FENCED: u8 = 4;

#[cfg(unix)]
#[allow(dead_code)] // C2a ownership; C2b adds the private durable protocol.
pub(super) mod root_upgrade;
pub(super) struct WalOwnerSlot(Arc<Owner>);

struct Owner {
    physical: Mutex<EncryptedWalRuntime>,
    published: AtomicU64,
    observed_physical: AtomicU64,
    fenced: AtomicBool,
    phase: AtomicU8,
    registration: AtomicU64,
    #[cfg(unix)]
    root_upgrade: AtomicBool,
    #[cfg(unix)]
    parent: SharedMemoryBudget,
    waiting: Mutex<()>,
    changed: Condvar,
    #[cfg(test)]
    waiters: std::sync::atomic::AtomicUsize,
    _root: WalRootLease,
    _memory: MemoryReservation,
}

pub(super) struct WalBorrow<'a> {
    physical: MutexGuard<'a, EncryptedWalRuntime>,
    owner: &'a Owner,
}

/// Original no-caller-deadline admission waits here after dropping Engine.
pub(super) struct WalWaiter(Arc<Owner>);

/// Move-only authority to run one admitted append outside Engine.
pub(super) struct WalIoTask {
    owner: Arc<Owner>,
    registration: u64,
    original_head: u64,
    finished: bool,
    // owner retains the original root guard; fees outlive all task data.
    _memory: MemoryReservation,
}

impl WalOwnerSlot {
    pub(super) fn new(
        physical: EncryptedWalRuntime,
        parent: &SharedMemoryBudget,
        lock: &mut DatabaseLock,
    ) -> Result<Self> {
        let memory = parent
            .reserve(size_of::<Owner>() + size_of::<Self>() + 128)
            .map_err(memory_error)?;
        let head = physical.head();
        let fenced = physical.is_fenced();
        #[cfg(unix)]
        let root = lock.capture_exclusive_owned(parent, cognivium_common::Deadline::unbounded())?;
        #[cfg(not(unix))]
        let root = lock.capture_owned(parent, cognivium_common::Deadline::unbounded())?;
        root.require_owner(lock)?;
        Ok(Self(Arc::new(Owner {
            physical: Mutex::new(physical),
            published: AtomicU64::new(head),
            observed_physical: AtomicU64::new(head),
            fenced: AtomicBool::new(fenced),
            phase: AtomicU8::new(READY),
            registration: AtomicU64::new(0),
            #[cfg(unix)]
            root_upgrade: AtomicBool::new(false),
            #[cfg(unix)]
            parent: parent.clone(),
            waiting: Mutex::new(()),
            changed: Condvar::new(),
            #[cfg(test)]
            waiters: std::sync::atomic::AtomicUsize::new(0),
            _root: root,
            _memory: memory,
        })))
    }

    /// Borrow the original directory capability, retained by this physical
    /// WAL owner. Root upgrade phases must not reopen an arbitrary path.
    #[cfg(unix)]
    pub(super) fn original_root_directory(&self) -> &std::fs::File {
        self.0._root.directory()
    }

    pub(super) fn head(&self) -> u64 {
        if self.is_fenced() {
            self.0.observed_physical.load(Ordering::Acquire)
        } else {
            self.0.published.load(Ordering::Acquire)
        }
    }

    pub(super) fn is_fenced(&self) -> bool {
        self.0.fenced.load(Ordering::Acquire)
            || self.0.phase.load(Ordering::Acquire) == FENCED
            || self.0.physical.is_poisoned()
    }

    pub(super) fn require_readable(&self) -> Result<()> {
        if self.is_fenced() {
            Err(recovery())
        } else {
            Ok(())
        }
    }

    pub(super) fn waiter(&self) -> Result<Option<WalWaiter>> {
        self.require_readable()?;
        Ok((self.0.phase.load(Ordering::Acquire) != READY).then(|| WalWaiter(self.0.clone())))
    }

    #[cfg(test)]
    pub(super) fn waiting_for_test(&self) -> usize {
        self.0.waiters.load(Ordering::Acquire)
    }

    /// Never wait for physical I/O while the caller owns Engine.
    pub(super) fn access(&self) -> Result<WalBorrow<'_>> {
        self.require_readable()?;
        if self.0.phase.load(Ordering::Acquire) != READY {
            return Err(busy());
        }
        let physical = self.0.physical.try_lock().map_err(lock_error)?;
        Ok(WalBorrow {
            physical,
            owner: &self.0,
        })
    }

    pub(super) fn reserve(&self, expected: u64, parent: &SharedMemoryBudget) -> Result<WalIoTask> {
        let physical = self.access()?;
        if self.head() != expected || physical.head() != expected {
            return Err(busy());
        }
        let memory = parent
            .reserve(size_of::<WalIoTask>() + 128)
            .map_err(memory_error)?;
        let registration = self
            .0
            .registration
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("WAL task identity exhausted".into()))?;
        self.0
            .phase
            .compare_exchange(READY, RESERVED, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| busy())?;
        self.0.registration.store(registration, Ordering::Release);
        drop(physical);
        Ok(WalIoTask {
            owner: self.0.clone(),
            registration,
            original_head: expected,
            finished: false,
            _memory: memory,
        })
    }
}

impl Owner {
    fn set_phase(&self, phase: u8) {
        let _waiting = self
            .waiting
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.phase.store(phase, Ordering::Release);
        self.changed.notify_all();
    }
}

impl WalWaiter {
    /// Wait outside Engine using the caller's already captured endpoint.
    pub(super) fn wait_until(self, deadline: cognivium_common::Deadline) -> Result<()> {
        #[cfg(test)]
        let _probe = WaitingProbe::new(&self.0.waiters);
        let mut waiting = self.0.waiting.lock().map_err(|_| recovery())?;
        loop {
            if self.0.fenced.load(Ordering::Acquire)
                || self.0.physical.is_poisoned()
                || self.0.phase.load(Ordering::Acquire) == FENCED
            {
                return Err(recovery());
            }
            if self.0.phase.load(Ordering::Acquire) == READY {
                return Ok(());
            }
            let remaining = deadline.remaining();
            if remaining.is_zero() {
                return Err(Error::DeadlineExceeded);
            }
            waiting = if remaining == std::time::Duration::MAX {
                self.0.changed.wait(waiting).map_err(|_| recovery())?
            } else {
                self.0
                    .changed
                    .wait_timeout(waiting, remaining)
                    .map_err(|_| recovery())?
                    .0
            };
        }
    }

    pub(super) fn wait(self) -> Result<()> {
        #[cfg(test)]
        let _probe = WaitingProbe::new(&self.0.waiters);
        let mut waiting = self.0.waiting.lock().map_err(|_| recovery())?;
        loop {
            if self.0.fenced.load(Ordering::Acquire)
                || self.0.physical.is_poisoned()
                || self.0.phase.load(Ordering::Acquire) == FENCED
            {
                return Err(recovery());
            }
            if self.0.phase.load(Ordering::Acquire) == READY {
                return Ok(());
            }
            waiting = self.0.changed.wait(waiting).map_err(|_| recovery())?;
        }
    }
}

#[cfg(test)]
struct WaitingProbe<'a>(&'a std::sync::atomic::AtomicUsize);
#[cfg(test)]
impl<'a> WaitingProbe<'a> {
    fn new(counter: &'a std::sync::atomic::AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}
#[cfg(test)]
impl Drop for WaitingProbe<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Deref for WalBorrow<'_> {
    type Target = EncryptedWalRuntime;
    fn deref(&self) -> &Self::Target {
        &self.physical
    }
}
impl DerefMut for WalBorrow<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.physical
    }
}
impl Drop for WalBorrow<'_> {
    fn drop(&mut self) {
        self.owner
            .observed_physical
            .store(self.physical.head(), Ordering::Release);
        self.owner
            .fenced
            .store(self.physical.is_fenced(), Ordering::Release);
        if self.owner.phase.load(Ordering::Acquire) == READY {
            self.owner
                .published
                .store(self.physical.head(), Ordering::Release);
        }
    }
}

impl WalIoTask {
    fn require_identity(&self) -> Result<()> {
        if self.owner.registration.load(Ordering::Acquire) != self.registration || self.finished {
            return Err(recovery());
        }
        Ok(())
    }

    pub(super) fn run(
        &mut self,
        persist: impl FnOnce(&mut EncryptedWalRuntime) -> Result<()>,
    ) -> Result<()> {
        self.require_identity()?;
        self.owner
            .phase
            .compare_exchange(RESERVED, RUNNING, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| recovery())?;
        let mut physical = self.owner.physical.try_lock().map_err(lock_error)?;
        let result = persist(&mut physical);
        self.owner
            .observed_physical
            .store(physical.head(), Ordering::Release);
        match result {
            Ok(()) if self.original_head.checked_add(1) == Some(physical.head()) => {
                self.owner.set_phase(DURABLE);
                Ok(())
            }
            Ok(()) => {
                self.owner.set_phase(FENCED);
                Err(recovery())
            }
            Err(error) => {
                let uncertain = matches!(error, Error::RecoveryRequired { .. })
                    || physical.is_fenced()
                    || physical.head() != self.original_head;
                self.owner
                    .set_phase(if uncertain { FENCED } else { RESERVED });
                self.finished = uncertain;
                if uncertain && !matches!(error, Error::RecoveryRequired { .. }) {
                    Err(Error::RecoveryRequired {
                        code: "ENCRYPTED_WAL_OWNER_RECOVERY".into(),
                        message: format!("uncertain original WAL operation: {error}"),
                    })
                } else {
                    Err(error)
                }
            }
        }
    }

    pub(super) fn complete<T>(
        &mut self,
        slot: &WalOwnerSlot,
        apply: impl FnOnce(&mut EncryptedWalRuntime) -> Result<T>,
    ) -> Result<T> {
        self.require_identity()?;
        if !Arc::ptr_eq(&self.owner, &slot.0) || self.owner.phase.load(Ordering::Acquire) != DURABLE
        {
            return Err(recovery());
        }
        let mut physical = self.owner.physical.try_lock().map_err(lock_error)?;
        let result = apply(&mut physical);
        self.finished = true;
        match result {
            Ok(value)
                if !physical.is_fenced()
                    && self.original_head.checked_add(1) == Some(physical.head()) =>
            {
                self.owner
                    .published
                    .store(physical.head(), Ordering::Release);
                self.owner.set_phase(READY);
                Ok(value)
            }
            Ok(_) => {
                self.owner.set_phase(FENCED);
                Err(recovery())
            }
            Err(error) => {
                self.owner.set_phase(FENCED);
                Err(error)
            }
        }
    }
}

impl Drop for WalIoTask {
    fn drop(&mut self) {
        if !self.finished && self.owner.registration.load(Ordering::Acquire) == self.registration {
            let phase = self.owner.phase.load(Ordering::Acquire);
            self.owner
                .set_phase(if phase == RESERVED { READY } else { FENCED });
        }
    }
}

fn busy() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_WAL_OWNER_BUSY".into(),
        message: "the original WAL owner has an admitted operation".into(),
    }
}
fn recovery() -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_WAL_OWNER_RECOVERY".into(),
        message: "the original WAL operation requires authenticated reopen".into(),
    }
}
fn lock_error<T>(error: TryLockError<T>) -> Error {
    match error {
        TryLockError::WouldBlock => busy(),
        TryLockError::Poisoned(_) => recovery(),
    }
}
fn memory_error(error: cognivium_common::StableError) -> Error {
    Error::Backpressure {
        code: error.code,
        message: error.message,
    }
}
