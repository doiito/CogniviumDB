//! Process file locks released with their logical Rust owner.
#![forbid(unsafe_code)]

use std::fs::{File, TryLockError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileLockMode {
    Shared,
    Exclusive,
}

/// Owns one OS file lock. The locked file cannot be extracted from the guard.
#[derive(Debug)]
pub struct OwnedFileLock {
    file: File,
}

impl OwnedFileLock {
    pub fn acquire(file: File, mode: FileLockMode) -> std::io::Result<Self> {
        match mode {
            FileLockMode::Shared => file.lock_shared()?,
            FileLockMode::Exclusive => file.lock()?,
        }
        Ok(Self { file })
    }

    pub fn try_acquire(file: File, mode: FileLockMode) -> Result<Self, TryLockError> {
        match mode {
            FileLockMode::Shared => file.try_lock_shared()?,
            FileLockMode::Exclusive => file.try_lock()?,
        }
        Ok(Self { file })
    }

    pub fn as_file(&self) -> &File {
        &self.file
    }

    pub fn as_file_mut(&mut self) -> &mut File {
        &mut self.file
    }
}

impl Drop for OwnedFileLock {
    fn drop(&mut self) {
        // Cloned or fork-inherited descriptors may outlive this logical owner.
        let _ = self.file.unlock();
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use super::*;

    fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = directory.path().join("LOCK");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        (directory, path)
    }

    fn open(path: &std::path::Path) -> File {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap()
    }

    #[test]
    fn exclusive_owner_releases_lock_while_duplicate_descriptor_remains_open() {
        let (_directory, path) = fixture();
        let owner = OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive).unwrap();
        let duplicate = owner.as_file().try_clone().unwrap();
        assert!(matches!(
            OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive),
            Err(TryLockError::WouldBlock)
        ));
        assert!(matches!(
            OwnedFileLock::try_acquire(open(&path), FileLockMode::Shared),
            Err(TryLockError::WouldBlock)
        ));
        drop(owner);
        let reopened = OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive).unwrap();
        drop(reopened);
        drop(duplicate);
    }

    #[test]
    fn shared_owner_releases_only_its_lock_while_duplicate_descriptor_remains_open() {
        let (_directory, path) = fixture();
        let first = OwnedFileLock::try_acquire(open(&path), FileLockMode::Shared).unwrap();
        let duplicate = first.as_file().try_clone().unwrap();
        let second = OwnedFileLock::try_acquire(open(&path), FileLockMode::Shared).unwrap();
        assert!(matches!(
            OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive),
            Err(TryLockError::WouldBlock)
        ));
        drop(first);
        assert!(matches!(
            OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive),
            Err(TryLockError::WouldBlock)
        ));
        drop(second);
        let writer = OwnedFileLock::try_acquire(open(&path), FileLockMode::Exclusive).unwrap();
        drop(writer);
        drop(duplicate);
    }

    #[test]
    fn blocking_owner_waits_for_the_previous_logical_owner() {
        use std::sync::{Arc, Barrier};

        let (_directory, path) = fixture();
        let owner = OwnedFileLock::acquire(open(&path), FileLockMode::Exclusive).unwrap();
        let started = Arc::new(Barrier::new(2));
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        std::thread::scope(|scope| {
            let child_started = Arc::clone(&started);
            let child_completed = Arc::clone(&completed);
            let path = path.clone();
            scope.spawn(move || {
                child_started.wait();
                let waiting = OwnedFileLock::acquire(open(&path), FileLockMode::Exclusive).unwrap();
                child_completed.store(true, std::sync::atomic::Ordering::Release);
                drop(waiting);
            });
            started.wait();
            assert!(!completed.load(std::sync::atomic::Ordering::Acquire));
            drop(owner);
        });
        assert!(completed.load(std::sync::atomic::Ordering::Acquire));
    }
}
