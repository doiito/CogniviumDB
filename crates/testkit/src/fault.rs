//! Test-only control plumbing; production owners must compile their hooks out.
use std::{
    ffi::OsString,
    fmt::Debug,
    fs::{File, OpenOptions},
    io::{self, Write},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

mod releasable_pause;
pub use releasable_pause::FaultPause;
use releasable_pause::PauseWaiter;

#[derive(Debug, Clone, Copy)]
pub enum FaultAction {
    Error,
    Panic,
    Exit,
}

#[derive(Debug)]
struct Injection<P> {
    point: P,
    remaining: usize,
    action: InjectionAction,
}

#[derive(Debug)]
enum InjectionAction {
    Fault(FaultAction),
    Pause(PauseAction),
    ReleasablePause(PauseWaiter),
}

#[derive(Debug)]
struct PauseAction {
    marker: PathBuf,
    payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct FaultController<P> {
    injection: Arc<Mutex<Option<Injection<P>>>>,
    triggered: Arc<AtomicBool>,
}

impl<P> Default for FaultController<P> {
    fn default() -> Self {
        Self {
            injection: Arc::new(Mutex::new(None)),
            triggered: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl<P: Copy + Eq + Debug> FaultController<P> {
    pub fn arm(&self, point: P, occurrence: usize, action: FaultAction) -> io::Result<()> {
        self.arm_action(point, occurrence, InjectionAction::Fault(action))
    }

    fn arm_action(&self, point: P, occurrence: usize, action: InjectionAction) -> io::Result<()> {
        if occurrence == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fault occurrence must be positive",
            ));
        }
        let mut injection = self
            .injection
            .lock()
            .map_err(|_| io::Error::other("fault controller poisoned"))?;
        if injection.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a fault is already armed",
            ));
        }
        *injection = Some(Injection {
            point,
            remaining: occurrence,
            action,
        });
        self.triggered.store(false, Ordering::Release);
        Ok(())
    }

    pub fn arm_pause(
        &self,
        point: P,
        occurrence: usize,
        marker: PathBuf,
        payload: Vec<u8>,
    ) -> io::Result<()> {
        if occurrence == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fault occurrence must be positive",
            ));
        }
        validate_marker(&marker, &payload)?;
        self.arm_action(
            point,
            occurrence,
            InjectionAction::Pause(PauseAction { marker, payload }),
        )
    }

    /// Pause the selected hit until the returned scope owner releases it.
    /// Dropping that owner also releases the worker during test unwinding.
    pub fn arm_releasable_pause(&self, point: P, occurrence: usize) -> io::Result<FaultPause> {
        let (owner, waiter) = releasable_pause::new();
        self.arm_action(point, occurrence, InjectionAction::ReleasablePause(waiter))?;
        Ok(owner)
    }

    pub fn was_triggered(&self) -> bool {
        self.triggered.load(Ordering::Acquire)
    }
    pub fn hit(&self, point: P) -> io::Result<()> {
        let action = {
            let mut injection = self
                .injection
                .lock()
                .map_err(|_| io::Error::other("fault controller poisoned"))?;
            let Some(armed) = injection.as_mut().filter(|armed| armed.point == point) else {
                return Ok(());
            };
            armed.remaining -= 1;
            if armed.remaining > 0 {
                return Ok(());
            }
            injection.take().expect("matched injection").action
        };
        self.triggered.store(true, Ordering::Release);
        match action {
            InjectionAction::Fault(FaultAction::Error) => {
                Err(io::Error::other(format!("injected I/O error at {point:?}")))
            }
            InjectionAction::Fault(FaultAction::Panic) => panic!("injected unwind at {point:?}"),
            InjectionAction::Fault(FaultAction::Exit) => std::process::exit(86),
            InjectionAction::Pause(action) => pause(action),
            InjectionAction::ReleasablePause(waiter) => waiter.wait(),
        }
    }
}

fn validate_marker(marker: &Path, payload: &[u8]) -> io::Result<()> {
    if payload.is_empty() || payload.len() > 4_096 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pause marker payload is outside its bound",
        ));
    }
    if !marker.is_absolute()
        || marker
            .components()
            .any(|component| !matches!(component, Component::RootDir | Component::Normal(_)))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pause marker path must be absolute and normalized",
        ));
    }
    let parent = marker
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "pause marker has no parent"))?;
    let canonical_parent = std::fs::canonicalize(parent)?;
    let file_name = marker
        .file_name()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "pause marker has no file name")
        })?;
    if canonical_parent.join(file_name) != marker {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pause marker parent must be canonical",
        ));
    }
    Ok(())
}

fn pause(action: PauseAction) -> io::Result<()> {
    let file_name = action
        .marker
        .file_name()
        .ok_or_else(|| io::Error::other("pause marker lost its file name"))?;
    let mut pending_name = OsString::from(".");
    pending_name.push(file_name);
    pending_name.push(".pending");
    let pending = action
        .marker
        .parent()
        .ok_or_else(|| io::Error::other("pause marker lost its parent"))?
        .join(pending_name);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut marker = options.open(&pending)?;
    marker.write_all(&action.payload)?;
    marker.sync_all()?;
    std::fs::hard_link(&pending, &action.marker)?;
    let parent = action
        .marker
        .parent()
        .ok_or_else(|| io::Error::other("pause marker lost its parent"))?;
    File::open(parent)?.sync_all()?;
    std::fs::remove_file(pending)?;
    File::open(parent)?.sync_all()?;
    loop {
        std::thread::park();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_hits_trigger_exactly_once_and_unwind_does_not_poison_controller() {
        let controller = FaultController::<u8>::default();
        assert!(controller.arm(1, 0, FaultAction::Error).is_err());
        controller.arm(1, 37, FaultAction::Error).unwrap();
        assert!(controller.arm(1, 1, FaultAction::Error).is_err());
        let mut threads = Vec::new();
        for _ in 0..4 {
            let controller = controller.clone();
            threads.push(std::thread::spawn(move || {
                (0..25).filter(|_| controller.hit(1).is_err()).count()
            }));
        }
        assert_eq!(
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .sum::<usize>(),
            1
        );
        assert!(controller.was_triggered());
        controller.arm(2, 1, FaultAction::Panic).unwrap();
        assert!(!controller.was_triggered());
        assert!(std::panic::catch_unwind(|| controller.hit(2)).is_err());
        controller.arm(3, 1, FaultAction::Error).unwrap();
        assert!(controller.hit(3).is_err());
        assert!(controller.hit(3).is_ok());
    }

    #[test]
    fn pause_configuration_is_bounded_canonical_and_exclusive() {
        let temporary = tempfile::tempdir().unwrap();
        let marker = temporary.path().join("ready");
        let controller = FaultController::<u8>::default();
        assert!(
            controller
                .arm_pause(1, 0, marker.clone(), b"ready".to_vec())
                .is_err()
        );
        assert!(
            controller
                .arm_pause(1, 1, marker.clone(), Vec::new())
                .is_err()
        );
        controller
            .arm_pause(1, 1, marker, b"ready".to_vec())
            .unwrap();
        assert!(controller.arm(1, 1, FaultAction::Error).is_err());
    }
}
