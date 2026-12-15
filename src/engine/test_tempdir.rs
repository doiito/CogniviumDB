//! Preserve original Root regression inputs when their owning thread unwinds.
use std::{
    io::{self, Write},
    ops::Deref,
    path::{Path, PathBuf},
};

#[derive(Debug)]
pub(super) struct TempDir {
    original: Option<::tempfile::TempDir>,
    report: bool,
}

pub(super) fn tempdir() -> io::Result<TempDir> {
    ::tempfile::tempdir().map(TempDir::new)
}

pub(super) fn tempdir_in(parent: impl AsRef<Path>) -> io::Result<TempDir> {
    ::tempfile::tempdir_in(parent).map(TempDir::new)
}

impl TempDir {
    fn new(original: ::tempfile::TempDir) -> Self {
        Self {
            original: Some(original),
            report: true,
        }
    }

    pub(super) fn keep(mut self) -> PathBuf {
        self.original
            .take()
            .expect("temporary directory is still owned")
            .keep()
    }
}

impl Deref for TempDir {
    type Target = ::tempfile::TempDir;

    fn deref(&self) -> &Self::Target {
        self.original
            .as_ref()
            .expect("temporary directory is still owned")
    }
}

impl AsRef<Path> for TempDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(original) = self.original.take()
        {
            let retained = original.keep();
            if self.report {
                // A closed output stream must not cause a second unwind.
                let _ = writeln!(
                    io::stderr().lock(),
                    "retained_test_failure_root={retained:?}"
                );
            }
        }
    }
}

#[test]
fn normal_drop_removes_only_the_original_directory() {
    let parent = ::tempfile::tempdir().unwrap();
    let unrelated = parent.path().join("unrelated");
    std::fs::write(&unrelated, b"keep sibling").unwrap();
    let root = tempdir_in(parent.path()).unwrap();
    let path = root.path().to_owned();
    assert_eq!(path.parent(), Some(parent.path()));
    std::fs::write(path.join("original"), b"original bytes").unwrap();
    drop(root);
    assert!(!path.exists());
    assert_eq!(std::fs::read(unrelated).unwrap(), b"keep sibling");
}

#[test]
fn unwind_preserves_original_bytes_without_copying_or_extending_scope() {
    let parent = ::tempfile::tempdir().unwrap();
    let mut root = tempdir_in(parent.path()).unwrap();
    // This expected helper unwind is verified and cleaned by its own parent.
    root.report = false;
    let path = root.path().to_owned();
    std::fs::write(path.join("original"), b"failure input").unwrap();
    assert!(
        std::panic::catch_unwind(move || {
            let _root = root;
            panic!("expected directory-owner unwind");
        })
        .is_err()
    );
    assert_eq!(
        std::fs::read(path.join("original")).unwrap(),
        b"failure input"
    );
    drop(parent);
    assert!(!path.exists());
}

#[test]
fn explicit_keep_preserves_original_temp_parent_and_consumes_once() {
    let root = tempdir().unwrap();
    let path = root.path().to_owned();
    assert_eq!(path.parent(), Some(std::env::temp_dir().as_path()));
    std::fs::write(path.join("original"), b"kept bytes").unwrap();
    assert_eq!(root.keep(), path);
    assert_eq!(std::fs::read(path.join("original")).unwrap(), b"kept bytes");
    std::fs::remove_dir_all(path).unwrap();
}
