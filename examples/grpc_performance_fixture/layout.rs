use std::path::{Path, PathBuf};

use super::filesystem::create_private_directory;
use crate::{FixtureError, FixtureResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArmName {
    Http,
    Grpc,
}

impl ArmName {
    pub(crate) const fn value(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Grpc => "grpc",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ArmLayout {
    pub(crate) name: ArmName,
    pub(crate) database: PathBuf,
    pub(crate) source: PathBuf,
    pub(crate) control: PathBuf,
}

#[derive(Debug)]
pub(crate) struct Layout {
    root: PathBuf,
    shared: PathBuf,
    base: PathBuf,
}

impl Layout {
    pub(crate) fn prepare(root: &Path) -> FixtureResult<Self> {
        require_empty_private_root(root)?;
        let root = root
            .canonicalize()
            .map_err(|_| FixtureError::new("fixture-root"))?;
        let shared = root.join("shared");
        let base = root.join(".fixture-build");
        create_private_directory(&shared)?;
        create_private_directory(&base)?;
        for name in [ArmName::Http, ArmName::Grpc] {
            create_private_directory(&root.join(name.value()))?;
        }
        Ok(Self { root, shared, base })
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn shared(&self) -> &Path {
        &self.shared
    }

    pub(crate) fn base_root(&self) -> PathBuf {
        self.base.clone()
    }

    pub(crate) fn base_database(&self) -> PathBuf {
        self.base.join("database")
    }

    pub(crate) fn base_source(&self) -> PathBuf {
        self.base.join("security-source")
    }

    pub(crate) fn base_control(&self) -> PathBuf {
        self.base.join("security-control.json")
    }

    pub(crate) fn base_policy(&self) -> PathBuf {
        self.base.join("policy.json")
    }

    pub(crate) fn arms(&self) -> [ArmLayout; 2] {
        [self.arm(ArmName::Http), self.arm(ArmName::Grpc)]
    }

    fn arm(&self, name: ArmName) -> ArmLayout {
        let root = self.root.join(name.value());
        ArmLayout {
            name,
            database: root.join("database"),
            source: root.join("security-source"),
            control: root.join("security-control.json"),
        }
    }
}

#[cfg(unix)]
fn require_empty_private_root(root: &Path) -> FixtureResult<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if !root.is_absolute()
        || root.as_os_str().len() > 4096
        || root.to_str().is_none()
        || root
            .canonicalize()
            .map_err(|_| FixtureError::new("fixture-root"))?
            != root
    {
        return Err(FixtureError::new("fixture-root"));
    }
    let metadata =
        std::fs::symlink_metadata(root).map_err(|_| FixtureError::new("fixture-root"))?;
    if !metadata.file_type().is_dir()
        || metadata.file_type().is_symlink()
        || metadata.permissions().mode() & 0o777 != 0o700
        || metadata.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(FixtureError::new("fixture-root-mode"));
    }
    if std::fs::read_dir(root)
        .map_err(|_| FixtureError::new("fixture-root"))?
        .next()
        .is_some()
    {
        return Err(FixtureError::new("fixture-root-not-empty"));
    }
    Ok(())
}

#[cfg(not(unix))]
fn require_empty_private_root(_: &Path) -> FixtureResult<()> {
    Err(FixtureError::new("fixture-platform"))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn layout_requires_canonical_empty_private_root() {
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(Layout::prepare(root.path()).is_ok());

        let nonempty = tempfile::tempdir().unwrap();
        std::fs::set_permissions(nonempty.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(nonempty.path().join("owned"), b"x").unwrap();
        assert!(Layout::prepare(nonempty.path()).is_err());

        let public = tempfile::tempdir().unwrap();
        std::fs::set_permissions(public.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(Layout::prepare(public.path()).is_err());
    }
}
