use std::path::{Path, PathBuf};

use cognivium_common::Result;
use cognivium_soak_certification::{SoakPlan, WindowRequest, WorkloadPlan};

use crate::error::{corrupt, invalid};
use crate::request_store::{canonical_directory, parse_request_name, read_request};

/// A fully validated, durably published request presented to one worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedWorkerRequest {
    control_root: PathBuf,
    path: PathBuf,
    request: WindowRequest,
}

impl PublishedWorkerRequest {
    pub fn open(
        control_root: impl AsRef<Path>,
        path: impl AsRef<Path>,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
    ) -> Result<Self> {
        let control_root = canonical_directory(control_root.as_ref(), "soak control root")?;
        let state = canonical_directory(&control_root.join("state"), "soak state directory")?;
        let requests =
            canonical_directory(&state.join("requests"), "soak published request directory")?;
        let path = path.as_ref();
        if !path.is_absolute() {
            return Err(invalid("soak worker request path must be absolute"));
        }
        let canonical = std::fs::canonicalize(path)
            .map_err(|error| crate::error::io("resolve soak worker request", error))?;
        if canonical != path || canonical.parent() != Some(requests.as_path()) {
            return Err(invalid(
                "soak worker request must be a canonical member of its request directory",
            ));
        }
        let name = canonical
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or_else(|| corrupt("soak worker request name is not UTF-8"))?;
        let identity = parse_request_name(name)
            .ok_or_else(|| corrupt("soak worker request is not a final request name"))?;
        let request = read_request(&canonical, plan, workload, "published soak worker request")?;
        if identity != (request.sequence, request.attempt) {
            return Err(corrupt(
                "soak worker request name disagrees with its payload",
            ));
        }
        Ok(Self {
            control_root,
            path: canonical,
            request,
        })
    }

    pub fn control_root(&self) -> &Path {
        &self.control_root
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub const fn request(&self) -> &WindowRequest {
        &self.request
    }

    pub fn into_request(self) -> WindowRequest {
        self.request
    }
}
