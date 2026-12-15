//! Actual namespace authority, no-replace races and admission boundaries.
use super::*;
use crate::encrypted_manifest::files::retirement::ClockGuard;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase, RetirementRecord};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::time::{Duration, UNIX_EPOCH};
mod capacity;
mod conflicts;
mod support;
mod types;
use support::*;
