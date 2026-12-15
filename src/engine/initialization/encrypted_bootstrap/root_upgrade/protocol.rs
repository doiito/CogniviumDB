//! Fixed root protocol through the retained original directory capability.
use super::super::super::root_metadata::{RootMetadataIo, identity, incompatible, stream_error};
use super::*;

use cognivium_common::database_format::{ENCRYPTED_ROOT_V3, EncryptedRootFormat};
use cognivium_resource_governor::stream_io::GovernedWriter;
use rustix::fs::{Mode, OFlags};
use std::{fs::File, io::Write, os::unix::fs::MetadataExt};

pub(super) use super::super::super::root_metadata::TEMPORARY;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Point {
    Checked,
    Created,
    Permissions,
    Written,
    FileSynced,
    Renamed,
    DirectorySynced,
    Verified,
}

#[derive(Default)]
pub(super) struct Hooks<'a> {
    #[cfg(test)]
    pub(super) after: Option<&'a mut dyn FnMut(Point) -> Result<()>>,
    #[cfg(test)]
    pub(super) fail_write_after: Option<usize>,
    _lifetime: std::marker::PhantomData<&'a ()>,
}

impl Hooks<'_> {
    fn hit(&mut self, point: Point) -> Result<()> {
        #[cfg(test)]
        if let Some(callback) = &mut self.after {
            return callback(point);
        }
        let _ = point;
        Ok(())
    }
}

pub(super) fn publish(source: &CapturedRootUpgrade, hooks: &mut Hooks<'_>) -> Result<()> {
    source.require_physical_ready()?;
    let c = RootMetadataIo::new(
        source.lease.directory(),
        &source.directory,
        &source.governor,
        source.deadline,
    );
    c.require_directory()?;
    let (selected, original, bytes) = c.read_fixed::<50>("FORMAT")?;
    let format = EncryptedRootFormat::decode(&bytes)
        .map_err(|error| Error::IncompatibleFormat(error.message))?;
    c.require_database_id(source.database_id)?;
    c.require_no_debt()?;
    hooks.hit(Point::Checked)?;
    let installed = match format {
        EncryptedRootFormat::LegacyV2 => {
            // Neither the selected old marker nor an existing temporary is
            // truncated. A crash prefix remains owned by the recovery protocol.
            let mut temporary = c.open(
                TEMPORARY,
                OFlags::RDWR | OFlags::CREATE | OFlags::EXCL,
                Mode::from_raw_mode(original.mode() & 0o777),
            )?;
            let created = c.meta(|| temporary.metadata())?;
            c.require_selected(TEMPORARY, &created, 0)?;
            hooks.hit(Point::Created)?;
            c.meta(|| {
                rustix::fs::fchmod(&temporary, Mode::from_raw_mode(original.mode() & 0o777))
                    .map_err(std::io::Error::from)
            })?;
            hooks.hit(Point::Permissions)?;
            write(source, &mut temporary, hooks)?;
            hooks.hit(Point::Written)?;
            c.meta(|| temporary.sync_all())?;
            hooks.hit(Point::FileSynced)?;
            c.require_directory()?;
            c.require_selected("FORMAT", &original, 50)?;
            c.require_selected(TEMPORARY, &created, 50)?;
            c.meta(|| {
                rustix::fs::renameat(
                    source.lease.directory(),
                    TEMPORARY,
                    source.lease.directory(),
                    "FORMAT",
                )
                .map_err(std::io::Error::from)
            })?;
            hooks.hit(Point::Renamed)?;
            created
        }
        EncryptedRootFormat::RetentionV3 => {
            // A previous directory sync may have failed after rename. Always
            // repeat both syncs; visible bytes alone never grant the fence.
            c.meta(|| selected.sync_all())?;
            hooks.hit(Point::FileSynced)?;
            original
        }
    };
    c.meta(|| source.lease.directory().sync_all())?;
    hooks.hit(Point::DirectorySynced)?;
    c.require_directory()?;
    let (_, final_marker, bytes) = c.read_fixed::<50>("FORMAT")?;
    if bytes != *ENCRYPTED_ROOT_V3 || identity(&final_marker) != identity(&installed) {
        return Err(incompatible());
    }
    c.require_database_id(source.database_id)?;
    c.require_no_debt()?;
    hooks.hit(Point::Verified)?;
    source.deadline.check().map_err(|_| Error::DeadlineExceeded)
}

fn write(source: &CapturedRootUpgrade, file: &mut File, hooks: &Hooks<'_>) -> Result<()> {
    #[cfg(test)]
    let mut target = PartialWriter {
        file,
        remaining: hooks.fail_write_after,
    };
    #[cfg(not(test))]
    let mut target = {
        let _ = hooks;
        file
    };
    GovernedWriter::with_deadline(
        &mut target,
        source.governor.clone(),
        IoContext::commit_recovery(),
        source.deadline,
    )
    .write_all(ENCRYPTED_ROOT_V3)
    .map_err(stream_error)
}

#[cfg(test)]
struct PartialWriter<'a> {
    file: &'a mut File,
    remaining: Option<usize>,
}

#[cfg(test)]
impl Write for PartialWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match self.remaining {
            None => self.file.write(buffer),
            Some(0) => Err(std::io::Error::from_raw_os_error(5)),
            Some(remaining) => {
                let n = self.file.write(&buffer[..buffer.len().min(remaining)])?;
                self.remaining = Some(remaining - n);
                Ok(n)
            }
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
