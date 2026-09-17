use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
};

use cognivium_common::{Result, StableError};
use cognivium_integrity_tree::TreeBuildWorkspace;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, GovernedWriter, metadata_operation},
};

use crate::{
    corrupt,
    faults::{FaultPoint, Hooks},
    io,
};

pub(super) struct GenerationTreeWorkspace<'a> {
    directory: PathBuf,
    file_ordinal: usize,
    governor: DeviceIoGovernor,
    context: IoContext,
    hooks: &'a Hooks,
    levels: BTreeMap<u32, PathBuf>,
}

impl<'a> GenerationTreeWorkspace<'a> {
    pub(super) fn new(
        directory: &Path,
        file_ordinal: usize,
        governor: DeviceIoGovernor,
        context: IoContext,
        hooks: &'a Hooks,
    ) -> Self {
        Self {
            directory: directory.to_path_buf(),
            file_ordinal,
            governor,
            context,
            hooks,
            levels: BTreeMap::new(),
        }
    }

    fn path(&self, level: u32) -> PathBuf {
        self.directory.join(format!(
            ".tree-build-{:020}-{level:02}.scratch",
            self.file_ordinal
        ))
    }

    fn require_level(&self, level: u32) -> Result<&Path> {
        self.levels
            .get(&level)
            .map(PathBuf::as_path)
            .ok_or_else(|| {
                corrupt(format!(
                    "generation integrity scratch level is missing: {level}"
                ))
            })
    }

    fn create_level(&mut self, level: u32) -> Result<(PathBuf, fs::File)> {
        if self.levels.contains_key(&level) {
            return Err(corrupt(format!(
                "generation integrity scratch level already exists: {level}"
            )));
        }
        let path = self.path(level);
        let file = io::create_new_file(&path, &self.governor, self.context)?;
        self.levels.insert(level, path.clone());
        Ok((path, file))
    }

    fn verify_file_length(&self, file: &fs::File, expected: u64) -> Result<()> {
        let actual = metadata_operation(&self.governor, self.context, || file.metadata())
            .map_err(map_governed)?
            .len();
        if actual != expected {
            return Err(corrupt(
                "generation integrity scratch length differs from its frozen plan",
            ));
        }
        Ok(())
    }
}

impl TreeBuildWorkspace for GenerationTreeWorkspace<'_> {
    fn write_level(
        &mut self,
        level: u32,
        expected_bytes: u64,
        emit: &mut dyn FnMut(&mut dyn Write) -> Result<()>,
    ) -> Result<()> {
        let (_path, file) = self.create_level(level)?;
        let mut writer = GovernedWriter::new(file, self.governor.clone(), self.context);
        emit(&mut writer)?;
        writer.flush().map_err(crate::io_error)?;
        let file = writer.into_inner();
        self.verify_file_length(&file, expected_bytes)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegrityScratchLevelWritten)
    }

    fn transform_level(
        &mut self,
        source_level: u32,
        source_bytes: u64,
        target_level: u32,
        target_bytes: u64,
        transform: &mut dyn FnMut(&mut dyn Read, &mut dyn Write) -> Result<()>,
    ) -> Result<()> {
        let source_path = self.require_level(source_level)?.to_path_buf();
        let source = io::open_regular(&source_path, &self.governor, self.context)?;
        self.verify_file_length(&source, source_bytes)?;
        let (_target_path, target) = self.create_level(target_level)?;
        let mut reader = GovernedReader::new(source, self.governor.clone(), self.context);
        let mut writer = GovernedWriter::new(target, self.governor.clone(), self.context);
        transform(&mut reader, &mut writer)?;
        writer.flush().map_err(crate::io_error)?;
        let target = writer.into_inner();
        self.verify_file_length(&target, target_bytes)?;
        self.hooks
            .hit(FaultPoint::GenerationIntegrityScratchLevelWritten)
    }

    fn read_level(
        &mut self,
        level: u32,
        expected_bytes: u64,
        consume: &mut dyn FnMut(&mut dyn Read) -> Result<()>,
    ) -> Result<()> {
        let path = self.require_level(level)?.to_path_buf();
        let file = io::open_regular(&path, &self.governor, self.context)?;
        self.verify_file_length(&file, expected_bytes)?;
        let mut reader = GovernedReader::new(file, self.governor.clone(), self.context);
        consume(&mut reader)
    }

    fn remove_level(&mut self, level: u32) -> Result<()> {
        let path = self.require_level(level)?.to_path_buf();
        io::remove_file(&path, &self.governor, self.context)?;
        self.levels.remove(&level);
        Ok(())
    }
}

impl Drop for GenerationTreeWorkspace<'_> {
    fn drop(&mut self) {
        for path in self.levels.values() {
            let _ = fs::remove_file(path);
        }
    }
}

fn map_governed(value: StableError) -> StableError {
    if value.code == "IO_ERROR" {
        crate::io_error(std::io::Error::other(value.message))
    } else {
        value
    }
}
