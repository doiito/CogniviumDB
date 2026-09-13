use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::{ArtifactBuildWorkspace, ArtifactByteSource, ArtifactRangeSnapshot};

use crate::format::RetentionTable;

pub const RETENTION_GENERATION_FILE_COUNT: usize = 8;

#[derive(Debug, Clone)]
pub struct RetentionGenerationFiles {
    files: BTreeMap<String, Arc<dyn ArtifactByteSource>>,
}

impl RetentionGenerationFiles {
    pub fn from_workspace(workspace: &dyn ArtifactBuildWorkspace) -> Result<Self> {
        let mut files = BTreeMap::new();
        for table in tables() {
            for name in [
                retention_data_file_name(table),
                retention_tree_file_name(table),
            ] {
                let file = workspace.open_final(name)?;
                if file.metadata.bytes != file.source.len() {
                    return Err(corrupt(
                        "retention final-file metadata length disagrees with source",
                    ));
                }
                files.insert(name.to_owned(), file.source);
            }
        }
        Self::new(files)
    }

    pub fn from_snapshot(snapshot: &ArtifactRangeSnapshot) -> Result<Self> {
        if snapshot.manifest.body.files.len() != RETENTION_GENERATION_FILE_COUNT
            || snapshot.files.len() != RETENTION_GENERATION_FILE_COUNT
        {
            return Err(corrupt(
                "retention generation does not contain exactly eight files",
            ));
        }
        let expected = expected_names();
        if snapshot
            .manifest
            .body
            .files
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            != expected
            || snapshot
                .files
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>()
                != expected
        {
            return Err(corrupt("retention generation file set is not canonical"));
        }
        let mut files = BTreeMap::new();
        for (name, file) in &snapshot.files {
            let manifest = snapshot.manifest.body.files.get(name).ok_or_else(|| {
                corrupt("retention range file is absent from its artifact manifest")
            })?;
            if manifest != &file.metadata || manifest.bytes != file.source.len() {
                return Err(corrupt("retention range file metadata is inconsistent"));
            }
            files.insert(name.clone(), file.source.clone());
        }
        Self::new(files)
    }

    pub fn data(&self, table: RetentionTable) -> Arc<dyn ArtifactByteSource> {
        self.files[retention_data_file_name(table)].clone()
    }

    pub fn tree(&self, table: RetentionTable) -> Arc<dyn ArtifactByteSource> {
        self.files[retention_tree_file_name(table)].clone()
    }

    fn new(files: BTreeMap<String, Arc<dyn ArtifactByteSource>>) -> Result<Self> {
        if files.len() != RETENTION_GENERATION_FILE_COUNT {
            return Err(corrupt("retention generation file count is invalid"));
        }
        Ok(Self { files })
    }
}

pub const fn retention_data_file_name(table: RetentionTable) -> &'static str {
    match table {
        RetentionTable::Schedule => "schedule.data",
        RetentionTable::Chunk => "chunk.data",
        RetentionTable::Evidence => "evidence.data",
        RetentionTable::Claim => "claim.data",
    }
}

pub const fn retention_tree_file_name(table: RetentionTable) -> &'static str {
    match table {
        RetentionTable::Schedule => "schedule.tree",
        RetentionTable::Chunk => "chunk.tree",
        RetentionTable::Evidence => "evidence.tree",
        RetentionTable::Claim => "claim.tree",
    }
}

fn tables() -> [RetentionTable; 4] {
    [
        RetentionTable::Schedule,
        RetentionTable::Chunk,
        RetentionTable::Evidence,
        RetentionTable::Claim,
    ]
}

fn expected_names() -> BTreeSet<&'static str> {
    tables()
        .into_iter()
        .flat_map(|table| {
            [
                retention_data_file_name(table),
                retention_tree_file_name(table),
            ]
        })
        .collect()
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_GENERATION_CORRUPT", message)
}
