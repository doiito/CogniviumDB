use std::{collections::VecDeque, io, io::Write, sync::Mutex};

use cognivium_common::positioned_io::PositionedRead;

use super::*;

#[derive(Debug)]
struct AppendOnRead {
    file: File,
    append: Mutex<Option<File>>,
}

impl PositionedRead for AppendOnRead {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        if let Some(mut writer) = self.append.lock().unwrap().take() {
            writer.write_all(b"-concurrent-tail")?;
        }
        PositionedRead::read_at(&self.file, output, offset)
    }
}

impl crate::BackupReadSource for AppendOnRead {
    fn physical_bytes(&self) -> io::Result<u64> {
        crate::BackupReadSource::physical_bytes(&self.file)
    }
}

#[test]
fn append_during_actual_copy_is_bounded_for_prefix_and_rejected_for_complete_file() {
    for extent in [BackupSourceExtent::Prefix, BackupSourceExtent::Complete] {
        let root = FailureRoot::new();
        let source = root.path().join("source");
        fs::write(&source, b"original").unwrap();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "wal/current".into(),
            descriptor(&source, b"original"),
            Arc::new(AppendOnRead {
                file: File::open(&source).unwrap(),
                append: Mutex::new(Some(
                    fs::OpenOptions::new().append(true).open(&source).unwrap(),
                )),
            }),
            extent,
        )
        .unwrap();
        let output = root.path().join("backup");
        let outcome = crate::publish(plan, &output, 7, 1, |_| Ok(()));
        if extent == BackupSourceExtent::Prefix {
            outcome.unwrap();
            assert_eq!(fs::read(output.join("wal/current")).unwrap(), b"original");
        } else {
            assert_eq!(outcome.unwrap_err().code, "BACKUP_IO_ERROR");
            assert!(!output.join(crate::MANIFEST).exists());
        }
        assert_eq!(fs::read(source).unwrap(), b"original-concurrent-tail");
        assert_eq!(memory.usage().used, 0);
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Interrupt,
    Short,
    Zero,
    Oversized,
    Fail,
}

#[derive(Debug)]
struct ScriptedInput(Mutex<VecDeque<Step>>);

impl PositionedRead for ScriptedInput {
    fn read_at(&self, output: &mut [u8], offset: u64) -> io::Result<usize> {
        match self.0.lock().unwrap().pop_front() {
            Some(Step::Interrupt) => Err(io::ErrorKind::Interrupted.into()),
            Some(Step::Zero) => Ok(0),
            Some(Step::Oversized) => Ok(output.len() + 1),
            Some(Step::Fail) => Err(io::Error::other("injected positioned source failure")),
            short => {
                let bytes = b"original";
                let start = offset.min(bytes.len() as u64) as usize;
                let count = output
                    .len()
                    .min(bytes.len() - start)
                    .min(if short.is_some() { 2 } else { usize::MAX });
                output[..count].copy_from_slice(&bytes[start..start + count]);
                Ok(count)
            }
        }
    }
}

impl crate::BackupReadSource for ScriptedInput {
    fn physical_bytes(&self) -> io::Result<u64> {
        Ok(8)
    }
}

#[test]
fn positioned_short_progress_interrupts_and_invalid_backend_results_keep_exact_digest_contract() {
    for (steps, success) in [
        (vec![Step::Interrupt, Step::Short, Step::Short], true),
        (vec![Step::Short, Step::Zero], false),
        (vec![Step::Oversized], false),
        (vec![Step::Short, Step::Fail], false),
    ] {
        let root = FailureRoot::new();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "data".into(),
            descriptor(&root.path().join("no-path"), b"original"),
            Arc::new(ScriptedInput(Mutex::new(steps.into()))),
            BackupSourceExtent::Prefix,
        )
        .unwrap();
        let output = root.path().join("backup");
        let result = crate::publish(plan, &output, 7, 1, |_| Ok(()));
        assert_eq!(result.is_ok(), success);
        if success {
            assert_eq!(fs::read(output.join("data")).unwrap(), b"original");
        } else {
            assert_eq!(result.unwrap_err().code, "BACKUP_IO_ERROR");
            assert!(!output.join(crate::MANIFEST).exists());
        }
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn empty_pinned_extent_preserves_full_file_and_zero_prefix_semantics() {
    for (extent, original, success) in [
        (BackupSourceExtent::Complete, b"".as_slice(), true),
        (BackupSourceExtent::Prefix, b"tail".as_slice(), true),
        (BackupSourceExtent::Complete, b"tail".as_slice(), false),
    ] {
        let root = FailureRoot::new();
        let source = root.path().join("source");
        fs::write(&source, original).unwrap();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "empty".into(),
            descriptor(&source, b""),
            Arc::new(File::open(&source).unwrap()),
            extent,
        )
        .unwrap();
        let output = root.path().join("backup");
        let result = crate::publish(plan, &output, 7, 1, |_| Ok(()));
        assert_eq!(result.is_ok(), success);
        if success {
            assert!(fs::read(output.join("empty")).unwrap().is_empty());
        } else {
            assert!(!output.exists());
        }
        assert_eq!(memory.usage().used, 0);
    }
}
