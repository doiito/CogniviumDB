use super::*;
use std::os::unix::fs::MetadataExt;

struct Input(Option<tempfile::TempDir>);
impl Drop for Input {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!("physical_metadata_retained_failure_root={:?}", root.keep());
        }
    }
}

fn identity(input: &dyn PositionedRead) -> (u64, u64, u64) {
    let metadata = input.physical_metadata().unwrap();
    (metadata.dev(), metadata.ino(), metadata.len())
}

#[test]
fn original_fd_metadata_survives_same_length_path_replacement_and_unlink() {
    let root = Input(Some(tempfile::tempdir().unwrap()));
    let directory = root.0.as_ref().unwrap().path();
    let path = directory.join("source");
    let retained = directory.join("retained");
    std::fs::write(&path, b"original").unwrap();
    let input = File::open(&path).unwrap();
    let original = identity(&input);
    std::fs::rename(&path, &retained).unwrap();
    std::fs::write(&path, b"replaced").unwrap();
    let replacement = File::open(&path).unwrap();
    assert_eq!(
        input.physical_len().unwrap(),
        replacement.physical_len().unwrap()
    );
    assert_ne!(identity(&replacement), original);
    assert_eq!(identity(&input), original);
    std::fs::remove_file(&retained).unwrap();
    assert_eq!(identity(&input), original);
    let mut bytes = [0; 8];
    assert_eq!(
        PositionedRead::read_at(&input, &mut bytes, 0).unwrap(),
        bytes.len()
    );
    assert_eq!(&bytes, b"original");
}

#[test]
fn unextended_positioned_backend_refuses_metadata_without_reads_or_fallback() {
    #[derive(Debug)]
    struct Unsupported;
    impl PositionedRead for Unsupported {
        fn read_at(&self, _: &mut [u8], _: u64) -> io::Result<usize> {
            panic!("metadata cannot be inferred from reads")
        }
    }
    assert_eq!(
        Unsupported.physical_metadata().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
}

#[test]
fn original_directory_descriptor_is_rejected_as_a_physical_file() {
    let root = Input(Some(tempfile::tempdir().unwrap()));
    let input = File::open(root.0.as_ref().unwrap().path()).unwrap();
    assert_eq!(
        input.physical_metadata().unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}
