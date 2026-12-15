use super::*;
use std::io::{Seek, SeekFrom, Write};

struct Input(Option<tempfile::TempDir>);
impl Drop for Input {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!("physical_len_retained_failure_root={:?}", root.keep());
        }
    }
}

#[test]
fn actual_original_fd_length_follows_growth_truncation_and_ignores_path_replacement() {
    let root = Input(Some(tempfile::tempdir().unwrap()));
    let path = root.0.as_ref().unwrap().path().join("source");
    std::fs::write(&path, b"original").unwrap();
    let input = File::open(&path).unwrap();
    let mut writer = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    assert_eq!(input.physical_len().unwrap(), 8);
    writer.seek(SeekFrom::End(0)).unwrap();
    writer.write_all(b" suffix").unwrap();
    assert_eq!(input.physical_len().unwrap(), 15);
    std::fs::rename(&path, path.with_extension("original")).unwrap();
    std::fs::write(&path, b"replacement is a different inode").unwrap();
    assert_eq!(input.physical_len().unwrap(), 15);
    writer.set_len(3).unwrap();
    assert_eq!(input.physical_len().unwrap(), 3);
    let mut data = [0; 4];
    assert_eq!(PositionedRead::read_at(&input, &mut data, 0).unwrap(), 3);
    assert_eq!(&data[..3], b"ori");
    assert_eq!(
        File::open(root.0.as_ref().unwrap().path())
            .unwrap()
            .physical_len()
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn an_unextended_positioned_backend_refuses_length_without_reading() {
    #[derive(Debug)]
    struct NoLength;
    impl PositionedRead for NoLength {
        fn read_at(&self, _: &mut [u8], _: u64) -> io::Result<usize> {
            panic!("length must not infer EOF from reads")
        }
    }
    assert_eq!(
        NoLength.physical_len().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
}
