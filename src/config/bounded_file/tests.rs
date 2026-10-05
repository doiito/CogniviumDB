use std::fs;
use std::io::Write;

use super::*;

#[test]
fn exact_bound_empty_oversized_and_invalid_paths_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("config.json");
    fs::write(&path, b"bounded").unwrap();
    assert_eq!(read(&path, 7).unwrap(), b"bounded");
    assert_eq!(read(&path, 6).unwrap_err().code, "CONFIG_FILE_SHAPE");
    fs::write(&path, b"").unwrap();
    assert_eq!(read(&path, 7).unwrap_err().code, "CONFIG_FILE_SHAPE");
    for path in [
        Path::new("relative.json"),
        Path::new("/"),
        Path::new("/../config.json"),
    ] {
        assert_eq!(read(path, 7).unwrap_err().code, "CONFIG_FILE_PATH");
    }
    assert_eq!(read(root.path(), 7).unwrap_err().code, "CONFIG_FILE_SHAPE");
    let error = read(&root.path().join("private-customer-path"), 7).unwrap_err();
    assert!(!error.to_string().contains("private-customer"));
    let oversized_path = format!("/{}", "x".repeat(MAX_PATH_BYTES));
    assert_eq!(
        read(Path::new(&oversized_path), 7).unwrap_err().code,
        "CONFIG_FILE_PATH"
    );
    assert_eq!(read(&path, 0).unwrap_err().code, "CONFIG_FILE_PATH");
}

#[cfg(unix)]
#[test]
fn non_utf8_path_is_rejected_without_opening() {
    use std::os::unix::ffi::OsStrExt;
    let path = Path::new(std::ffi::OsStr::from_bytes(b"/private-\xff-config.json"));
    assert_eq!(read(path, 7).unwrap_err().code, "CONFIG_FILE_PATH");
}

#[cfg(unix)]
#[test]
fn symlink_parent_symlink_leaf_and_fifo_are_rejected_without_blocking() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    fs::create_dir(&real).unwrap();
    fs::write(real.join("config.json"), b"config").unwrap();
    symlink(&real, root.path().join("alias")).unwrap();
    symlink(real.join("config.json"), root.path().join("alias.json")).unwrap();
    for path in [
        root.path().join("alias/config.json"),
        root.path().join("alias.json"),
    ] {
        assert_eq!(read(&path, 10).unwrap_err().code, "CONFIG_FILE_IO");
    }
    let fifo = root.path().join("fifo");
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &fifo,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        0,
    )
    .unwrap();
    assert_eq!(read(&fifo, 10).unwrap_err().code, "CONFIG_FILE_SHAPE");
}

#[test]
fn deterministic_in_place_change_is_rejected_after_read() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("config.json");
    fs::write(&path, b"bounded").unwrap();
    let file = File::open(&path).unwrap();
    let error = read_snapshot(file, 64, |_| {
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"changed")
            .unwrap();
    })
    .unwrap_err();
    assert_eq!(error.code, "CONFIG_FILE_CHANGED");
    assert_eq!(fs::read(path).unwrap(), b"boundedchanged");
}
