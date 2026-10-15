use std::{
    fs::{self, File},
    os::unix::fs::PermissionsExt as _,
    path::Path,
};

pub fn write_private(path: &Path, bytes: &[u8]) {
    let staging = path.with_extension("next");
    fs::write(&staging, bytes).expect("write private staging file");
    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))
        .expect("set private staging mode");
    File::open(&staging)
        .and_then(|file| file.sync_all())
        .expect("sync private staging file");
    fs::rename(&staging, path).expect("publish private file");
    File::open(path.parent().expect("private file parent"))
        .and_then(|file| file.sync_all())
        .expect("sync private file directory");
}
