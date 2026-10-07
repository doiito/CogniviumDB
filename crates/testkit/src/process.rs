//! Bounded process and loopback fixtures, never linked by default database builds.
use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

#[derive(Debug)]
pub struct ChildGuard(pub Child);

#[derive(Debug, Clone, Copy)]
pub enum ChildSignal {
    Terminate,
    Kill,
}

/// Waits for an atomically published fault marker while checking child liveness.
pub fn wait_for_pause_marker(child: &mut ChildGuard, marker: &Path) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if marker.try_exists()? {
            return Ok(());
        }
        if let Some(status) = child.0.try_wait()? {
            return Err(io::Error::other(format!(
                "child exited before pause: {status}"
            )));
        }
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Signals only the still-owned child and reaps it with a monotonic deadline.
#[cfg(unix)]
pub fn signal_and_wait(child: &mut ChildGuard, signal: ChildSignal) -> io::Result<ExitStatus> {
    if let Some(status) = child.0.try_wait()? {
        return Ok(status);
    }
    match signal {
        ChildSignal::Kill => child.0.kill()?,
        ChildSignal::Terminate => {
            let status = run(Command::new("kill")
                .arg("-TERM")
                .arg(child.0.id().to_string()))?;
            if !status.success() {
                return Err(io::Error::other("child SIGTERM failed"));
            }
        }
    }
    child.wait()
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl ChildGuard {
    pub fn start(command: &mut Command) -> io::Result<Self> {
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map(Self)
    }
    pub fn first_line(&mut self) -> io::Result<String> {
        let stdout = self
            .0
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("stdout unavailable"))?;
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout)
                .read_line(&mut line)
                .and_then(|count| {
                    if count == 0 {
                        Err(io::ErrorKind::UnexpectedEof.into())
                    } else {
                        Ok(line)
                    }
                });
            let _ = sender.send(result);
        });
        receiver
            .recv_timeout(Duration::from_secs(30))
            .map_err(io::Error::other)?
    }
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.0.try_wait()? {
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

pub fn run(command: &mut Command) -> io::Result<ExitStatus> {
    let mut child = ChildGuard(
        command
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()?,
    );
    child.wait()
}

pub fn copy_tree(source: &Path, target: &Path) -> io::Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            copy_tree(&entry.path(), &target.join(entry.file_name()))?;
        } else if kind.is_file() {
            fs::copy(entry.path(), target.join(entry.file_name()))?;
        } else {
            return Err(io::Error::other(
                "fixture tree contains a non-regular entry",
            ));
        }
    }
    Ok(())
}

pub fn http_json(
    address: &str,
    bearer: &str,
    method: &str,
    path: &str,
    key: &str,
    body: &str,
) -> io::Result<(u16, serde_json::Value)> {
    let address = address.parse().map_err(io::Error::other)?;
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(5))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {bearer}\r\nIdempotency-Key: {key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut output = String::new();
    stream.read_to_string(&mut output)?;
    let (head, body) = output
        .split_once("\r\n\r\n")
        .ok_or_else(|| io::Error::other("invalid response"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| io::Error::other("missing status"))?
        .parse()
        .map_err(io::Error::other)?;
    Ok((
        status,
        serde_json::from_str(body).map_err(io::Error::other)?,
    ))
}
