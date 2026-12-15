use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};

pub const KEY_ARN: &str = "arn:aws:kms:us-east-1:123456789012:key/five-sdk-test";

pub struct FakeKms {
    pub address: SocketAddr,
    stop: Arc<AtomicBool>,
    pub generates: Arc<AtomicUsize>,
    pub decrypts: Arc<AtomicUsize>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FakeKms {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let generates = Arc::new(AtomicUsize::new(0));
        let decrypts = Arc::new(AtomicUsize::new(0));
        let thread_stop = Arc::clone(&stop);
        let thread_generates = Arc::clone(&generates);
        let thread_decrypts = Arc::clone(&decrypts);
        let thread = std::thread::spawn(move || {
            let mut keys = HashMap::<String, (String, [u8; 32])>::new();
            while !thread_stop.load(Ordering::Acquire) {
                let Some(mut stream) = accept(&listener, &thread_stop) else {
                    continue;
                };
                if thread_stop.load(Ordering::Acquire) {
                    break;
                }
                let (headers, body) = read_request(&mut stream);
                let target = headers
                    .lines()
                    .find_map(|line| {
                        line.to_ascii_lowercase()
                            .strip_prefix("x-amz-target: ")
                            .map(str::to_owned)
                    })
                    .expect("signed KMS target");
                assert!(headers.to_ascii_lowercase().contains("aws4-hmac-sha256"));
                assert_eq!(body["KeyId"], KEY_ARN);
                let context = body["EncryptionContext"]["cogniviumdb.context.v1"]
                    .as_str()
                    .expect("canonical encryption context")
                    .to_owned();
                assert_eq!(context.len(), 130);
                assert!(context.bytes().all(|byte| byte.is_ascii_hexdigit()));
                if target.ends_with("generatedatakey") {
                    let ordinal = u8::try_from(keys.len() + 1).expect("bounded test keys");
                    let ciphertext = STANDARD.encode([ordinal; 32]);
                    let plaintext = [ordinal.wrapping_add(64); 32];
                    keys.insert(ciphertext.clone(), (context, plaintext));
                    thread_generates.fetch_add(1, Ordering::SeqCst);
                    respond(
                        &mut stream,
                        &serde_json::json!({
                            "KeyId": KEY_ARN,
                            "CiphertextBlob": ciphertext,
                            "Plaintext": STANDARD.encode(plaintext),
                        })
                        .to_string(),
                    );
                } else if target.ends_with("decrypt") {
                    let ciphertext = body["CiphertextBlob"].as_str().expect("ciphertext blob");
                    let (expected_context, plaintext) =
                        keys.get(ciphertext).expect("known data key");
                    assert_eq!(expected_context, &context);
                    thread_decrypts.fetch_add(1, Ordering::SeqCst);
                    respond(
                        &mut stream,
                        &serde_json::json!({
                            "KeyId": KEY_ARN,
                            "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
                            "Plaintext": STANDARD.encode(plaintext),
                        })
                        .to_string(),
                    );
                } else {
                    panic!("unexpected KMS target");
                }
            }
        });
        Self {
            address,
            stop,
            generates,
            decrypts,
            thread: Some(thread),
        }
    }
}

impl Drop for FakeKms {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

fn accept(listener: &TcpListener, stop: &AtomicBool) -> Option<TcpStream> {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                return Some(stream);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if stop.load(Ordering::Acquire) {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("KMS listener failed: {error}"),
        }
    }
}

fn read_request(stream: &mut TcpStream) -> (String, serde_json::Value) {
    let mut bytes = Vec::new();
    let mut block = [0_u8; 4096];
    let (head_end, body_len) = loop {
        let count = stream.read(&mut block).unwrap();
        assert!(count > 0 && bytes.len() + count <= 64 * 1024);
        bytes.extend_from_slice(&block[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let end = end + 4;
            let head = std::str::from_utf8(&bytes[..end]).unwrap();
            let length = head
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length: ")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap();
            break (end, length);
        }
    };
    while bytes.len() < head_end + body_len {
        let count = stream.read(&mut block).unwrap();
        assert!(count > 0 && bytes.len() + count <= 64 * 1024);
        bytes.extend_from_slice(&block[..count]);
    }
    (
        std::str::from_utf8(&bytes[..head_end]).unwrap().to_owned(),
        serde_json::from_slice(&bytes[head_end..head_end + body_len]).unwrap(),
    )
}

fn respond(stream: &mut TcpStream, body: &str) {
    write!(
        stream,
        "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    stream.flush().unwrap();
}
