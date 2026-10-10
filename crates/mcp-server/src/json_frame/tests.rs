use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug)]
struct Fragmented {
    bytes: Vec<u8>,
    offset: usize,
    width: usize,
    pending: bool,
}
impl AsyncRead for Fragmented {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pending {
            self.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.pending = true;
        let end = self.offset
            + self
                .width
                .min(out.remaining())
                .min(self.bytes.len() - self.offset);
        out.put_slice(&self.bytes[self.offset..end]);
        self.offset = end;
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn duplicate_decoded_keys_anywhere_refuse_entire_frame_without_leaking_bytes() {
    for input in [
        r#"{"expected_active":null,"expected_active":"2"}"#,
        r#"{"expected_active":null,"expected_\u0061ctive":"2"}"#,
        r#"{"params":{"arguments":{"limits":{"deadline_ms":1,"deadline_ms":2}}}}"#,
        r#"{"a":[{"secret/path":"credential","secret/path":"other"}]}"#,
        r#"{"\uD83D\uDE80":1,"🚀":2}"#,
    ] {
        // The old generic parser accepts each ambiguous frame; it cannot be
        // the oracle for duplicate refusal after constructing a Value.
        serde_json::from_str::<serde_json::Value>(input).unwrap();
        for width in [1, 7, 8192] {
            let connection = ConnectionLifetime::default();
            let mut reader = StrictJsonLineReader::new(
                Fragmented {
                    bytes: format!("{input}\n").into_bytes(),
                    offset: 0,
                    width,
                    pending: true,
                },
                4096,
                16,
                1024,
                connection.clone(),
            );
            let mut output = Vec::new();
            let error = reader.read_to_end(&mut output).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(output.is_empty());
            assert!(connection.is_cancelled());
            assert_eq!(error.to_string(), invalid_frame().to_string());
            assert!(!format!("{reader:?}").contains("credential"));
            assert_eq!(
                reader.read_u8().await.unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }
}

#[test]
fn predecode_depth_and_node_limits_are_exact_and_do_not_materialize_values() {
    for bytes in [
        br#"{"a":[{"b":1},2]}"#.as_slice(),
        br#"{"x":null,"y":true,"z":"str"}"#,
        b"[]",
        b"0",
        b"18446744073709551615",
    ] {
        let value: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let mut depth = 0;
        let mut nodes = 0;
        let mut stack = vec![(&value, 1)];
        while let Some((value, current)) = stack.pop() {
            depth = depth.max(current);
            nodes += 1;
            match value {
                serde_json::Value::Array(items) => {
                    stack.extend(items.iter().map(|v| (v, current + 1)))
                }
                serde_json::Value::Object(items) => {
                    stack.extend(items.values().map(|v| (v, current + 1)))
                }
                _ => {}
            }
        }
        check::validate(bytes, depth, nodes).unwrap();
        assert!(check::validate(bytes, depth - 1, nodes).is_err());
        assert!(check::validate(bytes, depth, nodes - 1).is_err());
    }
}

#[tokio::test]
async fn strings_provider_json_and_separate_objects_keep_exact_bytes_across_fragmentation_and_eof()
{
    let input=br#"{"options_json":"{ \"version\":1, \"custom\":18446744073709551615, \"custom\":2 }","array":[{"a":1},{"a":2}],"n":18446744073709551615}"#;
    for trailing in [b"\r\n".as_slice(), b"\n", b""] {
        let mut bytes = input.to_vec();
        bytes.extend_from_slice(trailing);
        for width in [1, 2, 7, 31, 8192] {
            let connection = ConnectionLifetime::default();
            let mut reader = StrictJsonLineReader::new(
                Fragmented {
                    bytes: bytes.clone(),
                    offset: 0,
                    width,
                    pending: true,
                },
                4096,
                16,
                1024,
                connection.clone(),
            );
            let mut output = Vec::new();
            reader.read_to_end(&mut output).await.unwrap();
            assert_eq!(output, bytes);
            assert!(connection.is_input_closed());
            assert!(!connection.is_cancelled());
        }
    }
}

#[tokio::test]
async fn partial_json_is_not_exposed_before_complete_frame_and_valid_prefix_cannot_commit() {
    let (mut writer, inner) = tokio::io::duplex(64);
    let connection = ConnectionLifetime::default();
    let mut reader = StrictJsonLineReader::new(inner, 64, 8, 64, connection.clone());
    writer
        .write_all(br#"{"expected_active":null"#)
        .await
        .unwrap();
    let mut out = [0u8; 64];
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), reader.read(&mut out))
            .await
            .is_err()
    );
    assert!(!connection.is_input_closed());
    writer
        .write_all(br#", "expected_active":"2"}"#)
        .await
        .unwrap();
    writer.write_all(b"\n").await.unwrap();
    assert_eq!(
        reader.read(&mut out).await.unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert!(connection.is_cancelled());
}

#[tokio::test]
async fn multiple_frames_capacity_and_small_output_buffers_remain_bounded_and_exact() {
    let frames = [
        format!("{{\"s\":\"{}\"}}\n", "x".repeat(247)),
        "{}\n".to_owned(),
        "null".to_owned(),
    ];
    assert_eq!(frames[0].len(), 256);
    let bytes = frames.concat().into_bytes();
    let mut reader = StrictJsonLineReader::new(
        Fragmented {
            bytes: bytes.clone(),
            offset: 0,
            width: 13,
            pending: true,
        },
        255,
        8,
        64,
        ConnectionLifetime::default(),
    );
    let mut output = Vec::new();
    let mut buffer = [0u8; 3];
    loop {
        let len = reader.read(&mut buffer).await.unwrap();
        if len == 0 {
            break;
        }
        output.extend_from_slice(&buffer[..len]);
        assert!(reader.frame.capacity() <= 256);
    }
    assert_eq!(output, bytes);
}

#[tokio::test]
async fn invalid_json_utf8_blank_trailing_data_and_oversized_frames_fail_closed() {
    for bytes in [
        b"\n".as_slice(),
        b"{\"x\":1}\n{",
        b"{} {}\n",
        b"\xff\n",
        b"{\n",
        b"[1,2,3,4]\n",
    ] {
        let connection = ConnectionLifetime::default();
        let mut reader = StrictJsonLineReader::new(bytes, 7, 8, 64, connection.clone());
        let mut output = Vec::new();
        assert_eq!(
            reader.read_to_end(&mut output).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(connection.is_cancelled());
        if bytes == b"{\"x\":1}\n{" {
            assert_eq!(output, b"{\"x\":1}\n");
        } else {
            assert!(output.is_empty());
        }
    }
}

#[tokio::test]
async fn underlying_read_error_empty_eof_and_drop_keep_connection_lifetime_contract() {
    struct ErrorReader;
    impl AsyncRead for ErrorReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("secret upstream error")))
        }
    }
    let connection = ConnectionLifetime::default();
    let mut reader = StrictJsonLineReader::new(ErrorReader, 64, 8, 64, connection.clone());
    let error = reader.read_u8().await.unwrap_err();
    assert_eq!(error.to_string(), invalid_frame().to_string());
    assert!(connection.is_cancelled());
    let connection = ConnectionLifetime::default();
    let mut reader = StrictJsonLineReader::new(tokio::io::empty(), 64, 8, 64, connection.clone());
    assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
    assert!(connection.is_input_closed());
    assert!(!connection.is_cancelled());
    drop(reader);
    assert!(connection.is_cancelled());
}
