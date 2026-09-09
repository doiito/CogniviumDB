use super::*;

pub(super) fn oracle(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 0 {
                crc >> 1
            } else {
                (crc >> 1) ^ 0xedb8_8320
            };
        }
    }
    !crc
}

fn kernels() -> Vec<Crc32Kernel> {
    let mut kernels = vec![
        Crc32Kernel::new(Crc32Mode::Portable).unwrap(),
        Crc32Kernel::new(Crc32Mode::Auto).unwrap(),
    ];
    match Crc32Kernel::new(Crc32Mode::Hardware) {
        Ok(hardware) => kernels.push(hardware),
        Err(error) => assert_eq!(error.code, "CRC32_HARDWARE_UNAVAILABLE"),
    }
    kernels
}

#[test]
fn standard_vectors_and_single_bit_corruption_match_independent_oracle() {
    for kernel in kernels() {
        assert_eq!(kernel.hash(b""), 0);
        assert_eq!(kernel.hash(b"123456789"), 0xcbf4_3926);
        for size in [1, 8, 31, 129] {
            let mut bytes = vec![0xff; size];
            let before = kernel.hash(&bytes);
            for bit in 0..size * 8 {
                bytes[bit / 8] ^= 1 << (bit % 8);
                assert_ne!(kernel.hash(&bytes), before);
                assert_eq!(kernel.hash(&bytes), oracle(&bytes));
                bytes[bit / 8] ^= 1 << (bit % 8);
            }
        }
    }
}

#[test]
fn unaligned_tail_pages_and_streaming_clones_are_identical() {
    let mut seed = 0x517c_ba62_8195_aaefu64;
    let bytes: Vec<_> = (0..1024 * 1024 + 64)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect();
    let kernels = kernels();
    for size in (0..=139).chain([1023, 4096, 16384, 32768, 65536, 1024 * 1024]) {
        for offset in 0..=32 {
            let input = &bytes[offset..offset + size];
            let expected = oracle(input);
            for &kernel in &kernels {
                assert_eq!(kernel.hash(input), expected, "{size} at {offset}");
                let mut streamed = kernel.hasher();
                let split = size / 3;
                streamed.update(&input[..split]);
                assert_eq!(streamed.clone().finalize(), oracle(&input[..split]));
                streamed.update(&[]);
                for chunk in input[split..].chunks(127) {
                    streamed.update(chunk);
                }
                assert_eq!(streamed.finalize(), expected);
            }
        }
    }
}

#[test]
fn policy_is_immutable_and_missing_capability_is_not_silent() {
    assert!("native".parse::<Crc32Mode>().is_err());
    let slot = OnceLock::new();
    assert_eq!(
        configure_once(&slot, Crc32Mode::Portable).unwrap().backend,
        "portable_slicing_by_8"
    );
    configure_once(&slot, Crc32Mode::Portable).unwrap();
    assert_eq!(
        configure_once(&slot, Crc32Mode::Auto).unwrap_err().code,
        "CRC32_KERNEL_ALREADY_CONFIGURED"
    );
    assert_eq!(
        Crc32Kernel::select(Crc32Mode::Hardware, None)
            .unwrap_err()
            .code,
        "CRC32_HARDWARE_UNAVAILABLE"
    );
    let fallback = Crc32Kernel::select(Crc32Mode::Auto, None).unwrap();
    assert_eq!(fallback.info().backend, "dependency_baseline");
    assert_eq!(fallback.hash(b"123456789"), 0xcbf4_3926);
    if let Some(hardware) = hardware_backend() {
        assert!(
            Crc32Kernel::select(Crc32Mode::Auto, Some(hardware))
                .unwrap()
                .info()
                .hardware_available
        );
    }
}

#[test]
fn independent_kernels_and_streams_cross_threads() {
    let workers: Vec<_> = kernels()
        .into_iter()
        .map(|kernel| {
            let mut stream = kernel.hasher();
            stream.update(b"1234");
            std::thread::spawn(move || {
                stream.update(b"56789");
                assert_eq!(stream.finalize(), kernel.hash(b"123456789"));
                assert!(kernel.self_check());
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
}
