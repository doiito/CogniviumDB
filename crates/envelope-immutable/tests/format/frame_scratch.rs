use super::*;
use cognivium_envelope_crypto::SEALED_FRAME_OVERHEAD_BYTES;
use cognivium_envelope_immutable::PhysicalReadAt;
use std::io;
use std::sync::Mutex;

#[derive(Debug)]
struct Probe<'a> {
    file: Cursor<Vec<u8>>,
    decrypted: &'a AtomicUsize,
    // After KMS the first read is the terminal, followed by data frames.
    frames: Mutex<Vec<(usize, usize)>>,
    fail_at: AtomicUsize,
    damage_at: usize,
}

impl<'a> Probe<'a> {
    fn new(bytes: Vec<u8>, provider: &'a StubProvider) -> Self {
        Self {
            file: Cursor::new(bytes),
            decrypted: &provider.decrypted,
            frames: Mutex::new(Vec::new()),
            fail_at: AtomicUsize::new(0),
            damage_at: 0,
        }
    }
}

impl PhysicalReadAt for Probe<'_> {
    fn physical_len(&self) -> io::Result<u64> {
        self.file.physical_len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        if self.decrypted.load(Ordering::Relaxed) == 0 {
            return self.file.read_exact_at(offset, output);
        }
        // A source can inspect the whole destination, even on a failed read.
        assert!(output.iter().all(|b| *b == 0));
        let call = {
            let mut frames = self.frames.lock().unwrap();
            frames.push((output.as_ptr() as usize, output.len()));
            frames.len()
        };
        if call == self.fail_at.load(Ordering::Relaxed) {
            output[0] = 0xa5;
            return Err(io::Error::new(ErrorKind::Interrupted, "partial frame"));
        }
        self.file.read_exact_at(offset, output)?;
        if call == self.damage_at {
            output[8] ^= 1;
        }
        Ok(())
    }
}

#[test]
fn cleared_single_workspace_per_preflight_and_multi_frame_request() {
    let expected = payload(16 * CHUNK_BYTES + 7);
    let (physical, binding, provider) = seal(&expected);
    let source = Probe::new(physical, &provider);
    let budget = memory();
    let reader = EncryptedReader::open(
        &source,
        &provider,
        KEY_ID,
        identity(),
        binding,
        binding.logical_bytes,
        &budget,
    )
    .unwrap();
    let steady = budget.usage().used;
    let mut result = vec![0; expected.len() - 3];
    reader.read_exact_at(3, &mut result).unwrap();
    assert_eq!(result, expected[3..]);
    reader.read_exact_at(reader.len(), &mut []).unwrap();
    assert_eq!(budget.usage().used, steady);
    let frames = source.frames.lock().unwrap();
    let n = binding.data_frames as usize;
    assert_eq!(n, 17);
    assert_eq!(frames.len(), 1 + 2 * n);
    for run in frames[1..].chunks_exact(n) {
        assert!(run.iter().all(|&(ptr, _)| ptr == run[0].0));
        assert_eq!(run[0].1, CHUNK_BYTES + SEALED_FRAME_OVERHEAD_BYTES);
        assert_eq!(run[n - 1].1, 7 + SEALED_FRAME_OVERHEAD_BYTES);
    }
    let sealed_bytes = frames[1..=n].iter().map(|f| f.1).sum::<usize>();
    eprintln!(
        "frames={n} data_sealed_bytes={sealed_bytes} observed_runs=2 distinct_destinations_per_run=1"
    );
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
    drop(reader);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn second_pass_damage_and_binding_mismatches_keep_kms_order_and_refund() {
    for fault in 0..6 {
        let (mut physical, mut binding, provider) = seal(&payload(2 * CHUNK_BYTES + 9));
        let damage = match fault {
            0 => {
                physical[0] ^= 1;
                0
            }
            1 => {
                *physical.last_mut().unwrap() ^= 1;
                0
            }
            2 => {
                binding.terminal_digest[0] ^= 1;
                0
            }
            3 => {
                binding.logical_digest[0] ^= 1;
                0
            }
            4 => 2, // prefix changed after the complete physical digest
            _ => binding.data_frames as usize + 1, // last body
        };
        let mut source = Probe::new(physical, &provider);
        source.damage_at = damage;
        let budget = memory();
        let error = EncryptedReader::open(
            &source,
            &provider,
            KEY_ID,
            identity(),
            binding,
            binding.logical_bytes,
            &budget,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(
            provider.decrypted.load(Ordering::Relaxed),
            usize::from(fault >= 2)
        );
        assert_eq!(
            source.frames.lock().unwrap().len(),
            [0, 0, 1, 1, 2, 4][fault]
        );
        assert_eq!(budget.usage().used, 0);
    }
}

#[test]
fn partial_last_frame_read_zeroes_output_and_next_operation_starts_clean() {
    let expected = payload(2 * CHUNK_BYTES + 3);
    let (physical, binding, provider) = seal(&expected);
    let source = Probe::new(physical, &provider);
    let budget = memory();
    let reader = EncryptedReader::open(
        &source,
        &provider,
        KEY_ID,
        identity(),
        binding,
        binding.logical_bytes,
        &budget,
    )
    .unwrap();
    let steady = budget.usage().used;
    source
        .fail_at
        .store(1 + 2 * binding.data_frames as usize, Ordering::Relaxed);
    let mut output = vec![0xa5; expected.len()];
    assert_eq!(
        reader.read_exact_at(0, &mut output).unwrap_err().kind(),
        ErrorKind::Interrupted
    );
    assert!(output.iter().all(|b| *b == 0));
    assert_eq!(budget.usage().used, steady);
    reader.read_exact_at(0, &mut output).unwrap();
    assert_eq!(output, expected);
    drop(reader);
    assert_eq!(budget.usage().used, 0);
}

#[test]
fn sealed_capture_and_replay_preserve_short_tail_ciphertext() {
    let expected = payload(CHUNK_BYTES + 9);
    let (physical, binding, provider) = seal(&expected);
    let budget = memory();
    let reader = EncryptedReader::open(
        Cursor::new(physical),
        &provider,
        KEY_ID,
        identity(),
        binding,
        binding.logical_bytes,
        &budget,
    )
    .unwrap();
    let mut sealed =
        vec![0; EncryptedReader::<Cursor<Vec<u8>>>::capture_capacity(CHUNK_BYTES).unwrap()];
    let mut out = [0; 13];
    let start = expected.len() - out.len();
    let used = reader
        .capture_at(start as u64, &mut out, &mut sealed)
        .unwrap();
    assert_eq!(used, expected.len() + 2 * SEALED_FRAME_OVERHEAD_BYTES);
    assert_eq!(out, expected[start..]);
    let saved = sealed.clone();
    out.fill(0);
    reader
        .replay_at(start as u64, &mut out, &sealed[..used])
        .unwrap();
    assert_eq!(out, expected[start..]);
    assert_eq!(sealed, saved);
    sealed[used - 1] ^= 1;
    assert_eq!(
        reader
            .replay_at(start as u64, &mut out, &sealed[..used])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(out, [0; 13]);
    drop(reader);
    assert_eq!(budget.usage().used, 0);
}
