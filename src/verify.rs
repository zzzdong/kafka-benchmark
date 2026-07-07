use std::collections::HashSet;

/// Payload format:
///   [0..8]  : global sequence number (big-endian u64)
///   [8..24] : random filler data (16 bytes)
///   [24..]  : remaining filler (rest of message)
pub const SEQ_NUM_SIZE: usize = 8;

/// Indicates whether the payload has a sequence number prefix.
/// Only messages generated with `Sequential` mode have this.
pub fn has_sequence_number(payload: &[u8]) -> bool {
    payload.len() >= SEQ_NUM_SIZE + 16
}

/// Extract the sequence number from a message payload.
/// Returns None if the payload is too short or not a verified message.
pub fn extract_seq_num(payload: &[u8]) -> Option<u64> {
    if payload.len() < SEQ_NUM_SIZE {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&payload[..SEQ_NUM_SIZE]);
    Some(u64::from_be_bytes(buf))
}

/// Result of verifying a batch of received messages.
#[derive(Debug, Clone)]
pub struct VerificationOutcome {
    /// All extracted sequence numbers, sorted
    pub received_seqs: Vec<u64>,
    /// Count of messages whose payload was too short to verify
    #[allow(dead_code)]
    pub unverifiable_count: u64,
}

/// Collect all sequence numbers from a batch of received messages.
pub fn collect_seq_nums(payloads: &[Vec<u8>]) -> VerificationOutcome {
    let mut seqs = Vec::with_capacity(payloads.len());
    let mut unverifiable = 0;

    for payload in payloads {
        match extract_seq_num(payload) {
            Some(seq) => seqs.push(seq),
            None => unverifiable += 1,
        }
    }

    seqs.sort_unstable();
    VerificationOutcome {
        received_seqs: seqs,
        unverifiable_count: unverifiable,
    }
}

/// Verify integrity of received messages against expected count.
/// Returns (missing_count, duplicate_count, out_of_order_count, all_ok).
pub fn verify_sequence_integrity(
    received_seqs: &[u64],
    expected_count: u64,
    allow_missing: bool,
) -> (u64, u64, u64, u64, bool) {
    let received_set: HashSet<u64> = received_seqs.iter().copied().collect();
    let expected_set: HashSet<u64> = (0..expected_count).collect();

    // Find missing sequence numbers
    let missing: Vec<u64> = expected_set.difference(&received_set).copied().collect();
    let missing_count = missing.len() as u64;

    // Find duplicates
    let mut seen = HashSet::new();
    let mut duplicate_count = 0u64;
    for &seq in received_seqs {
        if !seen.insert(seq) {
            duplicate_count += 1;
        }
    }

    // Check for out-of-order
    let mut out_of_order_count = 0u64;
    let mut prev: Option<u64> = None;
    for &seq in received_seqs {
        if let Some(p) = prev
            && seq < p
        {
            out_of_order_count += 1;
        }
        prev = Some(seq);
    }

    // Check payload corruption: verify the filler portion is non-zero
    // (a very basic check — the filler was random printable chars)
    let corrupt_count = 0; // Placeholder; real corruption detection needs original data

    let all_ok = if allow_missing {
        duplicate_count == 0
    } else {
        missing_count == 0 && duplicate_count == 0
    };

    (
        missing_count,
        duplicate_count,
        out_of_order_count,
        corrupt_count,
        all_ok,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_seq_payload(seq: u64, size: usize) -> Vec<u8> {
        let mut buf = vec![0u8; size];
        buf[..SEQ_NUM_SIZE].copy_from_slice(&seq.to_be_bytes());
        // Fill the rest with a pattern
        for i in SEQ_NUM_SIZE..size {
            buf[i] = ((i + seq as usize) & 0xFF) as u8;
        }
        buf
    }

    #[test]
    fn test_extract_seq_num() {
        let payload = make_seq_payload(42, 64);
        assert_eq!(extract_seq_num(&payload), Some(42));
    }

    #[test]
    fn test_verify_sequence_integrity_all_good() {
        let seqs: Vec<u64> = (0..100).collect();
        let (missing, dup, ooo, corrupt, ok) = verify_sequence_integrity(&seqs, 100, false);
        assert_eq!(missing, 0);
        assert_eq!(dup, 0);
        assert_eq!(ooo, 0);
        assert_eq!(corrupt, 0);
        assert!(ok);
    }

    #[test]
    fn test_verify_sequence_integrity_missing() {
        let seqs: Vec<u64> = (0..50).collect();
        let (missing, _dup, _ooo, _corrupt, ok) = verify_sequence_integrity(&seqs, 100, false);
        assert_eq!(missing, 50);
        assert!(!ok);
    }

    #[test]
    fn test_verify_sequence_integrity_duplicates() {
        let mut seqs: Vec<u64> = (0..50).collect();
        seqs.push(5); // duplicate
        let (_missing, dup, _ooo, _corrupt, _ok) = verify_sequence_integrity(&seqs, 100, false);
        assert_eq!(dup, 1);
    }
}
