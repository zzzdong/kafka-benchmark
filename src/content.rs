use rand::Rng;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Payload mode for benchmark messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum PayloadMode {
    /// Random printable ASCII — fastest, no verification
    Random,
    /// Sequential ID prefix [8 bytes BE seq_num] + random fill — allows verification
    Sequential,
}

/// A cache of pre-generated message payloads.
pub enum CachedMessages {
    Random(RandomCache),
    Sequential(SequentialCache),
}

pub struct RandomCache {
    messages: Vec<Vec<u8>>,
}

pub struct SequentialCache {
    msg_size: usize,
    prefilled: Vec<Vec<u8>>, // pre-created filler portion
    /// Shared atomic counter for globally unique sequence numbers across threads
    next_seq: Arc<AtomicU64>,
}

impl CachedMessages {
    /// Create a message cache.
    /// `msg_size`: size of each message payload
    /// `cache_size`: total bytes to pre-generate (only used for Random mode)
    pub fn new(msg_size: usize, cache_size: usize, mode: PayloadMode) -> Self {
        match mode {
            PayloadMode::Random => {
                let messages = generate_random_batch(msg_size, cache_size / msg_size.max(1));
                CachedMessages::Random(RandomCache { messages })
            }
            PayloadMode::Sequential => {
                // Pre-create some random filler data for the non-seq portion
                let filler_size = msg_size - crate::verify::SEQ_NUM_SIZE;
                let batch_size = (cache_size / msg_size.max(1)).max(1);
                let mut prefilled = Vec::with_capacity(batch_size);
                for _ in 0..batch_size {
                    let filler: Vec<u8> = rand::thread_rng()
                        .sample_iter(&rand::distributions::Uniform::new(40u8, 126u8))
                        .take(filler_size)
                        .collect();
                    prefilled.push(filler);
                }
                CachedMessages::Sequential(SequentialCache {
                    msg_size,
                    prefilled,
                    next_seq: Arc::new(AtomicU64::new(0)),
                })
            }
        }
    }

    /// Create an iterator that yields message payloads.
    /// For Sequential mode, returns a SeqMessageIter that assigns globally unique sequence numbers
    /// across all threads via a shared atomic counter.
    pub fn iter(&self) -> MessageIter<'_> {
        match self {
            CachedMessages::Random(cache) => MessageIter::Random(RandomIter {
                index: rand::thread_rng().gen_range(0..cache.messages.len()),
                cache: &cache.messages,
            }),
            CachedMessages::Sequential(cache) => {
                MessageIter::Sequential(SeqMessageIter {
                    cache,
                    filler_index: rand::thread_rng().gen_range(0..cache.prefilled.len()),
                })
            }
        }
    }
}

pub enum MessageIter<'a> {
    Random(RandomIter<'a>),
    Sequential(SeqMessageIter<'a>),
}

impl<'a> Iterator for MessageIter<'a> {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            MessageIter::Random(iter) => iter.next(),
            MessageIter::Sequential(iter) => iter.next(),
        }
    }
}

pub struct RandomIter<'a> {
    index: usize,
    cache: &'a [Vec<u8>],
}

impl<'a> Iterator for RandomIter<'a> {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.cache.is_empty() {
            return None;
        }
        if self.index >= self.cache.len() {
            self.index = 0;
        }
        let item = self.cache[self.index].clone();
        self.index += 1;
        Some(item)
    }
}

pub struct SeqMessageIter<'a> {
    cache: &'a SequentialCache,
    filler_index: usize,
}

impl<'a> Iterator for SeqMessageIter<'a> {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        let seq = self.cache.next_seq.fetch_add(1, Ordering::Relaxed);

        let mut payload = vec![0u8; self.cache.msg_size];
        payload[..crate::verify::SEQ_NUM_SIZE].copy_from_slice(&seq.to_be_bytes());

        let filler = &self.cache.prefilled[self.filler_index];
        let copy_len = filler.len().min(self.cache.msg_size - crate::verify::SEQ_NUM_SIZE);
        payload[crate::verify::SEQ_NUM_SIZE..crate::verify::SEQ_NUM_SIZE + copy_len]
            .copy_from_slice(&filler[..copy_len]);

        self.filler_index += 1;
        if self.filler_index >= self.cache.prefilled.len() {
            self.filler_index = 0;
        }

        Some(payload)
    }
}

fn generate_random_batch(msg_size: usize, count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|_| {
            rand::thread_rng()
                .sample_iter(&rand::distributions::Uniform::new(40u8, 126u8))
                .take(msg_size)
                .collect::<Vec<u8>>()
        })
        .collect::<Vec<_>>()
}
