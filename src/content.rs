use rand::Rng;

pub struct CachedMessages(Vec<Vec<u8>>);

impl CachedMessages {
    pub fn new(msg_size: usize, cache_size: usize) -> CachedMessages {
        let messages = (0..(cache_size / msg_size))
            .map(|_| {
                rand::thread_rng()
                    .sample_iter(&rand::distributions::Uniform::new(40u8, 126u8))
                    .take(msg_size)
                    .collect::<Vec<u8>>()
            })
            .collect::<Vec<_>>();
        CachedMessages(messages)
    }

    pub fn iter(&self) -> CachedMessagesIterator<'_> {
        CachedMessagesIterator {
            index: rand::thread_rng().gen_range(0..self.0.len()),
            cache: self,
        }
    }
}

pub struct CachedMessagesIterator<'a> {
    index: usize,
    cache: &'a CachedMessages,
}

impl<'a> Iterator for CachedMessagesIterator<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.index == self.cache.0.len() {
            self.index = 0;
        }
        self.index += 1;
        Some(self.cache.0[self.index - 1].as_slice())
    }
}