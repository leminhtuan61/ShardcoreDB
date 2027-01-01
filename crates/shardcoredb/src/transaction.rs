//! The commands a connection has sent since its `MULTI`.
//!
//! They are kept as the bytes of their requests, one after another, until
//! `EXEC` or `DISCARD`. Nothing of them reaches a shard before `EXEC`: an
//! open transaction holds no key and keeps nobody waiting. What is checked
//! when a command is queued, and what `EXEC` does with the queue, is in
//! [`crate::dispatch`].
//!
//! [`Watching`] is what the connection keeps of its `WATCH`.

use crate::hot::ByHash;

/// Commands a transaction may hold, where each key of a command on several
/// keys counts as one, and so does each watched key: a shard carries out its share without a break, and
/// this is what bounds the time that takes.
pub(crate) const MAX_ENTRIES: usize = 16 * 1024;
/// Bytes of requests and of watched keys a transaction may hold.
pub(crate) const MAX_BYTES: usize = 16 * 1024 * 1024;

/// An open transaction.
#[derive(Debug, Default)]
pub(crate) struct Queued {
    /// The requests as received.
    bytes: Vec<u8>,
    /// Where each of them ends in `bytes`.
    ends: Vec<usize>,
    entries: usize,
    /// What the keys the connection watches take.
    watched: usize,
    /// A command was refused, so `EXEC` carries nothing out. The commands
    /// queued before it have been dropped.
    spoiled: bool,
    /// One of the commands looks at all shards and names no key.
    pub(crate) looks: bool,
    /// One of the commands can change a key.
    pub(crate) writes: bool,
    /// On a server that does not order commands across shards: the shard of
    /// all keys, once a command has named one.
    pub(crate) shard: Option<usize>,
}

impl Queued {
    /// The transaction of a connection that watches `watching`.
    pub(crate) fn after(watching: Option<&Watching>) -> Self {
        watching.map_or_else(Self::default, |watching| Self {
            entries: watching.len(),
            watched: watching.bytes(),
            shard: watching.shard(),
            ..Self::default()
        })
    }

    /// Queues a request that counts as `entries` commands. `false` if the
    /// transaction would hold more than it may.
    pub(crate) fn push(&mut self, request: &[u8], entries: usize) -> bool {
        // Nothing that is queued is carried out any more: no need to keep it.
        if self.spoiled {
            return true;
        }
        if self.entries + entries > MAX_ENTRIES || self.bytes() + request.len() > MAX_BYTES {
            return false;
        }
        self.entries += entries;
        self.bytes.extend_from_slice(request);
        self.ends.push(self.bytes.len());
        true
    }

    /// A command was refused: `EXEC` is going to be as well.
    pub(crate) fn spoil(&mut self) {
        self.spoiled = true;
        self.writes = false;
        self.bytes = Vec::new();
        self.ends = Vec::new();
    }

    pub(crate) fn is_spoiled(&self) -> bool {
        self.spoiled
    }

    /// Number of commands queued.
    pub(crate) fn len(&self) -> usize {
        self.ends.len()
    }

    /// Bytes of the requests queued and of the keys watched.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.len() + self.watched
    }

    /// The requests, in the order sent.
    pub(crate) fn requests(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let request = &self.bytes[start..end];
            start = end;
            request
        })
    }
}

/// The keys a connection watches.
///
/// Each is entered in the table of its shard, which answers with a number
/// that is another one after every change of the key.
#[derive(Debug, Default)]
pub(crate) struct Watching {
    /// The keys, one after another.
    bytes: Vec<u8>,
    keys: Vec<WatchedKey>,
    /// Where the first key with a hash is in `keys`.
    by_hash: ByHash<u32>,
    /// Keys whose number has not arrived.
    missing: usize,
}

#[derive(Debug)]
struct WatchedKey {
    /// Where it ends in `bytes`.
    end: usize,
    shard: u32,
    number: u64,
}

impl Watching {
    /// Number of keys.
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// Bytes of the keys.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.len()
    }

    /// The shard of the first key.
    pub(crate) fn shard(&self) -> Option<usize> {
        self.keys.first().map(|key| key.shard as usize)
    }

    fn key(&self, index: usize) -> &[u8] {
        let start = index
            .checked_sub(1)
            .map_or(0, |before| self.keys[before].end);
        &self.bytes[start..self.keys[index].end]
    }

    /// `true` if `key`, whose hash is `hash`, is watched. Of two keys with
    /// one hash only the first is found; the other can be entered more than
    /// once, which changes nothing.
    pub(crate) fn contains(&self, hash: u64, key: &[u8]) -> bool {
        let index = self.by_hash.get(&hash);
        index.is_some_and(|&index| self.key(index as usize) == key)
    }

    /// Adds a key, whose number is to follow, and returns its index.
    pub(crate) fn add(&mut self, hash: u64, key: &[u8], shard: usize) -> u32 {
        let index = self.keys.len() as u32;
        self.by_hash.entry(hash).or_insert(index);
        self.bytes.extend_from_slice(key);
        self.keys.push(WatchedKey {
            end: self.bytes.len(),
            shard: shard as u32,
            number: 0,
        });
        self.missing += 1;
        index
    }

    /// The numbers of some keys, in the form of [`push_number`].
    pub(crate) fn learn(&mut self, numbers: &[u8]) {
        for (index, number) in numbers_in(numbers) {
            let Some(key) = self.keys.get_mut(index as usize) else {
                debug_assert!(false, "a number for a key that is not watched");
                continue;
            };
            key.number = number;
            self.missing = self.missing.saturating_sub(1);
        }
    }

    /// `true` if the numbers of all keys have arrived.
    pub(crate) fn is_complete(&self) -> bool {
        self.missing == 0
    }

    /// The shard of each key, the key and its number.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (usize, &[u8], u64)> {
        let mut start = 0;
        self.keys.iter().map(move |key| {
            let bytes = &self.bytes[start..key.end];
            start = key.end;
            (key.shard as usize, bytes, key.number)
        })
    }
}

/// Appends the number of the key `index` of a connection to the answer of a
/// shard.
pub(crate) fn push_number(out: &mut Vec<u8>, index: u32, number: u64) {
    out.extend_from_slice(&index.to_le_bytes());
    out.extend_from_slice(&number.to_le_bytes());
}

/// The index and the number of each key in the answer of a shard.
pub(crate) fn numbers_in(bytes: &[u8]) -> impl ExactSizeIterator<Item = (u32, u64)> {
    bytes.as_chunks::<12>().0.iter().map(|entry| {
        let [a, b, c, d, number @ ..] = *entry;
        (u32::from_le_bytes([a, b, c, d]), u64::from_le_bytes(number))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watched_keys_keep_their_first_number_and_count_towards_the_limits() {
        let mut watching = Watching::default();
        for (index, key) in [&b"a"[..], b"", b"ccc"].into_iter().enumerate() {
            let hash = index as u64 / 2;
            assert!(!watching.contains(hash, key));
            assert_eq!(watching.add(hash, key, index), index as u32);
        }
        assert!(watching.contains(0, b"a") && watching.contains(1, b"ccc"));
        // Its hash is that of `a`.
        assert!(!watching.contains(0, b""));
        assert!(!watching.is_complete());
        let mut numbers = Vec::new();
        push_number(&mut numbers, 2, 7);
        push_number(&mut numbers, 0, u64::MAX);
        watching.learn(&numbers);
        assert!(!watching.is_complete());
        numbers.clear();
        push_number(&mut numbers, 1, 3);
        watching.learn(&numbers);
        assert!(watching.is_complete());
        let keys: Vec<_> = watching.iter().collect();
        assert_eq!(
            keys,
            [(0, &b"a"[..], u64::MAX), (1, b"", 3), (2, b"ccc", 7)]
        );
        assert_eq!((watching.len(), watching.bytes()), (3, 4));

        let mut queued = Queued::after(Some(&watching));
        assert!(!queued.push(b"x", MAX_ENTRIES - 2));
        assert!(!queued.push(&vec![b'x'; MAX_BYTES - 3], 1));
        assert!(queued.push(b"x", MAX_ENTRIES - 3));
        assert_eq!(queued.bytes(), 5);
    }

    #[test]
    fn requests_come_back_in_order() {
        let mut queued = Queued::default();
        for request in [&b"one"[..], b"two and more", b"three"] {
            assert!(queued.push(request, 1));
        }
        assert_eq!((queued.len(), queued.bytes()), (3, 20));
        let requests: Vec<&[u8]> = queued.requests().collect();
        assert_eq!(requests, [&b"one"[..], b"two and more", b"three"]);
    }

    #[test]
    fn a_transaction_has_limits_and_a_spoiled_one_keeps_nothing() {
        let mut queued = Queued::default();
        assert!(queued.push(b"x", MAX_ENTRIES - 1));
        assert!(!queued.push(b"x", 2));
        assert!(queued.push(b"x", 1));
        assert!(!queued.push(b"x", 1));

        let mut queued = Queued {
            writes: true,
            ..Queued::default()
        };
        assert!(queued.push(&vec![b'x'; MAX_BYTES], 1));
        assert!(!queued.push(b"x", 1));
        queued.spoil();
        assert!(queued.push(b"x", 1));
        assert_eq!((queued.len(), queued.bytes()), (0, 0));
        assert!(!queued.writes, "its EXEC changes nothing");
    }
}
