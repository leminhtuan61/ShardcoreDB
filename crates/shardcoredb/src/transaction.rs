//! The commands a connection has sent since its `MULTI`.
//!
//! They are kept as the bytes of their requests, one after another, until
//! `EXEC` or `DISCARD`. Nothing of them reaches a shard before `EXEC`: an
//! open transaction holds no key and keeps nobody waiting. What is checked
//! when a command is queued, and what `EXEC` does with the queue, is in
//! [`crate::dispatch`].

/// Commands a transaction may hold, where each key of a command on several
/// keys counts as one: a shard carries out its share without a break, and
/// this is what bounds the time that takes.
pub(crate) const MAX_ENTRIES: usize = 16 * 1024;
/// Bytes of requests a transaction may hold.
pub(crate) const MAX_BYTES: usize = 16 * 1024 * 1024;

/// An open transaction.
#[derive(Debug, Default)]
pub(crate) struct Queued {
    /// The requests as received.
    bytes: Vec<u8>,
    /// Where each of them ends in `bytes`.
    ends: Vec<usize>,
    entries: usize,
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
    /// Queues a request that counts as `entries` commands. `false` if the
    /// transaction would hold more than it may.
    pub(crate) fn push(&mut self, request: &[u8], entries: usize) -> bool {
        // Nothing that is queued is carried out any more: no need to keep it.
        if self.spoiled {
            return true;
        }
        if self.entries + entries > MAX_ENTRIES || self.bytes.len() + request.len() > MAX_BYTES {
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

    /// Bytes of the requests queued.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.len()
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

#[cfg(test)]
mod tests {
    use super::*;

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
