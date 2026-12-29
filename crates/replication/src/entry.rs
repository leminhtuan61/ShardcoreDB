//! The payload of one log entry: a batch of write operations and the time at
//! which they take effect.
//!
//! Every replica applies the entries of a shard's log in the same order and
//! must end up with the same keys, values and deadlines. An entry therefore
//! carries everything the outcome of its operations depends on apart from
//! the state of the shard itself: the operations, in order, and the time
//! they see. A relative time limit such as `SET key value EX 10` turns into
//! the same deadline on every replica because all of them add it to the time
//! in the entry, not to a clock of their own.
//!
//! ```text
//! offset  size  field
//!      0     1  format version (1)
//!      1     8  time in milliseconds since the Unix epoch, LE
//!      9     4  number of operations, LE
//!     13        operations, each:
//!                  1  kind
//!                  4  length of the bytes, LE
//!                     bytes
//! ```
//!
//! | Kind | Bytes | Meaning |
//! |---:|---|---|
//! | 1 | a request, exactly as a client sent it | [`OpKind::Command`]: execute the request |
//! | 2 | a key | [`OpKind::DelKey`]: remove the key; one key's share of a `DEL` that named keys of several shards |
//! | 3 | none | [`OpKind::Tick`]: nothing but the passing of time |
//!
//! An entry has exactly one encoding: [`Entry::parse`] accepts no bytes
//! after the last operation and no bytes in a `Tick`, so an entry that
//! parses is byte for byte what [`EntryWriter`] writes for its operations.

/// The version of the format this code writes and reads.
pub const FORMAT_VERSION: u8 = 1;

/// Bytes of an entry before its operations.
const HEADER_LEN: usize = 13;
/// Where the number of operations is in the entry.
const COUNT_AT: usize = 9;
/// Bytes of an operation before its bytes.
const OP_HEADER_LEN: usize = 5;

/// What an operation of an entry does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OpKind {
    /// A complete request, as the bytes received from the client.
    Command,
    /// The removal of one key.
    DelKey,
    /// No operation. An entry of nothing but a tick moves a shard's time
    /// forward while there are no writes, so that keys can expire.
    Tick,
}

impl OpKind {
    fn code(self) -> u8 {
        match self {
            Self::Command => 1,
            Self::DelKey => 2,
            Self::Tick => 3,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Command,
            2 => Self::DelKey,
            3 => Self::Tick,
            _ => return None,
        })
    }
}

/// One operation of an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op<'a> {
    /// What the operation does.
    pub kind: OpKind,
    /// The request or the key; empty for a tick.
    pub bytes: &'a [u8],
}

/// Appends one entry to a byte vector, operation by operation.
///
/// The bytes written are a complete entry after every call, so there is
/// nothing to finish: the writer is simply dropped.
#[derive(Debug)]
pub struct EntryWriter<'a> {
    out: &'a mut Vec<u8>,
    start: usize,
    ops: u32,
}

impl<'a> EntryWriter<'a> {
    /// Starts an entry, without operations so far, at the end of `out`. Its
    /// operations take effect at `now_ms`, in milliseconds since the Unix
    /// epoch.
    pub fn new(out: &'a mut Vec<u8>, now_ms: u64) -> Self {
        let start = out.len();
        out.push(FORMAT_VERSION);
        out.extend_from_slice(&now_ms.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        Self { out, start, ops: 0 }
    }

    /// Continues the entry that `out` holds, which must be one entry and
    /// nothing else: what a writer that was begun on the empty vector left
    /// there. A caller that collects the operations of an entry over
    /// several calls keeps the vector and not the writer.
    ///
    /// # Panics
    ///
    /// If `out` is shorter than the beginning of an entry.
    pub fn resume(out: &'a mut Vec<u8>) -> Self {
        let count = out[COUNT_AT..HEADER_LEN].try_into().expect("four bytes");
        let ops = u32::from_le_bytes(count);
        Self { out, start: 0, ops }
    }

    /// Changes the time at which the operations of the entry take effect.
    pub fn set_now_ms(&mut self, now_ms: u64) {
        let at = self.start + 1;
        self.out[at..at + 8].copy_from_slice(&now_ms.to_le_bytes());
    }

    /// Adds a request to execute, as the bytes received from the client.
    ///
    /// # Panics
    ///
    /// If the request is 4 GiB or longer, or the entry already has
    /// `u32::MAX` operations.
    pub fn command(&mut self, request: &[u8]) {
        self.push(OpKind::Command, request);
    }

    /// Adds the removal of `key`.
    ///
    /// # Panics
    ///
    /// As [`command`](Self::command).
    pub fn del_key(&mut self, key: &[u8]) {
        self.push(OpKind::DelKey, key);
    }

    /// Adds an operation that does nothing.
    ///
    /// # Panics
    ///
    /// If the entry already has `u32::MAX` operations.
    pub fn tick(&mut self) {
        self.push(OpKind::Tick, &[]);
    }

    fn push(&mut self, kind: OpKind, bytes: &[u8]) {
        let len = u32::try_from(bytes.len()).expect("an operation is shorter than 4 GiB");
        self.ops = self
            .ops
            .checked_add(1)
            .expect("an entry has at most u32::MAX operations");
        self.out.push(kind.code());
        self.out.extend_from_slice(&len.to_le_bytes());
        self.out.extend_from_slice(bytes);
        let count = self.start + COUNT_AT;
        self.out[count..count + 4].copy_from_slice(&self.ops.to_le_bytes());
    }

    /// Number of operations added.
    pub fn ops(&self) -> u32 {
        self.ops
    }

    /// Size of the entry so far, in bytes. A caller that limits the size of
    /// an entry starts the next one when this gets too large.
    pub fn encoded_len(&self) -> usize {
        self.out.len() - self.start
    }
}

/// Why a byte sequence is not an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryError {
    /// The bytes end before the entry does.
    Truncated,
    /// The entry was written in a format this code does not know.
    UnknownVersion(u8),
    /// An operation is of a kind this version does not know.
    UnknownOp(u8),
    /// A tick carries bytes.
    TickWithBytes,
    /// There are bytes after the last operation.
    TrailingBytes,
}

impl std::fmt::Display for EntryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "the entry ends in the middle"),
            Self::UnknownVersion(version) => write!(
                f,
                "the entry has format version {version}, this server reads version {FORMAT_VERSION}"
            ),
            Self::UnknownOp(kind) => write!(f, "the entry has an operation of unknown kind {kind}"),
            Self::TickWithBytes => write!(f, "a tick in the entry carries bytes"),
            Self::TrailingBytes => write!(f, "there are bytes after the entry's last operation"),
        }
    }
}

impl std::error::Error for EntryError {}

/// An entry read back from its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry<'a> {
    now_ms: u64,
    ops: u32,
    /// The operations, already checked.
    body: &'a [u8],
}

impl<'a> Entry<'a> {
    /// Reads the entry that `bytes` consists of. Everything is checked
    /// here, so that going through the operations afterwards cannot fail.
    ///
    /// Nothing is allocated, whatever the bytes claim.
    pub fn parse(bytes: &'a [u8]) -> Result<Self, EntryError> {
        let (&version, _) = bytes.split_first().ok_or(EntryError::Truncated)?;
        if version != FORMAT_VERSION {
            return Err(EntryError::UnknownVersion(version));
        }
        let header = bytes.get(..HEADER_LEN).ok_or(EntryError::Truncated)?;
        let now_ms = u64_at(header, 1);
        let ops = u32_at(header, COUNT_AT);
        let body = &bytes[HEADER_LEN..];

        let mut rest = body;
        for _ in 0..ops {
            let (op, after) = split_op(rest)?;
            if op.kind == OpKind::Tick && !op.bytes.is_empty() {
                return Err(EntryError::TickWithBytes);
            }
            rest = after;
        }
        if !rest.is_empty() {
            return Err(EntryError::TrailingBytes);
        }
        Ok(Self { now_ms, ops, body })
    }

    /// The time at which the operations take effect, in milliseconds since
    /// the Unix epoch.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Number of operations.
    pub fn len(&self) -> usize {
        self.ops as usize
    }

    /// `true` if the entry has no operations.
    pub fn is_empty(&self) -> bool {
        self.ops == 0
    }

    /// The operations, in the order they were added.
    pub fn ops(&self) -> Ops<'a> {
        Ops {
            rest: self.body,
            left: self.ops,
        }
    }
}

/// The operations of an [`Entry`].
#[derive(Clone, Debug)]
pub struct Ops<'a> {
    rest: &'a [u8],
    left: u32,
}

impl<'a> Iterator for Ops<'a> {
    type Item = Op<'a>;

    fn next(&mut self) -> Option<Op<'a>> {
        if self.left == 0 {
            return None;
        }
        // `Entry::parse` has been through these very bytes.
        let (op, after) = split_op(self.rest).ok()?;
        self.rest = after;
        self.left -= 1;
        Some(op)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left as usize, Some(self.left as usize))
    }
}

impl ExactSizeIterator for Ops<'_> {}

/// Takes one operation off the front of `bytes`.
fn split_op(bytes: &[u8]) -> Result<(Op<'_>, &[u8]), EntryError> {
    let header = bytes.get(..OP_HEADER_LEN).ok_or(EntryError::Truncated)?;
    let kind = OpKind::from_code(header[0]).ok_or(EntryError::UnknownOp(header[0]))?;
    let len = u32_at(header, 1) as usize;
    let rest = &bytes[OP_HEADER_LEN..];
    if rest.len() < len {
        return Err(EntryError::Truncated);
    }
    let (bytes, after) = rest.split_at(len);
    Ok((Op { kind, bytes }, after))
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const NOW: u64 = 1_700_000_000_000;

    fn ops_of(bytes: &[u8]) -> Vec<(OpKind, Vec<u8>)> {
        Entry::parse(bytes)
            .unwrap()
            .ops()
            .map(|op| (op.kind, op.bytes.to_vec()))
            .collect()
    }

    #[test]
    fn an_entry_can_be_continued_and_its_time_changed() {
        let mut whole = Vec::new();
        let mut writer = EntryWriter::new(&mut whole, 77);
        writer.command(b"SET a 1");
        writer.del_key(b"b");
        writer.tick();

        let mut pieces = Vec::new();
        EntryWriter::new(&mut pieces, 0).command(b"SET a 1");
        let mut writer = EntryWriter::resume(&mut pieces);
        assert_eq!(writer.ops(), 1);
        writer.del_key(b"b");
        let mut writer = EntryWriter::resume(&mut pieces);
        writer.tick();
        assert_eq!(writer.ops(), 3);
        writer.set_now_ms(77);
        assert_eq!(pieces, whole);
        assert_eq!(Entry::parse(&pieces).unwrap().now_ms(), 77);
    }

    #[test]
    fn an_entry_reads_back_as_written() {
        let mut bytes = Vec::new();
        let mut writer = EntryWriter::new(&mut bytes, NOW);
        writer.command(b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n");
        writer.del_key(b"key");
        writer.del_key(b"");
        writer.tick();
        assert_eq!(writer.ops(), 4);
        assert_eq!(writer.encoded_len(), bytes.len());

        let entry = Entry::parse(&bytes).unwrap();
        assert_eq!(entry.now_ms(), NOW);
        assert_eq!(entry.len(), 4);
        assert_eq!(entry.ops().len(), 4);
        assert_eq!(
            ops_of(&bytes),
            [
                (OpKind::Command, b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n".to_vec()),
                (OpKind::DelKey, b"key".to_vec()),
                (OpKind::DelKey, Vec::new()),
                (OpKind::Tick, Vec::new()),
            ]
        );
    }

    #[test]
    fn an_entry_without_operations_is_an_entry() {
        let mut bytes = Vec::new();
        let writer = EntryWriter::new(&mut bytes, 5);
        assert_eq!(writer.ops(), 0);
        let entry = Entry::parse(&bytes).unwrap();
        assert!(entry.is_empty());
        assert_eq!(entry.now_ms(), 5);
        assert_eq!(entry.ops().next(), None);
    }

    #[test]
    fn an_entry_is_appended_behind_what_the_buffer_holds() {
        let mut bytes = b"before".to_vec();
        let mut writer = EntryWriter::new(&mut bytes, NOW);
        writer.del_key(b"k");
        let len = writer.encoded_len();
        assert_eq!(&bytes[..6], b"before");
        assert_eq!(bytes.len(), 6 + len);
        assert_eq!(ops_of(&bytes[6..]), [(OpKind::DelKey, b"k".to_vec())]);
    }

    #[test]
    fn an_entry_cut_anywhere_is_rejected() {
        let mut bytes = Vec::new();
        let mut writer = EntryWriter::new(&mut bytes, NOW);
        writer.command(b"request");
        writer.tick();
        writer.del_key(b"key");
        for len in 0..bytes.len() {
            assert_eq!(
                Entry::parse(&bytes[..len]),
                Err(EntryError::Truncated),
                "cut to {len} bytes"
            );
        }
    }

    #[test]
    fn what_is_not_an_entry_is_named() {
        let mut bytes = Vec::new();
        let mut writer = EntryWriter::new(&mut bytes, NOW);
        writer.del_key(b"key");
        writer.tick();
        let op_at = HEADER_LEN;
        let tick_at = bytes.len() - OP_HEADER_LEN;

        let mut other_version = bytes.clone();
        other_version[0] = 2;
        assert_eq!(
            Entry::parse(&other_version),
            Err(EntryError::UnknownVersion(2))
        );

        let mut unknown_op = bytes.clone();
        unknown_op[op_at] = 9;
        assert_eq!(Entry::parse(&unknown_op), Err(EntryError::UnknownOp(9)));

        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(Entry::parse(&trailing), Err(EntryError::TrailingBytes));

        // The tick claims the byte behind it.
        let mut tick = trailing.clone();
        tick[tick_at + 1] = 1;
        assert_eq!(Entry::parse(&tick), Err(EntryError::TickWithBytes));

        // One operation more than there is.
        let mut count = bytes.clone();
        count[COUNT_AT] = 3;
        assert_eq!(Entry::parse(&count), Err(EntryError::Truncated));

        // One fewer: the last operation is left over.
        let mut count = bytes;
        count[COUNT_AT] = 1;
        assert_eq!(Entry::parse(&count), Err(EntryError::TrailingBytes));
    }

    #[test]
    fn a_huge_count_allocates_and_loops_over_nothing() {
        let mut bytes = Vec::new();
        EntryWriter::new(&mut bytes, NOW);
        bytes[COUNT_AT..COUNT_AT + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(Entry::parse(&bytes), Err(EntryError::Truncated));
    }

    fn op() -> impl Strategy<Value = (OpKind, Vec<u8>)> {
        prop_oneof![
            proptest::collection::vec(any::<u8>(), 0..40).prop_map(|b| (OpKind::Command, b)),
            proptest::collection::vec(any::<u8>(), 0..40).prop_map(|b| (OpKind::DelKey, b)),
            Just((OpKind::Tick, Vec::new())),
        ]
    }

    fn encode(now_ms: u64, ops: &[(OpKind, Vec<u8>)]) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = EntryWriter::new(&mut bytes, now_ms);
        for (kind, data) in ops {
            match kind {
                OpKind::Command => writer.command(data),
                OpKind::DelKey => writer.del_key(data),
                OpKind::Tick => writer.tick(),
            }
        }
        bytes
    }

    proptest! {
        #[test]
        fn entries_round_trip(now_ms in any::<u64>(), ops in proptest::collection::vec(op(), 0..12)) {
            let bytes = encode(now_ms, &ops);
            let entry = Entry::parse(&bytes).unwrap();
            prop_assert_eq!(entry.now_ms(), now_ms);
            prop_assert_eq!(ops_of(&bytes), ops);
        }

        /// Whatever the bytes, parsing neither panics nor accepts anything
        /// but the one encoding of an entry.
        #[test]
        fn bytes_that_parse_are_the_encoding_of_what_they_parse_to(
            bytes in proptest::collection::vec(any::<u8>(), 0..64),
            version in prop_oneof![Just(Some(FORMAT_VERSION)), Just(None)],
            small in any::<bool>(),
        ) {
            let mut bytes = bytes;
            // Steer some of the cases past the first checks.
            if let (Some(version), Some(first)) = (version, bytes.first_mut()) {
                *first = version;
            }
            if small && bytes.len() >= HEADER_LEN {
                bytes[COUNT_AT + 1..COUNT_AT + 4].fill(0);
                bytes[COUNT_AT] %= 4;
            }
            if let Ok(entry) = Entry::parse(&bytes) {
                let ops: Vec<_> = entry.ops().map(|op| (op.kind, op.bytes.to_vec())).collect();
                prop_assert_eq!(ops.len(), entry.len());
                prop_assert_eq!(encode(entry.now_ms(), &ops), bytes);
            }
        }

        #[test]
        fn a_changed_byte_never_goes_unnoticed_in_the_framing(
            ops in proptest::collection::vec(op(), 1..6),
            at in any::<proptest::sample::Index>(),
        ) {
            // The entry format has no checksum of its own (the log it is
            // stored in has): a changed byte may yield another valid entry.
            // What must hold is that it is never read out of bounds.
            let mut bytes = encode(NOW, &ops);
            let at = at.index(bytes.len());
            bytes[at] ^= 0xff;
            if let Ok(entry) = Entry::parse(&bytes) {
                let total: usize = entry.ops().map(|op| op.bytes.len() + OP_HEADER_LEN).sum();
                prop_assert_eq!(total + HEADER_LEN, bytes.len());
            }
        }
    }
}
