//! The record stream a snapshot of an [`Engine`](crate::Engine) consists of.
//!
//! [`Engine::snapshot_begin`](crate::Engine::snapshot_begin) and its
//! companions produce the keys of a shard as a sequence of records, appended
//! to a byte buffer. This module defines the encoding of one record and
//! reads such a sequence back. It says nothing about files: framing,
//! checksums and I/O belong to whoever stores the stream.
//!
//! ```text
//! offset  size  field
//!      0     1  flags      bit 0: the record has a deadline; bits 1, 2 and
//!                            4 to 6 say what it is, see below; others zero
//!      1     4  klen       key length, LE
//!      5     4  vlen       value length, LE
//!      9     8  deadline   absolute expiry in ms, LE   (only if bit 0 is set)
//!   9/17        key bytes, then value bytes
//! ```
//!
//! # Collections
//!
//! In the record of a key that holds a string all flags but the first are
//! zero. For a hash, bits 4 to 6 are 1, for a list they are 2, for a set 3,
//! for a sorted set 4, and there are three kinds of record:
//!
//! | Bit 1 | Bit 2 | The value is |
//! |---|---|---|
//! | 0 | 0 | all fields of the hash with their values, all members of the set, all elements of the list, or all members of the sorted set with their scores |
//! | 1 | 0 | the number of fields, members or elements and the number of parts they follow in, two `u64`, LE, and the 16 bytes the hash of the fields is keyed with, zeros for a list |
//! | 0 | 1 | a *part*: its number, from 0, a `u32`, LE, and those of the fields, members or elements of the key that belong to it. The key has a record of the kind before earlier in the stream |
//!
//! A part is a chunk of the engine. Those of a hash or a set are there even if
//! they are empty, and which one a field belongs to follows from its hash,
//! SipHash-1-3 of its encoding, and the number of parts (see
//! `collection::table::chunk_of`). Those of a list are numbered in its order.
//! A sorted set has parts like a hash, with the scores for values, and its
//! entries once more in parts with the numbers from 2^31 on: in each in the
//! order of the scores and members, and no two of these overlap in it. Which
//! comes first is not said by their numbers.
//! The parts of a key come in any order, and each once.
//!
//! They are encoded as in the engine (see the source of
//! `collection::element`): a tag byte, then the bytes.
//!
//! [`records`] is for a reader that only stores strings: a collection is
//! an error to it, [`RecordError::Collection`]. [`entries`] reads all.
//!
//! ```
//! use shardcoredb_storage::snapshot::{self, Record};
//!
//! let mut stream = Vec::new();
//! snapshot::encode_record(&mut stream, b"k", b"v", Some(1_000));
//! snapshot::encode_record(&mut stream, b"other", b"", None);
//!
//! let records: Vec<Record<'_>> = snapshot::records(&stream).collect::<Result<_, _>>().unwrap();
//! assert_eq!(records[0], Record { key: b"k", value: b"v", deadline_ms: Some(1_000) });
//! assert_eq!(records[1], Record { key: b"other", value: b"", deadline_ms: None });
//! ```

use crate::collection::{FIELD_KEY_LEN, Kind, is_well_formed};
use crate::{MAX_KEY_LEN, MAX_VALUE_LEN};

const FLAG_DEADLINE: u8 = 1 << 0;
const FLAG_SPLIT: u8 = 1 << 1;
const FLAG_PART: u8 = 1 << 2;
/// The type of the key: zero for a string.
const TYPE_MASK: u8 = 7 << 4;
const TYPE_HASH: u8 = 1 << 4;
const TYPE_LIST: u8 = 2 << 4;
const TYPE_SET: u8 = 3 << 4;
const TYPE_SORTED_SET: u8 = 4 << 4;

fn type_of(kind: Kind) -> u8 {
    match kind {
        Kind::Hash => TYPE_HASH,
        Kind::List => TYPE_LIST,
        Kind::Set => TYPE_SET,
        Kind::SortedSet => TYPE_SORTED_SET,
    }
}

/// Bytes of a record before the optional deadline.
const FIXED_LEN: usize = 9;
const DEADLINE_LEN: usize = 8;
/// Bytes of the value of the record of a key whose entries come in parts.
const SPLIT_LEN: usize = 16 + FIELD_KEY_LEN;
/// Bytes of the value of a part before the entries.
const PART_LEN: usize = 4;

/// One key of a snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// The key.
    pub key: &'a [u8],
    /// Its value.
    pub value: &'a [u8],
    /// When the key expires: an absolute time in milliseconds on the
    /// timeline of the engine that wrote the snapshot. `None`: never.
    pub deadline_ms: Option<u64>,
}

impl Record<'_> {
    /// Whether the key has expired at `now_ms`, by the rule of the engine: a
    /// key with deadline `d` is live while `now_ms <= d`.
    ///
    /// A record says nothing about what time it is. Whoever loads a snapshot
    /// decides which time counts, and with it which keys are left out: the
    /// clock of the machine, the time up to which a log has been applied, or
    /// none at all.
    pub fn expired_at(&self, now_ms: u64) -> bool {
        self.deadline_ms.is_some_and(|deadline| now_ms > deadline)
    }
}

/// One record of a snapshot, whatever it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry<'a> {
    /// A key that holds a string.
    String(Record<'a>),
    /// A key that holds a collection, with all its entries: the fields of a
    /// hash with their values, the members of a set, the elements of a list.
    Packed {
        /// What it is.
        kind: Kind,
        /// The key.
        key: &'a [u8],
        /// The entries, encoded.
        elements: &'a [u8],
        /// See [`Record::deadline_ms`].
        deadline_ms: Option<u64>,
    },
    /// A key that holds a collection whose entries follow in parts.
    Split {
        /// What it is.
        kind: Kind,
        /// The key.
        key: &'a [u8],
        /// How many entries it has.
        entries: u64,
        /// How many parts they come in.
        parts: u64,
        /// What the hash is keyed with that says which part a field is in.
        /// Zeros for a list.
        field_key: [u8; FIELD_KEY_LEN],
        /// See [`Record::deadline_ms`].
        deadline_ms: Option<u64>,
    },
    /// Some of the entries of a collection.
    Part {
        /// What it is a part of.
        kind: Kind,
        /// The key.
        key: &'a [u8],
        /// Which part it is, from 0.
        number: u32,
        /// The entries, encoded.
        elements: &'a [u8],
    },
}

impl<'a> Entry<'a> {
    /// The key the entry is about.
    pub fn key(&self) -> &'a [u8] {
        match self {
            Self::String(record) => record.key,
            Self::Packed { key, .. } | Self::Split { key, .. } | Self::Part { key, .. } => key,
        }
    }

    /// When the key expires. A part does not say: `None`.
    pub fn deadline_ms(&self) -> Option<u64> {
        match self {
            Self::String(record) => record.deadline_ms,
            Self::Packed { deadline_ms, .. } | Self::Split { deadline_ms, .. } => *deadline_ms,
            Self::Part { .. } => None,
        }
    }

    /// Whether the key has expired at `now_ms`; see [`Record::expired_at`].
    /// A part does not say: `false`.
    pub fn expired_at(&self, now_ms: u64) -> bool {
        self.deadline_ms().is_some_and(|deadline| now_ms > deadline)
    }

    /// The length of the record in the stream.
    pub fn encoded_len(&self) -> usize {
        let value_len = match self {
            Self::String(record) => record.value.len(),
            Self::Packed { elements, .. } => elements.len(),
            Self::Part { elements, .. } => PART_LEN + elements.len(),
            Self::Split { .. } => SPLIT_LEN,
        };
        record_len(self.key().len(), value_len, self.deadline_ms().is_some())
    }

    /// Whether the entry belongs to a key that has had a record before.
    pub fn is_part(&self) -> bool {
        matches!(self, Self::Part { .. })
    }
}

/// Why a byte sequence is not a record stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordError {
    /// The stream ends in the middle of a record.
    Truncated,
    /// A record has flag bits this version does not know.
    UnknownFlags(u8),
    /// A record claims a key or value longer than the engine accepts.
    TooLong,
    /// A record holds a collection and the reader takes only strings.
    Collection,
    /// The elements of a collection are not what they should be.
    BadElements,
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "the data ends in the middle of a record"),
            Self::UnknownFlags(flags) => write!(f, "a record has unknown flags {flags:#04x}"),
            Self::TooLong => write!(f, "a record has an impossible key or value length"),
            Self::Collection => write!(
                f,
                "it holds a hash or another collection, and only strings can be loaded here"
            ),
            Self::BadElements => write!(f, "the elements of a collection are damaged"),
        }
    }
}

impl std::error::Error for RecordError {}

/// Size in bytes of the record for a key and value of these lengths.
pub const fn record_len(key_len: usize, value_len: usize, has_deadline: bool) -> usize {
    FIXED_LEN + if has_deadline { DEADLINE_LEN } else { 0 } + key_len + value_len
}

/// Appends one record to `out`.
///
/// # Panics
///
/// If the key is longer than [`MAX_KEY_LEN`] or the value longer than
/// [`MAX_VALUE_LEN`]; the engine never stores such an item.
pub fn encode_record(out: &mut Vec<u8>, key: &[u8], value: &[u8], deadline_ms: Option<u64>) {
    assert!(key.len() <= MAX_KEY_LEN && value.len() <= MAX_VALUE_LEN);
    out.reserve(record_len(key.len(), value.len(), deadline_ms.is_some()));
    out.push(if deadline_ms.is_some() {
        FLAG_DEADLINE
    } else {
        0
    });
    // Both limits are far below `u32::MAX`.
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    if let Some(deadline_ms) = deadline_ms {
        out.extend_from_slice(&deadline_ms.to_le_bytes());
    }
    out.extend_from_slice(key);
    out.extend_from_slice(value);
}

/// Appends a record that is not a string. Unlike that of a string, its
/// value may be longer than [`MAX_VALUE_LEN`]: it can be several strings.
/// It is `head` and then `rest`.
fn encode_typed(
    out: &mut Vec<u8>,
    flags: u8,
    key: &[u8],
    (head, rest): (&[u8], &[u8]),
    deadline_ms: Option<u64>,
) {
    let start = out.len();
    let len = head.len() + rest.len();
    let value_len = u32::try_from(len).expect("the elements of an item are too long");
    out.reserve(record_len(key.len(), len, deadline_ms.is_some()));
    encode_record(out, key, &[], deadline_ms);
    out[start] |= flags;
    out[start + 5..start + 9].copy_from_slice(&value_len.to_le_bytes());
    out.extend_from_slice(head);
    out.extend_from_slice(rest);
}

/// Appends the record of a key that holds a collection of these encoded
/// entries.
pub(crate) fn encode_packed(
    out: &mut Vec<u8>,
    kind: Kind,
    key: &[u8],
    elements: &[u8],
    deadline_ms: Option<u64>,
) {
    encode_typed(out, type_of(kind), key, (&[], elements), deadline_ms);
}

/// Appends the record of a key that holds a collection whose entries come in
/// parts.
pub(crate) fn encode_split(
    out: &mut Vec<u8>,
    kind: Kind,
    key: &[u8],
    (entries, parts): (u64, u64),
    field_key: [u8; FIELD_KEY_LEN],
    deadline_ms: Option<u64>,
) {
    let mut numbers = [0; 16];
    numbers[..8].copy_from_slice(&entries.to_le_bytes());
    numbers[8..].copy_from_slice(&parts.to_le_bytes());
    let value = (&numbers[..], &field_key[..]);
    encode_typed(out, type_of(kind) | FLAG_SPLIT, key, value, deadline_ms);
}

/// Appends a part of the hash or set `key` holds: chunk `number` with its
/// entries.
pub(crate) fn encode_part(
    out: &mut Vec<u8>,
    kind: Kind,
    key: &[u8],
    number: usize,
    elements: &[u8],
) {
    let number = u32::try_from(number).expect("the numbers of chunks have 32 bits");
    let value = (&number.to_le_bytes()[..], elements);
    encode_typed(out, type_of(kind) | FLAG_PART, key, value, None);
}

/// Reads the records of `stream`, which must consist of whole records and
/// hold nothing but strings.
///
/// The iterator yields one error, for the first record that is not valid,
/// and nothing after it.
pub fn records(stream: &[u8]) -> Records<'_> {
    Records { rest: stream }
}

/// The iterator returned by [`records`].
#[derive(Clone, Debug)]
pub struct Records<'a> {
    rest: &'a [u8],
}

impl<'a> Records<'a> {
    /// The part of the stream that has not been read yet: what follows the
    /// last record the iterator returned. Empty after an error.
    ///
    /// A reader that takes a few records at a time keeps this, and goes on
    /// later with [`records`] of it.
    pub fn rest(&self) -> &'a [u8] {
        self.rest
    }

    fn read(&mut self) -> Result<Record<'a>, RecordError> {
        match self.read_entry()? {
            Entry::String(record) => Ok(record),
            _ => Err(RecordError::Collection),
        }
    }

    fn read_entry(&mut self) -> Result<Entry<'a>, RecordError> {
        let buf = self.rest;
        let fixed = buf.get(..FIXED_LEN).ok_or(RecordError::Truncated)?;
        let flags = fixed[0];
        let collection = match flags & TYPE_MASK {
            0 => None,
            TYPE_HASH => Some(Kind::Hash),
            TYPE_LIST => Some(Kind::List),
            TYPE_SET => Some(Kind::Set),
            TYPE_SORTED_SET => Some(Kind::SortedSet),
            _ => return Err(RecordError::UnknownFlags(flags)),
        };
        let is_string = collection.is_none();
        let form = flags & !(FLAG_DEADLINE | TYPE_MASK);
        if !matches!(form, 0 | FLAG_SPLIT | FLAG_PART)
            || (is_string && form != 0)
            || (form == FLAG_PART && flags & FLAG_DEADLINE != 0)
        {
            return Err(RecordError::UnknownFlags(flags));
        }
        let key_len = u32::from_le_bytes([fixed[1], fixed[2], fixed[3], fixed[4]]) as usize;
        let value_len = u32::from_le_bytes([fixed[5], fixed[6], fixed[7], fixed[8]]) as usize;
        if key_len > MAX_KEY_LEN || (is_string && value_len > MAX_VALUE_LEN) {
            return Err(RecordError::TooLong);
        }
        let mut at = FIXED_LEN;
        let deadline_ms = if flags & FLAG_DEADLINE != 0 {
            let raw = buf
                .get(at..at + DEADLINE_LEN)
                .ok_or(RecordError::Truncated)?;
            at += DEADLINE_LEN;
            let mut bytes = [0u8; DEADLINE_LEN];
            bytes.copy_from_slice(raw);
            Some(u64::from_le_bytes(bytes))
        } else {
            None
        };
        let key = buf.get(at..at + key_len).ok_or(RecordError::Truncated)?;
        at += key_len;
        let value = buf.get(at..at + value_len).ok_or(RecordError::Truncated)?;
        at += value_len;
        let entry = match (collection, form) {
            (None, _) => Entry::String(Record {
                key,
                value,
                deadline_ms,
            }),
            (Some(kind), FLAG_SPLIT) => {
                let value: &[u8; SPLIT_LEN] =
                    value.try_into().map_err(|_| RecordError::BadElements)?;
                let [entries, parts] = [0, 8].map(|at| {
                    let mut bytes = [0; 8];
                    bytes.copy_from_slice(&value[at..at + 8]);
                    u64::from_le_bytes(bytes)
                });
                let mut field_key = [0; FIELD_KEY_LEN];
                field_key.copy_from_slice(&value[16..]);
                Entry::Split {
                    kind,
                    key,
                    entries,
                    parts,
                    field_key,
                    deadline_ms,
                }
            }
            (Some(kind), FLAG_PART) => {
                let (number, elements) = value
                    .split_first_chunk::<PART_LEN>()
                    .filter(|(_, elements)| is_well_formed(elements, kind))
                    .ok_or(RecordError::BadElements)?;
                Entry::Part {
                    kind,
                    key,
                    number: u32::from_le_bytes(*number),
                    elements,
                }
            }
            (Some(_), _) if value.is_empty() => return Err(RecordError::BadElements),
            (Some(kind), _) if !is_well_formed(value, kind) => {
                return Err(RecordError::BadElements);
            }
            (Some(kind), _) => Entry::Packed {
                kind,
                key,
                elements: value,
                deadline_ms,
            },
        };
        self.rest = &buf[at..];
        Ok(entry)
    }
}

/// Reads all records of `stream`, those of collections too. Otherwise like
/// [`records`].
pub fn entries(stream: &[u8]) -> Entries<'_> {
    Entries(records(stream))
}

/// The iterator returned by [`entries`].
#[derive(Clone, Debug)]
pub struct Entries<'a>(Records<'a>);

impl<'a> Entries<'a> {
    /// See [`Records::rest`].
    pub fn rest(&self) -> &'a [u8] {
        self.0.rest()
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = Result<Entry<'a>, RecordError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.rest.is_empty() {
            return None;
        }
        let entry = self.0.read_entry();
        if entry.is_err() {
            self.0.rest = &[];
        }
        Some(entry)
    }
}

impl<'a> Iterator for Records<'a> {
    type Item = Result<Record<'a>, RecordError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let record = self.read();
        if record.is_err() {
            self.rest = &[];
        }
        Some(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_round_trip() {
        let big = vec![7u8; 70_000];
        let cases: [(&[u8], &[u8], Option<u64>); 6] = [
            (b"", b"", None),
            (b"", b"", Some(0)),
            (b"key", b"value", Some(u64::MAX)),
            (&big[..300], b"v", None),
            (b"k", &big, Some(1)),
            (b"\x00\xff", b"\r\n", None),
        ];
        let mut stream = Vec::new();
        for (key, value, deadline_ms) in cases {
            let before = stream.len();
            encode_record(&mut stream, key, value, deadline_ms);
            assert_eq!(
                stream.len() - before,
                record_len(key.len(), value.len(), deadline_ms.is_some())
            );
        }
        let decoded: Vec<_> = records(&stream).map(Result::unwrap).collect();
        assert_eq!(decoded.len(), cases.len());
        for (record, (key, value, deadline_ms)) in decoded.iter().zip(cases) {
            assert_eq!((record.key, record.value), (key, value));
            assert_eq!(record.deadline_ms, deadline_ms);
        }
        assert_eq!(records(&[]).count(), 0);
    }

    #[test]
    fn a_stream_is_read_a_few_records_at_a_time() {
        let mut stream = Vec::new();
        for i in 0..10u8 {
            encode_record(&mut stream, &[i; 3], &[i; 5], (i % 2 == 0).then_some(7));
        }
        let all: Vec<_> = records(&stream).map(Result::unwrap).collect();
        for step in 1..=11 {
            let mut rest = &stream[..];
            let mut read = Vec::new();
            while !rest.is_empty() {
                let mut part = records(rest);
                read.extend(part.by_ref().take(step).map(Result::unwrap));
                assert!(part.rest().len() < rest.len());
                rest = part.rest();
            }
            assert_eq!(read, all, "{step} at a time");
        }
        assert!(records(&[]).rest().is_empty());
        // Nothing is left to go on with after an error.
        let mut cut = records(&stream[..stream.len() - 1]);
        assert_eq!(cut.by_ref().last(), Some(Err(RecordError::Truncated)));
        assert!(cut.rest().is_empty());
    }

    #[test]
    fn a_key_expires_after_its_deadline_at_the_time_given() {
        let record = |deadline_ms| Record {
            key: b"k",
            value: b"v",
            deadline_ms,
        };
        assert!(!record(Some(100)).expired_at(99));
        assert!(!record(Some(100)).expired_at(100));
        assert!(record(Some(100)).expired_at(101));
        assert!(record(Some(0)).expired_at(1));
        assert!(!record(Some(u64::MAX)).expired_at(u64::MAX));
        for now_ms in [0, 100, u64::MAX] {
            assert!(!record(None).expired_at(now_ms));
        }
    }

    #[test]
    fn a_cut_or_damaged_stream_is_an_error_and_ends_the_iteration() {
        let mut stream = Vec::new();
        encode_record(&mut stream, b"first", b"1", None);
        encode_record(&mut stream, b"second", b"2", Some(5));
        let first = record_len(5, 1, false);
        for cut in first + 1..stream.len() {
            let mut records = records(&stream[..cut]);
            assert!(records.next().unwrap().is_ok());
            assert_eq!(records.next(), Some(Err(RecordError::Truncated)), "{cut}");
            assert_eq!(records.next(), None);
        }

        let mut damaged = stream.clone();
        damaged[first] = 0x82;
        assert_eq!(
            records(&damaged).nth(1),
            Some(Err(RecordError::UnknownFlags(0x82)))
        );
        let mut damaged = stream;
        damaged[first + 1..first + 5].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(records(&damaged).nth(1), Some(Err(RecordError::TooLong)));
    }

    #[test]
    fn collections_are_entries_and_no_records() {
        let elements = b"\x01f\x02vv\xE0\x07\x00";
        let mut stream = Vec::new();
        encode_record(&mut stream, b"s", b"v", Some(3));
        let first = stream.len();
        encode_packed(&mut stream, Kind::Hash, b"h", elements, Some(9));
        let second = stream.len();
        assert_eq!(
            second - first,
            record_len(1, elements.len(), true),
            "the length is the one of a string"
        );
        encode_packed(&mut stream, Kind::Hash, b"", elements, None);
        let field_key = *b"0123456789abcdef";
        encode_split(
            &mut stream,
            Kind::Hash,
            b"big",
            (70, 1 << 40),
            field_key,
            Some(5),
        );
        encode_split(&mut stream, Kind::Hash, b"big2", (70, 1), [0; 16], None);
        encode_part(&mut stream, Kind::Hash, b"big", 1 << 31, elements);
        // A set may have an odd number of elements.
        let members = b"\x01f\x02vv\x00";
        encode_packed(&mut stream, Kind::Set, b"m", members, Some(4));
        encode_split(&mut stream, Kind::Set, b"many", (90, 2), field_key, None);
        encode_part(&mut stream, Kind::Set, b"many", 1, members);
        encode_part(&mut stream, Kind::Set, b"many", 0, b"");
        encode_packed(&mut stream, Kind::List, b"l", members, None);
        encode_split(&mut stream, Kind::List, b"long", (90, 7), [0; 16], Some(2));
        encode_part(&mut stream, Kind::List, b"long", 6, members);
        let read: Vec<_> = entries(&stream).map(Result::unwrap).collect();
        assert_eq!(
            read,
            [
                Entry::String(Record {
                    key: b"s",
                    value: b"v",
                    deadline_ms: Some(3)
                }),
                Entry::Packed {
                    kind: Kind::Hash,
                    key: b"h",
                    elements,
                    deadline_ms: Some(9)
                },
                Entry::Packed {
                    kind: Kind::Hash,
                    key: b"",
                    elements,
                    deadline_ms: None
                },
                Entry::Split {
                    kind: Kind::Hash,
                    key: b"big",
                    entries: 70,
                    parts: 1 << 40,
                    field_key,
                    deadline_ms: Some(5)
                },
                Entry::Split {
                    kind: Kind::Hash,
                    key: b"big2",
                    entries: 70,
                    parts: 1,
                    field_key: [0; 16],
                    deadline_ms: None
                },
                Entry::Part {
                    kind: Kind::Hash,
                    key: b"big",
                    number: 1 << 31,
                    elements
                },
                Entry::Packed {
                    kind: Kind::Set,
                    key: b"m",
                    elements: members,
                    deadline_ms: Some(4)
                },
                Entry::Split {
                    kind: Kind::Set,
                    key: b"many",
                    entries: 90,
                    parts: 2,
                    field_key,
                    deadline_ms: None
                },
                Entry::Part {
                    kind: Kind::Set,
                    key: b"many",
                    number: 1,
                    elements: members
                },
                Entry::Part {
                    kind: Kind::Set,
                    key: b"many",
                    number: 0,
                    elements: b""
                },
                Entry::Packed {
                    kind: Kind::List,
                    key: b"l",
                    elements: members,
                    deadline_ms: None
                },
                Entry::Split {
                    kind: Kind::List,
                    key: b"long",
                    entries: 90,
                    parts: 7,
                    field_key: [0; 16],
                    deadline_ms: Some(2)
                },
                Entry::Part {
                    kind: Kind::List,
                    key: b"long",
                    number: 6,
                    elements: members
                },
            ]
        );
        assert_eq!(read[5].key(), b"big");
        let lens: usize = read.iter().map(Entry::encoded_len).sum();
        assert_eq!(lens, stream.len());
        assert!(read[3].expired_at(6) && !read[3].expired_at(5) && !read[5].expired_at(6));
        assert!(read[5].is_part() && !read[3].is_part());
        assert_eq!(read[1].deadline_ms(), Some(9));

        // A reader of strings gets as far as the first hash.
        let mut strings = records(&stream);
        assert!(strings.next().unwrap().is_ok());
        assert_eq!(strings.next(), Some(Err(RecordError::Collection)));
        assert_eq!(strings.next(), None);

        // Kinds that do not exist, among them the types to come.
        for flags in [
            FLAG_SPLIT,
            FLAG_PART,
            TYPE_HASH | FLAG_SPLIT | FLAG_PART,
            TYPE_HASH | FLAG_PART | FLAG_DEADLINE,
            TYPE_LIST | FLAG_SPLIT | FLAG_PART,
            5 << 4,
            TYPE_SORTED_SET | FLAG_SPLIT | FLAG_PART,
            TYPE_SET | FLAG_SPLIT | FLAG_PART,
            TYPE_SET | FLAG_PART | FLAG_DEADLINE,
            TYPE_HASH | 1 << 3,
            TYPE_HASH | 1 << 7,
        ] {
            let mut damaged = stream[first..].to_vec();
            damaged[0] = flags;
            let error = Some(Err(RecordError::UnknownFlags(flags)));
            assert_eq!(entries(&damaged).next(), error);
        }
        // Three elements are members, but no fields with their values.
        let mut odd = Vec::new();
        encode_packed(&mut odd, Kind::Hash, b"h", members, None);
        let error = Some(Err(RecordError::BadElements));
        assert_eq!(entries(&odd).next(), error);
        // No elements, and a part without its number.
        let mut empty = Vec::new();
        encode_packed(&mut empty, Kind::Hash, b"h", b"", None);
        assert_eq!(entries(&empty).next(), error);
        let mut part = Vec::new();
        encode_part(&mut part, Kind::Set, b"", 0, b"");
        assert!(entries(&part).next().unwrap().is_ok());
        part[5] -= 1;
        part.pop();
        assert_eq!(entries(&part).next(), error);
        // Elements that do not add up.
        let mut damaged = stream[first..second].to_vec();
        let at = damaged.len() - elements.len();
        damaged[at] = 9;
        let error = Some(Err(RecordError::BadElements));
        assert_eq!(entries(&damaged).next(), error);
    }
}
