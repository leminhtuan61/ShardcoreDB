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
//!      0     1  flags      bit 0: the record has a deadline; other bits zero
//!      1     4  klen       key length, LE
//!      5     4  vlen       value length, LE
//!      9     8  deadline   absolute expiry in ms, LE   (only if bit 0 is set)
//!   9/17        key bytes, then value bytes
//! ```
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

use crate::{MAX_KEY_LEN, MAX_VALUE_LEN};

const FLAG_DEADLINE: u8 = 1 << 0;

/// Bytes of a record before the optional deadline.
const FIXED_LEN: usize = 9;
const DEADLINE_LEN: usize = 8;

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

/// Why a byte sequence is not a record stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordError {
    /// The stream ends in the middle of a record.
    Truncated,
    /// A record has flag bits this version does not know.
    UnknownFlags(u8),
    /// A record claims a key or value longer than the engine accepts.
    TooLong,
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "the data ends in the middle of a record"),
            Self::UnknownFlags(flags) => write!(f, "a record has unknown flags {flags:#04x}"),
            Self::TooLong => write!(f, "a record has an impossible key or value length"),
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

/// Reads the records of `stream`, which must consist of whole records.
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
        let buf = self.rest;
        let fixed = buf.get(..FIXED_LEN).ok_or(RecordError::Truncated)?;
        let flags = fixed[0];
        if flags & !FLAG_DEADLINE != 0 {
            return Err(RecordError::UnknownFlags(flags));
        }
        let key_len = u32::from_le_bytes([fixed[1], fixed[2], fixed[3], fixed[4]]) as usize;
        let value_len = u32::from_le_bytes([fixed[5], fixed[6], fixed[7], fixed[8]]) as usize;
        if key_len > MAX_KEY_LEN || value_len > MAX_VALUE_LEN {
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
        self.rest = &buf[at..];
        Ok(Record {
            key,
            value,
            deadline_ms,
        })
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
}
