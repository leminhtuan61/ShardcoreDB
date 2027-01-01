//! The byte layout of one stored item.
//!
//! An item is a header followed by the key bytes and the value bytes, stored
//! as one entry of the log (or one heap block for large items):
//!
//! ```text
//! offset  size  field
//!      0     1  flags      bit 0: HAS_DEADLINE, bit 1: WIDE,
//!                            bits 3 to 6: the tag, see below,
//!                            bit 7: USED
//!      1     1  klen       key length            (0 when WIDE)
//!      2     2  vlen       value length, LE      (0 when WIDE)
//!      4     4  version    number of the snapshot during which the item
//!                            was last written, LE (0: none)
//!      8     8  deadline   absolute expiry in ms, LE   (only if HAS_DEADLINE)
//!   8/16     8  klen, vlen two u32, LE                 (only if WIDE)
//!      …        key bytes, then value bytes
//! ```
//!
//! * The common case (key up to 255 bytes, value up to 65 535 bytes) has an
//!   8-byte header, or 16 bytes when the key has a deadline.
//! * The deadline is a full `u64` of milliseconds, so there is no maximum TTL
//!   and no per-shard epoch to maintain. A key without a deadline does not pay
//!   for the field at all.
//! * `WIDE` items carry 32-bit lengths. They only exist for keys or values that
//!   do not fit the compact fields, where 8 more bytes are noise.
//! * The [`Tag`] says what the value is. It is zero for a string.
//! * `USED` is the mark of use of the clock that chooses what to evict. It is
//!   only ever set on a shard that evicts, says nothing about the contents of
//!   the item, and is not part of a snapshot. Writing an item clears it.
//!
//! All multi-byte fields are little-endian and are read with safe, unaligned
//! byte copies, so an item can start at any byte offset: log entries are
//! packed one after the other without padding.
//!
//! An item is self-describing: its header gives its total size, so a log
//! segment can be walked entry by entry from its first byte.

const FLAG_DEADLINE: u8 = 1 << 0;
const FLAG_WIDE: u8 = 1 << 1;
const FLAG_USED: u8 = 1 << 7;

const TAG_MASK: u8 = 0x78;

const BASE_HEADER: usize = 8;
const DEADLINE_LEN: usize = 8;
const WIDE_LEN: usize = 8;

const COMPACT_MAX_KEY: usize = u8::MAX as usize;
const COMPACT_MAX_VALUE: usize = u16::MAX as usize;

/// What the value of an item is. Bits 4 to 6 of the flags are the type of
/// the key, bit 3 says that the value is the number of a split collection
/// instead of the elements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tag(u8);

impl Tag {
    /// A string. Writing an item sets this one.
    pub(crate) const STRING: Self = Self(0);
    /// A packed hash.
    pub(crate) const HASH: Self = Self(1 << 4);
    /// A split hash.
    pub(crate) const SPLIT_HASH: Self = Self(1 << 4 | 1 << 3);
    /// A packed list.
    pub(crate) const LIST: Self = Self(2 << 4);
    /// A split list.
    pub(crate) const SPLIT_LIST: Self = Self(2 << 4 | 1 << 3);
    /// A packed set.
    pub(crate) const SET: Self = Self(3 << 4);
    /// A split set.
    pub(crate) const SPLIT_SET: Self = Self(3 << 4 | 1 << 3);
    /// A packed sorted set.
    pub(crate) const SORTED_SET: Self = Self(4 << 4);
    /// A split sorted set.
    pub(crate) const SPLIT_SORTED_SET: Self = Self(4 << 4 | 1 << 3);
    /// A chunk of a split collection. Not in the index: the key is not that
    /// of a user but says whose chunk it is.
    pub(crate) const CHUNK: Self = Self(7 << 4);

    /// The value is the number of a split collection.
    #[inline]
    pub(crate) const fn is_split(self) -> bool {
        self.0 & 1 << 3 != 0
    }
}

const fn is_wide(klen: usize, vlen: usize) -> bool {
    klen > COMPACT_MAX_KEY || vlen > COMPACT_MAX_VALUE
}

/// Total size in bytes of an item with these lengths.
pub(crate) const fn item_size(klen: usize, vlen: usize, has_deadline: bool) -> usize {
    let mut size = BASE_HEADER + klen + vlen;
    if has_deadline {
        size += DEADLINE_LEN;
    }
    if is_wide(klen, vlen) {
        size += WIDE_LEN;
    }
    size
}

/// The longest header: base, deadline and wide lengths.
pub(crate) const MAX_HEADER: usize = BASE_HEADER + DEADLINE_LEN + WIDE_LEN;

/// The header of an item with these parts, and its length.
fn header(klen: usize, vlen: usize, deadline_ms: Option<u64>) -> ([u8; MAX_HEADER], usize) {
    let wide = is_wide(klen, vlen);
    let mut flags = 0;
    if deadline_ms.is_some() {
        flags |= FLAG_DEADLINE;
    }
    if wide {
        flags |= FLAG_WIDE;
    }

    // The version (bytes 4..8) starts at 0; see `set_version`.
    let mut buf = [0u8; MAX_HEADER];
    buf[0] = flags;
    if !wide {
        buf[1] = klen as u8;
        buf[2..4].copy_from_slice(&(vlen as u16).to_le_bytes());
    }
    let mut at = BASE_HEADER;
    if let Some(deadline_ms) = deadline_ms {
        buf[at..at + DEADLINE_LEN].copy_from_slice(&deadline_ms.to_le_bytes());
        at += DEADLINE_LEN;
    }
    if wide {
        // Lengths are bounded by MAX_KEY_LEN / MAX_VALUE_LEN, far below u32::MAX.
        buf[at..at + 4].copy_from_slice(&(klen as u32).to_le_bytes());
        buf[at + 4..at + 8].copy_from_slice(&(vlen as u32).to_le_bytes());
        at += WIDE_LEN;
    }
    (buf, at)
}

/// Writes an item at the start of `buf`, which must hold at least
/// [`item_size`] bytes.
pub(crate) fn write(buf: &mut [u8], key: &[u8], value: &[u8], deadline_ms: Option<u64>) {
    let (header, mut at) = header(key.len(), value.len(), deadline_ms);
    buf[..at].copy_from_slice(&header[..at]);
    buf[at..at + key.len()].copy_from_slice(key);
    at += key.len();
    buf[at..at + value.len()].copy_from_slice(value);
}

/// Appends an item to `buf`: exactly [`item_size`] bytes.
pub(crate) fn append(buf: &mut Vec<u8>, key: &[u8], value: &[u8], deadline_ms: Option<u64>) {
    let (header, len) = header(key.len(), value.len(), deadline_ms);
    buf.extend_from_slice(&header[..len]);
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
}

/// Replaces the deadline of the item at the start of `buf`, which must
/// already have one.
pub(crate) fn set_deadline(buf: &mut [u8], deadline_ms: u64) {
    debug_assert!(buf[0] & FLAG_DEADLINE != 0);
    buf[BASE_HEADER..BASE_HEADER + DEADLINE_LEN].copy_from_slice(&deadline_ms.to_le_bytes());
}

/// Sets the version of the item at the start of `buf`: the number of the
/// snapshot that was in progress when the item was last written, which the
/// snapshot uses to tell items written since it began from older ones
/// (see `Engine::snapshot_begin`). Writing an item sets it to 0.
#[inline]
pub(crate) fn set_version(buf: &mut [u8], version: u32) {
    buf[4..BASE_HEADER].copy_from_slice(&version.to_le_bytes());
}

/// Sets the mark of use of the item at the start of `buf`, or takes it off.
/// Writes only if that changes it.
#[inline]
pub(crate) fn set_used(buf: &mut [u8], used: bool) {
    if (buf[0] & FLAG_USED != 0) != used {
        buf[0] ^= FLAG_USED;
    }
}

/// Sets the tag of the item at the start of `buf`. Writing an item makes it
/// a string.
#[inline]
pub(crate) fn set_tag(buf: &mut [u8], tag: Tag) {
    buf[0] = buf[0] & !TAG_MASK | tag.0;
}

/// A parsed view of an item.
#[derive(Clone, Copy)]
pub(crate) struct Item<'a> {
    buf: &'a [u8],
    /// Offset of the key bytes, i.e. the header length.
    body: usize,
    klen: usize,
    vlen: usize,
}

impl<'a> Item<'a> {
    /// Parses the item that starts at `buf[0]`. `buf` may extend past the end
    /// of the item.
    #[inline]
    pub(crate) fn parse(buf: &'a [u8]) -> Self {
        let flags = buf[0];
        let mut body = BASE_HEADER;
        if flags & FLAG_DEADLINE != 0 {
            body += DEADLINE_LEN;
        }
        let (klen, vlen) = if flags & FLAG_WIDE != 0 {
            let klen = u32::from_le_bytes([buf[body], buf[body + 1], buf[body + 2], buf[body + 3]]);
            let vlen =
                u32::from_le_bytes([buf[body + 4], buf[body + 5], buf[body + 6], buf[body + 7]]);
            body += WIDE_LEN;
            (klen as usize, vlen as usize)
        } else {
            (
                buf[1] as usize,
                u16::from_le_bytes([buf[2], buf[3]]) as usize,
            )
        };
        Self {
            buf,
            body,
            klen,
            vlen,
        }
    }

    #[inline]
    pub(crate) fn key(&self) -> &'a [u8] {
        &self.buf[self.body..self.body + self.klen]
    }

    #[inline]
    pub(crate) fn value(&self) -> &'a [u8] {
        let start = self.body + self.klen;
        &self.buf[start..start + self.vlen]
    }

    /// Where the value starts, from the start of the item.
    #[inline]
    pub(crate) fn value_offset(&self) -> usize {
        self.body + self.klen
    }

    /// See [`Tag`].
    #[inline]
    pub(crate) fn tag(&self) -> Tag {
        Tag(self.buf[0] & TAG_MASK)
    }

    /// The absolute expiry deadline in milliseconds, if the item has one.
    #[inline]
    pub(crate) fn deadline_ms(&self) -> Option<u64> {
        if self.buf[0] & FLAG_DEADLINE == 0 {
            return None;
        }
        let mut raw = [0u8; DEADLINE_LEN];
        raw.copy_from_slice(&self.buf[BASE_HEADER..BASE_HEADER + DEADLINE_LEN]);
        Some(u64::from_le_bytes(raw))
    }

    /// See [`set_version`].
    #[inline]
    pub(crate) fn version(&self) -> u32 {
        u32::from_le_bytes([self.buf[4], self.buf[5], self.buf[6], self.buf[7]])
    }

    /// See [`set_used`].
    #[inline]
    pub(crate) fn used(&self) -> bool {
        self.buf[0] & FLAG_USED != 0
    }

    /// Total size of the item in bytes; equals [`item_size`] of its parts.
    #[inline]
    pub(crate) fn size(&self) -> usize {
        self.body + self.klen + self.vlen
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item_used(buf: &[u8]) -> bool {
        Item::parse(buf).used()
    }

    fn roundtrip(key: &[u8], value: &[u8], deadline_ms: Option<u64>) -> usize {
        let size = item_size(key.len(), value.len(), deadline_ms.is_some());
        // Trailing garbage must not confuse the parser.
        let mut buf = vec![0xAA; size + 13];
        write(&mut buf, key, value, deadline_ms);
        let item = Item::parse(&buf);
        assert_eq!(item.key(), key);
        assert_eq!(item.value(), value);
        assert_eq!(item.deadline_ms(), deadline_ms);
        assert_eq!(item.size(), size);
        assert_eq!(item.version(), 0);
        // The version changes nothing else.
        set_version(&mut buf, 0xDEAD_BEEF);
        let item = Item::parse(&buf);
        assert_eq!(item.version(), 0xDEAD_BEEF);
        assert_eq!(item.key(), key);
        assert_eq!(item.value(), value);
        assert_eq!(item.deadline_ms(), deadline_ms);
        assert_eq!(item.size(), size);
        assert_eq!(item.tag(), Tag::STRING);
        set_version(&mut buf, 0);
        // Neither does the mark of use, and writing the item clears it.
        assert!(!item_used(&buf));
        for used in [true, true, false, false, true] {
            set_used(&mut buf, used);
            let item = Item::parse(&buf);
            assert_eq!(item.used(), used);
            assert_eq!((item.key(), item.value()), (key, value));
            assert_eq!(item.deadline_ms(), deadline_ms);
            assert_eq!((item.size(), item.version()), (size, 0));
        }
        write(&mut buf, key, value, deadline_ms);
        assert!(!item_used(&buf));
        // Neither does the tag.
        for tag in [
            Tag::HASH,
            Tag::SPLIT_HASH,
            Tag::SET,
            Tag::SPLIT_SET,
            Tag::CHUNK,
        ] {
            set_tag(&mut buf, tag);
            let item = Item::parse(&buf);
            assert_eq!(item.tag(), tag);
            let split = [Tag::SPLIT_HASH, Tag::SPLIT_SET].contains(&tag);
            assert_eq!(tag.is_split(), split);
            assert_eq!((item.key(), item.value()), (key, value));
            assert_eq!((item.deadline_ms(), item.size()), (deadline_ms, size));
            // The mark of use is apart from it.
            set_used(&mut buf, true);
            assert_eq!(Item::parse(&buf).tag(), tag);
            set_tag(&mut buf, tag);
            assert!(item_used(&buf));
            set_used(&mut buf, false);
        }
        set_tag(&mut buf, Tag::STRING);
        assert!(
            buf[size..].iter().all(|&b| b == 0xAA),
            "wrote past the item"
        );
        // Appending produces the same bytes as writing in place.
        let mut appended = vec![0x55; 3];
        append(&mut appended, key, value, deadline_ms);
        assert_eq!(&appended[3..], &buf[..size]);
        size
    }

    #[test]
    fn header_sizes() {
        // Compact header: 8 bytes, 16 with a deadline.
        assert_eq!(roundtrip(b"", b"", None), 8);
        assert_eq!(roundtrip(b"", b"", Some(0)), 16);
        assert_eq!(roundtrip(b"0123456789abcdef", &[1; 32], None), 56);
        assert_eq!(roundtrip(b"0123456789abcdef", &[1; 32], Some(u64::MAX)), 64);
        // The largest compact item.
        assert_eq!(
            roundtrip(&[2; 255], &vec![3; 65_535], Some(7)),
            16 + 255 + 65_535
        );
        // Wide header: 8 more bytes.
        assert_eq!(roundtrip(&[2; 256], b"v", None), 16 + 256 + 1);
        assert_eq!(roundtrip(b"k", &vec![3; 65_536], None), 16 + 1 + 65_536);
        assert_eq!(
            roundtrip(&[2; 300], &vec![3; 70_000], Some(1 << 40)),
            24 + 300 + 70_000
        );
    }

    #[test]
    fn deadline_is_replaced_in_place() {
        let mut buf = vec![0xAA; 80];
        write(&mut buf, b"key", b"value", Some(7));
        set_deadline(&mut buf, u64::MAX - 1);
        let item = Item::parse(&buf);
        assert_eq!(
            (item.key(), item.value(), item.deadline_ms()),
            (&b"key"[..], &b"value"[..], Some(u64::MAX - 1))
        );
        assert!(buf[item.size()..].iter().all(|&b| b == 0xAA));
    }

    #[test]
    fn rewrite_clears_old_header() {
        let mut buf = vec![0u8; 128];
        write(&mut buf, &[9; 16], &[8; 32], Some(u64::MAX));
        write(&mut buf, b"k", b"v", None);
        let item = Item::parse(&buf);
        assert_eq!(
            (item.key(), item.value(), item.deadline_ms()),
            (&b"k"[..], &b"v"[..], None)
        );
        assert_eq!(item.size(), 10);
    }
}
