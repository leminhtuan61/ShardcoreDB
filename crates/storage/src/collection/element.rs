//! The encoding of the elements of a collection.
//!
//! A packed collection and a chunk of a split one are the same thing: a
//! sequence of *elements*, each a tag byte and its payload, one after the
//! other. A hash is pairs of them, a field and its value; a set is its
//! members, and a list what it says. What belongs together is an *entry* ([`Kind`] says how many
//! elements that is).
//!
//! ```text
//! 0x00..0xDF   a byte string of that many bytes (0 to 223)
//! 0xE0..0xE7   an integer of 1 to 8 bytes, little-endian two's complement
//! 0xF0         a byte string whose length follows in 2 bytes, LE
//! 0xF1         a byte string whose length follows in 4 bytes, LE
//! 0xFF         no element: the rest of the value is unused
//! ```
//!
//! A string that is the decimal form of a 64-bit integer, exactly as `INCR`
//! prints it, is stored as the integer, in the fewest bytes that hold it. A
//! string is always encoded the same way, so two strings are equal if and
//! only if their encodings are: a field is looked up by comparing encoded
//! bytes, without decoding any.
//!
//! The unused rest exists so that a collection can be made smaller without
//! memory for a new item: the item keeps its size and what is left of the
//! value is marked as unused. In a chunk of a list it is also room for more,
//! and there can be such a part in front too ([`in_chunk`]).

use super::Kind;

/// The longest string whose length is its tag.
const MAX_INLINE: usize = 0xDF;
const TAG_INT: u8 = 0xE0;
const TAG_INT_LAST: u8 = 0xE7;
const TAG_LEN16: u8 = 0xF0;
const TAG_LEN32: u8 = 0xF1;
/// The byte that ends the elements of a value before its end.
pub(super) const TAG_UNUSED: u8 = 0xFF;

/// The most bytes the decimal form of an `i64` takes: a sign and 19 digits.
const MAX_DIGITS: usize = 20;

/// One element of a collection: a field or a value of a hash, a member of a
/// set, an element of a list.
///
/// Every element is a byte string to the outside. One that is the decimal
/// form of an integer is stored as the integer, and handed out as one, so
/// that a caller that wants the number need not parse it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Element<'a> {
    /// A byte string that is not the decimal form of an `i64`.
    Bytes(&'a [u8]),
    /// The byte string that is the decimal form of this integer.
    Int(i64),
}

impl<'a> Element<'a> {
    /// The element that stands for `bytes`.
    pub fn new(bytes: &'a [u8]) -> Self {
        match parse_int(bytes) {
            Some(int) => Self::Int(int),
            None => Self::Bytes(bytes),
        }
    }

    /// The integer whose decimal form the element is, if it is one.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(int) => Some(*int),
            Self::Bytes(_) => None,
        }
    }

    /// The bytes of the element. `buffer` is where the digits of an integer
    /// are written.
    pub fn bytes<'b>(&'b self, buffer: &'b mut ElementBuffer) -> &'b [u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Int(int) => format_int(*int, &mut buffer.0),
        }
    }

    /// The length of [`bytes`](Self::bytes).
    pub fn text_len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Int(int) => {
                let digits = int.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 1;
                digits + usize::from(*int < 0)
            }
        }
    }
}

/// Room for the digits of an integer; see [`Element::bytes`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ElementBuffer([u8; MAX_DIGITS]);

fn format_int(int: i64, buffer: &mut [u8; MAX_DIGITS]) -> &[u8] {
    let mut rest = int.unsigned_abs();
    let mut at = MAX_DIGITS;
    loop {
        at -= 1;
        buffer[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if int < 0 {
        at -= 1;
        buffer[at] = b'-';
    }
    &buffer[at..]
}

/// The integer whose decimal form `bytes` is: digits without a leading zero,
/// after a minus sign if it is negative. Anything else is `None`: `+1`,
/// `01`, `-0` and ` 1` are strings.
fn parse_int(bytes: &[u8]) -> Option<i64> {
    let (negative, digits) = match bytes {
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    match digits {
        [] => return None,
        [b'0'] => return (!negative).then_some(0),
        [b'1'..=b'9', ..] => {}
        _ => return None,
    }
    if digits.len() > MAX_DIGITS - 1 {
        return None;
    }
    let mut magnitude = 0u64;
    for &digit in digits {
        if !digit.is_ascii_digit() {
            return None;
        }
        // 19 digits: below 10^19, which fits.
        magnitude = magnitude * 10 + u64::from(digit - b'0');
    }
    if negative {
        0i64.checked_sub_unsigned(magnitude)
    } else {
        i64::try_from(magnitude).ok()
    }
}

/// Appends the encoding of `bytes` and returns the element it stands for.
pub(super) fn encode<'a>(out: &mut Vec<u8>, bytes: &'a [u8]) -> Element<'a> {
    let element = Element::new(bytes);
    match element {
        Element::Int(int) => {
            // The significant bits and the sign bit.
            let bits = 65 - (if int < 0 { !int } else { int }).leading_zeros() as usize;
            let len = bits.div_ceil(8);
            out.push(TAG_INT + (len as u8 - 1));
            out.extend_from_slice(&int.to_le_bytes()[..len]);
        }
        Element::Bytes(bytes) => {
            let len = bytes.len();
            if len <= MAX_INLINE {
                out.push(len as u8);
            } else if let Ok(len) = u16::try_from(len) {
                out.push(TAG_LEN16);
                out.extend_from_slice(&len.to_le_bytes());
            } else {
                // Strings are at most 512 MiB long.
                out.push(TAG_LEN32);
                out.extend_from_slice(&(len as u32).to_le_bytes());
            }
            out.extend_from_slice(bytes);
        }
    }
    element
}

/// The lengths of the head and the payload of the element at `at`, or
/// `None` if there is no element there: the value ends, or the rest is
/// unused.
#[inline]
fn extent(elements: &[u8], at: usize) -> Option<(usize, usize)> {
    let tag = *elements.get(at)?;
    if tag <= MAX_INLINE as u8 {
        return Some((1, tag as usize));
    }
    match tag {
        TAG_INT..=TAG_INT_LAST => Some((1, (tag - TAG_INT) as usize + 1)),
        TAG_LEN16 => {
            let raw = elements.get(at + 1..at + 3)?;
            Some((3, u16::from_le_bytes([raw[0], raw[1]]) as usize))
        }
        TAG_LEN32 => {
            let raw = elements.get(at + 1..at + 5)?;
            Some((
                5,
                u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize,
            ))
        }
        _ => None,
    }
}

/// The offset after the element at `at`.
#[inline]
fn skip(elements: &[u8], at: usize) -> Option<usize> {
    let (head, payload) = extent(elements, at)?;
    Some(at + head + payload)
}

/// Decodes the element that `encoded` consists of.
pub(super) fn decode(encoded: &[u8]) -> Element<'_> {
    let (head, payload) = extent(encoded, 0).expect("not an element");
    let bytes = &encoded[head..head + payload];
    if (TAG_INT..=TAG_INT_LAST).contains(&encoded[0]) {
        let fill = if bytes[payload - 1] & 0x80 != 0 {
            0xFF
        } else {
            0
        };
        let mut raw = [fill; 8];
        raw[..payload].copy_from_slice(bytes);
        Element::Int(i64::from_le_bytes(raw))
    } else {
        Element::Bytes(bytes)
    }
}

/// Whether an element is encoded in the one way [`encode`] does it. Two
/// encodings of the same string would be two fields.
pub(super) fn is_canonical(encoded: &[u8]) -> bool {
    match decode(encoded) {
        Element::Int(int) => {
            let mut again = Vec::with_capacity(9);
            encode(&mut again, int.to_string().as_bytes());
            again == encoded
        }
        Element::Bytes(bytes) => {
            let head = match bytes.len() {
                0..=MAX_INLINE => 1,
                len if len <= u16::MAX as usize => 3,
                _ => 5,
            };
            encoded.len() == head + bytes.len() && matches!(Element::new(bytes), Element::Bytes(_))
        }
    }
}

/// Where an entry of a collection is in a sequence of elements: the field of
/// a hash starts at `start`, its value at `value`, and the entry ends at
/// `end`. A member of a set or an element of a list is a field without a
/// value: `value` is `end`, which it never is in a hash, as an empty value is
/// encoded too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub(super) start: usize,
    pub(super) value: usize,
    pub(super) end: usize,
}

impl Entry {
    /// The entry at `at`, or `None` where the elements end.
    #[inline]
    fn at(elements: &[u8], at: usize, kind: Kind) -> Option<Self> {
        let value = skip(elements, at)?;
        let end = match kind {
            Kind::Hash => skip(elements, value).expect("a field without a value"),
            Kind::Set | Kind::List => value,
        };
        Some(Self {
            start: at,
            value,
            end,
        })
    }

    /// The encoded field, member, or element of a list.
    #[inline]
    pub(super) fn field<'a>(&self, elements: &'a [u8]) -> &'a [u8] {
        &elements[self.start..self.value]
    }

    /// The encoded value. Empty but in a hash.
    #[inline]
    pub(super) fn value<'a>(&self, elements: &'a [u8]) -> &'a [u8] {
        &elements[self.value..self.end]
    }

    /// The length of the value as the client sees it; 0 but in a hash.
    pub(super) fn value_len(&self, elements: &[u8]) -> usize {
        match self.value(elements) {
            [] => 0,
            value => decode(value).text_len(),
        }
    }
}

/// The entries of a collection in a sequence of elements, in order.
#[inline]
pub(super) fn entries(elements: &[u8], kind: Kind) -> impl Iterator<Item = Entry> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let entry = Entry::at(elements, at, kind)?;
        at = entry.end;
        Some(entry)
    })
}

/// The entry whose encoded field is `field`.
#[inline]
pub(super) fn find(elements: &[u8], field: &[u8], kind: Kind) -> Option<Entry> {
    entries(elements, kind).find(|entry| entry.field(elements) == field)
}

/// The elements without the unused rest behind them.
pub(crate) fn used(elements: &[u8]) -> &[u8] {
    let mut end = 0;
    while let Some(next) = skip(elements, end) {
        end = next;
    }
    &elements[..end]
}

/// The elements in the value of a chunk. A chunk of a list can have an
/// unused part before them as well, every byte of which is
/// [`TAG_UNUSED`]: it has at least one element, so that this is no end.
pub(super) fn in_chunk(value: &[u8], kind: Kind) -> &[u8] {
    let start = match kind {
        Kind::Hash | Kind::Set => 0,
        Kind::List => unused_before(value),
    };
    used(&value[start..])
}

/// The length of the unused part before the elements of a chunk of a list.
pub(super) fn unused_before(value: &[u8]) -> usize {
    value.iter().take_while(|&&tag| tag == TAG_UNUSED).count()
}

/// Checks a sequence of elements that comes from outside: whole entries of
/// a collection of this kind up to the end, none unused.
pub(crate) fn is_well_formed(elements: &[u8], kind: Kind) -> bool {
    let mut at = 0;
    while at < elements.len() {
        for _ in 0..kind.elements() {
            match skip(elements, at) {
                Some(end) if end <= elements.len() => at = end,
                _ => return false,
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(bytes: &[u8]) -> usize {
        let mut encoded = vec![];
        let element = encode(&mut encoded, bytes);
        assert_eq!(extent(&encoded, 0).map(|(a, b)| a + b), Some(encoded.len()));
        assert_eq!(decode(&encoded), element);
        let mut buffer = ElementBuffer::default();
        assert_eq!(element.bytes(&mut buffer), bytes);
        assert_eq!(element.text_len(), bytes.len());
        encoded.len()
    }

    #[test]
    fn strings_and_integers_round_trip() {
        for len in [
            0usize, 1, 2, 222, 223, 224, 225, 255, 256, 65_535, 65_536, 70_000,
        ] {
            let head = match len {
                0..=223 => 1,
                224..=65_535 => 3,
                _ => 5,
            };
            assert_eq!(round_trip(&vec![b'x'; len]), head + len);
            // Every tag as a payload byte.
            let bytes: Vec<u8> = (0..len).map(|i| (i * 7 + 0xE0) as u8).collect();
            assert_eq!(round_trip(&bytes), head + len);
        }
        // Each width at both of its ends.
        for bits in 0..63 {
            for int in [
                (1i64 << bits) - 1,
                1 << bits,
                -(1i64 << bits),
                -(1i64 << bits) - 1,
            ] {
                let width = (1..=8)
                    .find(|width| {
                        *width == 8
                            || (-(1i64 << (8 * width - 1))..1 << (8 * width - 1)).contains(&int)
                    })
                    .unwrap();
                assert_eq!(round_trip(int.to_string().as_bytes()), 1 + width, "{int}");
            }
        }
        for int in [i64::MIN, i64::MAX, 0, -1, 9, 10, 99, 100] {
            round_trip(int.to_string().as_bytes());
        }
    }

    #[test]
    fn only_the_canonical_form_is_an_integer() {
        for text in [
            "",
            "-",
            "+1",
            "01",
            "-0",
            "00",
            " 1",
            "1 ",
            "1.0",
            "0x1",
            "1e3",
            "--1",
            "9223372036854775808",
            "-9223372036854775809",
            "18446744073709551616",
            "99999999999999999999",
            "100000000000000000000",
        ] {
            assert_eq!(Element::new(text.as_bytes()).as_int(), None, "{text:?}");
            round_trip(text.as_bytes());
        }
        for int in [i64::MIN, i64::MAX, 0, -1, 42] {
            assert_eq!(Element::new(int.to_string().as_bytes()).as_int(), Some(int));
        }
    }

    #[test]
    fn entries_end_at_the_unused_rest() {
        let mut elements = vec![];
        for (field, value) in [("a", "1"), ("", ""), ("long", &"v".repeat(300))] {
            encode(&mut elements, field.as_bytes());
            encode(&mut elements, value.as_bytes());
        }
        let len = elements.len();
        assert!(is_well_formed(&elements, Kind::Hash));
        for rest in 0..5 {
            assert_eq!(used(&elements).len(), len);
            assert_eq!(entries(&elements, Kind::Hash).count(), 3);
            let found = find(&elements, &[1, b'a'], Kind::Hash).unwrap();
            assert_eq!(decode(found.value(&elements)), Element::Int(1));
            assert_eq!(
                find(&elements, &[0], Kind::Hash).unwrap().value(&elements),
                [0]
            );
            assert_eq!(find(&elements, &[1, b'b'], Kind::Hash), None);
            assert_eq!(is_well_formed(&elements, Kind::Hash), rest == 0);
            elements.push(if rest == 0 { TAG_UNUSED } else { 0 });
        }
        assert_eq!(used(&[]).len(), 0);
        assert_eq!(used(&[TAG_UNUSED, 3, 4]).len(), 0);
    }

    #[test]
    fn damaged_elements_are_noticed() {
        let mut elements = vec![];
        encode(&mut elements, b"field");
        encode(&mut elements, &[7; 300]);
        assert!(is_well_formed(&elements, Kind::Hash));
        assert!(is_well_formed(&[], Kind::Hash));
        for cut in 1..elements.len() {
            assert!(!is_well_formed(&elements[..cut], Kind::Hash), "{cut}");
        }
        for tag in 0xE8..=0xEF {
            assert!(!is_well_formed(&[tag, 0], Kind::Hash));
        }
        assert!(!is_well_formed(
            &[TAG_LEN32, 0xFF, 0xFF, 0xFF, 0xFF, 0],
            Kind::Hash
        ));
    }
}
