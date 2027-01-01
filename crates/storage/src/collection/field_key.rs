//! The hash that decides about the chunk of a field.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

/// What the hash of the fields of one split collection is keyed with.
///
/// The hash is SipHash-1-3 (Aumasson and Bernstein, *SipHash: a fast
/// short-input PRF*), which is made so that who does not know the key cannot
/// find strings that collide. A client that chooses its fields can therefore
/// not bring them all into one chunk, which would then be written anew as a
/// whole with every change.
///
/// A snapshot holds the key with the collection, so that its chunks can be
/// loaded as they are. Each collection has a key of its own: what a file tells
/// is good for nothing but the collections in it. And the hash must stay
/// what it is, which is why it is written out here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FieldKey(u64, u64);

/// Bytes of a [`FieldKey`].
pub(crate) const FIELD_KEY_LEN: usize = 16;

impl FieldKey {
    /// One that cannot be guessed.
    pub(super) fn random() -> Self {
        // The standard library draws the numbers this hash is keyed with.
        let secret = RandomState::new();
        Self(secret.hash_one(0u8), secret.hash_one(1u8))
    }

    pub(super) fn from_bytes(bytes: [u8; FIELD_KEY_LEN]) -> Self {
        let both = u128::from_le_bytes(bytes);
        Self(both as u64, (both >> 64) as u64)
    }

    pub(crate) fn to_bytes(self) -> [u8; FIELD_KEY_LEN] {
        (u128::from(self.1) << 64 | u128::from(self.0)).to_le_bytes()
    }

    /// The hash of an encoded field.
    pub(super) fn hash(self, bytes: &[u8]) -> u64 {
        let mut state = [
            self.0 ^ 0x736f_6d65_7073_6575,
            self.1 ^ 0x646f_7261_6e64_6f6d,
            self.0 ^ 0x6c79_6765_6e65_7261,
            self.1 ^ 0x7465_6462_7974_6573,
        ];
        let mut add = |word: u64| {
            state[3] ^= word;
            round(&mut state);
            state[0] ^= word;
        };
        let (words, rest) = bytes.as_chunks();
        for word in words {
            add(u64::from_le_bytes(*word));
        }
        let mut last = [0; 8];
        last[..rest.len()].copy_from_slice(rest);
        last[7] = bytes.len() as u8;
        add(u64::from_le_bytes(last));
        state[2] ^= 0xff;
        for _ in 0..3 {
            round(&mut state);
        }
        state[0] ^ state[1] ^ state[2] ^ state[3]
    }
}

#[inline]
fn round(state: &mut [u64; 4]) {
    let [a, b, c, d] = state;
    *a = a.wrapping_add(*b);
    *b = b.rotate_left(13) ^ *a;
    *a = a.rotate_left(32);
    *c = c.wrapping_add(*d);
    *d = d.rotate_left(16) ^ *c;
    *a = a.wrapping_add(*d);
    *d = d.rotate_left(21) ^ *a;
    *c = c.wrapping_add(*b);
    *b = b.rotate_left(17) ^ *c;
    *c = c.rotate_left(32);
}

#[cfg(test)]
impl FieldKey {
    /// The same in every run, for tests that can be repeated.
    pub(super) const ZERO: Self = Self(0, 0);
}

#[cfg(test)]
mod tests {
    use std::hash::{DefaultHasher, Hasher};

    use super::*;

    /// The hash of the standard library is this one with a key of zeros.
    #[test]
    fn it_is_the_hash_of_the_standard_library() {
        let text: Vec<u8> = (0..300).map(|i| (i * 7) as u8).collect();
        for len in 0..text.len() {
            let mut theirs = DefaultHasher::new();
            theirs.write(&text[..len]);
            assert_eq!(FieldKey::ZERO.hash(&text[..len]), theirs.finish(), "{len}");
        }
    }

    /// With other keys, against values from another implementation: a
    /// snapshot must be readable by every later version.
    #[test]
    fn the_hash_does_not_change() {
        let key = FieldKey(0xdc50_4fd3_68cd_90af, 0xb920_bb9f_fe99_e9c1);
        for (text, hash) in [
            ("a", 0xfe4a_4733_5692_551e),
            ("field", 0xb32d_e1c3_cc71_c306),
            ("12345678", 0x84eb_586a_b30c_c7f5),
            ("a field of more than one word", 0xc5d4_888b_0585_bce2),
        ] {
            assert_eq!(key.hash(text.as_bytes()), hash, "{text}");
        }
    }

    #[test]
    fn keys_are_written_as_bytes_and_differ() {
        let (a, b) = (FieldKey::random(), FieldKey::random());
        assert_ne!(a, b);
        assert_eq!(FieldKey::from_bytes(a.to_bytes()), a);
        assert_eq!(FieldKey(1, 2).to_bytes()[..9], [1, 0, 0, 0, 0, 0, 0, 0, 2]);
    }
}
