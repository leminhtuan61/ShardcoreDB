//! A small state machine to replicate: a map from keys to values.
//!
//! Its operations are chosen so that a replica that applies other entries
//! than the rest, or the same ones in another order, ends up with other
//! contents: `Append` depends on everything applied to its key before.

use std::collections::BTreeMap;

use xxhash_rust::xxh3::Xxh3;

use super::rng::Rng;

/// One operation on a [`KvStore`], the payload of a log entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// Sets the value of a key.
    Set {
        /// The key.
        key: Vec<u8>,
        /// Its new value.
        value: Vec<u8>,
    },
    /// Appends to the value of a key; a missing key counts as empty.
    Append {
        /// The key.
        key: Vec<u8>,
        /// What to append.
        value: Vec<u8>,
    },
    /// Removes a key.
    Delete {
        /// The key.
        key: Vec<u8>,
    },
}

impl Op {
    /// The operation as the payload of a log entry: a kind byte, the
    /// length of the key (4 bytes, little-endian), the key, the value.
    pub fn encode(&self) -> Vec<u8> {
        let (kind, key, value): (u8, &[u8], &[u8]) = match self {
            Self::Set { key, value } => (1, key, value),
            Self::Append { key, value } => (2, key, value),
            Self::Delete { key } => (3, key, &[]),
        };
        let mut out = Vec::with_capacity(5 + key.len() + value.len());
        out.push(kind);
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
        out
    }

    /// Reads a payload back; `None` if it is not an operation.
    pub fn decode(payload: &[u8]) -> Option<Self> {
        let (&kind, rest) = payload.split_first()?;
        let (len, rest) = rest.split_first_chunk::<4>()?;
        let len = u32::from_le_bytes(*len) as usize;
        if rest.len() < len {
            return None;
        }
        let (key, value) = rest.split_at(len);
        let (key, value) = (key.to_vec(), value.to_vec());
        match kind {
            1 => Some(Self::Set { key, value }),
            2 => Some(Self::Append { key, value }),
            3 if value.is_empty() => Some(Self::Delete { key }),
            _ => None,
        }
    }

    /// The payload of a random operation on one of a few keys; `number`
    /// goes into the value, so that no two operations of a run are alike.
    pub fn random(rng: &mut Rng, number: u64) -> Vec<u8> {
        let key = format!("key{}", rng.below(4)).into_bytes();
        let value = format!("{number};").into_bytes();
        let op = match rng.below(8) {
            0 => Self::Delete { key },
            1 | 2 => Self::Set { key, value },
            _ => Self::Append { key, value },
        };
        op.encode()
    }
}

/// Why an entry was not applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyError {
    /// The entry is not the one after the last applied.
    OutOfOrder {
        /// The index that comes next.
        expected: u64,
        /// The index given.
        found: u64,
    },
    /// The payload is not an operation.
    Malformed,
}

/// A map from keys to values that changes only by applying log entries,
/// one after the other in index order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvStore {
    map: BTreeMap<Vec<u8>, Vec<u8>>,
    applied: u64,
}

impl KvStore {
    /// An empty store that has applied nothing; the first entry it takes
    /// has index 1.
    pub fn new() -> Self {
        Self::default()
    }

    /// The index of the last entry applied; 0 if none.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    /// Applies the entry `index`. An empty payload changes nothing: it is
    /// what a protocol puts into entries of its own. On an error nothing
    /// has changed.
    pub fn apply(&mut self, index: u64, payload: &[u8]) -> Result<(), ApplyError> {
        if index != self.applied + 1 {
            return Err(ApplyError::OutOfOrder {
                expected: self.applied + 1,
                found: index,
            });
        }
        if !payload.is_empty() {
            self.execute(Op::decode(payload).ok_or(ApplyError::Malformed)?);
        }
        self.applied = index;
        Ok(())
    }

    /// Carries out one operation without counting an entry: for entries
    /// that hold several operations, each of which is executed on its own
    /// before [`finish`](Self::finish) counts the entry.
    pub fn execute(&mut self, op: Op) {
        match op {
            Op::Set { key, value } => {
                self.map.insert(key, value);
            }
            Op::Append { key, value } => {
                self.map.entry(key).or_default().extend_from_slice(&value);
            }
            Op::Delete { key } => {
                self.map.remove(&key);
            }
        }
    }

    /// Counts the entry `index` as applied, after its operations were
    /// [executed](Self::execute).
    pub fn finish(&mut self, index: u64) -> Result<(), ApplyError> {
        if index != self.applied + 1 {
            return Err(ApplyError::OutOfOrder {
                expected: self.applied + 1,
                found: index,
            });
        }
        self.applied = index;
        Ok(())
    }

    /// The store as bytes: the index of the last entry applied (8 bytes,
    /// little-endian), then for every key the length of the key (4), the
    /// key, the length of the value (4) and the value.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = self.applied.to_le_bytes().to_vec();
        for (key, value) in &self.map {
            for part in [key, value] {
                out.extend_from_slice(&(part.len() as u32).to_le_bytes());
                out.extend_from_slice(part);
            }
        }
        out
    }

    /// Reads a store back; `None` if `bytes` are not those of a store.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (applied, mut rest) = bytes.split_first_chunk::<8>()?;
        let mut part = || {
            let (len, after) = rest.split_first_chunk::<4>()?;
            let len = u32::from_le_bytes(*len) as usize;
            let (part, after) = after.split_at_checked(len)?;
            rest = after;
            Some(part.to_vec())
        };
        let mut map = BTreeMap::new();
        while let Some(key) = part() {
            map.insert(key, part()?);
        }
        rest.is_empty().then_some(Self {
            map,
            applied: u64::from_le_bytes(*applied),
        })
    }

    /// The value of a key.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.map.get(key).map(Vec::as_slice)
    }

    /// Number of keys.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// `true` if the store holds no key.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// A checksum of the keys and their values. Two stores with the same
    /// contents have the same digest, however they got there.
    pub fn digest(&self) -> u64 {
        let mut hasher = Xxh3::new();
        for (key, value) in &self.map {
            hasher.update(&(key.len() as u64).to_le_bytes());
            hasher.update(key);
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value);
        }
        hasher.digest()
    }
}
