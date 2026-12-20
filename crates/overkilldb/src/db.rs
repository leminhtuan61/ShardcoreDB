//! The keyspace.
//!
//! A plain `HashMap` behind a small interface, standing in for the real
//! storage engine. Keys and values are arbitrary byte strings.

use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct Db {
    map: HashMap<Box<[u8]>, Box<[u8]>>,
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.map.get(key).map(|value| &**value)
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        match self.map.get_mut(key) {
            Some(slot) => *slot = value.into(),
            None => {
                self.map.insert(key.into(), value.into());
            }
        }
    }

    /// Removes `key`; returns whether it existed.
    pub fn del(&mut self, key: &[u8]) -> bool {
        self.map.remove(key).is_some()
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_del() {
        let mut db = Db::new();
        assert_eq!(db.get(b"k"), None);
        db.set(b"k", b"v1");
        assert_eq!(db.get(b"k"), Some(&b"v1"[..]));
        db.set(b"k", b"");
        assert_eq!(db.get(b"k"), Some(&b""[..]));
        assert_eq!(db.len(), 1);
        assert!(db.del(b"k"));
        assert!(!db.del(b"k"));
        assert!(db.is_empty());
    }
}
