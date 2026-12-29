//! [`HashMapStore`]: the reference implementation of [`ShardStore`].

use std::collections::HashMap;

use crate::{
    KeyExpiry, SetCondition, SetExpiry, SetOptions, SetOutcome, ShardStore, StoreError, Sweep,
    check_lengths, is_expired,
};

/// A [`ShardStore`] backed by a standard `HashMap`.
///
/// It is deliberately simple: every key and value is its own heap allocation
/// and nothing is tuned. It exists to define the behaviour of the API in the
/// most obvious way, which makes it the model that other implementations are
/// tested against, and a drop-in store for a server that does not need the
/// real engine yet.
#[derive(Debug, Default)]
pub struct HashMapStore {
    map: HashMap<Box<[u8]>, Entry>,
}

#[derive(Debug)]
struct Entry {
    value: Box<[u8]>,
    /// Absolute deadline in milliseconds; `None` means the key never expires.
    deadline_ms: Option<u64>,
}

impl Entry {
    fn is_expired(&self, now_ms: u64) -> bool {
        self.deadline_ms.is_some_and(|d| is_expired(d, now_ms))
    }
}

impl HashMapStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// The value of `key`, or `None` if it is missing or expired at
    /// `now_ms`. Unlike [`get`](ShardStore::get) it removes nothing: an
    /// expired key reads as missing and stays. The model of
    /// [`Engine::peek`](crate::Engine::peek).
    pub fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        let entry = self.map.get(key)?;
        (!entry.is_expired(now_ms)).then_some(&*entry.value)
    }

    /// Reports whether `key` exists at `now_ms` and, if so, when it
    /// expires, without removing anything. The model of
    /// [`Engine::peek_expiry`](crate::Engine::peek_expiry).
    pub fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        match self.map.get(key) {
            Some(entry) if !entry.is_expired(now_ms) => match entry.deadline_ms {
                None => KeyExpiry::Never,
                Some(deadline_ms) => KeyExpiry::At(deadline_ms),
            },
            _ => KeyExpiry::Missing,
        }
    }

    /// Lazy expiry: drops `key` if it is expired at `now_ms`.
    fn purge_if_expired(&mut self, key: &[u8], now_ms: u64) {
        if self.map.get(key).is_some_and(|e| e.is_expired(now_ms)) {
            self.map.remove(key);
        }
    }
}

#[cfg(test)]
impl HashMapStore {
    /// Every key the model holds, expired or not, with its value and
    /// deadline.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8], Option<u64>)> {
        self.map
            .iter()
            .map(|(key, entry)| (&**key, &*entry.value, entry.deadline_ms))
    }

    /// What `key` holds at `now_ms`, without removing it if it has expired:
    /// the value and the deadline.
    pub(crate) fn peek_entry(&self, key: &[u8], now_ms: u64) -> Option<(&[u8], Option<u64>)> {
        let entry = self.map.get(key)?;
        (!entry.is_expired(now_ms)).then_some((&*entry.value, entry.deadline_ms))
    }
}

impl ShardStore for HashMapStore {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.purge_if_expired(key, now_ms);
        self.map.get(key).map(|e| &*e.value)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        check_lengths(key, value)?;
        self.purge_if_expired(key, now_ms);

        let exists = self.map.contains_key(key);
        let allowed = match options.condition {
            SetCondition::Always => true,
            SetCondition::IfAbsent => !exists,
            SetCondition::IfPresent => exists,
        };
        if !allowed {
            return Ok(SetOutcome::ConditionNotMet);
        }

        let entry = Entry {
            value: value.into(),
            deadline_ms: match options.expiry {
                SetExpiry::Never => None,
                SetExpiry::At(deadline_ms) => Some(deadline_ms),
                SetExpiry::Keep => self.map.get(key).and_then(|e| e.deadline_ms),
            },
        };
        self.map.insert(key.into(), entry);
        Ok(SetOutcome::Stored)
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        self.purge_if_expired(key, now_ms);
        self.map.remove(key).is_some()
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.purge_if_expired(key, now_ms);
        match self.map.get(key) {
            None => KeyExpiry::Missing,
            Some(Entry {
                deadline_ms: None, ..
            }) => KeyExpiry::Never,
            Some(Entry {
                deadline_ms: Some(deadline_ms),
                ..
            }) => KeyExpiry::At(*deadline_ms),
        }
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        self.purge_if_expired(key, now_ms);
        let Some(entry) = self.map.get_mut(key) else {
            return Ok(false);
        };
        match expiry {
            SetExpiry::Never => entry.deadline_ms = None,
            SetExpiry::At(deadline_ms) => entry.deadline_ms = Some(deadline_ms),
            SetExpiry::Keep => {}
        }
        Ok(true)
    }

    /// The model does not sweep in steps: every call removes all expired
    /// keys, whatever the budget.
    fn sweep(&mut self, _budget: usize, now_ms: u64) -> Sweep {
        let before = self.map.len();
        self.map.retain(|_, entry| !entry.is_expired(now_ms));
        Sweep {
            removed: before - self.map.len(),
            pass_completed: true,
        }
    }

    fn expiring(&self) -> usize {
        self.map
            .values()
            .filter(|entry| entry.deadline_ms.is_some())
            .count()
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::HashMapStore;

    crate::conformance::conformance_tests!(HashMapStore::new());
}
