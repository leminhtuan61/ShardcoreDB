//! [`HashMapStore`]: the reference implementation of [`ShardStore`].

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::ControlFlow;

use crate::{
    CollectionError, CollectionStore, Element, End, HashSize, KeyExpiry, KeyType, ListSize,
    ListStore, ScoreBound, SetCondition, SetExpiry, SetOptions, SetOutcome, SetSize, SetStore,
    ShardStore, SortedAddRule, SortedAdded, SortedSetSize, SortedSetStore, StoreError, Sweep,
    WrongType, check_lengths, is_expired,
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

type Fields = BTreeMap<Box<[u8]>, Box<[u8]>>;
type Members = BTreeSet<Box<[u8]>>;
type Elements = VecDeque<Box<[u8]>>;
type Scores = BTreeMap<Box<[u8]>, f64>;

#[derive(Debug)]
enum Value {
    String(Box<[u8]>),
    Hash(Fields),
    Set(Members),
    List(Elements),
    SortedSet(Scores),
}

impl Value {
    fn string(&self) -> Option<&[u8]> {
        match self {
            Self::String(value) => Some(value),
            Self::Hash(_) | Self::Set(_) | Self::List(_) | Self::SortedSet(_) => None,
        }
    }
}

#[derive(Debug)]
struct Entry {
    value: Value,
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
        if entry.is_expired(now_ms) {
            return None;
        }
        entry.value.string()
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

    /// The hash `key` holds, `None` if the key is missing or expired.
    fn hash(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&mut Fields>, WrongType> {
        self.purge_if_expired(key, now_ms);
        match self.map.get_mut(key).map(|entry| &mut entry.value) {
            None => Ok(None),
            Some(Value::Hash(fields)) => Ok(Some(fields)),
            Some(_) => Err(WrongType),
        }
    }

    /// The set `key` holds, `None` if the key is missing or expired.
    fn members(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&mut Members>, WrongType> {
        self.purge_if_expired(key, now_ms);
        match self.map.get_mut(key).map(|entry| &mut entry.value) {
            None => Ok(None),
            Some(Value::Set(members)) => Ok(Some(members)),
            Some(_) => Err(WrongType),
        }
    }

    /// The list `key` holds, `None` if the key is missing or expired.
    fn list(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&mut Elements>, WrongType> {
        self.purge_if_expired(key, now_ms);
        match self.map.get_mut(key).map(|entry| &mut entry.value) {
            None => Ok(None),
            Some(Value::List(elements)) => Ok(Some(elements)),
            Some(_) => Err(WrongType),
        }
    }

    /// The sorted set `key` holds, `None` if the key is missing or expired.
    fn scores(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&mut Scores>, WrongType> {
        self.purge_if_expired(key, now_ms);
        match self.map.get_mut(key).map(|entry| &mut entry.value) {
            None => Ok(None),
            Some(Value::SortedSet(scores)) => Ok(Some(scores)),
            Some(_) => Err(WrongType),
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
use crate::collection::tests::Held;

#[cfg(test)]
impl HashMapStore {
    /// Every key the model holds, expired or not, with its value and
    /// deadline. The keys must hold strings.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&[u8], &[u8], Option<u64>)> {
        self.map.iter().map(|(key, entry)| {
            let value = entry.value.string().expect("the key holds a collection");
            (&**key, value, entry.deadline_ms)
        })
    }

    /// Every key the model holds that is live at `now_ms`, with what it
    /// holds and its deadline.
    pub(crate) fn contents(&self, now_ms: u64) -> crate::collection::tests::Contents {
        self.map
            .iter()
            .filter(|(_, entry)| !entry.is_expired(now_ms))
            .map(|(key, entry)| {
                let value = match &entry.value {
                    Value::String(value) => Held::String(value.to_vec()),
                    Value::Hash(fields) => Held::Hash(
                        fields
                            .iter()
                            .map(|(field, value)| (field.to_vec(), value.to_vec()))
                            .collect(),
                    ),
                    Value::Set(members) => {
                        Held::Set(members.iter().map(|member| member.to_vec()).collect())
                    }
                    Value::List(elements) => {
                        Held::List(elements.iter().map(|element| element.to_vec()).collect())
                    }
                    Value::SortedSet(scores) => Held::SortedSet(
                        in_order(scores)
                            .into_iter()
                            .map(|(member, score)| (member.to_vec(), score))
                            .collect(),
                    ),
                };
                (key.to_vec(), (value, entry.deadline_ms))
            })
            .collect()
    }

    /// What `key` holds at `now_ms`, without removing it if it has expired:
    /// the value and the deadline.
    pub(crate) fn peek_entry(&self, key: &[u8], now_ms: u64) -> Option<(&[u8], Option<u64>)> {
        let entry = self.map.get(key)?;
        let value = entry.value.string()?;
        (!entry.is_expired(now_ms)).then_some((value, entry.deadline_ms))
    }
}

impl ShardStore for HashMapStore {
    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.purge_if_expired(key, now_ms);
        self.map.get(key)?.value.string()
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
            value: Value::String(value.into()),
            deadline_ms: match options.expiry {
                SetExpiry::Never => None,
                SetExpiry::At(deadline_ms) => Some(deadline_ms),
                SetExpiry::Keep => self.map.get(key).and_then(|e| e.deadline_ms),
            },
        };
        // Like the engine, which stores nothing if the key stays missing.
        if exists || !entry.is_expired(now_ms) {
            self.map.insert(key.into(), entry);
        }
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

impl CollectionStore for HashMapStore {
    fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<KeyType> {
        self.purge_if_expired(key, now_ms);
        Some(match self.map.get(key)?.value {
            Value::String(_) => KeyType::String,
            Value::Hash(_) => KeyType::Hash,
            Value::Set(_) => KeyType::Set,
            Value::List(_) => KeyType::List,
            Value::SortedSet(_) => KeyType::SortedSet,
        })
    }

    fn get_string(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&[u8]>, WrongType> {
        self.purge_if_expired(key, now_ms);
        match self.map.get(key).map(|entry| &entry.value) {
            None => Ok(None),
            Some(Value::String(value)) => Ok(Some(value)),
            Some(_) => Err(WrongType),
        }
    }

    fn hash_set(
        &mut self,
        key: &[u8],
        pairs: &[(&[u8], &[u8])],
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        check_lengths(key, &[])?;
        for (field, value) in pairs {
            check_lengths(&[], field)?;
            check_lengths(&[], value)?;
        }
        if self.hash(key, now_ms)?.is_none() && !pairs.is_empty() {
            let entry = Entry {
                value: Value::Hash(Fields::new()),
                deadline_ms: None,
            };
            self.map.insert(key.into(), entry);
        }
        let Some(fields) = self.hash(key, now_ms)? else {
            return Ok(0);
        };
        let before = fields.len();
        for &(field, value) in pairs {
            if !(only_new && fields.contains_key(field)) {
                fields.insert(field.into(), value.into());
            }
        }
        Ok(fields.len() - before)
    }

    fn hash_del(&mut self, key: &[u8], fields: &[&[u8]], now_ms: u64) -> Result<usize, WrongType> {
        let Some(hash) = self.hash(key, now_ms)? else {
            return Ok(0);
        };
        let removed = fields
            .iter()
            .filter(|field| hash.remove(**field).is_some())
            .count();
        if hash.is_empty() {
            self.map.remove(key);
        }
        Ok(removed)
    }

    fn hash_get(
        &mut self,
        key: &[u8],
        fields: &[&[u8]],
        now_ms: u64,
        visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let hash = self.hash(key, now_ms)?;
        for field in fields {
            let value = hash.as_ref().and_then(|hash| hash.get(*field));
            if visit(value.map(|value| Element::new(value))).is_break() {
                break;
            }
        }
        Ok(())
    }

    fn hash_size(&mut self, key: &[u8], now_ms: u64) -> Result<HashSize, WrongType> {
        let Some(hash) = self.hash(key, now_ms)? else {
            return Ok(HashSize::default());
        };
        Ok(HashSize {
            fields: hash.len(),
            field_bytes: hash.keys().map(|field| field.len()).sum(),
            value_bytes: hash.values().map(|value| value.len()).sum(),
        })
    }

    fn hash_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        for (field, value) in self.hash(key, now_ms)?.into_iter().flatten() {
            if visit(Element::new(field), Element::new(value)).is_break() {
                break;
            }
        }
        Ok(())
    }
}

impl ListStore for HashMapStore {
    fn list_push(
        &mut self,
        key: &[u8],
        end: End,
        elements: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        check_lengths(key, &[])?;
        for element in elements {
            check_lengths(&[], element)?;
        }
        if self.list(key, now_ms)?.is_none() && !elements.is_empty() {
            let entry = Entry {
                value: Value::List(Elements::new()),
                deadline_ms: None,
            };
            self.map.insert(key.into(), entry);
        }
        let Some(list) = self.list(key, now_ms)? else {
            return Ok(0);
        };
        for &element in elements {
            match end {
                End::Front => list.push_front(element.into()),
                End::Back => list.push_back(element.into()),
            }
        }
        Ok(list.len())
    }

    fn list_pop(
        &mut self,
        key: &[u8],
        end: End,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> Result<usize, WrongType> {
        let Some(list) = self.list(key, now_ms)? else {
            return Ok(0);
        };
        let count = count.min(list.len());
        for _ in 0..count {
            let element = match end {
                End::Front => list.pop_front(),
                End::Back => list.pop_back(),
            };
            visit(Element::new(&element.expect("there are `count`")));
        }
        if list.is_empty() {
            self.map.remove(key);
        }
        Ok(count)
    }

    fn list_size(&mut self, key: &[u8], now_ms: u64) -> Result<ListSize, WrongType> {
        let Some(list) = self.list(key, now_ms)? else {
            return Ok(ListSize::default());
        };
        Ok(ListSize {
            elements: list.len(),
            bytes: list.iter().map(|element| element.len()).sum(),
        })
    }

    fn list_range(
        &mut self,
        key: &[u8],
        from: usize,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let elements = self.list(key, now_ms)?.into_iter().flatten();
        for element in elements.skip(from).take(count) {
            if visit(Element::new(element)).is_break() {
                break;
            }
        }
        Ok(())
    }
}

/// The members with their scores in the order of a sorted set.
fn in_order(scores: &Scores) -> Vec<(&[u8], f64)> {
    let mut members: Vec<(&[u8], f64)> = scores
        .iter()
        .map(|(member, score)| (&**member, *score))
        .collect();
    // (They are in the order of their bytes, and stay so if the scores are
    // the same.)
    members.sort_by(|(_, a), (_, b)| a.partial_cmp(b).expect("a score is a number"));
    members
}

impl SortedSetStore for HashMapStore {
    fn sorted_add(
        &mut self,
        key: &[u8],
        members: &[(&[u8], f64)],
        rule: SortedAddRule,
        now_ms: u64,
    ) -> Result<SortedAdded, CollectionError> {
        check_lengths(key, &[])?;
        for (member, score) in members {
            check_lengths(&[], member)?;
            assert!(!score.is_nan(), "a score is a number");
        }
        let mut none = Scores::new();
        let scores = self.scores(key, now_ms)?;
        let is_new = scores.is_none();
        let scores = scores.unwrap_or(&mut none);
        let mut done = SortedAdded::default();
        for &(member, score) in members {
            let old = scores.get(member).copied();
            if !rule.admits(old, score) || old == Some(score) {
                continue;
            }
            scores.insert(member.into(), score);
            match old {
                None => done.added += 1,
                Some(_) => done.changed += 1,
            }
        }
        if is_new && !none.is_empty() {
            let entry = Entry {
                value: Value::SortedSet(none),
                deadline_ms: None,
            };
            self.map.insert(key.into(), entry);
        }
        Ok(done)
    }

    fn sorted_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        let Some(scores) = self.scores(key, now_ms)? else {
            return Ok(0);
        };
        let before = scores.len();
        for &member in members {
            scores.remove(member);
        }
        let left = scores.len();
        if left == 0 {
            self.map.remove(key);
        }
        Ok(before - left)
    }

    fn sorted_score(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<f64>, WrongType> {
        let scores = self.scores(key, now_ms)?;
        Ok(scores.and_then(|scores| scores.get(member).copied()))
    }

    fn sorted_rank(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<(usize, f64)>, WrongType> {
        let Some(scores) = self.scores(key, now_ms)? else {
            return Ok(None);
        };
        let order = in_order(scores);
        let rank = order.iter().position(|&(other, _)| other == member);
        Ok(rank.map(|rank| (rank, order[rank].1)))
    }

    fn sorted_before(
        &mut self,
        key: &[u8],
        bound: ScoreBound,
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        let scores = self.scores(key, now_ms)?.into_iter().flatten();
        let before = scores
            .filter(|&(_, &mut score)| score < bound.score || bound.after && score == bound.score);
        Ok(before.count())
    }

    fn sorted_size(&mut self, key: &[u8], now_ms: u64) -> Result<SortedSetSize, WrongType> {
        let Some(scores) = self.scores(key, now_ms)? else {
            return Ok(SortedSetSize::default());
        };
        Ok(SortedSetSize {
            members: scores.len(),
            bytes: scores.keys().map(|member| member.len()).sum(),
        })
    }

    fn sorted_range(
        &mut self,
        key: &[u8],
        (from, count): (usize, usize),
        reversed: bool,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, f64) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let Some(scores) = self.scores(key, now_ms)? else {
            return Ok(());
        };
        let mut order = in_order(scores);
        if reversed {
            order.reverse();
        }
        for (member, score) in order.into_iter().skip(from).take(count) {
            if visit(Element::new(member), score).is_break() {
                break;
            }
        }
        Ok(())
    }
}

impl SetStore for HashMapStore {
    fn set_add(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        check_lengths(key, &[])?;
        for member in members {
            check_lengths(&[], member)?;
        }
        if self.members(key, now_ms)?.is_none() && !members.is_empty() {
            let entry = Entry {
                value: Value::Set(Members::new()),
                deadline_ms: None,
            };
            self.map.insert(key.into(), entry);
        }
        let Some(set) = self.members(key, now_ms)? else {
            return Ok(0);
        };
        let added = members
            .iter()
            .filter(|member| set.insert((**member).into()));
        Ok(added.count())
    }

    fn set_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        let Some(set) = self.members(key, now_ms)? else {
            return Ok(0);
        };
        let removed = members.iter().filter(|member| set.remove(**member)).count();
        if set.is_empty() {
            self.map.remove(key);
        }
        Ok(removed)
    }

    fn set_has(&mut self, key: &[u8], member: &[u8], now_ms: u64) -> Result<bool, WrongType> {
        let set = self.members(key, now_ms)?;
        Ok(set.is_some_and(|set| set.contains(member)))
    }

    fn set_size(&mut self, key: &[u8], now_ms: u64) -> Result<SetSize, WrongType> {
        let Some(set) = self.members(key, now_ms)? else {
            return Ok(SetSize::default());
        };
        Ok(SetSize {
            members: set.len(),
            bytes: set.iter().map(|member| member.len()).sum(),
        })
    }

    fn set_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        let set = self.members(key, now_ms)?;
        for member in set.iter().flat_map(|set| set.iter()) {
            if visit(Element::new(member)).is_break() {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::HashMapStore;

    crate::conformance::conformance_tests!(HashMapStore::new());
}
