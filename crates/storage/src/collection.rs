//! Collections: values that are more than one string: hashes, sets, lists and
//! sorted sets.
//!
//! A small collection is one item of the log, like a string, whose value is
//! its elements one after the other (*packed*). A larger one is *split*:
//! its elements are in several items, the *chunks*, and the item of the key
//! holds the number of the collection. See *Data types* in
//! `docs/architecture.md` for the design and what it costs.
//!
//! * [`element`]: how fields, values and members are encoded.
//! * [`table`]: what is kept outside the log about split collections.
//! * [`hash`]: the operations on hashes, and what they share with sets.
//! * [`set`]: the operations on sets.
//! * [`list`]: the operations on lists, and [`sequence`], where their chunks
//!   are.
//! * [`sorted`]: the operations on sorted sets, and [`order`], where their
//!   entries are in order.
//! * [`load`]: reading collections back from a snapshot.
//! * [`need`]: how much of the memory limit a write can take.

mod element;
mod field_key;
mod hash;
mod list;
mod load;
mod need;
mod order;
mod sequence;
mod set;
mod sorted;
mod table;

#[cfg(test)]
mod evict_tests;
#[cfg(test)]
mod list_tests;
#[cfg(test)]
mod load_tests;
#[cfg(test)]
mod measure;
#[cfg(test)]
mod promise_tests;
#[cfg(test)]
mod restart_tests;
#[cfg(test)]
mod sorted_tests;
#[cfg(test)]
pub(crate) mod tests;

use std::ops::ControlFlow;

use crate::item::Tag;
use crate::{ShardStore, StoreError};

pub use element::{Element, ElementBuffer};
pub(crate) use element::{is_well_formed, used};
pub(crate) use field_key::FIELD_KEY_LEN;
pub(crate) use hash::{Work, split_id};
pub use load::LoadError;
pub(crate) use table::{Collection, Collections, Owner, parse_chunk_key};

/// What a key holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyType {
    /// A byte string.
    String,
    /// A hash: fields with a value each.
    Hash,
    /// A set of strings.
    Set,
    /// A list of strings.
    List,
    /// A set of strings with a score each, in the order of the scores.
    SortedSet,
}

/// What a collection is. All share the packed form and the chunks; the
/// entries of hashes and sets are found by a hash, those of a list by their
/// place, and those of a sorted set by either.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Kind {
    /// An entry is a field and its value.
    #[default]
    Hash,
    /// An entry is a member.
    Set,
    /// An entry is an element.
    List,
    /// An entry is a member and its score.
    SortedSet,
}

/// An end of a list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Where the first element is, number 0.
    Front,
    /// Where the last one is.
    Back,
}

impl Kind {
    /// The collection the item of a key holds, if it holds one.
    #[inline]
    pub(crate) fn of(tag: Tag) -> Option<Self> {
        match tag {
            Tag::HASH | Tag::SPLIT_HASH => Some(Self::Hash),
            Tag::SET | Tag::SPLIT_SET => Some(Self::Set),
            Tag::LIST | Tag::SPLIT_LIST => Some(Self::List),
            Tag::SORTED_SET | Tag::SPLIT_SORTED_SET => Some(Self::SortedSet),
            _ => None,
        }
    }

    /// The tag of a key whose item holds all entries.
    #[inline]
    pub(crate) fn packed(self) -> Tag {
        match self {
            Self::Hash => Tag::HASH,
            Self::Set => Tag::SET,
            Self::List => Tag::LIST,
            Self::SortedSet => Tag::SORTED_SET,
        }
    }

    /// The tag of a key whose entries are in chunks.
    #[inline]
    pub(crate) fn split(self) -> Tag {
        match self {
            Self::Hash => Tag::SPLIT_HASH,
            Self::Set => Tag::SPLIT_SET,
            Self::List => Tag::SPLIT_LIST,
            Self::SortedSet => Tag::SPLIT_SORTED_SET,
        }
    }

    /// Number of elements of an entry.
    pub(crate) fn elements(self) -> usize {
        match self {
            Self::Hash | Self::SortedSet => 2,
            Self::Set | Self::List => 1,
        }
    }
}

/// The key holds a value of another type than the operation is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WrongType;

impl std::fmt::Display for WrongType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the key holds a value of another type")
    }
}

impl std::error::Error for WrongType {}

/// Why a write to a collection was rejected. Nothing has changed then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CollectionError {
    /// The key holds a value of another type.
    WrongType,
    /// The store cannot take the write.
    Store(StoreError),
}

impl From<WrongType> for CollectionError {
    fn from(_: WrongType) -> Self {
        Self::WrongType
    }
}

impl From<StoreError> for CollectionError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl std::fmt::Display for CollectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongType => WrongType.fmt(f),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CollectionError {}

/// How much a hash holds; see [`CollectionStore::hash_size`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HashSize {
    /// Number of fields.
    pub fields: usize,
    /// Sum of the lengths of the fields.
    pub field_bytes: usize,
    /// Sum of the lengths of the values.
    pub value_bytes: usize,
}

/// How much a set holds; see [`SetStore::set_size`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetSize {
    /// Number of members.
    pub members: usize,
    /// Sum of their lengths.
    pub bytes: usize,
}

/// How much a list holds; see [`ListStore::list_size`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ListSize {
    /// Number of elements.
    pub elements: usize,
    /// Sum of their lengths.
    pub bytes: usize,
}

/// How much a sorted set holds; see [`SortedSetStore::sorted_size`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SortedSetSize {
    /// Number of members.
    pub members: usize,
    /// Sum of their lengths.
    pub bytes: usize,
}

/// Which members [`SortedSetStore::sorted_add`] adds or changes. Several rules
/// hold together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SortedAddRule {
    /// Only those the set does not have.
    pub only_new: bool,
    /// Only those it has.
    pub only_old: bool,
    /// Of those it has, only the ones whose score becomes greater.
    pub only_greater: bool,
    /// Of those it has, only the ones whose score becomes less.
    pub only_less: bool,
}

impl SortedAddRule {
    /// Whether a member gets the score `new`, given the one it has.
    pub fn admits(self, old: Option<f64>, new: f64) -> bool {
        match old {
            None => !self.only_old,
            Some(old) => {
                !(self.only_new || self.only_greater && new <= old || self.only_less && new >= old)
            }
        }
    }
}

/// What [`SortedSetStore::sorted_add`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SortedAdded {
    /// How many members are new.
    pub added: usize,
    /// How many had another score before.
    pub changed: usize,
}

/// A place in the order of a sorted set that is given by a score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScoreBound {
    /// The score.
    pub score: f64,
    /// Behind the members that have this score, instead of before them.
    pub after: bool,
}

/// The operations on sorted sets: sets whose members have a score, a number,
/// and are in the order of the scores. Members with the same score are in the
/// order of their bytes. What [`CollectionStore`] says about hashes goes for
/// sorted sets as well.
pub trait SortedSetStore: CollectionStore {
    /// Adds members with their scores, creating the set if the key is missing,
    /// or gives those that are there another score, as far as `rule` admits it.
    /// The members are treated one after the other.
    ///
    /// # Errors
    ///
    /// [`CollectionError`]. Either all of it is done or nothing.
    ///
    /// # Panics
    ///
    /// If a score is not a number.
    fn sorted_add(
        &mut self,
        key: &[u8],
        members: &[(&[u8], f64)],
        rule: SortedAddRule,
        now_ms: u64,
    ) -> Result<SortedAdded, CollectionError>;

    /// Removes members of a sorted set and returns how many of them it had.
    /// Like [`ShardStore::del`] it never fails for want of memory.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn sorted_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType>;

    /// The score of a member, `None` if the set does not have it.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn sorted_score(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<f64>, WrongType>;

    /// How many members are before this one in the order, and its score.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn sorted_rank(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<(usize, f64)>, WrongType>;

    /// How many members are before `bound`.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn sorted_before(
        &mut self,
        key: &[u8],
        bound: ScoreBound,
        now_ms: u64,
    ) -> Result<usize, WrongType>;

    /// How many members the set has and how long they are together, without
    /// going through them. Zeros for a missing key.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn sorted_size(&mut self, key: &[u8], now_ms: u64) -> Result<SortedSetSize, WrongType>;

    /// Calls `visit` with up to `count` members and their scores from number
    /// `from` on (`from_and_count`), in order, until `visit` breaks. With `reversed` they are
    /// counted and visited from the last to the first.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn sorted_range(
        &mut self,
        key: &[u8],
        from_and_count: (usize, usize),
        reversed: bool,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, f64) -> ControlFlow<()>,
    ) -> Result<(), WrongType>;
}

/// The operations on lists. What [`CollectionStore`] says about hashes goes
/// for lists as well.
pub trait ListStore: CollectionStore {
    /// Adds elements at an end of a list, one after the other, creating the
    /// list if the key is missing: of several added at the front the last is
    /// the first of the list. Returns how many elements it has then.
    ///
    /// # Errors
    ///
    /// [`CollectionError`]. Either all elements are added or none is.
    fn list_push(
        &mut self,
        key: &[u8],
        end: End,
        elements: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError>;

    /// Removes up to `count` elements at an end of a list and returns how
    /// many it had. `visit` is called with each, from the end inwards. Like
    /// [`ShardStore::del`] it never fails for want of memory.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn list_pop(
        &mut self,
        key: &[u8],
        end: End,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> Result<usize, WrongType>;

    /// How many elements the list has and how long they are together,
    /// without going through them. Zeros for a missing key.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn list_size(&mut self, key: &[u8], now_ms: u64) -> Result<ListSize, WrongType>;

    /// Calls `visit` with up to `count` elements from number `from` on, in
    /// order, until `visit` breaks.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn list_range(
        &mut self,
        key: &[u8],
        from: usize,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType>;
}

/// The operations on sets. What [`CollectionStore`] says about hashes goes
/// for sets as well.
pub trait SetStore: CollectionStore {
    /// Adds members to a set, creating the set if the key is missing, and
    /// returns how many of them are new.
    ///
    /// # Errors
    ///
    /// [`CollectionError`]. Either all members are added or none is.
    fn set_add(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError>;

    /// Removes members of a set and returns how many of them it had. Like
    /// [`ShardStore::del`] it never fails for want of memory.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn set_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType>;

    /// Whether the set has this member.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn set_has(&mut self, key: &[u8], member: &[u8], now_ms: u64) -> Result<bool, WrongType>;

    /// How many members the set has and how long they are together. Zeros
    /// for a missing key.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn set_size(&mut self, key: &[u8], now_ms: u64) -> Result<SetSize, WrongType>;

    /// Calls `visit` with every member, in no particular order, until
    /// `visit` breaks.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn set_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType>;
}

/// The operations on collections, next to those of [`ShardStore`]: what
/// concerns all types, and hashes. Those on sets are in [`SetStore`], those
/// on lists in [`ListStore`], those on sorted sets in [`SortedSetStore`].
///
/// The rules of the [crate documentation](crate) on time and expiry apply:
/// a collection expires as a whole, with its key. A key without elements
/// does not exist: the first write creates it, and removing the last
/// element removes it. What [`ShardStore`] does to a key it does whatever
/// the key holds, except that [`ShardStore::get`] finds no string in a
/// collection and returns `None`.
pub trait CollectionStore: ShardStore {
    /// The type of the value of `key`, or `None` if it is missing or
    /// expired.
    fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<KeyType>;

    /// [`ShardStore::get`], for a caller that has to tell a key that holds
    /// something else from a missing one.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds a collection.
    fn get_string(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&[u8]>, WrongType>;

    /// Sets fields of a hash, creating the hash if the key is missing, and
    /// returns how many fields are new. A pair later in `pairs` wins over
    /// an earlier one with the same field. With `only_new`, fields that
    /// exist keep their value.
    ///
    /// # Errors
    ///
    /// [`CollectionError`]. Either all pairs are stored or none is.
    fn hash_set(
        &mut self,
        key: &[u8],
        pairs: &[(&[u8], &[u8])],
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError>;

    /// Removes fields of a hash and returns how many of them existed. Like
    /// [`ShardStore::del`] it never fails for want of memory.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn hash_del(&mut self, key: &[u8], fields: &[&[u8]], now_ms: u64) -> Result<usize, WrongType>;

    /// Calls `visit` for each of `fields`, in order, with its value, or
    /// `None` if the hash (or the key) does not have it, until `visit`
    /// breaks.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn hash_get(
        &mut self,
        key: &[u8],
        fields: &[&[u8]],
        now_ms: u64,
        visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
    ) -> Result<(), WrongType>;

    /// How many fields the hash has and how long they and their values are
    /// together, without going through them. Zeros for a missing key.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else.
    fn hash_size(&mut self, key: &[u8], now_ms: u64) -> Result<HashSize, WrongType>;

    /// Calls `visit` with every field and its value, in no particular
    /// order, until `visit` breaks.
    ///
    /// # Errors
    ///
    /// [`WrongType`] if the key holds something else; `visit` has not been
    /// called then.
    fn hash_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType>;
}
