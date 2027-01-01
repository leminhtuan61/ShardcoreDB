//! The commands on collections for a store that wraps an engine.

/// Implements `CollectionStore`, `SetStore`, `ListStore` and `SortedSetStore`
/// for `$store` by what its field `$engine` does. A function that is given runs
/// the writes that need memory: it gets the store, the key, the time and the
/// write.
macro_rules! collections_of_field {
    ($store:ty, $engine:tt) => {
        $crate::common::collections::collections_of_field!(
            $store,
            $engine,
            |store: &mut $store, _: &[u8], _: u64, write: &mut dyn FnMut(&mut _) -> _| {
                write(&mut store.$engine)
            }
        );
    };
    ($store:ty, $engine:tt, $write:expr) => {
        const _: () = {
            use shardcoredb_storage as storage;
            use std::ops::ControlFlow;

            impl storage::CollectionStore for $store {
                fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<storage::KeyType> {
                    self.$engine.key_type(key, now_ms)
                }

                fn get_string(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                ) -> Result<Option<&[u8]>, storage::WrongType> {
                    self.$engine.get_string(key, now_ms)
                }

                fn hash_set(
                    &mut self,
                    key: &[u8],
                    pairs: &[(&[u8], &[u8])],
                    only_new: bool,
                    now_ms: u64,
                ) -> Result<usize, storage::CollectionError> {
                    ($write)(self, key, now_ms, &mut |engine| {
                        engine.hash_set(key, pairs, only_new, now_ms)
                    })
                }

                fn hash_del(
                    &mut self,
                    key: &[u8],
                    fields: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::WrongType> {
                    self.$engine.hash_del(key, fields, now_ms)
                }

                fn hash_get(
                    &mut self,
                    key: &[u8],
                    fields: &[&[u8]],
                    now_ms: u64,
                    visit: &mut dyn FnMut(Option<storage::Element<'_>>) -> ControlFlow<()>,
                ) -> Result<(), storage::WrongType> {
                    self.$engine.hash_get(key, fields, now_ms, visit)
                }

                fn hash_size(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                ) -> Result<storage::HashSize, storage::WrongType> {
                    self.$engine.hash_size(key, now_ms)
                }

                fn hash_each(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                    visit: &mut dyn FnMut(
                        storage::Element<'_>,
                        storage::Element<'_>,
                    ) -> ControlFlow<()>,
                ) -> Result<(), storage::WrongType> {
                    self.$engine.hash_each(key, now_ms, visit)
                }
            }

            impl storage::ListStore for $store {
                fn list_push(
                    &mut self,
                    key: &[u8],
                    end: storage::End,
                    elements: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::CollectionError> {
                    ($write)(self, key, now_ms, &mut |engine| {
                        engine.list_push(key, end, elements, now_ms)
                    })
                }

                fn list_pop(
                    &mut self,
                    key: &[u8],
                    end: storage::End,
                    count: usize,
                    now_ms: u64,
                    visit: &mut dyn FnMut(storage::Element<'_>),
                ) -> Result<usize, storage::WrongType> {
                    self.$engine.list_pop(key, end, count, now_ms, visit)
                }

                fn list_size(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                ) -> Result<storage::ListSize, storage::WrongType> {
                    self.$engine.list_size(key, now_ms)
                }

                fn list_range(
                    &mut self,
                    key: &[u8],
                    from: usize,
                    count: usize,
                    now_ms: u64,
                    visit: &mut dyn FnMut(storage::Element<'_>) -> ControlFlow<()>,
                ) -> Result<(), storage::WrongType> {
                    self.$engine.list_range(key, from, count, now_ms, visit)
                }
            }

            impl storage::SortedSetStore for $store {
                fn sorted_add(
                    &mut self,
                    key: &[u8],
                    members: &[(&[u8], f64)],
                    rule: storage::SortedAddRule,
                    now_ms: u64,
                ) -> Result<storage::SortedAdded, storage::CollectionError> {
                    ($write)(self, key, now_ms, &mut |engine| {
                        engine.sorted_add(key, members, rule, now_ms)
                    })
                }

                fn sorted_remove(
                    &mut self,
                    key: &[u8],
                    members: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::WrongType> {
                    self.$engine.sorted_remove(key, members, now_ms)
                }

                fn sorted_score(
                    &mut self,
                    key: &[u8],
                    member: &[u8],
                    now_ms: u64,
                ) -> Result<Option<f64>, storage::WrongType> {
                    self.$engine.sorted_score(key, member, now_ms)
                }

                fn sorted_rank(
                    &mut self,
                    key: &[u8],
                    member: &[u8],
                    now_ms: u64,
                ) -> Result<Option<(usize, f64)>, storage::WrongType> {
                    self.$engine.sorted_rank(key, member, now_ms)
                }

                fn sorted_before(
                    &mut self,
                    key: &[u8],
                    bound: storage::ScoreBound,
                    now_ms: u64,
                ) -> Result<usize, storage::WrongType> {
                    self.$engine.sorted_before(key, bound, now_ms)
                }

                fn sorted_size(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                ) -> Result<storage::SortedSetSize, storage::WrongType> {
                    self.$engine.sorted_size(key, now_ms)
                }

                fn sorted_range(
                    &mut self,
                    key: &[u8],
                    from_and_count: (usize, usize),
                    reversed: bool,
                    now_ms: u64,
                    visit: &mut dyn FnMut(storage::Element<'_>, f64) -> ControlFlow<()>,
                ) -> Result<(), storage::WrongType> {
                    self.$engine
                        .sorted_range(key, from_and_count, reversed, now_ms, visit)
                }
            }

            impl storage::SetStore for $store {
                fn set_add(
                    &mut self,
                    key: &[u8],
                    members: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::CollectionError> {
                    ($write)(self, key, now_ms, &mut |engine| {
                        engine.set_add(key, members, now_ms)
                    })
                }

                fn set_remove(
                    &mut self,
                    key: &[u8],
                    members: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::WrongType> {
                    self.$engine.set_remove(key, members, now_ms)
                }

                fn set_has(
                    &mut self,
                    key: &[u8],
                    member: &[u8],
                    now_ms: u64,
                ) -> Result<bool, storage::WrongType> {
                    self.$engine.set_has(key, member, now_ms)
                }

                fn set_size(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                ) -> Result<storage::SetSize, storage::WrongType> {
                    self.$engine.set_size(key, now_ms)
                }

                fn set_each(
                    &mut self,
                    key: &[u8],
                    now_ms: u64,
                    visit: &mut dyn FnMut(storage::Element<'_>) -> ControlFlow<()>,
                ) -> Result<(), storage::WrongType> {
                    self.$engine.set_each(key, now_ms, visit)
                }
            }
        };
    };
}

pub(crate) use collections_of_field;
