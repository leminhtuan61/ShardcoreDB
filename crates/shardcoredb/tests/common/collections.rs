//! The commands on collections for a store that wraps an engine.

/// Implements `CollectionStore` and `SetStore` for `$store` by what its field
/// `$engine` does, but for `hash_set` if a function for that is given.
macro_rules! collections_of_field {
    ($store:ty, $engine:tt) => {
        $crate::common::collections::collections_of_field!(
            $store,
            $engine,
            |store: &mut $store, key, pairs, only_new, now_ms| {
                store.$engine.hash_set(key, pairs, only_new, now_ms)
            }
        );
    };
    ($store:ty, $engine:tt, $hash_set:expr) => {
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
                    ($hash_set)(self, key, pairs, only_new, now_ms)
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

            impl storage::SetStore for $store {
                fn set_add(
                    &mut self,
                    key: &[u8],
                    members: &[&[u8]],
                    now_ms: u64,
                ) -> Result<usize, storage::CollectionError> {
                    self.$engine.set_add(key, members, now_ms)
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
