//! Sets: members without values. All the work is done by what hashes use; see
//! [`hash`](super::hash).

use std::ops::ControlFlow;

use super::{CollectionError, Element, Kind, SetSize, SetStore, WrongType, element};
use crate::check_lengths;
use crate::engine::Engine;

impl SetStore for Engine {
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
        if members.is_empty() {
            self.find(key, Kind::Set, now_ms)?;
            return Ok(0);
        }
        let bytes = members.iter().map(|member| member.len());
        self.before_write(key, bytes.sum(), now_ms);
        self.with_work(Kind::Set, |engine, work| {
            for member in members {
                work.push_member(member);
            }
            // A member that is there already is left alone, and a command
            // that adds none changes nothing.
            engine.set_pairs(key, work, true, now_ms)
        })
    }

    fn set_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        self.remove_entries(key, Kind::Set, members, now_ms)
    }

    fn set_has(&mut self, key: &[u8], member: &[u8], now_ms: u64) -> Result<bool, WrongType> {
        let Some(found) = self.find(key, Kind::Set, now_ms)? else {
            return Ok(false);
        };
        Ok(self.with_work(Kind::Set, |engine, work| {
            engine.entry_of(found, work.encode(member)).is_some()
        }))
    }

    fn set_size(&mut self, key: &[u8], now_ms: u64) -> Result<SetSize, WrongType> {
        let Some(found) = self.find(key, Kind::Set, now_ms)? else {
            return Ok(SetSize::default());
        };
        let totals = self.totals(found);
        Ok(SetSize {
            members: totals.entries,
            bytes: totals.field_bytes,
        })
    }

    fn set_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        if let Some(found) = self.find(key, Kind::Set, now_ms)? {
            self.each_entry(found, |elements, entry| {
                visit(element::decode(entry.field(elements)))
            });
        }
        Ok(())
    }
}
