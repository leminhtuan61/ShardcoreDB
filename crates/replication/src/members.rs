//! The member table of a group: who replicates a shard, in which role and
//! at which address.
//!
//! A [group](crate::group) knows its members by their ids. A node needs
//! more than that to follow a change of the members: where a new member is
//! reached, which ids were ever used, and how many changes there have been.
//! The [`MemberTable`] holds it:
//!
//! * for every member its id, its [role](MemberRole) and its address;
//! * the **highest id** that was ever in the table. Ids are not used
//!   again: a node that comes back empty under an id it had made promises
//!   with could vote twice in a term, so [`MemberChange::Add`] takes only
//!   an id above every id there has been;
//! * the **epoch**: the number of changes the table has been through.
//!
//! The table is part of what a group replicates. It changes only when a
//! member applies a change of the members, an entry of the log that
//! carries the table it makes ([`MemberTable::encode`]); a snapshot of a
//! shard is kept and sent with the table as of the entry it ends at.
//!
//! # A node has one table per shard
//!
//! The groups of the shards of a node change their members one after
//! another. The group of shard 0 goes first: its table, as its member on
//! a node has applied it, is what the node takes the members of the
//! cluster to be. Every other group follows it by one step at a time
//! ([`MemberTable::follow`]); see [`crate::shard`].
//!
//! # Who a node talks to
//!
//! To a table, another node is one of three things ([`Standing`]): a
//! member; a node that was a member once and was removed, or that came
//! with an id that was used, which is not talked to; or a node with an id
//! above every id the table has seen, which another group or a later
//! change may have added, and which is talked to. A node with an empty
//! table is joining and takes whoever it is connected to.

use crate::group::Step;
use crate::log::Members;

/// The longest address of a member, in bytes.
pub const MAX_ADDRESS_LEN: usize = 255;

/// The most members a table holds.
pub const MAX_MEMBERS: usize = 64;

/// What a member does in its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemberRole {
    /// It votes and counts towards a majority.
    Voter,
    /// It is sent the log and neither votes nor counts.
    Learner,
}

/// One member of a group.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Member {
    /// The id of the node; not 0.
    pub id: u64,
    /// What it does in the group.
    pub role: MemberRole,
    /// Where the other members reach it: `host:port`, or whatever the
    /// owner of the shards connects by. Opaque here, and at most
    /// [`MAX_ADDRESS_LEN`] bytes. Empty where the owner keeps the
    /// addresses elsewhere.
    pub address: String,
}

/// One change of the members of a cluster.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MemberChange {
    /// A node that never was a member becomes a learner.
    Add {
        /// Its id: above every id the table has held.
        id: u64,
        /// Where the members reach it.
        address: String,
    },
    /// A learner becomes a voter.
    Promote {
        /// The learner.
        id: u64,
    },
    /// A member, voter or learner, is a member no more.
    Remove {
        /// The member.
        id: u64,
    },
}

impl MemberChange {
    /// The node the change is about.
    pub fn id(&self) -> u64 {
        match self {
            Self::Add { id, .. } | Self::Promote { id } | Self::Remove { id } => *id,
        }
    }

    /// What the change does to the members of a group.
    pub fn step(&self) -> Step {
        match self {
            Self::Add { .. } => Step::AddLearner,
            Self::Promote { .. } => Step::Promote,
            Self::Remove { .. } => Step::Remove,
        }
    }
}

/// Why a change cannot be made to a table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemberError {
    /// The id is 0, which no node has.
    NoId,
    /// The id to add is not above every id the table has held.
    IdUsed {
        /// The id.
        id: u64,
        /// The highest id the table has held.
        highest: u64,
    },
    /// The id to add is the highest there is: after it no node could be
    /// added, since an id is above every id before it.
    IdTooHigh(u64),
    /// The address to add is that of a member.
    AddressUsed {
        /// That member.
        by: u64,
    },
    /// The address is longer than [`MAX_ADDRESS_LEN`] bytes.
    AddressTooLong(usize),
    /// The table holds [`MAX_MEMBERS`] members.
    Full,
    /// The node to promote is not a learner: it votes already, or it is
    /// not a member.
    NotLearner(u64),
    /// The node to remove is not a member.
    NotMember(u64),
    /// The member to remove is the only one that votes.
    LastVoter(u64),
}

impl std::fmt::Display for MemberError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoId => write!(f, "0 is not the id of a node"),
            Self::IdUsed { id, highest } => {
                write!(
                    f,
                    "node id {id} is not above the highest id this cluster has had ({highest}); \
                     ids are never reused. "
                )?;
                match lowest_free(*highest) {
                    Some(free) => write!(f, "The lowest free id is {free}"),
                    None => write!(f, "No id is free"),
                }
            }
            Self::IdTooHigh(id) => write!(
                f,
                "node id {id} is the highest id there is, and would leave none for a node \
                 after it"
            ),
            Self::AddressUsed { by } => write!(f, "the address is that of node {by}"),
            Self::AddressTooLong(len) => write!(
                f,
                "an address of {len} bytes is longer than {MAX_ADDRESS_LEN}"
            ),
            Self::Full => write!(f, "the cluster has {MAX_MEMBERS} members, the most it can"),
            Self::NotLearner(id) => write!(f, "node {id} is not a learner"),
            Self::NotMember(id) => write!(f, "node {id} is not a member"),
            Self::LastVoter(id) => write!(f, "node {id} is the only member that votes"),
        }
    }
}

impl std::error::Error for MemberError {}

/// The lowest id that can be added to a table whose highest id is
/// `highest`: the one above it, unless that is the last id there is, which
/// no table takes.
pub fn lowest_free(highest: u64) -> Option<u64> {
    highest.checked_add(1).filter(|free| *free != u64::MAX)
}

/// What a node is to a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It is a member.
    Member(MemberRole),
    /// It is not a member, and its id is not above every id the table has
    /// held: it was removed, or it came under an id that was used.
    Removed,
    /// It is not a member, and its id is above every id the table has
    /// held: it may have been added by a change the table has not been
    /// through. Every node is this to an empty table.
    Unknown,
}

/// What a table has to do to become another; see [`MemberTable::follow`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Follow {
    /// Nothing: it is the other table, or it has been through as many
    /// changes or more.
    Nothing,
    /// This one change makes it the other table.
    Change(MemberChange),
    /// No one change does: the other table is more than one change on, or
    /// the two have been through different changes.
    Diverged,
}

/// The members of a group, with what a node needs to know of them; see the
/// [module](self). The table of a node that joins a cluster and has not
/// been told the members is empty.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct MemberTable {
    epoch: u64,
    highest_id: u64,
    /// In ascending order of their ids.
    members: Vec<Member>,
}

impl MemberTable {
    /// The table a cluster begins with: these voters and learners, no
    /// addresses, epoch 0, and the highest of the ids as the highest id.
    ///
    /// # Panics
    ///
    /// If a member is named twice or has the id 0.
    pub fn from_ids(voters: &[u64], learners: &[u64]) -> Self {
        let member = |role: MemberRole| {
            move |id: &u64| Member {
                id: *id,
                role,
                address: String::new(),
            }
        };
        let voters = voters.iter().map(member(MemberRole::Voter));
        let learners = learners.iter().map(member(MemberRole::Learner));
        Self::new(0, 0, voters.chain(learners).collect()).expect("members with ids of their own")
    }

    /// A table with these members, in any order. The highest id is
    /// `highest_id`, or the highest id among the members if that is
    /// higher. `None` if a member is named twice or has the id 0, an
    /// address is longer than [`MAX_ADDRESS_LEN`], or there are more than
    /// [`MAX_MEMBERS`].
    pub fn new(epoch: u64, highest_id: u64, mut members: Vec<Member>) -> Option<Self> {
        members.sort_unstable_by_key(|member| member.id);
        let distinct = members.windows(2).all(|pair| pair[0].id != pair[1].id);
        let named = members.first().is_none_or(|first| first.id != 0);
        let short = members
            .iter()
            .all(|member| member.address.len() <= MAX_ADDRESS_LEN);
        if !(distinct && named && short) || members.len() > MAX_MEMBERS {
            return None;
        }
        let highest_id = members
            .last()
            .map_or(highest_id, |last| last.id.max(highest_id));
        Some(Self {
            epoch,
            highest_id,
            members,
        })
    }

    /// The number of changes the table has been through.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The highest id that was ever in the table; 0 for an empty one.
    pub fn highest_id(&self) -> u64 {
        self.highest_id
    }

    /// The members, in ascending order of their ids.
    pub fn members(&self) -> &[Member] {
        &self.members
    }

    /// `true` if the table has no member: that of a node that joins.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The member with this id.
    pub fn get(&self, id: u64) -> Option<&Member> {
        let at = self.members.binary_search_by_key(&id, |member| member.id);
        at.ok().map(|at| &self.members[at])
    }

    /// `true` if `id` is a member of either role.
    pub fn contains(&self, id: u64) -> bool {
        self.get(id).is_some()
    }

    /// `true` if `id` is a member that votes.
    pub fn is_voter(&self, id: u64) -> bool {
        self.get(id)
            .is_some_and(|member| member.role == MemberRole::Voter)
    }

    /// `true` if `id` is a learner.
    pub fn is_learner(&self, id: u64) -> bool {
        self.get(id)
            .is_some_and(|member| member.role == MemberRole::Learner)
    }

    /// The ids of the members that vote, in ascending order.
    pub fn voters(&self) -> Vec<u64> {
        self.of_role(MemberRole::Voter)
    }

    /// The ids of the learners, in ascending order.
    pub fn learners(&self) -> Vec<u64> {
        self.of_role(MemberRole::Learner)
    }

    fn of_role(&self, role: MemberRole) -> Vec<u64> {
        let of_role = self.members.iter().filter(|member| member.role == role);
        of_role.map(|member| member.id).collect()
    }

    /// The members as a group counts them: by id and role.
    pub fn ids(&self) -> Members {
        Members::new(&self.voters(), &self.learners())
    }

    /// What node `id` is to this table.
    pub fn standing(&self, id: u64) -> Standing {
        match self.get(id) {
            Some(member) => Standing::Member(member.role),
            None if id <= self.highest_id => Standing::Removed,
            None => Standing::Unknown,
        }
    }

    /// The table after `change`: one epoch on, and with the id of a node
    /// that was added as its highest. The error says why the change does
    /// not fit this table.
    pub fn change(&self, change: &MemberChange) -> Result<Self, MemberError> {
        let mut next = self.clone();
        match change {
            MemberChange::Add { id, address } => {
                if *id == 0 {
                    return Err(MemberError::NoId);
                }
                if *id <= self.highest_id {
                    return Err(MemberError::IdUsed {
                        id: *id,
                        highest: self.highest_id,
                    });
                }
                if *id == u64::MAX {
                    return Err(MemberError::IdTooHigh(*id));
                }
                if address.len() > MAX_ADDRESS_LEN {
                    return Err(MemberError::AddressTooLong(address.len()));
                }
                let same = |member: &&Member| !address.is_empty() && member.address == *address;
                if let Some(member) = self.members.iter().find(same) {
                    return Err(MemberError::AddressUsed { by: member.id });
                }
                if self.members.len() == MAX_MEMBERS {
                    return Err(MemberError::Full);
                }
                // Above every id, so behind every member.
                next.members.push(Member {
                    id: *id,
                    role: MemberRole::Learner,
                    address: address.clone(),
                });
                next.highest_id = *id;
            }
            MemberChange::Promote { id } => {
                let learner =
                    |member: &&mut Member| member.id == *id && member.role == MemberRole::Learner;
                let member = next.members.iter_mut().find(learner);
                member.ok_or(MemberError::NotLearner(*id))?.role = MemberRole::Voter;
            }
            MemberChange::Remove { id } => {
                if !self.contains(*id) {
                    return Err(MemberError::NotMember(*id));
                }
                if self.voters() == [*id] {
                    return Err(MemberError::LastVoter(*id));
                }
                next.members.retain(|member| member.id != *id);
            }
        }
        next.epoch += 1;
        Ok(next)
    }

    /// What this table, that of a group, has to do to become `other`, the
    /// table the group follows.
    ///
    /// A group follows by one change at a time and is never asked to
    /// catch up by more: a table that is two changes behind, or that has
    /// been through as many changes as the other and holds something
    /// else, has [diverged](Follow::Diverged), and nothing that could be
    /// proposed here would mend it. A table that is ahead has nothing to
    /// do: the other one is behind, on this node.
    pub fn follow(&self, other: &Self) -> Follow {
        if self.epoch > other.epoch || self == other {
            return Follow::Nothing;
        }
        if self.epoch + 1 != other.epoch {
            return Follow::Diverged;
        }
        let added = other
            .members
            .iter()
            .filter(|member| !self.contains(member.id));
        let added = added.map(|member| MemberChange::Add {
            id: member.id,
            address: member.address.clone(),
        });
        let promoted = other
            .members
            .iter()
            .filter(|member| member.role == MemberRole::Voter && self.is_learner(member.id));
        let promoted = promoted.map(|member| MemberChange::Promote { id: member.id });
        let removed = self
            .members
            .iter()
            .filter(|member| !other.contains(member.id));
        let removed = removed.map(|member| MemberChange::Remove { id: member.id });
        let mut changes = added.chain(promoted).chain(removed);
        match (changes.next(), changes.next()) {
            (Some(change), None) if self.change(&change).as_ref() == Ok(other) => {
                Follow::Change(change)
            }
            _ => Follow::Diverged,
        }
    }

    /// Appends the table to `out`.
    ///
    /// ```text
    /// offset  size  field
    ///      0     8  epoch
    ///      8     8  highest id
    ///     16     4  number of members
    ///               the members, in ascending order of their ids, each:
    ///            8  id
    ///            1  role: 0 for a voter, 1 for a learner
    ///            2  length of the address
    ///               the address, UTF-8
    /// ```
    ///
    /// All integers are little-endian.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.highest_id.to_le_bytes());
        out.extend_from_slice(&(self.members.len() as u32).to_le_bytes());
        for member in &self.members {
            out.extend_from_slice(&member.id.to_le_bytes());
            out.push(match member.role {
                MemberRole::Voter => 0,
                MemberRole::Learner => 1,
            });
            out.extend_from_slice(&(member.address.len() as u16).to_le_bytes());
            out.extend_from_slice(member.address.as_bytes());
        }
    }

    /// The table as bytes; see [`encode`](Self::encode).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }

    /// Reads the table that `bytes` are, all of them. `None` if they are
    /// not what [`encode`](Self::encode) writes: also for members out of
    /// order, an id of 0 or above the highest id, and bytes behind the
    /// table.
    pub fn decode(mut bytes: &[u8]) -> Option<Self> {
        fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
            let (value, rest) = bytes.split_first_chunk::<N>()?;
            *bytes = rest;
            Some(*value)
        }
        let bytes = &mut bytes;
        let epoch = u64::from_le_bytes(take(bytes)?);
        let highest_id = u64::from_le_bytes(take(bytes)?);
        let count = u32::from_le_bytes(take(bytes)?) as usize;
        if count > MAX_MEMBERS {
            return None;
        }
        let mut members = Vec::with_capacity(count);
        let mut last = 0;
        for _ in 0..count {
            let id = u64::from_le_bytes(take(bytes)?);
            let role = match take::<1>(bytes)? {
                [0] => MemberRole::Voter,
                [1] => MemberRole::Learner,
                _ => return None,
            };
            let len = usize::from(u16::from_le_bytes(take(bytes)?));
            let (address, rest) = bytes.split_at_checked(len)?;
            *bytes = rest;
            if id <= last || id > highest_id || len > MAX_ADDRESS_LEN {
                return None;
            }
            last = id;
            members.push(Member {
                id,
                role,
                address: std::str::from_utf8(address).ok()?.to_owned(),
            });
        }
        bytes.is_empty().then_some(Self {
            epoch,
            highest_id,
            members,
        })
    }
}

impl std::fmt::Display for MemberTable {
    /// `epoch 5, highest id 4: 1 2 4(learner)`
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "epoch {}, highest id {}:", self.epoch, self.highest_id)?;
        for member in &self.members {
            match member.role {
                MemberRole::Voter => write!(f, " {}", member.id)?,
                MemberRole::Learner => write!(f, " {}(learner)", member.id)?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
