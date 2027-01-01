//! How a new cluster is founded: a step of its own, before any election.
//!
//! The consensus protocol lets a majority go on without the others, and
//! rests on every member remembering what it has promised. A node whose
//! data directory is empty may be new, or it may be a member that has lost
//! its disk and with it its promises; the directory does not tell. So the
//! nodes that begin a cluster do not vote before the cluster is *founded*,
//! which needs every one of them at the same time and leaves a random mark
//! on the disk of each. A founder has voted for nobody before that, and is
//! an ordinary member from then on. A node that comes back with an empty
//! directory meets nodes that are founded already, and learns from them
//! that it is not new.
//!
//! [`Founding`] is the part of one node in it. It is about the node as a
//! whole, not about a shard. It does no I/O: the owner hands in what the
//! other nodes say ([`hear`](Founding::hear)) and which connections are
//! gone ([`lost`](Founding::lost)), writes down what it is given to write
//! ([`to_record`](Founding::to_record), [`recorded`](Founding::recorded)),
//! and tells every other node [`says`](Founding::says) whenever that
//! changes. What a node says is what it has on its disk, never more.
//!
//! # The steps
//!
//! 1. On its first start a node draws a random number and writes it down
//!    ([`Record::founder`]) before it says it to anyone. The number stands
//!    for the node with this disk: after the loss of the disk it is
//!    another.
//! 2. A node that hears the number of every founder, over connections that
//!    are open now, writes down the list of them ([`Stage::Prepared`]) and
//!    says so. If a founder comes with another number later, and nobody is
//!    founded, the list is made anew.
//! 3. A node that has written a list down and hears that every other
//!    founder has written down the same is founded with it
//!    ([`Stage::Founded`]). The mark of the cluster follows from the list
//!    ([`Mark::of`]).
//! 4. A node that hears of a founded one is founded too, with its list and
//!    its mark, whatever list it had written down itself. If the list has
//!    the node's own number, it is a founder ([`Founding::founder`]). If it
//!    has another, the node has lost its disk since: it takes the mark,
//!    and is a member that came back empty.
//! 5. A founded node stays what it is.
//!
//! # Who the first members are
//!
//! The list a node was started with names the members that its groups
//! began with, but only if the cluster was founded with the same nodes. A
//! founder knows that. A node that is told of the founding compares the
//! founders it is told with its own list, and stops if they are others
//! ([`FoundingError::OtherFounders`]). Where the cluster has a mark every
//! node of it can name them, one that joined as well. Of a cluster that
//! was begun before there were marks a node that joined cannot: a node
//! that hears of it from such a one goes on, and its own list counts for
//! nothing ([`Founding::unsure`]). It learns the members from the cluster,
//! as a node that joins does.
//!
//! # Why there is one cluster
//!
//! A list is founded only when every node in it has written it down, and a
//! founded node writes down no other. So while one founded node keeps its
//! disk no second list can be founded: its number is missing for it. An
//! answered write needs a majority of founded nodes, and as long as a
//! majority of the disks is kept, one of these keeps its own.
//!
//! That leaves two lists that are written down one after the other before
//! anybody is founded. Both can only be founded if one node goes from the
//! first to the second and another from the second to the first. The two
//! differ in the number of a node that has lost its disk in between, so
//! one of these nodes would have to take the older number for the newer.
//! It cannot, because it hears a number only in answer to something it
//! asked itself on the same connection, and goes by the newest connection
//! only: `order` in [`Founding::hear`]. A connection becomes the newest when
//! the node asks again on it, which it does on every one that stays, as long
//! as it waits for the node at the other end
//! ([`Links::ask`](crate::shard::Links::ask)).
//!
//! Step 4 lets a node that has gone on to the second list come back to the
//! first. That is needed, or the nodes of the first would wait for it for
//! good, and does no harm: the node that is founded with the first list
//! has not written down the second and never will.
//!
//! The tests go through every state that two and three founders can get
//! into with crashes, lost disks and messages that are late, repeated or
//! lost.
//!
//! # What it does not see
//!
//! A cluster whose members have changed can have left all of its founders
//! behind, or began with a single one. If every founder comes back empty
//! and none of them hears from a member of today, there is nobody to say
//! that the cluster exists, and they found another. It has another mark:
//! the two never mix, and when they meet, the nodes of the second are told
//! by those that count them as members ([`Founding::stranger`]).

use std::collections::BTreeMap;

use xxhash_rust::xxh3::xxh3_64;

/// What tells one founded cluster from another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Mark(pub u64);

impl Mark {
    /// The mark of a cluster that was begun before there were marks. Its
    /// nodes know of no founding, and take each other for what they are.
    pub const NONE: Self = Self(0);

    /// The mark that follows from the numbers of the founders.
    pub fn of(numbers: &Numbers) -> Self {
        let mut bytes = Vec::with_capacity(16 * numbers.0.len());
        for (node, number) in &numbers.0 {
            bytes.extend_from_slice(&node.to_le_bytes());
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        Self(xxh3_64(&bytes).max(1))
    }
}

impl std::fmt::Display for Mark {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// The founders with the number of each, in ascending order of the nodes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Numbers(Vec<(u64, u64)>);

impl Numbers {
    /// The numbers of these nodes. `None` if a node is named twice or is
    /// 0, or a number is 0.
    pub fn new(mut numbers: Vec<(u64, u64)>) -> Option<Self> {
        numbers.sort_unstable();
        let valid = numbers
            .iter()
            .all(|(node, number)| *node != 0 && *number != 0)
            && numbers.windows(2).all(|two| two[0].0 != two[1].0);
        valid.then_some(Self(numbers))
    }

    /// The number of `node`.
    pub fn get(&self, node: u64) -> Option<u64> {
        let at = self.0.binary_search_by_key(&node, |(node, _)| *node).ok()?;
        Some(self.0[at].1)
    }

    /// The nodes with their numbers.
    pub fn iter(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.0.iter().copied()
    }

    /// The nodes, in ascending order.
    pub fn nodes(&self) -> Vec<u64> {
        self.0.iter().map(|(node, _)| *node).collect()
    }

    /// Whether these are the numbers of exactly the nodes `founders`, in
    /// ascending order.
    fn are_of(&self, founders: &[u64]) -> bool {
        self.0.iter().map(|(node, _)| node).eq(founders)
    }
}

/// How far a node has come.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Stage {
    /// The node was started to join a cluster and has not been told its
    /// mark.
    Joining,
    /// The node is a founder and has written down its number.
    Alone,
    /// It has written down the numbers of all founders.
    Prepared(Numbers),
    /// The cluster is founded. The numbers are not known where the mark is
    /// [`Mark::NONE`].
    Founded {
        /// The mark of the cluster.
        mark: Mark,
        /// The numbers it was founded with.
        numbers: Option<Numbers>,
    },
}

/// What a node has on its disk of the founding.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Record {
    /// The number of the node; 0 if it is not one of the founders, or the
    /// cluster was begun before there were numbers.
    pub number: u64,
    /// How far the node has come.
    pub stage: Stage,
}

impl Record {
    /// What a founder writes at its first start. `number` is random. The
    /// only founder of its cluster has nobody to wait for.
    pub fn founder(node: u64, founders: &[u64], number: u64) -> Self {
        let number = number.max(1);
        let stage = match founders == [node] {
            true => founded(Numbers(vec![(node, number)])),
            false => Stage::Alone,
        };
        Self { number, stage }
    }

    /// What a node writes at its first start that joins a cluster.
    pub fn joining() -> Self {
        Self {
            number: 0,
            stage: Stage::Joining,
        }
    }

    /// That of a node of a cluster that was begun before there were marks.
    pub fn unmarked() -> Self {
        Self {
            number: 0,
            stage: Stage::Founded {
                mark: Mark::NONE,
                numbers: None,
            },
        }
    }

    /// Appends the record to `out`: the number (8 bytes, little-endian
    /// like the rest), the stage (1: 0 joining, 1 alone, 2 prepared, 3
    /// founded), the mark (8; 0 before the stage is founded), and the
    /// numbers the stage has: how many (4), then the node (8) and the
    /// number (8) of each.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let (stage, mark, numbers) = match &self.stage {
            Stage::Joining => (0, 0, None),
            Stage::Alone => (1, 0, None),
            Stage::Prepared(numbers) => (2, 0, Some(numbers)),
            Stage::Founded { mark, numbers } => (3, mark.0, numbers.as_ref()),
        };
        out.extend_from_slice(&self.number.to_le_bytes());
        out.push(stage);
        out.extend_from_slice(&mark.to_le_bytes());
        let numbers = numbers.map_or(&[][..], |numbers| &numbers.0);
        out.extend_from_slice(&(numbers.len() as u32).to_le_bytes());
        for (node, number) in numbers {
            out.extend_from_slice(&node.to_le_bytes());
            out.extend_from_slice(&number.to_le_bytes());
        }
    }

    /// Reads a record at the start of `bytes` and returns it with what
    /// follows it; `None` if there is none, or one that no node writes.
    pub fn decode(bytes: &[u8]) -> Option<(Self, &[u8])> {
        let (number, rest) = take_u64(bytes)?;
        let (&stage, rest) = rest.split_first()?;
        let (mark, rest) = take_u64(rest)?;
        let (count, mut rest) = take_count(rest)?;
        let mut numbers = Vec::new();
        for _ in 0..count {
            let (node, after) = take_u64(rest)?;
            let (number, after) = take_u64(after)?;
            numbers.push((node, number));
            rest = after;
        }
        let sorted = numbers.windows(2).all(|two| two[0].0 < two[1].0);
        let numbers = Numbers::new(numbers).filter(|_| sorted)?;
        let none = numbers.0.is_empty();
        let stage = match stage {
            0 if none && mark == 0 && number == 0 => Stage::Joining,
            1 if none && mark == 0 && number != 0 => Stage::Alone,
            2 if !none && mark == 0 && number != 0 => Stage::Prepared(numbers),
            3 if none || Mark::of(&numbers) == Mark(mark) => Stage::Founded {
                mark: Mark(mark),
                numbers: (!none).then_some(numbers),
            },
            _ => return None,
        };
        Some((Self { number, stage }, rest))
    }

    /// The mark of the cluster, once it is founded.
    pub fn mark(&self) -> Option<Mark> {
        match &self.stage {
            Stage::Founded { mark, .. } => Some(*mark),
            _ => None,
        }
    }
}

impl Record {
    /// Whether this is the record of node `node` and says that the node
    /// has founded its cluster and kept its disk since.
    pub fn founder_of(&self, node: u64) -> bool {
        match &self.stage {
            Stage::Founded {
                numbers: Some(numbers),
                ..
            } => numbers.get(node) == Some(self.number),
            _ => false,
        }
    }
}

fn founded(numbers: Numbers) -> Stage {
    Stage::Founded {
        mark: Mark::of(&numbers),
        numbers: Some(numbers),
    }
}

/// What a node tells the others: what it has on its disk, and between
/// whom it takes the cluster to be founded.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Says {
    /// The nodes that found the cluster as the sender was started or, once
    /// the cluster is founded, those that have founded it, in ascending
    /// order; none if the sender does not know.
    pub founders: Vec<u64>,
    /// What the sender has on its disk.
    pub record: Record,
}

impl Says {
    /// What a node says that has `record` and was not started to found
    /// anything.
    pub fn of(record: Record) -> Self {
        Self {
            founders: Vec::new(),
            record,
        }
    }

    /// Appends this to `out`: the number of founders (4 bytes,
    /// little-endian), each of them (8), then the record
    /// ([`Record::encode`]).
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.founders.len() as u32).to_le_bytes());
        for node in &self.founders {
            out.extend_from_slice(&node.to_le_bytes());
        }
        self.record.encode(out);
    }

    /// Reads what [`encode`](Self::encode) wrote, and nothing behind it.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (count, mut rest) = take_count(bytes)?;
        let mut founders = Vec::new();
        for _ in 0..count {
            let (node, after) = take_u64(rest)?;
            founders.push(node);
            rest = after;
        }
        let (record, rest) = Record::decode(rest)?;
        let sorted = founders.windows(2).all(|two| two[0] < two[1]);
        (sorted && rest.is_empty()).then_some(Self { founders, record })
    }
}

fn take_u64(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let (value, rest) = bytes.split_first_chunk::<8>()?;
    Some((u64::from_le_bytes(*value), rest))
}

fn take_count(bytes: &[u8]) -> Option<(u32, &[u8])> {
    let (value, rest) = bytes.split_first_chunk::<4>()?;
    Some((u32::from_le_bytes(*value), rest))
}

/// Why a node cannot go on with a founding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FoundingError {
    /// The cluster is founded, with other nodes than this one was started
    /// with.
    OtherFounders {
        /// The node that says so.
        node: u64,
        /// The founders of the cluster.
        theirs: Vec<u64>,
        /// Those this node was started with.
        ours: Vec<u64>,
    },
}

impl std::fmt::Display for FoundingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OtherFounders { node, theirs, ours } => write!(
                f,
                "node {node} is of a cluster that was founded by the nodes {theirs:?}, and this \
                 node was started to found one with the nodes {ours:?}"
            ),
        }
    }
}

impl std::error::Error for FoundingError {}

/// The part of one node in the founding of its cluster; see the
/// [module](self).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Founding {
    node: u64,
    /// The founders, this node among them, in ascending order; none on a
    /// node that joins.
    founders: Vec<u64>,
    /// What is on the disk.
    record: Record,
    /// What was given out to be written and is not reported as written.
    writing: Option<Record>,
    /// What the other founders said last, over a connection that is open,
    /// with the order of the question it answers.
    heard: BTreeMap<u64, (u64, Says)>,
    /// The order of the newest question each node has answered.
    newest: BTreeMap<u64, u64>,
    /// What a node has written down that counts this one, which joins, as
    /// a member.
    joined: Option<Stage>,
    /// See [`unsure`](Self::unsure), and the same for what was given out to
    /// be written.
    unsure: bool,
    unsure_next: bool,
}

impl Founding {
    /// The part of node `node` whose disk holds `record`. `founders` are
    /// the nodes that found the cluster; none for a node that joins.
    pub fn new(node: u64, founders: &[u64], record: Record) -> Self {
        let mut founders = founders.to_vec();
        founders.sort_unstable();
        founders.dedup();
        Self {
            node,
            founders,
            record,
            writing: None,
            heard: BTreeMap::new(),
            newest: BTreeMap::new(),
            joined: None,
            unsure: false,
            unsure_next: false,
        }
    }

    /// What is on the disk.
    pub fn record(&self) -> &Record {
        &self.record
    }

    /// The mark of the cluster, once this node has it on its disk.
    pub fn mark(&self) -> Option<Mark> {
        self.record.mark()
    }

    /// Whether the node is founded and has kept its disk since: it is an
    /// ordinary member. One that is founded and is not has come back
    /// empty, or has joined.
    pub fn founder(&self) -> bool {
        self.record.founder_of(self.node)
    }

    /// Whether the node was started to join a cluster.
    pub fn joins(&self) -> bool {
        self.founders.is_empty()
    }

    /// The cluster is founded, and the node that said so could not say with
    /// which nodes. So nothing says that the nodes this one was started
    /// with are the founders: they are not the members the cluster began
    /// with. The owner writes that down together with the record
    /// ([`to_record`](Self::to_record)), and starts the node without
    /// founders from then on.
    pub fn unsure(&self) -> bool {
        self.unsure
    }

    /// As [`unsure`](Self::unsure), for what [`to_record`](Self::to_record)
    /// gave out last.
    pub fn unsure_next(&self) -> bool {
        self.unsure_next
    }

    /// What to tell every other node, on every connection and again when
    /// it changes. The founders are those of the cluster once it is
    /// founded, as far as this node knows them.
    pub fn says(&self) -> Says {
        let founders = match &self.record.stage {
            Stage::Founded {
                numbers: Some(numbers),
                ..
            } => numbers.nodes(),
            _ if self.unsure => Vec::new(),
            _ => self.founders.clone(),
        };
        Says {
            founders,
            record: self.record.clone(),
        }
    }

    /// Another node says something, in answer to what this node asked on
    /// the same connection. `order` is the place of the question among those
    /// this node asked, on any connection. An answer to an older question
    /// than one that the node has answered may be of a process before the one
    /// that is there now, and does not count.
    pub fn hear(&mut self, from: u64, order: u64, says: Says) -> Result<(), FoundingError> {
        let founded = self.record.mark().is_some();
        if self.founders.is_empty() || (founded && !self.unsure) || from == self.node {
            return Ok(());
        }
        // Who has founded a cluster never changes: that counts whenever it
        // was said.
        if says.record.mark().is_some()
            && says.founders != self.founders
            && !says.founders.is_empty()
        {
            return Err(FoundingError::OtherFounders {
                node: from,
                theirs: says.founders,
                ours: self.founders.clone(),
            });
        }
        let newest = self.newest.entry(from).or_default();
        if !founded && order >= *newest {
            *newest = order;
            self.heard.insert(from, (order, says));
        }
        Ok(())
    }

    /// The connection to a node with the question of this order is gone.
    pub fn lost(&mut self, from: u64, order: u64) {
        if self.heard.get(&from).is_some_and(|(at, _)| *at == order) {
            self.heard.remove(&from);
        }
    }

    /// A node of a founded cluster that has written down `stage` counts
    /// this node as a member of it. That is how a node that joins learns
    /// whose member it is, and with which nodes the cluster was founded.
    pub fn counted_by(&mut self, stage: Stage) {
        if matches!(stage, Stage::Founded { .. }) {
            self.joined.get_or_insert(stage);
        }
    }

    /// Whether a node that has `theirs` is of another cluster than this
    /// one.
    pub fn stranger(&self, theirs: Mark) -> bool {
        self.mark().is_some_and(|ours| ours != theirs)
    }

    /// What to write to the disk now, if anything. It is given out once;
    /// the owner calls [`recorded`](Self::recorded) when it is there.
    pub fn to_record(&mut self) -> Option<Record> {
        if self.writing.is_some() {
            return None;
        }
        let stage = self.next()?;
        // One with the numbers of the founders was compared with them.
        let named =
            |(_, says): &(u64, Says)| says.record.stage == stage && !says.founders.is_empty();
        self.unsure_next = matches!(stage, Stage::Founded { numbers: None, .. })
            && !self.founders.is_empty()
            && !self.heard.values().any(named);
        self.writing = Some(Record {
            number: self.record.number,
            stage,
        });
        self.writing.clone()
    }

    /// What [`to_record`](Self::to_record) gave out last is on the disk.
    pub fn recorded(&mut self) {
        if let Some(written) = self.writing.take() {
            self.record = written;
            self.unsure = self.unsure_next;
        }
        if self.record.mark().is_some() {
            self.heard.clear();
        }
    }

    /// The step the node can take with what it has heard.
    fn next(&self) -> Option<Stage> {
        let written = match &self.record.stage {
            Stage::Founded { .. } => return None,
            Stage::Joining => {
                return self.joined.clone();
            }
            Stage::Alone => None,
            Stage::Prepared(numbers) => Some(numbers),
        };
        let heard = self.heard.values().map(|(_, says)| says);
        for says in heard.clone() {
            if let founded @ Stage::Founded { .. } = &says.record.stage {
                return Some(founded.clone());
            }
        }
        let mut numbers = vec![(self.node, self.record.number)];
        let mut same = true;
        for founder in self.founders.iter().filter(|node| **node != self.node) {
            let (_, says) = self.heard.get(founder)?;
            if says.founders != self.founders {
                return None;
            }
            numbers.push((*founder, says.record.number));
            same &=
                matches!(&says.record.stage, Stage::Prepared(theirs) if Some(theirs) == written);
        }
        let numbers = Numbers::new(numbers)?;
        debug_assert!(numbers.are_of(&self.founders));
        if written != Some(&numbers) {
            return Some(Stage::Prepared(numbers));
        }
        same.then(|| founded(numbers))
    }

    /// The number `node` was heard with last, over a connection that is open.
    #[cfg(test)]
    pub(crate) fn number_of(&self, node: u64) -> Option<u64> {
        let (_, says) = self.heard.get(&node)?;
        Some(says.record.number)
    }

    /// The founders this node has not heard from over a connection that is
    /// open: those the founding waits for. None once the node is founded.
    pub fn waits_for(&self) -> Vec<u64> {
        if self.mark().is_some() {
            return Vec::new();
        }
        let missing = |node: &&u64| **node != self.node && !self.heard.contains_key(node);
        self.founders.iter().filter(missing).copied().collect()
    }

    /// The founders that were started with other founders than this node,
    /// with theirs. With such a node nothing is founded.
    pub fn differ(&self) -> Vec<(u64, Vec<u64>)> {
        let heard = self.heard.iter();
        heard
            .filter(|(_, (_, says))| says.founders != self.founders)
            .map(|(node, (_, says))| (*node, says.founders.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests;
