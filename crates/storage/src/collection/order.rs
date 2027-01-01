//! The order of a split sorted set.
//!
//! The entries of a sorted set are in chunks like those of a hash, where the
//! score of a member is found, and once more, sorted by score and member, in
//! chunks of their own, the *leaves*. This is what says which leaf has the
//! entry with a given number in that order, and where a score is: a B+ tree
//! over the leaves that counts the entries below each of its nodes. It is
//! kept outside the log, 16 bytes for each leaf and little more for the nodes
//! above.
//!
//! A leaf is addressed by the number of any entry in it. None is without
//! entries, so there is one for each number.

use super::table::{ChunkTable, RELEASED};
use crate::log::{ALLOC_OVERHEAD, ItemRef};

/// The most leaves or nodes below one node.
const FANOUT: usize = 32;

/// The numbers of the leaves among the chunks of a collection begin here. A
/// sorted set of so many other chunks would take a terabyte.
pub(super) const FIRST_LEAF: usize = 1 << 31;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Leaf {
    /// The number of its chunk, without [`FIRST_LEAF`].
    pub(super) number: u32,
    /// How many entries it has.
    pub(super) count: u32,
    /// The score of the first.
    pub(super) score: f64,
}

/// What a node has below it: a leaf or another node.
trait Below {
    /// How many entries there are.
    fn entries(&self) -> usize;
    /// The first leaf.
    fn first(&self) -> Leaf;
}

impl Below for Leaf {
    fn entries(&self) -> usize {
        self.count as usize
    }

    fn first(&self) -> Leaf {
        *self
    }
}

enum Node {
    Leaves(Vec<Leaf>),
    Nodes(Vec<Branch>),
}

struct Branch {
    entries: usize,
    first: Leaf,
    node: Node,
}

impl Below for Branch {
    fn entries(&self) -> usize {
        self.entries
    }

    fn first(&self) -> Leaf {
        self.first
    }
}

/// The one of `below` that has entry `rank`, which becomes the number of the
/// entry in there.
fn with_rank(below: &[impl Below], rank: &mut usize) -> usize {
    for (at, one) in below.iter().enumerate() {
        if *rank < one.entries() {
            return at;
        }
        *rank -= one.entries();
    }
    unreachable!("there are not so many entries")
}

impl Node {
    fn len(&self) -> usize {
        match self {
            Self::Leaves(leaves) => leaves.len(),
            Self::Nodes(nodes) => nodes.len(),
        }
    }

    fn entries(&self) -> usize {
        match self {
            Self::Leaves(leaves) => leaves.iter().map(Below::entries).sum(),
            Self::Nodes(nodes) => nodes.iter().map(Below::entries).sum(),
        }
    }

    /// Divides a node, which is not empty, into ones that are not too large.
    fn divide(self) -> Vec<Branch> {
        let pieces = self.len().div_ceil(FANOUT);
        let size = self.len().div_ceil(pieces);
        let mut divided = Vec::with_capacity(pieces);
        match self {
            Self::Leaves(leaves) => {
                let pieces = leaves.chunks(size);
                divided.extend(pieces.map(|piece| Branch::new(Self::Leaves(piece.to_vec()))));
            }
            Self::Nodes(nodes) => {
                let mut nodes = nodes.into_iter();
                for _ in 0..pieces {
                    let piece = nodes.by_ref().take(size).collect();
                    divided.push(Branch::new(Self::Nodes(piece)));
                }
            }
        }
        divided
    }

    /// Takes over what `other`, the next node on the same level, has below it.
    fn join(&mut self, other: Self) {
        match (self, other) {
            (Self::Leaves(leaves), Self::Leaves(more)) => leaves.extend(more),
            (Self::Nodes(nodes), Self::Nodes(more)) => nodes.extend(more),
            _ => unreachable!("the nodes are on different levels"),
        }
    }

    /// Puts `new` in the place of the leaf with entry `rank`. The node may be
    /// too large or empty then.
    fn replace(&mut self, mut rank: usize, new: &[Leaf]) {
        let nodes = match self {
            Self::Leaves(leaves) => {
                if leaves.is_empty() {
                    leaves.extend_from_slice(new);
                } else {
                    let at = with_rank(leaves, &mut rank);
                    leaves.splice(at..=at, new.iter().copied());
                }
                return;
            }
            Self::Nodes(nodes) => nodes,
        };
        let at = with_rank(nodes, &mut rank);
        nodes[at].node.replace(rank, new);
        match nodes[at].node.len() {
            0 => {
                nodes.remove(at);
            }
            1..=FANOUT => {
                nodes[at].refresh();
                // Nodes that have become small are joined, with room for
                // more, so that the next change does not divide them again.
                for left in [Some(at), at.checked_sub(1)].into_iter().flatten() {
                    if nodes[at].node.len() < FANOUT / 4
                        && let Some(right) = nodes.get(left + 1)
                        && nodes[left].node.len() + right.node.len() <= FANOUT / 4 * 3
                    {
                        let right = nodes.remove(left + 1);
                        nodes[left].node.join(right.node);
                        nodes[left].refresh();
                        break;
                    }
                }
            }
            _ => {
                let divided = nodes.remove(at).node.divide();
                nodes.splice(at..at, divided);
            }
        }
    }
}

impl Branch {
    fn new(node: Node) -> Self {
        let first = match &node {
            Node::Leaves(leaves) => leaves[0],
            Node::Nodes(nodes) => nodes[0].first,
        };
        Self {
            entries: node.entries(),
            first,
            node,
        }
    }

    /// Brings what it says about its node up to date.
    fn refresh(&mut self) {
        let node = std::mem::replace(&mut self.node, Node::Leaves(Vec::new()));
        *self = Self::new(node);
    }
}

pub(crate) struct Order {
    root: Node,
    len: usize,
    /// The chunks of the leaves by number.
    chunks: ChunkTable,
    /// The numbers below the length of that table that are not used.
    vacant: Vec<u32>,
    /// How many chunks the other table had, and how long this one was, when
    /// the record of the key was written to a snapshot.
    pub(super) recorded: (usize, usize),
}

impl Default for Order {
    fn default() -> Self {
        Self {
            root: Node::Leaves(Vec::new()),
            len: 0,
            chunks: ChunkTable::default(),
            vacant: Vec::new(),
            recorded: (0, 0),
        }
    }
}

impl Order {
    /// How many entries there are.
    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// The leaf with entry `rank`, and the number of its first entry.
    pub(super) fn leaf(&self, rank: usize) -> (Leaf, usize) {
        let (mut node, mut left) = (&self.root, rank);
        loop {
            match node {
                Node::Leaves(leaves) => {
                    let leaf = leaves[with_rank(leaves, &mut left)];
                    return (leaf, rank - left);
                }
                Node::Nodes(nodes) => node = &nodes[with_rank(nodes, &mut left)].node,
            }
        }
    }

    /// The number of the first entry of the last leaf for which `is_before`
    /// says so, or of the first leaf if it does for none. It must not do so
    /// for a leaf behind one for which it does not.
    pub(super) fn seek(&self, mut is_before: impl FnMut(Leaf) -> bool) -> usize {
        fn last(below: &[impl Below], is_before: &mut impl FnMut(Leaf) -> bool) -> (usize, usize) {
            let at = below.partition_point(|one| is_before(one.first()));
            let at = at.saturating_sub(1);
            (at, below[..at].iter().map(Below::entries).sum())
        }
        let (mut node, mut rank) = (&self.root, 0);
        loop {
            match node {
                Node::Leaves(leaves) => return rank + last(leaves, &mut is_before).1,
                Node::Nodes(nodes) => {
                    let (at, entries) = last(nodes, &mut is_before);
                    rank += entries;
                    node = &nodes[at].node;
                }
            }
        }
    }

    /// Puts `new` in the place of the leaf with entry `rank`, or into an
    /// empty tree. None of them is without entries.
    pub(super) fn replace(&mut self, rank: usize, new: &[Leaf]) {
        debug_assert!(new.iter().all(|leaf| leaf.count > 0));
        self.root.replace(rank, new);
        while self.root.len() > FANOUT {
            let root = std::mem::replace(&mut self.root, Node::Leaves(Vec::new()));
            self.root = Node::Nodes(root.divide());
        }
        while let Node::Nodes(nodes) = &mut self.root
            && nodes.len() <= 1
        {
            self.root = match nodes.pop() {
                Some(only) => only.node,
                None => Node::Leaves(Vec::new()),
            };
        }
        self.len = self.root.entries();
    }

    /// How many leaves there are, or have come so far.
    pub(super) fn leaves(&self) -> usize {
        self.chunks.len() - self.vacant.len()
    }

    /// The numbers are below this.
    pub(super) fn end(&self) -> usize {
        self.chunks.len()
    }

    /// The numbers the next leaves get from [`add`](Self::add).
    pub(super) fn next_numbers(&self) -> impl Iterator<Item = usize> + '_ {
        let vacant = self.vacant.iter().rev().map(|&number| number as usize);
        vacant.chain(self.chunks.len()..)
    }

    /// Takes over the chunk of a leaf and returns the number for it.
    pub(super) fn add(&mut self, item: ItemRef) -> usize {
        match self.vacant.pop() {
            Some(number) => {
                *self.chunks.slot(number as usize) = item;
                number as usize
            }
            None => {
                self.chunks.push(item);
                self.chunks.len() - 1
            }
        }
    }

    /// The chunk of a leaf is gone.
    pub(super) fn free(&mut self, number: usize) {
        *self.chunks.slot(number) = RELEASED;
        self.vacant.push(number as u32);
        if self.leaves() == 0 {
            self.chunks = ChunkTable::default();
            self.vacant = Vec::new();
        }
    }

    /// The chunk of leaf `number`, or [`RELEASED`]; `None` if it never had
    /// one.
    pub(super) fn item(&self, number: usize) -> Option<ItemRef> {
        (number < self.chunks.len()).then(|| self.chunks.get(number))
    }

    pub(super) fn set_item(&mut self, number: usize, item: ItemRef) {
        *self.chunks.slot(number) = item;
    }

    /// Forgets the leaf with the highest number, when all go.
    pub(super) fn pop(&mut self) {
        self.chunks.pop();
    }

    /// Bytes held on the heap.
    pub(super) fn memory_bytes(&self) -> usize {
        // The nodes are about half full at least.
        size_of::<Self>()
            + ALLOC_OVERHEAD
            + 2 * self.chunks.len() * size_of::<Leaf>()
            + self.chunks.memory_bytes()
            + self.vacant.capacity() * size_of::<u32>()
    }
}

#[cfg(test)]
impl Order {
    /// The leaves in order. Checks the tree.
    pub(super) fn check(&self) -> Vec<Leaf> {
        fn collect(node: &Node, leaves: &mut Vec<Leaf>) -> usize {
            assert!(node.len() <= FANOUT);
            match node {
                Node::Leaves(more) => {
                    leaves.extend(more);
                    0
                }
                Node::Nodes(nodes) => {
                    let depths = nodes.iter().map(|branch| {
                        assert_eq!(branch.entries, branch.node.entries());
                        let from = leaves.len();
                        let depth = collect(&branch.node, leaves);
                        assert_eq!(branch.first, leaves[from]);
                        depth
                    });
                    let depths: Vec<usize> = depths.collect();
                    assert!(depths.iter().all(|&depth| depth == depths[0]));
                    depths[0] + 1
                }
            }
        }
        let mut leaves = Vec::new();
        collect(&self.root, &mut leaves);
        assert_eq!(self.len, leaves.iter().map(Below::entries).sum::<usize>());
        leaves
    }

    /// How many leaves the nodes have room for.
    fn room(&self) -> usize {
        fn room(node: &Node) -> usize {
            match node {
                Node::Leaves(leaves) => leaves.capacity(),
                Node::Nodes(nodes) => nodes.iter().map(|branch| room(&branch.node)).sum(),
            }
        }
        room(&self.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_tests::Rng;

    /// Random changes, against a vector of the leaves.
    #[test]
    fn the_tree_holds_what_a_vector_would() {
        for seed in 0..if cfg!(miri) { 2 } else { 10 } {
            let mut rng = Rng(seed);
            let mut order = Order::default();
            let mut model: Vec<Leaf> = Vec::new();
            for step in 0..if cfg!(miri) { 60 } else { 3_000 } {
                // It grows first and shrinks at last.
                let growing = step % 1_500 < 900;
                let new: Vec<Leaf> = (0..match rng.below(20) {
                    0 => rng.below(if cfg!(miri) { 50 } else { 200 }),
                    _ if growing => 1 + rng.below(3),
                    _ => rng.below(4) / 2,
                })
                    .map(|_| Leaf {
                        number: rng.next() as u32,
                        count: 1 + rng.below(5) as u32,
                        score: 0.0,
                    })
                    .collect();
                let at = rng.below(model.len() as u64 + 1) as usize;
                let at = at.min(model.len().saturating_sub(1));
                let start: usize = model[..at].iter().map(Below::entries).sum();
                let within = model.get(at).map_or(1, |leaf| u64::from(leaf.count));
                let rank = start + rng.below(within) as usize;
                if let Some(&leaf) = model.get(at) {
                    assert_eq!(order.leaf(rank), (leaf, start));
                }
                order.replace(rank, &new);
                model.splice(at..(at + 1).min(model.len()), new);
                if step % 25 == 0 || cfg!(miri) {
                    assert_eq!(order.check(), model, "seed {seed}, step {step}");
                    assert!(order.room() <= 64 + 9 * model.len());
                }
            }
            while order.len() > 0 {
                order.replace(rng.below(order.len() as u64) as usize, &[]);
            }
            assert_eq!(order.check(), []);
        }
    }

    #[test]
    fn a_score_is_found_by_the_first_ones_of_the_leaves() {
        let mut order = Order::default();
        assert_eq!(order.seek(|_| true), 0);
        // Leaves of two entries, which begin at 0, 10, 20 and so on.
        let n = 2_000;
        let leaves: Vec<Leaf> = (0..n)
            .map(|number| Leaf {
                number,
                count: 2,
                score: f64::from(number * 10),
            })
            .collect();
        order.replace(0, &leaves);
        order.check();
        for (score, number) in [(-1, 0), (0, 0), (9, 0), (10, 1), (15, 1), (15_001, 1_500)] {
            let rank = order.seek(|leaf| leaf.score <= f64::from(score));
            assert_eq!(rank, 2 * number, "{score}");
            assert_eq!(order.leaf(rank + 1), (leaves[number], rank));
        }
        assert_eq!(order.seek(|_| true), 2 * n as usize - 2);
    }

    #[test]
    fn numbers_are_used_again() {
        let item = |raw| ItemRef::from_raw(raw);
        let mut order = Order::default();
        for number in 0..5 {
            assert_eq!(order.add(item(number as u64)), number);
        }
        order.free(1);
        order.free(3);
        assert_eq!((order.leaves(), order.end()), (3, 5));
        assert_eq!(order.item(3), Some(RELEASED));
        let next: Vec<usize> = order.next_numbers().take(4).collect();
        assert_eq!(next, [3, 1, 5, 6]);
        for number in next {
            assert_eq!(order.add(item(9)), number);
        }
        for number in 0..7 {
            order.free(number);
        }
        assert_eq!((order.leaves(), order.end()), (0, 0));
    }
}
