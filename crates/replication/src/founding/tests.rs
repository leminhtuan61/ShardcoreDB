use std::collections::HashSet;
use std::hash::Hash;
use std::sync::Mutex;

use super::*;

// ---- every state ----
//
// The founders with their disks and what each has heard as one value, and
// every step that can be taken from it. A walk through all values that can
// be reached checks each of them.
//
// A node says what is on its disk and nothing else. So everything that a
// node has said or may have said is the row of what was on its disk, one
// record after the other, over crashes and lost disks. A message that is
// late is a record of the past, one that is lost is a record nobody hears,
// and one that is repeated changes nothing. How old a record can be that
// still arrives is what the echo and the order of the connections are for:
//
// * nothing from before the start of the process that hears it: it answers
//   what that process asked;
// * nothing older than what was heard from the same node before.
//
// Two founders are walked in every run of the tests. Three are for release
// builds, here with one node that loses its disk twice:
//
//   FOUNDING_LOSSES=2 FOUNDING_EACH=2 cargo test --release \
//     -p shardcoredb-replication three_founders_found -- --ignored --nocapture

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Place {
    /// What was on the disk, the last record being what is there now. The
    /// beginning is left out once nobody can hear it any more.
    row: Vec<Record>,
    /// The disk is empty: it was never used, or was lost.
    empty: bool,
    up: Option<Founding>,
    /// For every node, the first record of its row that can still be heard.
    from: Vec<usize>,
    /// How often its disk was lost.
    lost: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct State {
    places: Vec<Place>,
    /// For every mark that was ever on a disk: the nodes it was on.
    marks: Vec<(Mark, u8)>,
}

/// What the walk leaves out of the protocol, to see that the checks find it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Without {
    Nothing,
    /// The step in which everybody has written the list down.
    Prepared,
    /// The way back to a list that somebody was founded with.
    Return,
}

struct Walk {
    /// How many disks are lost, at most, how often one node loses its own,
    /// and how many nodes do: the first ones, since the nodes are alike.
    losses: u8,
    each: u8,
    losers: usize,
    without: Without,
}

impl State {
    fn new(nodes: usize) -> Self {
        let place = Place {
            row: Vec::new(),
            empty: true,
            up: None,
            from: vec![0; nodes],
            lost: 0,
        };
        Self {
            places: vec![place; nodes],
            marks: Vec::new(),
        }
    }

    fn start(&mut self, node: usize) {
        let id = node as u64 + 1;
        let founders: Vec<u64> = (1..=self.places.len() as u64).collect();
        let place = &mut self.places[node];
        if place.empty {
            let number = id * 10 + u64::from(place.lost);
            place.row.push(Record::founder(id, &founders, number));
            place.empty = false;
        }
        let record = place.row.last().expect("written").clone();
        place.up = Some(Founding::new(id, &founders, record));
        // Whoever answers is what the other is now, or becomes later.
        let from = self.places.iter().map(Place::said).collect();
        self.places[node].from = from;
    }

    fn crash(&mut self, node: usize) {
        let from = self.places.iter().map(|place| place.row.len()).collect();
        let place = &mut self.places[node];
        place.up = None;
        place.from = from;
    }

    fn hear(&mut self, node: usize, other: usize, at: usize, without: Without) {
        let says = Says {
            founders: (1..=self.places.len() as u64).collect(),
            record: self.places[other].row[at].clone(),
        };
        let place = &mut self.places[node];
        place.from[other] = at;
        let hears = place.up.as_mut().expect("up");
        if without == Without::Return
            && let Stage::Prepared(numbers) = &hears.record.stage
            && says
                .record
                .mark()
                .is_some_and(|mark| mark != Mark::of(numbers))
        {
            return;
        }
        hears
            .hear(other as u64 + 1, 1, says)
            .expect("the same founders");
    }

    fn write(&mut self, node: usize, without: Without) -> bool {
        let place = &mut self.places[node];
        let Some(founding) = &mut place.up else {
            return false;
        };
        let Some(mut record) = founding.to_record() else {
            return false;
        };
        if without == Without::Prepared
            && let Stage::Prepared(numbers) = &record.stage
        {
            record.stage = founded(numbers.clone());
            founding.writing = Some(record.clone());
        }
        founding.recorded();
        place.row.push(record.clone());
        if let Some(mark) = record.mark() {
            match self.marks.iter_mut().find(|(known, _)| *known == mark) {
                Some((_, nodes)) => *nodes |= 1 << node,
                None => self.marks.push((mark, 1 << node)),
            }
            self.marks.sort_unstable();
        }
        true
    }

    /// Leaves out what nobody can hear any more.
    fn trimmed(mut self) -> Self {
        for other in 0..self.places.len() {
            let heard = |(node, place): (usize, &Place)| {
                (node != other && place.up.is_some()).then(|| place.from[other])
            };
            let first = self.places.iter().enumerate().filter_map(heard).min();
            let row = &mut self.places[other].row;
            let last = row.len().saturating_sub(1);
            let gone = first.unwrap_or(last).min(last);
            row.drain(..gone);
            let len = row.len();
            for place in &mut self.places {
                let from = &mut place.from[other];
                *from = match place.up {
                    Some(_) => *from - gone.min(*from),
                    None => len,
                };
            }
        }
        for (node, place) in self.places.iter_mut().enumerate() {
            place.from[node] = 0;
        }
        self
    }

    /// Every state one step away.
    fn steps(&self, walk: &Walk, out: &mut Vec<State>) {
        let nodes = self.places.len();
        let mut step = |change: &mut dyn FnMut(&mut State) -> bool| {
            let mut next = self.clone();
            if change(&mut next) {
                out.push(next.trimmed());
            }
        };
        let losses: u8 = self.places.iter().map(|place| place.lost).sum();
        for (node, place) in self.places.iter().enumerate() {
            let Some(up) = &place.up else {
                step(&mut |next| {
                    next.start(node);
                    true
                });
                let may = node < walk.losers && place.lost < walk.each && losses < walk.losses;
                if may && !place.empty {
                    step(&mut |next| {
                        next.places[node].empty = true;
                        next.places[node].lost += 1;
                        true
                    });
                }
                continue;
            };
            step(&mut |next| {
                next.crash(node);
                true
            });
            step(&mut |next| next.write(node, walk.without));
            for other in (0..nodes).filter(|other| *other != node) {
                for at in place.from[other]..self.places[other].row.len() {
                    step(&mut |next| {
                        next.hear(node, other, at, walk.without);
                        true
                    });
                }
                // The connection ends, and nothing else does.
                if up.heard.contains_key(&(other as u64 + 1)) {
                    step(&mut |next| {
                        let up = next.places[node].up.as_mut().expect("up");
                        up.lost(other as u64 + 1, 1);
                        true
                    });
                }
            }
        }
    }

    /// Never two marks that each could have answered a write, as long as a
    /// majority of the nodes has kept its disk; and then no founder that
    /// has kept its disk under another mark than the others either.
    fn check(&self) -> Result<(), String> {
        let nodes = self.places.len();
        let lost = self.places.iter().filter(|place| place.lost > 0).count();
        if 2 * (nodes - lost) <= nodes {
            return Ok(());
        }
        let majority = |(_, on): &&(Mark, u8)| 2 * on.count_ones() as usize > nodes;
        if self.marks.iter().filter(majority).count() > 1 {
            return Err(format!("two clusters that answer writes: {self:#?}"));
        }
        let kept = self.places.iter().filter(|place| place.lost == 0);
        let marks: HashSet<Mark> = kept.filter_map(|place| place.row.last()?.mark()).collect();
        if marks.len() > 1 {
            return Err(format!("two founders that kept their disks: {self:#?}"));
        }
        Ok(())
    }

    /// This state once every node is up and has heard the others.
    fn calm(&self, without: Without) -> Self {
        let mut state = self.clone();
        for node in 0..state.places.len() {
            if state.places[node].up.is_none() {
                state.start(node);
            }
        }
        for node in 0..state.places.len() {
            state.hear_all(node, without);
        }
        state.trimmed()
    }

    fn hear_all(&mut self, node: usize, without: Without) {
        for other in (0..self.places.len()).filter(|other| *other != node) {
            let last = self.places[other].row.len() - 1;
            self.hear(node, other, last, without);
        }
    }

    /// From a [`calm`](Self::calm) state, with nothing more going wrong, it
    /// ends: every node is founded, with one mark, and those that have kept
    /// their disks are founders.
    fn ends(&self, without: Without) -> Result<(), String> {
        let mut state = self.clone();
        let mut rounds = 0;
        loop {
            let mut wrote = false;
            for node in 0..state.places.len() {
                state.hear_all(node, without);
                wrote |= state.write(node, without);
            }
            if !wrote {
                break;
            }
            rounds += 1;
            assert!(rounds < 50, "it goes on: {self:#?}");
        }
        let ups = || {
            state
                .places
                .iter()
                .map(|place| place.up.as_ref().expect("up"))
        };
        let marks: HashSet<Option<Mark>> = ups().map(Founding::mark).collect();
        if marks.len() != 1 || marks.contains(&None) {
            return Err(format!("no end from {self:#?}: {state:#?}"));
        }
        let kept = state.places.iter().zip(ups());
        if kept
            .into_iter()
            .any(|(place, up)| place.lost == 0 && !up.founder())
        {
            return Err(format!("a founder that kept its disk is none: {self:#?}"));
        }
        state.check()
    }
}

fn print_of(state: &State) -> u128 {
    let mut one = xxhash_rust::xxh3::Xxh3Default::default();
    state.hash(&mut one);
    one.digest128()
}

/// The states that were seen, in parts that threads lock one by one.
struct Seen(Vec<Mutex<HashSet<u128>>>);

impl Seen {
    fn new() -> Self {
        Self((0..256).map(|_| Mutex::default()).collect())
    }

    /// `true` if it is seen for the first time.
    fn insert(&self, state: &State) -> bool {
        let print = print_of(state);
        self.0[print as usize % 256].lock().unwrap().insert(print)
    }

    fn len(&self) -> usize {
        self.0.iter().map(|part| part.lock().unwrap().len()).sum()
    }
}

/// Goes through every state, one step further from the beginning at a
/// time, and returns how many there are.
fn walk(nodes: usize, walk: &Walk) -> Result<usize, String> {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
    let first = State::new(nodes);
    let (seen, calm) = (Seen::new(), Seen::new());
    seen.insert(&first);
    let mut open = vec![first];
    let mut steps = 0;
    while !open.is_empty() {
        let part = open.len().div_ceil(threads);
        let look = |states: &[State]| {
            let (mut next, mut further) = (Vec::new(), Vec::new());
            for state in states {
                state.check()?;
                let still = state.calm(walk.without);
                if calm.insert(&still) {
                    still.ends(walk.without)?;
                }
                state.steps(walk, &mut next);
                further.extend(next.drain(..).filter(|state| seen.insert(state)));
            }
            Ok::<_, String>(further)
        };
        let found = std::thread::scope(|scope| {
            let parts: Vec<_> = open
                .chunks(part)
                .map(|states| scope.spawn(|| look(states)))
                .collect();
            let joined = parts.into_iter().map(|part| part.join().unwrap());
            joined.collect::<Result<Vec<_>, _>>()
        })?;
        open = found.into_iter().flatten().collect();
        steps += 1;
        if open.len() > 100_000 {
            println!("{steps} steps: {} states, {} open", seen.len(), open.len());
        }
    }
    Ok(seen.len())
}

impl Place {
    /// The place in its row of what the node says now, or, with an empty
    /// disk, of what it will say first.
    fn said(&self) -> usize {
        match self.empty {
            true => self.row.len(),
            false => self.row.len() - 1,
        }
    }
}

fn size(losses: u8, each: u8, losers: usize) -> Walk {
    Walk {
        losses,
        each,
        losers,
        without: Without::Nothing,
    }
}

#[test]
fn two_founders_found_one_cluster_whatever_happens() {
    let states = walk(2, &size(2, 1, 2)).unwrap_or_else(|error| panic!("{error}"));
    println!("{states} states");
}

#[test]
#[ignore = "long: every state of three founders; see the top of this file"]
fn three_founders_found_one_cluster_whatever_happens() {
    let number = |name: &str| std::env::var(name).map_or(1, |n| n.parse::<u8>().unwrap());
    let nodes = std::env::var("FOUNDING_NODES").map_or(3, |n| n.parse().unwrap());
    let size = size(
        number("FOUNDING_LOSSES"),
        number("FOUNDING_EACH"),
        number("FOUNDING_LOSERS").into(),
    );
    let states = walk(nodes, &size).unwrap_or_else(|error| panic!("{error}"));
    println!("{states} states");
}

/// Each step is needed: without it the walk finds a state that is wrong.
/// That the order of the connections is needed as well is shown by
/// `a_number_from_an_older_connection_is_not_taken_for_a_new_one`.
#[test]
#[ignore = "long: every state of three founders; see the top of this file"]
fn every_step_is_needed() {
    for without in [Without::Prepared, Without::Return] {
        let size = Walk {
            without,
            ..size(1, 1, 1)
        };
        // Nodes with two marks, or nodes that wait for each other for good.
        let error = walk(3, &size).expect_err("a step that is not needed");
        assert!(
            error.starts_with("two ") || error.starts_with("no end"),
            "{error}"
        );
    }
}

// ---- single histories ----

const ALL: [u64; 3] = [1, 2, 3];

fn start(node: u64, number: u64) -> Founding {
    Founding::new(node, &ALL, Record::founder(node, &ALL, number))
}

/// Writes down what there is to write, and returns the mark if the node is
/// founded with it.
fn write(node: &mut Founding) -> Option<Mark> {
    if node.to_record().is_some() {
        node.recorded();
    }
    node.mark()
}

/// Everybody tells everybody, until nobody has anything to write.
fn talk(nodes: &mut [&mut Founding], order: u64) {
    loop {
        let said: Vec<(u64, Says)> = nodes.iter().map(|node| (node.node, node.says())).collect();
        let mut wrote = false;
        for node in nodes.iter_mut() {
            for (from, says) in &said {
                node.hear(*from, order, says.clone()).unwrap();
            }
            wrote |= node.to_record().is_some();
            node.recorded();
        }
        if !wrote {
            return;
        }
    }
}

#[test]
fn three_nodes_that_start_together_are_founded_with_one_mark() {
    let (mut a, mut b, mut c) = (start(1, 11), start(2, 22), start(3, 33));
    assert_eq!((a.mark(), a.waits_for()), (None, vec![2, 3]));
    talk(&mut [&mut a, &mut b], 1);
    assert_eq!((a.mark(), a.waits_for()), (None, vec![3]));
    talk(&mut [&mut a, &mut b, &mut c], 1);
    let mark = a.mark().unwrap();
    assert_ne!(mark, Mark::NONE);
    for node in [&a, &b, &c] {
        assert_eq!(node.mark(), Some(mark));
        assert!(node.founder() && node.waits_for().is_empty());
    }
    // Other numbers, another mark.
    let (mut a, mut b, mut c) = (start(1, 11), start(2, 22), start(3, 34));
    talk(&mut [&mut a, &mut b, &mut c], 1);
    assert_ne!(a.mark(), Some(mark));
}

#[test]
fn a_node_alone_is_founded_when_it_starts() {
    let alone = Founding::new(1, &[1], Record::founder(1, &[1], 0));
    assert!(alone.founder() && alone.mark() != Some(Mark::NONE));
}

/// A founder that has lost its disk is told so by any founded node, and by
/// none that is not founded: then the others take its new number.
#[test]
fn a_founder_that_comes_back_empty_takes_the_mark_and_is_no_founder() {
    let (mut a, mut b, mut c) = (start(1, 11), start(2, 22), start(3, 33));
    talk(&mut [&mut a, &mut b], 1);
    b = start(2, 23);
    talk(&mut [&mut a, &mut b, &mut c], 2);
    assert!(a.founder() && b.founder() && c.founder());

    let mut b = start(2, 24);
    b.hear(3, 1, c.says()).unwrap();
    assert_eq!(write(&mut b), a.mark());
    assert!(!b.founder());
    // It says what it is: a node that has not been told yet learns from it.
    let mut again = Founding::new(
        1,
        &ALL,
        Record {
            number: 11,
            stage: Stage::Alone,
        },
    );
    again.hear(2, 1, b.says()).unwrap();
    assert_eq!(write(&mut again), a.mark());
    assert!(again.founder());
}

/// Node 1 loses its disk while the list with its first number is being
/// written down. Node 2 hears the new number first, and then what the old
/// node 1 and node 3 had said before. If it took that for news, it would be
/// founded with the old list and node 3 with the new one.
#[test]
fn a_number_from_an_older_connection_is_not_taken_for_a_new_one() {
    let history = |old: u64| {
        let (mut a1, mut a2) = (start(1, 11), start(1, 12));
        let (mut b, mut c) = (start(2, 22), start(3, 33));
        let hear = |node: &mut Founding, from: &Founding, order| {
            node.hear(from.node, order, from.says()).unwrap();
        };
        // The old list, on nodes 1 and 3.
        for node in [&mut a1, &mut c] {
            for other in [start(1, 11), start(2, 22), start(3, 33)] {
                if other.node != node.node {
                    hear(node, &other, 1);
                }
            }
            assert_eq!(write(node), None);
        }
        let (old_a, old_c) = (a1.clone(), c.clone());
        // The new one, on nodes 2 and 1.
        for node in [&mut b, &mut a2] {
            for other in [start(1, 12), start(2, 22), start(3, 33)] {
                if other.node != node.node {
                    hear(node, &other, 2);
                }
            }
            assert_eq!(write(node), None);
        }
        let new_b = b.clone();
        hear(&mut b, &old_a, old);
        hear(&mut b, &old_c, 2);
        write(&mut b);
        write(&mut b);
        hear(&mut c, &a2, 2);
        hear(&mut c, &new_b, 2);
        write(&mut c);
        write(&mut c);
        (b.mark(), c.mark())
    };
    let (b, c) = history(1);
    assert!(b.is_none() && c.is_some());
    // As if the old connection were the new one.
    let (b, c) = history(3);
    assert!(b.is_some() && c.is_some() && b != c);
}

#[test]
fn a_connection_that_ends_takes_only_what_was_heard_on_it() {
    let mut a = start(1, 11);
    a.hear(2, 1, start(2, 22).says()).unwrap();
    a.hear(2, 2, start(2, 23).says()).unwrap();
    a.lost(2, 1);
    assert_eq!(a.waits_for(), [3]);
    a.lost(2, 2);
    assert_eq!(a.waits_for(), [2, 3]);
}

#[test]
fn nodes_that_were_started_with_other_founders_do_not_found_a_cluster() {
    let mut a = start(1, 11);
    let two = Founding::new(2, &[1, 2], Record::founder(2, &[1, 2], 22));
    a.hear(2, 1, two.says()).unwrap();
    a.hear(3, 1, start(3, 33).says()).unwrap();
    assert_eq!(a.to_record(), None);
    assert_eq!(a.differ(), [(2, vec![1, 2])]);

    let (mut b, mut c) = (start(2, 22), start(3, 33));
    talk(&mut [&mut a, &mut b, &mut c], 2);
    let mut other = Founding::new(4, &[3, 4], Record::founder(4, &[3, 4], 44));
    let error = other.hear(3, 1, c.says()).unwrap_err();
    assert!(error.to_string().contains("[1, 2, 3]"), "{error}");
}

#[test]
fn a_node_that_joins_takes_the_mark_of_the_first_that_counts_it() {
    let (mut a, mut b, mut c) = (start(1, 11), start(2, 22), start(3, 33));
    talk(&mut [&mut a, &mut b, &mut c], 1);
    let mut joins = Founding::new(4, &[], Record::joining());
    joins.hear(1, 1, a.says()).unwrap();
    assert_eq!(joins.to_record(), None);
    joins.counted_by(Stage::Joining);
    assert_eq!(joins.to_record(), None);
    joins.counted_by(a.record().stage.clone());
    joins.counted_by(Record::unmarked().stage);
    assert_eq!(write(&mut joins), a.mark());
    assert!(!joins.founder() && joins.stranger(Mark(7)) && !joins.stranger(a.mark().unwrap()));
    // It knows who the founders are, as they do, and can say so.
    assert_eq!(joins.says().founders, ALL);
    assert!(!joins.unsure());
    let mut other = Founding::new(2, &[2, 4], Record::founder(2, &[2, 4], 44));
    let error = other.hear(4, 1, joins.says()).unwrap_err();
    let named = error.to_string();
    assert!(
        named.contains("[1, 2, 3]") && named.contains("[2, 4]"),
        "{named}"
    );
}

/// The nodes of a cluster that was begun before there were marks.
#[test]
fn a_founder_that_meets_nodes_without_a_mark_is_no_founder() {
    let old = Founding::new(1, &ALL, Record::unmarked());
    assert_eq!(old.mark(), Some(Mark::NONE));
    let mut empty = start(2, 22);
    empty.hear(1, 1, old.says()).unwrap();
    assert_eq!(write(&mut empty), Some(Mark::NONE));
    assert!(!empty.founder() && !empty.unsure());
    assert_eq!(empty.says().founders, ALL);
    // One that was started with others is told so.
    let mut other = Founding::new(2, &[2, 4], Record::founder(2, &[2, 4], 44));
    let error = other.hear(1, 1, old.says()).unwrap_err().to_string();
    assert!(
        error.contains("[1, 2, 3]") && error.contains("[2, 4]"),
        "{error}"
    );
    assert_eq!(other.to_record(), None);
}

/// A node that joined a cluster without a mark cannot say who the founders
/// are. What a node was started with that hears of the cluster from it
/// counts for nothing, until another node can say; and it does not pass it
/// on as if it knew.
#[test]
fn a_node_that_is_told_by_one_that_joined_is_not_sure_of_the_founders() {
    let mut joined = Founding::new(4, &[], Record::joining());
    joined.counted_by(Record::unmarked().stage);
    assert_eq!(write(&mut joined), Some(Mark::NONE));
    assert_eq!(joined.says().founders, []);
    let old = Founding::new(1, &ALL, Record::unmarked());
    for (list, right) in [(&ALL[..], true), (&[2, 4], false)] {
        let mut empty = Founding::new(2, list, Record::founder(2, list, 22));
        empty.hear(4, 1, joined.says()).unwrap();
        let record = empty.to_record().unwrap();
        assert_eq!(record.mark(), Some(Mark::NONE));
        assert!(empty.unsure_next() && !empty.unsure());
        empty.recorded();
        assert!(empty.unsure() && !empty.founder());
        assert_eq!(empty.says().founders, []);
        assert_eq!(empty.hear(1, 1, old.says()).is_ok(), right, "{list:?}");
        // Somebody who knows was there at the same moment.
        let mut both = Founding::new(2, &ALL, Record::founder(2, &ALL, 22));
        both.hear(4, 1, joined.says()).unwrap();
        both.hear(1, 1, old.says()).unwrap();
        assert_eq!(write(&mut both), Some(Mark::NONE));
        assert!(!both.unsure());
    }
}

/// Every record and everything a node says reads back as it was, and
/// nothing else does.
#[test]
fn what_is_written_and_said_reads_back() {
    let numbers = Numbers::new(vec![(1, 11), (2, 22), (9, u64::MAX)]).unwrap();
    let joined = Stage::Founded {
        mark: Mark(77),
        numbers: None,
    };
    let records = [
        Record::joining(),
        Record::unmarked(),
        Record::founder(1, &[1, 2], 11),
        Record::founder(1, &[1], 11),
        Record {
            number: 11,
            stage: Stage::Prepared(numbers.clone()),
        },
        // One that has lost its disk since.
        Record {
            number: 12,
            stage: founded(numbers),
        },
        Record {
            number: 0,
            stage: joined,
        },
    ];
    for record in records {
        let mut bytes = Vec::new();
        record.encode(&mut bytes);
        let len = bytes.len();
        bytes.extend_from_slice(b"more");
        assert_eq!(Record::decode(&bytes), Some((record.clone(), &b"more"[..])));
        for cut in 0..len {
            assert_eq!(Record::decode(&bytes[..cut]), None, "{record:?} at {cut}");
        }
        for founders in [vec![], vec![1, 2, 9]] {
            let says = Says {
                founders,
                record: record.clone(),
            };
            let mut bytes = Vec::new();
            says.encode(&mut bytes);
            assert_eq!(Says::decode(&bytes), Some(says));
            bytes.push(0);
            assert_eq!(Says::decode(&bytes), None);
        }
    }
    // Founders out of order, twice the same, a mark that is not that of
    // the numbers, a stage that there is not.
    let encode = |founders: &[u64], number: u64, stage: u8, mark: u64, numbers: &[(u64, u64)]| {
        let mut bytes = (founders.len() as u32).to_le_bytes().to_vec();
        for node in founders {
            bytes.extend_from_slice(&node.to_le_bytes());
        }
        bytes.extend_from_slice(&number.to_le_bytes());
        bytes.push(stage);
        bytes.extend_from_slice(&mark.to_le_bytes());
        bytes.extend_from_slice(&(numbers.len() as u32).to_le_bytes());
        for (node, number) in numbers {
            bytes.extend_from_slice(&node.to_le_bytes());
            bytes.extend_from_slice(&number.to_le_bytes());
        }
        bytes
    };
    let both = [(1, 11), (2, 22)];
    let mark = Mark::of(&Numbers::new(both.to_vec()).unwrap()).0;
    assert!(Says::decode(&encode(&[1, 2], 11, 3, mark, &both)).is_some());
    for bytes in [
        encode(&[2, 1], 11, 3, mark, &both),
        encode(&[1, 1], 11, 3, mark, &both),
        encode(&[1, 2], 11, 3, mark + 1, &both),
        encode(&[1, 2], 11, 3, mark, &[(2, 22), (1, 11)]),
        encode(&[1, 2], 11, 3, mark, &[(1, 11), (1, 22)]),
        encode(&[1, 2], 11, 2, mark, &both),
        encode(&[1, 2], 11, 2, 0, &[]),
        encode(&[1, 2], 11, 2, 0, &[(1, 11), (2, 0)]),
        encode(&[1, 2], 0, 1, 0, &[]),
        encode(&[], 11, 0, 0, &[]),
        encode(&[], 0, 4, 0, &[]),
        // More numbers than there are bytes.
        vec![0xff; 40],
    ] {
        assert_eq!(Says::decode(&bytes), None, "{bytes:?}");
    }
}
