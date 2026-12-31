//! Tests of the commit queue against a model, and of the command table
//! against the server's list of commands.
//!
//! The model is a shard that executes operations one after another. A world
//! of one replica is driven through random steps: operations arrive, entries
//! are proposed, committed and applied a few operations at a time, read
//! indexes are confirmed late, out of order or after they went stale,
//! leadership is lost with part of the log replaced and won again, and
//! snapshots are installed. Whatever happens, the operations that complete
//! must do so in the order they arrived, every read must have seen exactly
//! the writes before it that made it into the log, and every write must be
//! told the truth about whether it did.

use std::collections::HashSet;

use proptest::prelude::*;

use super::class::{COMMANDS, Class, classify};
use super::*;

/// The operations of one log entry: the tickets of the writes this replica
/// proposed in it. An entry of another leader has none.
#[derive(Clone, Debug)]
struct LogEntry {
    term: u64,
    writes: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Outcome {
    /// The write was applied and answered.
    Applied,
    /// The read ran when this many writes were in effect.
    Read {
        seen: usize,
    },
    Rejected(Rejection),
}

/// A read index that was asked for.
#[derive(Clone, Copy, Debug)]
struct Request {
    batch: u64,
    /// The commit index when the leader was asked, or `None` if it is
    /// asked only when the answer is due.
    index: Option<u64>,
    term: u64,
    /// Every read with a ticket below this was queued before the request.
    covers: usize,
}

#[derive(Clone, Debug)]
enum Action {
    Write,
    Read,
    /// Proposes the writes queued so far, split into entries of a size
    /// derived from the number, and asks for a read index.
    Seal(u8),
    Confirm(u8),
    Commit(u8),
    /// Applies this many operations or empty entries.
    Apply(u8),
    /// Loses leadership; the number says how much of the uncommitted log
    /// the next leader keeps.
    Lose(u8),
    Regain,
    Snapshot(u8),
}

struct World {
    queue: CommitQueue<usize>,
    /// `log[i - 1]` is the entry of index `i`. As a follower, the log is
    /// that of the leader.
    log: Vec<LogEntry>,
    term: u64,
    leader: bool,
    /// The index of the entry that opened this replica's current term as
    /// leader; it serves once that is applied.
    serving_from: u64,
    commit: u64,
    applied: u64,
    /// How many operations of the entry after `applied` are applied, once
    /// that entry is begun.
    cursor: Option<usize>,
    /// Writes queued and not proposed.
    open: Vec<usize>,
    requests: Vec<Request>,
    /// Reads below this ticket have a confirmed read index in this term.
    covered: usize,
    /// Per ticket: is it a write, was it proposed, what became of it, and
    /// the commit index when it arrived.
    is_write: Vec<bool>,
    proposed: Vec<bool>,
    /// Per ticket: the index it was proposed at.
    place: Vec<u64>,
    /// The index of the last snapshot installed.
    snapshot_at: u64,
    outcome: Vec<Option<Outcome>>,
    commit_at_push: Vec<u64>,
    /// The writes in effect in the shard, in the order they took effect.
    history: Vec<usize>,
    /// Writes that took effect through a snapshot.
    skipped: HashSet<usize>,
    last_done: Option<usize>,
}

impl World {
    fn new() -> Self {
        Self {
            queue: CommitQueue::new(1),
            log: vec![LogEntry {
                term: 1,
                writes: Vec::new(),
            }],
            term: 1,
            leader: true,
            serving_from: 1,
            commit: 1,
            applied: 1,
            cursor: None,
            open: Vec::new(),
            requests: Vec::new(),
            covered: 0,
            is_write: Vec::new(),
            proposed: Vec::new(),
            place: Vec::new(),
            snapshot_at: 0,
            outcome: Vec::new(),
            commit_at_push: Vec::new(),
            history: Vec::new(),
            skipped: HashSet::new(),
            last_done: None,
        }
    }

    fn last(&self) -> u64 {
        self.log.len() as u64
    }

    fn serving(&self) -> bool {
        self.leader && self.applied >= self.serving_from
    }

    fn ticket(&mut self, is_write: bool) -> usize {
        self.is_write.push(is_write);
        self.proposed.push(false);
        self.place.push(0);
        self.outcome.push(None);
        self.commit_at_push.push(self.commit);
        self.is_write.len() - 1
    }

    fn settle(&mut self, id: usize, outcome: Outcome) {
        assert_eq!(self.outcome[id], None, "ticket {id} got a second outcome");
        self.outcome[id] = Some(outcome);
        if !matches!(outcome, Outcome::Rejected(_)) {
            assert!(
                self.last_done < Some(id),
                "ticket {id} completed after {:?}",
                self.last_done
            );
            self.last_done = Some(id);
        }
    }

    fn rejections(&mut self) {
        while let Some((id, rejection)) = self.queue.pop_rejected() {
            match rejection {
                Rejection::NotProposed => assert!(self.is_write[id] && !self.proposed[id]),
                Rejection::ReadAbandoned => assert!(!self.is_write[id]),
                Rejection::Overwritten => assert!(self.proposed[id]),
                Rejection::Unknown => {
                    assert!(self.proposed[id] && self.place[id] <= self.snapshot_at);
                }
            }
            self.settle(id, Outcome::Rejected(rejection));
        }
    }

    fn read(&mut self, id: usize) {
        assert!(!self.is_write[id]);
        assert!(self.leader, "a read ran on a replica that does not lead");
        assert!(id < self.covered, "read {id} ran without a read index");
        assert!(
            self.applied >= self.commit_at_push[id],
            "read {id} ran before what was committed when it arrived was applied"
        );
        assert!(self.history.last().is_none_or(|&write| write < id));
        self.settle(
            id,
            Outcome::Read {
                seen: self.history.len(),
            },
        );
    }

    fn reads(&mut self) {
        while let Some(id) = self.queue.next_read() {
            self.read(id);
        }
    }

    fn seal(&mut self, split: u8) {
        let writes = std::mem::take(&mut self.open);
        let size = match split % 4 {
            0 => writes.len().max(1),
            size => size as usize,
        };
        for chunk in writes.chunks(size) {
            self.log.push(LogEntry {
                term: self.term,
                writes: chunk.to_vec(),
            });
            for &id in chunk {
                self.proposed[id] = true;
                self.place[id] = self.last();
            }
            self.queue
                .proposed(self.term, self.last(), chunk.len())
                .unwrap();
        }
        if let Some(batch) = self.queue.seal_reads() {
            self.requests.push(Request {
                batch,
                index: (split & 4 == 0).then_some(self.commit),
                term: self.term,
                covers: self.is_write.len(),
            });
        }
    }

    fn confirm(&mut self, which: usize) {
        if self.requests.is_empty() {
            return;
        }
        let request = self.requests.remove(which % self.requests.len());
        // The answer to a request of an earlier term still arrives; it
        // must not let any read of this term run.
        if self.leader && request.term == self.term {
            self.covered = self.covered.max(request.covers);
        }
        let index = request.index.unwrap_or(self.commit);
        self.queue.read_confirmed(request.batch, index);
        self.reads();
    }

    /// Applies up to `budget` operations (an entry without any counts as
    /// one). Returns `false` if the queue holds the next one back.
    fn apply(&mut self, mut budget: usize) -> bool {
        while budget > 0 {
            if self.applied >= self.commit {
                break;
            }
            let entry = self.log[self.applied as usize].clone();
            let cursor = match self.cursor {
                Some(cursor) => cursor,
                None => {
                    self.queue.begin_entry(entry.term, self.applied + 1);
                    self.rejections();
                    self.cursor = Some(0);
                    0
                }
            };
            if cursor == entry.writes.len() {
                self.queue.end_entry();
                self.rejections();
                self.applied += 1;
                assert_eq!(self.queue.applied(), self.applied);
                self.cursor = None;
                self.reads();
                if entry.writes.is_empty() {
                    budget -= 1;
                }
                continue;
            }
            match self.queue.next_op() {
                Step::Hold => {
                    assert!(self.leader, "only a read can hold an entry back");
                    return false;
                }
                Step::Read(id) => self.read(id),
                Step::Apply(ticket) => {
                    let id = entry.writes[cursor];
                    assert_eq!(ticket, Some(id), "the write of a committed entry");
                    self.history.push(id);
                    self.settle(id, Outcome::Applied);
                    self.cursor = Some(cursor + 1);
                    budget -= 1;
                }
            }
        }
        true
    }

    fn lose(&mut self, keep: u8) {
        let uncommitted = self.last() - self.commit;
        let keep = self.commit + u64::from(keep) % (uncommitted + 1);
        self.log.truncate(keep as usize);
        self.term += 1;
        self.log.push(LogEntry {
            term: self.term,
            writes: Vec::new(),
        });
        self.leader = false;
        self.open.clear();
        self.queue.leadership_lost();
        self.rejections();
    }

    fn regain(&mut self) {
        self.term += 1;
        self.log.push(LogEntry {
            term: self.term,
            writes: Vec::new(),
        });
        self.leader = true;
        self.serving_from = self.last();
    }

    fn snapshot(&mut self, ahead: u8) {
        if self.leader || self.cursor.is_some() || self.applied >= self.last() {
            return;
        }
        let target = self.applied + 1 + u64::from(ahead) % (self.last() - self.applied);
        self.commit = self.commit.max(target);
        let covered: Vec<usize> = self.log[self.applied as usize..target as usize]
            .iter()
            .flat_map(|entry| entry.writes.iter().copied())
            .collect();
        self.snapshot_at = target;
        self.queue
            .snapshot_installed(self.log[target as usize - 1].term, target);
        self.rejections();
        for id in covered {
            assert_eq!(
                self.outcome[id],
                Some(Outcome::Rejected(Rejection::Unknown)),
                "write {id} is in a snapshot this replica did not apply"
            );
            self.history.push(id);
            self.skipped.insert(id);
        }
        self.applied = target;
        assert_eq!(self.queue.applied(), target);
    }

    fn step(&mut self, action: &Action) {
        match *action {
            Action::Write if self.serving() => {
                let id = self.ticket(true);
                self.queue.push_write(id);
                self.open.push(id);
            }
            Action::Read if self.serving() => {
                let id = self.ticket(false);
                self.queue.push_read(id);
            }
            Action::Seal(split) if self.serving() => self.seal(split),
            Action::Confirm(which) => self.confirm(which as usize),
            Action::Commit(entries) => {
                self.commit = self.last().min(self.commit + u64::from(entries));
            }
            Action::Apply(budget) => {
                self.apply(budget as usize);
            }
            Action::Lose(keep) if self.leader => self.lose(keep),
            Action::Regain if !self.leader => self.regain(),
            Action::Snapshot(ahead) => self.snapshot(ahead),
            _ => {}
        }
        assert_eq!(
            self.queue.len(),
            self.outcome.iter().filter(|o| o.is_none()).count()
        );
    }

    /// Lets everything that is under way come to an end, and checks what
    /// every operation was told against what the log ended up holding.
    fn finish(mut self, stay_leader: bool) {
        if self.serving() && stay_leader {
            self.seal(0);
            // The last request confirms every batch.
            while self.requests.len() > 1 {
                self.requests.remove(0);
            }
            self.confirm(0);
        } else if self.leader {
            self.lose(0);
        }
        self.commit = self.last();
        assert!(self.apply(usize::MAX), "an entry is held back for good");
        assert!(self.queue.is_empty());
        assert_eq!(self.queue.undecided(), 0);

        let in_log: HashSet<usize> = self
            .log
            .iter()
            .flat_map(|entry| entry.writes.iter().copied())
            .collect();
        for (id, outcome) in self.outcome.iter().enumerate() {
            let outcome = outcome.unwrap_or_else(|| panic!("ticket {id} has no outcome"));
            match outcome {
                Outcome::Applied => {
                    assert!(in_log.contains(&id) && !self.skipped.contains(&id));
                }
                Outcome::Read { seen } => {
                    let before = in_log.iter().filter(|&&write| write < id).count();
                    assert_eq!(seen, before, "what read {id} saw");
                }
                // The write may be in the log or not: the replica was told
                // of a snapshot, not of what led to it.
                Outcome::Rejected(Rejection::Unknown) => {}
                Outcome::Rejected(rejection) => {
                    assert!(rejection.is_definite());
                    assert!(!in_log.contains(&id), "write {id} was refused and applied");
                }
            }
        }
    }
}

fn action() -> impl Strategy<Value = Action> {
    prop_oneof![
        6 => Just(Action::Write),
        6 => Just(Action::Read),
        4 => any::<u8>().prop_map(Action::Seal),
        4 => any::<u8>().prop_map(Action::Confirm),
        4 => (1u8..4).prop_map(Action::Commit),
        6 => (1u8..6).prop_map(Action::Apply),
        1 => any::<u8>().prop_map(Action::Lose),
        2 => Just(Action::Regain),
        1 => any::<u8>().prop_map(Action::Snapshot),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    #[test]
    fn completes_as_if_executed_in_order(
        actions in prop::collection::vec(action(), 0..120),
        stay_leader in any::<bool>(),
    ) {
        let mut world = World::new();
        for action in &actions {
            world.step(action);
        }
        world.finish(stay_leader);
    }
}

/// Applies the entry of `term` and `index`, which holds `ops` operations,
/// and returns the steps the queue gave, up to a hold.
fn apply(
    queue: &mut CommitQueue<&'static str>,
    term: u64,
    index: u64,
    ops: usize,
) -> Vec<Step<&'static str>> {
    let mut steps = Vec::new();
    queue.begin_entry(term, index);
    let mut applied = 0;
    while applied < ops {
        let step = queue.next_op();
        steps.push(step);
        match step {
            Step::Hold => return steps,
            Step::Read(_) => {}
            Step::Apply(_) => applied += 1,
        }
    }
    queue.end_entry();
    steps
}

fn rejected(queue: &mut CommitQueue<&'static str>) -> Vec<(&'static str, Rejection)> {
    std::iter::from_fn(|| queue.pop_rejected()).collect()
}

#[test]
fn a_read_waits_for_the_write_before_it() {
    let mut queue = CommitQueue::new(4);
    queue.push_write("set");
    queue.push_read("get");
    queue.proposed(2, 5, 1).unwrap();
    let batch = queue.seal_reads().unwrap();
    assert_eq!(queue.seal_reads(), None);

    // Confirmed at once, at an index that is already applied: the write
    // before it still holds it back.
    queue.read_confirmed(batch, 4);
    assert_eq!(queue.next_read(), None);
    assert_eq!(apply(&mut queue, 2, 5, 1), [Step::Apply(Some("set"))]);
    assert_eq!(queue.next_read(), Some("get"));
    assert!(queue.is_empty());
}

#[test]
fn a_read_waits_for_its_read_index_to_be_applied() {
    let mut queue = CommitQueue::new(4);
    queue.push_read("get");
    let batch = queue.seal_reads().unwrap();
    assert_eq!(queue.next_read(), None);
    queue.read_confirmed(batch, 6);
    assert_eq!(queue.next_read(), None);
    // Entries of an earlier leader, with operations nobody here waits for.
    assert_eq!(apply(&mut queue, 1, 5, 2), [Step::Apply(None); 2]);
    assert_eq!(queue.next_read(), None);
    assert_eq!(apply(&mut queue, 1, 6, 0), []);
    assert_eq!(queue.next_read(), Some("get"));
}

#[test]
fn a_write_is_not_applied_before_the_read_queued_before_it() {
    let mut queue = CommitQueue::new(0);
    queue.push_write("a");
    queue.push_read("r1");
    queue.push_write("b");
    queue.proposed(1, 1, 1).unwrap();
    queue.proposed(1, 2, 1).unwrap();
    let first = queue.seal_reads().unwrap();
    queue.push_read("r2");
    queue.push_write("c");
    queue.proposed(1, 3, 1).unwrap();
    let second = queue.seal_reads().unwrap();
    assert!(second > first);
    assert_eq!(queue.undecided(), 3);

    assert_eq!(apply(&mut queue, 1, 1, 1), [Step::Apply(Some("a"))]);
    assert_eq!(queue.applied(), 1);
    queue.begin_entry(1, 2);
    assert_eq!(queue.next_op(), Step::Hold);
    assert_eq!(queue.next_op(), Step::Hold);
    // The answer for the second batch confirms the first as well.
    queue.read_confirmed(second, 0);
    assert_eq!(queue.next_op(), Step::Read("r1"));
    assert_eq!(queue.next_op(), Step::Apply(Some("b")));
    queue.end_entry();
    // A late answer for the first batch changes nothing.
    queue.read_confirmed(first, 0);
    assert_eq!(
        apply(&mut queue, 1, 3, 1),
        [Step::Read("r2"), Step::Apply(Some("c"))]
    );
    assert!(queue.is_empty());
}

#[test]
fn a_batch_that_is_not_sealed_cannot_be_confirmed() {
    let mut queue = CommitQueue::new(0);
    queue.push_read("r1");
    queue.read_confirmed(0, 0);
    assert_eq!(queue.next_read(), None);
    assert_eq!(queue.seal_reads(), Some(0));
    queue.push_read("r2");
    queue.read_confirmed(0, 0);
    assert_eq!(queue.next_read(), Some("r1"));
    assert_eq!(queue.next_read(), None);
    assert_eq!(queue.len(), 1);
}

#[test]
fn an_entry_with_more_operations_than_writes_that_wait_is_an_error() {
    let mut queue = CommitQueue::new(0);
    queue.push_write("w1");
    queue.push_write("w2");
    queue.leadership_lost();
    assert_eq!(rejected(&mut queue).len(), 2);
    queue.push_write("w3");
    // The caller still had the requests of the first two in its entry.
    let unpaired = Unpaired { ops: 3, waiting: 1 };
    assert_eq!(queue.proposed(1, 1, 3), Err(unpaired));
    // Nothing was changed.
    assert_eq!(queue.undecided(), 0);
    assert_eq!(queue.len(), 1);
    assert_eq!(queue.proposed(1, 1, 1), Ok(()));
    assert_eq!(queue.undecided(), 1);
}

#[test]
fn losing_leadership_fails_reads_and_writes_that_were_not_proposed() {
    let mut queue = CommitQueue::new(0);
    queue.push_write("w1");
    queue.push_read("r1");
    queue.push_write("w2");
    queue.proposed(1, 1, 2).unwrap();
    let batch = queue.seal_reads().unwrap();
    queue.push_write("w3");
    queue.push_read("r2");

    queue.leadership_lost();
    assert_eq!(
        rejected(&mut queue),
        [
            ("r1", Rejection::ReadAbandoned),
            ("w3", Rejection::NotProposed),
            ("r2", Rejection::ReadAbandoned),
        ]
    );
    assert_eq!((queue.len(), queue.undecided()), (2, 2));

    // The answer for the abandoned batch arrives after all.
    queue.read_confirmed(batch, 0);
    // The entry was kept by the next leader: both writes are answered.
    assert_eq!(
        apply(&mut queue, 1, 1, 2),
        [Step::Apply(Some("w1")), Step::Apply(Some("w2"))]
    );
    assert_eq!(rejected(&mut queue), []);
    assert!(queue.is_empty());
}

#[test]
fn a_write_replaced_by_another_leader_is_refused() {
    let mut queue = CommitQueue::new(0);
    for ticket in ["w1", "w2", "w3", "w4"] {
        queue.push_write(ticket);
    }
    queue.proposed(1, 1, 1).unwrap();
    queue.proposed(1, 2, 2).unwrap();
    queue.proposed(1, 3, 1).unwrap();
    queue.leadership_lost();
    assert_eq!(rejected(&mut queue), []);

    assert_eq!(apply(&mut queue, 1, 1, 1), [Step::Apply(Some("w1"))]);
    // The next leader had the first entry only. Its own entry at index 2
    // decides index 3 too, which it may never fill.
    assert_eq!(apply(&mut queue, 2, 2, 0), []);
    assert_eq!(
        rejected(&mut queue),
        [
            ("w2", Rejection::Overwritten),
            ("w3", Rejection::Overwritten),
            ("w4", Rejection::Overwritten),
        ]
    );
    assert!(queue.is_empty());
}

#[test]
fn operations_of_a_new_term_wait_behind_those_of_the_old() {
    let mut queue = CommitQueue::new(0);
    queue.push_write("old1");
    queue.push_write("old2");
    queue.proposed(1, 1, 1).unwrap();
    queue.proposed(1, 2, 1).unwrap();
    queue.leadership_lost();

    // Leader again in term 3. The leader of term 2 kept index 1 only and
    // wrote its own entry at index 2, so term 3 opens at index 3.
    queue.push_read("get");
    queue.push_write("new");
    queue.proposed(3, 4, 1).unwrap();
    let batch = queue.seal_reads().unwrap();
    queue.read_confirmed(batch, 3);
    assert_eq!(queue.next_read(), None);

    assert_eq!(apply(&mut queue, 1, 1, 1), [Step::Apply(Some("old1"))]);
    assert_eq!(queue.next_read(), None);
    assert_eq!(apply(&mut queue, 2, 2, 0), []);
    assert_eq!(rejected(&mut queue), [("old2", Rejection::Overwritten)]);
    assert_eq!(queue.next_read(), None);
    assert_eq!(apply(&mut queue, 3, 3, 0), []);
    assert_eq!(queue.next_read(), Some("get"));
    assert_eq!(apply(&mut queue, 3, 4, 1), [Step::Apply(Some("new"))]);
    assert!(queue.is_empty());
}

#[test]
fn a_snapshot_leaves_the_writes_it_covers_unknown() {
    let mut queue = CommitQueue::new(0);
    for (index, ticket) in (1..).zip(["w1", "w2", "w3", "w4"]) {
        queue.push_write(ticket);
        queue.proposed(1, index, 1).unwrap();
    }
    queue.leadership_lost();

    // The entry at the index of the snapshot is of another term, so the
    // write proposed there is known to be gone, like the one after it.
    queue.snapshot_installed(2, 3);
    assert_eq!(queue.applied(), 3);
    assert_eq!(
        rejected(&mut queue),
        [
            ("w1", Rejection::Unknown),
            ("w2", Rejection::Unknown),
            ("w3", Rejection::Overwritten),
            ("w4", Rejection::Overwritten),
        ]
    );
    assert!(queue.is_empty());
}

#[test]
fn a_queue_that_is_abandoned_gives_every_operation_back() {
    let mut queue = CommitQueue::new(0);
    for ticket in ["w1", "w2", "w3"] {
        queue.push_write(ticket);
    }
    queue.proposed(1, 1, 2).unwrap();
    queue.proposed(1, 2, 1).unwrap();
    queue.push_read("r1");
    queue.seal_reads().unwrap();
    queue.push_write("w4");
    queue.push_read("r2");
    // The first entry is half applied.
    queue.begin_entry(1, 1);
    assert_eq!(queue.next_op(), Step::Apply(Some("w1")));

    queue.abandon();
    assert_eq!(
        rejected(&mut queue),
        [
            ("r1", Rejection::ReadAbandoned),
            ("w4", Rejection::NotProposed),
            ("r2", Rejection::ReadAbandoned),
            ("w2", Rejection::Unknown),
            ("w3", Rejection::Unknown),
        ]
    );
    assert!(queue.is_empty());
    assert_eq!(queue.undecided(), 0);
}

#[test]
fn rejections_map_to_client_errors() {
    use ClientError::{ReadOnly, TryAgain};
    for (rejection, leader_known, error) in [
        (Rejection::NotProposed, true, Some(ReadOnly)),
        (Rejection::NotProposed, false, Some(TryAgain)),
        (Rejection::Overwritten, true, Some(TryAgain)),
        (Rejection::Overwritten, false, Some(TryAgain)),
        (Rejection::ReadAbandoned, true, Some(TryAgain)),
        (Rejection::ReadAbandoned, false, Some(TryAgain)),
        (Rejection::Unknown, true, None),
        (Rejection::Unknown, false, None),
    ] {
        assert_eq!(rejection.client_error(leader_known), error);
        assert_eq!(rejection.is_definite(), error.is_some());
    }
    assert_eq!(TryAgain.prefix(), "TRYAGAIN");
    assert_eq!(ReadOnly.prefix(), "READONLY");
}

/// The source of the server's command table. The server is not a
/// dependency of this crate, so the table is read as text.
const SERVER_COMMANDS: &str = include_str!("../../../shardcoredb/src/command.rs");

/// The part of `source` between the line that holds `start` and the next
/// line that holds `end`.
fn section<'a>(source: &'a str, start: &str, end: &str) -> &'a str {
    let from = source
        .find(start)
        .unwrap_or_else(|| panic!("command.rs no longer holds `{start}`"));
    let rest = &source[from + start.len()..];
    let to = rest
        .find(end)
        .unwrap_or_else(|| panic!("command.rs: no `{end}` after `{start}`"));
    &rest[..to]
}

/// The names `Command::parse` in the server accepts.
fn server_command_names() -> Vec<&'static str> {
    let names: Vec<&str> = section(SERVER_COMMANDS, "fn parse(name: &[u8])", "_ => return None")
        .lines()
        .filter_map(|line| {
            let (name, variant) = line
                .trim()
                .strip_prefix("b\"")?
                .split_once("\" => Self::")?;
            variant.ends_with(',').then_some(name)
        })
        .collect();
    // Guard against reading the file wrongly: there is one name for each
    // variant of the enum.
    let variants = section(SERVER_COMMANDS, "enum Command {", "}")
        .lines()
        // `Collection(...)` stands for the commands on collections, which are
        // refused on a replicated server and have no class.
        .filter(|line| line.trim().ends_with(',') && !line.contains('('))
        .count();
    assert!(variants > 0, "no variants found in `enum Command`");
    assert_eq!(
        names.len(),
        variants,
        "`Command::parse` and `enum Command` in command.rs disagree, \
         or this test no longer understands them"
    );
    names
}

#[test]
fn every_command_of_the_server_is_classified() {
    let names = server_command_names();
    for name in &names {
        assert!(
            classify(name.as_bytes()).is_some(),
            "{name} is a command in command.rs and has no class in COMMANDS"
        );
    }
    // And the other way round, for the commands that file executes: a name
    // that is gone from the server must leave the table.
    for &(name, class) in COMMANDS {
        if class != Class::Server {
            assert!(
                names.contains(&name),
                "{name} is in COMMANDS and is not a command in command.rs"
            );
        }
    }
}

#[test]
fn the_command_table_is_well_formed() {
    let mut seen = HashSet::new();
    for &(name, _) in COMMANDS {
        assert!(seen.insert(name), "{name} is classified twice");
        assert!(
            name.bytes().all(|byte| byte.is_ascii_uppercase()),
            "{name} is not in upper case"
        );
    }
    assert_eq!(classify(b"set"), Some(Class::Write));
    assert_eq!(classify(b"mGeT"), Some(Class::Read));
    // Multi-key writes are writes like a `DEL` of several keys.
    for name in [&b"DEL"[..], b"mset", b"MSETNX"] {
        assert_eq!(classify(name), Some(Class::Write));
    }
    assert_eq!(classify(b"PING"), Some(Class::Local));
    assert_eq!(classify(b"bgsave"), Some(Class::Server));
    assert_eq!(classify(b"SETNX"), None);
    assert_eq!(classify(b""), None);
}
