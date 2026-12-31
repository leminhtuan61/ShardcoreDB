//! Where a node that is not connected is dialled next.
//!
//! A thread dials a member at the address its host name has, and the name
//! may point somewhere else later: a container or a pod that is started
//! again keeps its name and gets a new address. `--peers` may name a
//! second address for the member, where the node was moved to
//! ([`Roster::hints`](super::Roster)). [`Reach`] decides, for one thread
//! and one member at a time, where the next connection is tried. The
//! thread asks it in *passes*, every second or so, for each member it is
//! not connected to, and says so when a member is connected.
//!
//! * **A connected node is left alone.** Nothing is looked up for it and
//!   its dial is not touched.
//! * **A name is looked up again while its node is not connected**, once
//!   per [`LOOK_AGAIN`] for all threads together
//!   ([`Names::lookup_fresh`]), on the thread of the resolver. When the
//!   name has another address than the one that is dialled, the next
//!   connection is made to the new one.
//! * **Every address there is gets a turn.** With an address of the
//!   members and another of `--peers`, each is tried for [`TURN_PASSES`]
//!   passes, beginning with the one the node was last dialled at. A name
//!   that does not resolve takes no turn: the other address is tried
//!   alone, and the name is looked up again meanwhile.
//! * **A dial is changed only for a reason.** A pass that finds the
//!   address unchanged and the turn not over says [`Next::Stay`], so going
//!   through the members again, for whatever reason, does not disturb a
//!   dial under way.
//!
//! Nothing here blocks or reads a clock but the age of an answer in
//! [`Names`]; time is counted in passes.

use std::net::SocketAddr;
use std::time::Duration;

use super::Peer;
use super::names::{Answer, Names};

/// The name of a node that is not connected is looked up again when its
/// answer is this old.
pub const LOOK_AGAIN: Duration = Duration::from_secs(5);

/// A node that has two addresses is tried at each for this many passes.
pub const TURN_PASSES: u32 = 5;

/// Which of the addresses of a node one is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// The one the members of the group have for it.
    Members,
    /// The one `--peers` names, where it differs.
    Peers,
}

/// What a pass says of a member that is not connected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Next {
    /// The dial stays as it is.
    Stay,
    /// The node is dialled at `addr` from now on.
    Dial {
        addr: SocketAddr,
        /// Which of its addresses that is.
        source: Source,
        /// The address it was dialled at, if no name gives that one any
        /// more: the name points somewhere else now.
        moved_from: Option<SocketAddr>,
        /// The address of `--peers` is tried for the first time since the
        /// node was last connected.
        first_turn: bool,
        /// The name the members have for the node was not found, for
        /// this reason, which is why the address of `--peers` is dialled
        /// alone. Said once, until the name is found.
        unfound: Option<String>,
    },
    /// The node has no address: the name the members have for it was not
    /// found, for this reason, and there is no other. Said once, until the
    /// name is found.
    Unfound(String),
}

struct Seeking {
    node: u64,
    /// Passes since the node was last connected.
    passes: u32,
    /// Which address had the first turn: the one the node was dialled at.
    began_with: Option<Source>,
    /// What was said of it already.
    said_unfound: bool,
    said_peers: bool,
}

/// Where the members a thread is not connected to are dialled next; see
/// the [module](self).
pub struct Reach {
    thread: usize,
    look_again: Duration,
    seeking: Vec<Seeking>,
}

impl Reach {
    /// For thread `thread` of a node, which reaches the same thread of
    /// the others.
    pub fn new(thread: usize) -> Self {
        Self::looking_again(thread, LOOK_AGAIN)
    }

    /// With another age than [`LOOK_AGAIN`].
    pub fn looking_again(thread: usize, look_again: Duration) -> Self {
        Self {
            thread,
            look_again,
            seeking: Vec::new(),
        }
    }

    /// The node is connected: it is left alone, and the turns begin anew
    /// the next time it is not.
    pub fn connected(&mut self, node: u64) {
        self.seeking.retain(|seeking| seeking.node != node);
    }

    /// Only `nodes` are connected to any more.
    pub fn keep(&mut self, nodes: &[u64]) {
        self.seeking.retain(|seeking| nodes.contains(&seeking.node));
    }

    /// The address of thread `self.thread` of `peer`: `Ok(None)` while its
    /// name is looked up for the first time.
    fn at(&self, names: &Names, peer: &Peer) -> Result<Option<SocketAddr>, String> {
        let ip = match names.lookup_fresh(&peer.host, self.look_again) {
            Answer::At(ip) => ip,
            Answer::Wait => return Ok(None),
            Answer::Failed(error) => return Err(error),
        };
        let port = u16::try_from(self.thread)
            .ok()
            .and_then(|thread| peer.port.checked_add(thread))
            .ok_or_else(|| {
                let (thread, base) = (self.thread, peer.port);
                format!("thread {thread} has no peer port: the ports begin at {base}")
            })?;
        Ok(Some(SocketAddr::new(ip, port)))
    }

    /// One pass for `member`, which is not connected and is dialled at
    /// `now`, if at all. `hint` is the entry `--peers` has for the node
    /// where it differs from `member`.
    pub fn pass(
        &mut self,
        names: &Names,
        member: &Peer,
        hint: Option<&Peer>,
        now: Option<SocketAddr>,
    ) -> Next {
        let theirs = self.at(names, member);
        let hinted = hint.map(|hint| self.at(names, hint));
        let at = match self.seeking.iter().position(|s| s.node == member.id) {
            Some(at) => at,
            None => {
                self.seeking.push(Seeking {
                    node: member.id,
                    passes: 0,
                    began_with: None,
                    said_unfound: false,
                    said_peers: false,
                });
                self.seeking.len() - 1
            }
        };
        let seeking = &mut self.seeking[at];
        let passes = seeking.passes;
        seeking.passes += 1;

        let mut addresses = Vec::with_capacity(2);
        if let Ok(Some(addr)) = theirs {
            addresses.push((addr, Source::Members));
            seeking.said_unfound = false;
        }
        if let Some(Ok(Some(addr))) = hinted
            && !addresses.iter().any(|(known, _)| *known == addr)
        {
            addresses.push((addr, Source::Peers));
        }
        if addresses.is_empty() {
            return match theirs {
                Err(error) if !seeking.said_unfound => {
                    seeking.said_unfound = true;
                    Next::Unfound(error)
                }
                _ => Next::Stay,
            };
        }
        // The first turn is that of the address the node was dialled at
        // when it was last connected, or of the members.
        let began_with = *seeking.began_with.get_or_insert_with(|| {
            let dialled = addresses.iter().find(|(addr, _)| Some(*addr) == now);
            dialled.map_or(Source::Members, |(_, source)| *source)
        });
        let first = addresses
            .iter()
            .position(|(_, source)| *source == began_with)
            .unwrap_or(0);
        let turn = (first + (passes / TURN_PASSES) as usize) % addresses.len();
        let (addr, source) = addresses[turn];
        // The name of the members is gone and the address of `--peers` is
        // all there is: that is said once, with the dial if there is one.
        let unfound = match &theirs {
            Err(error) if !seeking.said_unfound => {
                seeking.said_unfound = true;
                Some(error.clone())
            }
            _ => None,
        };
        if now == Some(addr) {
            return unfound.map_or(Next::Stay, Next::Unfound);
        }
        let known = |old: &SocketAddr| addresses.iter().any(|(addr, _)| addr == old);
        let first_turn = source == Source::Peers && !seeking.said_peers;
        seeking.said_peers |= first_turn;
        // Nothing says that a name points somewhere else while the name
        // of the members is not found.
        let moved_from = match theirs {
            Err(_) => None,
            Ok(_) => now.filter(|old| !known(old)),
        };
        Next::Dial {
            addr,
            source,
            moved_from,
            first_turn,
            unfound,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io;
    use std::net::IpAddr;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Instant;

    /// A resolver whose names a test points somewhere else.
    #[derive(Clone, Default)]
    struct Table(Arc<Mutex<HashMap<String, IpAddr>>>);

    impl Table {
        fn set(&self, host: &str, ip: &str) {
            let mut table = self.0.lock().unwrap();
            table.insert(host.to_owned(), ip.parse().unwrap());
        }

        fn remove(&self, host: &str) {
            self.0.lock().unwrap().remove(host);
        }

        fn names(&self) -> Names {
            let table = self.clone();
            let resolve = move |host: &str| {
                let found = table.0.lock().unwrap().get(host).copied();
                found.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such host"))
            };
            Names::with_resolver(Box::new(resolve), super::super::names::REFRESH)
        }
    }

    fn peer(id: u64, host: &str) -> Peer {
        Peer {
            id,
            host: host.to_owned(),
            port: 7000,
        }
    }

    fn addr(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }

    /// A thread that is not connected to its members: what it dials, and
    /// the passes it makes.
    struct Thread {
        reach: Reach,
        names: Names,
        dials: HashMap<u64, SocketAddr>,
    }

    impl Thread {
        fn new(table: &Table, thread: usize, look_again: Duration) -> Self {
            Self {
                reach: Reach::looking_again(thread, look_again),
                names: table.names(),
                dials: HashMap::new(),
            }
        }

        /// One pass for a member, as the thread of a shard makes it.
        fn pass(&mut self, member: &Peer, hint: Option<&Peer>) -> Next {
            let now = self.dials.get(&member.id).copied();
            let next = self.reach.pass(&self.names, member, hint, now);
            if let Next::Dial { addr, .. } = next {
                self.dials.insert(member.id, addr);
            }
            next
        }

        /// Passes until the member is dialled at `addr`; panics if that
        /// takes more than `limit` passes. Returns how many it took.
        fn until(&mut self, member: &Peer, hint: Option<&Peer>, addr: &str, limit: u32) -> u32 {
            for passes in 1..=limit {
                self.pass(member, hint);
                if self.dials.get(&member.id) == Some(&super::tests::addr(addr)) {
                    return passes;
                }
                // The resolver answers on a thread of its own.
                thread::sleep(Duration::from_millis(2));
            }
            panic!(
                "node {} is dialled at {:?} after {limit} passes, not at {addr}",
                member.id,
                self.dials.get(&member.id)
            );
        }
    }

    const SOON: Duration = Duration::from_millis(20);

    #[test]
    fn a_node_whose_name_points_somewhere_else_is_dialled_there() {
        let table = Table::default();
        table.set("two.example", "10.0.0.2");
        let mut thread = Thread::new(&table, 1, SOON);
        let two = peer(2, "two.example");
        // The port of the thread, at the address the name has.
        thread.until(&two, None, "10.0.0.2:7001", 50);

        // The node is started again somewhere else; this thread is not.
        table.set("two.example", "10.0.0.9");
        let begun = Instant::now();
        let mut moved = None;
        while thread.dials[&2] != addr("10.0.0.9:7001") {
            assert!(begun.elapsed() < Duration::from_secs(10), "never followed");
            if let Next::Dial { moved_from, .. } = thread.pass(&two, None) {
                moved = moved_from;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        // It is said where the node was dialled before.
        assert_eq!(moved, Some(addr("10.0.0.2:7001")));
        // And nothing changes while the name stays.
        for _ in 0..50 {
            assert_eq!(thread.pass(&two, None), Next::Stay);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_name_is_looked_up_at_a_bounded_rate_and_not_for_a_connected_node() {
        let count = Arc::new(Mutex::new(0u32));
        let calls = Arc::clone(&count);
        let resolve = move |_: &str| {
            *calls.lock().unwrap() += 1;
            Ok("10.0.0.2".parse().unwrap())
        };
        let names = Names::with_resolver(Box::new(resolve), Duration::ZERO);
        let age = Duration::from_millis(200);
        // Two threads of a node, which ask far more often than the age.
        let mut reaches = [Reach::looking_again(0, age), Reach::looking_again(1, age)];
        let two = peer(2, "two.example");
        let begun = Instant::now();
        let mut passes = 0;
        while begun.elapsed() < Duration::from_millis(900) {
            for reach in &mut reaches {
                reach.pass(&names, &two, None, None);
                passes += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        let lookups = *count.lock().unwrap();
        assert!(passes > 100, "{passes} passes");
        // One at the beginning and one per age: 900 ms have five ages at most.
        assert!(
            (2..=6).contains(&lookups),
            "{lookups} lookups for {passes} passes"
        );

        // Connected, the thread makes no pass, and nothing is looked up.
        for reach in &mut reaches {
            reach.connected(2);
        }
        thread::sleep(age * 2);
        let settled = *count.lock().unwrap();
        thread::sleep(age * 2);
        assert_eq!(*count.lock().unwrap(), settled);
    }

    #[test]
    fn a_member_whose_name_is_not_found_is_tried_at_the_address_of_peers() {
        let table = Table::default();
        table.set("new.example", "10.0.0.7");
        let mut thread = Thread::new(&table, 0, SOON);
        let (member, hint) = (peer(2, "old.example"), peer(2, "new.example"));
        // The name of the members does not resolve: said once, while the
        // other address is on its way.
        let mut unfound = 0;
        let mut dial = None;
        for _ in 0..200 {
            match thread.pass(&member, Some(&hint)) {
                Next::Unfound(_) => unfound += 1,
                Next::Dial {
                    addr,
                    source,
                    moved_from,
                    first_turn,
                    unfound: said,
                } => {
                    unfound += usize::from(said.is_some());
                    dial = Some((addr, source, moved_from, first_turn));
                }
                Next::Stay => {}
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        // Said once: with the dial, or before it if the name of --peers
        // was still being looked up then.
        assert_eq!(unfound, 1, "said {unfound} times");
        let expected = (addr("10.0.0.7:7000"), Source::Peers, None, true);
        assert_eq!(dial, Some(expected));
        assert_eq!(thread.dials[&2], addr("10.0.0.7:7000"));

        // Without an address of --peers there is nothing to dial, and it
        // is said once.
        let mut alone = Thread::new(&table, 0, SOON);
        let mut said = Vec::new();
        for _ in 0..200 {
            match alone.pass(&member, None) {
                Next::Unfound(error) => said.push(error),
                Next::Stay => {}
                next => panic!("{next:?}"),
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(said, ["no such host"]);
        // When the name is there, the node is dialled.
        table.set("old.example", "10.0.0.3");
        alone.until(&member, None, "10.0.0.3:7000", 200);
    }

    #[test]
    fn two_addresses_take_even_turns_whatever_else_is_looked_at() {
        let table = Table::default();
        table.set("old.example", "10.0.0.2");
        table.set("new.example", "10.0.0.7");
        let mut thread = Thread::new(&table, 0, Duration::from_secs(3600));
        let (member, hint) = (peer(2, "old.example"), peer(2, "new.example"));
        // Another member whose name is never found, which is why the
        // members are gone through again and again.
        let lost = peer(3, "lost.example");
        thread.until(&member, Some(&hint), "10.0.0.2:7000", 50);
        thread.reach.connected(2);

        // Not connected any more: which address is dialled in each pass.
        let mut dialled = Vec::new();
        for _ in 0..4 * TURN_PASSES {
            thread.pass(&lost, None);
            thread.pass(&member, Some(&hint));
            dialled.push(thread.dials[&2]);
        }
        let (old, new) = (addr("10.0.0.2:7000"), addr("10.0.0.7:7000"));
        let turn = TURN_PASSES as usize;
        let expected: Vec<SocketAddr> = [old, new, old, new]
            .iter()
            .flat_map(|addr| std::iter::repeat_n(*addr, turn))
            .collect();
        assert_eq!(dialled, expected);

        // Connected at the address of --peers, and lost again: that one
        // has the first turn.
        thread.reach.connected(2);
        thread.dials.insert(2, new);
        for _ in 0..turn {
            assert_eq!(thread.pass(&member, Some(&hint)), Next::Stay);
        }
        let back = Next::Dial {
            addr: old,
            source: Source::Members,
            moved_from: None,
            first_turn: false,
            unfound: None,
        };
        assert_eq!(thread.pass(&member, Some(&hint)), back);
    }

    #[test]
    fn a_cluster_whose_nodes_all_moved_finds_itself() {
        // Three nodes behind names, each with a thread per other node to
        // find. All of them are started again with new addresses, one
        // after the other, and each name is gone for a while in between.
        let table = Table::default();
        let hosts = ["one.example", "two.example", "three.example"];
        for (at, host) in hosts.iter().enumerate() {
            table.set(host, &format!("10.0.0.{}", at + 1));
        }
        let peers: Vec<Peer> = (hosts.iter().enumerate())
            .map(|(at, host)| peer(at as u64 + 1, host))
            .collect();
        let mut threads: Vec<Thread> = (0..3).map(|_| Thread::new(&table, 0, SOON)).collect();
        let pass_all = |threads: &mut Vec<Thread>| {
            for (at, thread) in threads.iter_mut().enumerate() {
                for other in peers.iter().filter(|other| other.id != at as u64 + 1) {
                    thread.pass(other, None);
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        };
        let found = |threads: &Vec<Thread>, last: u8| {
            threads.iter().enumerate().all(|(at, thread)| {
                (peers.iter().filter(|other| other.id != at as u64 + 1)).all(|other| {
                    let ip = format!("10.0.{last}.{}:7000", other.id);
                    thread.dials.get(&other.id) == Some(&addr(&ip))
                })
            })
        };
        for _ in 0..100 {
            pass_all(&mut threads);
        }
        assert!(found(&threads, 0));

        // Each node goes away (its name with it) and comes back somewhere
        // else, with nothing kept of what it had looked up.
        for (at, host) in hosts.iter().enumerate() {
            table.remove(host);
            for _ in 0..30 {
                pass_all(&mut threads);
            }
            table.set(host, &format!("10.0.1.{}", at + 1));
            threads[at] = Thread::new(&table, 0, SOON);
            for _ in 0..30 {
                pass_all(&mut threads);
            }
        }
        let begun = Instant::now();
        while !found(&threads, 1) {
            assert!(begun.elapsed() < Duration::from_secs(10), "not found");
            pass_all(&mut threads);
        }
    }

    /// The name the members have for a node stops being found while the
    /// node is looked for at two addresses: that is said once, whether
    /// the dial stands at the address of `--peers` by then or goes there.
    #[test]
    fn a_name_of_the_members_that_is_gone_is_said_when_the_dial_stays() {
        let table = Table::default();
        table.set("old.example", "10.0.0.3");
        table.set("new.example", "10.0.0.7");
        let mut thread = Thread::new(&table, 0, SOON);
        let (member, hint) = (peer(2, "old.example"), peer(2, "new.example"));
        thread.until(&member, Some(&hint), "10.0.0.3:7000", 200);
        thread.until(&member, Some(&hint), "10.0.0.7:7000", 200);
        table.remove("old.example");
        let mut said = Vec::new();
        for _ in 0..200 {
            // Until the answer for the name is old, the two take turns.
            match thread.pass(&member, Some(&hint)) {
                Next::Unfound(error) => said.push(error),
                Next::Dial { unfound, .. } => said.extend(unfound),
                Next::Stay => {}
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(said, ["no such host"]);
        assert_eq!(thread.dials[&2], addr("10.0.0.7:7000"));
    }

    #[test]
    fn a_thread_without_a_port_says_so() {
        let table = Table::default();
        table.set("two.example", "10.0.0.2");
        let names = table.names();
        names.lookup_now("two.example").unwrap();
        let mut reach = Reach::new(70_000);
        let next = reach.pass(&names, &peer(2, "two.example"), None, None);
        let Next::Unfound(error) = next else {
            panic!("{next:?}");
        };
        assert!(error.contains("no peer port"), "{error}");
    }
}
