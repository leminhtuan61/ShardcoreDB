//! The addresses of the host names of the other nodes.
//!
//! The resolver of the operating system blocks, for as long as a name
//! server takes to answer or to time out. A thread that serves a shard must
//! not wait for it: its clients and the heartbeats of its group would wait
//! as well. So the threads ask [`Names`], which never blocks them: it
//! answers from what it has, and a name it does not have is looked up on a
//! thread of its own, `scdb-names`, while the thread that asked goes on and
//! asks again later.
//!
//! * A host that is written as an IP address is answered at once and is
//!   never looked up.
//! * A name is looked up once and the answer kept. An answer that is older
//!   than [`REFRESH`] is given once more and looked up again behind it, so
//!   a name that points somewhere else is followed the next time it is
//!   asked for.
//! * A name that could not be found is answered with the error, and looked
//!   up again when it is asked for the next time.
//!
//! The thread is started when there is a name to look up and ends when
//! there is none left; a node whose members are all written as IP
//! addresses never has it.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, ToSocketAddrs};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

/// An address that was found this long ago is looked up again when it is
/// asked for.
pub const REFRESH: Duration = Duration::from_secs(30);

/// The name of a variable of the environment that makes every lookup of a
/// host name take this many milliseconds longer, for tests of a resolver
/// that is slow.
pub const TEST_SLOW_LOOKUP: &str = "SHARDCOREDB_TEST_SLOW_LOOKUP_MS";

/// The address of `host` from the resolver of the operating system, which
/// may block: the first one it gives.
pub fn resolve(host: &str) -> io::Result<IpAddr> {
    if let Ok(ip) = host.parse() {
        return Ok(ip);
    }
    let slow = std::env::var(TEST_SLOW_LOOKUP)
        .ok()
        .and_then(|value| value.parse().ok());
    if let Some(millis) = slow {
        eprintln!("shardcoredb: test: the lookup of '{host}' takes {millis} ms longer");
        thread::sleep(Duration::from_millis(millis));
    }
    let found = (host, 0).to_socket_addrs()?.next();
    found.map(|addr| addr.ip()).ok_or_else(|| {
        let message = format!("the host '{host}' has no address");
        io::Error::new(io::ErrorKind::NotFound, message)
    })
}

/// What [`Names::lookup`] says of a host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// Its address.
    At(IpAddr),
    /// It is being looked up: ask again.
    Wait,
    /// It was not found, for this reason; it is looked up again.
    Failed(String),
}

type Resolver = Box<dyn Fn(&str) -> io::Result<IpAddr> + Send + Sync>;

#[derive(Default)]
struct Host {
    /// The last answer of the resolver, and when it came.
    found: Option<(Result<IpAddr, String>, Instant)>,
    /// The name is in the queue or with the resolver.
    asked: bool,
}

#[derive(Default)]
struct State {
    hosts: HashMap<String, Host>,
    queue: VecDeque<String>,
    /// The thread runs, and takes what is queued.
    running: bool,
}

struct Shared {
    state: Mutex<State>,
    resolve: Resolver,
    refresh: Duration,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics with the lock held; the state is whole anyway.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Looks up what is queued, one name at a time, and ends when nothing
    /// is.
    fn run(&self) {
        loop {
            let host = {
                let mut state = self.state();
                let Some(host) = state.queue.pop_front() else {
                    state.running = false;
                    return;
                };
                host
            };
            let found = (self.resolve)(&host).map_err(|error| error.to_string());
            let mut state = self.state();
            let entry = state.hosts.entry(host).or_default();
            entry.found = Some((found, Instant::now()));
            entry.asked = false;
        }
    }
}

/// The addresses of host names, for all threads of a node; see the
/// [module](self). A clone answers from the same names.
#[derive(Clone)]
pub struct Names {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.shared.state();
        f.debug_struct("Names")
            .field("hosts", &state.hosts.len())
            .field("queued", &state.queue.len())
            .finish()
    }
}

impl Default for Names {
    fn default() -> Self {
        Self::new()
    }
}

impl Names {
    /// Names that are looked up with the resolver of the operating system.
    pub fn new() -> Self {
        Self::with_resolver(Box::new(resolve), REFRESH)
    }

    /// Names that are looked up with `resolve`, and again when an answer
    /// is older than `refresh`.
    pub fn with_resolver(resolve: Resolver, refresh: Duration) -> Self {
        let shared = Shared {
            state: Mutex::default(),
            resolve,
            refresh,
        };
        Self {
            shared: Arc::new(shared),
        }
    }

    /// The address of `host`, without waiting for anything: the answer is
    /// [`Answer::Wait`] while the name is looked up for the first time.
    pub fn lookup(&self, host: &str) -> Answer {
        if let Ok(ip) = host.parse() {
            return Answer::At(ip);
        }
        let mut state = self.shared.state();
        let entry = state.hosts.entry(host.to_owned()).or_default();
        let (answer, again) = match &entry.found {
            None => (Answer::Wait, true),
            Some((Ok(ip), since)) => (Answer::At(*ip), since.elapsed() >= self.shared.refresh),
            Some((Err(error), _)) => (Answer::Failed(error.clone()), true),
        };
        if again && !entry.asked {
            entry.asked = true;
            state.queue.push_back(host.to_owned());
            if !state.running {
                state.running = true;
                let shared = Arc::clone(&self.shared);
                let spawned = thread::Builder::new()
                    .name("scdb-names".to_owned())
                    .spawn(move || shared.run());
                if let Err(error) = spawned {
                    // Asked for again, it is tried again.
                    state.running = false;
                    state.queue.clear();
                    if let Some(entry) = state.hosts.get_mut(host) {
                        entry.asked = false;
                    }
                    return Answer::Failed(format!("no thread to look it up: {error}"));
                }
            }
        }
        answer
    }

    /// The address of `host`, looked up on the thread that calls, which
    /// waits for the resolver: for the start of the server, before
    /// anything is served. The answer is kept for [`lookup`](Self::lookup).
    pub fn lookup_now(&self, host: &str) -> io::Result<IpAddr> {
        if let Ok(ip) = host.parse() {
            return Ok(ip);
        }
        let found = (self.shared.resolve)(host);
        let kept = match &found {
            Ok(ip) => Ok(*ip),
            Err(error) => Err(error.to_string()),
        };
        let mut state = self.shared.state();
        let entry = state.hosts.entry(host.to_owned()).or_default();
        entry.found = Some((kept, Instant::now()));
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn eventually(names: &Names, host: &str) -> Answer {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let answer = names.lookup(host);
            if answer != Answer::Wait || Instant::now() > until {
                return answer;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn an_address_is_never_looked_up() {
        let names = Names::with_resolver(Box::new(|_| panic!("looked up")), REFRESH);
        let v4: IpAddr = "10.1.2.3".parse().unwrap();
        let v6: IpAddr = "::1".parse().unwrap();
        assert_eq!(names.lookup("10.1.2.3"), Answer::At(v4));
        assert_eq!(names.lookup("::1"), Answer::At(v6));
        assert_eq!(names.lookup_now("10.1.2.3").unwrap(), v4);
    }

    #[test]
    fn a_slow_lookup_does_not_hold_up_the_thread_that_asks() {
        let slow = Duration::from_millis(1500);
        let count = Arc::new(AtomicU32::new(0));
        let calls = Arc::clone(&count);
        let resolve = move |_: &str| {
            calls.fetch_add(1, Ordering::SeqCst);
            thread::sleep(slow);
            Ok(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)))
        };
        let names = Names::with_resolver(Box::new(resolve), REFRESH);
        let begun = Instant::now();
        // Asked as a shard does, again and again; and for a second name
        // that waits behind the first.
        for _ in 0..100 {
            assert_eq!(names.lookup("slow.example"), Answer::Wait);
            assert_eq!(names.lookup("other.example"), Answer::Wait);
        }
        let asking = begun.elapsed();
        assert!(asking < slow / 3, "asking took {asking:?}");
        let found = Answer::At(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)));
        assert_eq!(eventually(&names, "slow.example"), found);
        assert!(begun.elapsed() >= slow);
        assert_eq!(eventually(&names, "other.example"), found);
        // One lookup per name, however often it was asked for.
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(names.lookup("slow.example"), found);
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_name_that_is_not_found_is_looked_up_again() {
        let count = Arc::new(AtomicU32::new(0));
        let calls = Arc::clone(&count);
        let resolve = move |_: &str| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Err(io::Error::new(io::ErrorKind::NotFound, "no such host")),
            _ => Ok(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        };
        let names = Names::with_resolver(Box::new(resolve), REFRESH);
        assert_eq!(names.lookup("late.example"), Answer::Wait);
        // The failure is said once it is known, and asking for it starts
        // the next lookup.
        let failed = eventually(&names, "late.example");
        assert_eq!(failed, Answer::Failed("no such host".to_owned()));
        let until = Instant::now() + Duration::from_secs(10);
        while names.lookup("late.example") != Answer::At(IpAddr::V4(Ipv4Addr::LOCALHOST)) {
            assert!(Instant::now() < until, "never found");
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn an_old_answer_is_given_and_looked_up_again() {
        let count = Arc::new(AtomicU32::new(0));
        let calls = Arc::clone(&count);
        let resolve = move |_: &str| {
            let nth = calls.fetch_add(1, Ordering::SeqCst) as u8;
            Ok(IpAddr::V4(Ipv4Addr::new(10, 0, 0, nth)))
        };
        let names = Names::with_resolver(Box::new(resolve), Duration::ZERO);
        let first = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 0));
        assert_eq!(names.lookup_now("moves.example").unwrap(), first);
        // What it has, at once; what the name points to now, a little later.
        assert_eq!(names.lookup("moves.example"), Answer::At(first));
        let until = Instant::now() + Duration::from_secs(10);
        while names.lookup("moves.example") == Answer::At(first) {
            assert!(Instant::now() < until, "never looked up again");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn what_the_start_looked_up_is_there_for_the_threads() {
        let resolve = |host: &str| match host {
            "known.example" => Ok(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9))),
            _ => Err(io::Error::new(io::ErrorKind::NotFound, "no such host")),
        };
        let names = Names::with_resolver(Box::new(resolve), REFRESH);
        let found = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 9));
        assert_eq!(names.lookup_now("known.example").unwrap(), found);
        assert_eq!(names.clone().lookup("known.example"), Answer::At(found));
        assert!(names.lookup_now("unknown.example").is_err());
    }
}
