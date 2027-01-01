//! Integration tests: start the real server binary and talk to it over TCP.
//!
//! The server needs io_uring, so these tests exist only on Linux. On Linux
//! hosts where io_uring is blocked (for example by a container seccomp
//! profile) they are skipped with a message, unless
//! `SHARDCOREDB_REQUIRE_IO_URING` is set, in which case they fail; CI sets it
//! so that a silent skip cannot pass for a green run.
#![cfg(target_os = "linux")]

mod common;

use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, expect, expect_eof, info, read_exact, replicated, roundtrip};
use common::script::{bulk, request};
use common::silence;

/// A pipeline of `count` SET/GET/DEL/GET rounds on distinct keys, and the
/// replies it must produce.
fn pipeline(count: usize, tag: &str) -> (Vec<u8>, Vec<u8>) {
    let mut requests = Vec::new();
    let mut replies = Vec::new();
    for i in 0..count {
        let key = format!("{tag}:key:{i}").into_bytes();
        let value = format!("{tag}:value:{i}:{}", "x".repeat(i % 50)).into_bytes();
        requests.extend(request(&[b"SET", &key, &value]));
        replies.extend_from_slice(b"+OK\r\n");
        requests.extend(request(&[b"GET", &key]));
        replies.extend(bulk(&value));
        requests.extend(request(&[b"DEL", &key]));
        replies.extend_from_slice(b":1\r\n");
        requests.extend(request(&[b"GET", &key]));
        replies.extend_from_slice(b"$-1\r\n");
    }
    (requests, replies)
}

#[test]
fn ping_set_get_del() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
    roundtrip(&mut c, &[b"PING", b"hello"], b"$5\r\nhello\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"v1"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$2\r\nv1\r\n");
    roundtrip(&mut c, &[b"set", b"k", b"v2"], b"+OK\r\n");
    roundtrip(&mut c, &[b"get", b"k"], b"$2\r\nv2\r\n");
    roundtrip(&mut c, &[b"SET", b"empty", b""], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"empty"], b"$0\r\n\r\n");
    roundtrip(&mut c, &[b"SET", b"bin\r\n\0", b"\0\r\n\xff"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"bin\r\n\0"], b"$4\r\n\0\r\n\xff\r\n");
    roundtrip(&mut c, &[b"DEL", b"k", b"empty", b"missing"], b":2\r\n");
    roundtrip(&mut c, &[b"DEL", b"k"], b":0\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
}

#[test]
fn data_is_shared_between_connections() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut a = server.connect();
    let mut b = server.connect();

    roundtrip(&mut a, &[b"SET", b"shared", b"from-a"], b"+OK\r\n");
    roundtrip(&mut b, &[b"GET", b"shared"], b"$6\r\nfrom-a\r\n");
    roundtrip(&mut b, &[b"DEL", b"shared"], b":1\r\n");
    roundtrip(&mut a, &[b"GET", b"shared"], b"$-1\r\n");
}

#[test]
fn errors_keep_the_connection_usable() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    roundtrip(
        &mut c,
        &[b"FLUSHALL", b"ASYNC"],
        b"-ERR unknown command 'FLUSHALL', with args beginning with: 'ASYNC' \r\n",
    );
    roundtrip(
        &mut c,
        &[b"GET"],
        b"-ERR wrong number of arguments for 'get' command\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"k", b"v", b"GET"],
        b"-ERR syntax error\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"k", b"v", b"PX", b"0"],
        b"-ERR invalid expire time in 'set' command\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn set_conditions_and_expiry() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    // NX and XX.
    roundtrip(&mut c, &[b"SET", b"k", b"1", b"XX"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"1", b"NX"], b"+OK\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"2", b"NX"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"3", b"XX"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$1\r\n3\r\n");

    // SET NX PX as a lock with a time limit: the second owner is refused
    // until the first one's time is up.
    let started = Instant::now();
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"a", b"NX", b"PX", b"300"],
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"b", b"NX", b"PX", b"300"],
        b"$-1\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\na\r\n");
    assert!(
        started.elapsed() < Duration::from_millis(300),
        "the test machine is too slow for this test's timing"
    );
    thread::sleep(Duration::from_millis(320));
    roundtrip(&mut c, &[b"GET", b"lock"], b"$-1\r\n");
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"b", b"NX", b"PX", b"60000"],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\nb\r\n");

    // Seconds, and absolute Unix times.
    roundtrip(&mut c, &[b"SET", b"ex", b"v", b"EX", b"100"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"ex"], b"$1\r\nv\r\n");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let future = (now_ms + 60_000).to_string();
    let past = (now_ms - 1_000).to_string();
    roundtrip(
        &mut c,
        &[b"SET", b"at", b"v", b"PXAT", future.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"at"], b"$1\r\nv\r\n");
    roundtrip(
        &mut c,
        &[b"SET", b"at", b"v", b"PXAT", past.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"at"], b"$-1\r\n");
    let past_s = (now_ms / 1000 - 1).to_string();
    roundtrip(
        &mut c,
        &[b"SET", b"ex", b"v", b"EXAT", past_s.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"ex"], b"$-1\r\n");

    // A plain SET removes the time limit.
    roundtrip(&mut c, &[b"SET", b"lock", b"c", b"PX", b"100"], b"+OK\r\n");
    roundtrip(&mut c, &[b"SET", b"lock", b"d"], b"+OK\r\n");
    thread::sleep(Duration::from_millis(120));
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\nd\r\n");
}

/// Reads an integer reply.
fn integer(stream: &mut TcpStream, args: &[&[u8]]) -> i64 {
    stream.write_all(&request(args)).unwrap();
    let mut line = String::new();
    let mut byte = [0u8; 1];
    while !line.ends_with("\r\n") {
        read_exact(stream, &mut byte).unwrap();
        line.push(byte[0] as char);
    }
    line.strip_prefix(':')
        .and_then(|rest| rest.trim_end().parse().ok())
        .unwrap_or_else(|| panic!("not an integer reply to {args:?}: {line:?}"))
}

#[test]
fn time_limits_and_counters() {
    // Several threads, so that most keys below are served by another thread
    // than the one the connection is on.
    let Some(server) = Server::start(&["--threads", "3"]) else {
        return;
    };
    let mut c = server.connect();

    // Counters keep the time limit of their key.
    roundtrip(&mut c, &[b"INCR", b"hits"], b":1\r\n");
    roundtrip(&mut c, &[b"INCRBY", b"hits", b"41"], b":42\r\n");
    roundtrip(&mut c, &[b"DECR", b"hits"], b":41\r\n");
    roundtrip(&mut c, &[b"DECRBY", b"hits", b"-9"], b":50\r\n");
    roundtrip(&mut c, &[b"TTL", b"hits"], b":-1\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"hits", b"100"], b":1\r\n");
    roundtrip(&mut c, &[b"INCR", b"hits"], b":51\r\n");
    let left = integer(&mut c, &[b"PTTL", b"hits"]);
    assert!((90_000..=100_000).contains(&left), "PTTL {left}");
    assert_eq!(integer(&mut c, &[b"TTL", b"hits"]), 100);
    roundtrip(&mut c, &[b"SET", b"hits", b"x", b"KEEPTTL"], b"+OK\r\n");
    assert_eq!(integer(&mut c, &[b"TTL", b"hits"]), 100);
    roundtrip(
        &mut c,
        &[b"INCR", b"hits"],
        b"-ERR value is not an integer or out of range\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"big", b"9223372036854775807"],
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        &[b"INCR", b"big"],
        b"-ERR increment or decrement would overflow\r\n",
    );

    // PERSIST, and the conditions of EXPIRE.
    roundtrip(&mut c, &[b"PERSIST", b"hits"], b":1\r\n");
    roundtrip(&mut c, &[b"PERSIST", b"hits"], b":0\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"hits", b"100", b"XX"], b":0\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"hits", b"100", b"NX"], b":1\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"hits", b"50", b"GT"], b":0\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"hits", b"50", b"LT"], b":1\r\n");
    assert_eq!(integer(&mut c, &[b"TTL", b"hits"]), 50);
    roundtrip(&mut c, &[b"TTL", b"missing"], b":-2\r\n");
    roundtrip(&mut c, &[b"PTTL", b"missing"], b":-2\r\n");

    // SETEX, PSETEX and keys that run out of time.
    roundtrip(&mut c, &[b"SETEX", b"s", b"100", b"v"], b"+OK\r\n");
    // Three keys that live 150 ms are counted while they are there. How
    // long the commands take is the machine's business, so the count says
    // what it shows: every key must be there if the count was answered
    // before the time of the first can be up. When the machine was too
    // busy for that, the count says nothing and the keys are set again.
    const BRIEF: Duration = Duration::from_millis(150);
    // What the clocks of the test and of the server may differ by in the
    // time the keys live.
    const CLOCKS: Duration = Duration::from_millis(50);
    for round in 1.. {
        let sent = Instant::now();
        roundtrip(&mut c, &[b"PSETEX", b"p", b"150", b"v"], b"+OK\r\n");
        roundtrip(&mut c, &[b"SET", b"e", b"v"], b"+OK\r\n");
        roundtrip(&mut c, &[b"PEXPIRE", b"e", b"150"], b":1\r\n");
        roundtrip(&mut c, &[b"SET", b"n", b"7", b"PX", b"150"], b"+OK\r\n");
        let there = integer(&mut c, &[b"EXISTS", b"s", b"p", b"e", b"n", b"p", b"none"]);
        let answered = sent.elapsed();
        if answered + CLOCKS < BRIEF {
            assert_eq!(there, 5, "{answered:?} after the first key was set");
            break;
        }
        assert!((1..=5).contains(&there), "EXISTS: {there}");
        assert!(round < 20, "the keys were never counted in time");
    }
    thread::sleep(Duration::from_millis(170));
    roundtrip(
        &mut c,
        &[b"EXISTS", b"s", b"p", b"e", b"n", b"p", b"none"],
        b":1\r\n",
    );
    roundtrip(
        &mut c,
        &[b"MGET", b"s", b"p", b"e"],
        b"*3\r\n$1\r\nv\r\n$-1\r\n$-1\r\n",
    );
    roundtrip(&mut c, &[b"PTTL", b"p"], b":-2\r\n");
    roundtrip(&mut c, &[b"PERSIST", b"e"], b":0\r\n");
    roundtrip(&mut c, &[b"EXPIRE", b"e", b"10"], b":0\r\n");
    // A counter whose key ran out of time starts over, without a limit.
    roundtrip(&mut c, &[b"INCR", b"n"], b":1\r\n");
    roundtrip(&mut c, &[b"TTL", b"n"], b":-1\r\n");

    // A time that has passed deletes the key.
    roundtrip(&mut c, &[b"EXPIRE", b"s", b"0"], b":1\r\n");
    roundtrip(&mut c, &[b"EXISTS", b"s"], b":0\r\n");
    roundtrip(&mut c, &[b"PEXPIREAT", b"n", b"1"], b":1\r\n");
    roundtrip(&mut c, &[b"GET", b"n"], b"$-1\r\n");
}

/// Keys that run out of time and are never asked for again are removed by
/// the sweep, also while no client sends anything.
#[test]
fn expired_keys_are_swept_while_the_server_is_idle() {
    const KEYS: usize = 30_000;
    // One thread, so that `DEBUG KEYS` counts every key.
    let Some(server) = Server::start(&["--threads", "1"]) else {
        return;
    };
    let mut c = server.connect();

    let mut requests = Vec::new();
    for i in 0..KEYS {
        let key = format!("volatile:{i}").into_bytes();
        requests.extend(request(&[b"SET", &key, b"value", b"PX", b"400"]));
    }
    for i in 0..100 {
        let key = format!("lasting:{i}").into_bytes();
        requests.extend(request(&[b"SET", &key, b"value"]));
        let key = format!("later:{i}").into_bytes();
        requests.extend(request(&[b"SET", &key, b"value", b"EX", b"1000"]));
    }
    let mut writer = c.try_clone().unwrap();
    let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
    expect(&mut c, &b"+OK\r\n".repeat(KEYS + 200));
    writing.join().unwrap();

    let stored = integer(&mut c, &[b"DEBUG", b"KEYS"]) as usize;
    assert!(
        stored > 200 && stored <= KEYS + 200,
        "{stored} keys stored right after writing them"
    );

    // Nothing reads the keys. Asking for the count every now and then is
    // all the traffic there is.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        thread::sleep(Duration::from_millis(100));
        let stored = integer(&mut c, &[b"DEBUG", b"KEYS"]);
        if stored == 200 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{stored} keys are still stored long after {KEYS} of them expired"
        );
    }
    roundtrip(&mut c, &[b"GET", b"lasting:7"], b"$5\r\nvalue\r\n");
    roundtrip(&mut c, &[b"GET", b"later:7"], b"$5\r\nvalue\r\n");
    roundtrip(&mut c, &[b"EXISTS", b"volatile:7"], b":0\r\n");
}

/// Deleting most keys leaves dead bytes in the log. The cleaner runs on the
/// event loop, also while no client sends anything, and gives the segments
/// back; `INFO` reports the live bytes, the dead bytes and the segments.
#[test]
fn the_log_is_cleaned_while_the_server_is_idle() {
    const KEYS: usize = 120_000;
    let Some(server) = Server::start(&["--threads", "1"]) else {
        return;
    };
    let mut c = server.connect();
    let count = |c: &mut TcpStream, name: &str| -> u64 {
        info(c, "memory", name)
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    };
    let pipeline = |c: &mut TcpStream, requests: Vec<u8>, replies: Vec<u8>| {
        let mut writer = c.try_clone().unwrap();
        let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
        expect(c, &replies);
        writing.join().unwrap();
    };

    let value = [b'v'; 100];
    let mut requests = Vec::new();
    for i in 0..KEYS {
        let key = format!("key:{i}").into_bytes();
        requests.extend(request(&[b"SET", &key, &value]));
    }
    pipeline(&mut c, requests, b"+OK\r\n".repeat(KEYS));

    let full_segments = count(&mut c, "log_segments");
    let full_live = count(&mut c, "log_live_bytes");
    let full_memory = count(&mut c, "used_memory");
    assert!(
        full_live > (KEYS * value.len()) as u64,
        "{full_live} live bytes for {KEYS} values of {} bytes",
        value.len()
    );
    assert!(
        full_segments >= 12,
        "{full_segments} segments hold the keys"
    );
    // Nothing was overwritten or deleted: the only bytes that hold no item
    // are the ends of the full segments, each too short for the next item.
    let unused = count(&mut c, "log_dead_bytes");
    assert!(
        unused < full_segments * 200,
        "{unused} dead bytes in {full_segments} segments before anything was deleted"
    );

    // Nine keys in ten go, spread over every segment.
    let mut requests = Vec::new();
    let mut deleted = 0;
    for i in (0..KEYS).filter(|i| i % 10 != 0) {
        let key = format!("key:{i}").into_bytes();
        requests.extend(request(&[b"DEL", &key]));
        deleted += 1;
    }
    pipeline(&mut c, requests, b":1\r\n".repeat(deleted));
    let live = count(&mut c, "log_live_bytes");
    assert!(
        live >= full_live / 10 && live < full_live / 9,
        "{live} of {full_live} bytes are live after nine keys in ten went"
    );

    // Asking for the numbers every now and then is all the traffic there is.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        thread::sleep(Duration::from_millis(100));
        let segments = count(&mut c, "log_segments");
        let dead = count(&mut c, "log_dead_bytes");
        // The cleaner stops when the garbage in full segments is down to
        // a fifth of the log or one segment, whichever is more; the segment
        // new writes go to is not cleaned while it is open.
        if segments <= full_segments / 2 && dead <= 9 << 18 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{segments} of {full_segments} segments and {dead} dead bytes are still held \
             long after the keys were deleted"
        );
    }
    assert_eq!(count(&mut c, "log_live_bytes"), live);
    let memory = count(&mut c, "used_memory");
    assert!(
        memory < full_memory,
        "used_memory was {full_memory} and is {memory} after cleaning"
    );
    assert_eq!(integer(&mut c, &[b"DEBUG", b"KEYS"]) as usize, KEYS / 10);
    roundtrip(&mut c, &[b"GET", b"key:119990"], &bulk(&value));
    roundtrip(&mut c, &[b"GET", b"key:119991"], b"$-1\r\n");
}

/// What clients send when they connect: none of it may fail, except asking
/// for RESP3, which must be refused the way clients expect.
#[test]
fn connection_handshake_commands() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    let version = env!("CARGO_PKG_VERSION");
    let hello = format!(
        "*14\r\n$6\r\nserver\r\n$11\r\nshardcoredb\r\n$7\r\nversion\r\n${}\r\n{version}\r\n\
         $5\r\nproto\r\n:2\r\n$2\r\nid\r\n:0\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
         $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n",
        version.len()
    );
    roundtrip(&mut c, &[b"HELLO"], hello.as_bytes());
    roundtrip(&mut c, &[b"HELLO", b"2"], hello.as_bytes());
    roundtrip(
        &mut c,
        &[b"HELLO", b"2", b"SETNAME", b"test"],
        hello.as_bytes(),
    );
    roundtrip(
        &mut c,
        &[b"HELLO", b"3"],
        b"-NOPROTO sorry, this protocol version is not supported.\r\n",
    );

    roundtrip(&mut c, &[b"COMMAND"], b"*0\r\n");
    roundtrip(&mut c, &[b"COMMAND", b"DOCS"], b"*0\r\n");
    roundtrip(
        &mut c,
        &[b"CLIENT", b"SETINFO", b"LIB-NAME", b"test"],
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        &[b"CLIENT", b"SETINFO", b"LIB-VER", b"1.0"],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"CLIENT", b"SETNAME", b"test"], b"+OK\r\n");

    // The connection is in a normal state afterwards.
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn inline_commands() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    c.write_all(b"PING\r\nSET inline value\r\n\r\nGET inline\r\n")
        .unwrap();
    expect(&mut c, b"+PONG\r\n+OK\r\n$5\r\nvalue\r\n");
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    let (requests, replies) = pipeline(5_000, "pipe");
    // Write from another thread: the pipeline is larger than the socket
    // buffers, so the replies must be read while it is still being written.
    let mut writer = c.try_clone().unwrap();
    let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
    expect(&mut c, &replies);
    writing.join().unwrap();
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn request_split_across_reads() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    // One byte per segment, with pauses so the server sees separate reads.
    let (requests, replies) = pipeline(3, "split");
    for byte in &requests {
        c.write_all(&[*byte]).unwrap();
        thread::sleep(Duration::from_micros(300));
    }
    expect(&mut c, &replies);

    // Pauses at the awkward places: inside a length line, between CR and LF,
    // inside a payload.
    for part in [
        &b"*3\r"[..],
        b"\n$3\r\nSE",
        b"T\r\n$",
        b"1",
        b"0\r\nsplit:slow",
        b"\r",
        b"\n$5\r\nva",
        b"lue\r\n*2\r\n$3\r\nGET\r\n$10\r\nsplit:slo",
    ] {
        c.write_all(part).unwrap();
        thread::sleep(Duration::from_millis(20));
    }
    // Nothing but the SET can have been answered so far.
    expect(&mut c, b"+OK\r\n");
    c.write_all(b"w\r\n").unwrap();
    expect(&mut c, b"$5\r\nvalue\r\n");
}

/// With two 8-byte receive buffers every request spans several buffers and
/// the buffer ring keeps running dry, so this covers reassembly as well as
/// re-arming the receive after the kernel ran out of buffers.
#[test]
fn tiny_receive_buffers() {
    let Some(server) = Server::start(&["--recv-buffers", "2", "--recv-buffer-size", "8"]) else {
        return;
    };

    let clients: Vec<_> = (0..8)
        .map(|id| {
            let mut c = server.connect();
            thread::spawn(move || {
                let (requests, replies) = pipeline(300, &format!("tiny{id}"));
                let mut writer = c.try_clone().unwrap();
                let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
                expect(&mut c, &replies);
                writing.join().unwrap();
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
}

#[test]
fn large_values() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    // A replicated server takes requests up to a little under 4 MiB: a log
    // entry has to fit into a message to another node.
    let len = if replicated() { 3 } else { 4 } * 1024 * 1024u32;
    let value: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    roundtrip(&mut c, &[b"SET", b"big", &value], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"big"], &bulk(&value));

    // Ask for far more than the socket buffers hold before reading any of
    // it, so the server has to send its reply in several pieces.
    let rounds = 16;
    c.write_all(&request(&[b"GET", b"big"]).repeat(rounds))
        .unwrap();
    thread::sleep(Duration::from_millis(200));
    let reply = bulk(&value);
    for _ in 0..rounds {
        expect(&mut c, &reply);
    }
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn many_concurrent_connections() {
    let Some(server) = Server::start(&[]) else {
        return;
    };

    let clients: Vec<_> = (0..64)
        .map(|id| {
            let mut c = server.connect();
            thread::spawn(move || {
                let key = format!("conn:{id}").into_bytes();
                for round in 0..200 {
                    let value = format!("{id}:{round}").into_bytes();
                    roundtrip(&mut c, &[b"SET", &key, &value], b"+OK\r\n");
                    roundtrip(&mut c, &[b"GET", &key], &bulk(&value));
                }
                roundtrip(&mut c, &[b"DEL", &key], b":1\r\n");
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
}

#[test]
fn protocol_error_is_reported_and_closes_the_connection() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut bystander = server.connect();
    let mut c = server.connect();

    // Requests before the invalid one are answered; those after it are not.
    c.write_all(b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n:1\r\n*1\r\n$4\r\nPING\r\n")
        .unwrap();
    expect(
        &mut c,
        b"+PONG\r\n-ERR Protocol error: expected '$', got ':'\r\n",
    );
    expect_eof(&mut c);

    roundtrip(&mut bystander, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn half_closed_client_still_gets_its_replies() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let baseline = server.open_fds();
    let mut c = server.connect();

    let (requests, replies) = pipeline(200, "half");
    c.write_all(&requests).unwrap();
    c.shutdown(Shutdown::Write).unwrap();
    expect(&mut c, &replies);
    expect_eof(&mut c);
    server.wait_for_open_fds(baseline);
}

#[test]
fn client_disconnects() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    // Sockets are counted, not descriptors: a server that has just started
    // can have a descriptor open for an instant that is not a client's
    // (see `open_sockets`), and a count of all of them taken at that
    // moment is one too high.
    let baseline = server.open_sockets();
    let mut survivor = server.connect();
    roundtrip(
        &mut survivor,
        &[b"SET", b"big", &vec![b'x'; 1024 * 1024]],
        b"+OK\r\n",
    );
    let with_survivor = server.open_sockets();
    assert_eq!(with_survivor, baseline + 1);
    // What the server may have open at the end, of any kind.
    let descriptors = server.open_fds();

    // Idle connection closed.
    drop(server.connect());

    // Closed in the middle of a request; the complete request before it is
    // still executed.
    let mut c = server.connect();
    c.write_all(
        b"*3\r\n$3\r\nSET\r\n$4\r\nleft\r\n$1\r\n1\r\n*3\r\n$3\r\nSET\r\n$5\r\nright\r\n$10\r\nabc",
    )
    .unwrap();
    drop(c);

    // Closed without reading the replies, while the server still has
    // megabytes queued for it. Unread input makes the close a reset.
    for _ in 0..4 {
        let mut c = server.connect();
        c.write_all(&request(&[b"GET", b"big"]).repeat(64)).unwrap();
        thread::sleep(Duration::from_millis(20));
        drop(c);
    }

    // Many short-lived connections, so connection slots are reused.
    for i in 0..300 {
        let mut c = server.connect();
        if i % 3 != 0 {
            roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
        }
        if i % 3 == 2 {
            c.write_all(b"*1\r\n$4\r\nPI").unwrap();
        }
    }

    // The server has closed every one of those sockets and still works.
    server.wait_for_open_sockets(with_survivor);
    server.wait_for_open_fds(descriptors);
    roundtrip(&mut survivor, &[b"GET", b"left"], b"$1\r\n1\r\n");
    roundtrip(&mut survivor, &[b"GET", b"right"], b"$-1\r\n");
    let mut newcomer = server.connect();
    roundtrip(&mut newcomer, &[b"PING"], b"+PONG\r\n");
}

/// `INFO` names how the kernel runs the completion work of the threads'
/// rings: deferred to the thread on Linux 6.1 and later, cooperative on 6.0.
#[test]
fn info_names_how_completion_work_is_run() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();
    let task_run = info(&mut c, "server", "io_uring_task_run");
    assert!(
        matches!(task_run.as_str(), "deferred" | "cooperative"),
        "unexpected io_uring_task_run: {task_run}"
    );
}

/// The bulk string that answers `args`.
fn text(stream: &mut TcpStream, args: &[&[u8]]) -> String {
    stream.write_all(&request(args)).unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n") {
        let mut byte = [0];
        read_exact(stream, &mut byte).unwrap();
        head.push(byte[0]);
    }
    let head = String::from_utf8(head).unwrap();
    let len = head.trim_end().strip_prefix('$').expect("a bulk string");
    let mut text = vec![0; len.parse::<usize>().unwrap() + 2];
    read_exact(stream, &mut text).unwrap();
    String::from_utf8(text).unwrap()
}

/// `DEBUG CONNECTIONS` shows a command of which a part has arrived, and
/// that the server goes on reading from that connection. In a transaction
/// there is no such thing.
#[test]
fn debug_connections_shows_what_is_held_for_a_connection() {
    let Some(server) = Server::start(&["--threads", "1"]) else {
        return;
    };
    let mut half = server.connect();
    half.write_all(b"*2\r\n$4\r\nPING\r\n$10\r\n01234").unwrap();
    let peer = format!("peer={} ", half.local_addr().unwrap());
    let mut c = server.connect();
    let deadline = Instant::now() + Duration::from_secs(20);
    let line = loop {
        let said = text(&mut c, &[b"DEBUG", b"CONNECTIONS"]);
        assert!(said.starts_with("thread=0 ring="), "{said}");
        assert!(said.contains(" connections=2 "), "{said}");
        let line = said.lines().find(|line| line.starts_with(&peer));
        let line = line.expect("the connection is listed").to_owned();
        if !line.contains(" unparsed=0 ") {
            break line;
        }
        assert!(Instant::now() < deadline, "{line}");
    };
    for held in [
        "unparsed=24 needed=31 ",
        " results_awaited=0 ",
        " paused=0 ",
        " recv_armed=1 ",
        " send_in_flight=0 ",
    ] {
        assert!(line.contains(held), "{held:?} is not in {line}");
    }
    half.write_all(b"56789\r\n").unwrap();
    expect(&mut half, b"$10\r\n0123456789\r\n");

    // A replicated node has no transactions.
    if replicated() {
        return;
    }
    roundtrip(&mut c, &[b"MULTI"], b"+OK\r\n");
    roundtrip(&mut c, &[b"DEBUG", b"CONNECTIONS"], b"+QUEUED\r\n");
    roundtrip(
        &mut c,
        &[b"EXEC"],
        b"*1\r\n-ERR Command not allowed inside a transaction\r\n",
    );
}

/// What a test says when it has waited too long: a reply that comes late is
/// told from one that never comes, and one that comes by itself from one
/// that comes when the server is asked something else.
#[test]
fn a_late_reply_is_told_from_one_that_never_comes() {
    let Some(server) = Server::start(&["--threads", "2"]) else {
        return;
    };
    let second = Duration::from_secs(1);

    let mut late = server.connect();
    roundtrip(&mut late, &[b"PING"], b"+PONG\r\n");
    server.stand_still();
    late.write_all(&request(&[b"PING"])).unwrap();
    let said = thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(3 * second);
            server.signal(libc::SIGCONT);
        });
        silence::explain_within(&late, Instant::now(), 20 * second, second)
    });
    assert!(said.starts_with("LATE: the reply came after "), "{said}");
    assert!(said.ends_with(" by itself"), "{said}");
    expect(&mut late, b"+PONG\r\n");

    let mut never = server.connect();
    never.write_all(b"*1\r\n$4\r\nPI").unwrap();
    let began = Instant::now();
    let said = silence::explain_within(&never, began, second / 10, second / 10);
    assert!(said.starts_with("NEVER"), "{said}");
    let addr = server.addr;
    let client = never.local_addr().unwrap();
    let looked = silence::looked_at(server.pid(), Some((client, addr)), began);
    assert!(
        looked.contains("0 bytes received that the process has not read"),
        "{looked}"
    );
    let asked = silence::asked(server.pid(), addr, Some(client));
    assert!(asked.contains("<- this one"), "{asked}");
    assert!(asked.contains(" unparsed=10 "), "{asked}");
}
