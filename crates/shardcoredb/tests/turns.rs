//! Integration tests of the turns of connections: what one connection may
//! have handled before the others of its thread are served, and that a
//! connection stopped at the end of its turn always goes on.
//!
//! What a request waited for is measured in commands the server executed
//! meanwhile, not in time. The server stands still while the requests are
//! sent, so that all of them wait for it when it goes on, however the
//! clients are scheduled.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread;
use std::time::Duration;

use common::process::{IO_TIMEOUT, Server, expect, replicated, roundtrip};
use common::script::{bulk, request};

/// The limits of a turn in bytes and commands, as in `worker.rs` and in
/// docs/architecture.md.
const TURN_BYTES: usize = 1024 * 1024;
const TURN_COMMANDS: usize = 4096;
/// The turns of every other connection a request may wait for.
const TURNS: usize = 3;

/// Writes as much of `data` as the sockets take while the server stands
/// still; returns how much that was.
fn fill(stream: &mut TcpStream, data: &[u8]) -> usize {
    stream.set_nonblocking(true).unwrap();
    let (mut sent, mut full) = (0, 0);
    while sent < data.len() && full < 5 {
        match stream.write(&data[sent..]) {
            Ok(count) => (sent, full) = (sent + count, 0),
            // The buffers may still grow.
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                full += 1;
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("{error}"),
        }
    }
    stream.set_nonblocking(false).unwrap();
    sent
}

/// On a busy machine it can take a while until a client whose requests are
/// behind those of others gets further.
fn be_patient(stream: &TcpStream) {
    stream.set_read_timeout(Some(6 * IO_TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(6 * IO_TIMEOUT)).unwrap();
}

/// `floods` connections have sent everything they can, and two others ask how
/// many of their commands have been executed: one asked before them, one
/// after. (Which of the sockets with data it turns to first is up to the
/// kernel.)
fn a_request_next_to(floods: usize, filler: usize, args: &[&str]) {
    let context = format!("{floods} floods, values of {filler} bytes, {args:?}");
    let Some(server) = Server::start(&[&["--threads", "1"], args].concat()) else {
        return;
    };
    // `INCR` counts; the `SET` in front of it, if any, adds bytes.
    let mut round = Vec::new();
    let mut commands = 1;
    if filler > 0 {
        round.extend(request(&[b"SET", b"filler", &vec![b'.'; filler]]));
        commands += 1;
    }
    round.extend(request(&[b"INCR", b"n"]));
    let counts = (TURN_COMMANDS / commands)
        .min(TURN_BYTES / (round.len() + commands * (TURN_BYTES / TURN_COMMANDS)))
        + 1;
    let rounds = (8 * 1024 * 1024 / round.len()).min(10 * counts);
    let input = round.repeat(rounds);

    let mut others = [server.connect(), server.connect()];
    for other in &mut others {
        roundtrip(other, &[b"SET", b"n", b"0"], b"+OK\r\n");
        be_patient(other);
    }
    let mut streams: Vec<TcpStream> = (0..floods).map(|_| server.connect()).collect();
    for stream in &mut streams {
        roundtrip(stream, &[b"PING"], b"+PONG\r\n");
        be_patient(stream);
    }
    server.stand_still();
    others[0].write_all(&request(&[b"GET", b"n"])).unwrap();
    let sent: Vec<usize> = streams.iter_mut().map(|s| fill(s, &input)).collect();
    others[1].write_all(&request(&[b"GET", b"n"])).unwrap();

    let executed = thread::scope(|scope| {
        for (stream, sent) in streams.iter().zip(sent) {
            let (mut writer, input) = (stream.try_clone().unwrap(), &input);
            scope.spawn(move || writer.write_all(&input[sent..]).unwrap());
            let context = &context;
            scope.spawn(move || {
                let mut last = 0;
                let mut lines = BufReader::new(stream).lines();
                for _ in 0..rounds {
                    if filler > 0 {
                        assert_eq!(lines.next().unwrap().unwrap(), "+OK", "{context}");
                    }
                    let line = lines.next().unwrap().unwrap();
                    let count: usize = line.strip_prefix(':').unwrap().parse().unwrap();
                    assert!(count > last, "{context}: {count} after {last}");
                    last = count;
                }
            });
        }
        server.signal(libc::SIGCONT);
        others.each_ref().map(|other| {
            let mut lines = BufReader::new(other).lines();
            assert!(lines.next().unwrap().unwrap().starts_with('$'));
            lines.next().unwrap().unwrap().parse::<usize>().unwrap()
        })
    });
    let all = floods * rounds;
    eprintln!("{context}: waited for {executed:?} of {all} commands, a turn is {counts}");
    for executed in executed {
        assert!(
            executed <= TURNS * counts * floods,
            "{context}: a request waited for {executed} of {all} commands"
        );
    }
    // Every command was executed, and once.
    let all = all.to_string();
    roundtrip(&mut others[0], &[b"GET", b"n"], &bulk(all.as_bytes()));
}

/// However much other connections have sent, a request is answered after a
/// few turns of each of them: also when one of them can take all receive
/// buffers of the thread.
#[test]
fn a_request_waits_for_a_few_turns_of_the_others() {
    // On a replicated node the commands wait for the log, which takes the
    // commands of a turn when it can.
    if replicated() {
        return;
    }
    for floods in [1, 8] {
        for filler in [0, 3_000] {
            for args in [&[][..], &["--recv-buffers", "64"], &["--recv-buffers", "4"]] {
                a_request_next_to(floods, filler, args);
            }
        }
    }
}

/// The commands of a connection, a little of everything for which one can
/// be stopped, and the replies.
fn mixed(tag: &str, rounds: usize) -> (Vec<u8>, Vec<u8>) {
    let keys: Vec<String> = (0..4).map(|key| format!("{tag}:{key}")).collect();
    let [a, b, c, d] = [0, 1, 2, 3].map(|key: usize| keys[key].as_bytes());
    let (mut input, mut output) = (Vec::new(), Vec::new());
    for round in 0..rounds {
        let text = format!("{tag}:{round}");
        let text = text.as_bytes();
        for _ in 0..8 {
            input.extend(b"PING\r\n");
            output.extend(b"+PONG\r\n");
        }
        input.extend(request(&[b"PING", text]));
        output.extend(bulk(text));
        input.extend(request(&[b"INCR", d]));
        output.extend(format!(":{}\r\n", round + 1).into_bytes());
        input.extend(request(&[b"MSET", a, text, b, b"2", c, b"3"]));
        output.extend(b"+OK\r\n");
        input.extend(request(&[b"MGET", c, a, b]));
        output.extend(b"*3\r\n");
        output.extend([bulk(b"3"), bulk(text), bulk(b"2")].concat());
        input.extend(request(&[b"DEL", b, c]));
        output.extend(b":2\r\n");
        input.extend(request(&[b"GET", b]));
        output.extend(b"$-1\r\n");
        if round % 300 == 299 {
            // More than a turn in one command, and more than the soft
            // limit in one reply.
            let large = vec![b'a' + (round / 300 % 26) as u8; 5 * TURN_BYTES / 4];
            input.extend(request(&[b"SET", b, &large]));
            output.extend(b"+OK\r\n");
            input.extend(request(&[b"GET", b]));
            output.extend(bulk(&large));
        }
    }
    (input, output)
}

/// A connection can be stopped because its turn is over, because its output
/// is full and because it waits for other threads, one after the other and
/// with its input or its end arriving at any of these times. It always goes
/// on, and answers everything in order.
fn every_connection_goes_on(args: &[&str]) {
    const CLIENTS: usize = 8;
    const ROUNDS: usize = 600;
    let Some(server) = Server::start(args) else {
        return;
    };
    let mut control = server.connect();
    roundtrip(&mut control, &[b"PING"], b"+PONG\r\n");
    let sockets = server.open_sockets();
    let mut clients: Vec<_> = (0..CLIENTS)
        .map(|id| (server.connect(), mixed(&format!("client:{id}"), ROUNDS)))
        .collect();
    for (stream, _) in &mut clients {
        roundtrip(stream, &[b"PING"], b"+PONG\r\n");
        be_patient(stream);
    }
    // Several turns of each are there at once. (Not as much as the sockets
    // take: TCP would wait longer and longer before it tries again.)
    server.stand_still();
    let sent: Vec<usize> = clients
        .iter_mut()
        .map(|(stream, (input, _))| fill(stream, &input[..TURN_BYTES]))
        .collect();
    server.signal(libc::SIGCONT);
    thread::scope(|scope| {
        for (id, ((mut stream, (input, output)), sent)) in clients.into_iter().zip(sent).enumerate()
        {
            scope.spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                let writing = thread::spawn(move || {
                    // Client 7 goes away in the middle.
                    let end = if id == 7 {
                        sent.max(input.len() / 2)
                    } else {
                        input.len()
                    };
                    let result = writer.write_all(&input[sent..end]);
                    // Every other client ends its side right behind its
                    // requests, which still get their replies.
                    if id % 2 == 0 {
                        writer.shutdown(Shutdown::Write).unwrap();
                    }
                    result
                });
                if id == 7 {
                    expect(&mut stream, &output[..output.len() / 8]);
                    stream.shutdown(Shutdown::Both).unwrap();
                    let _ = writing.join().unwrap();
                    return;
                }
                if id % 3 == 0 {
                    // Its output is full by now, or its turns are over.
                    thread::sleep(Duration::from_millis(300));
                }
                if id % 2 == 0 {
                    // All the replies, and then the end.
                    let mut got = Vec::new();
                    stream.read_to_end(&mut got).unwrap();
                    let same = got.iter().zip(&output).take_while(|(a, b)| a == b).count();
                    assert!(
                        got == output,
                        "client {id}: {} bytes of {}, the first {same} as expected",
                        got.len(),
                        output.len()
                    );
                    writing.join().unwrap().unwrap();
                } else {
                    expect(&mut stream, &output);
                    writing.join().unwrap().unwrap();
                    roundtrip(&mut stream, &[b"PING", b"end"], b"$3\r\nend\r\n");
                }
            });
        }
    });
    server.wait_for_open_sockets(sockets);
    roundtrip(&mut control, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn a_connection_goes_on_after_its_turn_on_one_thread() {
    every_connection_goes_on(&["--threads", "1"]);
}

#[test]
fn a_connection_goes_on_after_its_turn_on_several_threads() {
    every_connection_goes_on(&["--threads", "4"]);
}

#[test]
fn a_connection_goes_on_after_its_turn_with_a_small_output_limit() {
    for threads in ["1", "4"] {
        every_connection_goes_on(&["--threads", threads, "--output-buffer-limit", "20000"]);
    }
}

/// Every receive takes a buffer that is full, and most find none.
#[test]
fn a_connection_goes_on_after_its_turn_with_few_receive_buffers() {
    for threads in ["1", "3"] {
        every_connection_goes_on(&[
            "--threads",
            threads,
            "--recv-buffers",
            "4",
            "--recv-buffer-size",
            "4096",
        ]);
    }
}

/// The next turn of a connection begins by itself: nothing else has to
/// happen on its thread. Here the client does not read, so that no reply
/// gets sent that would wake the thread up, and nobody else says anything
/// but a few times, which is less often than the turns it takes.
#[test]
fn the_next_turn_needs_nobody_to_wake_the_thread() {
    const TURNS: usize = 15;
    let Some(server) = Server::start(&[
        "--threads",
        "1",
        "--output-buffer-limit",
        "0",
        "--output-buffer-hard-limit",
        "0",
    ]) else {
        return;
    };
    let mut other = server.connect();
    roundtrip(&mut other, &[b"SET", b"value", &[b'.'; 1_000]], b"+OK\r\n");
    let mut input = request(&[b"GET", b"value"]).repeat(TURNS * TURN_COMMANDS);
    input.extend(request(&[b"SET", b"done", b"1"]));
    let mut stream = server.connect();
    stream.write_all(&input).unwrap();
    for seconds in [1, 4, 16] {
        thread::sleep(Duration::from_secs(seconds));
        other.write_all(&request(&[b"EXISTS", b"done"])).unwrap();
        let mut reply = [0; 4];
        other.read_exact(&mut reply).unwrap();
        if &reply == b":1\r\n" {
            return;
        }
    }
    panic!("the turns of the connection have stopped");
}

/// More connections than receive buffers, all with more input than a turn:
/// each gets a buffer when it is next in line. A connection that did not
/// would still wait when the others are done.
#[test]
fn more_connections_than_receive_buffers_all_go_on() {
    const CLIENTS: usize = 40;
    let Some(server) = Server::start(&["--threads", "1", "--recv-buffers", "4"]) else {
        return;
    };
    let input = b"PING\r\n".repeat(50_000);
    let output = b"+PONG\r\n".repeat(50_000);
    let mut streams: Vec<TcpStream> = (0..CLIENTS).map(|_| server.connect()).collect();
    for stream in &mut streams {
        roundtrip(stream, &[b"PING"], b"+PONG\r\n");
        be_patient(stream);
    }
    server.stand_still();
    for stream in &mut streams {
        assert_eq!(fill(stream, &input), input.len());
    }
    server.signal(libc::SIGCONT);
    for stream in &mut streams {
        expect(stream, &output);
    }
}
