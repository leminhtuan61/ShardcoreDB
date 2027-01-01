//! The client against a server that stands still for a while: the wait has to
//! be in the result, and requests have to go on being sent meanwhile.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

/// The server starts to stand still this long after its first connection ...
const STILL_FROM: Duration = Duration::from_millis(1000);
/// ... and goes on at this time.
const STILL_UNTIL: Duration = Duration::from_millis(2000);

/// Answers every command with an error, as a server does that does not know
/// `DEBUG`.
fn serve(mut stream: TcpStream, start: Instant) {
    let mut buf = [0u8; 4096];
    while let Ok(n) = stream.read(&mut buf) {
        if n == 0 {
            return;
        }
        let commands = buf[..n].iter().filter(|&&b| b == b'*').count();
        let now = start.elapsed();
        if now > STILL_FROM && now < STILL_UNTIL {
            thread::sleep(STILL_UNTIL - now);
        }
        if stream
            .write_all("-ERR unknown command\r\n".repeat(commands).as_bytes())
            .is_err()
        {
            return;
        }
    }
}

/// The number behind `"name":` in the group `group`.
fn number(json: &str, group: &str, name: &str) -> f64 {
    let group = &json[json.find(&format!("\"{group}\":{{")).expect(group)..];
    let value = &group[group.find(&format!("\"{name}\":")).expect(name) + name.len() + 3..];
    let end = value.find([',', '}']).expect("the end of a number");
    value[..end].parse().expect("a number")
}

#[test]
fn a_server_that_stands_still_shows_in_the_latency() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        let mut start = None;
        for stream in listener.incoming() {
            let start = *start.get_or_insert_with(Instant::now);
            thread::spawn(move || serve(stream.unwrap(), start));
        }
    });
    let output = Command::new(env!("CARGO_BIN_EXE_hotkey-load"))
        .args(["--addr", &addr, "--rate", "1000", "--share", "50"])
        .args(["--seconds", "3", "--warmup", "0", "--keys", "1000"])
        .args(["--connections", "20", "--threads", "2"])
        .output()
        .unwrap();
    let json = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{json}");
    assert!(json.contains("\"shards\":null"), "{json}");
    assert!(json.contains("\"unanswered\":0"), "{json}");
    // About a third of the requests were due while the server stood still, and
    // waited half a second on average. None of them was left out.
    for group in ["hot", "other"] {
        assert!(number(&json, group, "p99_ms") > 700.0, "{group}: {json}");
        assert!(number(&json, group, "requests") > 1000.0, "{group}: {json}");
    }
}
