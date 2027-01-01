//! Latency at a fixed total rate while a growing share of the requests goes
//! to one hot key.
//!
//! The client sends on a schedule: every connection has its own random times
//! (a Poisson process), and a request goes out when it is due, whether or not
//! the replies before it are in. Its latency runs from the moment it was due
//! to the moment its reply was read, so a wait in the client, or behind an
//! earlier request of the same connection, is part of it.
//!
//! `bench/run.sh` runs it for the test `hotkey`; `bench/README.md` says how
//! the groups of requests are told apart.

// Only the client uses it, which needs Linux. Its tests run everywhere.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod plan;

#[cfg(target_os = "linux")]
mod client;

#[cfg(target_os = "linux")]
fn main() {
    let options = client::Options::parse(std::env::args().skip(1)).unwrap_or_else(|e| {
        eprintln!("hotkey-load: {e}\n\n{}", client::USAGE);
        std::process::exit(2);
    });
    match client::run(&options) {
        Ok(json) => println!("{json}"),
        Err(e) => {
            eprintln!("hotkey-load: {e}");
            std::process::exit(1);
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("hotkey-load needs Linux");
    std::process::exit(1);
}
