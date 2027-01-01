//! A server inside the test process, for the tests that do something to its
//! sockets: the test finds them among its own descriptors.

use std::io::Error;
use std::mem::size_of;
use std::net::{SocketAddr, TcpStream};
use std::os::fd::RawFd;
use std::time::Duration;

use shardcoredb::server::{Config, Server};

/// Starts a server of one thread. `None` where the server cannot run, unless
/// it has to.
pub fn start(config: Config) -> Option<Server> {
    let config = Config {
        addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        threads: 1,
        pin: false,
        ..config
    };
    match Server::start(&config) {
        Ok(server) => Some(server),
        Err(error)
            if error.is_uring_unavailable()
                && std::env::var_os("SHARDCOREDB_REQUIRE_IO_URING").is_none() =>
        {
            eprintln!("skipped: {error}");
            None
        }
        Err(error) => panic!("{error}"),
    }
}

/// Stops a server and waits until its threads have ended.
pub fn stop(server: Server) {
    server.shutdown_handle().shutdown();
    server.wait().unwrap();
}

/// Runs `test` with the address of a server, if there can be one ([`start`]).
pub fn with_server(config: Config, test: impl FnOnce(SocketAddr)) {
    if let Some(server) = start(config) {
        test(server.local_addr());
        stop(server);
    }
}

pub fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream
}

/// The server's end of a connection that has been used already.
pub fn server_end(client: &TcpStream) -> RawFd {
    let client = client.local_addr().unwrap();
    let all = std::fs::read_dir("/proc/self/fd").unwrap();
    all.filter_map(|entry| entry.unwrap().file_name().to_str()?.parse().ok())
        .find(|&fd| peer(fd) == Some(client))
        .expect("the server runs in this process")
}

fn peer(fd: RawFd) -> Option<SocketAddr> {
    // SAFETY: all zeros is a valid address, of no family.
    let mut addr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut len = size_of::<libc::sockaddr_in>() as libc::socklen_t;
    // SAFETY: the kernel writes at most `len` bytes to `addr`.
    let result = unsafe { libc::getpeername(fd, (&raw mut addr).cast(), &mut len) };
    (result == 0 && addr.sin_family == libc::AF_INET as libc::sa_family_t).then(|| {
        let ip = u32::from_be(addr.sin_addr.s_addr).to_be_bytes();
        SocketAddr::from((ip, u16::from_be(addr.sin_port)))
    })
}

/// Holds the socket `fd` as well, as the kernel does while a request on it
/// is not freed: closing `fd` does not end the connection then. Until the
/// process ends, unless it is closed.
pub fn hold(fd: RawFd) -> RawFd {
    // SAFETY: takes and returns plain numbers.
    let held = unsafe { libc::dup(fd) };
    assert!(held >= 0, "{}", Error::last_os_error());
    held
}
