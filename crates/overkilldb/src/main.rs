//! OverkillDB server binary.
//!
//! The server is built on io_uring and therefore runs on Linux only. On other
//! systems the binary still builds, so the workspace can be developed
//! anywhere, but it only reports that it cannot run.

use std::process::ExitCode;

/// Exit status when io_uring is unavailable in this environment. Tests use it
/// to tell "cannot run here" apart from a real failure.
#[cfg(target_os = "linux")]
const EXIT_URING_UNAVAILABLE: u8 = 3;

#[cfg(target_os = "linux")]
const USAGE: &str = "\
Usage: overkilldb [OPTIONS]

Options:
      --bind <ADDR>              Address to listen on [default: 127.0.0.1]
      --port <PORT>              Port to listen on; 0 picks a free port [default: 6379]
      --recv-buffers <N>         Number of receive buffers shared by all connections;
                                 a power of two up to 32768 [default: 1024]
      --recv-buffer-size <BYTES> Size of each receive buffer [default: 16384]
  -h, --help                     Print this help
  -V, --version                  Print the version
";

#[cfg(target_os = "linux")]
fn main() -> ExitCode {
    use overkilldb::server::Server;

    let config = match parse_args(std::env::args().skip(1)) {
        Ok(Some(config)) => config,
        Ok(None) => return ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("overkilldb: {message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    let mut server = match Server::bind(&config) {
        Ok(server) => server,
        Err(error) => {
            eprintln!("overkilldb: {error}");
            return ExitCode::from(if error.is_uring_unavailable() {
                EXIT_URING_UNAVAILABLE
            } else {
                1
            });
        }
    };
    // Tools that start the server on port 0 read the address from this line.
    match server.local_addr() {
        Ok(addr) => println!(
            "overkilldb {} listening on {addr}",
            env!("CARGO_PKG_VERSION")
        ),
        Err(error) => {
            eprintln!("overkilldb: {error}");
            return ExitCode::FAILURE;
        }
    }

    let Err(error) = server.run();
    eprintln!("overkilldb: event loop failed: {error}");
    ExitCode::FAILURE
}

/// Parses the command line. `Ok(None)` means the request was answered
/// (`--help`, `--version`) and the process should exit successfully.
#[cfg(target_os = "linux")]
fn parse_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<overkilldb::server::Config>, String> {
    use std::net::{IpAddr, SocketAddr};
    use std::str::FromStr;

    fn value<T: FromStr>(option: &str, value: Option<String>) -> Result<T, String> {
        let value = value.ok_or_else(|| format!("{option} needs a value"))?;
        value
            .parse()
            .map_err(|_| format!("invalid value '{value}' for {option}"))
    }

    let mut config = overkilldb::server::Config::default();
    let mut ip = config.addr.ip();
    let mut port = config.addr.port();
    while let Some(option) = args.next() {
        match option.as_str() {
            "--bind" => ip = value::<IpAddr>(&option, args.next())?,
            "--port" => port = value(&option, args.next())?,
            "--recv-buffers" => config.recv_buffers = value(&option, args.next())?,
            "--recv-buffer-size" => config.recv_buffer_size = value(&option, args.next())?,
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("overkilldb {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            other => return Err(format!("unknown option '{other}'")),
        }
    }
    config.addr = SocketAddr::new(ip, port);
    Ok(Some(config))
}

#[cfg(not(target_os = "linux"))]
fn main() -> ExitCode {
    eprintln!(
        "overkilldb {}: the server is built on io_uring and runs on Linux only \
         (kernel 6.0 or later). See docker/dev/README.md for running it in a \
         Linux container.",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::FAILURE
}
