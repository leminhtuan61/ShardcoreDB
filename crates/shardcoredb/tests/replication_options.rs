//! The server binary and the replication options: what it does with
//! `--peers`, and that nothing changes without it.
//!
//! The checks of the options and of `node.meta` themselves are tested in
//! `shardcoredb::cluster`; here the binary is run.

#[cfg(target_os = "linux")]
mod common;

/// With `--peers`, a build that cannot run the server says why replication
/// is out of reach as well.
#[cfg(not(target_os = "linux"))]
#[test]
fn replication_needs_the_linux_build() {
    let run = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        String::from_utf8(output.stderr).unwrap()
    };
    let message = run(&["--peers", "1=localhost:7000", "--node-id", "1"]);
    assert!(
        message.contains(shardcoredb::cluster::NEEDS_LINUX),
        "{message}"
    );
    assert!(message.contains("runs on Linux only"), "{message}");
    let message = run(&["--threads", "2"]);
    assert!(!message.contains("--peers"), "{message}");
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::io::{Read, Write};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use shardcoredb::cluster::{META_NAME, META_TMP_NAME};

    use super::common::process::{IO_TIMEOUT, Server};

    /// The usage text of the options the server had before the replication
    /// options and `--hot-keys`.
    const EARLIER_USAGE: &str = "\
Usage: shardcoredb [OPTIONS]

Options:
      --bind <ADDR>              Address to listen on [default: 127.0.0.1]
      --port <PORT>              Port to listen on; 0 picks a free port [default: 6379]
      --threads <N>              Number of threads, each owning one shard of the keys
                                 [default: one per available core]
      --no-pin                   Do not pin threads to cores
      --recv-buffers <N>         Number of receive buffers per thread, shared by its
                                 connections; a power of two up to 32768 [default: 1024]
      --recv-buffer-size <BYTES> Size of each receive buffer [default: 16384]
      --ring-capacity <N>        Capacity, in batches, of the ring between each pair of
                                 threads [default: 64]
      --spin-us <MICROS>         How long a thread waiting for results from other threads
                                 polls for them before it sleeps [default: 0]
      --snapshot-dir <DIR>       Directory for snapshots: BGSAVE and SAVE write the keys
                                 there, and the server loads them from there when it
                                 starts [default: none, no snapshots]
      --output-buffer-limit <BYTES>
                                 Replies a connection may have waiting to be read by
                                 its client before the server stops taking requests
                                 from it; it resumes at half of this. 0 disables the
                                 limit [default: 1048576]
      --output-buffer-hard-limit <BYTES>
                                 Replies waiting to be read above which a connection
                                 is closed; a single reply larger than this cannot be
                                 delivered. 0 disables the limit [default: 67108864]
      --max-memory <BYTES>       Most memory the stored items may take up, divided
                                 evenly between the threads; at least 4194304 per
                                 thread. Writes that would exceed it are answered
                                 with an OOM error; nothing is evicted. 0 means no
                                 limit [default: 0]
      --exact-queue-size         Fail to start, instead of running with smaller io_uring
                                 queues, if the kernel cannot allocate the preferred
                                 size; use it when measuring performance
  -h, --help                     Print this help
  -V, --version                  Print the version
";

    const UNAVAILABLE: &str = "replication is not available yet";

    /// A directory of its own for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let path = std::env::temp_dir().join(format!(
                "scdb-replication-options-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        /// The data directory of the tests, which the server creates.
        fn data(&self) -> PathBuf {
            self.0.join("data")
        }

        fn meta(&self) -> PathBuf {
            self.data().join(META_NAME)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    struct Exit {
        code: Option<i32>,
        stdout: String,
        stderr: String,
    }

    /// Runs the server until it exits. Panics if it keeps running.
    fn run(args: &[&str]) -> Exit {
        let mut child = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the server");
        let deadline = Instant::now() + IO_TIMEOUT;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the server keeps running with {args:?}");
            }
            thread::sleep(Duration::from_millis(5));
        };
        let mut stdout = String::new();
        let mut stderr = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut stdout)
            .unwrap();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        Exit {
            code: status.code(),
            stdout,
            stderr,
        }
    }

    /// A command line of a node of a cluster of three with two threads and
    /// its data in `dir`, with `more` behind it.
    fn node(dir: &TempDir, more: &[&str]) -> Exit {
        let data = dir.data();
        let mut args = vec!["--port", "0", "--threads", "2", "--node-id", "1"];
        args.extend(["--cluster-id", "7", "--data-dir", data.to_str().unwrap()]);
        args.extend([
            "--peers",
            "1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020",
        ]);
        args.extend(more);
        run(&args)
    }

    /// The server got as far as its one refusal of replication: everything
    /// before it was in order.
    #[track_caller]
    fn refused_as_unavailable(exit: &Exit) {
        assert_eq!(exit.code, Some(1), "{}", exit.stderr);
        assert!(exit.stderr.contains(UNAVAILABLE), "{}", exit.stderr);
        assert!(!exit.stderr.contains("Usage:"), "{}", exit.stderr);
        assert_eq!(exit.stdout, "", "it does not say that it listens");
    }

    /// The command line was refused when it was read.
    #[track_caller]
    fn refused_as_usage(exit: &Exit, parts: &[&str]) {
        assert_eq!(exit.code, Some(2), "{}", exit.stderr);
        for part in parts {
            assert!(
                exit.stderr.contains(part),
                "'{part}' is not in: {}",
                exit.stderr
            );
        }
        assert!(
            exit.stderr.contains("Usage: shardcoredb [OPTIONS]"),
            "{}",
            exit.stderr
        );
        assert!(!exit.stderr.contains(UNAVAILABLE), "{}", exit.stderr);
        assert_eq!(exit.stdout, "");
    }

    /// The server refused to start for a reason other than replication
    /// being unavailable.
    #[track_caller]
    fn refused_at_start(exit: &Exit, parts: &[&str]) {
        assert_eq!(exit.code, Some(1), "{}", exit.stderr);
        for part in parts {
            assert!(
                exit.stderr.contains(part),
                "'{part}' is not in: {}",
                exit.stderr
            );
        }
        assert!(!exit.stderr.contains(UNAVAILABLE), "{}", exit.stderr);
        assert_eq!(exit.stdout, "");
    }

    #[test]
    fn the_usage_of_the_earlier_options_is_unchanged() {
        let exit = run(&["--help"]);
        assert_eq!(exit.code, Some(0));
        assert_eq!(exit.stderr, "");
        // Every line, in its order; other options have been added between.
        let mut help = exit.stdout.lines();
        for line in EARLIER_USAGE.lines() {
            assert!(
                help.any(|found| found == line),
                "this line is not in the help, or not in its place:\n{line}\n\n{}",
                exit.stdout
            );
        }
        for option in shardcoredb::cluster::Options::NAMES {
            assert!(
                exit.stdout.contains(&format!("      {option} <")),
                "{option}"
            );
        }
        assert!(exit.stdout.contains("not available yet"), "{}", exit.stdout);
    }

    #[test]
    fn a_server_without_peers_starts_as_before() {
        let dir = TempDir::new();
        fs::create_dir(dir.data()).unwrap();
        let args = [
            "--threads",
            "2",
            "--snapshot-dir",
            dir.data().to_str().unwrap(),
        ];
        let Some(server) = Server::start(&args) else {
            return;
        };
        let mut stream = server.connect();
        stream.write_all(b"SET k v\r\nGET k\r\n").unwrap();
        let mut reply = [0; 12];
        stream.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"+OK\r\n$1\r\nv\r\n");
        assert!(!dir.meta().exists());
    }

    #[test]
    fn an_unknown_option_is_still_unknown() {
        refused_as_usage(&run(&["--peer", "1=a:7000"]), &["unknown option '--peer'"]);
        refused_as_usage(
            &run(&["--raft-ticks", "1"]),
            &["unknown option '--raft-ticks'"],
        );
    }

    #[test]
    fn with_peers_the_server_checks_everything_and_then_refuses_to_run() {
        let dir = TempDir::new();
        let exit = node(&dir, &[]);
        refused_as_unavailable(&exit);
        assert!(
            !exit.stderr.contains("--peers names"),
            "three nodes: {}",
            exit.stderr
        );
        // The first start wrote the file; the next ones find it in order.
        let written = fs::read_to_string(dir.meta()).unwrap();
        assert!(
            written.starts_with("shardcoredb-node-meta 1\ncluster-id 7\n"),
            "{written}"
        );
        assert!(written.contains("\nthreads 2\n"), "{written}");
        assert!(!dir.data().join(META_TMP_NAME).exists());
        refused_as_unavailable(&node(&dir, &[]));
        refused_as_unavailable(&node(&dir, &["--wal-sync", "interval:100"]));
        refused_as_unavailable(&node(&dir, &["--hot-keys", "off"]));
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
    }

    #[test]
    fn a_data_directory_of_other_settings_refuses_the_start() {
        let dir = TempDir::new();
        refused_as_unavailable(&node(&dir, &[]));
        let written = fs::read_to_string(dir.meta()).unwrap();
        let meta = dir.meta().display().to_string();
        refused_at_start(
            &node(&dir, &["--threads", "3"]),
            &[&meta, "--threads is 3 for this start and 2 in the file"],
        );
        refused_at_start(
            &node(&dir, &["--cluster-id", "8", "--node-id", "2"]),
            &[
                "--cluster-id is 8 for this start and 7 in the file",
                "--node-id is 2 for this start and 1 in the file",
            ],
        );
        refused_at_start(
            &node(&dir, &["--peers", "1=127.0.0.1:7000"]),
            &["--peers is 1=127.0.0.1:7000 for this start and \
                 1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020 in the file"],
        );
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
        refused_as_unavailable(&node(&dir, &[]));
    }

    #[test]
    fn a_damaged_node_meta_refuses_the_start() {
        let dir = TempDir::new();
        refused_as_unavailable(&node(&dir, &[]));
        let written = fs::read_to_string(dir.meta()).unwrap();
        let meta = dir.meta().display().to_string();
        fs::write(dir.meta(), written.replace("threads 2", "threads 3")).unwrap();
        refused_at_start(&node(&dir, &[]), &[&meta, "is damaged", "its checksum is"]);
        refused_at_start(&node(&dir, &["--threads", "3"]), &[&meta, "is damaged"]);
        fs::write(dir.meta(), &written[..written.len() / 2]).unwrap();
        refused_at_start(&node(&dir, &[]), &[&meta, "is damaged"]);
        fs::write(dir.meta(), "").unwrap();
        refused_at_start(&node(&dir, &[]), &[&meta, "is damaged", "it is empty"]);
        fs::write(dir.meta(), &written).unwrap();
        refused_as_unavailable(&node(&dir, &[]));
    }

    #[test]
    fn a_start_that_died_before_the_rename_is_started_again() {
        let dir = TempDir::new();
        refused_as_unavailable(&node(&dir, &[]));
        let written = fs::read_to_string(dir.meta()).unwrap();
        // What a server that died between writing the temporary file and
        // renaming it leaves behind.
        fs::rename(dir.meta(), dir.data().join(META_TMP_NAME)).unwrap();
        refused_as_unavailable(&node(&dir, &[]));
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
        assert!(!dir.data().join(META_TMP_NAME).exists());
    }

    #[test]
    fn options_that_are_refused_when_they_are_read() {
        let dir = TempDir::new();
        refused_as_usage(
            &run(&["--node-id", "1"]),
            &["--node-id is an option of a replicated server and needs --peers"],
        );
        refused_as_usage(
            &run(&["--wal-sync", "never"]),
            &["--wal-sync", "needs --peers"],
        );
        refused_as_usage(
            &run(&[
                "--peers",
                "1=a:7000",
                "--cluster-id",
                "7",
                "--data-dir",
                "d",
            ]),
            &["--peers needs --node-id"],
        );
        refused_as_usage(
            &run(&["--peers", "1=a"]),
            &["invalid value '1=a' for --peers"],
        );
        refused_as_usage(&run(&["--peers"]), &["--peers needs a value"]);
        refused_as_usage(
            &node(&dir, &["--node-id", "9"]),
            &["--node-id 9 is not one of the nodes of --peers"],
        );
        refused_as_usage(
            &node(&dir, &["--raft-election-ticks", "1"]),
            &["--raft-election-ticks (1) must be greater than --raft-heartbeat-ticks (1)"],
        );
        refused_as_usage(
            &node(&dir, &["--snapshot-dir", dir.0.to_str().unwrap()]),
            &["--snapshot-dir cannot be used with --peers"],
        );
        refused_as_usage(
            &node(&dir, &["--hot-keys", "on"]),
            &[
                "--hot-keys on cannot be used with --peers",
                "hot keys are not available with replication",
            ],
        );
        assert!(!dir.data().exists(), "nothing was written");
    }

    #[test]
    fn port_ranges_are_checked_with_the_number_of_threads() {
        let dir = TempDir::new();
        refused_at_start(
            &node(&dir, &["--port", "7001"]),
            &["--port 7001 is one of the ports 7000 to 7001", "2 threads"],
        );
        refused_at_start(
            &node(&dir, &["--port", "7011"]),
            &["--port 7011", "'2=127.0.0.1:7010'"],
        );
        refused_at_start(
            &node(&dir, &["--threads", "11"]),
            &["'1=127.0.0.1:7000' and '2=127.0.0.1:7010'", "overlap"],
        );
        refused_at_start(
            &node(&dir, &["--peers", "1=127.0.0.1:65535"]),
            &["'1=127.0.0.1:65535' with 2 threads needs the ports 65535 to 65536"],
        );
        assert!(!dir.data().exists(), "nothing was written");
        refused_as_unavailable(&node(&dir, &["--port", "7002"]));
    }

    #[test]
    fn an_even_number_of_nodes_starts_with_a_warning() {
        let dir = TempDir::new();
        let exit = node(&dir, &["--peers", "1=127.0.0.1:7000,2=127.0.0.1:7010"]);
        refused_as_unavailable(&exit);
        assert!(
            exit.stderr.contains("--peers names 2 nodes"),
            "{}",
            exit.stderr
        );
    }
}
