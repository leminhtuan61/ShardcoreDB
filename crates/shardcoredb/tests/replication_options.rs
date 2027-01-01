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
    use std::io::{BufRead, BufReader, Read, Write};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Mutex, PoisonError};
    use std::thread;
    use std::time::{Duration, Instant};

    use shardcoredb::cluster::META_NAME;

    use super::common::process::{IO_TIMEOUT, Server};

    /// The usage text of the options the server had before the replication
    /// options and `--hot-keys`, with what `--max-memory-policy` has changed
    /// about `--max-memory`.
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
                                 thread. What happens to a write that would exceed
                                 it is up to --max-memory-policy. 0 means no limit
                                 [default: 0]
      --exact-queue-size         Fail to start, instead of running with smaller io_uring
                                 queues, if the kernel cannot allocate the preferred
                                 size; use it when measuring performance
  -h, --help                     Print this help
  -V, --version                  Print the version
";

    /// What a server says, on its standard output, that has checked
    /// everything and started.
    const LISTENING: &str = " listening on ";

    /// How long a test holds a port that a start is to wait for, and how
    /// often it tries until a start has found the port held.
    const MOMENT: Duration = Duration::from_millis(500);
    const MOMENTS: usize = 10;

    const PEERS: &str = "1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020";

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

    /// Runs the server until it exits. A server that starts says so in its
    /// first line of output and is then asked to stop, which it does with
    /// status 0. Panics if it keeps running.
    fn run(args: &[&str]) -> Exit {
        let mut child = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the server");
        // The first line, or nothing if the server ends without one.
        let mut stdout = String::new();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        out.read_line(&mut stdout).unwrap();
        if stdout.contains(LISTENING) {
            // SAFETY: `kill` takes no pointers; the process is this test's
            // own child, which has not been waited for.
            unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
        }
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
        let mut stderr = String::new();
        out.read_to_string(&mut stdout).unwrap();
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
    /// its data in `dir`, with `more` behind it. One at a time: a node that
    /// starts listens on the peer ports of [`PEERS`].
    fn node(dir: &TempDir, more: &[&str]) -> Exit {
        static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
        let _one = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
        let data = dir.data();
        let mut args = vec!["--port", "0", "--threads", "2", "--node-id", "1"];
        args.extend(["--cluster-id", "7", "--data-dir", data.to_str().unwrap()]);
        args.extend(["--peers", PEERS]);
        args.extend(more);
        // The node before this one has ended, and the kernel may not have
        // let go of its peer ports yet: what its threads had under way on
        // them is given up a moment after the process is gone. The start
        // waits for them itself.
        run(&args)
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
        assert!(
            exit.stdout
                .contains("Replication (--peers names every node of the cluster"),
            "{}",
            exit.stdout
        );
    }

    #[test]
    fn multi_key_is_atomic_or_split() {
        refused_as_usage(
            &run(&["--multi-key", "both"]),
            &["invalid value 'both' for --multi-key"],
        );
        refused_as_usage(&run(&["--multi-key"]), &["--multi-key needs a value"]);
    }

    /// The port for clients can still be in use when a server is started
    /// right after another one has ended on it, for the kernel lets go of
    /// it a moment after the process. The start waits for that and says
    /// how long and at which try it listened. A port that stays in use is
    /// another process's: the start ends as it always has, two seconds
    /// later.
    #[test]
    fn a_port_for_clients_that_is_in_use_is_waited_for() {
        use std::net::TcpListener;

        let waited = |stderr: &str| -> Option<(u64, u32)> {
            let line = stderr
                .lines()
                .find(|line| line.contains("the port for clients, 127.0.0.1:"))?;
            let number = |before: &str, after: &str| -> u64 {
                let from = line.find(before).expect(line) + before.len();
                let rest = &line[from..];
                rest[..rest.find(after).unwrap_or(rest.len())]
                    .trim()
                    .parse()
                    .expect(line)
            };
            Some((number("waited ", " ms"), number("at try ", " ") as u32))
        };

        // In use for a moment, as after a server that has just ended. On a
        // busy machine the server can take longer to get to its port than
        // the port is held: such a start has nothing to wait for, and the
        // moment is tried again.
        let mut seen = false;
        for _ in 0..MOMENTS {
            let held = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = held.local_addr().unwrap().port().to_string();
            let free = thread::spawn(move || {
                thread::sleep(MOMENT);
                drop(held);
            });
            let exit = run(&["--port", &port, "--threads", "2"]);
            free.join().unwrap();
            assert_eq!(exit.code, Some(0), "{}", exit.stderr);
            assert!(
                exit.stdout
                    .contains(&format!("{LISTENING}127.0.0.1:{port}")),
                "{}",
                exit.stdout
            );
            if let Some((millis, tries)) = waited(&exit.stderr) {
                assert!(exit.stderr.contains("still in use"), "{}", exit.stderr);
                assert!((50..2000).contains(&millis), "{}", exit.stderr);
                assert!((2..=40).contains(&tries), "{}", exit.stderr);
                seen = true;
                break;
            }
        }
        assert!(seen, "no start had to wait for its port");

        // In use by a process that stays.
        let held = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = held.local_addr().unwrap().port().to_string();
        let began = Instant::now();
        let exit = run(&["--port", &port, "--threads", "2"]);
        let took = began.elapsed();
        assert_eq!(exit.code, Some(1), "{}", exit.stderr);
        assert!(exit.stdout.is_empty(), "{}", exit.stdout);
        assert!(
            exit.stderr
                .contains("cannot listen: Address already in use"),
            "{}",
            exit.stderr
        );
        assert!(took >= Duration::from_secs(2), "refused after {took:?}");
        assert_eq!(waited(&exit.stderr), None, "{}", exit.stderr);
        drop(held);
    }

    #[test]
    fn a_server_without_peers_starts_as_before() {
        let dir = TempDir::new();
        fs::create_dir(dir.data()).unwrap();
        let data = dir.data();
        let args = ["--threads", "2", "--snapshot-dir", data.to_str().unwrap()];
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
            &run(&["--peer-listen", "0.0.0.0:7000"]),
            &["--peer-listen is an option of a replicated server and needs --peers"],
        );
        refused_as_usage(
            &node(&dir, &["--peer-listen", "localhost:7000"]),
            &[
                "invalid value 'localhost:7000' for --peer-listen",
                "'localhost' is not an address to listen on",
            ],
        );
        refused_as_usage(
            &node(&dir, &["--peer-listen", "0.0.0.0"]),
            &["invalid value '0.0.0.0' for --peer-listen: '0.0.0.0' is not <host>:<port>"],
        );
        refused_as_usage(
            &node(&dir, &["--peer-listen"]),
            &["--peer-listen needs a value"],
        );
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
        refused_as_usage(
            &node(&dir, &["--multi-key", "atomic"]),
            &[
                "--multi-key atomic cannot be used with --peers",
                "not atomic with replication",
            ],
        );
        assert!(!dir.data().exists(), "nothing was written");
    }

    /// A build without the `replication` feature reads the options and
    /// refuses to start with them, whatever they say.
    #[cfg(not(feature = "replication"))]
    #[test]
    fn a_build_without_replication_refuses_peers() {
        let dir = TempDir::new();
        let listening = ["--peer-listen", "0.0.0.0:7400"];
        for more in [
            &[][..],
            &["--threads", "3"],
            &["--port", "7001"],
            &listening,
        ] {
            let exit = node(&dir, more);
            assert_eq!(exit.code, Some(1), "{}", exit.stderr);
            for part in ["this build of the server has no replication", "--peers"] {
                assert!(exit.stderr.contains(part), "{}", exit.stderr);
            }
            assert!(
                exit.stderr.contains("feature 'replication'"),
                "{}",
                exit.stderr
            );
            assert!(!exit.stderr.contains("Usage:"), "{}", exit.stderr);
            assert_eq!(exit.stdout, "");
        }
        assert!(!dir.data().exists(), "nothing was written");
    }

    /// What a build with the `replication` feature does with `--peers`.
    #[cfg(feature = "replication")]
    mod replication {
        use std::fs;
        use std::io::ErrorKind;
        use std::net::TcpListener;
        use std::thread;
        use std::time::{Duration, Instant};

        use shardcoredb::cluster::{META_TMP_NAME, Options};

        use super::{
            Exit, IO_TIMEOUT, LISTENING, MOMENT, MOMENTS, PEERS, TempDir, node, refused_as_usage,
        };

        /// What a node is told at the first start of a new cluster.
        const NEW: [&str; 2] = ["--cluster-state", "new"];

        /// The names of what the data directory holds, sorted.
        fn names(dir: &TempDir) -> Vec<String> {
            let mut names: Vec<String> = fs::read_dir(dir.data())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        }

        #[test]
        fn a_new_data_directory_is_taken_only_for_a_new_cluster() {
            let dir = TempDir::new();
            let lost = "it cannot rejoin under its id";
            for more in [&[][..], &["--cluster-state", "existing"]] {
                refused_at_start(
                    &node(&dir, more),
                    &["does not exist", "--cluster-state new", lost],
                );
                assert!(!dir.data().exists(), "a refused start writes nothing");
            }
            fs::create_dir(dir.data()).unwrap();
            refused_at_start(&node(&dir, &[]), &["is empty", lost]);
            assert_eq!(names(&dir), ["LOCK"]);

            // Told so, the node makes the directory its own; and that is
            // said once, not with every start.
            let exit = node(&dir, &NEW);
            started(&exit);
            let written = fs::read_to_string(dir.meta()).unwrap();
            // Alone it founds nothing, and says whom it waits for. Until
            // the cluster is founded it is as new as it was,
            let said = "cluster 7 is not founded yet. That needs all of its first nodes (1, 2, 3) \
                        up at the same time, once; this node waits for 2, 3.";
            assert!(exit.stderr.contains(said), "{}", exit.stderr);
            started(&node(&dir, &NEW));
            // and can only be founded between the nodes it began with.
            let two = "1=127.0.0.1:7000,2=127.0.0.1:7010";
            refused_at_start(
                &node(&dir, &["--peers", two]),
                &[
                    "is not founded yet",
                    PEERS,
                    two,
                    "empty the data directory of each",
                ],
            );
            started(&node(&dir, &[]));
            started(&node(&dir, &["--cluster-state", "existing"]));
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);

            // The cluster of a node that is alone is founded at once.
            let alone = TempDir::new();
            let one = ["--peers", "1=127.0.0.1:7000"];
            // It has to be told all the same: its cluster may have grown
            // since, and it may have lost its disk.
            refused_at_start(
                &node(&alone, &one),
                &[
                    "does not exist",
                    "--cluster-state new",
                    lost,
                    "alone in --peers too",
                    "--cluster-state join",
                ],
            );
            started(&node(&alone, &[&one[..], &NEW[..]].concat()));
            refused_at_start(
                &node(&alone, &[&one[..], &NEW[..]].concat()),
                &["--cluster-state new is for the first start", "node.meta"],
            );
            started(&node(&alone, &one));

            // A directory with logs and no `node.meta` is neither. The
            // message names one of the two shards, whichever the file system
            // lists first.
            fs::remove_file(dir.meta()).unwrap();
            refused_at_start(&node(&dir, &NEW), &["it holds shard-", "no node.meta"]);
            refused_at_start(&node(&dir, &[]), &["has no node.meta", lost]);
            assert!(!dir.meta().exists());

            refused_as_usage(
                &node(&dir, &["--cluster-state", "maybe"]),
                &["invalid value 'maybe' for --cluster-state"],
            );
            refused_as_usage(
                &super::run(&["--cluster-state", "new"]),
                &["--cluster-state is an option of a replicated server and needs --peers"],
            );
        }

        /// What a start says that had to wait for its ports: how long,
        /// and at which try it had them.
        fn waited(stderr: &str, what: &str) -> (u64, u32) {
            let line = stderr
                .lines()
                .find(|line| line.contains(what) && line.contains("still in use"))
                .unwrap_or_else(|| panic!("no line about {what} in: {stderr}"));
            let number = |before: &str, after: &str| -> u64 {
                let from = line.find(before).expect(line) + before.len();
                let rest = &line[from..];
                rest[..rest.find(after).unwrap_or(rest.len())]
                    .trim()
                    .parse()
                    .expect(line)
            };
            (number("waited ", " ms"), number("at try ", " ") as u32)
        }

        /// Listens on a port that a server of the same test may have
        /// listened on before. That server has ended, and the kernel lets
        /// go of its ports a moment later, when it takes down the rings of
        /// its threads: until then nobody can bind them.
        #[track_caller]
        fn hold(addr: &str) -> TcpListener {
            let deadline = Instant::now() + IO_TIMEOUT;
            loop {
                match TcpListener::bind(addr) {
                    Ok(held) => return held,
                    Err(error) => assert!(
                        error.kind() == ErrorKind::AddrInUse && Instant::now() < deadline,
                        "{addr}: {error}"
                    ),
                }
                thread::sleep(Duration::from_millis(20));
            }
        }

        /// The ports for the other nodes can still be in use when a node
        /// is started right after another one has ended on them, for the
        /// kernel lets go of them a moment after the process. The start
        /// waits for that and says so. Ports that stay in use are another
        /// server's: the start ends as it always has, two seconds later.
        #[test]
        fn ports_for_the_other_nodes_that_are_in_use_are_waited_for() {
            let peers = "1=127.0.0.1:7500,2=127.0.0.1:7510,3=127.0.0.1:7520";
            let new = |dir: &TempDir| node(dir, &["--cluster-state", "new", "--peers", peers]);

            // In use for a moment, as after a server that has just ended;
            // tried again if the server came to its ports after it.
            let what = "the ports for the other nodes, from 127.0.0.1:7500 on, were";
            let mut seen = false;
            for _ in 0..MOMENTS {
                let dir = TempDir::new();
                let held = hold("127.0.0.1:7501");
                let free = thread::spawn(move || {
                    thread::sleep(MOMENT);
                    drop(held);
                });
                let exit = new(&dir);
                free.join().unwrap();
                assert_eq!(exit.code, Some(0), "{}", exit.stderr);
                assert!(exit.stdout.contains(LISTENING), "{}", exit.stdout);
                if exit.stderr.contains(what) {
                    let (millis, tries) = waited(&exit.stderr, what);
                    assert!((50..2000).contains(&millis), "{}", exit.stderr);
                    assert!((2..=40).contains(&tries), "{}", exit.stderr);
                    seen = true;
                    break;
                }
            }
            assert!(seen, "no start had to wait for its ports");

            // In use by somebody who stays.
            let dir = TempDir::new();
            let held = hold("127.0.0.1:7501");
            let began = Instant::now();
            let exit = new(&dir);
            let took = began.elapsed();
            refused_at_start(
                &exit,
                &[
                    "thread 1 cannot listen for the other nodes on 127.0.0.1:7501",
                    "Address already in use",
                ],
            );
            assert!(took >= Duration::from_secs(2), "refused after {took:?}");
            assert!(!exit.stderr.contains("still in use"), "{}", exit.stderr);
            assert!(!dir.data().exists(), "a refused start writes nothing");
            drop(held);
        }

        #[test]
        fn a_start_that_this_process_can_refuse_writes_nothing() {
            let dir = TempDir::new();
            // Ports of its own: another test must not find one taken.
            let peers = "1=127.0.0.1:7100,2=127.0.0.1:7110,3=127.0.0.1:7120";
            let new = |more: &[&str]| {
                let mut args = vec!["--cluster-state", "new", "--peers", peers];
                args.extend(more);
                node(&dir, &args)
            };
            // Options that a thread finds wrong when it sets itself up.
            refused_at_start(
                &new(&["--recv-buffers", "1000"]),
                &["buffer count must be a power of two"],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");
            // The port for clients is taken,
            let taken = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = taken.local_addr().unwrap().port().to_string();
            refused_at_start(&new(&["--port", &port]), &["cannot listen"]);
            assert!(!dir.data().exists(), "a refused start writes nothing");
            drop(taken);
            // the port of the second thread for the other nodes is,
            let taken = hold("127.0.0.1:7101");
            refused_at_start(
                &new(&[]),
                &["thread 1 cannot listen for the other nodes on 127.0.0.1:7101"],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");
            drop(taken);
            // and another node has a name that nobody knows.
            let unknown = "1=127.0.0.1:7100,2=no-such-host.invalid:7110";
            refused_at_start(
                &new(&["--peers", unknown]),
                &["cannot find the other nodes of --peers"],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");

            started(&new(&[]));
            assert_eq!(names(&dir), ["LOCK", "node.meta", "shard-0", "shard-1"]);
        }

        /// The server started as a node of its cluster: everything was in
        /// order. (It was then asked to stop.)
        #[track_caller]
        fn started(exit: &Exit) {
            assert_eq!(exit.code, Some(0), "{}", exit.stderr);
            assert!(exit.stdout.contains(LISTENING), "{}", exit.stderr);
            assert!(!exit.stderr.contains("Usage:"), "{}", exit.stderr);
        }

        /// The server refused to start.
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
            assert_eq!(exit.stdout, "");
        }

        /// Makes the data directory of `dir` the one of the node of
        /// [`node`], as the first start of a server does, and returns its
        /// `node.meta`.
        fn written_by_a_running_node(dir: &TempDir) -> String {
            let mut options = Options::default();
            let data = dir.data();
            let args = ["--node-id", "1", "--cluster-id", "7", "--data-dir"];
            let mut args = args
                .into_iter()
                .chain([data.to_str().unwrap(), "--cluster-state", "new"])
                .chain(["--peers", PEERS])
                .map(str::to_owned);
            while let Some(option) = args.next() {
                assert!(options.accept(&option, &mut args).unwrap());
            }
            let settings = options.finish(false, None).unwrap().unwrap();
            let claim = settings.prepare(2, "127.0.0.1:6379".parse().unwrap());
            drop(claim.unwrap().open(&data).unwrap());
            fs::read_to_string(dir.meta()).unwrap()
        }

        /// Two `node.meta` of the same node agree in all but the number
        /// that each first start draws.
        #[track_caller]
        fn same_node(one: &str, two: &str) {
            let drawn =
                |line: &&str| line.starts_with("founding ") || line.starts_with("checksum ");
            let fixed = |text: &str| {
                let lines = text.lines().filter(|line| !drawn(line));
                lines.map(str::to_owned).collect::<Vec<_>>()
            };
            assert_eq!(fixed(one), fixed(two));
            assert_eq!(one.lines().count(), two.lines().count());
        }

        #[test]
        fn with_peers_the_server_starts_as_a_node_of_its_cluster() {
            let dir = TempDir::new();
            // What is refused is refused before anything is written.
            refused_at_start(
                &node(&dir, &["--wal-sync", "interval:100"]),
                &["--wal-sync: 'interval' is not available yet"],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");

            let exit = node(&dir, &NEW);
            started(&exit);
            assert!(
                !exit.stderr.contains("--peers names"),
                "three nodes: {}",
                exit.stderr
            );
            assert!(
                exit.stderr.contains("node 1 of cluster 7, one of 3 nodes"),
                "{}",
                exit.stderr
            );
            // The directory is the node's from then on.
            let written = fs::read_to_string(dir.meta()).unwrap();
            let fresh = TempDir::new();
            same_node(&written, &written_by_a_running_node(&fresh));
            started(&node(&dir, &["--hot-keys", "off"]));
        }

        #[test]
        fn a_data_directory_of_this_node_is_in_order() {
            let dir = TempDir::new();
            let written = written_by_a_running_node(&dir);
            assert!(
                written
                    .starts_with("shardcoredb-node-meta 4\ncluster-id 7\nnode-id 1\nthreads 2\n"),
                "{written}"
            );
            started(&node(&dir, &[]));
            started(&node(&dir, &["--raft-tick-ms", "50"]));
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
        }

        #[test]
        fn a_data_directory_of_other_settings_refuses_the_start() {
            let dir = TempDir::new();
            let written = written_by_a_running_node(&dir);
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
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
            started(&node(&dir, &[]));
        }

        /// After the first start the members are those of the data
        /// directory, and `--peers` is where else to look for nodes.
        #[test]
        fn other_peers_at_a_later_start_are_said_and_not_refused() {
            let dir = TempDir::new();
            // Of a cluster that is founded: with one node it is at once.
            let alone = "1=127.0.0.1:7000";
            started(&node(&dir, &["--peers", alone, "--cluster-state", "new"]));
            let written = fs::read_to_string(dir.meta()).unwrap();
            let exit = node(&dir, &[]);
            started(&exit);
            let warning = format!(
                "--peers names {PEERS}, and the members of the cluster are {alone} as the \
                 data directory last knew them"
            );
            assert!(exit.stderr.contains(&warning), "{}", exit.stderr);
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
            // The id of the node is still checked against the file,
            refused_at_start(
                &node(&dir, &["--peers", "2=127.0.0.1:7010", "--node-id", "2"]),
                &["--node-id is 2 for this start and 1 in the file"],
            );
            // and the same list is nothing to speak of.
            let exit = node(&dir, &["--peers", alone]);
            started(&exit);
            assert!(!exit.stderr.contains("--peers names"), "{}", exit.stderr);
        }

        #[test]
        fn a_damaged_node_meta_refuses_the_start() {
            let dir = TempDir::new();
            let written = written_by_a_running_node(&dir);
            let meta = dir.meta().display().to_string();
            let changed = written.replace("threads 2", "threads 3");
            fs::write(dir.meta(), &changed).unwrap();
            refused_at_start(&node(&dir, &[]), &[&meta, "is damaged", "its checksum is"]);
            refused_at_start(&node(&dir, &["--threads", "3"]), &[&meta, "is damaged"]);
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), changed);
            fs::write(dir.meta(), &written[..written.len() / 2]).unwrap();
            refused_at_start(&node(&dir, &[]), &[&meta, "is damaged"]);
            fs::write(dir.meta(), "").unwrap();
            refused_at_start(&node(&dir, &[]), &[&meta, "is damaged", "it is empty"]);
            fs::write(dir.meta(), &written).unwrap();
            started(&node(&dir, &[]));
        }

        #[test]
        fn a_start_that_died_before_the_rename_is_a_first_start() {
            let dir = TempDir::new();
            let written = written_by_a_running_node(&dir);
            // What a server that died between writing the temporary file
            // and renaming it leaves behind: no `node.meta`. Whatever the
            // temporary file says, the directory is nobody's yet.
            let tmp = dir.data().join(META_TMP_NAME);
            fs::rename(dir.meta(), &tmp).unwrap();
            fs::write(&tmp, &written[..10]).unwrap();
            // No log was made before that.
            for shard in ["shard-0", "shard-1"] {
                fs::remove_dir_all(dir.data().join(shard)).unwrap();
            }
            // The server that starts writes the file anew, if it is told
            // that this is a first start.
            refused_at_start(&node(&dir, &[]), &["is empty", "--cluster-state new"]);
            assert!(tmp.exists() && !dir.meta().exists());
            started(&node(&dir, &NEW));
            same_node(&fs::read_to_string(dir.meta()).unwrap(), &written);
            assert!(!tmp.exists());
            started(&node(&dir, &[]));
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
            started(&node(&dir, &["--port", "7002", "--cluster-state", "new"]));
        }

        /// `--peer-listen`: the node listens somewhere else than where
        /// `--peers` says it is reached, which is checked like the ports
        /// of `--peers` and is nothing the data directory records.
        #[test]
        fn a_node_listens_for_the_others_where_it_is_told() {
            use std::net::TcpListener;

            let dir = TempDir::new();
            let new = |more: &[&str]| node(&dir, &[more, &NEW[..]].concat());
            refused_at_start(
                &new(&["--peer-listen", "127.0.0.1:65535"]),
                &["--peer-listen: '127.0.0.1:65535' with 2 threads needs the ports 65535 to 65536"],
            );
            refused_at_start(
                &new(&["--peer-listen", "127.0.0.1:7400", "--port", "7401"]),
                &[
                    "--port 7401 is one of the ports 7400 to 7401 that --peer-listen \
                     '127.0.0.1:7400' takes with 2 threads",
                ],
            );
            refused_at_start(
                &new(&["--peer-listen", "0.0.0.0:7400", "--port", "7400"]),
                &["--port 7400 is one of the ports 7400 to 7401"],
            );
            refused_at_start(
                &new(&["--peer-listen", "127.0.0.1:7011"]),
                &[
                    "--peer-listen: '127.0.0.1:7011' and '2=127.0.0.1:7010' of --peers",
                    "7011 to 7012 and 7010 to 7011 overlap",
                ],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");
            // A port of the range that is taken is found before anything is
            // written, and it is the range of --peer-listen that is taken.
            let taken = TcpListener::bind("127.0.0.1:7401").unwrap();
            refused_at_start(
                &new(&["--peer-listen", "127.0.0.1:7400"]),
                &["thread 1 cannot listen for the other nodes on 127.0.0.1:7401"],
            );
            assert!(!dir.data().exists(), "a refused start writes nothing");
            drop(taken);

            let exit = new(&["--peer-listen", "127.0.0.1:7400"]);
            started(&exit);
            let said = "--peer-listen: the node listens for the other nodes on 127.0.0.1:7400 \
                        (ports 7400 to 7401), and they reach it at '1=127.0.0.1:7000' of --peers";
            assert!(exit.stderr.contains(said), "{}", exit.stderr);
            // The data directory is that of the node, wherever it listens:
            let written = fs::read_to_string(dir.meta()).unwrap();
            let fresh = TempDir::new();
            same_node(&written, &written_by_a_running_node(&fresh));
            // the next start may listen elsewhere,
            started(&node(&dir, &["--peer-listen", "0.0.0.0:7410"]));
            // or where the node is reached.
            let exit = node(&dir, &[]);
            started(&exit);
            assert!(!exit.stderr.contains("--peer-listen"), "{}", exit.stderr);
            assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
        }

        #[test]
        fn an_even_number_of_nodes_starts_with_a_warning() {
            let dir = TempDir::new();
            let two = "1=127.0.0.1:7000,2=127.0.0.1:7010";
            let exit = node(&dir, &["--peers", two, "--cluster-state", "new"]);
            started(&exit);
            assert!(
                exit.stderr.contains("--peers names 2 nodes"),
                "{}",
                exit.stderr
            );
        }
    }
}
