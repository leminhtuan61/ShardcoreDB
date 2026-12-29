# Linearizability test

A black-box test of the server's consistency. It starts the real server binary, lets
concurrent clients work on a few keys while faults are injected into the server process,
records when every command was sent and when its reply arrived, and then checks that the
recorded history is linearizable: that there is an order of the commands, consistent with
the times at which they ran, in which every reply is what a single-threaded key-value store
would have given.

The test program is written in Go and checks histories with
[Porcupine](https://github.com/anishathalye/porcupine).

```sh
make -C linearizability test         # the checker's own tests; needs Go only, any host
make -C linearizability run          # the default run (Linux, like the server)
make -C linearizability run-linux    # the default run in the development container
```

More options go through `RUN_ARGS`, or straight to `run.sh`; options after `--` are passed
to the server:

```sh
make -C linearizability run RUN_ARGS="-duration 5m -clients 16 -seed 42"
linearizability/run.sh -duration 1m -rate 0 -- --threads 1
SERVER_BIN=target/release/shardcoredb linearizability/run.sh
```

## What a run does

1. Starts the server on a free local port.
2. Runs the clients (`-clients`, default 8) for `-duration` (default 20 s). Every client
   has one connection and sends one command after the other: `GET`, `SET`, `SET NX`,
   `INCR` or `DEL` on one of a few keys (`-keys`, default 4). Values are integers, and
   every value written by `SET` is used once in a run.
3. Meanwhile injects faults, one at a time: every `-fault-every` (default 2 s) on average,
   for `-fault-for` (default 1 s) on average. `-nemesis` chooses which ones.
4. Heals the last fault, checks that the server answers again within `-recovery` (default
   5 s), lets the clients run for another half second, stops them, and reads every key once
   more.
5. Writes the history to `results/history.jsonl` (`-out` sets the directory) and checks it.

| Exit status | Meaning |
|---|---|
| 0 | The history of every key is linearizable |
| 1 | It is not, or the server did not answer in time after a fault was healed. For a violation, `results/violation.html` shows the history and how far the checker got |
| 2 | The test could not do its work: bad options, the server did not start, no command was answered, or the checker did not finish within `-check-timeout` |

The first line of output has the seed (`-seed` sets it). The seed decides which commands
every client sends and which faults are injected for how long; how they interleave depends
on timing, so a run cannot be replayed exactly. The history file is the record of a run,
and can be checked again:

```sh
linearizability/results/harness -check linearizability/results/history.jsonl
```

## Faults

| `-nemesis` | Fault | Status |
|---|---|---|
| `pause` | `SIGSTOP`, then `SIGCONT`: the server falls silent, connections stay open | Implemented; the default |
| `kill` | `SIGKILL`, then a restart on the same port | Implemented; not part of the default run |
| `partition` | Cutting the network between servers | Not implemented: a placeholder that is refused |
| `clock-skew` | Steps and drift of a server's wall clock | Not implemented: a placeholder that is refused |
| `none` | No faults | |

Several can be given, separated by commas; one is picked at random for every fault.

**The `kill` run is expected to fail.** The server keeps its data in memory, so a restart
brings it back empty and writes that it acknowledged are gone, which is not linearizable.
`make -C linearizability run-kill` shows it: the run ends with status 1 and names the keys.
The default run, with pauses only, must pass.

A nemesis is anything with `Inject` and `Heal` (`nemesis.go`); the two implemented ones act
on a `Node`, which today is a child process (`node.go`).

## How outcomes are recorded and checked

Every operation ends in one of three ways:

- **ok**: the server answered. The reply is checked.
- **fail**: the server answered with an error reply. The command had no effect and is left
  out of the check.
- **unknown**: no reply arrived, because of a timeout (`-op-timeout`, default 1 s) or a
  connection error. The command may have been executed, may be executed later (a paused
  server executes what it had already received when it continues), or never. The checker
  accepts any of these: the operation may take effect at any point after it was sent, or
  not at all. The client closes its connection and goes on under a new client number.

A client never sends a command without an open connection, and a command is written once
and never retried. Failed connection attempts are counted in the summary and are not part
of the history.

The model is a register per key that is absent or holds a string (`model.go`). Keys are
independent, so each key's history is checked on its own, which keeps long runs checkable.

`model_test.go` feeds the checker histories written by hand, among them ones that are not
linearizable (a stale read, an acknowledged write that is lost, two increments that return
the same number), and expects them to be rejected.

## The history file

One JSON object per line, ordered by time. Times are nanoseconds since the start of the
run on the test program's monotonic clock.

```json
{"type":"run","seed":42,"clients":8,"keys":4,"nemeses":["pause"],"server":"target/release/shardcoredb"}
{"type":"op","client":3,"op":"set","key":"key:2","arg":"1000017","call_ns":334500,"return_ns":585375,"outcome":"ok","reply":"+OK"}
{"type":"fault","nemesis":"pause","action":"inject","at_ns":1437721333}
{"type":"op","client":5,"op":"incr","key":"key:0","call_ns":2785001291,"return_ns":3786323000,"outcome":"unknown","error":"i/o timeout"}
```

Replies are written as `nil` (no value), `$text` (a value), `+text` (a status), `:number`
(an integer) or `-text` (an error).

## Limits

- One server. There is nothing to partition, and nothing that takes over when the server is
  killed.
- No commands with time limits: the model has no notion of time.
- A pass says that no violation was observed in this run, not that there is none.
