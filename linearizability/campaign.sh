#!/usr/bin/env bash
# Runs the linearizability test many times against a cluster of three nodes,
# under one mix of faults, and keeps a table of the runs.
#
#   linearizability/campaign.sh [options] [-- test options]
#
#   -mix NAME        the faults (default: all); one of the names below, or a
#                    comma-separated list of nemeses as -nemesis takes it
#   -runs N          number of runs (default 30)
#   -duration D      length of one run (default 60s)
#   -threads LIST    threads of every node, one value per run in turn
#                    (default 1,2,4)
#   -workloads LIST  workloads, one per run in turn
#                    (default register,multikey,counter,expiry)
#   -first I         number of the first run (default 1); the threads and the
#                    workload of a run follow from its number
#   -out DIR         where the table and the failed runs go
#                    (default linearizability/results/campaign/<mix>)
#   -scratch DIR     where a run works: its history and the nodes' logs and
#                    data directories (default: under -out). The directory
#                    of a run that did not pass is moved to -out
#   -hold FILE       do not start a run while FILE exists, e.g. the lock of
#                    a measurement on a machine that is shared
#   -short           the short campaign: 4 runs of 15 s under the mix `all`,
#                    which covers every workload and 1, 2 and 4 threads
#
# Mixes:
#
#   delay             slow links: latency and jitter
#   asymmetric        partitions in one direction only
#   leader-partition  the leader node cut off from the others
#   flap              partitions that come and go several times a second
#   kill-leader       the leader node killed and restarted
#   kill-majority     two of the three nodes killed at once and restarted
#   pause-leader      the leader node stopped for longer than an election takes
#   clock-skew        clocks stepped by seconds, while the leader is killed,
#                     stopped and cut off
#   snapshot          nodes killed and cut off for seconds while every shard
#                     snapshots and cuts its log after every 16 KiB
#                     (`--raft-snapshot-bytes 16384`), so that a node that
#                     comes back is behind the logs of the others and is
#                     sent a snapshot
#   lost-data         a node started again without its data, and on an
#                     older copy of it: it must refuse, or stop, and the
#                     others go on
#   all               every nemesis the test has but the change of members
#   membership        the members change: nodes are added, promoted, removed
#                     and replaced after losing their data (README.md)
#   membership-kill   the same while nodes and the leader node are killed
#   membership-partition  the same under partitions, also of the leader
#   membership-snapshot   the same with nodes killed and cut off and every
#                     shard cutting its log after every 16 KiB, so that a
#                     node that is added is sent a snapshot
#
# Options after `--` go to every run, e.g. `-- -seed 42 -rate 0`, and what
# follows a second `--` goes to every node, e.g. `-- -rate 0 -- --wal-sync never`; see
# README.md. Every run gets a line in <out>/runs.tsv: its number, seed,
# threads, workload, result and counts, among them how many operations had
# their connection closed by the server, how many snapshots were written,
# sent to another node and taken in, how many starts without data were
# refused and how many nodes stopped on an older copy, how many members were
# added, promoted and removed and how many removed nodes had ended by
# themselves, and for how long the test program itself stood still. The directory of a run that did not pass is kept as
# <out>/run-<number>/ with the history, the output of the test and the logs
# of the nodes; that of a run that passed is removed.
#
# A run in which the cluster did not serve in time while the test program
# itself was stopped for seconds (the machine slept, the container was
# paused) says nothing. It gets a line with the result VOID, its directory
# is kept as <out>/run-<number>-void-<attempt>/, and the run is repeated
# with a new seed, up to three times.
#
# The exit status is 0 if every run passed, 1 if a run found a violation or
# the cluster did not serve again in time, 2 if a run could not do its work.
#
# Environment:
#   SERVER_BIN       server binary to test instead of building one (it needs
#                    the `replication` feature)
#   SERVER_PROFILE   cargo profile the server is built with: `release` (the
#                    default) or `dev`
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

mix=all runs=30 duration=60s threads=1,2,4 workloads=register,multikey,counter,expiry first=1 out='' scratch='' hold=''
while [[ $# -gt 0 ]]; do
  case "$1" in
    -mix) mix="$2"; shift 2 ;;
    -runs) runs="$2"; shift 2 ;;
    -duration) duration="$2"; shift 2 ;;
    -threads) threads="$2"; shift 2 ;;
    -workloads) workloads="$2"; shift 2 ;;
    -first) first="$2"; shift 2 ;;
    -out) out="$2"; shift 2 ;;
    -scratch) scratch="$2"; shift 2 ;;
    -hold) hold="$2"; shift 2 ;;
    -short) mix=all runs=4 duration=15s; shift ;;
    --) shift; break ;;
    -h|--help) sed -n '2,80p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "campaign.sh: unknown option $1 (see -h)" >&2; exit 2 ;;
  esac
done

# Options of the test and of the server that belong to a mix.
mix_options=() mix_server=()
case "$mix" in
  delay) nemesis=delay ;;
  asymmetric) nemesis=partition-oneway ;;
  leader-partition) nemesis=partition-leader ;;
  flap) nemesis=partition-flap ;;
  kill-leader) nemesis=kill-leader ;;
  kill-majority) nemesis=kill-majority ;;
  pause-leader) nemesis=pause-leader ;;
  clock-skew) nemesis=clock-skew,kill-leader,pause-leader,partition-leader ;;
  snapshot) nemesis=kill,kill-leader,partition-isolate,partition-leader
            mix_options=(-fault-for 2s) mix_server=(--raft-snapshot-bytes 16384) ;;
  lost-data) nemesis=restart-empty,restart-stale ;;
  all) nemesis=partition,partition-leader,partition-flap,delay,kill,kill-leader,kill-majority,pause,pause-leader,clock-skew,restart-empty,restart-stale ;;
  membership) nemesis=membership ;;
  membership-kill) nemesis=membership,kill,kill-leader ;;
  membership-partition) nemesis=membership,partition,partition-leader ;;
  membership-snapshot) nemesis=membership,kill,partition-isolate
                       mix_options=(-fault-for 2s) mix_server=(--raft-snapshot-bytes 16384) ;;
  *) nemesis="$mix" ;;
esac
out="${out:-$here/results/campaign/${mix//,/+}}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
scratch="${scratch:-$out}"
mkdir -p "$scratch"
scratch="$(cd "$scratch" && pwd)"

if [[ -z "${SERVER_BIN:-}" ]]; then
  profile="${SERVER_PROFILE:-release}"
  (cd "$here/.." && cargo build --profile "$profile" --package shardcoredb --features replication)
  target_dir="$(cd "$here/.." && cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
  # The dev profile builds into `debug`.
  SERVER_BIN="$target_dir/${profile/#dev/debug}/shardcoredb"
fi
harness="${HARNESS_BIN:-}"
if [[ -z "$harness" ]]; then
  harness="$out/harness"
  (cd "$here" && go build -o "$harness" .)
fi

# The options after `--` on the command line are those of every run; what
# follows a second `--` among them goes to the server, after the mix's own.
run_options=() server_options=(${mix_server[@]+"${mix_server[@]}"})
to_server=false
for arg in "$@"; do
  if [[ "$arg" == "--" ]]; then
    to_server=true
  elif $to_server; then
    server_options+=("$arg")
  else
    run_options+=("$arg")
  fi
done

IFS=, read -r -a thread_list <<<"$threads"
IFS=, read -r -a workload_list <<<"$workloads"
table="$out/runs.tsv"
header=$'run\tmix\tseed\tthreads\tworkload\tduration\tresult\toperations\tok\trefused\tunknown\tfaults\tclosed\tsnapshots\tsent\ttaken_in\trefused_starts\tstopped_on_copy\tadded\tpromoted\tremoved\tremoved_ended\tstood_still\tdetail'
[[ -s "$table" ]] || printf '%s\n' "$header" >"$table"
if [[ "$(head -n 1 "$table")" != "$header" ]]; then
  echo "campaign.sh: $table has other columns than this version writes; give another directory with -out" >&2
  exit 2
fi

passed=0 failed=0 broken=0 void=0
for ((run = first; run < first + runs; run++)); do
  node_threads="${thread_list[$(((run - 1) % ${#thread_list[@]}))]}"
  workload="${workload_list[$(((run - 1) % ${#workload_list[@]}))]}"
  dir="$scratch/run-$run"
  for attempt in 1 2 3 4; do
    while [[ -n "$hold" && -e "$hold" ]]; do
      sleep 10
    done
    rm -rf "$dir"
    mkdir -p "$dir"
    status=0
    "$harness" -bin "$SERVER_BIN" -out "$dir" -nodes 3 -node-threads "$node_threads" \
      -workload "$workload" -keys 6 -nemesis "$nemesis" -duration "$duration" -recovery 20s \
      ${mix_options[@]+"${mix_options[@]}"} ${run_options[@]+"${run_options[@]}"} \
      -- ${server_options[@]+"${server_options[@]}"} >"$dir/output.txt" 2>&1 || status=$?

    seed="$(sed -n -E '1s/^seed ([0-9-]+),.*/\1/p' "$dir/output.txt")"
    counts="$(sed -n -E 's/^([0-9]+) operations \(([0-9]+) ok, ([0-9]+) refused, ([0-9]+) unknown\), ([0-9]+) faults injected.*/\1\t\2\t\3\t\4\t\5/p' "$dir/output.txt")"
    closed="$(sed -n -E 's/^([0-9]+) of the operations without a reply had their connection closed.*/\1/p' "$dir/output.txt")"
    snapshots="$(sed -n -E 's/^([0-9]+) snapshots written and logs cut, ([0-9]+) snapshots sent to nodes behind the logs, ([0-9]+) taken in.*/\1\t\2\t\3/p' "$dir/output.txt")"
    lost="$(sed -n -E 's/^([0-9]+) starts on an emptied data directory refused, ([0-9]+) nodes started on an older copy.*/\1\t\2/p' "$dir/output.txt")"
    members="$(sed -n -E 's/^([0-9]+) members added, ([0-9]+) promoted, ([0-9]+) removed .*/\1\t\2\t\3/p' "$dir/output.txt")"
    ended="$(sed -n -E 's/^[0-9]+ nodes were removed: ([0-9]+) ended by themselves.*/\1/p' "$dir/output.txt")"
    still="$(sed -n -E 's/^the test program stood still for ([^ ]+) in all.*/\1/p' "$dir/output.txt")"
    case "$status" in
      0) result=PASS detail= ;;
      1) result=FAIL
         detail="$(grep -m 1 -E '^FAIL' "$dir/output.txt" || true)"
         # What a second check under a weaker rule says about the failure.
         if because="$(grep -m 1 -E '^the history is linearizable if' "$dir/output.txt")"; then
           detail="$detail [$because]"
         fi ;;
      3) result=VOID
         detail="$(grep -m 1 -E '^(VOID|error)' "$dir/output.txt" || true)" ;;
      *) result=ERROR
         detail="$(grep -m 1 -E '^error' "$dir/output.txt" || tail -n 1 "$dir/output.txt")" ;;
    esac
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$run" "$mix" "${seed:--}" "$node_threads" "$workload" \
      "$duration" "$result" "${counts:-$'-\t-\t-\t-\t-'}" "${closed:--}" "${snapshots:-$'-\t-\t-'}" "${lost:-$'0\t0'}" \
      "${members:-$'0\t0\t0'}" "${ended:-0}" "${still:-0}" "$detail" >>"$table"
    echo "run $run: $result  seed ${seed:--}, $node_threads threads, $workload${detail:+: $detail}"
    # The data directories of the nodes are large and say nothing that the
    # nodes' own output does not.
    rm -rf "$dir"/node-*/data "$dir"/node-*/data.kept "$dir"/node-*/data.older
    if [[ "$result" == VOID && "$attempt" -lt 4 ]]; then
      void=$((void + 1))
      rm -rf "$out/run-$run-void-$attempt"
      mv "$dir" "$out/run-$run-void-$attempt"
      continue
    fi
    break
  done
  case "$result" in
    PASS) passed=$((passed + 1)); rm -rf "$dir" ;;
    FAIL) failed=$((failed + 1)) ;;
    *) broken=$((broken + 1)) ;;
  esac
  if [[ "$result" != PASS && "$dir" != "$out/run-$run" ]]; then
    rm -rf "$out/run-$run"
    mv "$dir" "$out/run-$run"
  fi
done

echo "$mix: $passed passed, $failed failed, $broken could not run, $void repeated because the test program stood still; table: $table"
if [[ "$failed" -gt 0 ]]; then
  exit 1
fi
if [[ "$broken" -gt 0 ]]; then
  exit 2
fi
