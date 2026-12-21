#!/usr/bin/env python3
"""Command streams for the churn steps of bench/memory.sh.

Usage: keystream.py deletes --keys N --delete-pct P --seed S --key-min M --prefix X
                            --del-out FILE --get-out FILE
       keystream.py sets    --keys N --delete-pct P --seed S --key-min M --prefix X
                            --ttl SECONDS --window N --replies FILE --out FILE
                            --batches-out FILE

`deletes` picks the keys to delete and writes one `DEL key` per deleted key, in
random order, plus one `GET key` per surviving key. `sets` reads the replies to
those GETs and writes one `SET key value [EX ttl]` per survivor with the value
that was read, byte for byte, so that a fresh server can be loaded with exactly
what survived, whatever the values are made of.

The choice depends only on the arguments: every key gets a number from a seeded
generator and the keys with the smallest numbers are deleted. The same stream
is sent to every target.

The DEL and GET streams are one inline command per line, so that the sender can
cut them into batches by counting lines. The SET stream carries values that may
hold any byte, so it is written as RESP arrays, with a second file that gives
the size of each batch of `--window` commands as "<bytes> <commands>".
Standard library only.
"""

import argparse
import random
import sys


def choose(keys, delete_pct, seed):
    """(deleted key numbers in deletion order, surviving key numbers ascending)."""
    rng = random.Random(seed)
    draws = [rng.random() for _ in range(keys)]
    order = sorted(range(keys), key=draws.__getitem__)
    cut = keys * delete_pct // 100
    return order[:cut], sorted(order[cut:])


def command(*parts):
    """An inline command; none of the parts contains a space or a line break."""
    return b" ".join(parts) + b"\r\n"


def resp_command(*parts):
    """A command as a RESP array; the parts may hold any bytes."""
    return b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n%s\r\n" % (len(p), p) for p in parts)


def key_name(prefix, key_min, number):
    return f"{prefix}{key_min + number}".encode()


def bulk_strings(data):
    """The bulk strings in a stream of GET replies."""
    at = 0
    while at < len(data):
        end = data.index(b"\r\n", at)
        line = data[at:end]
        if line.startswith(b"+PONG"):
            return
        if not line.startswith(b"$"):
            sys.exit(f"unexpected reply {line[:40]!r}")
        length = int(line[1:])
        if length < 0:
            sys.exit("a surviving key is missing")
        yield data[end + 2 : end + 2 + length]
        at = end + 2 + length + 2


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("mode", choices=["deletes", "sets"])
    parser.add_argument("--keys", type=int, required=True)
    parser.add_argument("--delete-pct", type=int, required=True)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--key-min", type=int, required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--del-out")
    parser.add_argument("--get-out")
    parser.add_argument("--ttl", type=int, default=0)
    parser.add_argument("--replies")
    parser.add_argument("--out")
    parser.add_argument("--window", type=int, default=16)
    parser.add_argument("--batches-out")
    args = parser.parse_args()

    deleted, survivors = choose(args.keys, args.delete_pct, args.seed)
    if args.mode == "deletes":
        with open(args.del_out, "wb") as f:
            f.writelines(command(b"DEL", key_name(args.prefix, args.key_min, n)) for n in deleted)
        with open(args.get_out, "wb") as f:
            f.writelines(command(b"GET", key_name(args.prefix, args.key_min, n)) for n in survivors)
        print(f"deleted_keys={len(deleted)}")
        print(f"survivor_keys={len(survivors)}")
        return

    with open(args.replies, "rb") as f:
        values = list(bulk_strings(f.read()))
    if len(values) != len(survivors):
        sys.exit(f"{len(values)} replies for {len(survivors)} surviving keys")
    commands = []
    for number, value in zip(survivors, values):
        parts = [b"SET", key_name(args.prefix, args.key_min, number), value]
        if args.ttl:
            parts += [b"EX", str(args.ttl).encode()]
        commands.append(resp_command(*parts))
    with open(args.out, "wb") as f, open(args.batches_out, "w") as batches:
        for at in range(0, len(commands), args.window):
            batch = commands[at : at + args.window]
            f.writelines(batch)
            batches.write(f"{sum(map(len, batch))} {len(batch)}\n")
    print(f"survivor_keys={len(survivors)}")
    print(f"survivor_value_bytes={sum(map(len, values))}")


if __name__ == "__main__":
    main()
