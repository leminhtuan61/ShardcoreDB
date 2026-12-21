#!/usr/bin/env python3
"""Command streams for the churn steps of bench/memory.sh.

Usage: keystream.py deletes --keys N --delete-pct P --seed S --key-min M --prefix X
                            --del-out FILE --get-out FILE
       keystream.py sets    --keys N --delete-pct P --seed S --key-min M --prefix X
                            --ttl SECONDS --replies FILE --out FILE

`deletes` picks the keys to delete and writes one `DEL key` per deleted key, in
random order, plus one `GET key` per surviving key. `sets` reads the replies to
those GETs and writes one `SET key value [EX ttl]` per survivor with a value of
the same length, so that a fresh server can be loaded with exactly what
survived.

The choice depends only on the arguments: every key gets a number from a seeded
generator and the keys with the smallest numbers are deleted. The same stream
is sent to every target. A stream is one inline command per line, so that the
sender can cut it into batches by counting lines. Standard library only.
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


def key_name(prefix, key_min, number):
    return f"{prefix}{key_min + number}".encode()


def bulk_lengths(data):
    """Lengths of the bulk strings in a stream of GET replies."""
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
        yield length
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
        lengths = list(bulk_lengths(f.read()))
    if len(lengths) != len(survivors):
        sys.exit(f"{len(lengths)} replies for {len(survivors)} surviving keys")
    with open(args.out, "wb") as f:
        for number, length in zip(survivors, lengths):
            parts = [b"SET", key_name(args.prefix, args.key_min, number), b"x" * length]
            if args.ttl:
                parts += [b"EX", str(args.ttl).encode()]
            f.write(command(*parts))
    print(f"survivor_keys={len(survivors)}")
    print(f"survivor_value_bytes={sum(lengths)}")


if __name__ == "__main__":
    main()
