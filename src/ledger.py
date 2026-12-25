"""The scorer's record of every flow it has scored: one JSON line per flow, in a plain file.

A line is [flow ID, batch, truth, prediction, seconds from sending to scoring]. Lines are only ever added, so
a batch that Spark repeats after a crash shows up twice. A crash can cut the last line short: such a line
does not count as scored.
"""
import json
import os

FIELDS = 5


def read(path):
    """All whole lines, and the number of broken ones."""
    good, broken = [], 0
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    row = json.loads(line)
                    if len(row) != FIELDS:
                        raise ValueError
                    good.append(row)
                except (ValueError, TypeError):
                    broken += 1
    return good, broken


def open_for_append(path):
    """Close a line that a crash cut short, and return the IDs already scored."""
    if os.path.exists(path) and os.path.getsize(path):
        with open(path, "rb+") as f:
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                f.write(b"\n")
    return {row[0] for row in read(path)[0]}


def append(path, rows):
    """Returns only once the rows are handed to the disk; Spark marks the batch done after that."""
    with open(path, "a", encoding="utf-8") as f:
        f.write("".join(json.dumps(row) + "\n" for row in rows))
        f.flush()
        os.fsync(f.fileno())
