"""A pinned file appended to, never edited (ADR-0047 K2b-7e-2b-3d-3b-4a), on
every commit since a floor (K2b-7e-6b-2c-1).

Usage: append_only.py FLOOR FILE...

Every commit past FLOOR to HEAD, against each of its parents, and the
working tree against HEAD: a parent's lines, each with its end, must be an
order-preserving subsequence of the commit's. A line appended passes, and
so does a merge interleaving two appenders; a line edited, removed or moved
fails, a line edited and restored in the next commit fails at the first, and
a file present at a parent and absent at the commit fails. The history is
walked whole, never limited to the file's path: a merge equal to one parent
is the one that dropped the other's lines.

FLOOR is a commit HEAD descends from, holding each FILE: a file the walk
cannot anchor there fails (renamed with this list, say). The history before
it is not read: it holds the re-makes made in place before the walk existed.
Moving FLOOR (`append_only.floor`) is the one exception, a reviewed commit
the ADR records. A file's every line ends with a newline and none is empty.

The standard library and git only; run by the Makefile's `append-only`,
which `all` runs, and by CI on every push.
"""

import subprocess
import sys


def git(*args):
    return subprocess.run(["git", *args], capture_output=True)


def shown(rev, path, cache):
    """The file at `rev`, or None where it is absent."""
    if (rev, path) not in cache:
        out = git("show", f"{rev}:{path}")
        cache[(rev, path)] = out.stdout if out.returncode == 0 else None
    return cache[(rev, path)]


def lines(data):
    """Its lines, each with its end; a last one without it, as it is."""
    parts = data.split(b"\n")
    return [p + b"\n" for p in parts[:-1]] + ([parts[-1]] if parts[-1] else [])


def first_lost(before, now):
    """The index of the first of `before`'s lines `now` does not keep in
    order, or None if it keeps them all."""
    rest = iter(now)
    for i, line in enumerate(before):
        if not any(other == line for other in rest):
            return i
    return None


def malformed(data):
    if data and not data.endswith(b"\n"):
        return "its last line has no end"
    if data.startswith(b"\n") or b"\n\n" in data:
        return "an empty line"
    return None


def kept(path, parent, before, child, now):
    """Why `child` does not keep what `parent` pinned; None if it does."""
    if before is None:
        return None
    if now is None:
        return f"{path}: present at {parent}, absent at {child}: a pinned file is never removed"
    lost = first_lost(lines(before), lines(now))
    if lost is not None:
        return (
            f"{path}: line {lost + 1} of {parent} is not kept, in order, at {child}: "
            "a pinned line is appended to, never edited, removed or moved"
        )
    why = malformed(now)
    return f"{path}: at {child}, {why}" if why else None


def main():
    if len(sys.argv) < 3:
        sys.exit("usage: append_only.py FLOOR FILE...")
    floor, paths = sys.argv[1], sys.argv[2:]
    resolved = git("rev-parse", "--verify", "--quiet", f"{floor}^{{commit}}")
    if not floor or resolved.returncode != 0:
        sys.exit(f"{floor!r}: no such commit here; the walk has no floor")
    floor = resolved.stdout.decode().strip()
    if git("merge-base", "--is-ancestor", floor, "HEAD").returncode != 0:
        sys.exit(f"{floor}: HEAD does not descend from it; the walk has no floor")
    walked = git("rev-list", "--parents", f"{floor}..HEAD")
    if walked.returncode != 0:
        sys.exit(walked.stderr.decode())
    links = [
        (commit, parent)
        for row in walked.stdout.decode().splitlines()
        for commit, *parents in [row.split()]
        for parent in parents
    ]
    cache = {}
    failed = []
    for path in paths:
        if shown(floor, path, cache) is None:
            failed.append(f"{path}: absent at the floor {floor}; a pinned file is walked from where it is")
            continue
        for commit, parent in links:
            why = kept(path, parent, shown(parent, path, cache), commit, shown(commit, path, cache))
            if why:
                failed.append(why)
        try:
            with open(path, "rb") as f:
                now = f.read()
        except FileNotFoundError:
            now = None
        head = shown("HEAD", path, cache)
        why = kept(path, "HEAD", head, "the working tree", now)
        if why:
            failed.append(why)
        elif now is not None:
            print(
                f"{path}: {len(links)} links walked since {floor[:12]}; "
                f"{len(lines(head or b''))} lines of HEAD kept, "
                f"{len(lines(now)) - len(lines(head or b''))} appended"
            )
    if failed:
        sys.exit("\n".join(failed))


if __name__ == "__main__":
    main()
