"""What the docs say a weave plan is, written without the planner's code.

``docs/concepts/thread-weave-loom.md`` § Weave: a weave's "Dependency DAG -- Defines which
threads must complete before others can start. Dependencies are auto-inferred from
source/target relationships (if thread B reads from thread A's target, B depends on A) and can
be declared explicitly", and "Independent threads within a weave run in parallel".

Several threads may write one target (``docs/guides/engine-internals.md`` § Planning, "Check
target ownership") only when "explicit dependencies ... fully serialize the writers into a
chain" — consumers "then depend on the *last* writer" — or when "every writer of the target
carries a thread-entry ``condition``" — consumers "depend on *every* writer". Otherwise the
weave is rejected (D102).

Left open by the docs, so not compared: the order of threads within one group, and
dependencies through lookups (a separate planning step).

So a thread's dependencies are its declared ones plus the threads whose targets it reads; a
cycle among them can't be planned; otherwise each thread runs in the earliest group after all
its dependencies, and threads in one group run together.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

Edges = Mapping[str, set[str]]


def dependencies(
    names: Sequence[str],
    declared: Mapping[str, Sequence[str]],
    reads: Mapping[str, Sequence[str]],
) -> dict[str, set[str]]:
    """Each thread's dependencies: declared ones plus the threads whose targets it reads."""
    return {name: set(declared.get(name, ())) | set(reads.get(name, ())) for name in names}


def levels(names: Sequence[str], edges: Edges) -> dict[str, int] | None:
    """Each thread's group: one past its deepest dependency. ``None`` when there is a cycle."""
    level: dict[str, int] = {}
    visiting: set[str] = set()

    def visit(name: str) -> bool:
        if name in level:
            return True
        if name in visiting:
            return False
        visiting.add(name)
        deepest = -1
        for dep in sorted(edges[name]):
            if not visit(dep):
                return False
            deepest = max(deepest, level[dep])
        visiting.discard(name)
        level[name] = deepest + 1
        return True

    return level if all(visit(name) for name in sorted(names)) else None


def is_cycle(path: Sequence[str], edges: Edges) -> bool:
    """``path`` is a closed walk along dependency edges (``a, b, …, a``)."""
    if len(path) < 2 or path[0] != path[-1]:
        return False
    return all(nxt in edges[step] for step, nxt in zip(path, path[1:], strict=False))


def shortest_cycle(edges: Edges) -> int | None:
    """The length of the shortest cycle (1 for a thread on itself), or ``None`` if acyclic."""
    best: int | None = None
    for start in sorted(edges):
        frontier, seen, steps = {start}, set(), 0
        while frontier and (best is None or steps < best):
            steps += 1
            nxt: set[str] = set()
            for name in frontier:
                for dep in edges[name]:
                    if dep == start:
                        best = steps if best is None else min(best, steps)
                    elif dep not in seen:
                        seen.add(dep)
                        nxt.add(dep)
            frontier = nxt
    return best


def upstream(name: str, declared: Mapping[str, Sequence[str]]) -> set[str]:
    """Every thread ``name`` reaches through declared dependencies, itself excluded."""
    seen: set[str] = set()
    stack = list(declared.get(name, ()))
    while stack:
        here = stack.pop()
        if here not in seen:
            seen.add(here)
            stack.extend(declared.get(here, ()))
    return seen


def last_of_chain(writers: Sequence[str], declared: Mapping[str, Sequence[str]]) -> str | None:
    """The last writer when declared dependencies put ``writers`` in one chain, else ``None``."""
    before = {writer: upstream(writer, declared) for writer in writers}
    ordered = all(
        a in before[b] or b in before[a] for i, a in enumerate(writers) for b in writers[i + 1 :]
    )
    if not ordered:
        return None
    last = [w for w in writers if all(o in before[w] for o in writers if o != w)]
    return last[0] if len(last) == 1 else None
