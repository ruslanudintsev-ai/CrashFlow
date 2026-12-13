"""Dependency-graph algorithms: cycle detection and reachability.

An edge ``(task, dep)`` means *task depends on dep*, i.e. ``dep`` must finish
successfully before ``task`` becomes runnable.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Mapping


def find_cycle(nodes: Iterable[str], edges: Iterable[tuple[str, str]]) -> list[str] | None:
    """Return a concrete cycle as a node path, or ``None`` when the graph is acyclic.

    Uses Kahn's algorithm for the acyclic verdict (linear in ``V + E``) and only
    walks the residual subgraph when a cycle exists, so the common case stays
    cheap enough for a 10k-node batch import.
    """
    node_set = set(nodes)
    edges = [(a, b) for a, b in edges if a in node_set and b in node_set]
    dependents: dict[str, list[str]] = {n: [] for n in node_set}
    unmet: dict[str, int] = {n: 0 for n in node_set}
    for task, dep in edges:
        dependents[dep].append(task)
        unmet[task] += 1

    queue = deque(n for n, c in unmet.items() if c == 0)
    resolved = 0
    while queue:
        node = queue.popleft()
        resolved += 1
        for child in dependents[node]:
            unmet[child] -= 1
            if unmet[child] == 0:
                queue.append(child)

    if resolved == len(node_set):
        return None

    residual = {n for n, c in unmet.items() if c > 0}
    return _extract_cycle(residual, edges)


def _extract_cycle(residual: set[str], edges: Iterable[tuple[str, str]]) -> list[str]:
    """Find one cycle inside the residual subgraph.

    Walks the *dependency* direction (``task -> dep``) so that each consecutive
    pair of the returned path is a real edge. Every residual node still has at
    least one unresolved dependency that is itself residual, so the walk cannot
    dead-end and must eventually revisit a node.
    """
    deps: dict[str, list[str]] = {n: [] for n in residual}
    for task, dep in edges:
        if task in residual and dep in residual:
            deps[task].append(dep)

    for start in sorted(residual):
        path: list[str] = []
        index: dict[str, int] = {}
        node: str | None = start
        while node is not None:
            if node in index:
                return path[index[node] :] + [node]
            index[node] = len(path)
            path.append(node)
            node = deps[node][0] if deps[node] else None
    raise AssertionError("residual subgraph must contain a cycle")  # pragma: no cover


def topological_order(
    nodes: Iterable[str], edges: Iterable[tuple[str, str]]
) -> list[str]:
    """Return dependencies-first ordering; raises ``ValueError`` on a cycle."""
    cycle = find_cycle(nodes, edges)
    if cycle is not None:
        raise ValueError("cycle: " + " -> ".join(cycle))

    node_set = set(nodes)
    dependents: dict[str, list[str]] = {n: [] for n in node_set}
    unmet: dict[str, int] = {n: 0 for n in node_set}
    for task, dep in edges:
        dependents[dep].append(task)
        unmet[task] += 1

    ready = sorted(n for n, c in unmet.items() if c == 0)
    queue = deque(ready)
    order: list[str] = []
    while queue:
        node = queue.popleft()
        order.append(node)
        for child in sorted(dependents[node]):
            unmet[child] -= 1
            if unmet[child] == 0:
                queue.append(child)
    return order


def reachable(
    edges: Iterable[tuple[str, str]], source: str, target: str
) -> bool:
    """True when ``target`` is reachable from ``source`` by following dependency edges."""
    if source == target:
        return True
    adjacency: dict[str, list[str]] = {}
    for task, dep in edges:
        adjacency.setdefault(dep, []).append(task)
    seen = {source}
    stack = [source]
    while stack:
        node = stack.pop()
        for nxt in adjacency.get(node, ()):
            if nxt == target:
                return True
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return False


def transitive_dependents(
    dependents_of: Mapping[str, Iterable[str]], root: str
) -> set[str]:
    """All tasks that transitively depend on ``root`` (excluding ``root`` itself)."""
    seen: set[str] = set()
    stack = [root]
    while stack:
        node = stack.pop()
        for child in dependents_of.get(node, ()):
            if child not in seen:
                seen.add(child)
                stack.append(child)
    return seen
