"""Graph algorithms: cycle detection, ordering, reachability."""

from __future__ import annotations

import random

import pytest

from crashflow.graph import find_cycle, reachable, topological_order, transitive_dependents


def test_acyclic_chain_has_no_cycle():
    assert find_cycle(["a", "b", "c"], [("b", "a"), ("c", "b")]) is None


def test_self_dependency_is_a_cycle():
    cycle = find_cycle(["a"], [("a", "a")])
    assert cycle is not None
    assert cycle[0] == cycle[-1] == "a"


def test_two_node_cycle():
    cycle = find_cycle(["a", "b"], [("a", "b"), ("b", "a")])
    assert cycle is not None
    assert set(cycle) == {"a", "b"}
    assert cycle[0] == cycle[-1]


def test_cycle_reported_is_a_real_closed_walk():
    edges = [("d", "c"), ("c", "b"), ("b", "a"), ("a", "d"), ("e", "d")]
    cycle = find_cycle(["a", "b", "c", "d", "e"], edges)
    assert cycle is not None
    assert cycle[0] == cycle[-1]
    # every consecutive pair must be an edge in the dependency direction
    edge_set = set(edges)
    for left, right in zip(cycle, cycle[1:], strict=False):
        assert (left, right) in edge_set


def test_diamond_is_acyclic():
    edges = [("left", "root"), ("right", "root"), ("join", "left"), ("join", "right")]
    assert find_cycle(["root", "left", "right", "join"], edges) is None


def test_disconnected_components():
    edges = [("b", "a"), ("d", "c")]
    assert find_cycle(["a", "b", "c", "d", "e"], edges) is None


def test_edges_to_unknown_nodes_are_ignored():
    assert find_cycle(["a"], [("a", "ghost")]) is None


def test_long_cycle_is_detected():
    nodes = [f"n{i}" for i in range(500)]
    edges = [(f"n{i}", f"n{i - 1}") for i in range(1, 500)]
    edges.append(("n0", "n499"))
    cycle = find_cycle(nodes, edges)
    assert cycle is not None
    assert len(cycle) == 501


def test_random_dag_is_acyclic_and_random_cycle_is_detected():
    rng = random.Random(1234)
    n = 400
    nodes = [f"t{i}" for i in range(n)]
    order = nodes[:]
    rng.shuffle(order)
    edges = []
    for i, node in enumerate(order):
        for _ in range(rng.randint(0, 4)):
            if i:
                edges.append((node, order[rng.randrange(i)]))
    assert find_cycle(nodes, edges) is None

    assert edges, "the random DAG must contain at least one edge"
    task, dep = edges[0]
    edges.append((dep, task))  # reversing an existing edge always closes a cycle
    assert find_cycle(nodes, edges) is not None


def test_topological_order_respects_dependencies():
    edges = [("b", "a"), ("c", "a"), ("d", "b"), ("d", "c")]
    order = topological_order(["a", "b", "c", "d"], edges)
    position = {node: i for i, node in enumerate(order)}
    for task, dep in edges:
        assert position[dep] < position[task]


def test_topological_order_rejects_cycles():
    with pytest.raises(ValueError):
        topological_order(["a", "b"], [("a", "b"), ("b", "a")])


def test_reachable_follows_dependency_edges():
    # b depends on a, c depends on b  =>  c is reachable from a
    edges = [("b", "a"), ("c", "b")]
    assert reachable(edges, "a", "c")
    assert reachable(edges, "a", "b")
    assert not reachable(edges, "b", "a")
    assert reachable(edges, "a", "a")


def test_transitive_dependents_excludes_root():
    dependents = {"a": ["b"], "b": ["c"], "c": ["d"], "x": ["y"]}
    assert transitive_dependents(dependents, "a") == {"b", "c", "d"}
    assert transitive_dependents(dependents, "d") == set()
    assert transitive_dependents(dependents, "x") == {"y"}
