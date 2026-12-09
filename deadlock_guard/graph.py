"""Wait-for graph with online cycle detection.

Nodes are task ids. A directed edge ``waiter -> holder`` means ``waiter`` is
blocked on a resource currently held by ``holder``. A cycle in this graph is
a necessary and sufficient condition for deadlock among the involved tasks.

The graph itself is not thread-safe; callers must hold the LockManager's
condition lock when mutating or scanning it, which makes every detection pass
a consistent snapshot of the system.
"""

from __future__ import annotations


class WaitForGraph:
    def __init__(self) -> None:
        self._edges: dict[str, set[str]] = {}

    def add_edge(self, waiter: str, holder: str) -> None:
        if waiter == holder:
            return
        self._edges.setdefault(waiter, set()).add(holder)

    def remove_waiter(self, waiter: str) -> None:
        """Drop all outgoing edges once a task stops waiting."""
        self._edges.pop(waiter, None)

    def holders_of(self, waiter: str) -> frozenset[str]:
        return frozenset(self._edges.get(waiter, ()))

    def waiters(self) -> list[str]:
        return list(self._edges)

    def find_cycle(self) -> list[str] | None:
        """Return one cycle as a node list, or None if the graph is acyclic.

        Iterative three-color DFS. Runs in O(V + E) over currently blocked
        tasks only, so scans stay cheap even with many idle/running tasks.
        """
        WHITE, GRAY, BLACK = 0, 1, 2
        color: dict[str, int] = {node: WHITE for node in self._edges}

        for root in self._edges:
            if color[root] != WHITE:
                continue
            stack: list[tuple[str, list[str]]] = [(root, [root])]
            color[root] = GRAY
            while stack:
                node, path = stack[-1]
                advanced = False
                for nxt in self._edges.get(node, ()):
                    state = color.get(nxt, WHITE)
                    if state == GRAY:
                        start = path.index(nxt)
                        return path[start:]
                    if state == WHITE:
                        color[nxt] = GRAY
                        stack.append((nxt, path + [nxt]))
                        advanced = True
                        break
                if not advanced:
                    color[node] = BLACK
                    stack.pop()
        return None
