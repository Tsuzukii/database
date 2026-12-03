"""Commit-time Serializable Snapshot Isolation (SSI) certification graph.

Authors: Han Yan (hy3512), Xiong Zhen (zx2060)
Date: 2026-11-26 to 2026-12-01
LLM assistance: see Final Design Document
"""

from collections import defaultdict, deque


Neighbors = dict[int, tuple[str, ...]]


class SerializationGraph:
    """Directed multiversion dependency graph for commit-time SSI certification."""

    def __init__(self):
        """Initialize an empty commit history and dependency indexes.

        Author: Han Yan (hy3512)
        Date: 2026-11-26
        Description: Seeds node 0 ('initial') for initial variable values and allocates
            adjacency maps plus next-writer and uncommitted-successor reader indexes.
        Inputs: None.
        Outputs: None.
        Side effects: Initializes self.names, self.edges, self.next_writer, and self.readers.
        """
        self.names = ["initial"]
        self.edges: list[Neighbors] = [{}]
        self.next_writer: dict[tuple[int, int], int] = {}
        self.readers: dict[tuple[int, int], list[int]] = {}

    def cycle(self, candidate: int, incoming: Neighbors, outgoing: Neighbors):
        """Search for a directed cycle through a proposed commit without mutating the graph.

        Author: Han Yan (hy3512), Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6))
        Date: 2026-11-30
        Description: Runs breadth-first search from candidate's outgoing neighbors to any
            incoming neighbor, reconstructing a simple cycle with RW prioritized per hop.
        Inputs:
            candidate (int) - tentative node ID for the committing transaction.
            incoming (Neighbors) - committed predecessors mapped to sorted edge types.
            outgoing (Neighbors) - committed successors mapped to sorted edge types.
        Outputs: list[tuple[int, str, int]] of (source, edge_type, target) hops, or [].
        Side effects: None.
        """
        if not incoming or not outgoing:
            return []
        # One type per hop suffices for a witness. Sorted types put RW first.
        parents = {node: (candidate, kinds[0]) for node, kinds in outgoing.items()}
        todo = deque(outgoing)
        while todo:
            node = todo.popleft()
            if node in incoming:
                path = [(node, incoming[node][0], candidate)]
                while node != candidate:
                    parent, kind = parents[node]
                    path.append((parent, kind, node))
                    node = parent
                return list(reversed(path))
            for neighbor, kinds in self.edges[node].items():
                if neighbor not in parents:
                    parents[neighbor] = (node, kinds[0])
                    todo.append(neighbor)
        return []

    def certify(self, name: str, reads: dict[int, int], overwrites: dict[int, int]):
        """Certify a transaction against the multiversion serialization graph at commit time.

        Author: Han Yan (hy3512), Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6))
        Date: 2026-12-01
        Description: Derives all WR, WW, and RW edges (preserving parallel edge types on the
            same pair), checks for a cycle containing consecutive RW edges, and installs the
            node and version indexes atomically only if certification succeeds.
        Inputs:
            name (str) - transaction identifier (e.g., 'T1').
            reads (dict[int, int]) - external {variable: version_writer} observed by tx.
            overwrites (dict[int, int]) - {variable: previous_version_writer} replaced by tx.
        Outputs: (commit_number, None) on success, or (0, formatted_cycle_witness) on abort.
        Side effects: On success, appends to self.names/self.edges and updates self.next_writer
            and self.readers; on abort, leaves the graph and indexes completely unchanged.
        """
        candidate = len(self.names)
        incoming_kinds: defaultdict[int, set[str]] = defaultdict(set)
        outgoing: Neighbors = {}
        for x, version in reads.items():
            if version:
                incoming_kinds[version].add("WR")
            successor = self.next_writer.get((x, version))
            if successor is not None:
                outgoing[successor] = ("RW",)
        for x, previous in overwrites.items():
            if previous:
                incoming_kinds[previous].add("WW")
            for reader in self.readers.get((x, previous), ()):
                incoming_kinds[reader].add("RW")

        incoming = {source: tuple(sorted(kinds)) for source, kinds in incoming_kinds.items()}
        path = self.cycle(candidate, incoming, outgoing)
        if path:
            # At the earliest committer in an SI cycle, both preceding edges
            # must be RW: a WR/WW predecessor would have committed even earlier.
            assert any(kind == "RW" and path[i - 1][1] == "RW"
                       for i, (_, kind, _) in enumerate(path))
            witness = name
            for _, kind, target in path:
                target_name = name if target == candidate else self.names[target]
                witness += f"-{kind}->{target_name}"
            return 0, witness

        self.names.append(name)
        self.edges.append(outgoing)
        for source, kinds in incoming.items():
            self.edges[source][candidate] = kinds
        for key in reads.items():
            if key not in self.next_writer:
                self.readers.setdefault(key, []).append(candidate)
        for key in overwrites.items():
            self.next_writer[key] = candidate
            self.readers.pop(key, None)
        return candidate, None
