"""Transaction manager: ordered scheduling, available-copies routing, and SSI commits.

Authors: Han Yan (hy3512), Xiong Zhen (zx2060)
Date: 2026-11-18 to 2026-12-02
LLM assistance: see Final Design Document
"""

from __future__ import annotations

from dataclasses import dataclass, field
from multiprocessing.connection import Connection
from typing import NamedTuple, TextIO

from commands import Command
from ssi import SerializationGraph
from storage import SITES, VARIABLES, copies, request


class Version(NamedTuple):
    """Committed version metadata pairing a commit number with eligible readable sites."""

    writer: int                      # Commit number, zero for initial values.
    eligible: tuple[int, ...]        # Sites known to hold it continuously up to begin.


@dataclass
class Transaction:
    """In-flight transaction state, frozen snapshot, private writes, and site write epochs."""

    name: str
    start: int
    snapshot: dict[int, Version]
    reads: dict[int, int] = field(default_factory=dict)
    writes: dict[int, int] = field(default_factory=dict)
    targets: dict[int, tuple[int, ...]] = field(default_factory=dict)
    first_write_epoch: dict[int, int] = field(default_factory=dict)


@dataclass
class Pending:
    """Queued operation awaiting site availability, with one-time wait-announcement tracking."""

    command: Command
    announced: bool = False


def site_list(sites: tuple[int, ...]) -> str:
    """Format an ordered tuple of site IDs into a bracketed comma-separated string.

    Author: Han Yan (hy3512)
    Date: 2026-11-18
    Description: Produces the standard '[1,2,...]' site list format for write and wait records.
    Inputs: sites (tuple[int, ...]) - ordered site IDs.
    Outputs: str formatted as '[s1,s2,...]'.
    Side effects: None.
    """
    return "[" + ",".join(map(str, sites)) + "]"


class TransactionManager:
    """Global coordinator routing commands to site servers and enforcing Available Copies + SSI."""

    def __init__(self, sites: dict[int, Connection], output: TextIO, diagnostics: TextIO):
        """Initialize the transaction manager for a fresh database run.

        Author: Han Yan (hy3512)
        Date: 2026-11-19
        Description: Sets all ten sites as up at failure epoch 0, initializes version heads
            to initial values, and creates empty transaction, queue, and graph structures.
        Inputs:
            sites (dict[int, Connection]) - live IPC pipes indexed by site ID 1..10.
            output (TextIO) - stream for event output (stdout).
            diagnostics (TextIO) - stream for debug state and error output (stderr).
        Outputs: None.
        Side effects: Initializes internal manager state and an empty SerializationGraph.
        """
        self.sites = sites
        self.output = output
        self.diagnostics = diagnostics
        self.up = set(SITES)
        self.epochs = dict.fromkeys(SITES, 0)
        self.heads = {x: Version(0, copies(x)) for x in VARIABLES}
        self.active: dict[str, Transaction] = {}
        self.finished: set[str] = set()
        self.pending: list[Pending] = []
        self.graph = SerializationGraph()

    def step(self, command: Command | None, tick: int) -> None:
        """Process one parsed input line at the current tick, then retry queued operations.

        Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6), Antigravity)
        Date: 2026-11-21 (updated 2026-12-02)
        Description: Handles begin (freezing snapshot metadata and notifying all up sites),
            fail/recover, dump, querystate, and queues R/W/end commands for active transactions
            before invoking retry_pending().
        Inputs:
            command (Command | None) - parsed instruction, or None for blank/comment lines.
            tick (int) - 1-based logical clock tick matching the input line number.
        Outputs: None.
        Side effects: Mutates manager state, sends IPC messages to sites, writes events to
            output/diagnostics, and raises ValueError on reused or unknown transaction IDs.
        """
        if command is not None:
            name = command.transaction
            if command.kind == "begin":
                if name in self.active or name in self.finished:
                    raise ValueError(f"reused transaction identifier: {name}")
                self.active[name] = Transaction(name, tick, self.heads.copy())
                for site in SITES:
                    if site in self.up:
                        request(self.sites[site], "begin", name, tick)
            elif command.kind in ("fail", "recover"):
                self.change_site(command.site, command.kind)
            elif command.kind == "dump":
                self.dump()
            elif command.kind == "querystate":
                self.query_state(tick)
            elif name in self.active:
                self.pending.append(Pending(command))
            elif name not in self.finished:
                raise ValueError(f"transaction has not begun: {name}")
        self.retry_pending()

    def change_site(self, site: int, event: str) -> None:
        """Apply a site failure or recovery event immediately before subsequent operations.

        Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6))
        Date: 2026-11-22
        Description: On fail of an up site, notifies the site process, increments its failure
            epoch, and removes it from future snapshot eligibility of all replicated variables.
            On recover of a down site, notifies the site process and marks it up again.
        Inputs:
            site (int) - site identifier in 1..10.
            event (str) - either 'fail' or 'recover'.
        Outputs: None.
        Side effects: Sends 'fail'/'recover' RPC to the site process and updates self.up,
            self.epochs, and self.heads.
        """
        if event == "fail" and site in self.up:
            request(self.sites[site], event)
            self.up.remove(site)
            self.epochs[site] += 1
            for x in range(2, 21, 2):
                version = self.heads[x]
                if site in version.eligible:
                    remaining = tuple(s for s in version.eligible if s != site)
                    self.heads[x] = Version(version.writer, remaining)
        elif event == "recover" and site not in self.up:
            request(self.sites[site], event)
            self.up.add(site)

    def retry_pending(self) -> None:
        """Retry queued transaction operations in arrival order while preserving per-tx order.

        Author: Han Yan (hy3512), Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6))
        Date: 2026-11-27
        Description: Scans self.pending in FIFO request order, executing ready R/W/end
            commands, skipping commands of already-finished transactions, blocking later
            commands of any waiting transaction, and printing each new wait record once.
        Inputs: None (operates on self.pending, self.active, and current site availability).
        Outputs: None.
        Side effects: Executes reads/writes/ends, prints wait records on first block, and
            replaces self.pending with the remaining deferred commands.
        """
        blocked = set()
        deferred = []
        for item in self.pending:
            cmd = item.command
            tx = self.active.get(cmd.transaction)
            if tx is None:
                continue
            if tx.name in blocked:
                deferred.append(item)
                continue
            if cmd.kind == "end":
                self.end(tx)
                continue
            if cmd.kind == "R":
                waiting_for = self.read(tx, cmd.variable)
            else:
                waiting_for = self.write(tx, cmd.variable, cmd.value)
            if waiting_for:
                if not item.announced:
                    print(f"wait {tx.name} {cmd.kind}(x{cmd.variable}) sites={site_list(waiting_for)}",
                          file=self.output)
                    item.announced = True
                blocked.add(tx.name)
                deferred.append(item)
        self.pending = deferred

    def read(self, tx: Transaction, x: int) -> tuple[int, ...]:
        """Execute a read from a transaction's own writes or one eligible snapshot server.

        Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6), Antigravity)
        Date: 2026-11-25 (updated 2026-12-02)
        Description: Returns tx's latest private write if present; otherwise queries the
            lowest-numbered up site in tx.snapshot[x].eligible (single-server read). Aborts
            immediately if no eligible site exists, or returns the eligible sites to wait on.
        Inputs:
            tx (Transaction) - active transaction performing the read.
            x (int) - variable index in 1..20.
        Outputs: tuple[int, ...] of sites to wait for if blocked, or () if completed/aborted.
        Side effects: Sends 'read' to at most one site, updates tx.reads and prints 'xN: V'
            on success, or calls self.abort() on NO_VALID_SNAPSHOT. No effects if blocked.
        """
        if x in tx.writes:
            value = tx.writes[x]
        else:
            version = tx.snapshot[x]
            if not version.eligible:
                self.abort(tx, f"NO_VALID_SNAPSHOT variable=x{x}")
                return ()
            for site in version.eligible:
                if site in self.up:
                    value = request(self.sites[site], "read", tx.name, x, version.writer)
                    tx.reads[x] = version.writer
                    break
            else:
                return version.eligible
        print(f"x{x}: {value}", file=self.output)
        return ()

    def write(self, tx: Transaction, x: int, value: int) -> tuple[int, ...]:
        """Stage a write at every currently available copy of variable x.

        Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6), Antigravity)
        Date: 2026-11-24 (updated 2026-12-02)
        Description: Finds all currently up owners of x; blocks if none are up, otherwise
            sends 'write' to each up target, records each site's first-write failure epoch,
            and updates tx's private write value and commit target set.
        Inputs:
            tx (Transaction) - active transaction performing the write.
            x (int) - variable index in 1..20.
            value (int) - signed integer value to write.
        Outputs: tuple[int, ...] of owner sites to wait for if all copies are down, or ().
        Side effects: Sends 'write' RPCs to up targets, updates tx.first_write_epoch,
            tx.writes, and tx.targets, and prints the write record to self.output.
        """
        owners = copies(x)
        targets = tuple(site for site in owners if site in self.up)
        if not targets:
            return owners
        for site in targets:
            request(self.sites[site], "write", tx.name, x, value)
            tx.first_write_epoch.setdefault(site, self.epochs[site])
        tx.writes[x] = value
        tx.targets[x] = targets
        print(f"write {tx.name} x{x}={value} sites={site_list(targets)}", file=self.output)
        return ()

    def abort(self, tx: Transaction, reason: str) -> None:
        """Abort an active transaction and discard its staged effects across up sites.

        Author: Han Yan (hy3512) (assisted by OpenAI Codex (GPT-6), Antigravity)
        Date: 2026-11-23 (updated 2026-12-02)
        Description: Notifies all currently up site processes to end tx without committing,
            moves tx from self.active to self.finished, and emits abort and reason records.
        Inputs:
            tx (Transaction) - active transaction to abort.
            reason (str) - machine-readable abort reason code and details.
        Outputs: None.
        Side effects: Sends 'end' (commit=False) to up sites, updates self.active and
            self.finished, and writes two lines to self.output.
        """
        for site in SITES:
            if site in self.up:
                request(self.sites[site], "end", tx.name, False, 0)
        del self.active[tx.name]
        self.finished.add(tx.name)
        print(f"{tx.name} aborts", file=self.output)
        print(f"reason {tx.name} {reason}", file=self.output)

    def end(self, tx: Transaction) -> None:
        """Validate and atomically commit or abort an active transaction at end(T).

        Author: Han Yan (hy3512), Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6), Antigravity)
        Date: 2026-11-28 (updated 2026-12-02)
        Description: Enforces (1) Available Copies write-site failure checks via epochs,
            (2) First-Committer-Wins write-write conflict detection, and (3) SSI cycle
            certification. On success, broadcasts 'end' (commit=True) to all up sites and
            advances global version heads; otherwise aborts with the triggering reason.
        Inputs: tx (Transaction) - active transaction reaching its end command.
        Outputs: None.
        Side effects: Calls self.abort() on validation failure; on commit, updates
            self.graph, sends 'end' RPCs to all up sites, updates self.heads, moves tx to
            self.finished, and prints '<tx> commits' to self.output.
        """
        for site, epoch in tx.first_write_epoch.items():
            if self.epochs[site] != epoch:
                self.abort(tx, f"WRITTEN_SITE_FAILED site={site}")
                return
        overwrites = {}
        for x in tx.writes:
            observed = tx.snapshot[x].writer
            previous = self.heads[x].writer
            if previous != observed:
                winner = self.graph.names[self.graph.next_writer[x, observed]]
                self.abort(tx, f"FIRST_COMMITTER_WINS variable=x{x} winner={winner}")
                return
            overwrites[x] = previous
        version, cycle = self.graph.certify(tx.name, tx.reads, overwrites)
        if cycle is not None:
            self.abort(tx, f"SSI_CYCLE cycle={cycle}")
            return
        for site in SITES:
            if site in self.up:
                request(self.sites[site], "end", tx.name, True, version)
        for x, targets in tx.targets.items():
            self.heads[x] = Version(version, targets)
        del self.active[tx.name]
        self.finished.add(tx.name)
        print(f"{tx.name} commits", file=self.output)

    def dump(self) -> None:
        """Print the latest committed physical values across all ten sites, including down sites.

        Author: Han Yan (hy3512)
        Date: 2026-11-19
        Description: Queries each site in ascending ID order for its latest committed copy
            of every stored variable (sorted numerically) without modifying stale copies.
        Inputs: None (queries self.sites).
        Outputs: None.
        Side effects: Sends 'dump' RPC to all ten sites and writes ten lines to self.output.
        """
        for site in SITES:
            values = request(self.sites[site], "dump")
            items = ", ".join(f"x{x}: {value}" for x, value in values.items())
            print(f"site {site} - {items}", file=self.output)

    def query_state(self, tick: int) -> None:
        """Emit internal manager and per-site diagnostic state to the diagnostics stream.

        Author: Han Yan (hy3512)
        Date: 2026-11-20
        Description: Prints active transactions, pending queue, committed serialization graph,
            and each site's up status, active sessions, committed versions, and tentative writes.
        Inputs: tick (int) - current logical clock tick.
        Outputs: None.
        Side effects: Sends 'state' RPC to all ten sites and writes diagnostics to self.diagnostics.
        """
        print(f"TM tick={tick} active={self.active} pending={self.pending} "
              f"commits={self.graph.names[1:]} edges={self.graph.edges}", file=self.diagnostics)
        for site in SITES:
            print(f"site {site} {request(self.sites[site], 'state')}", file=self.diagnostics)
