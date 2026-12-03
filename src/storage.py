"""Site data-manager processes: durable multiversion storage and volatile buffers.

Authors: Han Yan (hy3512), Xiong Zhen (zx2060)
Date: 2026-11-15 to 2026-12-02
LLM assistance: see Final Design Document
"""

import multiprocessing
from contextlib import contextmanager
from multiprocessing.connection import Connection


SITES = tuple(range(1, 11))
VARIABLES = range(1, 21)


def copies(variable: int) -> tuple[int, ...]:
    """Return the site IDs that store copies of a given variable.

    Author: Han Yan (hy3512)
    Date: 2026-11-15
    Description: Maps even-indexed variables to all ten sites and odd-indexed variables
        to the single site 1 + (variable mod 10).
    Inputs: variable (int) - variable index in 1..20.
    Outputs: tuple[int, ...] of ascending site IDs storing that variable.
    Side effects: None.
    """
    return SITES if variable % 2 == 0 else (1 + variable % 10,)


def serve(site: int, pipe: Connection) -> None:
    """Run one local site server process until the transaction manager closes its pipe.

    Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6), Antigravity)
    Date: 2026-11-18 (updated 2026-12-02)
    Description: Initializes durable version histories (xi = 10*i at version 0) and
        handles begin, read, write, end, fail, recover, dump, and state RPC requests.
    Inputs:
        site (int) - site identifier in 1..10.
        pipe (Connection) - child end of the bidirectional IPC pipe to the TM.
    Outputs: None (sends one reply object over pipe for every received request).
    Side effects: Mutates local committed versions, volatile active/tentative state,
        and up/down flag; clears volatile state on fail; performs pipe IPC and closes pipe.
    """
    versions = {x: {0: 10 * x} for x in VARIABLES if site in copies(x)}
    active: dict[str, int] = {}
    tentative: dict[str, dict[int, int]] = {}
    up = True
    with pipe:
        while True:
            try:
                operation, args = pipe.recv()
            except EOFError:
                return
            reply = None
            if operation == "begin":
                tx, start = args
                assert up
                active[tx] = start
            elif operation == "read":
                _tx, x, version = args
                assert up
                reply = versions[x][version]
            elif operation == "write":
                tx, x, value = args
                assert up
                tentative.setdefault(tx, {})[x] = value
            elif operation == "end":
                tx, commit, version = args
                assert up
                active.pop(tx, None)
                staged = tentative.pop(tx, None)
                if commit and staged is not None:
                    for x, value in staged.items():
                        versions[x][version] = value
            elif operation == "fail":
                active.clear()
                tentative.clear()
                up = False
            elif operation == "recover":
                up = True
            elif operation == "dump":
                reply = {x: next(reversed(history.values())) for x, history in versions.items()}
            elif operation == "state":
                reply = {"up": up, "active": active, "versions": versions, "tentative": tentative}
            else:
                raise ValueError(f"unknown site operation: {operation}")
            pipe.send(reply)


def request(pipe: Connection, operation: str, *args):
    """Send one synchronous RPC to a site process and wait for its reply.

    Author: Han Yan (hy3512)
    Date: 2026-11-16
    Description: Transmits an (operation, args) tuple over the pipe and blocks until
        the site acknowledges or returns requested data.
    Inputs:
        pipe (Connection) - parent end of the target site's pipe.
        operation (str) - server RPC name.
        *args - operation-specific payload arguments.
    Outputs: The reply object sent back by the site process (may be None).
    Side effects: Performs blocking pipe I/O and triggers the operation on the site.
    """
    pipe.send((operation, args))
    return pipe.recv()


@contextmanager
def open_sites():
    """Spawn and manage the lifecycle of all ten site server processes.

    Author: Xiong Zhen (zx2060) (assisted by OpenAI Codex (GPT-6))
    Date: 2026-11-17
    Description: Uses multiprocessing ('spawn' context) to start ten independent site
        processes connected via pipes, yielding a {site_id: pipe} mapping.
    Inputs: None.
    Outputs: Context manager yielding dict[int, Connection] keyed by site ID 1..10.
    Side effects: Spawns ten OS worker processes; on exit closes all pipes and joins workers.
    """
    context = multiprocessing.get_context("spawn")
    pipes = {}
    workers = []
    try:
        for site in SITES:
            parent, child = context.Pipe()
            pipes[site] = parent
            worker = context.Process(target=serve, args=(site, child), name=f"site-{site}")
            try:
                worker.start()
                workers.append(worker)
            finally:
                child.close()
        yield pipes
    finally:
        for pipe in pipes.values():
            pipe.close()
        for worker in workers:
            worker.join()
