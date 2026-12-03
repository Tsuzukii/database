# RepCRec

**Authors:** Han Yan (`hy3512`), Xiong Zhen (`zx2060`)

A transaction manager process and ten local data-manager server processes simulate the 20 variables using available-copies replication and serializable snapshot isolation. The implementation uses only the Python 3.11 standard library.

## Running RepCRec

From this directory, run one schedule by filename or through standard input.

```sh
./run.sh tests/inputs/test_25.txt
./run.sh < tests/inputs/test_25.txt
```

Every invocation starts with a fresh database. The launcher uses the project's local Python environment when present and otherwise invokes `python3`. Each input line advances the logical clock. Results appear as each command executes. Transaction aborts are normal results. Invalid input produces a line-numbered diagnostic on standard error and exit status 2.

In sample 25, site 2 is the only eligible source for T3's original snapshot. After site 2 recovers, the final three records are:

```text
wait T3 R(x8) sites=[2]
x8: 88
T3 commits
```

## Implementation

| Component | Input, result and state changes |
| --- | --- |
| `src/main.py` | Opens the input, starts ten site processes, and passes each line to the parser and manager. Returns the process exit status and joins the workers. |
| `src/commands.py` | Converts one line into a typed command, an empty line, or a syntax error. Parsing does not access database state. |
| `src/transaction_manager.py` | Routes requests, freezes snapshot metadata at `begin`, retries blocked operations, validates transactions, and prints reads, writes, waits, decisions and dumps. |
| `src/storage.py` | Each site receives `begin`, `read`, `write`, `end`, `fail`, `recover`, `dump` and `state` requests on its own pipe. It tracks active transactions, serves a requested version, stages writes, installs or discards them on `end`, and clears volatile state on failure. |
| `src/ssi.py` | Accepts the external versions a transaction read and the versions it would overwrite. On certification it indexes the new commit. On a cycle it returns a labeled witness. |

**Snapshots and recovery.** The manager tracks the latest commit number for each variable and the sites eligible to serve that version. A transaction freezes this directory at `begin`. A failure removes the site from future snapshots of replicated variables. A new committed write restores eligibility for that variable at participating sites. Old transactions keep their original candidate sites, and the workers retain the committed values. An unreplicated variable always has its single owner as a candidate. A read returns the transaction's latest private write first. For an external read the manager chooses the lowest-numbered eligible site currently up. The request waits when all candidates are down and aborts when its frozen candidate set is empty.

**Writes and commit.** At `begin`, the manager freezes snapshot metadata and notifies all currently up sites. A write is sent to every up copy at execution time. At the first write to each site, the manager records that site's failure epoch. A recovery never adds a target to an earlier write. At `end`, a changed participant epoch causes an abort. Otherwise, if another writer has replaced any version in the transaction's write set since its start, the first such writer wins for that variable. After SSI certification (or on abort), every currently up site receives `end` and acknowledges commit publication or buffer cleanup before the manager reads another command. Logical commit numbers also order transactions released in the same recovery tick. A dump reads the latest physical values directly from all ten workers, including down sites.

**SSI.** A WR edge connects a version's writer to its reader. WW connects consecutive versions' writers. RW connects a reader to the writer that replaces the version it observed. A directed pair of transactions retains every dependency type its variables produce. A cycle report prints one type per hop, choosing RW first, then WR, then WW when several apply. The indexes handle either commit order between the reader and the replacing writer. At commit time the candidate is added tentatively to the graph of committed transactions. A search for a path from its outgoing neighbors back through its incoming neighbors finds a cycle and identifies the closing transaction as the victim. Under snapshot isolation with first-committer-wins, the two edges immediately preceding the earliest committer on a cycle must both be RW. A path with two RW edges can commit if it never closes a cycle.

**Scheduling.** Commands blocked behind a wait retain their original request order. Each tick the manager retries the queue, and other transactions can continue. EOF leaves unfinished transactions open. The optional `querystate()` prints manager and site diagnostics on standard error. The accepted commands and stdout format follow the [course I/O specification](https://gist.github.com/gpu004/95a40e11faa73ed8ff77b6922a77b70b).

## Test scripts

All test scripts are plain-text RepCRec schedules ready to run with `./run.sh`:

- `tests/inputs/test_*.txt` — the 27 split schedules (330 commands total, including `test_3_5.txt` and `test_3_7.txt`) from the [course sample schedules](https://cs.nyu.edu/courses/fall26/CSCI-GA.2434-001/projectsampletests.serializablesnapshotisolation), without `===` separators or prose explanations.
- `tests/syllabus_example.txt` — the three-transaction write-conflict schedule from page 8 of the course syllabus (`T1` and `T3` commit; `T2` aborts due to `FIRST_COMMITTER_WINS` on `x1`).
- `tests/extra/` — 8 additional plain-text test scripts, each documenting its expected behavior in header comments:
  - `acyclic_rw_path.txt`: consecutive `RW` edges without a cycle; all three transactions commit.
  - `disjoint_copies.txt`: write conflict across disjoint physical copies (`T2` aborts), invalid snapshot (`T3` aborts), then recovery after a new committed write (`T4`, `T5` commit).
  - `first_winner.txt`: overlapping writers report the first competing committer (`winner=T1`) while `T2`'s newer value remains visible.
  - `mixed_wr_cycle.txt`: read-only transaction `T3` participates in a `WR`/`RW` cycle and aborts.
  - `new_participant.txt`: a site failing after a read does not abort `T2`; a recovering site joins `T1`'s later write and commits.
  - `parallel_wr_ww.txt`: both `WR` and `WW` edges between `T1` and `T2` are retained and `T3` aborts on closing a cycle.
  - `pending_order.txt`: blocked operations wake up in original FIFO request order on recovery while preserving per-transaction order.
  - `write_failure_epoch.txt`: private reads see both writes, `dump()` stays at initial values, and `T1` aborts at `end` because site 2 failed after its first write.

Example batch run over all schedules:

```sh
for f in tests/inputs/*.txt tests/syllabus_example.txt tests/extra/*.txt; do
    echo "=== $f ==="
    ./run.sh "$f"
done
```
