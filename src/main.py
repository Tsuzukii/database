"""File/stdin CLI launcher for a fresh, streaming RepCRec simulation run.

Author: Han Yan (hy3512)
Date: 2026-11-18
LLM assistance: see Final Design Document
"""

import sys
from contextlib import nullcontext
from typing import TextIO

from commands import parse
from storage import open_sites
from transaction_manager import TransactionManager


def simulate(stream: TextIO, output: TextIO, diagnostics: TextIO) -> int:
    """Execute one RepCRec schedule sequentially against a fresh database.

    Author: Han Yan (hy3512) (assisted by OpenAI Codex (GPT-6))
    Date: 2026-11-18
    Description: Starts ten site worker processes, instantiates a TransactionManager,
        and feeds each input line (advancing logical time by one per line) without lookahead.
    Inputs:
        stream (TextIO) - UTF-8 schedule input stream.
        output (TextIO) - stream for required simulation event records (stdout).
        diagnostics (TextIO) - stream for syntax/semantic errors and querystate output (stderr).
    Outputs: int exit status (0 on normal completion including aborts, 2 on invalid input).
    Side effects: Spawns and joins ten site worker processes, writes to output/diagnostics.
    """
    with open_sites() as sites:
        manager = TransactionManager(sites, output, diagnostics)
        for tick, line in enumerate(stream, 1):
            try:
                manager.step(parse(line), tick)
            except ValueError as error:
                print(f"line {tick}: {error}", file=diagnostics)
                return 2
    return 0


def main(args: list[str]) -> int:
    """Entry point for the RepCRec command-line interface.

    Author: Han Yan (hy3512)
    Date: 2026-11-16
    Description: Validates CLI arguments, opens the optional UTF-8 input file (or stdin),
        and delegates execution to simulate().
    Inputs: args (list[str]) - CLI arguments (zero arguments for stdin, or one filename).
    Outputs: int process exit status (0 on success, 2 on usage/I/O/decoding/parse error).
    Side effects: Opens the specified file if provided; reads stdin and writes stdout/stderr.
    """
    if len(args) > 1:
        print("usage: run.sh [input-file]", file=sys.stderr)
        return 2
    try:
        source = open(args[0], encoding="utf-8") if args else nullcontext(sys.stdin)
        with source as stream:
            return simulate(stream, sys.stdout, sys.stderr)
    except (OSError, UnicodeError) as error:
        print(f"repcrec: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
