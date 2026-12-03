"""Input command grammar and single-line parser for the RepCRec simulator.

Author: Han Yan (hy3512)
Date: 2026-11-15
LLM assistance: see Final Design Document
"""

from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class Command:
    """Immutable parsed representation of a single RepCRec input instruction."""

    kind: str
    transaction: str = ""
    variable: int = 0
    value: int = 0
    site: int = 0


TX = r"(?P<transaction>T[1-9][0-9]*)"
VAR = r"x(?P<variable>20|1[0-9]|[1-9])"
SITE = r"(?P<site>10|[1-9])"
VALUE = r"(?P<value>[+-]?[0-9]+)"
COMMA = r"\s*,\s*"
SIGNATURES = {
    "begin": TX,
    "R": COMMA.join((TX, VAR)),
    "W": COMMA.join((TX, VAR, VALUE)),
    "end": TX,
    "fail": SITE,
    "recover": SITE,
    "dump": "",
    "querystate": "",
}


def parse(line: str) -> Command | None:
    """Parse one raw input line into a typed Command or None.

    Author: Han Yan (hy3512)
    Date: 2026-11-15
    Description: Strips trailing '//' comments and surrounding whitespace, then
        validates command spelling, argument count, and identifier/index bounds.
    Inputs: line (str) - one raw line of text from a schedule file or stdin.
    Outputs: Command for an executable instruction, or None for a blank/comment line.
    Side effects: None. Raises ValueError on invalid syntax or out-of-range IDs.
    """
    text = line.partition("//")[0].strip()
    if not text:
        return None
    call = re.fullmatch(r"([A-Za-z]+)\s*\(([^()]*)\)", text)
    if call and call[1] in SIGNATURES:
        arguments = re.fullmatch(SIGNATURES[call[1]], call[2].strip())
        if arguments is not None:
            fields = {name: raw if name == "transaction" else int(raw)
                      for name, raw in arguments.groupdict().items()}
            return Command(call[1], **fields)
    raise ValueError(f"invalid RepCRec command: {text}")
