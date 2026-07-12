"""Wire protocol for Velox: line parsing and response formatting.

The protocol is intentionally simple text, one command per line with
space-separated arguments, terminated by ``\\n``. This module only knows
how to turn a raw line into ``(command, args)`` and how to turn a result
into a response line; it has no knowledge of the store, persistence, or
eviction and does not execute any commands itself. Command dispatch lives
in server.py.

Wire format
-----------
Request:  ``<COMMAND> <arg1> <arg2> ...\\n``
Response: one of

* ``OK\\n`` - mutation succeeded, no value to return
* ``VALUE <encoded>\\n`` - a value follows; lists are comma-joined
* ``NULL\\n`` - the requested key does not exist or has no value
* ``ERROR <message>\\n`` - the command failed

Limitations (documented for the CLI client and README): key and string
values may not contain literal commas (used as the list separator) or
spaces (used as the argument separator) without being reinterpreted; this
keeps the parser trivial at the cost of not supporting arbitrary binary or
punctuated text.
"""

from __future__ import annotations

from typing import List, Tuple, Union

VeloxValue = Union[str, int, List[Union[str, int]]]

RESP_OK = "OK"
RESP_VALUE = "VALUE"
RESP_NULL = "NULL"
RESP_ERROR = "ERROR"


class ProtocolError(Exception):
    """Raised when a raw line cannot be parsed as a valid command."""


def parse_line(line: str) -> Tuple[str, List[str]]:
    """Parse one raw protocol line into an uppercased command and its args.

    Raises:
        ProtocolError: If the line is empty or contains only whitespace.
    """
    stripped = line.strip()
    if not stripped:
        raise ProtocolError("empty command")
    tokens = stripped.split()
    command = tokens[0].upper()
    args = tokens[1:]
    return command, args


def parse_scalar_token(token: str) -> Union[str, int]:
    """Convert a single token into an ``int`` if possible, else keep it as ``str``."""
    try:
        return int(token)
    except ValueError:
        return token


def parse_value_tokens(tokens: List[str]) -> VeloxValue:
    """Convert the trailing tokens of a SET command into a Velox value.

    Rules:

    * Multiple tokens are joined with single spaces into a string, e.g.
      ``["hello", "world"]`` -> ``"hello world"``.
    * A single token containing a comma is split into a list, with each
      element converted via :func:`parse_scalar_token`, e.g. ``"1,2,3"``
      -> ``[1, 2, 3]``.
    * A single plain token is converted via :func:`parse_scalar_token`.

    Raises:
        ProtocolError: If ``tokens`` is empty.
    """
    if not tokens:
        raise ProtocolError("missing value")
    if len(tokens) > 1:
        return " ".join(tokens)
    token = tokens[0]
    if "," in token:
        return [parse_scalar_token(part) for part in token.split(",")]
    return parse_scalar_token(token)


def encode_value(value: VeloxValue) -> str:
    """Encode a Velox value as the wire representation used after ``VALUE``."""
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    return str(value)


def format_ok() -> str:
    """Format the response line for a successful command with no return value."""
    return f"{RESP_OK}\n"


def format_value(value: VeloxValue) -> str:
    """Format the response line carrying ``value`` back to the client."""
    return f"{RESP_VALUE} {encode_value(value)}\n"


def format_null() -> str:
    """Format the response line for a missing key or empty result."""
    return f"{RESP_NULL}\n"


def format_error(message: str) -> str:
    """Format the response line for a failed command."""
    return f"{RESP_ERROR} {message}\n"
