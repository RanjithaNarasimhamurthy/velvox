"""CLI client for Velox.

Connects to a running Velox server over TCP and provides a REPL: each line
typed on stdin is sent to the server as one protocol command, and the
server's response line is printed. Run with ``--host``/``--port`` to point
at a non-default server.

Usage::

    python3 client.py [--host 127.0.0.1] [--port 6379]

Type ``exit`` or ``quit`` (or press Ctrl-D / Ctrl-C) to leave the REPL.
"""

from __future__ import annotations

import argparse
import socket
import sys
from typing import Optional, TextIO


class VeloxClient:
    """A thin TCP client for the Velox text protocol.

    Usable both by the interactive REPL in this file and programmatically
    (e.g. by bench.py) via :meth:`execute`.

    Args:
        host: Server hostname or IP.
        port: Server TCP port.
        timeout: Socket timeout in seconds for connect and reads.
    """

    def __init__(self, host: str = "127.0.0.1", port: int = 6379, timeout: float = 5.0) -> None:
        """Store connection parameters; call :meth:`connect` to open the socket."""
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock: Optional[socket.socket] = None
        self._reader: Optional[TextIO] = None

    def connect(self) -> None:
        """Open the TCP connection to the server.

        Raises:
            OSError: If the server is unreachable.
        """
        self._sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        self._reader = self._sock.makefile("r", encoding="utf-8", newline="\n")

    def close(self) -> None:
        """Close the connection, ignoring errors if it is already closed."""
        if self._reader is not None:
            try:
                self._reader.close()
            except OSError:
                pass
            self._reader = None
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def execute(self, command_line: str) -> str:
        """Send one command line to the server and return its response line.

        Args:
            command_line: A raw protocol command, e.g. ``"SET foo bar"``.
                A trailing newline is added if missing.

        Returns:
            The server's response with the trailing newline stripped, e.g.
            ``"OK"`` or ``"VALUE bar"``.

        Raises:
            RuntimeError: If called before :meth:`connect`.
            ConnectionError: If the server closes the connection.
        """
        if self._sock is None or self._reader is None:
            raise RuntimeError("client is not connected; call connect() first")
        if not command_line.endswith("\n"):
            command_line += "\n"
        self._sock.sendall(command_line.encode("utf-8"))
        response = self._reader.readline()
        if response == "":
            raise ConnectionError("server closed the connection")
        return response.rstrip("\n")

    def __enter__(self) -> "VeloxClient":
        """Context-manager entry: connect and return self."""
        self.connect()
        return self

    def __exit__(self, *exc_info: object) -> None:
        """Context-manager exit: always close the connection."""
        self.close()


def repl(client: VeloxClient) -> None:
    """Run the interactive read-eval-print loop until EOF, interrupt, or exit.

    Empty lines are ignored. ``exit`` and ``quit`` (case-insensitive) leave
    the loop locally without being sent to the server.
    """
    print(f"Connected to Velox at {client.host}:{client.port}. Type 'exit' to quit.")
    while True:
        try:
            line = input("velox> ")
        except (EOFError, KeyboardInterrupt):
            print()
            break
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower() in ("exit", "quit"):
            break
        try:
            print(client.execute(stripped))
        except ConnectionError as exc:
            print(f"ERROR {exc}", file=sys.stderr)
            break


def main() -> None:
    """CLI entry point: parse flags, connect, and run the REPL."""
    parser = argparse.ArgumentParser(description="Velox CLI client")
    parser.add_argument("--host", default="127.0.0.1", help="Server host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=6379, help="Server port (default: 6379)")
    args = parser.parse_args()

    client = VeloxClient(host=args.host, port=args.port)
    try:
        client.connect()
    except OSError as exc:
        print(f"could not connect to {args.host}:{args.port}: {exc}", file=sys.stderr)
        sys.exit(1)
    try:
        repl(client)
    finally:
        client.close()


if __name__ == "__main__":
    main()
