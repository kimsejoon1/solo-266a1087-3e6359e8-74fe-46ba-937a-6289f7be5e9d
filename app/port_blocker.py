"""Fault-injection helper: briefly occupy a loopback port with a listener.

This is a test/demo utility for the release flow. It reproduces the CI
wrap-up condition described in the incident — *the test process has exited,
but the port is still temporarily not re-bindable* — by holding an extra
listening socket on the port for a configurable window. Linux rejects a
second listening bind on the same port even when both sockets set
SO_REUSEADDR, so the allocator's rebind probes receive EADDRINUSE exactly
like a lingering listener would produce.

The helper is stdlib-only and runs under ``python -I``. It can be started
before the release call: with ``--bind-retry`` it keeps trying to bind and
grabs the port as soon as the previous listener (the test worker) goes away.

Output markers (one line each, stdout):

    BLOCKER_WAITING port=P errno=98
    BLOCKER_LISTENING host=127.0.0.1 port=P pid=1234 hold=6.0
    BLOCKER_STOPPED port=P
"""
from __future__ import annotations

import argparse
import errno
import os
import socket
import sys
import time


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="temporary loopback port occupier")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument(
        "--hold",
        type=float,
        default=5.0,
        help="seconds to keep the port held after a successful bind",
    )
    p.add_argument(
        "--bind-timeout",
        type=float,
        default=30.0,
        help="seconds to keep retrying bind while the port is occupied",
    )
    p.add_argument(
        "--bind-retry",
        action="store_true",
        help="retry bind instead of exiting on EADDRINUSE",
    )
    p.add_argument(
        "--no-reuseaddr",
        action="store_true",
        help="do not set SO_REUSEADDR (default: set, matching the pool)",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if not args.no_reuseaddr:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    deadline = time.monotonic() + args.bind_timeout
    while True:
        try:
            sock.bind((args.host, args.port))
            sock.listen(128)
        except OSError as exc:
            if (
                not args.bind_retry
                or exc.errno not in (errno.EADDRINUSE, errno.EACCES)
                or time.monotonic() >= deadline
            ):
                print(
                    f"BLOCKER_FAILED host={args.host} port={args.port} "
                    f"errno={exc.errno} error={exc}",
                    file=sys.stderr,
                    flush=True,
                )
                sock.close()
                return 1
            print(
                f"BLOCKER_WAITING port={args.port} errno={exc.errno}",
                flush=True,
            )
            time.sleep(0.02)
            continue
        break

    print(
        f"BLOCKER_LISTENING host={args.host} port={args.port} "
        f"pid={os.getpid()} hold={args.hold:.2f}",
        flush=True,
    )
    try:
        time.sleep(max(0.0, args.hold))
    except KeyboardInterrupt:
        pass
    finally:
        sock.close()
    print(f"BLOCKER_STOPPED port={args.port}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
