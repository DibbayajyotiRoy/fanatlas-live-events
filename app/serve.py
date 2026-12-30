"""Run the API on a listening socket that resets listeners which stop reading."""

import logging
import os
import socket
from contextlib import suppress

import uvicorn


def listening_socket(host: str, port: int, stall_seconds: float) -> socket.socket:
    # protocol named explicitly: asyncio sets TCP_NODELAY on accepted sockets only if it is
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # A client that stays connected but stops reading would otherwise block send() for ever.
    # Accepted sockets inherit this: the kernel resets one whose sent data makes no progress for
    # that long. Linux only; elsewhere a reverse proxy's send timeout does this job.
    if hasattr(socket, "TCP_USER_TIMEOUT"):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, int(stall_seconds * 1000))
    sock.bind((host, port))
    return sock


def main() -> None:
    sock = listening_socket(
        os.environ.get("HOST", "127.0.0.1"),
        int(os.environ.get("PORT", "8000")),
        float(os.environ.get("LISTENER_STALL_SECONDS", "30")),
    )
    # SSE streams never finish on their own, so bound how long shutdown waits for them
    server = uvicorn.Server(uvicorn.Config("app.main:app", timeout_graceful_shutdown=3))
    # uvicorn does not announce a socket it was handed
    logging.getLogger("uvicorn.error").info("listening on %s:%s", *sock.getsockname())
    with suppress(KeyboardInterrupt):  # raised again by uvicorn after a clean shutdown
        server.run(sockets=[sock])


if __name__ == "__main__":
    main()
