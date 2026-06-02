"""
GridSync cache server — uvloop-backed asyncio TCP server.

Handles two classes of connections:
  1. Client connections: GET / SET / DEL commands from application code.
  2. Peer connections: Raft RPC messages from other cluster nodes.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Coroutine, Optional

import uvloop

from gridsync.network.protocol import recv_message, send_message

log = logging.getLogger(__name__)

# Install uvloop globally for this process
uvloop.install()


class CacheServer:
    """
    Listens on two ports:
      client_port — for application GET/SET/DEL traffic
      peer_port   — for intra-cluster Raft RPCs

    `command_handler` is called with each decoded client command dict and must
    return a response dict. `raft_handler` is called with each Raft message dict
    and may optionally return a response dict.
    """

    def __init__(
        self,
        host: str,
        client_port: int,
        peer_port: int,
        command_handler: Callable[[dict], Coroutine[Any, Any, dict]],
        raft_handler: Callable[[dict], Coroutine[Any, Any, Optional[dict]]],
    ):
        self._host = host
        self._client_port = client_port
        self._peer_port = peer_port
        self._command_handler = command_handler
        self._raft_handler = raft_handler
        self._client_server: Optional[asyncio.Server] = None
        self._peer_server: Optional[asyncio.Server] = None

    async def start(self) -> None:
        self._client_server = await asyncio.start_server(
            self._handle_client, self._host, self._client_port
        )
        self._peer_server = await asyncio.start_server(
            self._handle_peer, self._host, self._peer_port
        )
        log.info(
            "CacheServer listening: client=%s:%d peer=%s:%d",
            self._host, self._client_port, self._host, self._peer_port,
        )

    async def stop(self) -> None:
        for srv in (self._client_server, self._peer_server):
            if srv:
                srv.close()
                await srv.wait_closed()

    async def serve_forever(self) -> None:
        await self.start()
        async with self._client_server, self._peer_server:
            await asyncio.gather(
                self._client_server.serve_forever(),
                self._peer_server.serve_forever(),
            )

    # ------------------------------------------------------------------
    # Connection handlers
    # ------------------------------------------------------------------

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        log.debug("client connected from %s", peer)
        try:
            while True:
                try:
                    msg = await recv_message(reader)
                except (asyncio.IncompleteReadError, ConnectionResetError):
                    break
                try:
                    resp = await self._command_handler(msg)
                    await send_message(writer, resp)
                except Exception as exc:
                    err = {"status": "error", "message": str(exc)}
                    await send_message(writer, err)
        finally:
            writer.close()
            await writer.wait_closed()

    async def _handle_peer(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        log.debug("peer connected from %s", peer)
        try:
            while True:
                try:
                    msg = await recv_message(reader)
                except (asyncio.IncompleteReadError, ConnectionResetError):
                    break
                try:
                    resp = await self._raft_handler(msg)
                    if resp is not None:
                        await send_message(writer, resp)
                except Exception as exc:
                    log.warning("raft handler error: %s", exc)
        finally:
            writer.close()
            await writer.wait_closed()
