"""
GridSync async client — connects to a single cache node.

For cluster-aware routing, use ClusterClient in cluster.py.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

from gridsync.network.protocol import recv_message, send_message

log = logging.getLogger(__name__)

_DEFAULT_TIMEOUT = 2.0


class CacheClient:
    """
    Persistent async connection to one GridSync node.
    Automatically reconnects on failure.
    """

    def __init__(self, host: str, port: int, timeout: float = _DEFAULT_TIMEOUT):
        self._host = host
        self._port = port
        self._timeout = timeout
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self._host, self._port),
            timeout=self._timeout,
        )

    async def close(self) -> None:
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
            self._reader = self._writer = None

    async def _ensure_connected(self) -> None:
        if self._writer is None or self._writer.is_closing():
            await self.connect()

    async def _rpc(self, msg: dict) -> dict:
        async with self._lock:
            await self._ensure_connected()
            try:
                await send_message(self._writer, msg)
                return await asyncio.wait_for(recv_message(self._reader), timeout=self._timeout)
            except Exception:
                await self.close()
                raise

    # ------------------------------------------------------------------
    # Cache API
    # ------------------------------------------------------------------

    async def get(self, key: str) -> Optional[bytes]:
        resp = await self._rpc({"cmd": "GET", "key": key})
        if resp.get("status") == "ok":
            return resp.get("value")
        return None

    async def set(self, key: str, value: bytes, ttl: float = 0) -> bool:
        resp = await self._rpc({"cmd": "SET", "key": key, "value": value, "ttl": ttl})
        return resp.get("status") == "ok"

    async def delete(self, key: str) -> bool:
        resp = await self._rpc({"cmd": "DEL", "key": key})
        return resp.get("status") == "ok"

    async def stats(self) -> dict:
        resp = await self._rpc({"cmd": "STATS"})
        return resp.get("data", {})

    async def ping(self) -> bool:
        try:
            resp = await self._rpc({"cmd": "PING"})
            return resp.get("status") == "pong"
        except Exception:
            return False
