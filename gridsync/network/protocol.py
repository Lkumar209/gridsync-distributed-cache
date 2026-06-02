"""
Length-prefixed msgpack framing over TCP.

Wire format:
  [4-byte big-endian uint32 length][msgpack payload]

All cache commands and Raft RPCs share this framing.
"""

from __future__ import annotations

import asyncio
import struct
from typing import Any

import msgpack

_HEADER = struct.Struct("!I")   # 4-byte unsigned int, big-endian


async def send_message(writer: asyncio.StreamWriter, msg: Any) -> None:
    """Serialise `msg` to msgpack and write with length prefix."""
    payload = msgpack.packb(msg, use_bin_type=True)
    header = _HEADER.pack(len(payload))
    writer.write(header + payload)
    await writer.drain()


async def recv_message(reader: asyncio.StreamReader) -> Any:
    """Read one length-prefixed msgpack message."""
    header = await reader.readexactly(_HEADER.size)
    (length,) = _HEADER.unpack(header)
    payload = await reader.readexactly(length)
    return msgpack.unpackb(payload, raw=False)
