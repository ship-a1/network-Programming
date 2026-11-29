"""Length-prefixed JSON framing for the gateway-to-server TCP link."""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

HEADER_SIZE = 4
MAX_FRAME_SIZE = 65_536


class FrameError(Exception):
    """Raised when a TCP frame violates the protocol framing rules."""


def encode_frame(message: dict[str, Any]) -> bytes:
    """Serialize one JSON object and prefix its UTF-8 byte count."""
    if not isinstance(message, dict):
        raise FrameError("a protocol frame must contain a JSON object")
    try:
        payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise FrameError(f"message cannot be encoded as JSON: {exc}") from exc
    if not 1 <= len(payload) <= MAX_FRAME_SIZE:
        raise FrameError(f"frame length {len(payload)} is outside 1..{MAX_FRAME_SIZE}")
    return struct.pack(">I", len(payload)) + payload


async def read_frame(reader: asyncio.StreamReader) -> dict[str, Any]:
    """Read exactly one frame; StreamReader handles fragmented TCP delivery."""
    try:
        header = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            raise EOFError("peer closed before the next frame") from exc
        raise FrameError("connection ended in the middle of a frame header") from exc

    (length,) = struct.unpack(">I", header)
    if not 1 <= length <= MAX_FRAME_SIZE:
        raise FrameError(f"frame length {length} is outside 1..{MAX_FRAME_SIZE}")
    try:
        payload = await reader.readexactly(length)
    except asyncio.IncompleteReadError as exc:
        raise FrameError(f"connection ended before frame completed ({len(exc.partial)}/{length} bytes)") from exc

    try:
        message = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameError(f"frame payload is not valid UTF-8 JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise FrameError("a protocol frame must contain a JSON object")
    return message


async def write_frame(writer: asyncio.StreamWriter, message: dict[str, Any]) -> None:
    """Write one complete frame to an asyncio TCP stream."""
    writer.write(encode_frame(message))
    await writer.drain()
