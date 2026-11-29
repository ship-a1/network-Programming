"""Focused checks for TCP frame encoding and stream boundary handling."""

import asyncio
import json
import struct
import unittest


from gateway.framing import FrameError, encode_frame, read_frame


class ChunkReader:
    """Minimal readexactly-compatible reader that delivers bounded chunks."""

    def __init__(self, data: bytes, chunk_size: int = 65_536):
        self.data = bytearray(data)
        self.chunk_size = chunk_size

    async def readexactly(self, count: int) -> bytes:
        result = bytearray()
        while len(result) < count and self.data:
            take = min(count - len(result), self.chunk_size)
            result.extend(self.data[:take])
            del self.data[:take]
        if len(result) != count:
            raise asyncio.IncompleteReadError(bytes(result), count)
        return bytes(result)


class FramingTests(unittest.TestCase):
    def test_utf8_length_prefix_and_round_trip(self):
        message = {"ver": 1, "type": "REGISTER", "data": {"name": "测试"}}
        frame = encode_frame(message)
        encoded = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.assertEqual(struct.unpack(">I", frame[:4])[0], len(encoded))
        async def check():
            self.assertEqual(await read_frame(ChunkReader(frame)), message)
        asyncio.run(check())

    def test_fragmented_and_coalesced_frames(self):
        messages = [{"type": "ONE"}, {"type": "TWO", "name": "候诊"}]
        combined = b"".join(encode_frame(message) for message in messages)
        async def check():
            reader = ChunkReader(combined, chunk_size=2)
            self.assertEqual(await read_frame(reader), messages[0])
            self.assertEqual(await read_frame(reader), messages[1])
        asyncio.run(check())

    def test_rejects_invalid_lengths(self):
        for length in (0, 65_537):
            async def check():
                with self.assertRaises(FrameError):
                    await read_frame(ChunkReader(struct.pack(">I", length)))
            asyncio.run(check())

    def test_rejects_invalid_json_and_truncated_frame(self):
        invalid_payload = b"{not-json}"
        malformed = struct.pack(">I", len(invalid_payload)) + invalid_payload
        truncated = struct.pack(">I", 8) + b"{}"
        async def check():
            with self.assertRaises(FrameError):
                await read_frame(ChunkReader(malformed))
            with self.assertRaises(FrameError):
                await read_frame(ChunkReader(truncated))
        asyncio.run(check())


if __name__ == "__main__":
    unittest.main()
