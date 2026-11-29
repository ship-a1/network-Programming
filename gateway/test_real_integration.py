"""End-to-end checks against a small protocol-compatible fake A server."""

import asyncio
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from gateway.framing import read_frame, write_frame
from gateway.gateway import create_app
from gateway import gateway as gateway_module


def server_message(kind, data=None, req_id="", seq=0, **extra):
    return {
        "ver": 1, "type": kind, "req_id": req_id, "ts": time.time(),
        "role": "server", "data": data or {}, "seq": seq, **extra,
    }


class RealGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection_count = 0
        self.hellos = []
        self.resyncs = []
        self.drop_first = False
        self.delay_first_register = False
        self.ignore_pongs = False
        self.register_requests = []
        self.second_connection_ready = asyncio.Event()
        self.ping_seen = asyncio.Event()
        self.temp_dir = tempfile.TemporaryDirectory()
        self.backend = await asyncio.start_server(self.handle_backend, "127.0.0.1", 0)
        backend_port = self.backend.sockets[0].getsockname()[1]
        self.client = TestClient(TestServer(create_app(
            tcp_port=backend_port, metrics_path=Path(self.temp_dir.name) / "metrics.json"
        )))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        self.backend.close()
        await self.backend.wait_closed()
        self.temp_dir.cleanup()

    async def handle_backend(self, reader, writer):
        self.connection_count += 1
        connection_number = self.connection_count
        try:
            self.hellos.append(await read_frame(reader))
            await write_frame(writer, server_message("HELLO_ACK", seq=0, code=0, msg="OK"))
            self.resyncs.append(await read_frame(reader))
            await write_frame(writer, server_message(
                "SNAPSHOT",
                {"seq": 0, "current": None, "waiting": [], "rooms": {},
                 "stats": {"total": 0, "waiting": 0, "done": 0, "skipped": 0}, "ts_server": time.time()},
                seq=0, code=0, msg="OK",
            ))
            if self.drop_first and connection_number == 1:
                await asyncio.sleep(0.05)
                writer.close()
                await writer.wait_closed()
                return
            if connection_number > 1:
                self.second_connection_ready.set()
            while True:
                request = await read_frame(reader)
                if request.get("type") == "PING":
                    self.ping_seen.set()
                    if not self.ignore_pongs:
                        await write_frame(writer, server_message("PONG", {"ts": request["data"]["ts"]}, seq=0))
                elif request.get("type") == "REGISTER":
                    self.register_requests.append(request.get("req_id"))
                    if self.delay_first_register and len(self.register_requests) == 1:
                        continue
                    await write_frame(writer, server_message(
                        "ACK", {"ticket_no": "A001", "pos": 1}, request.get("req_id", ""),
                        seq=1, code=0, msg="OK",
                    ))
                    await write_frame(writer, server_message(
                        "STATE_UPDATE", {"seq": 1, "current": None,
                         "waiting": [{"ticket_no": "A001", "dept": "A", "created_ts": time.time(), "state": "waiting"}],
                         "stats": {"total": 1, "waiting": 1, "done": 0, "skipped": 0},
                         "ts_server": time.time()}, seq=1,
                    ))
        except (asyncio.CancelledError, ConnectionError, EOFError, OSError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def test_tcp_handshake_resync_and_state_update_after_ack(self):
        ws = await self.client.ws_connect("/ws?role=register")
        snapshot = await ws.receive_json()
        self.assertEqual(snapshot["type"], "SNAPSHOT")
        self.assertEqual(self.hellos[0]["type"], "HELLO")
        self.assertEqual(self.resyncs[0]["type"], "RESYNC")

        await ws.send_json({
            "ver": 1, "type": "REGISTER", "req_id": "reg-live-1", "ts": time.time(),
            "role": "register", "data": {"dept": "A"},
        })
        ack = await asyncio.wait_for(ws.receive_json(), timeout=1)
        update = await asyncio.wait_for(ws.receive_json(), timeout=1)
        self.assertEqual(ack["type"], "ACK")
        self.assertEqual(update["type"], "STATE_UPDATE")
        self.assertEqual(update["seq"], ack["seq"])
        await ws.close()

    async def test_request_retries_with_the_same_req_id(self):
        self.delay_first_register = True
        ws = await self.client.ws_connect("/ws?role=register")
        await ws.receive_json()  # SNAPSHOT from RESYNC
        await ws.send_json({
            "ver": 1, "type": "REGISTER", "req_id": "reg-retry-1", "ts": time.time(),
            "role": "register", "data": {"dept": "A"},
        })
        ack = await asyncio.wait_for(ws.receive_json(), timeout=4)
        update = await asyncio.wait_for(ws.receive_json(), timeout=1)
        self.assertEqual(ack["type"], "ACK")
        self.assertEqual(update["type"], "STATE_UPDATE")
        self.assertEqual(self.register_requests, ["reg-retry-1", "reg-retry-1"])
        await ws.close()

    async def test_tcp_heartbeat_ping_pong(self):
        with patch.object(gateway_module, "HEARTBEAT_INTERVAL_SECONDS", 0.02):
            ws = await self.client.ws_connect("/ws?role=net")
            await ws.receive_json()  # SNAPSHOT from RESYNC
            await asyncio.wait_for(self.ping_seen.wait(), timeout=1)
            await asyncio.sleep(0.03)
            response = await self.client.get("/api/metrics")
            metrics = await response.json()
            self.assertTrue(any(item["type"] == "PONG" for item in metrics["msg_log"]))
            await ws.close()

    async def test_three_missed_pongs_trigger_tcp_reconnect(self):
        self.ignore_pongs = True
        with patch.object(gateway_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01):
            ws = await self.client.ws_connect("/ws?role=display")
            await ws.receive_json()  # First SNAPSHOT
            await asyncio.wait_for(self.second_connection_ready.wait(), timeout=4)
            self.assertGreaterEqual(self.connection_count, 2)
            await ws.close()

    async def test_reconnect_repeats_hello_and_resync(self):
        self.drop_first = True
        ws = await self.client.ws_connect("/ws?role=display")
        first_snapshot = await asyncio.wait_for(ws.receive_json(), timeout=1)
        self.assertEqual(first_snapshot["type"], "SNAPSHOT")
        await asyncio.wait_for(self.second_connection_ready.wait(), timeout=4)
        second_snapshot = await asyncio.wait_for(ws.receive_json(), timeout=1)
        self.assertEqual(second_snapshot["type"], "SNAPSHOT")
        self.assertEqual(self.connection_count, 2)
        self.assertEqual(self.hellos[1]["type"], "HELLO")
        self.assertEqual(self.resyncs[1]["type"], "RESYNC")
        self.assertEqual(self.resyncs[1]["data"]["last_seq"], 0)
        metrics_response = await self.client.get("/api/metrics")
        metrics = await metrics_response.json()
        self.assertEqual(metrics["reconnect_ms"]["count"], 1)
        await ws.close()


if __name__ == "__main__":
    unittest.main()
