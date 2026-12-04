"""HTTP and WebSocket smoke tests for the mock gateway."""

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

from gateway.gateway import create_app


class MockGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.metrics_path = Path(self.temp_dir.name) / "metrics.json"
        self.client = TestClient(TestServer(create_app(mock_mode=True, metrics_path=self.metrics_path)))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        self.temp_dir.cleanup()

    async def test_mock_registration_and_metrics(self):
        ws = await self.client.ws_connect("/ws?role=register")
        initial = await ws.receive_json()
        self.assertEqual(initial["type"], "MOCK_STATE")

        await ws.send_json({
            "ver": 1, "type": "REGISTER", "req_id": "reg-test-1",
            "ts": time.time(), "role": "register", "data": {"dept": "A"},
        })
        ack = await ws.receive_json()
        update = await ws.receive_json()
        self.assertEqual(ack["type"], "ACK")
        self.assertEqual(ack["data"]["ticket_no"], "A001")
        self.assertEqual(update["type"], "STATE_UPDATE")
        self.assertEqual(update["data"]["waiting"][0]["ticket_no"], "A001")
        await asyncio.sleep(0.02)

        response = await self.client.get("/api/metrics")
        metrics = await response.json()
        self.assertEqual(metrics["active_ws"], 1)
        self.assertEqual(metrics["active_tcp"], 0)
        self.assertEqual(metrics["rtt_ms"]["count"], 1)
        self.assertEqual(metrics["tcp_ack_rate"], 1.0)
        self.assertEqual(metrics["udp"]["sent"], 1)
        self.assertEqual(metrics["udp"]["recv"], 1)

        net_ws = await self.client.ws_connect("/ws?role=net")
        await net_ws.receive_json()  # Initial MOCK_STATE
        pushed_metrics = await asyncio.wait_for(net_ws.receive_json(), timeout=2)
        self.assertEqual(pushed_metrics["type"], "METRICS")
        saved_metrics = json.loads(self.metrics_path.read_text(encoding="utf-8"))
        self.assertEqual(saved_metrics["active_ws"], 2)
        await net_ws.close()
        await ws.close()

    async def test_rejects_unknown_role(self):
        response = await self.client.get("/ws?role=unknown")
        self.assertEqual(response.status, 400)

    async def test_mock_handles_all_business_operations(self):
        ws = await self.client.ws_connect("/ws?role=doctor&room=3")
        await ws.receive_json()  # Initial MOCK_STATE

        async def operation(kind, data):
            await ws.send_json({
                "ver": 1, "type": kind, "req_id": f"op-{kind}", "ts": time.time(),
                "role": "doctor", "data": data,
            })
            ack = await ws.receive_json()
            update = await ws.receive_json()
            self.assertEqual(ack["type"], "ACK")
            self.assertEqual(update["type"], "STATE_UPDATE")
            return ack

        registered = await operation("REGISTER", {"dept": "A"})
        ticket = registered["data"]["ticket_no"]
        await operation("CALL_NEXT", {"room": "3"})
        await operation("RECALL", {"ticket_no": ticket})
        await operation("FINISH", {"ticket_no": ticket})
        await operation("REGISTER", {"dept": "A"})
        next_ticket = "A002"
        await operation("CALL_NEXT", {"room": "3"})
        await operation("SKIP", {"ticket_no": next_ticket})

        await ws.send_json({"ver": 1, "type": "QUERY", "req_id": "op-query", "ts": time.time(), "role": "doctor", "data": {}})
        snapshot = await ws.receive_json()
        self.assertEqual(snapshot["type"], "SNAPSHOT")
        await ws.close()

    async def test_mock_supports_parallel_rooms(self):
        ws = await self.client.ws_connect("/ws?role=doctor&room=1")
        await ws.receive_json()  # Initial MOCK_STATE
        counter = 0

        async def operation(kind, data):
            nonlocal counter
            counter += 1
            await ws.send_json({
                "ver": 1, "type": kind, "req_id": f"multi-{counter}",
                "ts": time.time(), "role": "doctor", "data": data,
            })
            first = await ws.receive_json()
            if first["type"] == "ACK":
                second = await ws.receive_json()
                self.assertEqual(second["type"], "STATE_UPDATE")
                return first, second
            return first, None

        for _ in range(3):
            await operation("REGISTER", {"dept": "A"})

        called = []
        for room in ("1", "2", "3"):
            ack, update = await operation("CALL_NEXT", {"room": room})
            self.assertEqual(ack["type"], "ACK")
            called.append(ack["data"]["ticket_no"])

        self.assertEqual(called, ["A001", "A002", "A003"])
        self.assertEqual(set(update["data"]["rooms"]), {"1", "2", "3"})
        self.assertEqual(update["data"]["rooms"]["1"], {"ticket_no": "A001"})
        self.assertIsInstance(update["data"]["current"], dict)

        # 同一 room 再叫号应回 ERROR 2003，且 seq 不变
        error, _ = await operation("CALL_NEXT", {"room": "2"})
        self.assertEqual(error["type"], "ERROR")
        self.assertEqual(error["code"], 2003)
        await ws.send_json({
            "ver": 1, "type": "QUERY", "req_id": "multi-query",
            "ts": time.time(), "role": "doctor", "data": {},
        })
        snapshot = await ws.receive_json()
        self.assertEqual(snapshot["type"], "SNAPSHOT")
        self.assertEqual(snapshot["seq"], update["seq"])

        # FINISH 1 号诊室的票，其余 room 保持不变
        ack, update = await operation("FINISH", {"ticket_no": "A001"})
        self.assertEqual(ack["type"], "ACK")
        self.assertEqual(set(update["data"]["rooms"]), {"2", "3"})
        await ws.close()


class StaticHostingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        Path(self.temp_dir.name, "index.html").write_text("<h1>Clinic test</h1>", encoding="utf-8")
        self.web_dir_patch = patch("gateway.gateway.WEB_DIR", Path(self.temp_dir.name))
        self.web_dir_patch.start()
        self.client = TestClient(TestServer(create_app(mock_mode=True, metrics_path=Path(self.temp_dir.name) / "metrics.json")))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()
        self.web_dir_patch.stop()
        self.temp_dir.cleanup()

    async def test_serves_frontend_index(self):
        response = await self.client.get("/")
        self.assertEqual(response.status, 200)
        self.assertIn("Clinic test", await response.text())


if __name__ == "__main__":
    unittest.main()
