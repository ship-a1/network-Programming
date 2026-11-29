"""Unit checks for metric aggregation and the UDP comparison format."""

import json
import time
import unittest
from pathlib import Path

from gateway.metrics import Metrics
from gateway.udp_probe import UdpProbeProtocol


class FakeDatagramTransport:
    def __init__(self):
        self.datagrams = []

    def sendto(self, payload, address):
        self.datagrams.append((payload, address))


class MetricsTests(unittest.TestCase):
    def test_rtt_render_lag_and_ack_rate(self):
        metrics = Metrics(Path("metrics-test.json"))
        request = {"type": "REGISTER", "req_id": "reg-1", "ts": 100.0}
        metrics.request_sent(request)
        metrics.response_received({"type": "ACK", "req_id": "reg-1"}, recv_ts=100.012)
        metrics.state_update({"type": "STATE_UPDATE", "seq": 7, "data": {"ts_server": 200.0}})
        metrics.client_render({"seq": 7, "rendered_ts": 200.02})

        result = metrics.snapshot(1, 1, {})
        self.assertAlmostEqual(result["rtt_ms"]["avg"], 12.0, places=1)
        self.assertAlmostEqual(result["screen_lag_ms"]["avg"], 20.0, places=1)
        self.assertEqual(result["tcp_ack_rate"], 1.0)
        self.assertLessEqual(len(result["msg_log"]), 200)

    def test_udp_state_copy_and_probe_summary(self):
        probe = UdpProbeProtocol()
        transport = FakeDatagramTransport()
        state = {"type": "STATE_UPDATE", "data": {"seq": 3, "waiting": []}}
        probe.send_state_copy(transport, state)
        payload, address = transport.datagrams[0]
        sent = json.loads(payload.decode("utf-8"))
        self.assertEqual(address, ("127.0.0.1", 9001))
        self.assertEqual(sent["type"], "UDP_STATE")
        self.assertEqual(sent["data"]["seq"], 3)
        self.assertIn("sent_ts", sent["data"])

        incoming = {"type": "UDP_STATE", "data": {"sent_ts": time.time() - 0.01}}
        probe.datagram_received(json.dumps(incoming).encode("utf-8"), ("127.0.0.1", 50000))
        summary = probe.summary()
        self.assertEqual(summary["sent"], 1)
        self.assertEqual(summary["recv"], 1)
        self.assertEqual(summary["recv_rate"], 1.0)


if __name__ == "__main__":
    unittest.main()
