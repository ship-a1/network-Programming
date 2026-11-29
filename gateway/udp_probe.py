"""Local UDP state-copy receiver used only for the TCP/UDP experiment."""

from __future__ import annotations

import json
import logging
import time
from typing import Any

LOG = logging.getLogger("gateway.udp")


class UdpProbeProtocol:
    def __init__(self) -> None:
        self.sent = 0
        self.received = 0
        self.delays_ms: list[float] = []

    def connection_made(self, transport: Any) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        recv_ts = time.time()
        try:
            message = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            LOG.warning("Discarded malformed UDP datagram from %s", addr)
            return
        if not isinstance(message, dict) or message.get("type") != "UDP_STATE":
            LOG.warning("Discarded unexpected UDP datagram from %s", addr)
            return
        sent_ts = (message.get("data") or {}).get("sent_ts")
        if not isinstance(sent_ts, (int, float)):
            LOG.warning("Discarded UDP_STATE without sent_ts from %s", addr)
            return
        self.received += 1
        self.delays_ms.append(max(0.0, (recv_ts - float(sent_ts)) * 1000))
        if len(self.delays_ms) > 1000:
            del self.delays_ms[:len(self.delays_ms) - 1000]

    def error_received(self, exc: Exception) -> None:
        LOG.warning("UDP probe error: %s", exc)

    def connection_lost(self, exc: Exception | None) -> None:
        if exc is not None:
            LOG.warning("UDP probe stopped with error: %s", exc)

    def summary(self) -> dict[str, Any]:
        avg_delay = sum(self.delays_ms) / len(self.delays_ms) if self.delays_ms else 0.0
        return {
            "sent": self.sent,
            "recv": self.received,
            "recv_rate": round(self.received / self.sent, 4) if self.sent else 0,
            "avg_delay_ms": round(avg_delay, 3),
        }

    def send_state_copy(self, transport: Any, state_update: dict[str, Any]) -> None:
        data = state_update.get("data") if isinstance(state_update.get("data"), dict) else {}
        now = time.time()
        message = {
            "ver": 1,
            "type": "UDP_STATE",
            "req_id": "",
            "ts": now,
            "role": "gateway",
            "data": {**data, "sent_ts": now},
        }
        payload = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        transport.sendto(payload, ("127.0.0.1", 9001))
        self.sent += 1
