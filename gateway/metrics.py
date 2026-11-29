"""In-memory metrics aggregation and metrics.json persistence."""

from __future__ import annotations

import json
import time
from collections import OrderedDict, deque
from pathlib import Path
from typing import Any


class Metrics:
    def __init__(self, output_path: Path):
        self.output_path = output_path
        self.pending_requests: dict[str, float] = {}
        self.request_count = 0
        self.ack_count = 0
        self.rtt_values: deque[float] = deque(maxlen=1000)
        self.screen_lag_values: deque[float] = deque(maxlen=1000)
        self.reconnect_values: deque[float] = deque(maxlen=1000)
        self.msg_log: deque[dict[str, Any]] = deque(maxlen=200)
        self.state_server_ts: OrderedDict[int, float] = OrderedDict()

    def log(self, direction: str, message: dict[str, Any], ts: float | None = None) -> None:
        self.msg_log.append({
            "ts": time.time() if ts is None else ts,
            "direction": direction,
            "type": message.get("type"),
            "req_id": message.get("req_id") or "",
            "code": message.get("code"),
            "seq": message.get("seq"),
        })

    def request_sent(self, message: dict[str, Any]) -> None:
        req_id = message.get("req_id")
        sent_ts = message.get("ts", time.time())
        if req_id and req_id not in self.pending_requests:
            self.pending_requests[req_id] = float(sent_ts)
            self.request_count += 1
        self.log("out", message, float(sent_ts))

    def response_received(self, message: dict[str, Any], recv_ts: float | None = None) -> None:
        recv_ts = time.time() if recv_ts is None else recv_ts
        req_id = message.get("req_id")
        if message.get("type") == "ACK" and req_id:
            sent_ts = self.pending_requests.pop(req_id, None)
            if sent_ts is not None:
                self.ack_count += 1
                self.rtt_values.append(max(0.0, (recv_ts - sent_ts) * 1000))
        elif message.get("type") in {"ERROR", "SNAPSHOT"} and req_id:
            self.pending_requests.pop(req_id, None)
        self.log("in", message, recv_ts)

    def state_update(self, message: dict[str, Any]) -> None:
        seq = message.get("seq")
        data = message.get("data") if isinstance(message.get("data"), dict) else {}
        server_ts = data.get("ts_server")
        if isinstance(seq, int) and isinstance(server_ts, (int, float)):
            self.state_server_ts[seq] = float(server_ts)
            self.state_server_ts.move_to_end(seq)
            while len(self.state_server_ts) > 256:
                self.state_server_ts.popitem(last=False)
        self.log("in", message)

    def client_render(self, data: dict[str, Any]) -> None:
        seq, rendered_ts = data.get("seq"), data.get("rendered_ts")
        server_ts = self.state_server_ts.get(seq) if isinstance(seq, int) else None
        if server_ts is not None and isinstance(rendered_ts, (int, float)):
            self.screen_lag_values.append(max(0.0, (float(rendered_ts) - server_ts) * 1000))

    def reconnect_finished(self, duration_ms: float) -> None:
        self.reconnect_values.append(max(0.0, duration_ms))

    @staticmethod
    def _summary(values: deque[float], include_min_max: bool = True) -> dict[str, Any]:
        if not values:
            result: dict[str, Any] = {"count": 0, "avg": 0}
            if include_min_max:
                result.update({"min": 0, "max": 0})
            return result
        result = {"count": len(values), "avg": round(sum(values) / len(values), 3)}
        if include_min_max:
            result.update({"min": round(min(values), 3), "max": round(max(values), 3)})
        return result

    def snapshot(self, active_ws: int, active_tcp: int, udp: dict[str, Any]) -> dict[str, Any]:
        return {
            "generated_at": time.time(),
            "active_ws": active_ws,
            "active_tcp": active_tcp,
            "rtt_ms": self._summary(self.rtt_values),
            "screen_lag_ms": self._summary(self.screen_lag_values),
            "reconnect_ms": self._summary(self.reconnect_values, include_min_max=False),
            "tcp_ack_rate": round(self.ack_count / self.request_count, 4) if self.request_count else 0,
            "udp": udp,
            "msg_log": list(self.msg_log),
        }

    def compact_snapshot(self, active_ws: int, active_tcp: int, udp: dict[str, Any]) -> dict[str, Any]:
        full = self.snapshot(active_ws, active_tcp, udp)
        return {
            "active_ws": active_ws,
            "active_tcp": active_tcp,
            "rtt_ms": full["rtt_ms"],
            "screen_lag_ms": full["screen_lag_ms"],
            "reconnect_ms": full["reconnect_ms"],
            "tcp_ack_rate": full["tcp_ack_rate"],
            "udp": full["udp"],
            "msg_log": full["msg_log"][-20:],
        }

    def write_snapshot(self, active_ws: int, active_tcp: int, udp: dict[str, Any]) -> None:
        content = json.dumps(self.snapshot(active_ws, active_tcp, udp), ensure_ascii=False, indent=2)
        self.output_path.write_text(content + "\n", encoding="utf-8")
