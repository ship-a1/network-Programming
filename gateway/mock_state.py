"""Small in-memory protocol-compatible state source for frontend development."""

from __future__ import annotations

import time
from typing import Any


class MockState:
    def __init__(self) -> None:
        self.seq = 0
        self.next_ticket = 1
        self.current: dict[str, Any] | None = None
        self.waiting: list[dict[str, Any]] = []
        self.done = 0
        self.skipped = 0

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        return {
            "seq": self.seq,
            "current": self.current,
            "waiting": [dict(ticket) for ticket in self.waiting],
            "rooms": {"3": {"ticket_no": self.current["ticket_no"]}} if self.current else {},
            "stats": {
                "total": self.next_ticket - 1,
                "waiting": len(self.waiting),
                "done": self.done,
                "skipped": self.skipped,
            },
            "ts_server": now,
        }

    def handle(self, request: dict[str, Any]) -> list[dict[str, Any]]:
        kind = request.get("type")
        req_id = request.get("req_id", "")
        role = request.get("role", "gateway")
        data = request.get("data") if isinstance(request.get("data"), dict) else {}
        now = time.time()

        if kind == "QUERY":
            return [self._envelope("SNAPSHOT", req_id, role, self.snapshot(), code=0, seq=self.seq)]
        if kind == "REGISTER":
            ticket_no = f"A{self.next_ticket:03d}"
            self.next_ticket += 1
            self.waiting.append({"ticket_no": ticket_no, "dept": data.get("dept", "A"), "created_ts": now, "state": "waiting"})
            self.seq += 1
            return self._changed_ack(request, {"ticket_no": ticket_no, "pos": len(self.waiting)})
        if kind == "CALL_NEXT":
            if not self.waiting:
                return [self._error(req_id, role, 2001, "暂无候诊")]
            patient = self.waiting.pop(0)
            patient["state"] = "calling"
            patient["room"] = str(data.get("room", "3"))
            patient["called_ts"] = now
            self.current = patient
            self.seq += 1
            return self._changed_ack(request, {"ticket_no": patient["ticket_no"], "room": patient["room"]})
        if kind in {"RECALL", "SKIP", "FINISH"}:
            ticket_no = data.get("ticket_no")
            if not ticket_no or not (self.current and self.current["ticket_no"] == ticket_no):
                return [self._error(req_id, role, 2002, "票号不存在或不是当前就诊号")]
            if kind == "SKIP":
                self.current["state"] = "skipped"
                self.skipped += 1
                self.current = None
            elif kind == "FINISH":
                self.current["state"] = "done"
                self.done += 1
                self.current = None
            self.seq += 1
            return self._changed_ack(request, {"ticket_no": ticket_no, "room": data.get("room", "3")})
        return [self._error(req_id, role, 1002, f"未知消息类型: {kind}")]

    def _changed_ack(self, request: dict[str, Any], result: dict[str, Any]) -> list[dict[str, Any]]:
        role = request.get("role", "gateway")
        req_id = request.get("req_id", "")
        ack = self._envelope("ACK", req_id, role, result, code=0, seq=self.seq)
        state = self._envelope("STATE_UPDATE", "", "server", self.snapshot(), seq=self.seq)
        return [ack, state]

    @staticmethod
    def _envelope(kind: str, req_id: str, role: str, data: dict[str, Any], **extra: Any) -> dict[str, Any]:
        return {"ver": 1, "type": kind, "req_id": req_id, "ts": time.time(), "role": role, "data": data, **extra}

    def _error(self, req_id: str, role: str, code: int, message: str) -> dict[str, Any]:
        return self._envelope("ERROR", req_id, role, {"code": code, "msg": message}, code=code, msg=message)
