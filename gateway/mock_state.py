"""Small in-memory protocol-compatible state source for frontend development.

Calling tickets are grouped by room so the mock can exercise parallel rooms.
"""

from __future__ import annotations

import time
from typing import Any


class MockState:
    def __init__(self) -> None:
        self.seq = 0
        self.next_ticket = 1
        # 按诊室分组的正在就诊票：room -> patient，每个 room 至多一条。
        self.calling: dict[str, dict[str, Any]] = {}
        self.waiting: list[dict[str, Any]] = []
        self.done = 0
        self.skipped = 0

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        calling = list(self.calling.values())
        # current 保留单对象（最近一次叫号），兼容 B 的严格校验；
        # 多诊室完整状态以 rooms 为准。
        latest = max(
            calling,
            key=lambda p: (p.get("called_ts", 0.0), p.get("ticket_no", "")),
            default=None,
        )
        current = (
            {
                "ticket_no": latest["ticket_no"],
                "room": latest["room"],
                "called_ts": latest["called_ts"],
            }
            if latest is not None
            else None
        )
        return {
            "seq": self.seq,
            "current": current,
            "waiting": [dict(ticket) for ticket in self.waiting],
            "rooms": {
                room: {"ticket_no": patient["ticket_no"]}
                for room, patient in self.calling.items()
            },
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
            room = str(data.get("room", "3"))
            # 占用判定按 room：同一诊室已有正在就诊票才拒绝。
            if room in self.calling:
                return [self._error(req_id, role, 2003, "该诊室已有患者正在就诊")]
            if not self.waiting:
                return [self._error(req_id, role, 2001, "暂无候诊")]
            patient = self.waiting.pop(0)
            patient["state"] = "calling"
            patient["room"] = room
            patient["called_ts"] = now
            self.calling[room] = patient
            self.seq += 1
            return self._changed_ack(request, {"ticket_no": patient["ticket_no"], "room": room})
        if kind in {"RECALL", "SKIP", "FINISH"}:
            ticket_no = data.get("ticket_no")
            patient = next(
                (
                    item
                    for item in self.calling.values()
                    if item["ticket_no"] == ticket_no
                ),
                None,
            )
            if not ticket_no or patient is None:
                return [self._error(req_id, role, 2002, "票号不存在或不是当前就诊号")]
            room = patient["room"]
            if kind == "SKIP":
                patient["state"] = "skipped"
                self.skipped += 1
                del self.calling[room]
            elif kind == "FINISH":
                patient["state"] = "done"
                self.done += 1
                del self.calling[room]
            else:
                patient["called_ts"] = now
            self.seq += 1
            return self._changed_ack(request, {"ticket_no": ticket_no, "room": room})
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
