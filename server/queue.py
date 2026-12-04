"""In-memory waiting queue and business operations for member A.

The queue is the single source of truth for the hospital waiting system.  All
mutations and request de-duplication run under one re-entrant lock so that
concurrent TCP connections observe one consistent ticket sequence.

Calling tickets are grouped by room: each room may have at most one patient
"in consultation", so different rooms can call patients concurrently.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field, replace
from threading import RLock
import time
from typing import Any


SUPPORTED_ROLES = {"register", "doctor", "display", "net"}
BUSINESS_TYPES = {
    "REGISTER",
    "QUERY",
    "CALL_NEXT",
    "RECALL",
    "SKIP",
    "FINISH",
}


@dataclass(slots=True)
class Ticket:
    ticket_no: str
    dept: str
    name: str
    created_ts: float
    state: str
    room: str | None = None
    called_ts: float | None = None


@dataclass(slots=True)
class OperationResult:
    """A serializable result returned by the queue service."""

    message_type: str
    code: int
    message: str
    seq: int
    data: dict[str, Any] = field(default_factory=dict)
    changed: bool = False
    snapshot: dict[str, Any] | None = None


class QueueState:
    """Own ticket allocation, queue transitions, and idempotency."""

    def __init__(
        self,
        *,
        request_cache_size: int = 1024,
        request_cache_ttl: float = 60.0,
    ) -> None:
        self._lock = RLock()
        self._seq = 0
        self._next_ticket_number = 1
        self._tickets: list[Ticket] = []
        self._tickets_by_number: dict[str, Ticket] = {}
        self._request_cache_size = request_cache_size
        self._request_cache_ttl = request_cache_ttl
        self._request_cache: OrderedDict[
            tuple[str, str], tuple[float, OperationResult]
        ] = OrderedDict()

    @property
    def current_seq(self) -> int:
        with self._lock:
            return self._seq

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._build_snapshot_locked(time.time())

    def execute(
        self,
        *,
        client_id: str,
        request_type: str,
        role: str,
        request_id: str,
        data: dict[str, Any],
    ) -> OperationResult:
        """Execute one business request with per-client idempotency."""

        cache_key = (client_id, request_id)
        with self._lock:
            now_monotonic = time.monotonic()
            self._evict_expired_cache_locked(now_monotonic)

            cached = self._request_cache.get(cache_key)
            if cached is not None:
                expires_at, result = cached
                if expires_at > now_monotonic:
                    self._request_cache.move_to_end(cache_key)
                    return replace(result, changed=False, snapshot=None)
                del self._request_cache[cache_key]

            result = self._execute_locked(
                request_type=request_type,
                role=role,
                data=data,
            )
            self._cache_result_locked(cache_key, result, now_monotonic)
            return result

    def _execute_locked(
        self,
        *,
        request_type: str,
        role: str,
        data: dict[str, Any],
    ) -> OperationResult:
        if role not in SUPPORTED_ROLES:
            return self._error(1003, "未知的客户端角色")

        if request_type == "REGISTER":
            if role != "register":
                return self._error(1003, "register 角色不能执行该操作")
            return self._register_locked(data)

        if request_type == "QUERY":
            return self._query_locked()

        if role != "doctor":
            return self._error(1003, "doctor 角色不能执行该操作")

        if request_type == "CALL_NEXT":
            return self._call_next_locked(data)
        if request_type == "RECALL":
            return self._recall_locked(data)
        if request_type == "SKIP":
            return self._skip_locked(data)
        if request_type == "FINISH":
            return self._finish_locked(data)

        return self._error(1002, "未知的消息类型")

    def _register_locked(self, data: dict[str, Any]) -> OperationResult:
        dept = data.get("dept")
        if not isinstance(dept, str) or dept != "A":
            return self._error(1003, "dept 必须为 A")

        name = data.get("name", "")
        if not isinstance(name, str):
            return self._error(1003, "name 必须为字符串")

        ticket_no = f"A{self._next_ticket_number:03d}"
        self._next_ticket_number += 1
        ticket = Ticket(
            ticket_no=ticket_no,
            dept=dept,
            name=name,
            created_ts=time.time(),
            state="waiting",
        )
        self._tickets.append(ticket)
        self._tickets_by_number[ticket_no] = ticket
        self._seq += 1
        position = sum(item.state == "waiting" for item in self._tickets)
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="ACK",
            code=0,
            message="OK",
            seq=self._seq,
            data={"ticket_no": ticket_no, "pos": position},
            changed=True,
            snapshot=snapshot,
        )

    def _query_locked(self) -> OperationResult:
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="SNAPSHOT",
            code=0,
            message="OK",
            seq=self._seq,
            data=snapshot,
        )

    def _call_next_locked(self, data: dict[str, Any]) -> OperationResult:
        room = data.get("room")
        if not isinstance(room, str) or not room:
            return self._error(1003, "room 必须为非空字符串")

        # 占用判定以 room 为单位：只有同一诊室已有正在就诊票才拒绝，
        # 其他诊室仍可各自叫号。全局唯一 calling 的旧语义已废弃。
        if self._calling_ticket_in_room_locked(room) is not None:
            return self._error(2003, "该诊室已有患者正在就诊")

        next_ticket = next(
            (ticket for ticket in self._tickets if ticket.state == "waiting"),
            None,
        )
        if next_ticket is None:
            # 队列为空属于错误，按 PROTOCOL.md 3.2 走 ERROR；
            # 用 ACK + 非零 code 会让网关把失败统计成一次成功确认。
            return OperationResult(
                message_type="ERROR",
                code=2001,
                message="暂无候诊",
                seq=self._seq,
                data={},
            )

        next_ticket.state = "calling"
        next_ticket.room = room
        next_ticket.called_ts = time.time()
        self._seq += 1
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="ACK",
            code=0,
            message="OK",
            seq=self._seq,
            data={"ticket_no": next_ticket.ticket_no, "room": room},
            changed=True,
            snapshot=snapshot,
        )

    def _recall_locked(self, data: dict[str, Any]) -> OperationResult:
        ticket, error = self._calling_ticket_locked(data)
        if error is not None:
            return error

        assert ticket is not None
        ticket.called_ts = time.time()
        self._seq += 1
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="ACK",
            code=0,
            message="OK",
            seq=self._seq,
            data={
                "ticket_no": ticket.ticket_no,
                "room": ticket.room,
                "state": ticket.state,
            },
            changed=True,
            snapshot=snapshot,
        )

    def _skip_locked(self, data: dict[str, Any]) -> OperationResult:
        ticket, error = self._calling_ticket_locked(data)
        if error is not None:
            return error

        assert ticket is not None
        ticket.state = "skipped"
        self._seq += 1
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="ACK",
            code=0,
            message="OK",
            seq=self._seq,
            data={"ticket_no": ticket.ticket_no, "state": ticket.state},
            changed=True,
            snapshot=snapshot,
        )

    def _finish_locked(self, data: dict[str, Any]) -> OperationResult:
        ticket, error = self._calling_ticket_locked(data)
        if error is not None:
            return error

        assert ticket is not None
        ticket.state = "done"
        self._seq += 1
        snapshot = self._build_snapshot_locked(time.time())
        return OperationResult(
            message_type="ACK",
            code=0,
            message="OK",
            seq=self._seq,
            data={"ticket_no": ticket.ticket_no, "state": ticket.state},
            changed=True,
            snapshot=snapshot,
        )

    def _calling_ticket_locked(
        self,
        data: dict[str, Any],
    ) -> tuple[Ticket | None, OperationResult | None]:
        ticket_no = data.get("ticket_no")
        if not isinstance(ticket_no, str) or not ticket_no:
            return None, self._error(1003, "ticket_no 必须为非空字符串")

        ticket = self._tickets_by_number.get(ticket_no)
        if ticket is None:
            return None, self._error(2002, "票号不存在")
        if ticket.state != "calling":
            return None, self._error(2003, "票号当前状态不允许该操作")
        return ticket, None

    def _calling_ticket_in_room_locked(self, room: str) -> Ticket | None:
        return next(
            (
                ticket
                for ticket in self._tickets
                if ticket.state == "calling" and ticket.room == room
            ),
            None,
        )

    def _build_snapshot_locked(self, now: float) -> dict[str, Any]:
        calling = [
            ticket for ticket in self._tickets if ticket.state == "calling"
        ]
        # current 保留单对象（最近一次叫号的票），以兼容 B 的严格信封校验
        # 与候诊大屏；多诊室并行的完整状态以 rooms 为准。
        current = max(
            calling,
            key=lambda ticket: (ticket.called_ts or 0.0, ticket.ticket_no),
            default=None,
        )
        waiting = [
            {
                "ticket_no": ticket.ticket_no,
                "dept": ticket.dept,
                "created_ts": ticket.created_ts,
                "state": ticket.state,
            }
            for ticket in self._tickets
            if ticket.state == "waiting"
        ]
        # 按诊室汇总所有正在就诊票：不同 room 可同时各有一条。
        rooms: dict[str, dict[str, str]] = {
            ticket.room: {"ticket_no": ticket.ticket_no}
            for ticket in calling
            if ticket.room is not None
        }

        return {
            "seq": self._seq,
            "current": (
                {
                    "ticket_no": current.ticket_no,
                    "room": current.room,
                    "called_ts": current.called_ts,
                }
                if current is not None
                else None
            ),
            "waiting": waiting,
            "rooms": rooms,
            "stats": {
                "total": len(self._tickets),
                "waiting": sum(
                    ticket.state == "waiting" for ticket in self._tickets
                ),
                "done": sum(ticket.state == "done" for ticket in self._tickets),
                "skipped": sum(
                    ticket.state == "skipped" for ticket in self._tickets
                ),
            },
            "ts_server": now,
        }

    def _cache_result_locked(
        self,
        cache_key: tuple[str, str],
        result: OperationResult,
        now_monotonic: float,
    ) -> None:
        expires_at = now_monotonic + self._request_cache_ttl
        self._request_cache[cache_key] = (expires_at, result)
        self._request_cache.move_to_end(cache_key)
        while len(self._request_cache) > self._request_cache_size:
            self._request_cache.popitem(last=False)

    def _evict_expired_cache_locked(self, now_monotonic: float) -> None:
        while self._request_cache:
            cache_key, (expires_at, _) = next(iter(self._request_cache.items()))
            if expires_at > now_monotonic:
                break
            del self._request_cache[cache_key]

    def _error(self, code: int, message: str) -> OperationResult:
        return OperationResult(
            message_type="ERROR",
            code=code,
            message=message,
            seq=self._seq,
        )
