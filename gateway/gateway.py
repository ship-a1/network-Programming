"""Initial aiohttp gateway: static hosting and a protocol-shaped mock mode."""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import WSMsgType, web

try:
    from .framing import FrameError, read_frame, write_frame
    from .metrics import Metrics
    from .mock_state import MockState
    from .reconnect import (
        ACK_TIMEOUT_SECONDS,
        HANDSHAKE_TIMEOUT_SECONDS,
        HEARTBEAT_INTERVAL_SECONDS,
        INITIAL_RECONNECT_DELAY_SECONDS,
        MAX_MISSED_PONGS,
        MAX_REQUEST_RETRIES,
        next_reconnect_delay,
    )
    from .udp_probe import UdpProbeProtocol
except ImportError:  # Also support: python gateway/gateway.py
    from framing import FrameError, read_frame, write_frame
    from metrics import Metrics
    from mock_state import MockState
    from reconnect import (
        ACK_TIMEOUT_SECONDS,
        HANDSHAKE_TIMEOUT_SECONDS,
        HEARTBEAT_INTERVAL_SECONDS,
        INITIAL_RECONNECT_DELAY_SECONDS,
        MAX_MISSED_PONGS,
        MAX_REQUEST_RETRIES,
        next_reconnect_delay,
    )
    from udp_probe import UdpProbeProtocol

ROOT = Path(__file__).resolve().parent.parent
WEB_DIR = ROOT / "web"
ROLES = {"register", "doctor", "display", "net"}
LOG = logging.getLogger("gateway")
MOCK_MODE = web.AppKey("mock_mode", bool)
MOCK_STATE = web.AppKey("mock_state", MockState)
CLIENTS = web.AppKey("clients", set)
TCP_CLIENTS = web.AppKey("tcp_clients", set)
STATE_LOCK = web.AppKey("state_lock", asyncio.Lock)
METRICS = web.AppKey("metrics", Metrics)
UDP_PROBE = web.AppKey("udp_probe", UdpProbeProtocol)
UDP_TRANSPORT = web.AppKey("udp_transport", asyncio.DatagramTransport | None)
METRICS_TASK = web.AppKey("metrics_task", asyncio.Task[None] | None)
TCP_HOST = web.AppKey("tcp_host", str)
TCP_PORT = web.AppKey("tcp_port", int)
STATIC_DIR = web.AppKey("static_dir", Path | None)
BUSINESS_TYPES = {"REGISTER", "QUERY", "CALL_NEXT", "RECALL", "SKIP", "FINISH"}


@dataclass
class SequenceState:
    last_seq: int = -1
    last_broadcast_seq: int = -1


SEQUENCES = web.AppKey("sequences", SequenceState)


@dataclass
class PendingRequest:
    message: dict[str, Any]
    retry_task: asyncio.Task[None] | None = None


@dataclass
class TcpSession:
    writer: asyncio.StreamWriter
    ws: web.WebSocketResponse
    metrics: Metrics
    pending: dict[str, PendingRequest] = field(default_factory=dict)
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    pong_received: bool = False
    missed_pongs: int = 0
    reconnect_started_at: float | None = None
    resync_req_id: str = ""


_CONTROL_IDS = itertools.count(1)


def control_req_id(kind: str) -> str:
    """为 TCP 控制消息生成非空 req_id。

    PROTOCOL.md 第 2 节规定 req_id 必填，只有 CLIENT_RENDER / METRICS /
    MOCK_STATE 三种 WS 侧消息可留空。HELLO / RESYNC / PING 走 TCP 到 A，
    A 的 _validate_envelope 会拒绝空 req_id（ERROR 1003），导致握手失败、
    心跳失效并触发无限重连。
    """
    return f"gw-{kind.lower()}-{next(_CONTROL_IDS)}"


def envelope(kind: str, role: str, data: dict[str, Any], req_id: str = "", **extra: Any) -> dict[str, Any]:
    return {"ver": 1, "type": kind, "req_id": req_id, "ts": time.time(), "role": role, "data": data, **extra}


async def ws_handler(request: web.Request) -> web.StreamResponse:
    role = request.query.get("role", "")
    room = request.query.get("room", "")
    if role not in ROLES:
        raise web.HTTPBadRequest(text="role must be register, doctor, display, or net")
    if role == "doctor" and not room:
        raise web.HTTPBadRequest(text="doctor role requires room")

    ws = web.WebSocketResponse(heartbeat=30, max_msg_size=65536)
    await ws.prepare(request)
    request.app[CLIENTS].add((ws, role))
    LOG.info("WebSocket connected role=%s room=%s", role, room or "-")
    mock: MockState = request.app[MOCK_STATE]
    try:
        if request.app[MOCK_MODE]:
            initial = mock.snapshot()
            await ws.send_json(envelope("MOCK_STATE", "server", initial, seq=initial["seq"]))
            await mock_ws_loop(request, ws, role, mock)
        else:
            await backend_connection_loop(request.app, role, room, ws)
    except (asyncio.TimeoutError, OSError, ConnectionError, FrameError) as exc:
        LOG.warning("Backend connection failed role=%s: %s", role, exc)
        if not ws.closed:
            await ws.close(code=1011, message=b"backend connection failed")
    finally:
        request.app[CLIENTS].discard((ws, role))
        LOG.info("WebSocket disconnected role=%s room=%s", role, room or "-")
    return ws


async def mock_ws_loop(request: web.Request, ws: web.WebSocketResponse, role: str, mock: MockState) -> None:
    async for message in ws:
        if message.type == WSMsgType.TEXT:
            try:
                payload = json.loads(message.data)
            except json.JSONDecodeError:
                await ws.send_json(envelope("ERROR", role, {"code": 1001, "msg": "非法 JSON"}, code=1001, msg="非法 JSON"))
                continue
            if not isinstance(payload, dict):
                await ws.send_json(envelope("ERROR", role, {"code": 1003, "msg": "消息必须是 JSON 对象"}, code=1003, msg="消息必须是 JSON 对象"))
                continue
            if payload.get("type") == "CLIENT_RENDER":
                data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
                request.app[METRICS].client_render(data)
                request.app[METRICS].log("in", payload)
                continue
            if not payload.get("req_id"):
                payload["req_id"] = f"{role[:3]}-{time.time_ns()}"
            if payload.get("ver", 1) != 1:
                await ws.send_json(envelope("ERROR", role, {"code": 1004, "msg": "不支持的协议版本"}, payload["req_id"], code=1004, msg="不支持的协议版本"))
                continue
            # QUERY 是只读查询，响应为 SNAPSHOT 而非 ACK，不计入 tcp_ack_rate 分母。
            if payload.get("type") in BUSINESS_TYPES and payload.get("type") != "QUERY":
                request.app[METRICS].request_sent(payload)
            else:
                request.app[METRICS].log("out", payload)
            for response in mock.handle(payload):
                if response["type"] == "STATE_UPDATE":
                    await publish_state(request.app, response)
                else:
                    request.app[METRICS].response_received(response)
                    await ws.send_json(response)
        elif message.type == WSMsgType.ERROR:
            LOG.warning("WebSocket error role=%s error=%s", role, ws.exception())


async def backend_connection_loop(app: web.Application, role: str, room: str, ws: web.WebSocketResponse) -> None:
    """Keep a browser WS alive while reconnecting its individual TCP session."""
    backoff = INITIAL_RECONNECT_DELAY_SECONDS
    had_disconnect = False
    disconnect_started: float | None = None
    pending_requests: dict[str, PendingRequest] = {}
    # client_id 在整个 WS 生命周期内固定。A 用 (client_id, req_id) 做去重键，
    # 若每次重连都换 client_id，重连后重发的未完成请求会被当成新请求而重复取号。
    client_id = f"{role}-{time.time_ns()}"
    while not ws.closed:
        writer: asyncio.StreamWriter | None = None
        session: TcpSession | None = None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(app[TCP_HOST], app[TCP_PORT]), timeout=HANDSHAKE_TIMEOUT_SECONDS
            )
            hello = envelope("HELLO", "gateway", {
                "role": role, "room": room, "client_id": client_id
            }, control_req_id("HELLO"))
            app[METRICS].log("out", hello)
            await write_frame(writer, hello)
            hello_ack = await asyncio.wait_for(read_frame(reader), timeout=HANDSHAKE_TIMEOUT_SECONDS)
            app[METRICS].response_received(hello_ack)
            if hello_ack.get("type") != "HELLO_ACK" or hello_ack.get("code", 0) != 0:
                raise ConnectionError(f"A rejected HELLO: {hello_ack}")
            if isinstance(hello_ack.get("seq"), int):
                async with app[STATE_LOCK]:
                    sequences = app[SEQUENCES]
                    sequences.last_seq = max(sequences.last_seq, hello_ack["seq"])
            app[TCP_CLIENTS].add(writer)
            LOG.info("TCP ready role=%s room=%s client_id=%s seq=%s", role, room or "-", client_id, hello_ack.get("seq"))
            resync_id = control_req_id("RESYNC")
            resync = envelope("RESYNC", "gateway", {"last_seq": app[SEQUENCES].last_seq}, resync_id)
            app[METRICS].log("out", resync)
            await write_frame(writer, resync)
            session = TcpSession(
                writer=writer, ws=ws, metrics=app[METRICS], pending=pending_requests,
                reconnect_started_at=disconnect_started,
                resync_req_id=resync_id,
            )
            for req_id, pending_request in pending_requests.items():
                await send_tcp(session, pending_request.message)
                app[METRICS].log("out", pending_request.message)
                pending_request.retry_task = asyncio.create_task(retry_request(session, req_id))
            await real_ws_loop(app, role, room, reader, session)
            if ws.closed:
                return
            disconnect_started = session.reconnect_started_at
            had_disconnect = True
            if disconnect_started is None:
                disconnect_started = time.time()
        except (asyncio.TimeoutError, OSError, ConnectionError, FrameError) as exc:
            if ws.closed:
                return
            had_disconnect = True
            if session is not None:
                disconnect_started = session.reconnect_started_at
            if disconnect_started is None:
                disconnect_started = time.time()
            LOG.warning("Backend connection lost role=%s; retry in %ss: %s", role, backoff, exc)
        finally:
            if writer is not None:
                app[TCP_CLIENTS].discard(writer)
                writer.close()
                try:
                    await writer.wait_closed()
                except (ConnectionError, OSError):
                    pass
        if had_disconnect and not ws.closed:
            await asyncio.sleep(backoff)
            backoff = next_reconnect_delay(backoff)


async def real_ws_loop(
    app: web.Application,
    role: str,
    room: str,
    reader: asyncio.StreamReader,
    session: TcpSession,
) -> None:
    outgoing = asyncio.create_task(tcp_to_ws(app, reader, session))
    incoming = asyncio.create_task(ws_to_tcp(role, room, session))
    heartbeat = asyncio.create_task(heartbeat_loop(session))
    tasks = {outgoing, incoming, heartbeat}
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            error = task.exception()
            if error:
                raise error
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for pending_request in session.pending.values():
            if pending_request.retry_task and not pending_request.retry_task.done():
                pending_request.retry_task.cancel()
            pending_request.retry_task = None
        await asyncio.gather(*(p.retry_task for p in session.pending.values() if p.retry_task), return_exceptions=True)


async def send_tcp(session: TcpSession, message: dict[str, Any]) -> None:
    async with session.write_lock:
        if session.writer.is_closing():
            raise ConnectionError("TCP writer is closed")
        await write_frame(session.writer, message)


async def retry_request(session: TcpSession, req_id: str) -> None:
    """Retry the same request id twice, then return a local timeout error."""
    pending = session.pending.get(req_id)
    if pending is None:
        return
    for attempt in range(1, MAX_REQUEST_RETRIES + 1):
        await asyncio.sleep(ACK_TIMEOUT_SECONDS)
        if session.ws.closed or session.pending.get(req_id) is not pending:
            return
        try:
            await send_tcp(session, pending.message)
        except (ConnectionError, OSError):
            LOG.warning("Retry deferred until reconnect req_id=%s", req_id)
            return
        session.metrics.log("out", pending.message)
        LOG.warning("Request timed out; retry=%s req_id=%s", attempt, req_id)
    await asyncio.sleep(ACK_TIMEOUT_SECONDS)
    if session.pending.get(req_id) is pending:
        session.pending.pop(req_id, None)
        message = pending.message
        timeout_error = envelope(
            "ERROR", message.get("role", "gateway"), {"code": 4001, "msg": "请求超时"},
            req_id, code=4001, msg="请求超时",
        )
        session.metrics.response_received(timeout_error)
        await session.ws.send_json(timeout_error)


async def heartbeat_loop(session: TcpSession) -> None:
    """Send PING every five seconds and drop a TCP session after three misses."""
    ping_sent = False
    while not session.ws.closed:
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
        if ping_sent:
            if session.pong_received:
                session.missed_pongs = 0
            else:
                session.missed_pongs += 1
                if session.missed_pongs >= MAX_MISSED_PONGS:
                    raise ConnectionError("three consecutive PONG responses missed")
        session.pong_received = False
        ping = envelope("PING", "gateway", {"ts": time.time()}, control_req_id("PING"))
        await send_tcp(session, ping)
        session.metrics.log("out", ping)
        ping_sent = True


async def ws_to_tcp(
    role: str,
    room: str,
    session: TcpSession,
) -> None:
    ws = session.ws
    async for message in ws:
        if message.type == WSMsgType.TEXT:
            try:
                payload = json.loads(message.data)
            except json.JSONDecodeError:
                await ws.send_json(envelope("ERROR", role, {"code": 1001, "msg": "非法 JSON"}, code=1001, msg="非法 JSON"))
                continue
            if not isinstance(payload, dict):
                await ws.send_json(envelope("ERROR", role, {"code": 1003, "msg": "消息必须是 JSON 对象"}, code=1003, msg="消息必须是 JSON 对象"))
                continue
            if payload.get("type") == "CLIENT_RENDER":
                data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
                session.metrics.client_render(data)
                session.metrics.log("in", payload)
                continue
            if not payload.get("req_id"):
                payload["req_id"] = f"{role[:3]}-{time.time_ns()}"
            if payload.get("ver", 1) != 1:
                await ws.send_json(envelope("ERROR", role, {"code": 1004, "msg": "不支持的协议版本"}, payload["req_id"], code=1004, msg="不支持的协议版本"))
                continue
            payload.setdefault("ts", time.time())
            payload.setdefault("role", role)
            payload.setdefault("data", {})
            req_id = payload["req_id"]
            is_query = payload.get("type") == "QUERY"
            if payload.get("type") in BUSINESS_TYPES and not is_query:
                session.metrics.request_sent(payload)
            else:
                session.metrics.log("out", payload)
            if is_query:
                # QUERY 是只读查询，响应是 SNAPSHOT 而非 ACK；B 自己会定期重试。
                # 不建 pending、不重发，也不计入 tcp_ack_rate 的分母，避免握手期
                # 的快照请求把成功率拉低。
                await send_tcp(session, payload)
                continue
            pending_request = PendingRequest(message=payload)
            session.pending[req_id] = pending_request
            await send_tcp(session, payload)
            pending_request.retry_task = asyncio.create_task(retry_request(session, req_id))
        elif message.type == WSMsgType.ERROR:
            LOG.warning("WebSocket error role=%s error=%s", role, ws.exception())


async def tcp_to_ws(app: web.Application, reader: asyncio.StreamReader, session: TcpSession) -> None:
    """Forward A's frames to one page, broadcasting each new state seq once."""
    ws = session.ws
    try:
        while not ws.closed:
            message = await read_frame(reader)
            kind = message.get("type")
            if kind == "PONG":
                session.pong_received = True
                session.missed_pongs = 0
                session.metrics.log("in", message)
                if isinstance(message.get("seq"), int):
                    async with app[STATE_LOCK]:
                        sequences = app[SEQUENCES]
                        sequences.last_seq = max(sequences.last_seq, message["seq"])
                continue
            if kind == "STATE_UPDATE":
                seq = message.get("seq")
                async with app[STATE_LOCK]:
                    sequences = app[SEQUENCES]
                    # 判旧只依据「已广播过的最大 seq」。不能拿 last_seq（它包含
                    # ACK / SNAPSHOT / PONG 的 seq）来过滤：并发取号时较大 seq 的
                    # ACK 可能先于较小 seq 的广播被处理，会把广播误判成旧帧丢掉，
                    # 使候诊大屏漏掉更新。状态帧是全量快照，跳到最新一条即可。
                    if isinstance(seq, int) and seq <= sequences.last_broadcast_seq:
                        continue
                    if isinstance(seq, int):
                        sequences.last_broadcast_seq = seq
                        sequences.last_seq = max(sequences.last_seq, seq)
                    await publish_state(app, message)
            else:
                if kind in {"SNAPSHOT", "ACK"} and isinstance(message.get("seq"), int):
                    async with app[STATE_LOCK]:
                        sequences = app[SEQUENCES]
                        sequences.last_seq = max(sequences.last_seq, message["seq"])
                if kind in {"ACK", "ERROR", "SNAPSHOT"}:
                    req_id = message.get("req_id")
                    pending_request = session.pending.pop(req_id, None) if req_id else None
                    if pending_request and pending_request.retry_task:
                        pending_request.retry_task.cancel()
                # 落后时 A 回 SNAPSHOT；未落后时按契约回 ACK（携带 RESYNC 的 req_id）。
                # 两种都算恢复完成，否则无状态变化时重连会漏掉 reconnect_ms 样本。
                if session.reconnect_started_at is not None and (
                    kind == "SNAPSHOT"
                    or (kind == "ACK" and message.get("req_id") == session.resync_req_id)
                ):
                    session.metrics.reconnect_finished((time.time() - session.reconnect_started_at) * 1000)
                    session.reconnect_started_at = None
                session.metrics.response_received(message)
                await ws.send_json(message)
    except EOFError:
        raise ConnectionError("TCP peer closed")
    except (FrameError, ConnectionError, OSError, asyncio.TimeoutError):
        raise


async def broadcast_state(app: web.Application, state: dict[str, Any]) -> None:
    dead: list[web.WebSocketResponse] = []
    for client, _role in app[CLIENTS]:
        if client.closed:
            dead.append(client)
        else:
            try:
                await client.send_json(state)
            except (ConnectionError, RuntimeError):
                dead.append(client)
    if dead:
        stale_entries = {(client, role) for client, role in app[CLIENTS] if client in dead}
        app[CLIENTS].difference_update(stale_entries)


async def publish_state(app: web.Application, state: dict[str, Any]) -> None:
    app[METRICS].state_update(state)
    transport = app[UDP_TRANSPORT]
    if transport is not None:
        try:
            app[UDP_PROBE].send_state_copy(transport, state)
        except (OSError, ValueError) as exc:
            LOG.warning("UDP_STATE send failed: %s", exc)
    await broadcast_state(app, state)


async def metrics_handler(request: web.Request) -> web.Response:
    metrics = app_metrics_snapshot(request.app)
    return web.json_response(metrics)


async def index_handler(request: web.Request) -> web.StreamResponse:
    static_dir = request.app[STATIC_DIR]
    if static_dir is None:
        raise web.HTTPNotFound(text="Frontend files have not been added yet")
    index_file = static_dir / "index.html"
    if not index_file.is_file():
        raise web.HTTPNotFound(text="web/index.html has not been added yet")
    return web.FileResponse(index_file)


def app_metrics_snapshot(app: web.Application) -> dict[str, Any]:
    return app[METRICS].snapshot(len(app[CLIENTS]), len(app[TCP_CLIENTS]), app[UDP_PROBE].summary())


async def metrics_broadcast_loop(app: web.Application) -> None:
    while True:
        await asyncio.sleep(1)
        probe = app[UDP_PROBE]
        active_ws = len(app[CLIENTS])
        active_tcp = len(app[TCP_CLIENTS])
        udp = probe.summary()
        await asyncio.to_thread(app[METRICS].write_snapshot, active_ws, active_tcp, udp)
        message = envelope("METRICS", "gateway", app[METRICS].compact_snapshot(active_ws, active_tcp, udp))
        for ws, role in tuple(app[CLIENTS]):
            if role == "net" and not ws.closed:
                try:
                    await ws.send_json(message)
                except (ConnectionError, RuntimeError):
                    LOG.debug("Could not deliver METRICS to a closed net page")


async def start_gateway_services(app: web.Application) -> None:
    loop = asyncio.get_running_loop()
    try:
        transport, _protocol = await loop.create_datagram_endpoint(
            lambda: app[UDP_PROBE], local_addr=("127.0.0.1", 9001)
        )
        app[UDP_TRANSPORT] = transport
        LOG.info("UDP probe listening on 127.0.0.1:9001")
    except OSError as exc:
        app[UDP_TRANSPORT] = None
        LOG.warning("UDP probe unavailable: %s", exc)
    app[METRICS_TASK] = asyncio.create_task(metrics_broadcast_loop(app))


async def stop_gateway_services(app: web.Application) -> None:
    task = app[METRICS_TASK]
    if task is not None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    transport = app[UDP_TRANSPORT]
    if transport is not None:
        transport.close()
    await asyncio.to_thread(
        app[METRICS].write_snapshot,
        len(app[CLIENTS]), len(app[TCP_CLIENTS]), app[UDP_PROBE].summary(),
    )


def create_app(
    mock_mode: bool = False,
    tcp_host: str = "127.0.0.1",
    tcp_port: int = 9000,
    metrics_path: Path | None = None,
) -> web.Application:
    app = web.Application()
    app[MOCK_MODE] = mock_mode
    app[MOCK_STATE] = MockState()
    app[CLIENTS] = set()
    app[TCP_CLIENTS] = set()
    app[SEQUENCES] = SequenceState()
    app[STATE_LOCK] = asyncio.Lock()
    app[METRICS] = Metrics(metrics_path or ROOT / "metrics.json")
    app[UDP_PROBE] = UdpProbeProtocol()
    app[UDP_TRANSPORT] = None
    app[METRICS_TASK] = None
    app[TCP_HOST] = tcp_host
    app[TCP_PORT] = tcp_port
    app[STATIC_DIR] = WEB_DIR if WEB_DIR.is_dir() else None
    app.router.add_get("/ws", ws_handler)
    app.router.add_get("/api/metrics", metrics_handler)
    if app[STATIC_DIR] is not None:
        app.router.add_get("/", index_handler)
        app.router.add_static("/", app[STATIC_DIR], show_index=False)
    else:
        LOG.warning("Static directory %s is not present yet; only /ws and /api/metrics are available", WEB_DIR)
    app.on_startup.append(start_gateway_services)
    app.on_cleanup.append(stop_gateway_services)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Clinic queue WebSocket gateway")
    parser.add_argument("--mock", action="store_true", help="serve protocol-compatible mock responses without backend A")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    web.run_app(create_app(args.mock), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
