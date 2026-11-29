"""Member A's multi-client TCP server for the hospital waiting system."""

from __future__ import annotations

import argparse
import json
import logging
import socket
import struct
import threading
import time
from typing import Any

if __package__:
    from .queue import BUSINESS_TYPES, OperationResult, QueueState, SUPPORTED_ROLES
else:
    from queue import BUSINESS_TYPES, OperationResult, QueueState, SUPPORTED_ROLES


HOST = "127.0.0.1"
PORT = 9000
MAX_FRAME_SIZE = 65_536
FRAME_TIMEOUT_SECONDS = 15.0
CONTROL_TYPES = {"HELLO", "PING", "RESYNC"}

LOGGER = logging.getLogger("hospital_server")


class ClientSession:
    """State and thread-safe writes for one TCP client."""

    def __init__(
        self,
        connection: socket.socket,
        address: tuple[str, int],
        session_number: int,
    ) -> None:
        self.connection = connection
        self.address = address
        self.session_number = session_number
        self.role: str | None = None
        self.room: str | None = None
        self.client_id: str | None = None
        self.ready = False
        self._send_lock = threading.Lock()
        self._closed = threading.Event()

    @property
    def is_closed(self) -> bool:
        return self._closed.is_set()

    def send_frame(self, frame: bytes) -> None:
        with self._send_lock:
            if self._closed.is_set():
                raise ConnectionAbortedError("客户端连接已关闭")
            self.connection.sendall(frame)

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass


class FrameError(Exception):
    """Raised when a TCP frame cannot be read safely."""


class ProtocolViolation(Exception):
    def __init__(self, code: int, message: str, request_id: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.request_id = request_id


class QueueTCPServer:
    """Thread-per-client TCP server backed by :class:`QueueState`."""

    def __init__(
        self,
        host: str = HOST,
        port: int = PORT,
        *,
        queue_state: QueueState | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.queue = queue_state or QueueState()
        self._listener: socket.socket | None = None
        self._stop_event = threading.Event()
        self._clients_lock = threading.Lock()
        self._clients: set[ClientSession] = set()
        self._thread_lock = threading.Lock()
        self._client_threads: set[threading.Thread] = set()
        self._next_session_number = 1
        self._session_number_lock = threading.Lock()

    @property
    def bound_address(self) -> tuple[str, int]:
        if self._listener is None:
            return self.host, self.port
        address = self._listener.getsockname()
        return str(address[0]), int(address[1])

    @property
    def active_client_count(self) -> int:
        with self._clients_lock:
            return len(self._clients)

    def serve_forever(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen()
        listener.settimeout(1.0)
        self._listener = listener
        bound_host, bound_port = self.bound_address
        LOGGER.info("TCP 服务端已启动，监听 %s:%s", bound_host, bound_port)

        try:
            while not self._stop_event.is_set():
                try:
                    connection, address = listener.accept()
                except socket.timeout:
                    continue
                except OSError:
                    if self._stop_event.is_set():
                        break
                    raise

                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                with self._session_number_lock:
                    session_number = self._next_session_number
                    self._next_session_number += 1
                session = ClientSession(connection, address, session_number)
                thread = threading.Thread(
                    target=self._handle_client,
                    args=(session,),
                    name=f"client-{session_number}",
                )
                with self._thread_lock:
                    self._client_threads.add(thread)
                thread.start()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self._stop_event.set()

        listener = self._listener
        self._listener = None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass

        with self._clients_lock:
            sessions = list(self._clients)
        for session in sessions:
            session.close()

        with self._thread_lock:
            threads = list(self._client_threads)
        current_thread = threading.current_thread()
        for thread in threads:
            if thread is not current_thread:
                thread.join(timeout=2.0)
        LOGGER.info("TCP 服务端已停止")

    def _handle_client(self, session: ClientSession) -> None:
        with self._clients_lock:
            self._clients.add(session)
        LOGGER.info(
            "客户端已连接 session=%s address=%s:%s",
            session.session_number,
            session.address[0],
            session.address[1],
        )

        try:
            while not self._stop_event.is_set() and not session.is_closed:
                try:
                    payload = self._read_frame(session)
                except socket.timeout:
                    LOGGER.info("客户端帧读取超时 session=%s", session.session_number)
                    break
                except (ConnectionError, OSError, FrameError):
                    break

                if not self._process_payload(session, payload):
                    break
        except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
            pass
        except Exception:
            LOGGER.exception("客户端处理失败 session=%s", session.session_number)
        finally:
            with self._clients_lock:
                self._clients.discard(session)
            session.close()
            with self._thread_lock:
                self._client_threads.discard(threading.current_thread())
            LOGGER.info(
                "客户端已断开 session=%s client_id=%s",
                session.session_number,
                session.client_id,
            )

    def _read_frame(self, session: ClientSession) -> bytes:
        deadline = time.monotonic() + FRAME_TIMEOUT_SECONDS
        length_bytes = self._recv_exact(session, 4, deadline)
        if len(length_bytes) != 4:
            raise FrameError("连接在帧头处关闭")
        payload_length = struct.unpack(">I", length_bytes)[0]

        if payload_length == 0 or payload_length > MAX_FRAME_SIZE:
            try:
                self._send_error(
                    session,
                    request_id="",
                    code=1001,
                    message="帧长度非法",
                )
            except OSError:
                pass
            raise FrameError("帧长度非法")

        payload = self._recv_exact(session, payload_length, deadline)
        if len(payload) != payload_length:
            raise FrameError("连接在帧正文处关闭")
        return payload

    def _recv_exact(
        self,
        session: ClientSession,
        size: int,
        deadline: float,
    ) -> bytes:
        chunks = bytearray()
        while len(chunks) < size:
            if self._stop_event.is_set() or session.is_closed:
                raise ConnectionAbortedError("服务端正在停止")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise socket.timeout()
            session.connection.settimeout(min(remaining, 1.0))
            try:
                chunk = session.connection.recv(size - len(chunks))
            except socket.timeout:
                # 一帧还没到齐：只要未超过整帧 deadline 就继续等。
                # 不能把「1 秒 recv 超时」当成连接空闲直接断开，否则 C 每 5 秒
                # 一次的 PING 根本来不及发出，长连接会每秒被踢并重连。
                continue
            if not chunk:
                raise ConnectionResetError("客户端已断开")
            chunks.extend(chunk)
        return bytes(chunks)

    def _process_payload(self, session: ClientSession, payload: bytes) -> bool:
        try:
            message = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_error(
                session,
                request_id="",
                code=1001,
                message="JSON 解析失败",
            )
            return True

        try:
            self._validate_envelope(message)
        except ProtocolViolation as exc:
            self._send_error(
                session,
                request_id=exc.request_id,
                code=exc.code,
                message=exc.message,
            )
            return True

        message_type = message["type"]
        if message_type not in CONTROL_TYPES | BUSINESS_TYPES:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1002,
                message="未知的消息类型",
            )
            return True

        if message_type == "HELLO":
            return self._handle_hello(session, message)

        if not session.ready:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=3001,
                message="连接尚未完成 HELLO",
            )
            return True

        if message_type in {"PING", "RESYNC"}:
            if message["role"] != "gateway":
                self._send_error(
                    session,
                    request_id=message["req_id"],
                    code=1003,
                    message="控制消息的 role 必须为 gateway",
                )
                return True
            if message_type == "PING":
                self._handle_ping(session, message)
            else:
                self._handle_resync(session, message)
            return True

        if message["role"] != session.role:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="消息角色与 HELLO 登记的客户端角色不一致",
            )
            return True

        return self._handle_business_message(session, message)

    def _validate_envelope(self, message: Any) -> None:
        if not isinstance(message, dict):
            raise ProtocolViolation(1001, "JSON 顶层必须是对象")

        request_id = message.get("req_id")
        safe_request_id = request_id if isinstance(request_id, str) else ""

        required = {
            "ver": int,
            "type": str,
            "req_id": str,
            "ts": (int, float),
            "role": str,
            "data": dict,
        }
        for field_name, expected_type in required.items():
            if field_name not in message:
                raise ProtocolViolation(
                    1003,
                    f"缺少必填字段 {field_name}",
                    safe_request_id,
                )
            value = message[field_name]
            if not isinstance(value, expected_type):
                raise ProtocolViolation(
                    1003,
                    f"字段 {field_name} 类型错误",
                    safe_request_id,
                )

        if isinstance(message["ver"], bool) or message["ver"] != 1:
            raise ProtocolViolation(
                1004,
                "不支持的协议版本",
                safe_request_id,
            )
        if isinstance(message["ts"], bool):
            raise ProtocolViolation(1003, "ts 必须为数字", safe_request_id)
        if not message["req_id"]:
            raise ProtocolViolation(1003, "req_id 不能为空", safe_request_id)

    def _handle_hello(self, session: ClientSession, message: dict[str, Any]) -> bool:
        if message["role"] != "gateway":
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="HELLO 的 role 必须为 gateway",
            )
            return True

        data = message["data"]
        role = data.get("role")
        room = data.get("room", "")
        client_id = data.get("client_id")
        if role not in SUPPORTED_ROLES:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="HELLO 中的 role 非法",
            )
            return True
        if not isinstance(room, str):
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="HELLO 中的 room 必须为字符串",
            )
            return True
        if role == "doctor" and not room:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="doctor 连接必须携带 room",
            )
            return True
        if not isinstance(client_id, str) or not client_id:
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="client_id 必须为非空字符串",
            )
            return True

        if session.ready:
            same_client = (
                session.role == role
                and session.room == room
                and session.client_id == client_id
            )
            if not same_client:
                self._send_error(
                    session,
                    request_id=message["req_id"],
                    code=1003,
                    message="连接已经完成 HELLO",
                )
                return True
        else:
            session.role = role
            session.room = room
            session.client_id = client_id
            session.ready = True

        seq = self.queue.current_seq
        server_time = time.time()
        self._send_message(
            session,
            self._make_message(
                "HELLO_ACK",
                request_id=message["req_id"],
                seq=seq,
                code=0,
                message="OK",
                data={
                    "code": 0,
                    "msg": "OK",
                    "seq": seq,
                    "server_time": server_time,
                },
            ),
        )
        return True

    def _handle_ping(
        self,
        session: ClientSession,
        message: dict[str, Any],
    ) -> None:
        ping_ts = message["data"].get("ts")
        if isinstance(ping_ts, bool) or not isinstance(ping_ts, (int, float)):
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="PING data.ts 必须为数字",
            )
            return

        seq = self.queue.current_seq
        self._send_message(
            session,
            self._make_message(
                "PONG",
                request_id=message["req_id"],
                seq=seq,
                data={"ts": ping_ts, "seq": seq},
            ),
        )

    def _handle_resync(
        self,
        session: ClientSession,
        message: dict[str, Any],
    ) -> None:
        last_seq = message["data"].get("last_seq")
        if (
            isinstance(last_seq, bool)
            or not isinstance(last_seq, int)
            or last_seq < 0
        ):
            self._send_error(
                session,
                request_id=message["req_id"],
                code=1003,
                message="RESYNC data.last_seq 必须为非负整数",
            )
            return

        snapshot = self.queue.snapshot()
        if last_seq < snapshot["seq"]:
            self._send_message(
                session,
                self._make_message(
                    "SNAPSHOT",
                    request_id=message["req_id"],
                    seq=snapshot["seq"],
                    code=0,
                    message="OK",
                    data=snapshot,
                ),
            )
            return

        self._send_message(
            session,
            self._make_message(
                "ACK",
                request_id=message["req_id"],
                seq=snapshot["seq"],
                code=0,
                message="OK",
                data={},
            ),
        )

    def _handle_business_message(
        self,
        session: ClientSession,
        message: dict[str, Any],
    ) -> bool:
        assert session.client_id is not None
        result = self.queue.execute(
            client_id=session.client_id,
            request_type=message["type"],
            role=message["role"],
            request_id=message["req_id"],
            data=message["data"],
        )

        send_failed = False
        try:
            self._send_operation_result(session, message["req_id"], result)
        except OSError:
            send_failed = True

        if result.changed and result.snapshot is not None:
            self._broadcast_state(result.snapshot)

        if send_failed:
            session.close()
            return False
        return True

    def _send_operation_result(
        self,
        session: ClientSession,
        request_id: str,
        result: OperationResult,
    ) -> None:
        if result.message_type == "SNAPSHOT":
            # 顶层与 data 内同时给出 code/msg/seq（取值一致），
            # 兼容 PROTOCOL.md 第 2 节信封表与第 3.2 节消息表两种字段位置约定。
            data = dict(result.data)
            data.update({"code": result.code, "msg": result.message})
            self._send_message(
                session,
                self._make_message(
                    "SNAPSHOT",
                    request_id=request_id,
                    seq=result.seq,
                    code=result.code,
                    message=result.message,
                    data=data,
                ),
            )
            return

        data = dict(result.data) if result.message_type == "ACK" else {}
        data.update({"code": result.code, "msg": result.message, "seq": result.seq})
        if result.message_type == "ERROR":
            data["req_id"] = request_id
        self._send_message(
            session,
            self._make_message(
                result.message_type,
                request_id=request_id,
                seq=result.seq,
                code=result.code,
                message=result.message,
                data=data,
            ),
        )

    def _broadcast_state(self, snapshot: dict[str, Any]) -> None:
        frame = self._encode_frame(
            self._make_message(
                "STATE_UPDATE",
                # 广播不属于任何一次请求，不带发起方 req_id，
                # 避免所有页面的消息日志里出现同一个请求编号。
                request_id="",
                seq=snapshot["seq"],
                data=snapshot,
            )
        )
        with self._clients_lock:
            recipients = [client for client in self._clients if client.ready]

        failed_clients: list[ClientSession] = []
        for client in recipients:
            try:
                client.send_frame(frame)
            except OSError:
                failed_clients.append(client)
        for client in failed_clients:
            client.close()

    def _send_error(
        self,
        session: ClientSession,
        *,
        request_id: str,
        code: int,
        message: str,
    ) -> None:
        self._send_message(
            session,
            self._make_message(
                "ERROR",
                request_id=request_id,
                seq=self.queue.current_seq,
                code=code,
                message=message,
                data={"code": code, "msg": message, "req_id": request_id},
            ),
        )

    def _send_message(
        self,
        session: ClientSession,
        message: dict[str, Any],
    ) -> None:
        session.send_frame(self._encode_frame(message))

    def _make_message(
        self,
        message_type: str,
        *,
        request_id: str,
        data: dict[str, Any],
        seq: int | None = None,
        code: int | None = None,
        message: str | None = None,
    ) -> dict[str, Any]:
        envelope: dict[str, Any] = {
            "ver": 1,
            "type": message_type,
            "req_id": request_id,
            "ts": time.time(),
            "role": "server",
            "data": data,
        }
        if seq is not None:
            envelope["seq"] = seq
        if code is not None:
            envelope["code"] = code
        if message is not None:
            envelope["msg"] = message
        return envelope

    def _encode_frame(self, message: dict[str, Any]) -> bytes:
        payload = json.dumps(
            message,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if not payload or len(payload) > MAX_FRAME_SIZE:
            raise ValueError("响应帧长度超过协议上限")
        return struct.pack(">I", len(payload)) + payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="医院候诊系统成员 A 服务端")
    parser.add_argument("--host", default=HOST, help="监听地址，默认 127.0.0.1")
    parser.add_argument("--port", type=int, default=PORT, help="监听端口，默认 9000")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    server = QueueTCPServer(args.host, args.port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        LOGGER.info("收到停止信号")
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
