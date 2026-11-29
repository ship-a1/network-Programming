# C 网关模块

## 环境

- Python 3.10+
- 仓库根目录安装依赖：`python -m pip install -r requirements.txt`

## 启动

在仓库根目录运行：

```powershell
python -m gateway.gateway --mock
```

Mock 模式不连接 A，供 B 独立联调。连接真实 A 时，先启动 A 的 `127.0.0.1:9000` 服务，再运行：

```powershell
python -m gateway.gateway
```

可选参数：`--host`（默认 `0.0.0.0`）和 `--port`（默认 `8080`）。浏览器访问 `http://localhost:8080/`，WebSocket 地址为 `ws://localhost:8080/ws?role=register`；医生页还要传 `room`，例如 `room=3`。

## C 侧功能

- `framing.py`：TCP 4 字节大端长度前缀与 JSON 帧读写。
- `gateway.py`：静态页面、WebSocket、TCP 转发、握手、状态广播、心跳、重试、重连与 `RESYNC`。
- `reconnect.py`：协议约定的 ACK 超时、心跳、握手超时和重连退避参数。
- `mock_state.py`：内存队列模拟，支持六项业务消息。
- `udp_probe.py`：接收本机 UDP 状态副本，统计发送/接收数、接收率和平均延迟。
- `metrics.py`：连接数、请求 RTT、大屏更新延迟、重连时间、ACK 成功率和最近 200 条消息日志。
- `GET /api/metrics` 返回完整指标；`net` 角色每秒收到 `METRICS`；根目录的 `metrics.json` 每秒更新并在正常关闭时落盘。

UDP 只复制 `STATE_UPDATE` 用于对照实验；关键操作仍通过 TCP。静态页面由 B 放入仓库根目录的 `web/`。目前工作区尚无该目录，因此页面文件须等 B 的内容接入后才能访问。

## 测试

```powershell
python -m unittest gateway.test_framing gateway.test_gateway gateway.test_metrics gateway.test_real_integration -v
```

真实 TCP 的握手、重连和重试需要 A 的服务端一起运行后进行端到端联调。
