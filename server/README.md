# 成员 A：TCP 后端服务端

该目录实现医院候诊系统成员 A 的功能，包括多客户端 TCP 连接、候诊队列、六个业务操作、状态广播、请求去重和断线恢复所需的快照接口。

## 启动

在项目根目录执行：

```powershell
python -m server.server
```

也可以直接运行：

```powershell
python server/server.py
```

默认监听 `127.0.0.1:9000`。临时换端口可以用：

```powershell
python -m server.server --port 19000
```

服务端只使用 Python 3.10+ 标准库，不需要安装第三方依赖。

## 文件

- `server.py` 负责监听、TCP 拆包粘包、HELLO、心跳、请求处理、状态广播和退出清理。
- `queue.py` 负责票号分配、队列状态机、`seq`、统计快照和按客户端隔离的 `req_id` 去重。

## 已实现的消息

业务请求支持 `REGISTER`、`QUERY`、`CALL_NEXT`、`RECALL`、`SKIP`、`FINISH`。

连接与恢复消息支持 `HELLO`、`PING`、`RESYNC`。

服务端返回 `HELLO_ACK`、`ACK`、`SNAPSHOT`、`STATE_UPDATE`、`PONG` 和 `ERROR`。

## 状态规则

- 票号从 `A001` 开始，由服务端递增分配且不复用。
- `REGISTER`、成功的 `CALL_NEXT`、`RECALL`、`SKIP`、`FINISH` 会令 `seq` 加一。
- `QUERY`、`PING`、`RESYNC` 和错误请求不会改变 `seq`。
- 正在就诊票**按诊室（`room`）分组**：每个 room 同一时刻至多一个，不同 room 可同时各有一个。`SNAPSHOT` / `STATE_UPDATE` 的 `rooms` 是 `room → {ticket_no}` 字典；`current` 仍为单对象，表示最近一次叫号的票（兼容前端校验）。
- 同一 room 再次 `CALL_NEXT` 会回 `ERROR 2003`「该诊室已有患者正在就诊」；须先用 `FINISH` / `SKIP` 结束该诊室当前票。
- `stats.total` 等于所有已发票数，`waiting`、`done`、`skipped` 分别按票状态统计。
- 相同 `client_id + req_id` 在 60 秒内重复提交时返回第一次结果，不重复生成票或修改状态。

## 自测

服务端实现的是普通 TCP，不是 WebSocket。测试时先发送 4 字节大端长度前缀，再发送 UTF-8 JSON。

最简单的启动验证是先运行服务端，再打开另一个终端执行：

```powershell
Test-NetConnection 127.0.0.1 -Port 9000
```

成员 C 联调前应重点验证半帧、粘包、超长帧、重复 `req_id`、两个连接同时取号以及 `RESYNC` 全量恢复。

多诊室场景可跑 `python -m unittest server.test_queue -v`（纯内存，不联网）：三个 room 依次叫号、`rooms` 汇总三条、`seq` 连续；同一 room 重复叫号被 `2003` 拒绝；`FINISH` 一个 room 的票不影响其他 room。
