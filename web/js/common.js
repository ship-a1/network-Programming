"use strict";
// UI 与通信都不推算业务队列；消息始终以服务端状态为准。
window.ClinicUI = Object.freeze({
  setText(id, value) {
    const element = document.getElementById(id);
    if (element) element.textContent = value == null ? "—" : String(value);
  },
  renderQueue(id, waiting, emptyText = "暂无候诊") {
    const list = document.getElementById(id);
    list.replaceChildren();
    if (!waiting.length) {
      const item = document.createElement("li");
      item.className = "empty-state"; item.textContent = emptyText;
      list.append(item); return;
    }
    waiting.forEach((ticket, index) => {
      const item = document.createElement("li");
      const order = document.createElement("span");
      order.className = "queue-order";
      order.textContent = String(index + 1).padStart(2, "0");
      const number = document.createElement("strong"); number.textContent = ticket.ticket_no;
      const label = document.createElement("span"); label.className = "queue-label"; label.textContent = "候诊中";
      item.append(order, number, label); list.append(item);
    });
  },
  time(ts) {
    return typeof ts === "number" && Number.isFinite(ts)
      ? new Date(ts * 1000).toLocaleTimeString("zh-CN", { timeZone: "Asia/Shanghai", hour12: false }) : "—";
  }
});

window.ClinicClient = class ClinicClient {
  constructor({ role, room = "", demo = new URLSearchParams(location.search).get("demo") === "1" }) {
    this.role = role; this.room = room; this.demo = demo;
    this.handlers = new Map(); this.pending = new Map();
    this.state = null; this.lastSeq = -1; this.status = "idle";
    this.ready = false; this.uncertain = false; this.stopped = false;
    this.attempt = 0; this.counter = 0n;
    const bytes = new Uint32Array(2); crypto.getRandomValues(bytes);
    // 保留 <role缩写>-<数字> 结构。随机页面前缀 + 自增后缀避免多标签页从 1 开始。
    this.seed = (BigInt(bytes[0]) << 32n | BigInt(bytes[1])) * 1000000n;
    this.prefix = { register: "reg", doctor: "doc", display: "dis", net: "net" }[role];
    if (!this.prefix) throw new Error("未知页面角色");
  }
  on(type, fn) {
    if (!this.handlers.has(type)) this.handlers.set(type, new Set());
    this.handlers.get(type).add(fn);
    return () => this.handlers.get(type).delete(fn);
  }
  emit(type, value) { for (const fn of this.handlers.get(type) || []) fn(value); }
  setStatus(status, detail = "") {
    this.status = status;
    if (status !== "ready" && status !== "mock") this.ready = false;
    this.emit("status", { status, detail, ready: this.ready, uncertain: this.uncertain });
  }
  envelope(type, data, reqId) {
    return { ver: 1, type, req_id: reqId, ts: Date.now() / 1000, role: this.role, data };
  }
  nextId() { return this.prefix + "-" + (this.seed + ++this.counter).toString(); }
  start() {
    this.stopped = false;
    if (this.demo) {
      this.setStatus("demo", "本地只读预览，不发送业务请求");
      const state = {
        seq: 1, current: { ticket_no: "A003", room: "3", called_ts: 1 },
        waiting: Array.from({ length: 8 }, (_, i) => ({ ticket_no: "A" + String(i + 4).padStart(3, "0"), dept: "A", state: "waiting" })),
        rooms: { "3": { ticket_no: "A003" } }, stats: { waiting: 8, skipped: 2, done: 16 }
      };
      this.state = state; this.lastSeq = 1;
      this.emit("state", { state, type: "LOCAL_DEMO" }); return;
    }
    if (!["http:", "https:"].includes(location.protocol)) {
      this.setStatus("unavailable");
      return;
    }
    this.connect();
  }
  connect() {
    if (this.stopped) return;
    this.setStatus(this.attempt ? "reconnecting" : "connecting");
    const url = new URL("/ws", location.href);
    url.protocol = location.protocol === "https:" ? "wss:" : "ws:";
    url.searchParams.set("role", this.role);
    if (this.role === "doctor") url.searchParams.set("room", this.room);
    const socket = new WebSocket(url);
    this.socket = socket;
    let bootstrap;
    const openTimeout = setTimeout(() => socket.close(), 10000);
    socket.addEventListener("open", () => {
      if (this.socket !== socket || this.stopped) return;
      clearTimeout(openTimeout);
      this.setStatus("syncing", "网关已连接，正在获取完整状态");
      const query = () => {
        if (this.socket === socket && !this.ready && socket.readyState === 1 &&
            ![...this.pending.values()].some(p => p.type === "QUERY")) {
          this.request("QUERY", {}, { control: true }).catch(() => {});
        }
      };
      query(); bootstrap = setInterval(query, 2000);
    });
    socket.addEventListener("message", event => {
      if (this.socket === socket && !this.stopped) this.receive(event.data);
    });
    socket.addEventListener("error", () => {
      if (this.socket === socket) this.emit("warning", "连接发生错误，等待关闭后重连");
    });
    socket.addEventListener("close", () => {
      clearTimeout(openTimeout); clearInterval(bootstrap);
      if (this.socket !== socket) return;
      this.cancelPending("连接中断，操作结果待确认");
      if (this.stopped) return;
      this.setStatus("disconnected", "连接中断，所显示状态可能已过期");
      const wait = Math.min(1000 * 2 ** this.attempt++, 8000);
      this.reconnectTimer = setTimeout(() => this.connect(), wait);
    });
  }
  request(type, data = {}, { control = false } = {}) {
    if (this.demo || !this.socket || this.socket.readyState !== 1 ||
        (!control && (!this.ready || this.uncertain))) {
      return Promise.reject(new Error(this.uncertain ? "上次操作结果待确认，请勿重复提交" : "服务尚未就绪"));
    }
    const allowed = this.role === "register" ? ["REGISTER"] :
      this.role === "doctor" ? ["CALL_NEXT", "RECALL", "SKIP", "FINISH"] : [];
    if (type !== "QUERY" && !allowed.includes(type)) return Promise.reject(new Error("当前角色不支持此操作"));
    if (type === "REGISTER" && data.dept !== "A") return Promise.reject(new Error("当前服务仅支持科室 A"));
    if (type !== "QUERY" && [...this.pending.values()].some(p => p.type !== "QUERY")) {
      return Promise.reject(new Error("正在处理上一项操作"));
    }
    const reqId = this.nextId();
    return new Promise((resolve, reject) => {
      const pending = { type, resolve, reject, timer: null };
      this.pending.set(reqId, pending);
      // C 负责 2s 超时重试，共三次；B 只在更长等待后提示，不重发业务。
      pending.timer = setTimeout(() => {
        this.pending.delete(reqId);
        if (type !== "QUERY") { this.uncertain = true; this.uncertainId = reqId; }
        reject(new Error(type === "QUERY" ? "获取状态超时" : "未收到确认，操作结果待确认，请勿重复提交"));
        this.emit("pending", this.pending.size);
        this.setStatus(this.status);
      }, 10000);
      try {
        this.socket.send(JSON.stringify(this.envelope(type, data, reqId)));
        this.emit("pending", this.pending.size);
      } catch (error) {
        clearTimeout(pending.timer); this.pending.delete(reqId); reject(error);
      }
    });
  }
  sendRender(seq) {
    if (this.role === "display" && !this.demo && this.socket?.readyState === 1) {
      try {
        this.socket.send(JSON.stringify(this.envelope("CLIENT_RENDER", { seq, rendered_ts: Date.now() / 1000 }, "")));
      } catch {
        this.emit("warning", "渲染上报失败，请检查连接");
      }
    }
  }
  receive(raw) {
    let message;
    try {
      message = JSON.parse(raw);
      if (!message || message.ver !== 1 || typeof message.type !== "string" ||
          !message.data || typeof message.data !== "object" || Array.isArray(message.data)) throw new Error();
    } catch {
      this.emit("warning", "收到无效或版本不兼容的消息，已忽略"); return;
    }
    // 协议表和示例的字段位置有差异。两处兼容，但冲突时拒绝。
    for (const key of ["seq", "code", "msg", "req_id"]) {
      if (message[key] != null && message.data[key] != null && message[key] !== message.data[key]) {
        this.emit("warning", "响应字段冲突：" + key); return;
      }
      message[key] ??= message.data[key];
    }
    const { type, data, req_id: reqId } = message;
    if (type === "ERROR" || (["ACK", "SNAPSHOT"].includes(type) && message.code !== 0)) {
      const error = new Error("[" + (message.code ?? "未知") + "] " + (message.msg || "操作失败"));
      error.code = message.code;
      if (message.code === 2004 && this.pending.get(reqId)?.type !== "QUERY") {
        this.uncertain = true; this.uncertainId = reqId;
        error.message += "；未收到原操作结果，请勿重复提交";
      }
      this.settle(reqId, error);
      if (message.code === 3001) this.setStatus("syncing", "后端连接尚未就绪，正在等待重新同步");
      this.emit("serverError", error);
      return;
    }
    if (["SNAPSHOT", "STATE_UPDATE", "MOCK_STATE"].includes(type)) {
      const seq = message.seq;
      if (!Number.isSafeInteger(seq) || seq < 0 || !Array.isArray(data.waiting) ||
          !Object.hasOwn(data, "current") ||
          !(data.current === null || (typeof data.current === "object" &&
            typeof data.current.ticket_no === "string" && typeof data.current.room === "string")) ||
          !data.waiting.every(item => item && typeof item.ticket_no === "string")) {
        this.emit("warning", "状态消息缺少完整队列或有效版本，已忽略"); return;
      }
      if (seq < this.lastSeq) return;
      if (seq > this.lastSeq) {
        // 全量替换。缺失字段不沿用旧值，避免跨版本拼接。
        this.state = { ...data, seq }; this.lastSeq = seq;
        this.emit("state", { state: this.state, type });
        if (type === "STATE_UPDATE") this.sendRender(seq);
      }
      this.ready = true; this.attempt = 0;
      this.setStatus(type === "MOCK_STATE" ? "mock" : "ready");
      if (type === "SNAPSHOT") this.settle(reqId, null, message);
    } else if (type === "ACK") {
      this.settle(reqId, null, message);
    } else if (type === "METRICS") {
      if (this.role === "net") {
        this.ready = true; this.attempt = 0; this.setStatus("ready");
        this.emit("metrics", data);
      }
    }
  }
  settle(reqId, error, message) {
    if (this.uncertainId === reqId && error?.code !== 2004) {
      this.uncertain = false; this.uncertainId = null;
      if (!error) this.emit("lateResult", message);
      this.setStatus(this.status);
    }
    const pending = this.pending.get(reqId);
    if (!pending) return;
    if (!error && pending.type !== "QUERY" && message.type !== "ACK") {
      this.emit("warning", "业务请求未收到 ACK，继续等待确认"); return;
    }
    this.pending.delete(reqId); clearTimeout(pending.timer);
    if (pending.type === "QUERY" && !error && message.type !== "SNAPSHOT") {
      pending.reject(new Error("QUERY 未返回完整快照"));
    } else if (error) pending.reject(error); else pending.resolve(message);
    this.emit("pending", this.pending.size);
  }
  cancelPending(reason) {
    for (const [id, pending] of this.pending) {
      clearTimeout(pending.timer);
      if (pending.type !== "QUERY") { this.uncertain = true; this.uncertainId = id; }
      pending.reject(new Error(reason));
    }
    this.pending.clear(); this.emit("pending", 0);
  }
  stop() {
    this.stopped = true; clearTimeout(this.reconnectTimer);
    this.cancelPending("连接已停止，操作结果待确认");
    this.socket?.close(); this.setStatus("disconnected");
  }
};

window.ClinicConnect = function(client) {
  document.querySelector(".connection-banner")?.remove();
  window.ClinicActiveClient = client;
  const bar = document.createElement("div"); bar.className = "notice connection-banner";
  bar.setAttribute("role", "status");
  const text = document.createElement("span");
  const refresh = document.createElement("button"); refresh.className = "button secondary";
  refresh.type = "button"; refresh.textContent = "重新获取状态";
  bar.append(text, refresh);
  document.querySelector("main").prepend(bar);
  const labels = { idle: "尚未连接", connecting: "正在连接服务", reconnecting: "正在重连",
    syncing: "正在同步队列", ready: "已连接", mock: "网关模拟模式", demo: "本地只读预览",
    disconnected: "连接中断，数据可能已过期", unavailable: "服务未连接" };
  client.on("status", info => {
    bar.hidden = info.status === "unavailable";
    const label = labels[info.status];
    const detail = info.uncertain ? "上次操作结果待确认，禁止重复提交。" : info.detail;
    text.textContent = label + (detail ? " · " + detail : "");
    document.querySelectorAll(".connection, .display-bottom > span:first-child").forEach(el => {
      el.textContent = label;
    });
    refresh.disabled = client.demo || client.socket?.readyState !== 1;
  });
  client.on("warning", message => { text.textContent = message; });
  refresh.addEventListener("click", async () => {
    refresh.disabled = true;
    try { await client.request("QUERY", {}, { control: true }); }
    catch (error) { text.textContent = error.message; }
    finally { refresh.disabled = client.socket?.readyState !== 1; }
  });
  if (!window.ClinicLifecycleBound) {
    window.ClinicLifecycleBound = true;
    window.addEventListener("pagehide", () => window.ClinicActiveClient?.stop());
    window.addEventListener("pageshow", event => {
      if (event.persisted) window.ClinicActiveClient?.start();
    });
  }
  return client;
};
// 首页时钟：使用北京时间；其他页面没有这些节点，不启动定时器。
(() => {
  const clock = document.getElementById("home-time");
  const date = document.getElementById("home-date");
  if (!clock || !date) return;
  const timeFormat = new Intl.DateTimeFormat("zh-CN", {
    timeZone: "Asia/Shanghai", hour: "2-digit", minute: "2-digit",
    second: "2-digit", hourCycle: "h23"
  });
  const dateFormat = new Intl.DateTimeFormat("zh-CN", {
    timeZone: "Asia/Shanghai", year: "numeric", month: "long",
    day: "numeric", weekday: "long"
  });
  function updateClock() {
    const now = new Date();
    clock.textContent = timeFormat.format(now);
    clock.dateTime = now.toISOString();
    date.textContent = dateFormat.format(now).replace(/(日)(星期)/, "$1 $2");
  }
  updateClock();
  setInterval(updateClock, 1000);
})();
