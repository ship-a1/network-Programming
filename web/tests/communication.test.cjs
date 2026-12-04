"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const { webcrypto } = require("node:crypto");
const root = path.join(__dirname, "..");
function harness(role = "register", options = {}) {
  const timers = new Map(); let timerId = 0;
  class Socket {
    static all = [];
    constructor(url) { this.url = String(url); this.readyState = 0; this.events = {}; this.sent = []; Socket.all.push(this); }
    addEventListener(name, fn) { this.events[name] = fn; }
    send(raw) { assert.equal(this.readyState, 1); this.sent.push(JSON.parse(raw)); }
    open() { this.readyState = 1; this.events.open?.(); }
    close() { this.readyState = 3; this.events.close?.(); }
    push(value) { this.events.message?.({ data: typeof value === "string" ? value : JSON.stringify(value) }); }
  }
  const context = vm.createContext({
    window: { addEventListener() {} }, document: { getElementById() { return null; } },
    location: { href: "http://example.test:8080/register.html", protocol: "http:", search: "" },
    URL, URLSearchParams, crypto: webcrypto, WebSocket: Socket,
    setTimeout(fn, ms) { const id = ++timerId; timers.set(id, { fn, ms }); return id; },
    clearTimeout(id) { timers.delete(id); },
    setInterval(fn, ms) { const id = ++timerId; timers.set(id, { fn, ms, interval: true }); return id; },
    clearInterval(id) { timers.delete(id); }
  });
  vm.runInContext(fs.readFileSync(path.join(root, "js/common.js"), "utf8"), context);
  const client = new context.window.ClinicClient({ role, room: "3", demo: false, ...options });
  const state = (seq, type = "SNAPSHOT", data = {}) => ({
    ver: 1, type, req_id: "", role: "server", seq, code: 0,
    data: { current: null, waiting: [], ...data }
  });
  const ack = (id, data = {}, extra = {}) => ({ ver: 1, type: "ACK", req_id: id, code: 0, seq: 1, data, ...extra });
  return { client, context, Socket, timers, state, ack, connect() { client.start(); const socket = Socket.all.at(-1); socket.open(); return socket; } };
}
test("not-ready requests send nothing; URL and initial QUERY follow contract", async () => {
  const h = harness("doctor"); const ws = h.connect();
  assert.equal(new URL(ws.url).pathname, "/ws");
  assert.equal(new URL(ws.url).searchParams.get("room"), "3");
  assert.equal(new URL(ws.url).searchParams.get("role"), "doctor");
  assert.deepEqual(Object.keys(ws.sent[0]).sort(), ["data", "req_id", "role", "ts", "type", "ver"]);
  assert.equal(ws.sent[0].type, "QUERY");
  await assert.rejects(h.client.request("CALL_NEXT", { room: "3" }));
  assert.equal(ws.sent.length, 1);
});
test("initial seq=0 renders; duplicate and older states do not; ACK seq does not block state", async () => {
  const h = harness(); const ws = h.connect(); const seen = [];
  h.client.on("state", e => seen.push(e.state.seq));
  ws.push(h.state(0)); assert.equal(h.client.ready, true);
  const request = h.client.request("REGISTER", { dept: "A" }); const id = ws.sent.at(-1).req_id;
  ws.push(h.ack(id, { ticket_no: "A001", pos: 0 }, { seq: 1 })); await request;
  ws.push(h.state(1, "STATE_UPDATE")); ws.push(h.state(0)); ws.push(h.state(1));
  assert.deepEqual(seen, [0, 1]);
});
test("broadcast before ACK updates queue but does not confirm ticket request", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(0));
  let resolved = false;
  const p = h.client.request("REGISTER", { dept: "A" }).then(() => { resolved = true; });
  const id = ws.sent.at(-1).req_id;
  ws.push(h.state(1, "STATE_UPDATE")); await Promise.resolve(); assert.equal(resolved, false);
  ws.push(h.ack(id, { ticket_no: "A001" })); await p; assert.equal(resolved, true);
});
test("nested response fields accepted, conflicts and invalid messages ignored", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(0)); let warnings = 0;
  h.client.on("warning", () => warnings++);
  const p = h.client.request("REGISTER", { dept: "A" }); const id = ws.sent.at(-1).req_id;
  ws.push({ ver: 1, type: "ACK", data: { req_id: id, code: 0, ticket_no: "A001", seq: 1 } });
  assert.equal((await p).data.ticket_no, "A001");
  ws.push({ ...h.state(5), data: { current: null, waiting: [], seq: 4 } });
  ws.push("{invalid"); ws.push({ ...h.state(8), ver: 2 });
  ws.push(h.state(8, "STATE_UPDATE", { waiting: [null] }));
  assert.equal(warnings, 4); assert.equal(h.client.lastSeq, 0);
});
test("pending business request prevents another submit; IDs vary between tabs", async () => {
  const a = harness(), b = harness(); const wa = a.connect(), wb = b.connect();
  wa.push(a.state(0)); wb.push(b.state(0));
  const pa = a.client.request("REGISTER", { dept: "A" }), pb = b.client.request("REGISTER", { dept: "A" });
  const ia = wa.sent.at(-1).req_id, ib = wb.sent.at(-1).req_id;
  assert.match(ia, /^reg-\d+$/); assert.notEqual(ia, ib);
  await assert.rejects(a.client.request("REGISTER", { dept: "A" }));
  wa.push(a.ack(ia)); wb.push(b.ack(ib)); await Promise.all([pa, pb]);
});
test("timeout marks uncertain and never resends; late ACK clears uncertainty", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(0));
  const p = h.client.request("REGISTER", { dept: "A" }); const id = ws.sent.at(-1).req_id;
  const checked = assert.rejects(p);
  const entry = h.client.pending.get(id); h.timers.get(entry.timer).fn(); await checked;
  assert.equal(h.client.uncertain, true);
  await assert.rejects(h.client.request("REGISTER", { dept: "A" }));
  assert.equal(ws.sent.filter(m => m.type === "REGISTER").length, 1);
  let late; h.client.on("lateResult", e => { late = e; });
  ws.push(h.ack(id, { ticket_no: "A001" })); assert.equal(h.client.uncertain, false); assert.equal(late.data.ticket_no, "A001");
});
test("disconnect keeps queue, rejects operation, reconnects without replaying it", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(3));
  const p = h.client.request("REGISTER", { dept: "A" }); const checked = assert.rejects(p);
  ws.close(); await checked;
  assert.equal(h.client.state.seq, 3); assert.equal(h.client.ready, false); assert.equal(h.client.uncertain, true);
  h.timers.get(h.client.reconnectTimer).fn();
  const next = h.Socket.all.at(-1); next.open();
  assert.deepEqual(next.sent.map(m => m.type), ["QUERY"]);
  next.push(h.state(3)); assert.equal(h.client.ready, true); assert.equal(h.client.uncertain, true);
});
test("ERROR is associated with request and does not produce success", async () => {
  const h = harness("doctor"); const ws = h.connect(); ws.push(h.state(0));
  const p = h.client.request("CALL_NEXT", { room: "3" }); const id = ws.sent.at(-1).req_id;
  const checked = assert.rejects(p, error => error.code === 2001);
  ws.push({ ver: 1, type: "ERROR", req_id: id, code: 2001, msg: "empty queue", data: {} });
  await checked; assert.equal(h.client.pending.has(id), false);
});
test("display reports CLIENT_RENDER only after accepted STATE_UPDATE handler", () => {
  const h = harness("display"); const ws = h.connect(); let rendered = false;
  h.client.on("state", () => { rendered = true; });
  const send = ws.send.bind(ws);
  ws.send = raw => { const m = JSON.parse(raw); if (m.type === "CLIENT_RENDER") assert.equal(rendered, true); send(raw); };
  ws.push(h.state(0)); ws.push(h.state(1, "STATE_UPDATE")); ws.push(h.state(1, "STATE_UPDATE"));
  const reports = ws.sent.filter(m => m.type === "CLIENT_RENDER");
  assert.equal(reports.length, 1); assert.equal(reports[0].req_id, ""); assert.equal(reports[0].data.seq, 1);
});
test("multi-room snapshot accepted; current stays a single object", () => {
  const h = harness(); const ws = h.connect(); let warnings = 0;
  h.client.on("warning", () => warnings++);
  const rooms = { "1": { ticket_no: "A001" }, "2": { ticket_no: "A002" }, "3": { ticket_no: "A003" } };
  ws.push(h.state(6, "SNAPSHOT", {
    current: { ticket_no: "A003", room: "3", called_ts: 1 },
    waiting: [{ ticket_no: "A004" }], rooms
  }));
  assert.equal(warnings, 0);
  assert.equal(h.client.ready, true);
  assert.equal(h.client.lastSeq, 6);
  assert.deepEqual(Object.keys(h.client.state.rooms).sort(), ["1", "2", "3"]);
  for (const [room, ticket] of Object.entries(rooms)) {
    assert.equal(h.client.state.rooms[room].ticket_no, ticket.ticket_no);
  }
  assert.equal(h.client.state.current.room, "3");
});
test("read-only demo and file URL do not create sockets", async () => {
  const h = harness("display", { demo: true }); h.client.start();
  assert.equal(h.Socket.all.length, 0); assert.equal(h.client.ready, false); assert.equal(h.client.state.waiting.length, 8);
  const f = harness(); f.context.location.protocol = "file:"; f.client.start();
  assert.equal(f.Socket.all.length, 0); assert.equal(f.client.status, "unavailable");
});
test("unsupported department blocked and metric zeroes preserved", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(0));
  await assert.rejects(h.client.request("REGISTER", { dept: "B" }));
  assert.equal(ws.sent.filter(m => m.type === "REGISTER").length, 0);
  const n = harness("net"); const socket = n.connect(); let metrics;
  n.client.on("metrics", data => { metrics = data; });
  socket.push({ ver: 1, type: "METRICS", req_id: "", data: { active_ws: 0, tcp_ack_rate: 0 } });
  assert.equal(metrics.tcp_ack_rate, 0); assert.equal(n.client.ready, true);
});
test("all JS parses and HTML local resources exist", () => {
  for (const file of fs.readdirSync(path.join(root, "js"))) new vm.Script(fs.readFileSync(path.join(root, "js", file), "utf8"));
  for (const file of fs.readdirSync(root).filter(f => f.endsWith(".html"))) {
    const html = fs.readFileSync(path.join(root, file), "utf8");
    const ids = [...html.matchAll(/\bid="([^"]+)"/g)].map(m => m[1]); assert.equal(ids.length, new Set(ids).size, file);
    for (const m of html.matchAll(/(?:href|src)="([^"]+)"/g)) if (!m[1].startsWith("#")) assert(fs.existsSync(path.join(root, m[1])), file + ": " + m[1]);
  }
});
test("page scripts render received state, guard buttons, and accept only confirmed tickets", async () => {
  class Element {
    constructor() { this.textContent = ""; this.children = []; this.events = {}; this.dataset = {}; this.value = "3"; this.disabled = false; this.classList = { add() {}, remove() {} }; }
    append(...nodes) { this.children.push(...nodes); }
    prepend(...nodes) { this.children.unshift(...nodes); }
    replaceChildren() { this.children = []; }
    remove() {}
    setAttribute() {}
    addEventListener(type, fn) { this.events[type] = fn; }
  }
  for (const role of ["register", "doctor", "display", "net"]) {
    const h = harness(role);
    const html = fs.readFileSync(path.join(root, role + ".html"), "utf8");
    const nodes = Object.fromEntries([...html.matchAll(/\bid="([^"]+)"/g)].map(m => [m[1], new Element()]));
    const main = new Element(), submit = new Element(), panel = new Element(), roomBlock = new Element(), avatar = new Element();
    const buttons = [...html.matchAll(/data-operation="([^"]+)"/g)].map(m => { const e = new Element(); e.dataset.operation = m[1]; return e; });
    if (role === "register") { nodes.dept.value = "A"; nodes.dept.selectedOptions = [{ textContent: "Internal medicine" }]; nodes["patient-name"].value = "test"; }
    h.context.window.confirm = () => true;
    h.context.ClinicUI = h.context.window.ClinicUI;
    h.context.ClinicClient = h.context.window.ClinicClient;
    h.context.ClinicConnect = h.context.window.ClinicConnect;
    h.context.document = {
      getElementById(id) { assert(nodes[id], role + ": unknown node " + id); return nodes[id]; },
      createElement() { return new Element(); },
      querySelector(selector) {
        if (selector === "main") return main;
        if (selector === ".connection-banner") return null;
        if (selector === ".display-current") return panel;
        if (selector === ".room-block") return roomBlock;
        if (selector === ".avatar") return avatar;
        if (selector.includes("button[type=submit]")) return submit;
        throw Error("unexpected selector: " + selector);
      },
      querySelectorAll(selector) { return selector === "[data-operation]" ? buttons : []; }
    };
    vm.runInContext(fs.readFileSync(path.join(root, "js", role + ".js"), "utf8"), h.context);
    const ws = h.Socket.all.at(-1); ws.open();
    const queryId = ws.sent[0].req_id;
    ws.push({ ...h.state(0, "SNAPSHOT", {
      waiting: [{ ticket_no: "A004" }], current: { ticket_no: "A003", room: "3" },
      rooms: { "3": { ticket_no: "A003" } }, stats: { skipped: 0, done: 2 }
    }), req_id: queryId });
    if (role === "register") {
      assert.equal(submit.disabled, false);
      const initial = nodes["my-ticket"].textContent;
      const action = nodes["register-form"].events.submit({ preventDefault() {} });
      assert.equal(submit.disabled, true); assert.equal(nodes["my-ticket"].textContent, initial);
      const id = ws.sent.at(-1).req_id;
      ws.push(h.ack(id, { ticket_no: "A005", pos: 1 })); await action;
      assert.equal(nodes["my-ticket"].textContent, "A005");
      nodes.dept.value = "B"; nodes.dept.selectedOptions = [{ textContent: "Surgery" }]; nodes.dept.events.change();
      assert.equal(submit.disabled, true);
    }
    if (role === "doctor") {
      assert.equal(nodes["doctor-ticket"].textContent, "A003");
      assert.equal(nodes["summary-skipped"].textContent, "0"); assert.equal(buttons[0].disabled, false);
      // 多诊室：rooms 三条、current 指向 room=2 的 A002；room=3 的医生页必须仍取 A003
      ws.push(h.state(2, "STATE_UPDATE", {
        waiting: [], current: { ticket_no: "A002", room: "2" },
        rooms: { "1": { ticket_no: "A001" }, "2": { ticket_no: "A002" }, "3": { ticket_no: "A003" } },
        stats: { skipped: 0, done: 2 }
      }));
      assert.equal(nodes["doctor-ticket"].textContent, "A003");
      ws.close(); assert(buttons.every(b => b.disabled));
    }
    if (role === "display") {
      assert.equal(nodes["display-queue"].children.length, 1);
      ws.push(h.state(1, "STATE_UPDATE", { waiting: [], current: null }));
      assert.equal(roomBlock.hidden, true);
      assert.equal(ws.sent.at(-1).type, "CLIENT_RENDER");
    }
    if (role === "net") {
      ws.push({ ver: 1, type: "METRICS", req_id: "", data: { active_ws: 0, active_tcp: 0, tcp_ack_rate: 0, rtt_ms: { avg: 0, count: 1 }, msg_log: [] } });
      assert.equal(nodes["metric-rtt"].textContent, "0.0"); assert.equal(nodes["tcp-rate"].textContent, "0.0%");
      ws.close(); assert(nodes["network-notice"].textContent.length > 10);
    }
  }
});
test("ambiguous duplicate-request error remains locked until a definitive result", async () => {
  const h = harness(); const ws = h.connect(); ws.push(h.state(0));
  const p = h.client.request("REGISTER", { dept: "A" }); const id = ws.sent.at(-1).req_id;
  const checked = assert.rejects(p);
  ws.push({ ver: 1, type: "ERROR", req_id: id, code: 2004, msg: "duplicate", data: {} });
  await checked; assert.equal(h.client.uncertain, true);
  ws.push(h.ack(id, { ticket_no: "A001" })); assert.equal(h.client.uncertain, false);
});