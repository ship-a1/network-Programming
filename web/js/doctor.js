"use strict";
(() => {
  const room = document.getElementById("room");
  const doctors = { "1": "李医生", "2": "王医生", "3": "陈医生" }; // 本地诊室标牌，不是服务端身份认证。
  let client, state = null, busy = false, currentTicket = null;
  const notice = message => ClinicUI.setText("doctor-notice", message);
  function render() {
    const current = state?.current;
    currentTicket = state?.rooms
      ? state.rooms[room.value]?.ticket_no
      : String(current?.room) === room.value ? current.ticket_no : null;
    ClinicUI.setText("selected-room", room.value + " 号诊室 · 当前号码");
    ClinicUI.setText("doctor-name", doctors[room.value]);
    ClinicUI.setText("doctor-location", "普通内科 · " + room.value + " 号诊室");
    document.querySelector(".avatar").textContent = doctors[room.value].slice(0, 1);
    ClinicUI.setText("doctor-ticket", currentTicket || "—");
    ClinicUI.setText("doctor-state", state ? currentTicket ? "正在叫号" : "尚未叫号" : "等待队列同步");
    ClinicUI.setText("doctor-count", state ? state.waiting.length + " 人候诊" : "等待同步");
    ClinicUI.setText("summary-waiting", state ? state.waiting.length : "—");
    ClinicUI.setText("summary-skipped", state?.stats?.skipped);
    ClinicUI.setText("summary-done", state?.stats?.done);
    ClinicUI.renderQueue("doctor-queue", state?.waiting || [], state ? "暂无候诊" : "等待服务端队列");
    room.disabled = busy || !!client?.uncertain;
    document.querySelectorAll("[data-operation]").forEach(button => {
      button.disabled = busy || !client?.ready || client.uncertain || client.demo ||
        (button.dataset.operation === "叫号" ? !state?.waiting.length : !currentTicket);
    });
  }
  function connectRoom() {
    client?.stop(); state = null;
    client = ClinicConnect(new ClinicClient({ role: "doctor", room: room.value }));
    client.on("state", event => { state = event.state; render(); });
    client.on("status", info => { render(); if (!client.ready || client.uncertain) notice(info.uncertain ? "上次操作结果待确认，请勿重复提交。" : info.detail || "等待服务就绪。"); });
    client.on("lateResult", () => { notice("已收到上次操作的确认，请核对当前状态。"); });
    render(); client.start();
  }
  room.addEventListener("change", connectRoom);
  const types = { "叫号": "CALL_NEXT", "重叫": "RECALL", "过号": "SKIP", "完成": "FINISH" };
  document.querySelectorAll("[data-operation]").forEach(button => {
    button.addEventListener("click", async () => {
      if (button.disabled) return;
      const operation = button.dataset.operation;
      if (operation === "过号" && !window.confirm("确认将 " + room.value + " 号诊室的 " + currentTicket + " 标记为过号？")) return;
      const data = operation === "叫号" ? { room: room.value } : { ticket_no: currentTicket };
      busy = true; render(); notice("正在处理" + operation + "，请勿重复提交……");
      try {
        const message = await client.request(types[operation], data);
        notice(operation + "成功" + (message.data.ticket_no ? "：" + message.data.ticket_no : "") + "。");
        await client.request("QUERY", {}, { control: true });
      } catch (error) { notice(error.message); }
      finally { busy = false; render(); }
    });
  });
  connectRoom();
})();
