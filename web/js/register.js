"use strict";
(() => {
  const dept = document.getElementById("dept");
  const name = document.getElementById("patient-name");
  const submit = document.querySelector("#register-form button[type=submit]");
  const client = ClinicConnect(new ClinicClient({ role: "register" }));
  let state = null, myTicket = null, busy = false;
  const notice = message => ClinicUI.setText("register-notice", message);
  function render() {
    const supported = dept.value === "A";
    const label = dept.selectedOptions[0].textContent;
    ClinicUI.setText("ticket-dept", myTicket ? "普通内科" : label);
    ClinicUI.setText("queue-dept", label);
    ClinicUI.setText("waiting-count", supported && state ? state.waiting.length : "—");
    ClinicUI.renderQueue("register-queue", supported && state ? state.waiting : [],
      !supported ? "该科室尚未开通在线挂号" : state ? "暂无候诊" : "等待服务端队列");
    const index = state?.waiting.findIndex(item => item.ticket_no === myTicket) ?? -1;
    ClinicUI.setText("ahead-count", supported && index >= 0 ? index : "—");
    submit.disabled = busy || !client.ready || client.uncertain || !supported || client.demo;
    dept.disabled = busy; name.disabled = busy;
  }
  function acceptTicket(message) {
    if (typeof message.data.ticket_no !== "string") {
      client.uncertain = true;
      client.uncertainId = message.req_id;
      notice("收到成功确认，但缺少票号，请核对服务端结果后再操作。"); return;
    }
    myTicket = message.data.ticket_no;
    ClinicUI.setText("my-ticket", myTicket);
    document.getElementById("my-ticket").classList.remove("ticket-placeholder");
    ClinicUI.setText("ticket-title", "你的候诊号码");
    ClinicUI.setText("ticket-status", "挂号成功");
    ClinicUI.setText("ticket-help", "请关注普通内科候诊叫号信息。");
    notice("挂号成功，号码为 " + myTicket + "。");
    render();
    if (!state?.waiting.some(item => item.ticket_no === myTicket) && Number.isInteger(message.data.pos)) {
      ClinicUI.setText("ahead-count", "以最新队列为准");
    }
  }
  client.on("state", event => { state = event.state; render(); });
  client.on("status", info => {
    render();
    if (!client.ready) notice(info.detail || "服务尚未就绪，请稍候。");
    else if (client.uncertain) notice("上次挂号结果待确认，请勿再次提交。");
    else if (!myTicket) notice("请选择科室并填写姓名。");
  });
  client.on("lateResult", message => {
    if (message.type === "ACK") acceptTicket(message);
  });
  dept.addEventListener("change", () => {
    render();
    notice(dept.value === "A" ? "请选择科室并填写姓名。" : "该科室暂未开通在线挂号，请咨询挂号窗口。");
  });
  document.getElementById("register-form").addEventListener("submit", async event => {
    event.preventDefault();
    if (submit.disabled || !name.value.trim()) return;
    busy = true; render(); notice("正在挂号，请勿重复提交……");
    try {
      const message = await client.request("REGISTER", { dept: "A", name: name.value.trim() });
      acceptTicket(message);
      client.request("QUERY", {}, { control: true }).catch(() => {});
    } catch (error) { notice(error.message); }
    finally { busy = false; render(); }
  });
  render(); client.start();
})();
