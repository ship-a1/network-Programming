"use strict";
(() => {
  const client = ClinicConnect(new ClinicClient({ role: "display" }));
  let lastCall = null, emphasisTimer;
  function renderState(state, type) {
    const current = state.current;
    ClinicUI.setText("display-dept", "普通内科");
    ClinicUI.setText("display-dept-detail", "普通内科门诊");
    // 协议没有医生字段，不用虚构身份冒充服务端结果。
    ClinicUI.setText("display-doctor", current ? "以诊室标牌为准" : "—");
    ClinicUI.setText("display-ticket", current?.ticket_no || "尚未叫号");
    ClinicUI.setText("display-room", current ? current.room + " 号诊室" : "—");
    document.querySelector(".room-block").hidden = !current;
    ClinicUI.setText("display-count", state.waiting.length + " 人等候");
    ClinicUI.renderQueue("display-queue", state.waiting);
    ClinicUI.setText("last-updated", type === "LOCAL_DEMO" ? "本地预览" : ClinicUI.time(state.ts_server));
    const callKey = current ? [current.ticket_no, current.room, current.called_ts].join(":") : null;
    const panel = document.querySelector(".display-current");
    if (callKey !== lastCall) {
      panel.classList.remove("call-emphasis"); clearTimeout(emphasisTimer);
      if (callKey) {
        void panel.offsetWidth; panel.classList.add("call-emphasis");
        emphasisTimer = setTimeout(() => panel.classList.remove("call-emphasis"), 6500);
      }
    }
    lastCall = callKey;
  }
  client.on("state", event => renderState(event.state, event.type));
  renderState({ current: null, waiting: [] });
  ClinicUI.renderQueue("display-queue", [], "等待服务端队列");
  client.start();
})();