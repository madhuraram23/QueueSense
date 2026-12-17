/** QueueSense Admin Dashboard logic with 5-second live polling. */

const adminState = {
  admin: null,
  queues: [],
  report: null,
  reportDate: new Date().toISOString().slice(0, 10),
  pollTimer: null,
  eventSource: null,
  refreshing: false,
  pendingRefresh: false,
  lastRefreshAt: 0,
  pollCount: 0,
};

const adminEls = {
  loginCard: document.getElementById("admin-login-card"),
  loginForm: document.getElementById("admin-login-form"),
  username: document.getElementById("admin-username"),
  password: document.getElementById("admin-password"),
  loginBtn: document.getElementById("admin-login-btn"),
  dashboard: document.getElementById("admin-dashboard"),
  badge: document.getElementById("admin-badge"),
  refreshBtn: document.getElementById("admin-refresh-btn"),
  logoutBtn: document.getElementById("admin-logout-btn"),
  queuesGrid: document.getElementById("queues-grid"),
  reportDate: document.getElementById("report-date"),
  reportSummary: document.getElementById("report-summary"),
  reportTbody: document.getElementById("report-tbody"),
  lastUpdated: document.getElementById("admin-last-updated"),
};

function renderAdminShell() {
  const loggedIn = Boolean(adminState.admin);
  adminEls.loginCard.classList.toggle("hidden", loggedIn);
  adminEls.dashboard.classList.toggle("hidden", !loggedIn);
  adminEls.refreshBtn.classList.toggle("hidden", !loggedIn);
  adminEls.logoutBtn.classList.toggle("hidden", !loggedIn);
  adminEls.badge.classList.toggle("hidden", !loggedIn);

  if (loggedIn) {
    adminEls.badge.textContent = `Signed in as ${adminState.admin.username}`;
  } else {
    adminEls.badge.textContent = "";
  }
}

async function handleAdminLogin(event) {
  event.preventDefault();
  showBanner("admin-alert", "");
  const username = adminEls.username.value.trim();
  const password = adminEls.password.value;

  if (!username || !password) {
    showBanner("admin-alert", "Username and password are required.", "error");
    return;
  }

  adminEls.loginBtn.disabled = true;
  try {
    const res = await apiFetch(
      "/api/login",
      { method: "POST", body: JSON.stringify({ role: "admin", username, password }) },
      "admin"
    );
    setStoredAuthToken("admin", res.token);
    adminState.admin = res.admin;
    adminEls.loginForm.reset();
    renderAdminShell();
    await refreshDashboard();
    startAdminPolling();
    showBanner("admin-alert", "Signed in to QueueSense Admin.", "success");
  } catch (err) {
    showBanner("admin-alert", err.message, "error");
  } finally {
    adminEls.loginBtn.disabled = false;
  }
}

async function handleAdminLogout() {
  stopAdminPolling();
  try {
    await apiFetch("/api/logout", { method: "POST" }, "admin");
  } catch {
    // ignore
  }
  setStoredAuthToken("admin", "");
  adminState.admin = null;
  renderAdminShell();
  showBanner("admin-alert", "Signed out.", "success");
}

function renderQueues() {
  if (!adminState.queues.length) {
    adminEls.queuesGrid.innerHTML = `<p class="muted">No service queues found.</p>`;
    return;
  }

  adminEls.queuesGrid.innerHTML = adminState.queues
    .map((q) => {
      const isPaused = q.status !== "active";
      const serving = q.serving_token;
      const servingHtml = serving
        ? `
          <div class="serving-banner">
            <div>
              <div class="muted" style="font-size: 0.78rem; font-weight: 700;">NOW SERVING</div>
              <strong style="font-size: 1.25rem;">#${serving.token_no}</strong>
              <span style="margin-left: 0.4rem;">${escapeHtml(serving.user_name)} (${escapeHtml(serving.user_contact)})</span>
            </div>
            <div class="controls-row">
              <button class="btn btn-success btn-sm" type="button" data-token-action="complete" data-token-id="${serving.id}">Complete</button>
              <button class="btn btn-warning btn-sm" type="button" data-token-action="skip" data-token-id="${serving.id}">Skip</button>
            </div>
          </div>
        `
        : `
          <div class="serving-banner" style="background: #fff; border-color: var(--border);">
            <span class="muted">No token currently serving.</span>
          </div>
        `;

      const waitingHtml = q.waiting_tokens.length
        ? `<ul class="queue-list">
            ${q.waiting_tokens
              .map(
                (t) => `
                <li class="queue-item">
                  <span>
                    <strong>#${t.token_no}</strong> · ${escapeHtml(t.user_name)}
                    <span class="muted">(${escapeHtml(t.user_contact)})</span>
                  </span>
                  <span class="controls-row">
                    <button class="btn btn-secondary btn-sm" type="button" data-token-action="complete" data-token-id="${t.id}">Complete</button>
                    <button class="btn btn-outline-danger btn-sm" type="button" data-token-action="skip" data-token-id="${t.id}">Skip</button>
                  </span>
                </li>
              `
              )
              .join("")}
          </ul>`
        : `<p class="muted" style="margin: 0;">Waiting queue is empty.</p>`;

      return `
        <div class="service-card">
          <div class="card-header" style="margin-bottom: 0.25rem;">
            <div>
              <strong style="font-size: 1.05rem;">${escapeHtml(q.name)}</strong>
              <span class="muted" style="margin-left: 0.4rem;">(${q.waiting_count} waiting)</span>
            </div>
            <span class="badge badge-${escapeHtml(q.status)}">${escapeHtml(q.status)}</span>
          </div>

          ${servingHtml}

          <div class="controls-row" style="justify-content: space-between;">
            <button class="btn btn-primary btn-sm" type="button" data-call-next="${q.id}">Call Next Token</button>
            <div class="controls-row">
              <button class="btn btn-secondary btn-sm" type="button" data-toggle-status="${q.id}" data-next-status="${isPaused ? "active" : "paused"}">
                ${isPaused ? "Resume Queue" : "Pause Queue"}
              </button>
              <button class="btn btn-outline-danger btn-sm" type="button" data-reset-queue="${q.id}" data-service-name="${escapeHtml(q.name)}">
                Reset Queue
              </button>
            </div>
          </div>

          <div class="controls-row">
            <label for="avg-${q.id}" class="muted">Avg service time (min):</label>
            <input id="avg-${q.id}" class="inline-number" type="number" min="1" max="240" value="${q.avg_service_minutes}" />
            <button class="btn btn-secondary btn-sm" type="button" data-save-avg="${q.id}">Save</button>
          </div>

          <div>
            <div class="muted" style="font-size: 0.8rem; font-weight: 700; margin-bottom: 0.35rem;">WAITING LIST</div>
            ${waitingHtml}
          </div>
        </div>
      `;
    })
    .join("");

  adminEls.queuesGrid.querySelectorAll("[data-call-next]").forEach((btn) => {
    btn.addEventListener("click", () => callNext(Number(btn.dataset.callNext), btn));
  });
  adminEls.queuesGrid.querySelectorAll("[data-token-action]").forEach((btn) => {
    btn.addEventListener("click", () =>
      updateTokenStatus(Number(btn.dataset.tokenId), btn.dataset.tokenAction, btn)
    );
  });
  adminEls.queuesGrid.querySelectorAll("[data-toggle-status]").forEach((btn) => {
    btn.addEventListener("click", () =>
      updateService(Number(btn.dataset.toggleStatus), { status: btn.dataset.nextStatus }, btn)
    );
  });
  adminEls.queuesGrid.querySelectorAll("[data-save-avg]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const id = Number(btn.dataset.saveAvg);
      const val = Number(document.getElementById(`avg-${id}`).value);
      if (!Number.isInteger(val) || val < 1 || val > 240) {
        showBanner("admin-alert", "Average service time must be an integer between 1 and 240.", "error");
        return;
      }
      updateService(id, { avg_service_minutes: val }, btn);
    });
  });
  adminEls.queuesGrid.querySelectorAll("[data-reset-queue]").forEach((btn) => {
    btn.addEventListener("click", () =>
      resetQueue(Number(btn.dataset.resetQueue), btn.dataset.serviceName, btn)
    );
  });
}

function renderReport() {
  const rep = adminState.report;
  if (!rep) return;

  const s = rep.summary;
  adminEls.reportSummary.innerHTML = `
    <div class="stat-box">
      <div class="stat-label">Tokens Served</div>
      <div class="stat-value">${s.tokens_served}</div>
    </div>
    <div class="stat-box">
      <div class="stat-label">Average Wait</div>
      <div class="stat-value">${s.average_wait_minutes} min</div>
    </div>
    <div class="stat-box">
      <div class="stat-label">Waiting Now</div>
      <div class="stat-value">${s.tokens_waiting}</div>
    </div>
    <div class="stat-box">
      <div class="stat-label">Cancelled / Skipped</div>
      <div class="stat-value">${s.tokens_cancelled + s.tokens_skipped}</div>
    </div>
  `;

  adminEls.reportTbody.innerHTML = rep.services
    .map(
      (row) => `
      <tr>
        <td><strong>${escapeHtml(row.service_name)}</strong></td>
        <td>${row.tokens_served}</td>
        <td>${row.tokens_waiting}</td>
        <td>${row.tokens_serving}</td>
        <td>${row.tokens_cancelled}</td>
        <td>${row.tokens_skipped}</td>
        <td>${row.average_wait_minutes} min</td>
        <td>${row.configured_avg_minutes} min</td>
      </tr>
    `
    )
    .join("");
}

async function callNext(serviceId, btn) {
  btn.disabled = true;
  try {
    const res = await apiFetch(`/api/admin/services/${serviceId}/next`, { method: "POST" }, "admin");
    showBanner("admin-alert", res.message, "success");
    await refreshDashboard();
  } catch (err) {
    showBanner("admin-alert", err.message, "error");
    btn.disabled = false;
  }
}

async function updateTokenStatus(tokenId, action, btn) {
  btn.disabled = true;
  try {
    const res = await apiFetch(
      `/api/admin/tokens/${tokenId}`,
      { method: "PATCH", body: JSON.stringify({ action }) },
      "admin"
    );
    showBanner("admin-alert", res.message, "success");
    await refreshDashboard();
  } catch (err) {
    showBanner("admin-alert", err.message, "error");
    btn.disabled = false;
  }
}

async function updateService(serviceId, payload, btn) {
  btn.disabled = true;
  try {
    const res = await apiFetch(
      `/api/admin/services/${serviceId}`,
      { method: "PATCH", body: JSON.stringify(payload) },
      "admin"
    );
    showBanner("admin-alert", res.message, "success");
    await refreshDashboard();
  } catch (err) {
    showBanner("admin-alert", err.message, "error");
    btn.disabled = false;
  }
}

async function resetQueue(serviceId, serviceName, btn) {
  if (!window.confirm(`Reset "${serviceName}"? All waiting and serving tokens will be marked cancelled.`)) {
    return;
  }
  btn.disabled = true;
  try {
    const res = await apiFetch(`/api/admin/services/${serviceId}/reset`, { method: "POST" }, "admin");
    showBanner("admin-alert", res.message, "success");
    await refreshDashboard();
  } catch (err) {
    showBanner("admin-alert", err.message, "error");
    btn.disabled = false;
  }
}

async function refreshDashboard(includeReport = true) {
  if (!adminState.admin) return;
  if (adminState.refreshing) {
    adminState.pendingRefresh = true;
    return;
  }
  // Avoid wiping user input while typing in an avg-service-time number box
  const activeEl = document.activeElement;
  const editingAvgInput = activeEl && activeEl.classList.contains("inline-number");

  adminState.refreshing = true;
  try {
    const shouldFetchReport = includeReport || !adminState.report;
    if (shouldFetchReport) {
      const [qRes, rRes] = await Promise.all([
        apiFetch("/api/admin/queues", {}, "admin"),
        apiFetch(`/api/admin/reports?date=${encodeURIComponent(adminState.reportDate)}`, {}, "admin"),
      ]);
      adminState.queues = qRes.queues || [];
      adminState.report = rRes;
    } else {
      const qRes = await apiFetch("/api/admin/queues", {}, "admin");
      adminState.queues = qRes.queues || [];
    }

    if (!editingAvgInput) {
      renderQueues();
    }
    if (shouldFetchReport) {
      renderReport();
    }
    adminEls.lastUpdated.textContent = `Updated ${new Date().toLocaleTimeString()}`;
  } catch (err) {
    if (err.status === 401 || err.status === 403) {
      stopAdminPolling();
      setStoredAuthToken("admin", "");
      adminState.admin = null;
      renderAdminShell();
      showBanner("admin-alert", "Session expired. Please sign in again.", "error");
    } else {
      showBanner("admin-alert", `Refresh failed: ${err.message}`, "error");
    }
  } finally {
    adminState.refreshing = false;
    adminState.lastRefreshAt = Date.now();
    if (adminState.pendingRefresh) {
      adminState.pendingRefresh = false;
      refreshDashboard(true);
    }
  }
}

function startAdminPolling() {
  stopAdminPolling();
  adminState.eventSource = subscribeQueueUpdates(
    () => {
      if (Date.now() - adminState.lastRefreshAt >= 250) {
        refreshDashboard(true);
      }
    },
    (mode) => setLiveIndicator("admin-live-indicator", mode)
  );
  adminState.pollTimer = window.setInterval(() => {
    adminState.pollCount += 1;
    refreshDashboard(adminState.pollCount % 3 === 0);
  }, POLL_INTERVAL_MS);
}

function stopAdminPolling() {
  if (adminState.eventSource) {
    adminState.eventSource.close();
    adminState.eventSource = null;
  }
  if (adminState.pollTimer) {
    window.clearInterval(adminState.pollTimer);
    adminState.pollTimer = null;
  }
}

async function restoreAdminSession() {
  if (!getStoredAuthToken("admin")) {
    adminState.admin = null;
    return;
  }
  try {
    const me = await apiFetch("/api/me", {}, "admin");
    adminState.admin = me.role === "admin" ? me : null;
  } catch {
    setStoredAuthToken("admin", "");
    adminState.admin = null;
  }
}

async function initAdmin() {
  adminEls.reportDate.value = adminState.reportDate;
  adminEls.reportDate.addEventListener("change", () => {
    adminState.reportDate = adminEls.reportDate.value || new Date().toISOString().slice(0, 10);
    refreshDashboard();
  });
  adminEls.loginForm.addEventListener("submit", handleAdminLogin);
  adminEls.logoutBtn.addEventListener("click", handleAdminLogout);
  adminEls.refreshBtn.addEventListener("click", refreshDashboard);

  await restoreAdminSession();
  renderAdminShell();
  if (adminState.admin) {
    await refreshDashboard();
    startAdminPolling();
  }
}

initAdmin();
