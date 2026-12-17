/** QueueSense User Portal logic with 5-second live polling. */

const state = {
  user: null,
  authMode: "quick", // "quick" | "login" | "register"
  services: [],
  tokens: [],
  pollTimer: null,
  eventSource: null,
  refreshing: false,
  pendingRefresh: false,
  lastRefreshAt: 0,
};

const els = {
  authCard: document.getElementById("auth-card"),
  authForm: document.getElementById("auth-form"),
  authName: document.getElementById("auth-name"),
  authContact: document.getElementById("auth-contact"),
  authPassword: document.getElementById("auth-password"),
  fieldName: document.getElementById("field-name"),
  fieldPassword: document.getElementById("field-password"),
  authSubmitBtn: document.getElementById("auth-submit-btn"),
  userBadge: document.getElementById("user-badge"),
  logoutBtn: document.getElementById("logout-btn"),
  refreshBtn: document.getElementById("refresh-btn"),
  myTokensSection: document.getElementById("my-tokens-section"),
  myTokensList: document.getElementById("my-tokens-list"),
  servicesList: document.getElementById("services-list"),
  lastUpdated: document.getElementById("last-updated"),
};

function setAuthMode(mode) {
  state.authMode = mode;
  document.querySelectorAll("[data-auth-mode]").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.authMode === mode);
  });

  if (mode === "quick") {
    els.fieldName.classList.remove("hidden");
    els.fieldPassword.classList.add("hidden");
    els.authSubmitBtn.textContent = "Continue with Name & Phone";
  } else if (mode === "login") {
    els.fieldName.classList.add("hidden");
    els.fieldPassword.classList.remove("hidden");
    els.authSubmitBtn.textContent = "Login";
  } else {
    els.fieldName.classList.remove("hidden");
    els.fieldPassword.classList.remove("hidden");
    els.authSubmitBtn.textContent = "Register";
  }
  showBanner("alert-banner", "");
}

function validateContact(value) {
  const trimmed = value.trim();
  if (!trimmed) return "Please enter your phone number or email.";
  if (trimmed.includes("@")) {
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(trimmed)) {
      return "Please enter a valid email address.";
    }
    return "";
  }
  const digits = trimmed.replace(/\D/g, "");
  if (digits.length < 7) {
    return "Phone number must contain at least 7 digits.";
  }
  return "";
}

async function handleAuthSubmit(event) {
  event.preventDefault();
  showBanner("alert-banner", "");

  const name = els.authName.value.trim();
  const contact = els.authContact.value.trim();
  const password = els.authPassword.value;

  const contactErr = validateContact(contact);
  if (contactErr) {
    showBanner("alert-banner", contactErr, "error");
    return;
  }

  if (state.authMode !== "login" && name.length < 2) {
    showBanner("alert-banner", "Please enter your full name (at least 2 characters).", "error");
    return;
  }

  if ((state.authMode === "login" || state.authMode === "register") && password.length < 4) {
    showBanner("alert-banner", "Password must be at least 4 characters.", "error");
    return;
  }

  els.authSubmitBtn.disabled = true;
  try {
    let res;
    if (state.authMode === "quick") {
      res = await apiFetch(
        "/api/register",
        { method: "POST", body: JSON.stringify({ name, phone_email: contact }) },
        "user"
      );
    } else if (state.authMode === "register") {
      res = await apiFetch(
        "/api/register",
        { method: "POST", body: JSON.stringify({ name, phone_email: contact, password }) },
        "user"
      );
    } else {
      res = await apiFetch(
        "/api/login",
        { method: "POST", body: JSON.stringify({ phone_email: contact, password }) },
        "user"
      );
    }

    setStoredAuthToken("user", res.token);
    state.user = res.user;
    els.authForm.reset();
    renderAuthState();
    await refreshAll();
    showBanner("alert-banner", `Welcome, ${res.user.name}! Select a service below to get a token.`, "success");
  } catch (err) {
    showBanner("alert-banner", err.message, "error");
  } finally {
    els.authSubmitBtn.disabled = false;
  }
}

function renderAuthState() {
  const loggedIn = Boolean(state.user);
  els.authCard.classList.toggle("hidden", loggedIn);
  els.logoutBtn.classList.toggle("hidden", !loggedIn);
  els.userBadge.classList.toggle("hidden", !loggedIn);
  els.myTokensSection.classList.toggle("hidden", !loggedIn);

  if (loggedIn) {
    els.userBadge.textContent = `${state.user.name} (${state.user.phone_email})`;
  } else {
    els.userBadge.textContent = "";
    state.tokens = [];
    renderTokens();
  }
}

function renderServices() {
  if (!state.services.length) {
    els.servicesList.innerHTML = `<p class="muted">No services configured yet.</p>`;
    return;
  }

  const activeByService = new Map();
  for (const t of state.tokens) {
    if (t.status === "waiting" || t.status === "serving") {
      activeByService.set(t.service_id, t);
    }
  }

  els.servicesList.innerHTML = state.services
    .map((svc) => {
      const isPaused = svc.status !== "active";
      const existingToken = activeByService.get(svc.id);
      let actionHtml = "";

      if (isPaused) {
        actionHtml = `<button class="btn btn-secondary" type="button" disabled>Queue Paused</button>`;
      } else if (existingToken) {
        actionHtml = `<button class="btn btn-secondary" type="button" disabled>Active Token #${existingToken.token_no}</button>`;
      } else if (!state.user) {
        actionHtml = `<button class="btn btn-primary" type="button" data-take-token="${svc.id}">Enter Name Above to Take Token</button>`;
      } else {
        actionHtml = `<button class="btn btn-primary" type="button" data-take-token="${svc.id}">Get Token</button>`;
      }

      return `
        <div class="service-card">
          <div>
            <div class="card-header" style="margin-bottom: 0.45rem;">
              <strong>${escapeHtml(svc.name)}</strong>
              <span class="badge badge-${escapeHtml(svc.status)}">${escapeHtml(svc.status)}</span>
            </div>
            <div class="token-meta">
              <div>
                <div class="token-meta-label">Now Serving</div>
                <div class="token-meta-value">${svc.current_token ? `#${svc.current_token}` : "—"}</div>
              </div>
              <div>
                <div class="token-meta-label">Waiting</div>
                <div class="token-meta-value">${svc.queue_length}</div>
              </div>
              <div>
                <div class="token-meta-label">Est. Wait</div>
                <div class="token-meta-value">${svc.estimated_wait_minutes} min</div>
              </div>
            </div>
            <p class="muted" style="margin: 0.5rem 0 0; font-size: 0.82rem;">
              Avg service time: ${svc.avg_service_minutes} min / person
            </p>
          </div>
          <div>${actionHtml}</div>
        </div>
      `;
    })
    .join("");

  els.servicesList.querySelectorAll("[data-take-token]").forEach((btn) => {
    btn.addEventListener("click", () => handleTakeToken(Number(btn.dataset.takeToken), btn));
  });
}

function renderTokens() {
  if (!state.user) {
    els.myTokensList.innerHTML = "";
    return;
  }

  if (!state.tokens.length) {
    els.myTokensList.innerHTML = `
      <p class="muted" style="margin: 0;">You have not taken any tokens today. Choose a service below.</p>
    `;
    return;
  }

  els.myTokensList.innerHTML = state.tokens
    .map((t) => {
      const isServing = t.status === "serving";
      const canCancel = t.status === "waiting" || t.status === "serving";
      return `
        <div class="token-card ${isServing ? "is-serving" : ""}">
          <div>
            <div class="token-hero">
              <div>
                <div class="muted" style="font-size: 0.82rem; font-weight: 600;">${escapeHtml(t.service_name)}</div>
                <div class="token-number">#${t.token_no}</div>
              </div>
              <span class="badge badge-${escapeHtml(t.status)}">${escapeHtml(t.status)}</span>
            </div>
            ${
              isServing
                ? `<p style="margin: 0.35rem 0 0.65rem; font-weight: 700; color: var(--warning);">It is your turn! Please proceed to the counter.</p>`
                : ""
            }
            <div class="token-meta">
              <div>
                <div class="token-meta-label">Current Token</div>
                <div class="token-meta-value">${t.current_token ? `#${t.current_token}` : "—"}</div>
              </div>
              <div>
                <div class="token-meta-label">People Ahead</div>
                <div class="token-meta-value">${t.status === "waiting" ? t.people_ahead : 0}</div>
              </div>
              <div>
                <div class="token-meta-label">Est. Wait</div>
                <div class="token-meta-value">${t.status === "waiting" ? `${t.estimated_wait_minutes} min` : "0 min"}</div>
              </div>
            </div>
          </div>
          <div class="controls-row" style="justify-content: space-between;">
            <span class="muted" style="font-size: 0.8rem;">Issued ${formatTime(t.created_at)}</span>
            ${
              canCancel
                ? `<button class="btn btn-outline-danger btn-sm" type="button" data-cancel-token="${t.id}">Cancel Token</button>`
                : ""
            }
          </div>
        </div>
      `;
    })
    .join("");

  els.myTokensList.querySelectorAll("[data-cancel-token]").forEach((btn) => {
    btn.addEventListener("click", () => handleCancelToken(Number(btn.dataset.cancelToken), btn));
  });
}

async function handleTakeToken(serviceId, btn) {
  showBanner("alert-banner", "");
  if (!state.user) {
    els.authContact.focus();
    showBanner("alert-banner", "Please enter your name and phone/email first.", "error");
    return;
  }

  btn.disabled = true;
  try {
    const res = await apiFetch(
      "/api/tokens",
      { method: "POST", body: JSON.stringify({ service_id: serviceId }) },
      "user"
    );
    state.tokens = [res.token, ...state.tokens.filter((t) => t.id !== res.token.id)];
    const svc = state.services.find((s) => s.id === serviceId);
    if (svc) {
      svc.queue_length = (svc.queue_length || 0) + 1;
      svc.estimated_wait_minutes =
        (svc.queue_length + (svc.current_token ? 1 : 0)) * svc.avg_service_minutes;
    }
    renderTokens();
    renderServices();
    showBanner(
      "alert-banner",
      `Token #${res.token.token_no} issued for ${res.token.service_name}!`,
      "success"
    );
    apiFetch("/api/services", {}, "user")
      .then((svcRes) => {
        state.services = svcRes.services || [];
        renderServices();
      })
      .catch(() => {});
  } catch (err) {
    showBanner("alert-banner", err.message, "error");
    await refreshAll();
  }
}

async function handleCancelToken(tokenId, btn) {
  showBanner("alert-banner", "");
  btn.disabled = true;
  try {
    const res = await apiFetch(`/api/tokens/${tokenId}`, { method: "DELETE" }, "user");
    state.tokens = state.tokens.map((t) => (t.id === tokenId ? res.token : t));
    renderTokens();
    renderServices();
    showBanner("alert-banner", "Your token has been cancelled.", "success");
    apiFetch("/api/services", {}, "user")
      .then((svcRes) => {
        state.services = svcRes.services || [];
        renderServices();
      })
      .catch(() => {});
  } catch (err) {
    showBanner("alert-banner", err.message, "error");
    btn.disabled = false;
  }
}

async function handleLogout() {
  try {
    await apiFetch("/api/logout", { method: "POST" }, "user");
  } catch {
    // Ignore logout error if session already expired
  }
  setStoredAuthToken("user", "");
  state.user = null;
  renderAuthState();
  renderServices();
  showBanner("alert-banner", "Signed out.", "success");
}

async function restoreSession() {
  if (!getStoredAuthToken("user")) {
    state.user = null;
    return;
  }
  try {
    const me = await apiFetch("/api/me", {}, "user");
    if (me.role === "user") {
      state.user = me;
    } else {
      state.user = null;
    }
  } catch {
    setStoredAuthToken("user", "");
    state.user = null;
  }
}

async function refreshAll() {
  if (state.refreshing) {
    state.pendingRefresh = true;
    return;
  }
  state.refreshing = true;
  try {
    if (state.user) {
      const [svcRes, tokRes] = await Promise.all([
        apiFetch("/api/services", {}, "user"),
        apiFetch("/api/tokens", {}, "user").catch((err) => {
          if (err.status === 401 || err.status === 403) {
            setStoredAuthToken("user", "");
            state.user = null;
            renderAuthState();
          }
          return null;
        }),
      ]);
      state.services = svcRes.services || [];
      if (tokRes) {
        state.tokens = tokRes.tokens || [];
      }
    } else {
      const svcRes = await apiFetch("/api/services", {}, "user");
      state.services = svcRes.services || [];
    }

    renderTokens();
    renderServices();
    els.lastUpdated.textContent = `Updated ${new Date().toLocaleTimeString()}`;
  } catch (err) {
    showBanner("alert-banner", `Unable to reach server: ${err.message}`, "error");
  } finally {
    state.refreshing = false;
    state.lastRefreshAt = Date.now();
    if (state.pendingRefresh) {
      state.pendingRefresh = false;
      refreshAll();
    }
  }
}

function scheduleRealtimeRefresh() {
  if (Date.now() - state.lastRefreshAt < 250) {
    return;
  }
  refreshAll();
}

async function init() {
  document.querySelectorAll("[data-auth-mode]").forEach((btn) => {
    btn.addEventListener("click", () => setAuthMode(btn.dataset.authMode));
  });
  els.authForm.addEventListener("submit", handleAuthSubmit);
  els.logoutBtn.addEventListener("click", handleLogout);
  els.refreshBtn.addEventListener("click", refreshAll);

  await restoreSession();
  renderAuthState();
  await refreshAll();

  state.eventSource = subscribeQueueUpdates(
    scheduleRealtimeRefresh,
    (mode) => setLiveIndicator("live-indicator", mode)
  );
  state.pollTimer = window.setInterval(refreshAll, POLL_INTERVAL_MS);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) refreshAll();
  });
}

init();
