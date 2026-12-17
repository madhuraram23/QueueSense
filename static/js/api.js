/** Shared API client and UI helpers for QueueSense. */

const API_BASE = window.QUEUESENSE_API_BASE || "";
const POLL_INTERVAL_MS = 5000;

function getTokenKey(role) {
  return role === "admin" ? "queuesense_admin_token" : "queuesense_user_token";
}

function getStoredAuthToken(role) {
  return localStorage.getItem(getTokenKey(role)) || "";
}

function setStoredAuthToken(role, token) {
  if (token) {
    localStorage.setItem(getTokenKey(role), token);
  } else {
    localStorage.removeItem(getTokenKey(role));
  }
}

async function apiFetch(path, options = {}, role = "user") {
  const headers = {
    "Content-Type": "application/json",
    ...(options.headers || {}),
  };
  const authToken = getStoredAuthToken(role);
  if (authToken) {
    headers["Authorization"] = `Bearer ${authToken}`;
  }

  const response = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers,
    credentials: "include",
  });

  let payload = {};
  try {
    payload = await response.json();
  } catch {
    payload = {};
  }

  if (!response.ok) {
    const err = new Error(payload.error || `Request failed (${response.status})`);
    err.status = response.status;
    err.payload = payload;
    throw err;
  }
  return payload;
}

function escapeHtml(text) {
  const div = document.createElement("div");
  div.textContent = text == null ? "" : String(text);
  return div.innerHTML;
}

function showBanner(elementId, message, type = "error") {
  const el = document.getElementById(elementId);
  if (!el) return;
  if (!message) {
    el.className = "alert hidden";
    el.innerHTML = "";
    return;
  }
  el.className = `alert alert-${type}`;
  el.innerHTML = `<span>${escapeHtml(message)}</span>`;
}

function formatTime(isoStr) {
  if (!isoStr) return "—";
  const d = new Date(isoStr.replace(" ", "T"));
  if (Number.isNaN(d.getTime())) return isoStr;
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function setLiveIndicator(elementId, mode) {
  const el = document.getElementById(elementId);
  if (!el) return;
  const label =
    mode === "instant"
      ? "Live · instant updates"
      : "Live · auto-refresh";
  el.innerHTML = `<span class="live-dot"></span> ${label}`;
}

function subscribeQueueUpdates(onUpdate, onModeChange) {
  if (typeof window.EventSource !== "function") {
    if (onModeChange) onModeChange("polling");
    return null;
  }

  let source = null;
  try {
    source = new EventSource(`${API_BASE}/api/stream`, { withCredentials: true });
  } catch {
    if (onModeChange) onModeChange("polling");
    return null;
  }

  source.addEventListener("connected", () => {
    if (onModeChange) onModeChange("instant");
  });

  source.addEventListener("queue_update", () => {
    if (onUpdate) onUpdate();
  });

  source.onerror = () => {
    if (onModeChange) onModeChange("polling");
  };

  return source;
}
