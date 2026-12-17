"""QueueSense Flask REST API and static frontend host."""

from __future__ import annotations

import json
import logging
import os
import queue
import re
import threading
import time
from datetime import date, datetime
from functools import wraps
from typing import Any, Callable

from flask import Flask, Response, jsonify, request, send_from_directory, session, stream_with_context
from flask_cors import CORS
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer
from werkzeug.security import check_password_hash, generate_password_hash

from config import Config
from db import Database, TransactionContext, now_str, parse_dt, serialize_dt, today_str

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
PHONE_DIGITS_RE = re.compile(r"\d")


def _is_valid_contact(value: str) -> bool:
    """Validate that a contact string looks like an email address or phone number."""
    if EMAIL_RE.match(value):
        return True
    digits = PHONE_DIGITS_RE.findall(value)
    return len(digits) >= 7 and len(value) <= 40


def _normalize_contact(value: str) -> str:
    value = value.strip()
    if "@" in value:
        return value.lower()
    return value


def _compute_token_view(
    tx: TransactionContext,
    token_row: dict[str, Any],
    service_row: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Attach current_token, people_ahead, and estimated_wait_minutes to a token row."""
    if service_row is None:
        service_row = tx.query_one(
            "SELECT id, name, avg_service_minutes, status FROM services WHERE id = %s",
            (token_row["service_id"],),
        )

    service_id = token_row["service_id"]
    t_date_param = token_row["token_date"]
    t_date = serialize_dt(t_date_param)

    stats_row = tx.query_one(
        "SELECT "
        "MIN(CASE WHEN status = 'serving' THEN token_no END) AS current_token, "
        "COALESCE(SUM(CASE WHEN status = 'serving' OR (status = 'waiting' AND token_no < %s) "
        "THEN 1 ELSE 0 END), 0) AS people_ahead "
        "FROM tokens "
        "WHERE service_id = %s AND token_date = %s AND status IN ('waiting', 'serving')",
        (token_row["token_no"], service_id, t_date_param),
    )
    current_token = stats_row["current_token"] if stats_row else None

    if token_row["status"] == "waiting":
        people_ahead = int(stats_row["people_ahead"]) if stats_row else 0
        avg_mins = int(service_row["avg_service_minutes"]) if service_row else 5
        estimated_wait = people_ahead * avg_mins
    else:
        people_ahead = 0
        estimated_wait = 0

    return {
        "id": token_row["id"],
        "token_no": token_row["token_no"],
        "token_date": t_date,
        "user_id": token_row["user_id"],
        "service_id": service_id,
        "service_name": service_row["name"] if service_row else None,
        "service_status": service_row["status"] if service_row else None,
        "avg_service_minutes": int(service_row["avg_service_minutes"]) if service_row else 0,
        "status": token_row["status"],
        "current_token": current_token,
        "people_ahead": people_ahead,
        "estimated_wait_minutes": estimated_wait,
        "created_at": serialize_dt(token_row["created_at"]),
        "served_at": serialize_dt(token_row["served_at"]),
        "completed_at": serialize_dt(token_row["completed_at"]),
    }


class EventBroker:
    """In-memory pub/sub broker for instant Server-Sent Events (SSE) queue updates."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: set[queue.Queue[str]] = set()
        self._version = 0

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            self._subscribers.discard(q)

    def publish(self, event_type: str = "queue_update", service_id: int | None = None) -> None:
        with self._lock:
            self._version += 1
            payload = json.dumps(
                {"version": self._version, "type": event_type, "service_id": service_id}
            )
            subscribers = list(self._subscribers)

        for q in subscribers:
            if q.full():
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
            try:
                q.put_nowait(payload)
            except queue.Full:
                pass


def create_app(config_override: dict[str, Any] | None = None) -> Flask:
    """Create and configure the QueueSense Flask application."""
    static_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
    app = Flask(__name__, static_folder=static_dir, static_url_path="/static")
    app.config.from_object(Config)
    if config_override:
        app.config.update(config_override)

    CORS(app, supports_credentials=True)

    cfg_obj = type("RuntimeConfig", (), dict(app.config))
    db = None
    db_init_error: str | None = None
    try:
        db = Database(cfg_obj)
    except Exception as exc:  # pragma: no cover - surfaced via /api/health if remote DB fails
        logging.exception("Database initialization failed")
        db_init_error = f"{type(exc).__name__}: {exc}"

    broker = EventBroker()
    app.extensions["queuesense_db"] = db
    app.extensions["queuesense_broker"] = broker

    serializer = URLSafeTimedSerializer(app.config["SECRET_KEY"], salt="queuesense-auth")
    actor_cache_lock = threading.Lock()
    actor_cache: dict[tuple[str, int], tuple[float, dict[str, Any]]] = {}
    actor_cache_ttl = 60.0

    def cache_actor(actor: dict[str, Any]) -> None:
        key = (actor["role"], int(actor["id"]))
        with actor_cache_lock:
            actor_cache[key] = (time.monotonic() + actor_cache_ttl, actor)

    @app.before_request
    def _ensure_db_ready() -> Any:
        nonlocal db, db_init_error
        if request.path.startswith("/static/") or request.path in ("/api/health", "/", "/admin"):
            return None
        if db is None:
            try:
                db = Database(cfg_obj)
                db_init_error = None
                app.extensions["queuesense_db"] = db
            except Exception as exc:
                db_init_error = f"{type(exc).__name__}: {exc}"
                return jsonify({"error": f"Database unavailable ({db_init_error})"}), 503
        return None

    def issue_auth_token(role: str, actor_id: int) -> str:
        payload = {"role": role, "id": actor_id}
        session["auth"] = payload
        return serializer.dumps(payload)

    def get_current_actor() -> dict[str, Any] | None:
        auth_header = request.headers.get("Authorization", "")
        payload = None
        if auth_header.startswith("Bearer "):
            raw_token = auth_header[7:].strip()
            if raw_token:
                try:
                    payload = serializer.loads(
                        raw_token, max_age=app.config["TOKEN_TTL_SECONDS"]
                    )
                except (BadSignature, SignatureExpired):
                    return None
        elif isinstance(session.get("auth"), dict):
            payload = session["auth"]

        if not payload or "role" not in payload or "id" not in payload:
            return None

        role = payload["role"]
        actor_id = int(payload["id"])
        now_mono = time.monotonic()
        with actor_cache_lock:
            cached = actor_cache.get((role, actor_id))
            if cached and cached[0] > now_mono:
                return dict(cached[1])

        with db.transaction(write=False) as tx:
            if role == "user":
                user = tx.query_one(
                    "SELECT id, name, phone_email, password_hash FROM users WHERE id = %s",
                    (actor_id,),
                )
                if not user:
                    return None
                actor = {
                    "role": "user",
                    "id": user["id"],
                    "name": user["name"],
                    "phone_email": user["phone_email"],
                    "has_password": bool(user["password_hash"]),
                }
                cache_actor(actor)
                return actor
            if role == "admin":
                admin = tx.query_one(
                    "SELECT id, username FROM admins WHERE id = %s",
                    (actor_id,),
                )
                if not admin:
                    return None
                actor = {
                    "role": "admin",
                    "id": admin["id"],
                    "username": admin["username"],
                }
                cache_actor(actor)
                return actor
        return None

    def require_user(fn: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            actor = get_current_actor()
            if not actor:
                return jsonify({"error": "Authentication required."}), 401
            if actor["role"] != "user":
                return jsonify({"error": "User account required."}), 403
            return fn(actor, *args, **kwargs)

        return wrapper

    def require_admin(fn: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            actor = get_current_actor()
            if not actor:
                return jsonify({"error": "Admin authentication required."}), 401
            if actor["role"] != "admin":
                return jsonify({"error": "Forbidden: admin privileges required."}), 403
            return fn(actor, *args, **kwargs)

        return wrapper

    # ------------------------------------------------------------------
    # Frontend page routes
    # ------------------------------------------------------------------
    @app.get("/")
    def serve_user_page() -> Any:
        return send_from_directory(static_dir, "index.html")

    @app.get("/admin")
    def serve_admin_page() -> Any:
        return send_from_directory(static_dir, "admin.html")

    # ------------------------------------------------------------------
    # Health, Realtime Stream & Auth endpoints
    # ------------------------------------------------------------------
    @app.get("/api/health")
    def health() -> Any:
        if db is None:
            return (
                jsonify(
                    {
                        "status": "error",
                        "db_backend": app.config.get("DB_BACKEND"),
                        "error": db_init_error,
                    }
                ),
                503,
            )
        return jsonify({"status": "ok", "db_backend": db.backend})

    @app.get("/api/stream")
    def stream_updates() -> Any:
        once = request.args.get("once") == "1"
        is_vercel = bool(app.config.get("IS_VERCEL"))
        max_seconds = 25.0 if is_vercel else 600.0

        def generate():
            q = broker.subscribe()
            started = time.monotonic()
            try:
                init_payload = json.dumps({"version": broker.version, "type": "connected"})
                yield f"retry: 2000\nevent: connected\ndata: {init_payload}\n\n"
                if once:
                    return
                while time.monotonic() - started < max_seconds:
                    try:
                        payload = q.get(timeout=15.0)
                        yield f"event: queue_update\ndata: {payload}\n\n"
                    except queue.Empty:
                        yield ": keepalive\n\n"
            finally:
                broker.unsubscribe(q)

        return Response(
            stream_with_context(generate()),
            mimetype="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @app.post("/api/register")
    def register() -> Any:
        data = request.get_json(silent=True) or {}
        name = str(data.get("name", "")).strip()
        raw_contact = (
            data.get("phone_email")
            or data.get("contact")
            or data.get("phone")
            or data.get("email")
            or ""
        )
        contact = _normalize_contact(str(raw_contact))
        password = data.get("password")
        password = str(password) if password is not None else ""

        if len(name) < 2 or len(name) > 120:
            return jsonify({"error": "Name must be between 2 and 120 characters."}), 400
        if not contact or not _is_valid_contact(contact):
            return jsonify({"error": "Please enter a valid phone number or email address."}), 400
        if password and len(password) < 4:
            return jsonify({"error": "Password must be at least 4 characters."}), 400

        with db.transaction(write=True) as tx:
            existing = tx.query_one(
                "SELECT id, name, phone_email, password_hash FROM users WHERE phone_email = %s",
                (contact,),
            )
            if existing:
                if password or existing["password_hash"]:
                    return jsonify(
                        {
                            "error": (
                                "An account with this phone/email already exists. "
                                "Please log in instead."
                            )
                        }
                    ), 409
                # Quick name + phone-only re-entry for passwordless account
                if existing["name"] != name:
                    tx.execute("UPDATE users SET name = %s WHERE id = %s", (name, existing["id"]))
                user_id = existing["id"]
                status_code = 200
            else:
                pw_hash = generate_password_hash(password) if password else None
                user_id = tx.insert(
                    "INSERT INTO users (name, phone_email, password_hash, created_at) "
                    "VALUES (%s, %s, %s, %s)",
                    (name, contact, pw_hash, db.now_param()),
                )
                status_code = 201

        user_obj = {
            "id": user_id,
            "name": name,
            "phone_email": contact,
            "has_password": bool(password),
        }
        cache_actor({"role": "user", **user_obj})
        token = issue_auth_token("user", user_id)
        return (
            jsonify(
                {
                    "role": "user",
                    "token": token,
                    "user": user_obj,
                }
            ),
            status_code,
        )

    @app.post("/api/login")
    def login() -> Any:
        data = request.get_json(silent=True) or {}

        # Admin login path when username or role='admin' is supplied
        if data.get("role") == "admin" or "username" in data:
            return _handle_admin_login(data)

        raw_contact = (
            data.get("phone_email")
            or data.get("contact")
            or data.get("phone")
            or data.get("email")
            or ""
        )
        contact = _normalize_contact(str(raw_contact))
        password = data.get("password")
        password = str(password) if password is not None else ""
        name = str(data.get("name", "")).strip()

        if not contact or not _is_valid_contact(contact):
            return jsonify({"error": "Please enter a valid phone number or email address."}), 400

        with db.transaction(write=True) as tx:
            user = tx.query_one(
                "SELECT id, name, phone_email, password_hash FROM users WHERE phone_email = %s",
                (contact,),
            )
            if not user:
                # Support seamless "name and phone only" sign-in if name is supplied without password
                if name and not password:
                    if len(name) < 2 or len(name) > 120:
                        return jsonify({"error": "Name must be between 2 and 120 characters."}), 400
                    user_id = tx.insert(
                        "INSERT INTO users (name, phone_email, password_hash, created_at) "
                        "VALUES (%s, %s, %s, %s)",
                        (name, contact, None, db.now_param()),
                    )
                    user_obj = {
                        "id": user_id,
                        "name": name,
                        "phone_email": contact,
                        "has_password": False,
                    }
                    cache_actor({"role": "user", **user_obj})
                    token = issue_auth_token("user", user_id)
                    return jsonify(
                        {
                            "role": "user",
                            "token": token,
                            "user": user_obj,
                        }
                    )
                return jsonify({"error": "Invalid credentials or account not found."}), 401

            if user["password_hash"]:
                if not password or not check_password_hash(user["password_hash"], password):
                    return jsonify({"error": "Invalid phone/email or password."}), 401
            elif name and user["name"] != name:
                tx.execute("UPDATE users SET name = %s WHERE id = %s", (name, user["id"]))
                user["name"] = name

        user_obj = {
            "id": user["id"],
            "name": user["name"],
            "phone_email": user["phone_email"],
            "has_password": bool(user["password_hash"]),
        }
        cache_actor({"role": "user", **user_obj})
        token = issue_auth_token("user", user["id"])
        return jsonify(
            {
                "role": "user",
                "token": token,
                "user": user_obj,
            }
        )

    @app.post("/api/admin/login")
    def admin_login() -> Any:
        data = request.get_json(silent=True) or {}
        return _handle_admin_login(data)

    def _handle_admin_login(data: dict[str, Any]) -> Any:
        username = str(data.get("username", "")).strip()
        password = str(data.get("password", ""))
        if not username or not password:
            return jsonify({"error": "Username and password are required."}), 400

        with db.transaction(write=False) as tx:
            admin = tx.query_one(
                "SELECT id, username, password_hash FROM admins WHERE username = %s",
                (username,),
            )
            if not admin or not check_password_hash(admin["password_hash"], password):
                return jsonify({"error": "Invalid admin username or password."}), 401

        admin_obj = {"id": admin["id"], "username": admin["username"]}
        cache_actor({"role": "admin", **admin_obj})
        token = issue_auth_token("admin", admin["id"])
        return jsonify(
            {
                "role": "admin",
                "token": token,
                "admin": admin_obj,
            }
        )

    @app.post("/api/logout")
    def logout() -> Any:
        session.pop("auth", None)
        return jsonify({"message": "Logged out successfully."})

    @app.get("/api/me")
    def me() -> Any:
        actor = get_current_actor()
        if not actor:
            return jsonify({"error": "Not authenticated."}), 401
        return jsonify(actor)

    # ------------------------------------------------------------------
    # Public Services & User Token endpoints
    # ------------------------------------------------------------------
    @app.get("/api/services")
    def list_services() -> Any:
        today = today_str()
        today_db = db.today_param()
        with db.transaction(write=False) as tx:
            rows = tx.query_all(
                "SELECT s.id, s.name, s.avg_service_minutes, s.status, "
                "COALESCE(SUM(CASE WHEN t.status = 'waiting' THEN 1 ELSE 0 END), 0) AS queue_length, "
                "MIN(CASE WHEN t.status = 'serving' THEN t.token_no END) AS current_token, "
                "COALESCE(SUM(CASE WHEN t.status = 'serving' THEN 1 ELSE 0 END), 0) AS serving_count "
                "FROM services s "
                "LEFT JOIN tokens t "
                "  ON t.service_id = s.id AND t.token_date = %s AND t.status IN ('waiting', 'serving') "
                "GROUP BY s.id, s.name, s.avg_service_minutes, s.status "
                "ORDER BY s.id ASC",
                (today_db,),
            )
            result = []
            for svc in rows:
                queue_length = int(svc["queue_length"])
                has_serving = 1 if int(svc["serving_count"]) > 0 else 0
                avg_mins = int(svc["avg_service_minutes"])
                result.append(
                    {
                        "id": svc["id"],
                        "name": svc["name"],
                        "avg_service_minutes": avg_mins,
                        "status": svc["status"],
                        "queue_length": queue_length,
                        "current_token": svc["current_token"],
                        "estimated_wait_minutes": (queue_length + has_serving) * avg_mins,
                    }
                )
        return jsonify({"services": result, "date": today})

    @app.get("/api/tokens")
    @require_user
    def list_my_tokens(actor: dict[str, Any]) -> Any:
        today_db = db.today_param()
        with db.transaction(write=False) as tx:
            rows = tx.query_all(
                "SELECT t.*, s.name AS service_name, s.avg_service_minutes, s.status AS service_status "
                "FROM tokens t JOIN services s ON s.id = t.service_id "
                "WHERE t.user_id = %s AND (t.token_date = %s OR t.status IN ('waiting', 'serving')) "
                "ORDER BY CASE WHEN t.status IN ('serving', 'waiting') THEN 0 ELSE 1 END, "
                "t.created_at DESC, t.id DESC",
                (actor["id"], today_db),
            )
            active_rows = []
            if any(r["status"] in ("waiting", "serving") for r in rows):
                active_rows = tx.query_all(
                    "SELECT service_id, token_no, status FROM tokens "
                    "WHERE token_date = %s AND status IN ('waiting', 'serving')",
                    (today_db,),
                )

        serving_by_service: dict[int, int] = {}
        waiting_by_service: dict[int, list[int]] = {}
        for ar in active_rows:
            sid = ar["service_id"]
            if ar["status"] == "serving":
                cur = serving_by_service.get(sid)
                if cur is None or ar["token_no"] < cur:
                    serving_by_service[sid] = ar["token_no"]
            elif ar["status"] == "waiting":
                waiting_by_service.setdefault(sid, []).append(ar["token_no"])

        tokens = []
        for r in rows:
            sid = r["service_id"]
            current_token = serving_by_service.get(sid)
            avg_mins = int(r["avg_service_minutes"])
            if r["status"] == "waiting":
                ahead_waiting = sum(1 for no in waiting_by_service.get(sid, ()) if no < r["token_no"])
                people_ahead = ahead_waiting + (1 if current_token is not None else 0)
                estimated_wait = people_ahead * avg_mins
            else:
                people_ahead = 0
                estimated_wait = 0

            tokens.append(
                {
                    "id": r["id"],
                    "token_no": r["token_no"],
                    "token_date": serialize_dt(r["token_date"]),
                    "user_id": r["user_id"],
                    "service_id": sid,
                    "service_name": r["service_name"],
                    "service_status": r["service_status"],
                    "avg_service_minutes": avg_mins,
                    "status": r["status"],
                    "current_token": current_token,
                    "people_ahead": people_ahead,
                    "estimated_wait_minutes": estimated_wait,
                    "created_at": serialize_dt(r["created_at"]),
                    "served_at": serialize_dt(r["served_at"]),
                    "completed_at": serialize_dt(r["completed_at"]),
                }
            )
        return jsonify({"tokens": tokens})

    @app.post("/api/tokens")
    @require_user
    def create_token(actor: dict[str, Any]) -> Any:
        data = request.get_json(silent=True) or {}
        try:
            service_id = int(data.get("service_id"))
        except (TypeError, ValueError):
            return jsonify({"error": "A valid service_id is required."}), 400

        today_db = db.today_param()
        now_db = db.now_param()

        with db.transaction(write=True) as tx:
            service = tx.lock_service_row(service_id)
            if not service:
                return jsonify({"error": "Selected service was not found."}), 404
            if service["status"] != "active":
                return jsonify(
                    {
                        "error": f"'{service['name']}' is currently paused. New tokens are disabled."
                    }
                ), 400

            active_existing = tx.query_one(
                "SELECT id, token_no, status FROM tokens "
                "WHERE user_id = %s AND service_id = %s AND status IN ('waiting', 'serving') "
                "LIMIT 1",
                (actor["id"], service_id),
            )
            if active_existing:
                return jsonify(
                    {
                        "error": (
                            f"You already have an active token (#{active_existing['token_no']}) "
                            f"for {service['name']}."
                        ),
                        "existing_token_id": active_existing["id"],
                    }
                ), 409

            stats_row = tx.query_one(
                "SELECT "
                "COALESCE(MAX(token_no), 0) AS max_no, "
                "MIN(CASE WHEN status = 'serving' THEN token_no END) AS current_token, "
                "COALESCE(SUM(CASE WHEN status IN ('waiting', 'serving') THEN 1 ELSE 0 END), 0) AS ahead "
                "FROM tokens WHERE service_id = %s AND token_date = %s",
                (service_id, today_db),
            )
            next_no = int(stats_row["max_no"]) + 1 if stats_row else 1
            current_token = stats_row["current_token"] if stats_row else None
            people_ahead = int(stats_row["ahead"]) if stats_row else 0
            avg_mins = int(service["avg_service_minutes"])

            token_id = tx.insert(
                "INSERT INTO tokens "
                "(token_no, token_date, user_id, service_id, status, created_at) "
                "VALUES (%s, %s, %s, %s, 'waiting', %s)",
                (next_no, today_db, actor["id"], service_id, now_db),
            )
            token_view = {
                "id": token_id,
                "token_no": next_no,
                "token_date": serialize_dt(today_db),
                "user_id": actor["id"],
                "service_id": service_id,
                "service_name": service["name"],
                "service_status": service["status"],
                "avg_service_minutes": avg_mins,
                "status": "waiting",
                "current_token": current_token,
                "people_ahead": people_ahead,
                "estimated_wait_minutes": people_ahead * avg_mins,
                "created_at": serialize_dt(now_db),
                "served_at": None,
                "completed_at": None,
            }

        broker.publish("token_created", service_id)
        return jsonify({"token": token_view}), 201

    @app.get("/api/tokens/<int:token_id>")
    @require_user
    def get_token(actor: dict[str, Any], token_id: int) -> Any:
        with db.transaction(write=False) as tx:
            token_row = tx.query_one("SELECT * FROM tokens WHERE id = %s", (token_id,))
            if not token_row:
                return jsonify({"error": "Token not found."}), 404
            if token_row["user_id"] != actor["id"]:
                return jsonify({"error": "Forbidden: you do not own this token."}), 403
            token_view = _compute_token_view(tx, token_row)
        return jsonify({"token": token_view})

    @app.delete("/api/tokens/<int:token_id>")
    @require_user
    def cancel_token(actor: dict[str, Any], token_id: int) -> Any:
        now_db = db.now_param()
        with db.transaction(write=True) as tx:
            token_row = tx.query_one("SELECT * FROM tokens WHERE id = %s", (token_id,))
            if not token_row:
                return jsonify({"error": "Token not found."}), 404
            if token_row["user_id"] != actor["id"]:
                return jsonify({"error": "Forbidden: you do not own this token."}), 403
            if token_row["status"] not in ("waiting", "serving"):
                return jsonify(
                    {"error": f"Token cannot be cancelled when status is '{token_row['status']}'."}
                ), 400

            tx.execute(
                "UPDATE tokens SET status = 'cancelled', completed_at = %s WHERE id = %s",
                (now_db, token_id),
            )
            updated = tx.query_one("SELECT * FROM tokens WHERE id = %s", (token_id,))
            token_view = _compute_token_view(tx, updated)

        broker.publish("token_cancelled", token_row["service_id"])
        return jsonify({"token": token_view, "message": "Token cancelled."})

    # ------------------------------------------------------------------
    # Admin Queue & Service Management endpoints
    # ------------------------------------------------------------------
    @app.get("/api/admin/queues")
    @require_admin
    def admin_queues(_actor: dict[str, Any]) -> Any:
        today = today_str()
        today_db = db.today_param()
        with db.transaction(write=False) as tx:
            services = tx.query_all(
                "SELECT id, name, avg_service_minutes, status FROM services ORDER BY id ASC"
            )
            all_rows = tx.query_all(
                "SELECT t.*, u.name AS user_name, u.phone_email AS user_contact "
                "FROM tokens t JOIN users u ON u.id = t.user_id "
                "WHERE t.token_date = %s "
                "ORDER BY t.token_no ASC",
                (today_db,),
            )

        rows_by_service: dict[int, list[dict[str, Any]]] = {}
        for r in all_rows:
            rows_by_service.setdefault(r["service_id"], []).append(r)

        queues = []
        for svc in services:
            rows = rows_by_service.get(svc["id"], ())
            serving = None
            waiting = []
            recent = []
            for r in rows:
                item = {
                    "id": r["id"],
                    "token_no": r["token_no"],
                    "token_date": serialize_dt(r["token_date"]),
                    "user_id": r["user_id"],
                    "user_name": r["user_name"],
                    "user_contact": r["user_contact"],
                    "service_id": r["service_id"],
                    "status": r["status"],
                    "created_at": serialize_dt(r["created_at"]),
                    "served_at": serialize_dt(r["served_at"]),
                    "completed_at": serialize_dt(r["completed_at"]),
                }
                if r["status"] == "serving" and serving is None:
                    serving = item
                elif r["status"] == "waiting":
                    waiting.append(item)
                else:
                    recent.append(item)

            queues.append(
                {
                    "id": svc["id"],
                    "name": svc["name"],
                    "avg_service_minutes": int(svc["avg_service_minutes"]),
                    "status": svc["status"],
                    "serving_token": serving,
                    "waiting_tokens": waiting,
                    "waiting_count": len(waiting),
                    "recent_tokens": list(reversed(recent[-8:])),
                }
            )
        return jsonify({"queues": queues, "date": today})

    @app.post("/api/admin/services/<int:service_id>/next")
    @require_admin
    def admin_call_next(_actor: dict[str, Any], service_id: int) -> Any:
        today_db = db.today_param()
        now_db = db.now_param()
        with db.transaction(write=True) as tx:
            service = tx.lock_service_row(service_id)
            if not service:
                return jsonify({"error": "Service not found."}), 404

            current_serving = tx.query_one(
                "SELECT * FROM tokens "
                "WHERE service_id = %s AND token_date = %s AND status = 'serving' "
                "ORDER BY token_no ASC LIMIT 1",
                (service_id, today_db),
            )
            completed_token = None
            if current_serving:
                tx.execute(
                    "UPDATE tokens SET status = 'completed', completed_at = %s WHERE id = %s",
                    (now_db, current_serving["id"]),
                )
                completed_row = tx.query_one(
                    "SELECT * FROM tokens WHERE id = %s", (current_serving["id"],)
                )
                completed_token = _compute_token_view(tx, completed_row, service)

            next_waiting = tx.query_one(
                "SELECT * FROM tokens "
                "WHERE service_id = %s AND token_date = %s AND status = 'waiting' "
                "ORDER BY token_no ASC LIMIT 1",
                (service_id, today_db),
            )
            serving_token = None
            if next_waiting:
                tx.execute(
                    "UPDATE tokens SET status = 'serving', served_at = %s WHERE id = %s",
                    (now_db, next_waiting["id"]),
                )
                serving_row = tx.query_one(
                    "SELECT * FROM tokens WHERE id = %s", (next_waiting["id"],)
                )
                serving_token = _compute_token_view(tx, serving_row, service)

        if not serving_token and not completed_token:
            message = f"No waiting tokens in {service['name']}."
        elif serving_token:
            message = f"Now serving token #{serving_token['token_no']} for {service['name']}."
        else:
            message = f"Completed token #{completed_token['token_no']}. Queue is now empty."

        broker.publish("queue_advanced", service_id)
        return jsonify(
            {
                "service_id": service_id,
                "completed_token": completed_token,
                "serving_token": serving_token,
                "message": message,
            }
        )

    @app.patch("/api/admin/tokens/<int:token_id>")
    @require_admin
    def admin_update_token(_actor: dict[str, Any], token_id: int) -> Any:
        data = request.get_json(silent=True) or {}
        action = str(data.get("action") or data.get("status") or "").strip().lower()
        target_map = {
            "complete": "completed",
            "completed": "completed",
            "skip": "skipped",
            "skipped": "skipped",
        }
        target_status = target_map.get(action)
        if not target_status:
            return jsonify({"error": "Action must be 'complete' or 'skip'."}), 400

        now_db = db.now_param()
        with db.transaction(write=True) as tx:
            token_row = tx.query_one("SELECT * FROM tokens WHERE id = %s", (token_id,))
            if not token_row:
                return jsonify({"error": "Token not found."}), 404
            if token_row["status"] not in ("waiting", "serving"):
                return jsonify(
                    {
                        "error": (
                            f"Token #{token_row['token_no']} is already '{token_row['status']}'."
                        )
                    }
                ), 400

            served_at = token_row["served_at"]
            if target_status == "completed" and not served_at:
                served_at = now_db

            tx.execute(
                "UPDATE tokens SET status = %s, served_at = %s, completed_at = %s WHERE id = %s",
                (target_status, served_at, now_db, token_id),
            )
            updated = tx.query_one("SELECT * FROM tokens WHERE id = %s", (token_id,))
            token_view = _compute_token_view(tx, updated)

        broker.publish("token_updated", token_row["service_id"])
        return jsonify({"token": token_view, "message": f"Token marked {target_status}."})

    @app.patch("/api/admin/services/<int:service_id>")
    @require_admin
    def admin_update_service(_actor: dict[str, Any], service_id: int) -> Any:
        data = request.get_json(silent=True) or {}
        new_status = data.get("status")
        new_avg = data.get("avg_service_minutes")

        if new_status is None and new_avg is None:
            return jsonify(
                {"error": "Provide 'status' ('active'/'paused') or 'avg_service_minutes'."}
            ), 400

        if new_status is not None and new_status not in ("active", "paused"):
            return jsonify({"error": "Status must be 'active' or 'paused'."}), 400

        parsed_avg = None
        if new_avg is not None:
            try:
                parsed_avg = int(new_avg)
            except (TypeError, ValueError):
                return jsonify({"error": "avg_service_minutes must be an integer."}), 400
            if parsed_avg < 1 or parsed_avg > 240:
                return jsonify(
                    {"error": "avg_service_minutes must be between 1 and 240."}
                ), 400

        with db.transaction(write=True) as tx:
            service = tx.lock_service_row(service_id)
            if not service:
                return jsonify({"error": "Service not found."}), 404

            final_status = new_status if new_status is not None else service["status"]
            final_avg = parsed_avg if parsed_avg is not None else int(service["avg_service_minutes"])

            tx.execute(
                "UPDATE services SET status = %s, avg_service_minutes = %s WHERE id = %s",
                (final_status, final_avg, service_id),
            )
            updated = tx.query_one(
                "SELECT id, name, avg_service_minutes, status FROM services WHERE id = %s",
                (service_id,),
            )

        broker.publish("service_updated", service_id)
        return jsonify({"service": updated, "message": "Service updated."})

    @app.post("/api/admin/services/<int:service_id>/reset")
    @require_admin
    def admin_reset_service(_actor: dict[str, Any], service_id: int) -> Any:
        today_db = db.today_param()
        now_db = db.now_param()
        with db.transaction(write=True) as tx:
            service = tx.lock_service_row(service_id)
            if not service:
                return jsonify({"error": "Service not found."}), 404

            cancelled_count = tx.rowcount_execute(
                "UPDATE tokens SET status = 'cancelled', completed_at = %s "
                "WHERE service_id = %s AND token_date = %s AND status IN ('waiting', 'serving')",
                (now_db, service_id, today_db),
            )

        broker.publish("queue_reset", service_id)
        return jsonify(
            {
                "service_id": service_id,
                "cancelled_count": cancelled_count,
                "message": (
                    f"Reset {service['name']}: {cancelled_count} active token(s) marked cancelled."
                ),
            }
        )

    @app.get("/api/admin/reports")
    @require_admin
    def admin_reports(_actor: dict[str, Any]) -> Any:
        target_date = request.args.get("date", today_str()).strip()
        try:
            date_db = db.date_param(target_date)
        except ValueError:
            return jsonify({"error": "Invalid date format. Use YYYY-MM-DD."}), 400

        with db.transaction(write=False) as tx:
            services = tx.query_all(
                "SELECT id, name, avg_service_minutes, status FROM services ORDER BY id ASC"
            )
            rows = tx.query_all(
                "SELECT * FROM tokens WHERE token_date = %s",
                (date_db,),
            )

        by_service: dict[int, dict[str, Any]] = {
            s["id"]: {
                "service_id": s["id"],
                "service_name": s["name"],
                "configured_avg_minutes": int(s["avg_service_minutes"]),
                "tokens_served": 0,
                "tokens_waiting": 0,
                "tokens_serving": 0,
                "tokens_cancelled": 0,
                "tokens_skipped": 0,
                "total_tokens": 0,
                "_wait_samples": [],
                "_service_samples": [],
            }
            for s in services
        }

        all_waits: list[float] = []
        all_service_durations: list[float] = []

        for r in rows:
            bucket = by_service.get(r["service_id"])
            if not bucket:
                continue
            bucket["total_tokens"] += 1
            st = r["status"]
            if st == "completed":
                bucket["tokens_served"] += 1
            elif st == "waiting":
                bucket["tokens_waiting"] += 1
            elif st == "serving":
                bucket["tokens_serving"] += 1
            elif st == "cancelled":
                bucket["tokens_cancelled"] += 1
            elif st == "skipped":
                bucket["tokens_skipped"] += 1

            created = parse_dt(r["created_at"])
            served = parse_dt(r["served_at"])
            completed = parse_dt(r["completed_at"])

            if created and served:
                wait_mins = max(0.0, (served - created).total_seconds() / 60.0)
                bucket["_wait_samples"].append(wait_mins)
                all_waits.append(wait_mins)

            if st == "completed" and served and completed:
                svc_mins = max(0.0, (completed - served).total_seconds() / 60.0)
                bucket["_service_samples"].append(svc_mins)
                all_service_durations.append(svc_mins)

        per_service = []
        totals = {
            "tokens_served": 0,
            "tokens_waiting": 0,
            "tokens_serving": 0,
            "tokens_cancelled": 0,
            "tokens_skipped": 0,
            "total_tokens": 0,
        }

        for bucket in by_service.values():
            for key in totals:
                totals[key] += bucket[key]
            waits = bucket.pop("_wait_samples")
            svcs = bucket.pop("_service_samples")
            bucket["average_wait_minutes"] = round(sum(waits) / len(waits), 1) if waits else 0.0
            bucket["average_service_minutes"] = round(sum(svcs) / len(svcs), 1) if svcs else 0.0
            per_service.append(bucket)

        totals["average_wait_minutes"] = (
            round(sum(all_waits) / len(all_waits), 1) if all_waits else 0.0
        )
        totals["average_service_minutes"] = (
            round(sum(all_service_durations) / len(all_service_durations), 1)
            if all_service_durations
            else 0.0
        )

        return jsonify(
            {
                "date": target_date,
                "summary": totals,
                "services": per_service,
            }
        )

    return app


app = create_app()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    host = os.environ.get("FLASK_HOST", "127.0.0.1")
    port = int(os.environ.get("FLASK_PORT", "5000"))
    app.run(host=host, port=port, debug=os.environ.get("FLASK_DEBUG", "0") == "1")
