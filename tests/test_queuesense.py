"""Automated test suite for QueueSense requirements and testing checklist."""

from __future__ import annotations

import os
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("QUEUESENSE_DB_BACKEND", "sqlite")
os.environ.setdefault(
    "QUEUESENSE_SQLITE_PATH", os.path.join(tempfile.gettempdir(), "queuesense_import.db")
)

from app import create_app


@pytest.fixture()
def app(tmp_path):
    db_path = str(tmp_path / "test_queuesense.db")
    application = create_app(
        {
            "TESTING": True,
            "DB_BACKEND": "sqlite",
            "SQLITE_PATH": db_path,
            "SECRET_KEY": "test-secret",
        }
    )
    return application


@pytest.fixture()
def client(app):
    return app.test_client()


def register_user(client, name: str, contact: str, password: str | None = None) -> dict:
    body = {"name": name, "phone_email": contact}
    if password is not None:
        body["password"] = password
    res = client.post("/api/register", json=body)
    assert res.status_code in (200, 201), res.get_json()
    return res.get_json()


def login_admin(client) -> str:
    res = client.post(
        "/api/login",
        json={"role": "admin", "username": "admin", "password": "admin123"},
    )
    assert res.status_code == 200, res.get_json()
    return res.get_json()["token"]


def auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_passwords_are_hashed_and_quick_vs_password_auth(app, client):
    reg = register_user(client, "Alice", "alice@example.com", "secret123")
    assert reg["user"]["has_password"] is True

    # Password is stored hashed in DB
    db = app.extensions["queuesense_db"]
    with db.transaction(write=False) as tx:
        row = tx.query_one(
            "SELECT password_hash FROM users WHERE phone_email = %s",
            ("alice@example.com",),
        )
        assert row["password_hash"] is not None
        assert row["password_hash"] != "secret123"

    # Wrong password rejected
    bad_login = client.post(
        "/api/login", json={"phone_email": "alice@example.com", "password": "wrong"}
    )
    assert bad_login.status_code == 401

    # Passwordless registration for an already password-protected account is rejected
    hijack = client.post(
        "/api/register", json={"name": "Alice", "phone_email": "alice@example.com"}
    )
    assert hijack.status_code == 409

    # Quick name + phone-only check-in works
    quick = register_user(client, "Bob", "9876543210")
    assert quick["user"]["has_password"] is False


def test_concurrent_token_generation_produces_unique_numbers(app, client):
    """Checklist: Two users requesting at once get different token numbers."""
    u1 = register_user(client, "User One", "9000000001")["token"]
    u2 = register_user(client, "User Two", "9000000002")["token"]
    u3 = register_user(client, "User Three", "9000000003")["token"]

    services = client.get("/api/services").get_json()["services"]
    svc_id = services[0]["id"]

    def request_token(bearer: str):
        c = app.test_client()
        return c.post(
            "/api/tokens",
            json={"service_id": svc_id},
            headers=auth_headers(bearer),
        )

    with ThreadPoolExecutor(max_workers=3) as pool:
        responses = list(pool.map(request_token, [u1, u2, u3]))

    statuses = [r.status_code for r in responses]
    assert statuses == [201, 201, 201]
    token_nos = sorted(r.get_json()["token"]["token_no"] for r in responses)
    assert token_nos == [1, 2, 3]


def test_one_active_token_per_user_per_service_and_wait_math(client):
    u1 = register_user(client, "Alice", "9111111111")["token"]
    u2 = register_user(client, "Bob", "9222222222")["token"]
    u3 = register_user(client, "Carol", "9333333333")["token"]
    admin_tok = login_admin(client)

    services = client.get("/api/services").get_json()["services"]
    svc_id = services[0]["id"]
    avg_mins = services[0]["avg_service_minutes"]

    t1 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    ).get_json()["token"]
    # Duplicate active token for same service rejected
    dup = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    )
    assert dup.status_code == 409

    t2 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u2)
    ).get_json()["token"]
    t3 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u3)
    ).get_json()["token"]

    assert t1["people_ahead"] == 0
    assert t2["people_ahead"] == 1
    assert t2["estimated_wait_minutes"] == 1 * avg_mins
    assert t3["people_ahead"] == 2
    assert t3["estimated_wait_minutes"] == 2 * avg_mins

    # Admin calls next -> t1 becomes serving; t2 still has 1 person ahead (t1 being served)
    nxt = client.post(
        f"/api/admin/services/{svc_id}/next", headers=auth_headers(admin_tok)
    )
    assert nxt.status_code == 200
    assert nxt.get_json()["serving_token"]["id"] == t1["id"]

    t1_view = client.get(
        f"/api/tokens/{t1['id']}", headers=auth_headers(u1)
    ).get_json()["token"]
    assert t1_view["status"] == "serving"
    assert t1_view["current_token"] == t1["token_no"]

    t2_view = client.get(
        f"/api/tokens/{t2['id']}", headers=auth_headers(u2)
    ).get_json()["token"]
    assert t2_view["people_ahead"] == 1
    assert t2_view["estimated_wait_minutes"] == 1 * avg_mins
    assert t2_view["current_token"] == t1["token_no"]

    # User 3 cancels their token
    cancel_res = client.delete(f"/api/tokens/{t3['id']}", headers=auth_headers(u3))
    assert cancel_res.status_code == 200
    assert cancel_res.get_json()["token"]["status"] == "cancelled"

    # Now User 3 can take a new token for the same service
    t4 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u3)
    )
    assert t4.status_code == 201
    assert t4.get_json()["token"]["token_no"] == 4


def test_users_cannot_access_admin_or_other_users_tokens(app, client):
    """Checklist: Users cannot access admin routes (and cannot view/cancel others' tokens)."""
    u1 = register_user(client, "User A", "9444444441")["token"]
    u2 = register_user(client, "User B", "9444444442")["token"]

    services = client.get("/api/services").get_json()["services"]
    svc_id = services[0]["id"]
    t1 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    ).get_json()["token"]

    # Unauthenticated -> 401
    anon = app.test_client()
    assert anon.get("/api/admin/queues").status_code == 401
    assert anon.get("/api/admin/reports").status_code == 401

    # Authenticated regular user -> 403 on all admin routes
    assert client.get("/api/admin/queues", headers=auth_headers(u1)).status_code == 403
    assert (
        client.post(f"/api/admin/services/{svc_id}/next", headers=auth_headers(u1)).status_code
        == 403
    )
    assert (
        client.patch(
            f"/api/admin/tokens/{t1['id']}",
            json={"action": "complete"},
            headers=auth_headers(u1),
        ).status_code
        == 403
    )
    assert (
        client.patch(
            f"/api/admin/services/{svc_id}",
            json={"status": "paused"},
            headers=auth_headers(u1),
        ).status_code
        == 403
    )
    assert (
        client.post(
            f"/api/admin/services/{svc_id}/reset", headers=auth_headers(u1)
        ).status_code
        == 403
    )
    assert client.get("/api/admin/reports", headers=auth_headers(u1)).status_code == 403

    # Token ownership isolation
    assert client.get(f"/api/tokens/{t1['id']}", headers=auth_headers(u2)).status_code == 403
    assert client.delete(f"/api/tokens/{t1['id']}", headers=auth_headers(u2)).status_code == 403


def test_paused_service_rejects_tokens_and_reset_preserves_reports(client):
    """Checklist: Paused services reject new tokens; reset marks cancelled so reports remain."""
    u1 = register_user(client, "User One", "9555555551")["token"]
    u2 = register_user(client, "User Two", "9555555552")["token"]
    admin_tok = login_admin(client)

    services = client.get("/api/services").get_json()["services"]
    svc_id = services[0]["id"]

    # Pause service and update avg_service_minutes
    pause_res = client.patch(
        f"/api/admin/services/{svc_id}",
        json={"status": "paused", "avg_service_minutes": 10},
        headers=auth_headers(admin_tok),
    )
    assert pause_res.status_code == 200
    assert pause_res.get_json()["service"]["status"] == "paused"
    assert pause_res.get_json()["service"]["avg_service_minutes"] == 10

    # Paused service rejects new tokens
    rejected = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    )
    assert rejected.status_code == 400

    # Resume service
    resume_res = client.patch(
        f"/api/admin/services/{svc_id}",
        json={"status": "active"},
        headers=auth_headers(admin_tok),
    )
    assert resume_res.status_code == 200

    # Issue 2 tokens, serve and complete #1, then reset queue while #2 is waiting
    t1 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    ).get_json()["token"]
    t2 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u2)
    ).get_json()["token"]

    client.post(f"/api/admin/services/{svc_id}/next", headers=auth_headers(admin_tok))
    complete_res = client.patch(
        f"/api/admin/tokens/{t1['id']}",
        json={"action": "complete"},
        headers=auth_headers(admin_tok),
    )
    assert complete_res.status_code == 200
    assert complete_res.get_json()["token"]["status"] == "completed"

    reset_res = client.post(
        f"/api/admin/services/{svc_id}/reset", headers=auth_headers(admin_tok)
    )
    assert reset_res.status_code == 200
    assert reset_res.get_json()["cancelled_count"] == 1

    # Verify t2 is marked cancelled (not deleted)
    t2_after = client.get(
        f"/api/tokens/{t2['id']}", headers=auth_headers(u2)
    ).get_json()["token"]
    assert t2_after["status"] == "cancelled"

    # Verify report keeps completed and cancelled counts
    rep = client.get("/api/admin/reports", headers=auth_headers(admin_tok)).get_json()
    assert rep["summary"]["tokens_served"] == 1
    assert rep["summary"]["tokens_cancelled"] == 1

    # Next token issued today still increments uniquely to #3
    t3 = client.post(
        "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
    ).get_json()["token"]
    assert t3["token_no"] == 3

    # Skip action works and updates report
    skip_res = client.patch(
        f"/api/admin/tokens/{t3['id']}",
        json={"action": "skip"},
        headers=auth_headers(admin_tok),
    )
    assert skip_res.status_code == 200
    assert skip_res.get_json()["token"]["status"] == "skipped"

    rep_after_skip = client.get("/api/admin/reports", headers=auth_headers(admin_tok)).get_json()
    assert rep_after_skip["summary"]["tokens_skipped"] == 1


def test_frontend_pages_and_health_endpoint(client):
    assert client.get("/api/health").status_code == 200
    assert client.get("/").status_code == 200
    assert client.get("/admin").status_code == 200


def test_sse_stream_and_broker_events(app, client):
    stream_res = client.get("/api/stream?once=1")
    assert stream_res.status_code == 200
    assert "text/event-stream" in stream_res.content_type
    body = stream_res.get_data(as_text=True)
    assert "event: connected" in body

    broker = app.extensions["queuesense_broker"]
    sub = broker.subscribe()
    try:
        u1 = register_user(client, "Stream User", "9666666661")["token"]
        admin_tok = login_admin(client)
        svc_id = client.get("/api/services").get_json()["services"][0]["id"]

        res = client.post(
            "/api/tokens", json={"service_id": svc_id}, headers=auth_headers(u1)
        )
        assert res.status_code == 201
        ev1 = sub.get(timeout=1.0)
        assert '"token_created"' in ev1

        nxt = client.post(
            f"/api/admin/services/{svc_id}/next", headers=auth_headers(admin_tok)
        )
        assert nxt.status_code == 200
        ev2 = sub.get(timeout=1.0)
        assert '"queue_advanced"' in ev2
    finally:
        broker.unsubscribe(sub)


def test_ten_concurrent_token_requests_unique_and_fast(app, client):
    user_tokens = [
        register_user(client, f"Concurrent {i}", f"97777777{i:02d}")["token"]
        for i in range(10)
    ]
    svc_id = client.get("/api/services").get_json()["services"][0]["id"]

    def take(bearer: str):
        c = app.test_client()
        return c.post("/api/tokens", json={"service_id": svc_id}, headers=auth_headers(bearer))

    with ThreadPoolExecutor(max_workers=10) as pool:
        responses = list(pool.map(take, user_tokens))

    assert [r.status_code for r in responses] == [201] * 10
    assert sorted(r.get_json()["token"]["token_no"] for r in responses) == list(range(1, 11))


def test_postgres_url_parsing_and_transaction_context():
    from db import TransactionContext, parse_postgres_url

    parsed = parse_postgres_url(
        "postgresql://postgres.proj:p%40ss%23word@aws-0-ap-south-1.pooler.supabase.com:6543/postgres?sslmode=require"
    )
    assert parsed["user"] == "postgres.proj"
    assert parsed["password"] == "p@ss#word"
    assert parsed["host"] == "aws-0-ap-south-1.pooler.supabase.com"
    assert parsed["port"] == 6543
    assert parsed["database"] == "postgres"
    assert parsed["ssl_context"] is not None

    executed = []

    class FakeCursor:
        description = [("id",), ("name",)]

        def execute(self, sql, params):
            executed.append((sql, params))

        def fetchone(self):
            if "RETURNING id" in executed[-1][0]:
                return (42,)
            return (1, "General Inquiry")

        def close(self):
            pass

    class FakeConn:
        def cursor(self):
            return FakeCursor()

    tx = TransactionContext(FakeConn(), "postgres")
    new_id = tx.insert("INSERT INTO users (name) VALUES (%s)", ("Alice",))
    assert new_id == 42
    assert executed[-1][0].endswith("RETURNING id")

    row = tx.lock_service_row(1)
    assert row == {"id": 1, "name": "General Inquiry"}
    assert executed[-1][0].endswith("FOR UPDATE")



