"""Application configuration for QueueSense."""

import os


class Config:
    """Configuration loaded from environment variables with sensible local defaults."""

    SECRET_KEY = os.environ.get("QUEUESENSE_SECRET_KEY", "queuesense-dev-secret-change-in-prod")
    TOKEN_TTL_SECONDS = int(os.environ.get("QUEUESENSE_TOKEN_TTL", str(60 * 60 * 24)))

    IS_VERCEL = bool(os.environ.get("VERCEL"))

    # PostgreSQL / Supabase connection URL (e.g. postgresql://user:pass@host:5432/postgres)
    DATABASE_URL = (
        os.environ.get("DATABASE_URL")
        or os.environ.get("POSTGRES_URL")
        or os.environ.get("POSTGRES_URL_NON_POOLING")
        or ""
    ).strip()

    # Database mode: "auto" (Postgres if DATABASE_URL set, else MySQL, else SQLite),
    # or explicitly "postgres", "mysql", or "sqlite"
    if DATABASE_URL:
        _default_backend = "postgres"
    elif IS_VERCEL and not os.environ.get("MYSQL_HOST"):
        _default_backend = "sqlite"
    else:
        _default_backend = "auto"
    DB_BACKEND = os.environ.get("QUEUESENSE_DB_BACKEND", _default_backend).lower()

    # MySQL configuration
    MYSQL_HOST = os.environ.get("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "3306"))
    MYSQL_USER = os.environ.get("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "")
    MYSQL_DATABASE = os.environ.get("MYSQL_DATABASE", "queuesense")

    # SQLite fallback path (Vercel's deployment filesystem is read-only outside /tmp)
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    _default_sqlite_path = (
        "/tmp/queuesense.db" if IS_VERCEL else os.path.join(BASE_DIR, "queuesense.db")
    )
    SQLITE_PATH = os.environ.get("QUEUESENSE_SQLITE_PATH", _default_sqlite_path)

    # Default admin seed credentials (override in production via environment variables)
    DEFAULT_ADMIN_USERNAME = os.environ.get("QUEUESENSE_ADMIN_USER", "admin")
    DEFAULT_ADMIN_PASSWORD = os.environ.get("QUEUESENSE_ADMIN_PASSWORD", "admin123")
