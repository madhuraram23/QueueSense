"""Application configuration for QueueSense."""

import os


class Config:
    """Configuration loaded from environment variables with sensible local defaults."""

    SECRET_KEY = os.environ.get("QUEUESENSE_SECRET_KEY", "queuesense-dev-secret-change-in-prod")
    TOKEN_TTL_SECONDS = int(os.environ.get("QUEUESENSE_TOKEN_TTL", str(60 * 60 * 24)))

    # Database mode: "auto" (try MySQL first, fall back to SQLite), "mysql", or "sqlite"
    DB_BACKEND = os.environ.get("QUEUESENSE_DB_BACKEND", "auto").lower()

    # MySQL configuration
    MYSQL_HOST = os.environ.get("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = int(os.environ.get("MYSQL_PORT", "3306"))
    MYSQL_USER = os.environ.get("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.environ.get("MYSQL_PASSWORD", "")
    MYSQL_DATABASE = os.environ.get("MYSQL_DATABASE", "queuesense")

    # SQLite fallback path (used when MySQL is unavailable or DB_BACKEND=sqlite)
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    SQLITE_PATH = os.environ.get(
        "QUEUESENSE_SQLITE_PATH",
        os.path.join(BASE_DIR, "queuesense.db"),
    )

    # Default admin seed credentials (override in production via environment variables)
    DEFAULT_ADMIN_USERNAME = os.environ.get("QUEUESENSE_ADMIN_USER", "admin")
    DEFAULT_ADMIN_PASSWORD = os.environ.get("QUEUESENSE_ADMIN_PASSWORD", "admin123")
