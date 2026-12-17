# QueueSense

A web-based smart queue management system built with **Python (Flask)**, **MySQL** (with an automatic **SQLite** fallback for local zero-setup testing), and responsive **HTML / CSS / JavaScript**.

## Features

- **User Portal (`/`)**:
  - Quick check-in with **Name & Phone** only, or full **Register / Login** with password.
  - Browse service categories with live queue length, current token, and estimated wait time.
  - Generate a digital token in 3 steps or fewer (1 active token per user per service).
  - Track live token status (`waiting`, `serving`, `completed`, `cancelled`, `skipped`), people ahead, and estimated wait (`people ahead × avg service time`), or cancel a token.
  - Auto-refreshes every **5 seconds**.
- **Admin Dashboard (`/admin`)**:
  - Secure admin login (default local dev credentials: `admin` / `admin123`).
  - View each service queue live, call next token, complete or skip tokens.
  - Pause/resume a service queue, reset a queue (marks active tokens `cancelled` without deleting history), and configure average service time.
  - Daily report view (`tokens served`, `average wait`, per-service breakdown).

## Project Structure

```text
queuesense/
├── app.py                  # Flask REST API & static file server
├── config.py               # Environment configuration
├── db.py                   # MySQL + SQLite fallback database layer
├── schema.sql              # MySQL schema DDL
├── requirements.txt        # Python dependencies
├── static/
│   ├── index.html          # User portal
│   ├── admin.html          # Admin dashboard
│   ├── css/styles.css      # Responsive styles
│   └── js/
│       ├── api.js          # Shared API client & polling config
│       ├── user.js         # User portal logic
│       └── admin.js        # Admin dashboard logic
└── tests/
    └── test_queuesense.py  # Automated pytest suite
```

## Quick Start

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. *(Optional)* Configure MySQL environment variables (if omitted and no local MySQL Server is running, QueueSense automatically uses `queuesense.db` via SQLite):
   ```powershell
   $env:QUEUESENSE_DB_BACKEND="mysql"
   $env:MYSQL_HOST="127.0.0.1"
   $env:MYSQL_PORT="3306"
   $env:MYSQL_USER="root"
   $env:MYSQL_PASSWORD="your-password"
   $env:MYSQL_DATABASE="queuesense"
   ```
   You can also pre-create the schema using `schema.sql` (`mysql -u root -p < schema.sql`).
3. Run the application:
   ```bash
   python app.py
   ```
4. Open in your browser:
   - User Portal: `http://127.0.0.1:5000/`
   - Admin Dashboard: `http://127.0.0.1:5000/admin`

## Running Tests

```bash
pytest -v
```
