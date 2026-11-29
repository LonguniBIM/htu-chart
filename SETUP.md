# 24/7 Self-Hosted Home Host + Tailscale Setup Guide

`topstep-chart-app` is a **100% read-only** futures charting, Bar Replay, Python Backtest, and Telegram alerting terminal for **MES, MNQ, MYM, and MGC**.

Running the terminal on your own 24/7 home host (PC, Mini PC, or Raspberry Pi) over your residential IP and accessing it remotely through **Tailscale VPN** ensures:

- **CME Non-Professional & Prop Firm Compliance**: All TopstepX connections originate from your single residential IP with a single user, zero order-routing endpoints, and zero shared/cloud VPS IP addresses.
- **Zero Open Router Ports**: Never forward ports on your home router and never bind the server to a wildcard interface.

---

## 1. Generate Caller Authentication Credentials

The web terminal is protected by a single-user Argon2id password gate (`HttpOnly` + `SameSite=Strict` session cookies, `X-CSRF-Token`, and `Host`/`Origin` allowlists).

Generate an Argon2id hash locally using `backend/.venv`:

```bash
cd topstep-chart-app/backend
uv run python -c "from argon2 import PasswordHasher; print(PasswordHasher().hash('replace-with-strong-passphrase'))"
```

Generate a 32+ byte random session secret:

```bash
uv run python -c "import secrets; print(secrets.token_urlsafe(48))"
```

---

## 2. Configure `.env` (Loopback + Tailscale Bind)

Copy `.env.example` to `.env` (never commit `.env`):

```bash
cp .env.example .env
```

Find your home host's Tailscale IPv4 address (for example `100.64.12.34`):

```bash
tailscale ip -4
```

### Option A: Tailscale Serve HTTPS (Recommended for Mobile/Remote Access)

Keep the backend bound strictly to loopback (`127.0.0.1`) and let Tailscale Serve terminate TLS for your tailnet:

```dotenv
APP_ENV=production
APP_BIND_HOST=127.0.0.1
APP_PORT=8000
APP_COOKIE_SECURE=true
APP_ALLOWED_HOSTS=127.0.0.1,localhost,my-mini-pc.tailnet-name.ts.net
APP_ALLOWED_ORIGINS=https://my-mini-pc.tailnet-name.ts.net
APP_PASSWORD_HASH=<argon2id-hash>
APP_SESSION_SECRET=<random-secret>
```

Enable Tailscale Serve in the background:

```bash
tailscale serve --bg http://127.0.0.1:8000
```

### Option B: Direct Tailscale Interface Bind (HTTP inside WireGuard Tunnel)

If you prefer connecting directly to `http://100.x.y.z:8000` inside your private Tailscale tunnel without Tailscale Serve:

```dotenv
APP_ENV=production
APP_BIND_HOST=100.64.12.34
APP_PORT=8000
APP_COOKIE_SECURE=false
APP_ALLOWED_HOSTS=100.64.12.34,127.0.0.1,localhost
APP_ALLOWED_ORIGINS=http://100.64.12.34:8000,http://127.0.0.1:8000
APP_PASSWORD_HASH=<argon2id-hash>
APP_SESSION_SECRET=<random-secret>
```

> **Security Rule (`SEC-003`)**: Never bind to an unspecified wildcard address. Always bind explicitly to `127.0.0.1` or your Tailscale `100.x.y.z` IP.
>
> **Docker `HEALTHCHECK` & `HostOriginMiddleware` Note**: Always include your `APP_BIND_HOST` literal (e.g., `100.64.12.34`, `127.0.0.1`, or `[::1]`) in `APP_ALLOWED_HOSTS` alongside any MagicDNS hostname (`my-mini-pc.tailnet-name.ts.net`), because the container `HEALTHCHECK` probes `http://${APP_BIND_HOST}:${APP_PORT}/api/health`.

---

## 3. Running 24/7 with Docker Compose

Build and start from `topstep-chart-app/` (the Compose build context automatically uses the parent workspace `..` so `lightweight-charts/` and `topstep-chart-app/` are both included, while `Dockerfile.dockerignore` keeps host `.venv`, `node_modules`, `.env*`, and `data/` out of build layers):

```bash
cd topstep-chart-app
docker compose up -d --build
```

`docker-compose.yml` mounts the persistent named volume `topstep_data:/app/data` so Parquet/SQLite storage automatically inherits container user `appuser` (`10001:10001`) ownership without host permission errors.

Inspect or back up `topstep_data`:

```bash
docker volume inspect topstep-chart-app_topstep_data
docker run --rm -v topstep-chart-app_topstep_data:/data -v "$PWD":/backup alpine tar czf /backup/topstep-data-backup.tgz -C /data .
```

If you prefer a host bind mount (`./data:/app/data`) on Linux, pre-create and chown it to UID/GID `10001:10001` before starting Compose:

```bash
mkdir -p ./data
sudo chown -R 10001:10001 ./data
```

Check health and logs:

```bash
docker compose ps
docker compose logs -f topstep-chart-app
```

---

## 4. Running Natively (Single-Worker `--workers 1`)

The backend maintains a single SignalR Market Hub connection, single-writer Parquet/SQLite stores, and a bounded `ProcessPoolExecutor(max_workers=1)` backtest worker. **Always run with `--workers 1`** (enforced by `python -m app.main`).

### Build Frontend Bundle

```bash
cd topstep-chart-app/frontend
pnpm install --frozen-lockfile
pnpm build
```

### Linux `systemd` Service Example (`/etc/systemd/system/topstep-chart.service`)

```ini
[Unit]
Description=TopstepX Read-Only Futures Terminal
After=network-online.target tailscaled.service
Wants=network-online.target

[Service]
Type=simple
User=trader
WorkingDirectory=/opt/workspace/topstep-chart-app/backend
EnvironmentFile=/opt/workspace/topstep-chart-app/.env
ExecStart=/opt/workspace/topstep-chart-app/backend/.venv/bin/python -m uvicorn app.main:app --host ${APP_BIND_HOST} --port ${APP_PORT} --workers 1
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

### Windows Native Service (NSSM / Task Scheduler)

1. Point the working directory to `topstep-chart-app\backend`.
2. Run `.venv\Scripts\python.exe -m app.main` (which starts `uvicorn` with `workers=1` bound to `APP_BIND_HOST` and `APP_PORT`).
3. Ensure `.env` lives at `topstep-chart-app\.env`.

---

## 5. Operations, Key Rotation & Kill-Switch

- **TopstepX API Key Rotation**: Set `TOPSTEPX_KEY_UPDATED_AT=YYYY-MM-DD`, `KEY_ROTATION_DAYS=30`, and `KEY_ROTATION_ENFORCE=false` (or `true` to hard-block stale keys). The terminal warns automatically when rotation is due.
- **Backtest Kill-Switch (`R02`)**: Set `BACKTEST_ENABLED=false` in `.env` and restart to reject new `POST /api/backtest` submissions with HTTP `503` while keeping live charting and alerts running.
- **Telegram Weekend Test**: Configure `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` in `.env` and use `/api/alerts` rules for live ICT FVG / Sweep notifications.

---

## 6. Chart Agent Workspace & Antigravity MCP Setup

The **Chart Agent Workspace** lets Antigravity (or any local MCP stdio client) inspect live chart state, manage revisioned drawings through `CommandService`, and validate/preview/apply indicators while remaining **100% read-only** toward TopstepX.

### Single-Quoted `APP_PASSWORD_HASH` in `.env`

Always wrap your Argon2id hash in **single quotes** inside `topstep-chart-app/.env`:

```dotenv
APP_PASSWORD_HASH='$argon2id$v=19$m=65536,t=3,p=4$...'
```

Argon2id hashes contain `$` delimiters; single quotes prevent Docker Compose from expanding `$argon2id`, `$v`, `$m`, etc. as empty environment variables while `load_settings()` (`pydantic-settings`) still parses the exact hash cleanly.

### Agent Defaults & Kill-Switches in `.env`

```dotenv
AGENT_ENABLED=true
AGENT_CUSTOM_CODE_ENABLED=false
AGENT_SANDBOX_RUNTIME=auto
```

- `AGENT_ENABLED=true` enables `/api/agent/*` routes and the 12 MCP tools (set `false` to disable both with HTTP `503` / MCP `agent_disabled`).
- `AGENT_CUSTOM_CODE_ENABLED=false` keeps Tier 2 arbitrary Python disabled by default (`403 sandbox_disabled`), leaving the safe Tier 1 declarative **Rule Spec DSL** active. Only set `true` if a `docker` or `podman` runtime is available on the host for the isolated `--network=none --read-only` Tier 2 container sandbox.

### Live `McpLocalBridge` Sync (`DATA_DIR`, `--workers 1` & `0600` UID Alignment)

During FastAPI startup (single-worker `--workers 1`), `McpLocalBridge` binds strictly to `127.0.0.1:0` (`SEC-003`) and atomically writes `<DATA_DIR>/agent_mcp_bridge.json` with mode `0600` (on POSIX) containing a per-process random authentication token (removed on shutdown).

Because `0600` restricts bridge token access to the owning OS UID and `.env.example` defaults `DATA_DIR=./data` (which resolves relative to the backend's `topstep-chart-app/backend` working directory as `backend/data`), align `DATA_DIR` and UID ownership using one of the following modes:

- **Option A — Host Native Backend (Recommended for host `mcp_config.json`)**:
  1. Run the FastAPI backend natively (`--workers 1`) under the **same OS user account** as Antigravity so the MCP stdio process shares UID ownership of `0600` `agent_mcp_bridge.json`.
  2. Set an **absolute** `DATA_DIR=/path/to/topstep-chart-app/data` in `topstep-chart-app/.env` **before** starting the native backend, and configure `"command"`, `"args"` (`--data-dir`), and `"env"` (`PYTHONPATH` pointing to `topstep-chart-app/backend` plus matching `DATA_DIR`) in `mcp_config.json` (required because `uv sync --no-install-project` does not install `app` globally into site-packages).
- **Option B — Docker Compose Live Bridge (`topstep-chart-app` service, UID `10001`)**:
  - The container (`Dockerfile`) runs as `appuser` (UID `10001`) with `DATA_DIR=/app/data`, so a different host UID (e.g., UID `1000`) cannot read `0600` `agent_mcp_bridge.json` even across a host bind mount.
  - Keep `0600` intact and launch the MCP stdio server **inside** the running `topstep-chart-app` container via `docker compose -f /path/to/topstep-chart-app/docker-compose.yml exec -T -w /app/backend topstep-chart-app /app/backend/.venv/bin/python -m app.mcp.server --data-dir /app/data`.
- **Option C — `--standalone` Offline Mode**:
  - `python -m app.mcp.server --data-dir /path/to/topstep-chart-app/data --standalone` starts an isolated local `SqliteStore`/`ParquetStore`/`ChartContextService` against a readable local `DATA_DIR` when the backend server is offline (no live browser/WebSocket sync).

### Example `~/.gemini/config/mcp_config.json` Entries

#### Native Host Backend (`DATA_DIR=/path/to/topstep-chart-app/data` set in `.env`, same OS UID)

```json
{
  "mcpServers": {
    "topstep-chart": {
      "command": "/path/to/topstep-chart-app/backend/.venv/bin/python",
      "args": [
        "-m",
        "app.mcp.server",
        "--data-dir",
        "/path/to/topstep-chart-app/data"
      ],
      "env": {
        "PYTHONPATH": "/path/to/topstep-chart-app/backend",
        "DATA_DIR": "/path/to/topstep-chart-app/data"
      }
    }
  }
}
```

*(On Windows, use forward slashes in `.env` — e.g. `DATA_DIR=C:/path/to/topstep-chart-app/data` — to avoid `python-dotenv` backslash escape issues, set `"command"` to `C:\\path\\to\\topstep-chart-app\\backend\\.venv\\Scripts\\python.exe`, pass `C:\\path\\to\\topstep-chart-app\\data` to `--data-dir`, and set `"PYTHONPATH": "C:\\path\\to\\topstep-chart-app\\backend"` and `"DATA_DIR": "C:\\path\\to\\topstep-chart-app\\data"` in `"env"`; append `"--standalone"` to `"args"` only when intentionally running offline without the live FastAPI server.)*

#### Docker Compose Backend (`topstep-chart-app` service, UID `10001`)

```json
{
  "mcpServers": {
    "topstep-chart": {
      "command": "docker",
      "args": [
        "compose",
        "-f",
        "/path/to/topstep-chart-app/docker-compose.yml",
        "exec",
        "-T",
        "-w",
        "/app/backend",
        "topstep-chart-app",
        "/app/backend/.venv/bin/python",
        "-m",
        "app.mcp.server",
        "--data-dir",
        "/app/data"
      ]
    }
  }
}
```

> **Compliance & Bind Reminders (`SEC-001`, `SEC-003`)**:
> - `SEC-001`: No MCP tool, HTTP route, or SignalR hub may ever call TopstepX order, position, or user-hub endpoints or mutate live broker orders.
> - `SEC-003`: Never bind FastAPI or the local MCP bridge to an unspecified wildcard IP address; always bind explicitly to `127.0.0.1` or your Tailscale interface IP.
