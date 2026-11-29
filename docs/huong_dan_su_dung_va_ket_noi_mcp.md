# Hướng dẫn Sử dụng `topstep-chart-app`, Tạo `.env`, Khởi động Server & Kết nối MCP với Antigravity

> Tài liệu này tổng hợp đầy đủ quy trình cấu hình `.env`, khởi động backend/frontend, kết nối Google Antigravity qua MCP, và cách sử dụng toàn bộ công cụ trên terminal `topstep-chart-app` (`MES`, `MNQ`, `MYM`, `MGC`).

---

## 1. Nguyên tắc An toàn Prop Firm (Read-Only Hard Guardrail)

`topstep-chart-app` là terminal phân tích biểu đồ và dữ liệu thị trường **chỉ đọc (Read-Only)**:

- **Không bao giờ đặt/sửa/hủy lệnh**: Backend và MCP server chỉ cho phép các endpoint đọc dữ liệu thị trường và quản lý workspace/biểu đồ cục bộ; toàn bộ API giao dịch/tài khoản bị chặn ở mức kiến trúc và kiểm tra tĩnh (`SEC-001`).
- **Không lộ bí mật ra trình duyệt**: API key, mật khẩu và session secret chỉ nằm trong `.env` phía backend. Endpoint `/api/status` tự động ẩn thông tin nhạy cảm (`SEC-002`).
- **Bind mạng rõ ràng**: Mặc định ứng dụng chỉ lắng nghe trên `127.0.0.1` (loopback) hoặc IP Tailscale cụ thể, không mở wildcard IP ra mạng công cộng (`SEC-003`).
- **Chống rò rỉ tương lai khi Replay (`F08`)**: Khi bật Bar Replay tại mốc `replay_cursor_time`, toàn bộ API/MCP (`get_bars`, `list_chart_objects`, `run_indicator_preview`) đều ẩn thanh nến và vùng dữ liệu có thời gian lớn hơn `replay_cursor_time`.

---

## 2. Tạo file `.env` chứa API Key và Bí mật Hệ thống

Từ thư mục gốc `d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app`, sao chép file mẫu `.env.example` thành `.env`:

```powershell
Copy-Item .env.example .env
```

### 2.1. Sinh `APP_PASSWORD_HASH` (Argon2id) và `APP_SESSION_SECRET`

Chạy lệnh sau bằng Python virtualenv của backend để tạo chuỗi hash Argon2id và khóa phiên ngẫu nhiên:

```powershell
backend\.venv\Scripts\python.exe -c "from argon2 import PasswordHasher; import secrets; print('HASH=' + repr(PasswordHasher().hash('MAT_KHAU_CUA_BAN'))); print('SECRET=' + secrets.token_hex(32))"
```

> [!IMPORTANT]
> Hãy bọc giá trị `APP_PASSWORD_HASH` trong **dấu nháy đơn `'...'`** (ví dụ: `APP_PASSWORD_HASH='$argon2id$v=19$...'`). Điều này giúp cả Python (`load_settings()`) lẫn Docker Compose đọc đúng nguyên chuỗi mà không hiểu nhầm ký tự `$` là biến môi trường.

### 2.2. Cấu hình các biến quan trọng trong `.env`

Mở `.env` và điền các giá trị phù hợp:

```dotenv
# --- App & Auth ---
APP_BIND_HOST=127.0.0.1
APP_PORT=8000
APP_PASSWORD_HASH='$argon2id$v=19$m=65536,t=3,p=4$...'
APP_SESSION_SECRET=<chuoi-hex-64-ky-tu-vua-sinh>
APP_COOKIE_SECURE=false   # Đổi thành true nếu chạy HTTPS qua Tailscale Serve / Reverse Proxy

# --- TopstepX API Credentials (Read-Only Market Data) ---
TOPSTEPX_USERNAME=<ten-dang-nhap-topstepx>
TOPSTEPX_API_KEY=<api-key-topstepx-cua-ban>
TOPSTEPX_BASE_URL=https://api.topstepx.com
TOPSTEPX_RTC_URL=wss://rtc.topstepx.com/hubs/market

# --- Storage (Khuyên dùng đường dẫn tuyệt đối để đồng bộ giữa Backend & MCP Bridge) ---
DATA_DIR=d:/01_DCMvn/Workspace/Lightchart/topstep-chart-app/data

# --- Alerts / Telegram (Tùy chọn) ---
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
ALERT_TTL_SECONDS=90

# --- Chart Agent & Indicator Sandbox (R01) ---
AGENT_ENABLED=true
AGENT_CUSTOM_CODE_ENABLED=false   # Tier 1 Rule Spec JSON mặc định an toàn; chỉ bật true nếu có container runtime
AGENT_SANDBOX_RUNTIME=auto
AGENT_SANDBOX_TIMEOUT_SEC=5.0
AGENT_SANDBOX_MEMORY_LIMIT=256m
AGENT_SANDBOX_CPUS=0.5
```

> [!TIP]
> Khi `DATA_DIR` đặt cố định là `d:/01_DCMvn/Workspace/Lightchart/topstep-chart-app/data`, tiến trình backend đang chạy sẽ ghi file cầu nối `agent_mcp_bridge.json` vào đúng thư mục đó để MCP server của Antigravity tự động phát hiện và đồng bộ trực tiếp với biểu đồ đang mở.

---

## 3. Ba Cách Khởi động Server

### Cách 1: Single-Port SPA (Khuyên dùng hằng ngày trên máy Windows)

Build frontend thành static bundle một lần, sau đó backend FastAPI vừa phục vụ API/WebSocket vừa phục vụ giao diện web tại `http://127.0.0.1:8000`:

```powershell
$ErrorActionPreference = 'Stop'
pnpm --dir frontend build
if ($LASTEXITCODE -ne 0) { throw "Frontend build failed" }

Set-Location backend
.\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
```

> [!WARNING]
> Luôn giữ `--workers 1` vì trạng thái WebSocket, Replay cursor, CommandService và `McpLocalBridge` nằm trong bộ nhớ của tiến trình chính.

### Cách 2: Chế độ Phát triển (Dev HMR)

Chạy 2 terminal song song để sửa code frontend thấy cập nhật tức thì:

- **Terminal 1 (Backend `:8000`)**:
  ```powershell
  Set-Location backend
  .\.venv\Scripts\python.exe -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1 --reload
  ```
- **Terminal 2 (Frontend Vite `:5173`)**:
  ```powershell
  pnpm --dir frontend dev
  ```
  Truy cập trình duyệt tại `http://127.0.0.1:5173`. Backend tự động cho phép CORS/origin của `:5173` ở chế độ loopback.

### Cách 3: Docker Compose + Truy cập từ xa qua Tailscale (24/7 Home Host)

Chi tiết triển khai service nền và HTTPS proxy xem thêm trong [SETUP.md](file:///d:/01_DCMvn/Workspace/Lightchart/topstep-chart-app/SETUP.md). Quy trình nhanh:

```powershell
docker compose up -d --build
# Nếu dùng Tailscale Serve để bọc HTTPS:
tailscale serve --bg http://127.0.0.1:8000
```

Khi dùng HTTPS qua Tailscale, đặt `APP_COOKIE_SECURE=true` trong `.env`.

---

## 4. Kết nối Google Antigravity với MCP Server (`topstep-chart`)

Antigravity đọc cấu hình MCP toàn cục tại `C:\Users\Admin\.gemini\config\mcp_config.json` (giao thức `stdio`).

### 4.1. Hai chế độ hoạt động của MCP Server

| Chế độ | Tham số CLI | Khi nào dùng | Dữ liệu & Đồng bộ |
| :--- | :--- | :--- | :--- |
| **Live Bridge (Mặc định)** | `--data-dir <path>` | Server FastAPI đang chạy | MCP đọc `agent_mcp_bridge.json` trên `127.0.0.1` để đọc/vẽ **trực tiếp lên biểu đồ đang mở** (kèm Undo/Redo & `409` revision check). |
| **Standalone** | `--data-dir <path> --standalone` | Không cần bật web server | MCP tự khởi tạo `ChartContextService` từ SQLite/Parquet cục bộ (không gắn trực tiếp vào UI web đang mở). |

### 4.2. Cấu hình `C:\Users\Admin\.gemini\config\mcp_config.json`

Mở `C:\Users\Admin\.gemini\config\mcp_config.json` và thêm entry `topstep-chart` vào object `"mcpServers"` (giữ nguyên các MCP server khác nếu đã có):

```json
{
  "mcpServers": {
    "topstep-chart": {
      "command": "d:\\01_DCMvn\\Workspace\\Lightchart\\topstep-chart-app\\backend\\.venv\\Scripts\\python.exe",
      "args": [
        "-m",
        "app.mcp.server",
        "--data-dir",
        "d:\\01_DCMvn\\Workspace\\Lightchart\\topstep-chart-app\\data"
      ],
      "env": {
        "PYTHONPATH": "d:\\01_DCMvn\\Workspace\\Lightchart\\topstep-chart-app\\backend",
        "DATA_DIR": "d:\\01_DCMvn\\Workspace\\Lightchart\\topstep-chart-app\\data"
      }
    }
  }
}
```

> [!NOTE]
> Nếu bạn chạy backend bằng **Docker Compose** (đặc biệt trên Linux, nơi container chạy dưới `appuser` UID `10001` và ghi `agent_mcp_bridge.json` với quyền `0600`), hãy gọi MCP trực tiếp bên trong container để giữ nguyên bảo vệ token mà vẫn cùng UID:
> `"command": "docker"`, `"args": ["compose", "-f", "d:\\01_DCMvn\\Workspace\\Lightchart\\topstep-chart-app\\docker-compose.yml", "exec", "-T", "-w", "/app/backend", "topstep-chart-app", "/app/backend/.venv/bin/python", "-m", "app.mcp.server", "--data-dir", "/app/data"]`.

### 4.3. Kiểm tra kết nối

1. Đảm bảo backend `topstep-chart-app` đang chạy (để kích hoạt Live Bridge; sau khi backend lên, kiểm tra sự tồn tại của `data\agent_mcp_bridge.json`).
2. Trong Antigravity IDE, mở **Additional Options (`...`) > MCP Servers** để refresh/kiểm tra `topstep-chart` hiển thị đủ **12 tools**.
3. Hoặc kiểm tra nhanh trong terminal bằng JSON-RPC `initialize` / `tools/list`:

```powershell
$env:PYTHONPATH = "d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\backend"
'{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}' | backend\.venv\Scripts\python.exe -m app.mcp.server --data-dir d:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\data --standalone
```

---

## 5. Hướng dẫn Sử dụng Toàn bộ Công cụ trên Terminal

1. **Đăng nhập & Kết nối Market Feed (`MES`, `MNQ`, `MYM`, `MGC`)**:
   - Đăng nhập bằng mật khẩu gốc tương ứng với `APP_PASSWORD_HASH` (chế độ single-user).
   - Thanh trạng thái hiển thị kết nối SignalR Market Hub, contract hiện tại (chọn qua Watchlist / Symbol Search), và nút **Live** / **Replay**.
2. **Multi-Pane Layout (1–8 Pane) & `SYNC IN LAYOUT`**:
   - Chuyển đổi bố cục 1, 2, 3, 4, 6 hoặc 8 pane từ Layout Selector.
   - Bật/tắt 5 chế độ đồng bộ giữa các pane: **Symbol**, **Timeframe/Interval**, **Crosshair**, **Time Scroll/Range**, và **Replay Cursor**.
3. **Công cụ Vẽ & Undo/Redo (`CommandService`)**:
   - Hỗ trợ các công cụ vẽ trên biểu đồ LWC v5: **Trend Line**, **Horizontal Line**, **Fibonacci Retracement**, **Long/Short Box**, **Rectangle / Zone**, **Text Callout**.
   - Mỗi đối tượng gắn `{ id, revision, created_by }`. Mọi thao tác từ người dùng hoặc Agent đều đi qua `CommandService` nên hỗ trợ **Undo (`Ctrl+Z`) / Redo (`Ctrl+Y`)** và phát hiện xung đột phiên bản (`409`).
4. **Bar Replay (`F08`)**:
   - Chuyển sang chế độ Replay, chọn thanh nến bắt đầu trên biểu đồ hoặc nhập mốc thời gian.
   - Điều khiển **Play / Pause**, **Step (+1 bar)**, và tốc độ phát lại (`1x`, `2x`, `5x`, `10x`). Dữ liệu tương lai sau `replay_cursor_time` bị ẩn hoàn toàn ở cả UI lẫn MCP.
5. **Backtest Python Engine (`ICT FVG + Sweep`)**:
   - Mở ngăn **Backtest**, chọn `root_symbol`, khoảng ngày, `timeframe` (`1m`, `5m`, `15m`, `1h`), `risk_per_trade`, `rr_target` và chạy job.
   - Kết quả hiển thị các chỉ số hiệu năng (Win Rate, Profit Factor, Max Drawdown, Expectancy), Equity Curve, Trade List và overlay các vùng FVG / Sweep lên biểu đồ.
6. **Price Alerts & Telegram**:
   - Tạo cảnh báo giá theo contract + điều kiện cắt lên/cắt xuống. Khi thỏa điều kiện, backend lưu sự kiện vào SQLite, đẩy thông báo WebSocket tới UI và gửi Telegram Bot (nếu đã điền token/chat ID trong `.env`).
7. **Chart Agent Drawer & Quy trình Indicator 3 bước (`Validate → Preview → Apply`)**:
   - Mở **Agent Drawer** trên giao diện để xem ngữ cảnh đồng bộ theo thời gian thực (`active_pane_id`, `contract_id`, `timeframe`, `visible_time_range`, `selected_object_ids`), danh sách đối tượng do Agent vẽ (`created_by: "agent"`), và các indicator đang gắn trên pane.
   - Quy trình an toàn **Tier 1 (Rule Spec JSON)**:
     1. **Validate (`validate_indicator`)**: Kiểm tra schema Rule Spec, tham số hợp lệ, và ràng buộc `repaint_allowed=false` / `confirmation_timing`.
     2. **Preview (`run_indicator_preview`)**: Chạy thử trên dải nến hiện tại (tôn trọng `replay_cursor_time`), xem trước line/histogram/zone.
     3. **Apply (`apply_indicator`)**: Gắn indicator vào pane (`overlay` cùng thang giá hoặc `oscillator` ở thang riêng phía dưới). Có thể gỡ bất kỳ lúc nào bằng `remove_indicator`.
   - **Tier 2 (`AGENT_CUSTOM_CODE_ENABLED=true`)**: Chỉ chạy mã Python tùy biến bên trong container cô lập (`--network=none`, read-only rootfs, không mount `.env`/SQLite/Parquet). Nếu không có Docker/container runtime đạt chuẩn, hệ thống tự từ chối chạy (**fail closed**).

---

## 6. Danh mục 12 MCP Tools & Prompt Mẫu trong Antigravity

| Nhóm | Tool Name | Chức năng chính | Tham số đáng chú ý |
| :--- | :--- | :--- | :--- |
| **Đọc ngữ cảnh** | `get_chart_context` | Lấy pane đang active, symbol, timeframe, replay cursor, visible range, danh sách indicators | `workspace_id`, `pane_id` |
| **Đọc dữ liệu giá** | `get_bars` | Lấy dữ liệu OHLCV của contract/timeframe (tự động cắt theo `replay_cursor_time`) | `contract_id`, `timeframe`, `limit`, `from_time`, `to_time` |
| **Đọc đối tượng vẽ** | `list_chart_objects` | Liệt kê drawing objects trên pane (`created_by`, `revision`, `coordinates`) | `pane_id`, `include_deleted` |
| **Đọc vùng chọn** | `get_selected_objects` | Lấy chi tiết các drawing objects người dùng đang chọn trên biểu đồ | `pane_id` |
| **Tạo đối tượng vẽ** | `create_chart_objects` | Tạo mới line/box/zone/callout do Agent vẽ (`created_by: "agent"`) | `pane_id`, `objects`, `idempotency_key` |
| **Sửa đối tượng vẽ** | `update_chart_objects` | Cập nhật tọa độ/style/metadata với khóa lạc quan `expected_revision` | `pane_id`, `updates` (`object_id`, `expected_revision`, ...) |
| **Xóa đối tượng vẽ** | `delete_chart_objects` | Xóa mềm drawing objects qua `CommandService` (hỗ trợ Undo trên UI) | `pane_id`, `deletions` (`object_id`, `expected_revision`) |
| **Chụp ảnh tham khảo** | `capture_chart` | Tạo snapshot ảnh PNG hiện trạng biểu đồ để hỗ trợ trực quan | `pane_id` |
| **Kiểm tra Indicator** | `validate_indicator` | Kiểm tra hợp lệ Rule Spec JSON (Tier 1) hoặc payload sandbox (Tier 2) | `spec` |
| **Chạy thử Indicator** | `run_indicator_preview` | Xem trước output indicator (series/zones) không làm thay đổi pane | `pane_id`, `spec`, `limit` |
| **Áp dụng Indicator** | `apply_indicator` | Gắn indicator đã validate lên pane active | `pane_id`, `spec` |
| **Gỡ Indicator** | `remove_indicator` | Gỡ indicator khỏi pane theo `indicator_id` | `pane_id`, `indicator_id` |

### Ví dụ Prompt Tiếng Việt Gửi cho Antigravity

- *"Hãy gọi `get_chart_context` và `get_bars` cho pane đang mở, xác định các vùng Swing High / Swing Low gần nhất và vẽ 2 horizontal lines đánh dấu thanh khoản bằng `create_chart_objects`."*
- *"Kiểm tra `get_selected_objects` trên biểu đồ hiện tại, giữ nguyên vùng giá đó nhưng đổi màu sang cam và thêm chú thích 'Asia High Sweep' bằng `update_chart_objects`."*
- *"Thiết kế một Rule Spec JSON cho EMA 20 cắt EMA 50 với `repaint_allowed: false`, gọi lần lượt `validate_indicator`, `run_indicator_preview`, nếu không có lỗi thì `apply_indicator` lên pane hiện tại."*
