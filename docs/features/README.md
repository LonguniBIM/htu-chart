# Feature Map — `topstep-chart-app`

> User-centric sitemap linking features, entry points, verification paths, and `F01–F08` / `R01–R06` invariants. Update this map in the same commit as any UI, route, or contract change.

| # | Feature Area | Phase | Key Audit Findings | Spec File |
| :--- | :--- | :--- | :--- | :--- |
| 01 | Market Data, Parquet Cache, Auth & Security | Phase 1 | `F01, F02, F04, F05, R03, R04, R05` | [01-market-data-security.md](./01-market-data-security.md) |
| 02 | Live SignalR Feed, WS Broadcast & Telegram Outbox | Phase 2 | `F01, F03, F07, R06` (`NC-12`, `NC-13`) | [02-live-signalr-telegram.md](./02-live-signalr-telegram.md) |
| 03 | Multi-Pane Chart Workspace, Custom Interval Bar, Chart Settings & 5 Sync Toggles | Phase 3 (`VERIFIED`) | `F01, F04, F06, SEC-001, SEC-002, SLOP-002`, SQLite persistence via `/api/chart-settings` (`user_preferences` + `chart_setting_templates`) for Chart Settings, Custom Intervals (`7h`...), flags & named templates, Default Interval Bar (`5m`, `15m`, `45m`, `135m`, `405m`, `D`) + Custom Interval popover with CME Globex resampling, Empty-Chart Context Menu (`Alt+R` reset, Copy price, Cursor lock, Object tree, Remove all drawings/indicators, Hide bar marks), bottom-right Price Scale `A` Auto Fit toggle + 4-tab fixed draggable Chart Settings (`Symbol`, `Status line`, `Scales and lines`, `Canvas`) | [03-chart-layout-sync.md](./03-chart-layout-sync.md) |
| 04 | Interactive Drawing Primitives (`path`, `vline`, `rectangle`, `trendline`, ...), TradingView Settings Palette & Command Service | Phase 4 (`VERIFIED`) | `F01, F06, R06, SEC-001, SEC-002, ARCH-004, SLOP-002`, unified `revision` OCC + Undo/Redo, Floating Toolbar + Context Menu + viewport-fixed draggable Tabbed Settings (`Inputs`/`Style`/`Visibility` for Positions; `Style`/`Text`/`Coordinates`/`Visibility` for lines/`path`/boxes), multi-click `path` polyline with arrow endpoints, transparent opaque labels, `VL` tool below `HL` (OB/FVG hidden on toolbar) + `/api/drawings/templates` + `Shift` 45° + `Ctrl` Magnet invert | [04-drawings-command-service.md](./04-drawings-command-service.md) |
| 05 | Bar Replay, Backtest Engine (`ICT FVG+Sweep`) & 24/7 Kit | Phase 5 (`VERIFIED`) | `F01, F08, R02, SEC-001..003, ARCH-001, ARCH-004, ARCH-005, SLOP-002` | [05-replay-backtest-ops.md](./05-replay-backtest-ops.md) |
| 06 | Chart Agent Workspace, MCP & Isolated Indicator Sandbox | Phase 6 (`VERIFIED`) | `F01, F04, F05, F08, R01, R02, R05, R06, SEC-001..003, ARCH-001, ARCH-004, SLOP-002`, 9 Tier 1 presets including `session_breaks` (CME Globex 18:00 ET vertical breaks), auto-resampling for custom intervals, & SQLite `agent_indicators` persistence across restarts | [06-chart-agent-mcp.md](./06-chart-agent-mcp.md) |

## Cross-Cutting Invariants
- **Hard Read-Only Prop Firm**: Zero `/api/Order/*`, `/api/Position/*`, `/hubs/user`.
- **Upstream Fork Cleanliness**: `../lightweight-charts/` stays untouched; only consume `../lightweight-charts/dist/lightweight-charts.standalone.production.js`.
