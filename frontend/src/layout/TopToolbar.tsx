import type { StatusResponse } from "../api/types";
import type { WsConnectionState } from "../api/wsClient";
import { useLayoutStore } from "../store/layoutStore";
import { LayoutPicker } from "./LayoutPicker";
import { SyncControls } from "./SyncControls";

export interface TestTelegramFeedback {
  ok: boolean;
  message: string;
  detail?: string;
}

export interface TopToolbarProps {
  wsState: WsConnectionState;
  statusData: StatusResponse | null;
  contractsPendingRetry: boolean;
  loadError: string | null;
  onSelectLayout: (layoutId: string) => void;
  onRetryContracts: () => void;
  onLogout: () => void;
  isReplayOpen?: boolean | undefined;
  onToggleReplay?: (() => void) | undefined;
  isBacktestOpen?: boolean | undefined;
  onToggleBacktest?: (() => void) | undefined;
  isAgentOpen?: boolean | undefined;
  onToggleAgent?: (() => void) | undefined;
  isResearchOpen?: boolean | undefined;
  onToggleResearch?: (() => void) | undefined;
  onToggleScanner?: ((nextEnabled: boolean) => void) | undefined;
  scannerToggleInFlight?: boolean | undefined;
  onResumeFeed?: (() => void) | undefined;
  feedResumeInFlight?: boolean | undefined;
  onTestTelegram?: (() => void) | undefined;
  testTelegramInFlight?: boolean | undefined;
  testTelegramFeedback?: TestTelegramFeedback | null | undefined;
}

function formatFeedStatusTooltip(
  statusData: StatusResponse | null,
  isFeedPaused: boolean,
  pauseReason: string | null,
): string | undefined {
  if (isFeedPaused) {
    return pauseReason ?? "Feed paused";
  }

  const lines: string[] = [];
  const contracts = Object.values(statusData?.contracts ?? {}).sort((a, b) => {
    const labelA = (a.root_symbol ?? a.contract_id).toUpperCase();
    const labelB = (b.root_symbol ?? b.contract_id).toUpperCase();
    if (labelA < labelB) {
      return -1;
    }
    if (labelA > labelB) {
      return 1;
    }
    if (a.contract_id < b.contract_id) {
      return -1;
    }
    if (a.contract_id > b.contract_id) {
      return 1;
    }
    return 0;
  });

  for (const c of contracts) {
    const label = c.root_symbol ?? c.contract_id;
    const gapSuffix =
      typeof c.unresolved_gaps === "number" && c.unresolved_gaps > 0
        ? ` (gaps: ${c.unresolved_gaps})`
        : "";
    lines.push(`${label}: ${c.state}${gapSuffix}`);
  }

  if (lines.length === 0) {
    return undefined;
  }
  return lines.join("\n");
}

function formatScannerStatusSummary(statusData: StatusResponse | null): {
  enabled: boolean;
  label: string;
  className: string;
  tooltip: string;
} {
  const scanner = statusData?.scanner;
  const alerts = statusData?.alerts;
  const hasScannerInfo = scanner !== undefined || alerts !== undefined;
  const enabled =
    hasScannerInfo &&
    (scanner?.enabled ?? true) &&
    (alerts?.scanner_enabled ?? true);
  const symbols = scanner?.symbols ?? [];
  const contracts = Object.values(scanner?.contracts ?? {});
  const symbolErrors = scanner?.symbol_errors ?? {};
  const totalCount = symbols.length > 0 ? symbols.length : contracts.length;
  const readyCount = contracts.filter((c) => c.ready && c.state === "LIVE").length;

  const lines: string[] = [];
  if (symbols.length > 0) {
    for (const sym of symbols) {
      const match = contracts.find(
        (c) => (c.root_symbol ?? "").toUpperCase() === sym.toUpperCase(),
      );
      if (match !== undefined) {
        lines.push(`${sym}: ${match.state}${match.ready ? " (ready)" : " (not ready)"}`);
      } else if (symbolErrors[sym] !== undefined) {
        lines.push(`${sym}: ERROR (${symbolErrors[sym]})`);
      } else {
        lines.push(`${sym}: ${enabled ? "PENDING" : "OFF"}`);
      }
    }
  } else if (contracts.length > 0) {
    for (const c of contracts) {
      lines.push(
        `${c.root_symbol ?? c.contract_id}: ${c.state}${c.ready ? " (ready)" : " (not ready)"}`,
      );
    }
  } else {
    lines.push(enabled ? "Scanner active (no contracts tracked)" : "Scanner disabled");
  }

  if (!enabled) {
    return {
      enabled: false,
      label: "Scanner: OFF",
      className: "terminal-badge terminal-badge--off",
      tooltip: lines.join("\n"),
    };
  }
  const hasSymbolErrors = Object.keys(symbolErrors).length > 0;
  if (totalCount > 0 && readyCount === totalCount && !hasSymbolErrors) {
    return {
      enabled: true,
      label: `Scanner: LIVE (${readyCount}/${totalCount})`,
      className: "terminal-badge terminal-badge--live",
      tooltip: lines.join("\n"),
    };
  }
  const nonReadyContracts = contracts.filter((c) => !(c.ready && c.state === "LIVE"));
  const allTrackedSymbolsPresent =
    symbols.length > 0
      ? symbols.every((sym) =>
          contracts.some((c) => (c.root_symbol ?? "").toUpperCase() === sym.toUpperCase()),
        )
      : contracts.length >= totalCount;
  const allPendingRecovering =
    !hasSymbolErrors &&
    totalCount > 0 &&
    allTrackedSymbolsPresent &&
    nonReadyContracts.length > 0 &&
    nonReadyContracts.every((c) => c.state === "RECOVERING");
  if (allPendingRecovering) {
    return {
      enabled: true,
      label: `Scanner: RECOVERING (${readyCount}/${totalCount})`,
      className: "terminal-badge terminal-badge--degraded",
      tooltip: lines.join("\n"),
    };
  }
  return {
    enabled: true,
    label: `Scanner: DEGRADED (${readyCount}/${totalCount})`,
    className: "terminal-badge terminal-badge--degraded",
    tooltip: lines.join("\n"),
  };
}

export function TopToolbar({
  wsState,
  statusData,
  contractsPendingRetry,
  loadError,
  onSelectLayout,
  onRetryContracts,
  onLogout,
  isReplayOpen = false,
  onToggleReplay,
  isBacktestOpen = false,
  onToggleBacktest,
  isAgentOpen = false,
  onToggleAgent,
  isResearchOpen = false,
  onToggleResearch,
  onToggleScanner,
  scannerToggleInFlight = false,
  onResumeFeed,
  feedResumeInFlight = false,
  onTestTelegram,
  testTelegramInFlight = false,
  testTelegramFeedback = null,
}: TopToolbarProps) {
  const layouts = useLayoutStore((state) => state.layouts);
  const activeLayout = useLayoutStore((state) => state.activeLayout);
  const scannerSummary = formatScannerStatusSummary(statusData);
  const telegramConfigured = statusData?.alerts?.telegram_configured === true;
  const isFeedPaused = Boolean(
    statusData?.hub_paused || statusData?.provider_restriction_uncertain,
  );
  const pauseReason =
    statusData?.pause_reason ??
    (statusData?.provider_restriction_uncertain ? "provider_restriction_uncertain" : null);
  const feedTooltip = formatFeedStatusTooltip(statusData, isFeedPaused, pauseReason);

  return (
    <header className="terminal-topbar">
      <div className="terminal-topbar__brand">
        <span>TopstepX Terminal</span>
        <LayoutPicker onSelectLayout={onSelectLayout} />
        <span className="terminal-badge">
          {activeLayout !== null
            ? `${activeLayout.name} (${activeLayout.template_id})`
            : "No layout"}
        </span>
        {layouts.length > 1 && (
          <select
            aria-label="Active layout"
            className="terminal-topbar__select"
            value={activeLayout?.id ?? ""}
            onChange={(e) => {
              onSelectLayout(e.target.value);
            }}
          >
            {layouts.map((item) => (
              <option key={item.id} value={item.id}>
                {item.name}
              </option>
            ))}
          </select>
        )}
      </div>

      <SyncControls />

      <div className="terminal-topbar__meta">
        {onToggleReplay !== undefined && (
          <button
            type="button"
            className={`terminal-button ${isReplayOpen ? "terminal-button--active" : ""}`}
            aria-pressed={isReplayOpen}
            onClick={onToggleReplay}
          >
            Replay
          </button>
        )}
        {onToggleBacktest !== undefined && (
          <button
            type="button"
            className={`terminal-button ${isBacktestOpen ? "terminal-button--active" : ""}`}
            aria-pressed={isBacktestOpen}
            onClick={onToggleBacktest}
          >
            Backtest
          </button>
        )}
        {onToggleAgent !== undefined && (
          <button
            type="button"
            className={`terminal-button ${isAgentOpen ? "terminal-button--active" : ""}`}
            aria-pressed={isAgentOpen}
            onClick={onToggleAgent}
          >
            Agent
          </button>
        )}
        {onToggleResearch !== undefined && (
          <button
            type="button"
            data-testid="research-toggle-btn"
            className={`terminal-button ${isResearchOpen ? "terminal-button--active" : ""}`}
            aria-pressed={isResearchOpen}
            onClick={onToggleResearch}
          >
            Research
          </button>
        )}
        <span>WS: {wsState}</span>
        <span data-testid="feed-status-label" title={feedTooltip}>
          {isFeedPaused
            ? "Feed: PAUSED"
            : `Feed: ${String(statusData?.feed_state ?? "DISCONNECTED")}`}
        </span>
        {isFeedPaused && onResumeFeed !== undefined && (
          <button
            type="button"
            data-testid="feed-resume-btn"
            className="terminal-button"
            disabled={feedResumeInFlight || Boolean(statusData?.transport_unverified)}
            title={
              statusData?.transport_unverified
                ? "Previous WebSocket teardown was unresolved; backend restart required"
                : (pauseReason ?? "Reconnect paused MarketHub feed")
            }
            onClick={onResumeFeed}
          >
            Reconnect Feed
          </button>
        )}
        <span
          data-testid="scanner-status-badge"
          className={scannerSummary.className}
          title={scannerSummary.tooltip}
        >
          {scannerSummary.label}
        </span>
        {onToggleScanner !== undefined && (
          <button
            type="button"
            data-testid="scanner-toggle-btn"
            className={`terminal-button ${scannerSummary.enabled ? "terminal-button--active" : ""}`}
            aria-pressed={scannerSummary.enabled}
            disabled={scannerToggleInFlight}
            onClick={() => {
              onToggleScanner(!scannerSummary.enabled);
            }}
          >
            {scannerSummary.enabled ? "Scanner Off" : "Scanner On"}
          </button>
        )}
        {onTestTelegram !== undefined && (
          <button
            type="button"
            data-testid="test-telegram-btn"
            className="terminal-button"
            disabled={testTelegramInFlight || !telegramConfigured}
            title={
              telegramConfigured
                ? "Send a test Telegram alert"
                : "Telegram credentials not configured"
            }
            onClick={onTestTelegram}
          >
            Test TG
          </button>
        )}
        {testTelegramFeedback !== null && (
          <span
            data-testid="test-telegram-feedback"
            className={`terminal-tg-feedback ${
              testTelegramFeedback.ok
                ? "terminal-tg-feedback--ok"
                : "terminal-tg-feedback--err"
            }`}
            title={testTelegramFeedback.detail}
          >
            {testTelegramFeedback.message}
          </span>
        )}
        {statusData?.key_rotation_due === true && (
          <span className="chart-pane__quality-warning">
            Key age: {statusData.key_age_days ?? "?"}d
          </span>
        )}
        {contractsPendingRetry && (
          <>
            <span className="terminal-badge">Contracts pending</span>
            <button
              type="button"
              className="terminal-button"
              onClick={onRetryContracts}
            >
              Retry Contracts
            </button>
          </>
        )}
        {loadError !== null && <span className="login-error">{loadError}</span>}
        <button type="button" className="terminal-button" onClick={onLogout}>
          Logout
        </button>
      </div>
    </header>
  );
}
