// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { StatusResponse } from "../api/types";
import { useLayoutStore } from "../store/layoutStore";
import { TopToolbar } from "./TopToolbar";

function makeBaseStatus(overrides: Partial<StatusResponse> = {}): StatusResponse {
  return {
    connected: true,
    live: false,
    feed_state: "LIVE",
    scanner: {
      enabled: true,
      symbols: ["MES", "MNQ", "MYM", "MGC"],
      contracts: {
        "CON.F.US.MES.Z26": {
          contract_id: "CON.F.US.MES.Z26",
          root_symbol: "MES",
          state: "LIVE",
          ready: true,
          last_135m_close_utc: 1794319200,
        },
        "CON.F.US.MNQ.Z26": {
          contract_id: "CON.F.US.MNQ.Z26",
          root_symbol: "MNQ",
          state: "LIVE",
          ready: true,
          last_135m_close_utc: 1794319200,
        },
        "CON.F.US.MYM.Z26": {
          contract_id: "CON.F.US.MYM.Z26",
          root_symbol: "MYM",
          state: "LIVE",
          ready: true,
          last_135m_close_utc: 1794319200,
        },
        "CON.F.US.MGC.Z26": {
          contract_id: "CON.F.US.MGC.Z26",
          root_symbol: "MGC",
          state: "LIVE",
          ready: true,
          last_135m_close_utc: 1794319200,
        },
      },
    },
    alerts: {
      telegram_configured: true,
      scanner_enabled: true,
      alert_ttl_seconds: 180,
      outbox: { pending: 0, delivered: 1, expired: 0, failed: 0, total: 1 },
      suppressed_signals: 0,
      recovered_historical_skipped: 0,
      last_error: null,
    },
    ...overrides,
  };
}

describe("TopToolbar Scanner & Telegram controls", () => {
  beforeEach(() => {
    useLayoutStore.getState().reset();
  });

  afterEach(() => {
    cleanup();
    useLayoutStore.getState().reset();
  });

  it("renders Scanner OFF, LIVE (X/Y), and DEGRADED (X/Y) badges with per-symbol tooltip", () => {
    /**
     * Contract: TopToolbar renders scanner-status-badge as OFF when disabled, LIVE (4/4) when all
     * symbols are LIVE+ready, and DEGRADED (2/4) when any contract is not ready/DEGRADED, with
     * per-symbol states in the tooltip.
     * Defect caught: Miscomputing ready count or hiding per-symbol degradation state.
     */
    const onToggleScanner = vi.fn();
    const onTestTelegram = vi.fn();

    const { rerender } = render(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus({
          scanner: {
            enabled: false,
            symbols: ["MES", "MNQ", "MYM", "MGC"],
            contracts: {},
          },
          alerts: {
            telegram_configured: true,
            scanner_enabled: false,
            alert_ttl_seconds: 180,
            outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
            suppressed_signals: 0,
            recovered_historical_skipped: 0,
            last_error: null,
          },
        })}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        onTestTelegram={onTestTelegram}
      />,
    );

    const badge = screen.getByTestId("scanner-status-badge");
    expect(badge.textContent).toBe("Scanner: OFF");
    expect(screen.getByTestId("scanner-toggle-btn").textContent).toBe("Scanner On");

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus()}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        onTestTelegram={onTestTelegram}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: LIVE (4/4)");
    expect(screen.getByTestId("scanner-toggle-btn").textContent).toBe("Scanner Off");
    expect(screen.getByTestId("scanner-status-badge").getAttribute("title")).toContain(
      "MES: LIVE (ready)",
    );

    const partialStatus = makeBaseStatus();
    if (partialStatus.scanner) {
      partialStatus.scanner.contracts["CON.F.US.MNQ.Z26"] = {
        contract_id: "CON.F.US.MNQ.Z26",
        root_symbol: "MNQ",
        state: "DEGRADED",
        ready: false,
        last_135m_close_utc: null,
      };
      partialStatus.scanner.contracts["CON.F.US.MGC.Z26"] = {
        contract_id: "CON.F.US.MGC.Z26",
        root_symbol: "MGC",
        state: "LIVE",
        ready: false,
        last_135m_close_utc: null,
      };
    }

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={partialStatus}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        onTestTelegram={onTestTelegram}
      />,
    );
    const degBadge = screen.getByTestId("scanner-status-badge");
    expect(degBadge.textContent).toBe("Scanner: DEGRADED (2/4)");
    expect(degBadge.getAttribute("title")).toContain("MNQ: DEGRADED (not ready)");
    expect(degBadge.getAttribute("title")).toContain("MGC: LIVE (not ready)");
  });

  it("handles Scanner toggle, Test TG disabled/in-flight guards, and inline feedback", () => {
    /**
     * Contract: Scanner toggle passes !enabled, Test TG disables when !telegram_configured or
     * in flight, and inline TG Sent / TG Failed feedback renders cleanly without timers.
     * Defect caught: Allowing Test TG clicks when unconfigured/in-flight or flipping toggle arg.
     */
    const onToggleScanner = vi.fn();
    const onTestTelegram = vi.fn();

    const unconfiguredStatus = makeBaseStatus({
      alerts: {
        telegram_configured: false,
        scanner_enabled: true,
        alert_ttl_seconds: 180,
        outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
        suppressed_signals: 0,
        recovered_historical_skipped: 0,
        last_error: null,
      },
    });

    const { rerender } = render(
      <TopToolbar
        wsState="connected"
        statusData={unconfiguredStatus}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        onTestTelegram={onTestTelegram}
      />,
    );

    const toggleBtn = screen.getByTestId("scanner-toggle-btn") as HTMLButtonElement;
    const testTgBtn = screen.getByTestId("test-telegram-btn") as HTMLButtonElement;
    expect(toggleBtn.disabled).toBe(false);
    expect(testTgBtn.disabled).toBe(true);

    fireEvent.click(toggleBtn);
    expect(onToggleScanner).toHaveBeenCalledWith(false);

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus()}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        scannerToggleInFlight={true}
        onTestTelegram={onTestTelegram}
        testTelegramInFlight={true}
        testTelegramFeedback={null}
      />,
    );
    expect((screen.getByTestId("scanner-toggle-btn") as HTMLButtonElement).disabled).toBe(true);
    expect((screen.getByTestId("test-telegram-btn") as HTMLButtonElement).disabled).toBe(true);

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus()}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        scannerToggleInFlight={false}
        onTestTelegram={onTestTelegram}
        testTelegramInFlight={false}
        testTelegramFeedback={{ ok: true, message: "TG Sent" }}
      />,
    );
    const activeTestBtn = screen.getByTestId("test-telegram-btn") as HTMLButtonElement;
    expect(activeTestBtn.disabled).toBe(false);
    fireEvent.click(activeTestBtn);
    expect(onTestTelegram).toHaveBeenCalledTimes(1);
    expect(screen.getByTestId("test-telegram-feedback").textContent).toBe("TG Sent");

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus()}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
        onTestTelegram={onTestTelegram}
        testTelegramFeedback={{ ok: false, message: "TG Failed", detail: "HTTP 503" }}
      />,
    );
    const failFeedback = screen.getByTestId("test-telegram-feedback");
    expect(failFeedback.textContent).toBe("TG Failed");
    expect(failFeedback.getAttribute("title")).toBe("HTTP 503");
  });
});
