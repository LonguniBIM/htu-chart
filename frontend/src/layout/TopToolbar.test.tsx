// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  clearCsrfToken,
  fetchSession,
  login,
  sendTestTelegramAlert,
  setScannerEnabled,
} from "../api/client";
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
    expect(badge.className).toContain("terminal-badge--off");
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
    const liveBadge = screen.getByTestId("scanner-status-badge");
    expect(liveBadge.textContent).toBe("Scanner: LIVE (4/4)");
    expect(liveBadge.className).toContain("terminal-badge--live");
    expect(screen.getByTestId("scanner-toggle-btn").textContent).toBe("Scanner Off");
    expect(liveBadge.getAttribute("title")).toContain("MES: LIVE (ready)");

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
    expect(degBadge.className).toContain("terminal-badge--degraded");
    expect(degBadge.getAttribute("title")).toContain("MNQ: DEGRADED (not ready)");
    expect(degBadge.getAttribute("title")).toContain("MGC: LIVE (not ready)");
  });

  it("distinguishes Scanner: RECOVERING (2/7) from Scanner: DEGRADED (2/7)", () => {
    /**
     * Contract: When scanner is enabled with 2/7 ready, zero symbol_errors, all 7 symbols tracked,
     * and all 5 non-ready contracts in state="RECOVERING", TopToolbar shows "Scanner: RECOVERING (2/7)".
     * Any symbol_error, missing symbol, DEGRADED/DISCONNECTED contract, or LIVE(not ready) contract
     * shows "Scanner: DEGRADED (2/7)".
     * Defect caught: Reporting transient RECOVERING startups as persistent DEGRADED failures.
     */
    const allSeven = ["MES", "MNQ", "MYM", "MGC", "6E", "6B", "6A"] as const;
    const makeSevenStatus = (
      override: (contracts: Record<string, {
        contract_id: string;
        root_symbol: string;
        state: string;
        ready: boolean;
        last_135m_close_utc: number | null;
      }>) => { symbolErrors?: Record<string, string> },
    ): StatusResponse => {
      const contracts: Record<string, {
        contract_id: string;
        root_symbol: string;
        state: string;
        ready: boolean;
        last_135m_close_utc: number | null;
      }> = {};
      allSeven.forEach((sym, idx) => {
        const cid = `CON.F.US.${sym}.Z26`;
        contracts[cid] = {
          contract_id: cid,
          root_symbol: sym,
          state: idx < 2 ? "LIVE" : "RECOVERING",
          ready: idx < 2,
          last_135m_close_utc: idx < 2 ? 1794319200 : null,
        };
      });
      const extra = override(contracts);
      return makeBaseStatus({
        scanner: {
          enabled: true,
          symbols: [...allSeven],
          contracts,
          ...(extra.symbolErrors ? { symbol_errors: extra.symbolErrors } : {}),
        },
      });
    };

    const { rerender } = render(
      <TopToolbar
        wsState="connected"
        statusData={makeSevenStatus(() => ({}))}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe(
      "Scanner: RECOVERING (2/7)",
    );

    // Adding a symbol error flips badge to DEGRADED.
    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeSevenStatus(() => ({ symbolErrors: { "6A": "Contract not found" } }))}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe(
      "Scanner: DEGRADED (2/7)",
    );

    // Missing one tracked contract (even with remaining RECOVERING) flips badge to DEGRADED.
    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeSevenStatus((contracts) => {
          delete contracts["CON.F.US.6A.Z26"];
          return {};
        })}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe(
      "Scanner: DEGRADED (2/7)",
    );

    // Any single non-RECOVERING contract (DEGRADED, DISCONNECTED, LIVE not ready) flips badge to DEGRADED.
    for (const nonRecState of ["DEGRADED", "DISCONNECTED", "LIVE"]) {
      rerender(
        <TopToolbar
          wsState="connected"
          statusData={makeSevenStatus((contracts) => {
            contracts["CON.F.US.6B.Z26"]!.state = nonRecState;
            return {};
          })}
          contractsPendingRetry={false}
          loadError={null}
          onSelectLayout={vi.fn()}
          onRetryContracts={vi.fn()}
          onLogout={vi.fn()}
        />,
      );
      expect(screen.getByTestId("scanner-status-badge").textContent).toBe(
        "Scanner: DEGRADED (2/7)",
      );
    }

    // 7/7 ready contracts with a symbol_errors entry must still show DEGRADED (7/7), not LIVE.
    const allReadyWithError = makeSevenStatus((contracts) => {
      for (const c of Object.values(contracts)) {
        c.state = "LIVE";
        c.ready = true;
        c.last_135m_close_utc = 1794319200;
      }
      return { symbolErrors: { "6A": "Resolution failed" } };
    });
    rerender(
      <TopToolbar
        wsState="connected"
        statusData={allReadyWithError}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe(
      "Scanner: DEGRADED (7/7)",
    );
    expect(screen.getByTestId("scanner-status-badge").className).toContain(
      "terminal-badge--degraded",
    );
  });

  it("renders Scanner OFF with muted badge when scanner.enabled=true conflicts with alerts.scanner_enabled=false (P1-002)", () => {
    /**
     * Contract: Any false flag in either scanner.enabled or alerts.scanner_enabled (or missing
     * both) forces Scanner: OFF with terminal-badge--off and Scanner On action.
     * Defect caught: scanner.enabled=true masking alerts.scanner_enabled=false during drift.
     */
    const onToggleScanner = vi.fn();
    const conflictingAlertsOff = makeBaseStatus({
      alerts: {
        telegram_configured: true,
        scanner_enabled: false,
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
        statusData={conflictingAlertsOff}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
      />,
    );

    const badge = screen.getByTestId("scanner-status-badge");
    const toggleBtn = screen.getByTestId("scanner-toggle-btn");
    expect(badge.textContent).toBe("Scanner: OFF");
    expect(badge.className).toContain("terminal-badge--off");
    expect(toggleBtn.textContent).toBe("Scanner On");
    expect(toggleBtn.getAttribute("aria-pressed")).toBe("false");

    const conflictingScannerOff = makeBaseStatus({
      scanner: {
        enabled: false,
        symbols: ["MES", "MNQ", "MYM", "MGC"],
        contracts: {},
      },
    });
    rerender(
      <TopToolbar
        wsState="connected"
        statusData={conflictingScannerOff}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: OFF");
    expect(screen.getByTestId("scanner-status-badge").className).toContain("terminal-badge--off");

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={null}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        onToggleScanner={onToggleScanner}
      />,
    );
    expect(screen.getByTestId("scanner-status-badge").textContent).toBe("Scanner: OFF");
    expect(screen.getByTestId("scanner-status-badge").className).toContain("terminal-badge--off");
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

describe("TopToolbar per-contract feed recovery tooltip", () => {
  beforeEach(() => {
    useLayoutStore.getState().reset();
  });

  afterEach(() => {
    cleanup();
    useLayoutStore.getState().reset();
  });

  it("renders deterministic sorted per-contract LIVE/RECOVERING tooltip with unresolved_gaps", () => {
    /**
     * Contract: When statusData.contracts has MES (LIVE, unresolved_gaps: 0) and MNQ
     * (RECOVERING, unresolved_gaps: 2), feed-status-label title lists them sorted
     * deterministically with gap counts only when > 0.
     * Defect caught: Unsorted contract lines, omitted states, or missing/incorrect gap counts.
     */
    render(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus({
          feed_state: "RECOVERING",
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              root_symbol: "MNQ",
              state: "RECOVERING",
              unresolved_gaps: 2,
            },
            "CON.F.US.MES.Z26": {
              contract_id: "CON.F.US.MES.Z26",
              live_mode: false,
              root_symbol: "MES",
              state: "LIVE",
              unresolved_gaps: 0,
            },
          },
        })}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );

    const feedLabel = screen.getByTestId("feed-status-label");
    expect(feedLabel.textContent).toBe("Feed: RECOVERING");
    expect(feedLabel.getAttribute("title")).toBe("MES: LIVE\nMNQ: RECOVERING (gaps: 2)");
  });

  it("preserves exact pause reason tooltip when feed is paused even with contract snapshots", () => {
    /**
     * Contract: When hub_paused is true with pause_reason="rate_limited" and contract snapshots,
     * feed-status-label title preserves the exact pause reason string ("rate_limited") for
     * backward compatibility with existing paused-feed diagnostics.
     * Defect caught: Appending per-contract lines onto the paused tooltip and breaking exact pause_reason equality.
     */
    render(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus({
          hub_paused: true,
          pause_reason: "rate_limited",
          contracts: {
            "CON.F.US.MES.Z26": {
              contract_id: "CON.F.US.MES.Z26",
              live_mode: false,
              root_symbol: "MES",
              state: "LIVE",
              unresolved_gaps: 0,
            },
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              root_symbol: "MNQ",
              state: "RECOVERING",
              unresolved_gaps: 2,
            },
          },
        })}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );

    const feedLabel = screen.getByTestId("feed-status-label");
    expect(feedLabel.textContent).toBe("Feed: PAUSED");
    expect(feedLabel.getAttribute("title")).toBe("rate_limited");
  });

  it("omits title attribute when not paused and contracts are absent or empty", () => {
    /**
     * Contract: When not paused and statusData.contracts is absent or empty, feed-status-label
     * omits the title attribute so badge behavior stays unchanged before telemetry arrives.
     * Defect caught: Rendering an empty or placeholder title attribute when no telemetry exists.
     */
    const { rerender } = render(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus()}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );

    expect(screen.getByTestId("feed-status-label").getAttribute("title")).toBeNull();

    rerender(
      <TopToolbar
        wsState="connected"
        statusData={makeBaseStatus({ contracts: {} })}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
      />,
    );

    expect(screen.getByTestId("feed-status-label").getAttribute("title")).toBeNull();
  });
});

describe("api/client real HTTP + CSRF verification for alert scanner and test endpoints", () => {
  beforeEach(() => {
    clearCsrfToken();
  });

  afterEach(() => {
    clearCsrfToken();
    vi.unstubAllGlobals();
  });

  it("sends POST /api/alerts/scanner with JSON enabled body and X-CSRF-Token after login", async () => {
    /**
     * Contract: Real client.login() captures csrf_token and real setScannerEnabled(true/false)
     * sends POST /api/alerts/scanner with JSON {"enabled":...} and X-CSRF-Token header.
     * Defect caught: Missing X-CSRF-Token header, wrong HTTP method, or malformed JSON body.
     */
    const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input.toString();
      calls.push({ url, init });
      if (url === "/api/auth/login") {
        return new Response(
          JSON.stringify({ authenticated: true, csrf_token: "csrf-login-token-abc" }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      const parsedBody = init?.body ? (JSON.parse(String(init.body)) as { enabled: boolean }) : null;
      return new Response(
        JSON.stringify({
          telegram_configured: true,
          scanner_enabled: Boolean(parsedBody?.enabled),
          alert_ttl_seconds: 180,
          outbox: { pending: 0, delivered: 0, expired: 0, failed: 0, total: 0 },
          suppressed_signals: 0,
          recovered_historical_skipped: 0,
          last_error: null,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    });
    vi.stubGlobal("fetch", fetchMock);

    await login("secret-password");
    const enabledRes = await setScannerEnabled(true);
    const disabledRes = await setScannerEnabled(false);

    expect(enabledRes.scanner_enabled).toBe(true);
    expect(disabledRes.scanner_enabled).toBe(false);
    expect(calls).toHaveLength(3);

    const enableCall = calls[1]!;
    expect(enableCall.url).toBe("/api/alerts/scanner");
    expect(enableCall.init?.method).toBe("POST");
    expect(enableCall.init?.credentials).toBe("same-origin");
    expect(enableCall.init?.body).toBe('{"enabled":true}');
    expect(enableCall.init?.headers).toEqual({
      "Content-Type": "application/json",
      "X-CSRF-Token": "csrf-login-token-abc",
    });

    const disableCall = calls[2]!;
    expect(disableCall.url).toBe("/api/alerts/scanner");
    expect(disableCall.init?.method).toBe("POST");
    expect(disableCall.init?.credentials).toBe("same-origin");
    expect(disableCall.init?.body).toBe('{"enabled":false}');
    expect(disableCall.init?.headers).toEqual({
      "Content-Type": "application/json",
      "X-CSRF-Token": "csrf-login-token-abc",
    });
  });

  it("sends POST /api/alerts/test with X-CSRF-Token after fetchSession", async () => {
    /**
     * Contract: Real client.fetchSession() populates csrf_token and real sendTestTelegramAlert()
     * sends POST /api/alerts/test with X-CSRF-Token header.
     * Defect caught: Missing X-CSRF-Token header or wrong endpoint/method on Test TG request.
     */
    const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input.toString();
      calls.push({ url, init });
      if (url === "/api/auth/session") {
        return new Response(
          JSON.stringify({ authenticated: true, csrf_token: "csrf-session-token-xyz" }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(
        JSON.stringify({
          ok: true,
          alert: {
            id: 42,
            strategy_id: "test",
            strategy_version: "1",
            live_mode: false,
            contract_id: "TEST",
            timeframe: "135m",
            bar_time: 1700000000,
            direction: "TEST",
            alert_kind: "TEST",
            payload_text: "Test",
            status: "DELIVERED",
            attempt_count: 1,
            max_attempts: 3,
            created_at_utc: 1700000000,
            expires_at_utc: 1700000180,
            next_attempt_at_utc: null,
            delivered_at_utc: 1700000001,
            updated_at_utc: 1700000001,
            last_error: null,
          },
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    });
    vi.stubGlobal("fetch", fetchMock);

    await fetchSession();
    const res = await sendTestTelegramAlert();

    expect(res.ok).toBe(true);
    expect(res.alert.id).toBe(42);
    expect(calls).toHaveLength(2);

    const testCall = calls[1]!;
    expect(testCall.url).toBe("/api/alerts/test");
    expect(testCall.init?.method).toBe("POST");
    expect(testCall.init?.credentials).toBe("same-origin");
    expect(testCall.init?.body).toBeUndefined();
    expect(testCall.init?.headers).toEqual({
      "X-CSRF-Token": "csrf-session-token-xyz",
    });
  });
});
