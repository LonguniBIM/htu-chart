// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ResearchStatusResponse, StatusResponse } from "../api/types";
import { TopToolbar } from "../layout/TopToolbar";
import { useLayoutStore } from "../store/layoutStore";
import { ResearchPanel } from "./ResearchPanel";

function makeResearchPayload(
  overrides: Partial<ResearchStatusResponse> = {},
): ResearchStatusResponse {
  return {
    heartbeat: {
      warehouse_status: "OK",
      active_generation_id: "gen_20270201T140000Z_0005",
      last_daily_sync_utc: 1801490455,
      last_daily_sync_status: "COMPLETED",
      peak_rss_mb: 160.5,
      storage_tiers: {
        d_local: {
          status: "OK",
          generation_id: "gen_20270201T140000Z_0005",
          updated_at_utc: 1801490400,
        },
        e_mirror: {
          status: "MIRRORED",
          generation_id: "gen_20270201T140000Z_0005",
          verified_files: 12,
          retained_count: 2,
          topology_class: "LOGICAL_LOCAL_MIRROR_SAME_PHYSICAL_FAILURE_DOMAIN",
        },
        gdrive: {
          status: "LOCAL_EXPORT_READY",
          off_device_protected: false,
          generation_id: "gen_20270201T140000Z_0005",
          last_remote_confirmed_generation_id: "gen_0004",
          last_remote_confirmed_at_utc: 1801400000,
        },
      },
      stale_cache: false,
      checked_at_utc: 1801490600,
      error: null,
    },
    campaign: {
      campaign_id: "camp_bt7h_oos_2027q1",
      campaign_name: "BT_7H Clean OOS Shadow Campaign 2027 Q1",
      status: "FROZEN",
      champion_policy_id: "CHAMPION_PURE_135M",
      eligibility_policy_sha256: "207092665568128a9abc",
      excluded_windows: ["INSPECTED_OCT_DEC_2026"],
      n_groups: 35,
      targets: { s01: 30, wp5b: 60, wp5c: 200 },
      active_weeks: 9,
      globex_days: 12,
      wins: 18,
      losses: 17,
      minority_class_count: 17,
      rolls_completed: 1,
      excluded_oct_dec_2026_count: 40,
      milestones_ready: {
        S01_READY: true,
        WP5B_READY: false,
        WP5C_READY: false,
      },
      milestone_alerts_sent: {
        S01_READY: {
          milestone: "S01_READY",
          sent_at_utc: 1801490500,
          channels: { telegram: { status: "SENT" }, windows_toast: { status: "SENT" } },
        },
      },
    },
    policies: [
      {
        policy_id: "CHAMPION_PURE_135M",
        policy_version: "1.0.0",
        policy_status: "ENABLED",
        is_executable: true,
        spec_completeness_status: "COMPLETE",
        mgc_role: "DESCRIPTIVE_NON_EXECUTABLE",
        incompleteness_reason: null,
        barred: false,
        state: "ACTIVE",
        transition_reason: "Campaign baseline champion",
        updated_at_utc: 1798761600,
      },
      {
        policy_id: "CHAMPION_ADAPT_TF",
        policy_version: "1.0.0",
        policy_status: "ENABLED",
        is_executable: true,
        spec_completeness_status: "COMPLETE",
        mgc_role: "DESCRIPTIVE_NON_EXECUTABLE",
        incompleteness_reason: null,
        barred: false,
        state: "EVALUATING",
        transition_reason: "Frozen in EVALUATING",
        updated_at_utc: 1798761600,
      },
      {
        policy_id: "CHALLENGER_C3_BAR45_4ROOT",
        policy_version: "1.0.0",
        policy_status: "DISABLED",
        is_executable: false,
        spec_completeness_status: "INCOMPLETE_POLICY_SPEC",
        mgc_role: "EXECUTABLE_UNSPECIFIED",
        incompleteness_reason: "INCOMPLETE_POLICY_SPEC: missing portfolio_rules.mgc_slot_concurrency",
        barred: true,
        state: "INSUFFICIENT_EVIDENCE",
        transition_reason: "INCOMPLETE_POLICY_SPEC",
        updated_at_utc: 1798761600,
      },
    ],
    evaluations: {
      latest_runs: [],
      v09_replay: {
        eval_run_id: "erun_v09_1",
        outcome_status: "NOT_REPRODUCED",
        claim_id: "v09_claim",
        provenance_label: "PLANNER_REPORTED / PENDING_INDEPENDENT_VALIDATION",
        blocks_fresh_shadow_capture: false,
        legacy_filled: 23,
        legacy_net_pnl: 2778.0,
        active_filled: 24,
        active_net_pnl: 2951.56,
        cutoff_divergence_count: 8,
        mismatch_reasons: [],
        created_at_utc: 1796640000,
      },
      rolling_20_25: {
        status: "OK",
        sample_size: 25,
        window_size: 25,
        min_sample: 20,
        win_rate_pct: 52.0,
        net_pnl_dollars: 450.0,
        auto_mutate_strategy: false,
      },
      wp5b_cusum: {
        status: "DATA_GATED",
        detail_status: "DATA_GATED",
        observed_count: 35,
        required_n_groups: 60,
        max_c_pos: 0,
        max_c_neg: 0,
        first_alert_index: null,
        h_threshold: null,
        k_allowance: null,
        auto_mutate_strategy: false,
        requires_owner_review: true,
      },
      auto_mutate_strategy: false,
    },
    ...overrides,
  };
}

describe("ResearchPanel & TopToolbar Research toggle", () => {
  beforeEach(() => {
    useLayoutStore.getState().reset();
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
    useLayoutStore.getState().reset();
  });

  it("renders all 4 monitor sections with green ready progress, LOCAL_EXPORT_READY vs REMOTE_CONFIRMED, barred policy, and CUSUM states", async () => {
    /**
     * Contract: ResearchPanel fetches GET /api/research/status on open, renders green ready progress bars for reached milestones,
     * distinguishes LOCAL_EXPORT_READY vs REMOTE_CONFIRMED backup tiers, highlights barred CHALLENGER_C3_BAR45_4ROOT,
     * and shows DATA_GATED / DRIFT_ALERT CUSUM with auto_mutate_strategy: false.
     * Defect caught: Misrendering milestone readiness colors, hiding barred policy state, or missing explicit Refresh.
     */
    const firstPayload = makeResearchPayload();
    const secondPayload = makeResearchPayload({
      heartbeat: {
        ...firstPayload.heartbeat,
        storage_tiers: {
          ...firstPayload.heartbeat.storage_tiers,
          gdrive: {
            ...firstPayload.heartbeat.storage_tiers.gdrive,
            status: "REMOTE_CONFIRMED",
            off_device_protected: true,
          },
        },
      },
      campaign: {
        ...firstPayload.campaign,
        n_groups: 65,
        milestones_ready: {
          S01_READY: true,
          WP5B_READY: true,
          WP5C_READY: false,
        },
      },
      evaluations: {
        ...firstPayload.evaluations,
        wp5b_cusum: {
          ...firstPayload.evaluations.wp5b_cusum,
          status: "DRIFT_ALERT",
          detail_status: "DRIFT_ALERT_NEGATIVE",
          observed_count: 65,
          max_c_neg: 3.9,
          auto_mutate_strategy: false,
        },
      },
    });

    const fetchMock = vi
      .fn()
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => firstPayload,
      })
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => secondPayload,
      });
    vi.stubGlobal("fetch", fetchMock);

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("research-warehouse-status").textContent).toBe("OK");
    });

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/research/status");
    expect(fetchMock.mock.calls[0]?.[1]?.signal).toBeInstanceOf(AbortSignal);

    // S01_READY is green/ready while WP5B_READY & WP5C_READY are collecting
    const s01Box = screen.getByTestId("milestone-progress-S01_READY");
    const wp5bBox = screen.getByTestId("milestone-progress-WP5B_READY");
    expect(s01Box.className).toContain("research-progress--ready");
    expect(s01Box.querySelector(".research-progress__fill")?.className).toContain(
      "research-progress__fill--ready",
    );
    expect(wp5bBox.className).not.toContain("research-progress--ready");

    // GDrive LOCAL_EXPORT_READY amber badge
    const gdriveBadge = screen.getByTestId("tier-gdrive-badge");
    expect(gdriveBadge.textContent).toBe("LOCAL_EXPORT_READY");
    expect(gdriveBadge.className).toContain("research-badge--amber");

    // Barred CHALLENGER_C3_BAR45_4ROOT red badge
    const barredBadge = screen.getByTestId("policy-barred-CHALLENGER_C3_BAR45_4ROOT");
    expect(barredBadge.textContent).toContain("BARRED");
    expect(barredBadge.className).toContain("research-badge--red");

    // DATA_GATED CUSUM & auto_mutate_strategy: false
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DATA_GATED");
    expect(screen.getByTestId("auto-mutate-badge").textContent).toBe("auto_mutate_strategy: false");

    // Click Refresh -> ?refresh=true transitions to REMOTE_CONFIRMED, WP5B_READY green, DRIFT_ALERT red
    fireEvent.click(screen.getByTestId("research-refresh-btn"));
    await waitFor(() => {
      expect(screen.getByTestId("tier-gdrive-badge").textContent).toBe("REMOTE_CONFIRMED");
    });
    expect(fetchMock.mock.calls[1]?.[0]).toBe("/api/research/status?refresh=true");
    expect(screen.getByTestId("tier-gdrive-badge").className).toContain("research-badge--green");
    expect(screen.getByTestId("milestone-progress-WP5B_READY").className).toContain(
      "research-progress--ready",
    );
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DRIFT_ALERT");
    expect(screen.getByTestId("cusum-status-badge").className).toContain("research-badge--red");
  });

  it("handles LOCK_BUSY gracefully, forwards 401 to onAuthError, and aborts in-flight fetch on unmount", async () => {
    /**
     * Contract: ResearchPanel displays LOCK_BUSY without crashing, invokes onAuthError on HTTP 401, and aborts in-flight fetch on unmount.
     * Defect caught: Unhandled rejection after panel closes or failing to clear session on 401.
     */
    const lockPayload = makeResearchPayload({
      heartbeat: {
        ...makeResearchPayload().heartbeat,
        warehouse_status: "LOCK_BUSY",
        stale_cache: true,
        error: "Conflicting lock is held",
      },
    });
    const fetchMock = vi.fn().mockResolvedValueOnce({
      ok: true,
      status: 200,
      json: async () => lockPayload,
    });
    vi.stubGlobal("fetch", fetchMock);

    const onAuthError = vi.fn();
    const { rerender, unmount } = render(
      <ResearchPanel isOpen={true} onClose={vi.fn()} onAuthError={onAuthError} />,
    );
    await waitFor(() => {
      expect(screen.getByTestId("research-warehouse-status").textContent).toBe("LOCK_BUSY");
    });
    expect(screen.getByTestId("research-warehouse-status").className).toContain("research-badge--amber");

    // 401 on refresh calls onAuthError
    fetchMock.mockResolvedValueOnce({
      ok: false,
      status: 401,
      statusText: "Unauthorized",
      json: async () => ({ detail: "Session expired" }),
    });
    fireEvent.click(screen.getByTestId("research-refresh-btn"));
    await waitFor(() => {
      expect(onAuthError).toHaveBeenCalledWith(401, "Session expired");
    });

    // Pending fetch aborts cleanly on close/unmount
    let capturedSignal: AbortSignal | undefined;
    fetchMock.mockImplementationOnce((_url: string, init?: RequestInit) => {
      capturedSignal = init?.signal as AbortSignal;
      return new Promise(() => {
        // intentionally pending
      });
    });
    rerender(<ResearchPanel isOpen={false} onClose={vi.fn()} onAuthError={onAuthError} />);
    rerender(<ResearchPanel isOpen={true} onClose={vi.fn()} onAuthError={onAuthError} />);
    expect(capturedSignal).toBeDefined();
    expect(capturedSignal?.aborted).toBe(false);
    act(() => {
      unmount();
    });
    expect(capturedSignal?.aborted).toBe(true);
  });

  it("wires Research toggle button in TopToolbar", () => {
    /**
     * Contract: TopToolbar renders Research toggle button with aria-pressed matching isResearchOpen and invokes onToggleResearch.
     * Defect caught: Missing or non-interactive Research button in TopToolbar.
     */
    const onToggleResearch = vi.fn();
    const statusData: StatusResponse = { connected: true, feed_state: "LIVE" };
    render(
      <TopToolbar
        wsState="connected"
        statusData={statusData}
        contractsPendingRetry={false}
        loadError={null}
        onSelectLayout={vi.fn()}
        onRetryContracts={vi.fn()}
        onLogout={vi.fn()}
        isResearchOpen={true}
        onToggleResearch={onToggleResearch}
      />,
    );
    const btn = screen.getByTestId("research-toggle-btn");
    expect(btn.getAttribute("aria-pressed")).toBe("true");
    expect(btn.className).toContain("terminal-button--active");
    fireEvent.click(btn);
    expect(onToggleResearch).toHaveBeenCalledTimes(1);
  });

  it("renders STALE_EXPORT, PENDING_RUN, DESCRIPTIVE_WARNING, and hardcodes auto_mutate_strategy: false even on mutated payload", async () => {
    /**
     * Contract: ResearchPanel renders STALE_EXPORT (red), PENDING_RUN (non-green amber), DESCRIPTIVE_WARNING (red),
     * and always displays auto_mutate_strategy: false regardless of untrusted payload fields.
     * Defect caught: Trusting payload auto_mutate_strategy or showing green REMOTE_CONFIRMED/IN_CONTROL on stale/pending states.
     */
    const base = makeResearchPayload();
    const mutated = {
      ...base,
      heartbeat: {
        ...base.heartbeat,
        storage_tiers: {
          ...base.heartbeat.storage_tiers,
          gdrive: {
            ...base.heartbeat.storage_tiers.gdrive,
            status: "STALE_EXPORT",
            off_device_protected: false,
            exported_generation_id: "gen_0004",
          },
        },
      },
      evaluations: {
        ...base.evaluations,
        auto_mutate_strategy: true as unknown as false,
        rolling_20_25: {
          ...base.evaluations.rolling_20_25,
          status: "DESCRIPTIVE_WARNING",
          window_20: {
            window_size: 20,
            observed_trades: 20,
            rolling_wr_fraction: 0.35,
            win_rate_pct: 35.0,
            rolling_net_pnl_dollars: -960,
            status: "DESCRIPTIVE_WARNING",
            warning_codes: ["ROLLING_20_NEGATIVE_NET_PNL"],
            auto_mutate_strategy: false,
          },
          window_25: {
            window_size: 25,
            observed_trades: 25,
            rolling_wr_fraction: 0.52,
            win_rate_pct: 52.0,
            rolling_net_pnl_dollars: 4040,
            status: "OK",
            warning_codes: [],
            auto_mutate_strategy: false,
          },
        },
        wp5b_cusum: {
          ...base.evaluations.wp5b_cusum,
          status: "DATA_GATED",
          detail_status: "PENDING_RUN",
          observed_count: 65,
          auto_mutate_strategy: true as unknown as false,
        },
      },
    };
    const fetchMock = vi.fn().mockResolvedValueOnce({
      ok: true,
      status: 200,
      json: async () => mutated,
    });
    vi.stubGlobal("fetch", fetchMock);

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("tier-gdrive-badge").textContent).toBe("STALE_EXPORT");
    });

    expect(screen.getByTestId("tier-gdrive-badge").className).toContain("research-badge--red");
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DATA_GATED");
    expect(screen.getByTestId("cusum-status-badge").className).toContain("research-badge--amber");
    expect(screen.getByTestId("cusum-status-badge").className).not.toContain(
      "research-badge--green",
    );
    expect(screen.getByTestId("eval-cusum-card").textContent).toContain("PENDING_RUN");
    expect(screen.getByTestId("rolling-status-badge").textContent).toBe("DESCRIPTIVE_WARNING");
    expect(screen.getByTestId("rolling-status-badge").className).toContain("research-badge--red");
    expect(screen.getByTestId("auto-mutate-badge").textContent).toBe("auto_mutate_strategy: false");
    expect(screen.getByTestId("eval-cusum-card").textContent).toContain(
      "auto_mutate_strategy: false",
    );
  });

  it("renders milestone_alerts_sent badges green only on SENT, yellow on DISPATCHED_ASYNC/pending/skipped, red on failed", async () => {
    /**
     * Contract: milestone_alerts_sent badges render green ONLY when a channel confirmed SENT, yellow on async/pending/skipped, and red when all attempted failed.
     * Defect caught: Showing green sent badge when toast only dispatched async without confirmed Telegram delivery.
     */
    const base = makeResearchPayload();
    const payload = makeResearchPayload({
      campaign: {
        ...base.campaign,
        milestone_alerts_sent: {
          S01_READY: {
            milestone: "S01_READY",
            sent_at_utc: 1801490500,
            channels: {
              telegram: { status: "SENT" },
              windows_toast: { status: "SKIPPED_UNSUPPORTED" },
            },
          },
          WP5B_READY: {
            milestone: "WP5B_READY",
            sent_at_utc: 1801490600,
            channels: {
              telegram: { status: "SKIPPED_UNCONFIGURED" },
              windows_toast: { status: "DISPATCHED_ASYNC" },
            },
          },
          WP5C_READY: {
            milestone: "WP5C_READY",
            sent_at_utc: 1801490700,
            channels: {
              telegram: { status: "FAILED" },
              windows_toast: { status: "FAILED" },
            },
          },
          CLAIMED_ONLY: {
            milestone: "CLAIMED_ONLY",
            sent_at_utc: 1801490800,
            channels: {
              telegram: { status: "CLAIMED_PENDING" },
              windows_toast: { status: "SKIPPED_UNSUPPORTED" },
            },
          },
        },
      },
    });
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => payload,
      }),
    );

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("milestone-sent-badge-S01_READY")).toBeDefined();
    });

    expect(screen.getByTestId("milestone-sent-badge-S01_READY").className).toContain(
      "research-badge--green",
    );
    expect(screen.getByTestId("milestone-sent-badge-WP5B_READY").className).toContain(
      "research-badge--yellow",
    );
    expect(screen.getByTestId("milestone-sent-badge-WP5C_READY").className).toContain(
      "research-badge--red",
    );
    expect(screen.getByTestId("milestone-sent-badge-CLAIMED_ONLY").className).toContain(
      "research-badge--yellow",
    );
  });

  it("formats extreme out-of-range timestamps safely as Invalid without throwing RangeError", async () => {
    /**
     * Contract: Out-of-range numeric timestamps render "Invalid" instead of throwing RangeError in toISOString().
     * Defect caught: Nanosecond or huge timestamp crashing ResearchPanel render tree.
     */
    const base = makeResearchPayload();
    const payload = makeResearchPayload({
      heartbeat: {
        ...base.heartbeat,
        last_daily_sync_utc: 1e20,
      },
      campaign: {
        ...base.campaign,
        milestone_alerts_sent: {
          S01_READY: {
            milestone: "S01_READY",
            sent_at_utc: 1e20,
            channels: { telegram: { status: "SENT" } },
          },
        },
      },
    });
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => payload,
      }),
    );

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("milestone-sent-badge-S01_READY")).toBeDefined();
    });
    expect(screen.getByTestId("milestone-sent-badge-S01_READY").textContent).toContain("Invalid");
  });

  it("switches FUT v3 / FX v3 / Legacy v2 scopes across Sections 2, 3, and 4 and renders shadow_capture telemetry", async () => {
    /**
     * Contract: When campaigns_by_asset is present, ResearchPanel defaults to FUT v3, switches
     * Sections 2, 3, AND 4 strictly to the selected cohort, renders degraded-root and separate
     * last_successful_capture_utc vs last_attempt_utc fields in Section 1, and shows an explicit
     * missing-cohort badge when a requested cohort is null.
     * Defect caught: Section 4 staying stuck on top-level evaluations across tab switches or
     * crashing on missing FX cohort.
     */
    const base = makeResearchPayload();
    const futScope = {
      campaign: {
        ...base.campaign,
        campaign_id: "camp_bt7h_v3_fut_2027q1",
        champion_policy_id: "CHAMPION_V3_FUT",
        n_groups: 18,
        rolls_completed: 0,
      },
      policies: [
        {
          ...base.policies[0]!,
          policy_id: "CHAMPION_V3_FUT",
          state: "ACTIVE",
        },
      ],
      evaluations: {
        ...base.evaluations,
        rolling_20_25: {
          ...base.evaluations.rolling_20_25,
          status: "OK",
          sample_size: 18,
          net_pnl_dollars: 500,
        },
        wp5b_cusum: {
          ...base.evaluations.wp5b_cusum,
          status: "DATA_GATED",
          observed_count: 18,
          auto_mutate_strategy: false as const,
        },
      },
    };
    const fxScope = {
      campaign: {
        ...base.campaign,
        campaign_id: "camp_bt7h_v3_fx_2027q1",
        champion_policy_id: "CHAMPION_V3_FX",
        n_groups: 62,
        rolls_completed: 1,
      },
      policies: [
        {
          ...base.policies[0]!,
          policy_id: "CHAMPION_V3_FX",
          state: "ACTIVE",
        },
      ],
      evaluations: {
        ...base.evaluations,
        rolling_20_25: {
          ...base.evaluations.rolling_20_25,
          status: "DESCRIPTIVE_WARNING",
          sample_size: 25,
          net_pnl_dollars: -320,
        },
        wp5b_cusum: {
          ...base.evaluations.wp5b_cusum,
          status: "DRIFT_ALERT",
          observed_count: 62,
          max_c_neg: 3.8,
          auto_mutate_strategy: false as const,
        },
      },
    };

    const payload = makeResearchPayload({
      heartbeat: {
        ...base.heartbeat,
        shadow_capture: {
          enabled: true,
          status: "PARTIAL_DEGRADED",
          lifecycle_mode: "FRESH_ACTIVE",
          post_restore_dispatch_armed: true,
          active_generation_id: "gen_20270315T140000Z_0010",
          last_attempt_utc: 1805119200,
          last_attempt_status: "FAILED",
          last_successful_capture_utc: 1805032800,
          fut_rows_written: 14,
          fx_rows_written: 6,
          inspected_rows_total: 10,
          clean_oos_rows_total: 80,
          per_campaign_verified: { camp_bt7h_v3_fut_2027q1: true },
          per_root_degraded_count: 1,
        },
      },
      campaigns_by_asset: {
        fut: futScope,
        fx: fxScope,
        legacy_v2: null,
      },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => payload,
      }),
    );

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("shadow-capture-card")).toBeDefined();
    });

    // Section 1 displays shadow_capture telemetry with separate last success vs last attempt
    expect(screen.getByTestId("shadow-capture-status-badge").textContent).toBe("PARTIAL_DEGRADED");
    expect(screen.getByTestId("shadow-capture-lifecycle-badge").textContent).toBe("FRESH_ACTIVE");
    expect(screen.getByTestId("shadow-capture-armed-badge").textContent).toBe("armed: true");
    expect(screen.getByTestId("shadow-capture-degraded-badge").textContent).toContain("1 degraded");
    expect(screen.getByTestId("shadow-capture-last-success").textContent).toBe(
      "2027-03-14T14:00:00Z",
    );
    expect(screen.getByTestId("shadow-capture-last-attempt").textContent).toContain("FAILED");
    expect(screen.getByTestId("shadow-capture-last-attempt").textContent).toContain(
      "2027-03-15T14:00:00Z",
    );

    // Defaults to FUT v3
    expect(screen.getByTestId("research-section-campaign").textContent).toContain(
      "camp_bt7h_v3_fut_2027q1",
    );
    expect(screen.getByTestId("policy-card-CHAMPION_V3_FUT")).toBeDefined();
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DATA_GATED");
    expect(screen.getByTestId("rolling-status-badge").textContent).toBe("OK");

    // Switch to FX v3 -> Sections 2, 3, AND 4 update
    fireEvent.click(screen.getByTestId("research-scope-tab-fx"));
    expect(screen.getByTestId("research-section-campaign").textContent).toContain(
      "camp_bt7h_v3_fx_2027q1",
    );
    expect(screen.getByTestId("policy-card-CHAMPION_V3_FX")).toBeDefined();
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DRIFT_ALERT");
    expect(screen.getByTestId("rolling-status-badge").textContent).toBe("DESCRIPTIVE_WARNING");

    // Switch to missing Legacy v2 cohort -> explicit badge, no crash, auto_mutate_strategy false
    fireEvent.click(screen.getByTestId("research-scope-tab-legacy_v2"));
    expect(screen.getByTestId("research-missing-cohort-badge")).toBeDefined();
    expect(screen.getByTestId("auto-mutate-badge").textContent).toBe("auto_mutate_strategy: false");
  });

  it("falls back cleanly to top-level payload when campaigns_by_asset is absent", async () => {
    /**
     * Contract: Older backend responses lacking campaigns_by_asset still render top-level
     * campaign, policies, and evaluations cleanly with zero uncaught errors.
     * Defect caught: Crash or blank drawer when backend predates R2 API shape.
     */
    const legacyPayload = makeResearchPayload();
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => legacyPayload,
      }),
    );

    render(<ResearchPanel isOpen={true} onClose={vi.fn()} />);

    await waitFor(() => {
      expect(screen.getByTestId("research-warehouse-status").textContent).toBe("OK");
    });

    expect(screen.getByTestId("research-section-campaign").textContent).toContain(
      "camp_bt7h_oos_2027q1",
    );
    expect(screen.getByTestId("policy-card-CHAMPION_PURE_135M")).toBeDefined();
    expect(screen.getByTestId("cusum-status-badge").textContent).toBe("DATA_GATED");
    expect(screen.queryByTestId("research-missing-cohort-badge")).toBeNull();
    expect(screen.queryByTestId("shadow-capture-card")).toBeNull();
  });
});
