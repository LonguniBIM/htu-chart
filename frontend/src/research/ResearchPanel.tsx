import { useCallback, useEffect, useRef, useState } from "react";
import { ApiError, fetchResearchStatus } from "../api/client";
import type {
  ResearchAssetScopeKey,
  ResearchCampaignScope,
  ResearchMilestoneSentRecord,
  ResearchPolicyEntry,
  ResearchStatusResponse,
  ResearchWarehouseStatus,
} from "../api/types";

export interface ResearchPanelProps {
  isOpen: boolean;
  onClose: () => void;
  onAuthError?: ((status: number, message: string) => void) | undefined;
}

type BadgeTone = "green" | "amber" | "yellow" | "red" | "neutral";

function formatUtcTimestamp(sec: number | null | undefined): string {
  if (sec === null || sec === undefined || !Number.isFinite(sec) || sec <= 0) {
    return "—";
  }
  const d = new Date(sec * 1000);
  if (Number.isNaN(d.getTime())) {
    return "Invalid";
  }
  return d.toISOString().replace(".000Z", "Z");
}

function formatSignedUsd(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) {
    return "—";
  }
  const sign = value > 0 ? "+" : value < 0 ? "-" : "";
  return `${sign}$${Math.abs(value).toFixed(2)}`;
}

function warehouseTone(status: ResearchWarehouseStatus): BadgeTone {
  switch (status) {
    case "OK":
      return "green";
    case "LOCK_BUSY":
    case "DEGRADED":
      return "amber";
    case "NOT_FOUND":
      return "red";
  }
}

function gdriveTone(status: string): BadgeTone {
  if (status === "REMOTE_CONFIRMED") {
    return "green";
  }
  if (status === "LOCAL_EXPORT_READY") {
    return "amber";
  }
  if (status === "STALE_EXPORT" || status === "NOT_EXPORTED") {
    return "red";
  }
  return "neutral";
}

function mirrorTone(status: string): BadgeTone {
  if (status === "MIRRORED") {
    return "green";
  }
  if (status === "SKIPPED" || status === "UNCONFIGURED") {
    return "neutral";
  }
  return "amber";
}

function policyStateTone(policy: ResearchPolicyEntry): BadgeTone {
  if (policy.barred) {
    return "red";
  }
  switch (policy.state) {
    case "ACTIVE":
    case "APPROVED":
    case "STATISTICALLY_ELIGIBLE":
      return "green";
    case "EVALUATING":
    case "PROPOSED":
      return "amber";
    case "REJECTED":
    case "INSUFFICIENT_EVIDENCE":
      return "red";
    default:
      return "neutral";
  }
}

function cusumTone(status: string): BadgeTone {
  if (status === "IN_CONTROL") {
    return "green";
  }
  if (status === "DRIFT_ALERT") {
    return "red";
  }
  return "amber";
}

function rollingTone(status: string): BadgeTone {
  if (status === "OK") {
    return "green";
  }
  if (status === "WARNING" || status === "DESCRIPTIVE_WARNING") {
    return "red";
  }
  return "amber";
}

function milestoneAlertTone(rec: ResearchMilestoneSentRecord): BadgeTone {
  const statuses = Object.values(rec.channels ?? {}).map((c) => String(c?.status ?? ""));
  if (statuses.some((s) => s === "SENT")) {
    return "green";
  }
  const attempted = statuses.filter(
    (s) => s !== "" && s !== "CLAIMED_PENDING" && !s.startsWith("SKIPPED"),
  );
  if (
    attempted.length > 0 &&
    attempted.every((s) => s === "FAILED" || s === "TIMEOUT_BUDGET_EXCEEDED")
  ) {
    return "red";
  }
  return "yellow";
}

function shadowCaptureTone(status: string | null): BadgeTone {
  if (status === "COMPLETED") {
    return "green";
  }
  if (
    status === "PARTIAL_DEGRADED" ||
    status === "SKIPPED_DISABLED" ||
    status === "SKIPPED"
  ) {
    return "amber";
  }
  if (
    status === "FAILED" ||
    status === "STOPPED_RESOURCE_GUARD" ||
    status === "BUSY_LOCK_CONTENTION"
  ) {
    return "red";
  }
  return "neutral";
}

function lifecycleModeTone(mode: string | null): BadgeTone {
  if (mode === "FRESH_ACTIVE") {
    return "green";
  }
  if (mode === "RESTORED_DISARMED") {
    return "amber";
  }
  return "neutral";
}

const SCOPE_TABS: ReadonlyArray<{ key: ResearchAssetScopeKey; label: string }> = [
  { key: "fut", label: "FUT v3 (4)" },
  { key: "fx", label: "FX v3 (3)" },
  { key: "legacy_v2", label: "Legacy v2" },
];

export function ResearchPanel({ isOpen, onClose, onAuthError }: ResearchPanelProps) {
  const [data, setData] = useState<ResearchStatusResponse | null>(null);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);
  const [selectedScope, setSelectedScope] = useState<ResearchAssetScopeKey | null>(null);
  const activeControllerRef = useRef<AbortController | null>(null);
  const requestSeqRef = useRef<number>(0);

  const abortInFlight = useCallback(() => {
    const existing = activeControllerRef.current;
    if (existing !== null) {
      activeControllerRef.current = null;
      existing.abort();
    }
  }, []);

  const loadStatus = useCallback(
    async (refresh: boolean) => {
      abortInFlight();
      const controller = new AbortController();
      activeControllerRef.current = controller;
      const reqSeq = ++requestSeqRef.current;
      setLoading(true);
      setError(null);
      try {
        const snapshot = await fetchResearchStatus({ refresh }, controller.signal);
        if (controller.signal.aborted || reqSeq !== requestSeqRef.current) {
          return;
        }
        setData(snapshot);
      } catch (err: unknown) {
        if (
          controller.signal.aborted ||
          reqSeq !== requestSeqRef.current ||
          (err instanceof DOMException && err.name === "AbortError")
        ) {
          return;
        }
        if (err instanceof ApiError && (err.status === 401 || err.status === 403)) {
          onAuthError?.(err.status, err.detail);
          return;
        }
        setError(err instanceof Error ? err.message : "Failed to load research status");
      } finally {
        if (activeControllerRef.current === controller) {
          activeControllerRef.current = null;
          setLoading(false);
        }
      }
    },
    [abortInFlight, onAuthError],
  );

  useEffect(() => {
    if (!isOpen) {
      abortInFlight();
      setLoading(false);
      return;
    }
    void loadStatus(false);
    return () => {
      abortInFlight();
    };
  }, [abortInFlight, isOpen, loadStatus]);

  if (!isOpen) {
    return null;
  }

  const heartbeat = data?.heartbeat;
  const campaignsByAsset = data?.campaigns_by_asset;
  const hasAssetScopes = campaignsByAsset !== undefined;

  const defaultScope: ResearchAssetScopeKey = campaignsByAsset?.fut
    ? "fut"
    : campaignsByAsset?.fx
      ? "fx"
      : "legacy_v2";
  const effectiveScope: ResearchAssetScopeKey = selectedScope ?? defaultScope;

  const resolvedScope: ResearchCampaignScope | null =
    data === null
      ? null
      : hasAssetScopes
        ? (campaignsByAsset[effectiveScope] ?? null)
        : {
            campaign: data.campaign,
            policies: data.policies,
            evaluations: data.evaluations,
          };

  const campaign = resolvedScope?.campaign;
  const policies = resolvedScope?.policies ?? [];
  const evaluations = resolvedScope?.evaluations;
  const missingSelectedCohort = data !== null && hasAssetScopes && resolvedScope === null;
  const shadowCapture = heartbeat?.shadow_capture;

  const milestones: Array<{
    key: "S01_READY" | "WP5B_READY" | "WP5C_READY";
    label: string;
    target: number;
    requirementHint: string;
  }> = [
    {
      key: "S01_READY",
      label: "S01 Rule Ablations",
      target: campaign?.targets.s01 ?? 30,
      requirementHint: "≥30 groups, ≥8w, ≥10 Globex days, ≥8W/≥8L",
    },
    {
      key: "WP5B_READY",
      label: "WP5B Conditional ML / CUSUM",
      target: campaign?.targets.wp5b ?? 60,
      requirementHint: "≥60 groups, ≥16w, ≥15 minority class",
    },
    {
      key: "WP5C_READY",
      label: "WP5C Multi-Contract Roll",
      target: campaign?.targets.wp5c ?? 200,
      requirementHint: "≥200 groups, ≥45w, ≥2 OOS rollovers",
    },
  ];

  const sentAlerts = campaign ? Object.entries(campaign.milestone_alerts_sent) : [];

  return (
    <aside className="research-drawer" data-testid="research-panel" aria-label="Research & ML Monitor">
      <div className="research-drawer__header">
        <div>
          <strong>Research &amp; ML Monitor</strong>
          <span className="research-subtitle">Read-Only BT_7H Shadow &amp; Governance</span>
        </div>
        <div className="research-drawer__actions">
          <button
            type="button"
            className="terminal-button"
            data-testid="research-refresh-btn"
            disabled={loading}
            onClick={() => void loadStatus(true)}
          >
            {loading ? "Refreshing..." : "Refresh"}
          </button>
          <button
            type="button"
            className="terminal-button"
            data-testid="research-close-btn"
            onClick={onClose}
          >
            Close
          </button>
        </div>
      </div>

      {error !== null && (
        <div className="research-error" role="alert">
          {error}
        </div>
      )}

      {data === null && loading && (
        <p className="research-empty">Loading read-only research warehouse snapshot...</p>
      )}

      {data !== null && heartbeat !== undefined && (
        <>
          {/* Section 1: Archive Heartbeat & 3-Tier Backup */}
          <section className="research-section" data-testid="research-section-heartbeat">
            <div className="research-section__head">
              <span className="research-section__title">1. Archive Heartbeat &amp; 3-Tier Backup</span>
              <span
                data-testid="research-warehouse-status"
                className={`research-badge research-badge--${warehouseTone(heartbeat.warehouse_status)}`}
              >
                {heartbeat.warehouse_status}
              </span>
            </div>

            {heartbeat.stale_cache && (
              <div className="research-warn-banner">
                Showing cached snapshot while 21:00 VN DuckDB writer lock is active.
              </div>
            )}
            {heartbeat.error !== null && (
              <div className="research-warn-banner">{heartbeat.error}</div>
            )}

            <div className="research-kv-grid">
              <div className="research-kv">
                <span>Active Generation</span>
                <strong>{heartbeat.active_generation_id ?? "—"}</strong>
              </div>
              <div className="research-kv">
                <span>Last 21:00 VN Sync</span>
                <strong>
                  {heartbeat.last_daily_sync_status ?? "—"} ·{" "}
                  {formatUtcTimestamp(heartbeat.last_daily_sync_utc)}
                </strong>
              </div>
              <div className="research-kv">
                <span>Peak RSS</span>
                <strong>
                  {heartbeat.peak_rss_mb !== null ? `${heartbeat.peak_rss_mb.toFixed(1)} MB` : "—"}
                </strong>
              </div>
              <div className="research-kv">
                <span>Snapshot Checked</span>
                <strong>{formatUtcTimestamp(heartbeat.checked_at_utc)}</strong>
              </div>
            </div>

            <div className="research-tier-grid">
              <div className="research-tier-card" data-testid="tier-d-local">
                <div className="research-tier-card__row">
                  <span>Tier 1 · D: Local</span>
                  <span
                    className={`research-badge research-badge--${
                      heartbeat.storage_tiers.d_local.status === "OK" ? "green" : "red"
                    }`}
                  >
                    {heartbeat.storage_tiers.d_local.status}
                  </span>
                </div>
                <small>{heartbeat.storage_tiers.d_local.generation_id ?? "—"}</small>
              </div>

              <div className="research-tier-card" data-testid="tier-e-mirror">
                <div className="research-tier-card__row">
                  <span>Tier 2 · E: Mirror</span>
                  <span
                    className={`research-badge research-badge--${mirrorTone(
                      heartbeat.storage_tiers.e_mirror.status,
                    )}`}
                  >
                    {heartbeat.storage_tiers.e_mirror.status}
                  </span>
                </div>
                <small>
                  {heartbeat.storage_tiers.e_mirror.verified_files ?? 0} files ·{" "}
                  {heartbeat.storage_tiers.e_mirror.retained_count} gens retained
                </small>
              </div>

              <div className="research-tier-card" data-testid="tier-gdrive">
                <div className="research-tier-card__row">
                  <span>Tier 3 · Google Drive</span>
                  <span
                    data-testid="tier-gdrive-badge"
                    className={`research-badge research-badge--${gdriveTone(
                      heartbeat.storage_tiers.gdrive.status,
                    )}`}
                  >
                    {heartbeat.storage_tiers.gdrive.status}
                  </span>
                </div>
                <small>
                  off_device_protected:{" "}
                  {heartbeat.storage_tiers.gdrive.off_device_protected ? "true" : "false"}
                  {heartbeat.storage_tiers.gdrive.exported_generation_id &&
                  heartbeat.storage_tiers.gdrive.status === "STALE_EXPORT"
                    ? ` · exported_gen: ${heartbeat.storage_tiers.gdrive.exported_generation_id}`
                    : ""}
                  {heartbeat.storage_tiers.gdrive.last_remote_confirmed_generation_id
                    ? ` · last REMOTE_CONFIRMED: ${heartbeat.storage_tiers.gdrive.last_remote_confirmed_generation_id}`
                    : ""}
                </small>
              </div>
            </div>

            {shadowCapture !== undefined && (
              <div className="research-tier-card" data-testid="shadow-capture-card">
                <div className="research-tier-card__row">
                  <span>Last Shadow Capture</span>
                  <div className="research-chip-row">
                    <span
                      data-testid="shadow-capture-status-badge"
                      className={`research-badge research-badge--${shadowCaptureTone(
                        shadowCapture.status,
                      )}`}
                    >
                      {shadowCapture.status ?? "UNAVAILABLE"}
                    </span>
                    <span
                      data-testid="shadow-capture-lifecycle-badge"
                      className={`research-badge research-badge--${lifecycleModeTone(
                        shadowCapture.lifecycle_mode,
                      )}`}
                    >
                      {shadowCapture.lifecycle_mode ?? "UNKNOWN"}
                    </span>
                    <span
                      data-testid="shadow-capture-armed-badge"
                      className={`research-badge research-badge--${
                        shadowCapture.post_restore_dispatch_armed ? "green" : "amber"
                      }`}
                    >
                      armed: {shadowCapture.post_restore_dispatch_armed ? "true" : "false"}
                    </span>
                    {shadowCapture.per_root_degraded_count > 0 && (
                      <span
                        data-testid="shadow-capture-degraded-badge"
                        className="research-badge research-badge--red"
                      >
                        {shadowCapture.per_root_degraded_count} degraded
                      </span>
                    )}
                  </div>
                </div>
                <div className="research-kv-grid">
                  <div className="research-kv">
                    <span>Last Successful Capture</span>
                    <strong data-testid="shadow-capture-last-success">
                      {formatUtcTimestamp(shadowCapture.last_successful_capture_utc)}
                    </strong>
                  </div>
                  <div className="research-kv">
                    <span>Last Attempt</span>
                    <strong data-testid="shadow-capture-last-attempt">
                      {shadowCapture.last_attempt_status ?? "—"} ·{" "}
                      {formatUtcTimestamp(shadowCapture.last_attempt_utc)}
                    </strong>
                  </div>
                </div>
                <small>
                  FUT rows: {shadowCapture.fut_rows_written} · FX rows:{" "}
                  {shadowCapture.fx_rows_written} · Clean OOS: {shadowCapture.clean_oos_rows_total}{" "}
                  · Inspected: {shadowCapture.inspected_rows_total}
                </small>
              </div>
            )}
          </section>

          {/* Asset Scope Switcher (v3 multi-campaign) */}
          <div
            className="research-chip-row"
            role="tablist"
            aria-label="Research asset scope"
            data-testid="research-scope-switcher"
          >
            {SCOPE_TABS.map((tab) => {
              const isSelected = effectiveScope === tab.key;
              const isPresent = !hasAssetScopes || campaignsByAsset[tab.key] !== null;
              return (
                <button
                  key={tab.key}
                  type="button"
                  role="tab"
                  aria-selected={isSelected}
                  data-testid={`research-scope-tab-${tab.key}`}
                  className={`terminal-button ${isSelected ? "terminal-button--active" : ""}`}
                  onClick={() => setSelectedScope(tab.key)}
                >
                  {tab.label}
                  {!isPresent ? " (missing)" : ""}
                </button>
              );
            })}
          </div>

          {missingSelectedCohort && (
            <div
              className="research-warn-banner"
              data-testid="research-missing-cohort-badge"
            >
              Selected cohort ({effectiveScope.toUpperCase()}) is not frozen or present in the
              warehouse.
            </div>
          )}

          {/* Section 2: Frozen Campaign & Clean OOS Progress */}
          <section className="research-section" data-testid="research-section-campaign">
            <div className="research-section__head">
              <span className="research-section__title">2. Frozen Campaign &amp; Clean OOS</span>
              <span
                className={`research-badge research-badge--${
                  campaign?.status === "FROZEN"
                    ? "green"
                    : missingSelectedCohort
                      ? "amber"
                      : "neutral"
                }`}
              >
                {campaign?.status ?? (missingSelectedCohort ? "MISSING_COHORT" : "NONE")}
              </span>
            </div>

            {campaign !== undefined ? (
              <>
                <div className="research-kv-grid">
                  <div className="research-kv">
                    <span>Campaign ID</span>
                    <strong>{campaign.campaign_id ?? "—"}</strong>
                  </div>
                  <div className="research-kv">
                    <span>Champion Policy</span>
                    <strong>{campaign.champion_policy_id ?? "—"}</strong>
                  </div>
                  <div className="research-kv">
                    <span>Excluded Windows</span>
                    <strong>
                      {campaign.excluded_windows.join(", ")} ({campaign.excluded_oct_dec_2026_count}{" "}
                      rows)
                    </strong>
                  </div>
                  <div className="research-kv">
                    <span>Clean OOS Balance</span>
                    <strong>
                      {campaign.n_groups} groups · {campaign.active_weeks}w · {campaign.globex_days}
                      d · {campaign.wins}W/{campaign.losses}L · {campaign.rolls_completed} rolls
                    </strong>
                  </div>
                </div>

                <div className="research-progress-list">
                  {milestones.map((item) => {
                    const ready = campaign.milestones_ready[item.key];
                    const pct = Math.min(100, Math.round((campaign.n_groups / item.target) * 100));
                    return (
                      <div
                        key={item.key}
                        className={`research-progress ${ready ? "research-progress--ready" : ""}`}
                        data-testid={`milestone-progress-${item.key}`}
                      >
                        <div className="research-progress__top">
                          <span>
                            <strong>{item.key}</strong> · {item.label}
                          </span>
                          <span
                            className={`research-badge research-badge--${ready ? "green" : "amber"}`}
                          >
                            {campaign.n_groups} / {item.target} {ready ? "READY" : "COLLECTING"}
                          </span>
                        </div>
                        <div
                          className="research-progress__track"
                          role="progressbar"
                          aria-label={`${item.key} progress`}
                          aria-valuemin={0}
                          aria-valuemax={item.target}
                          aria-valuenow={Math.min(campaign.n_groups, item.target)}
                        >
                          <div
                            className={`research-progress__fill ${
                              ready ? "research-progress__fill--ready" : ""
                            }`}
                            style={{ width: `${pct}%` }}
                          />
                        </div>
                        <small className="research-progress__hint">{item.requirementHint}</small>
                      </div>
                    );
                  })}
                </div>

                <div className="research-alerts-sent" data-testid="milestone-alerts-sent">
                  <span className="research-subtle-label">Milestone Alerts Sent:</span>
                  {sentAlerts.length === 0 ? (
                    <span className="research-muted">None dispatched yet</span>
                  ) : (
                    <div className="research-chip-row">
                      {sentAlerts.map(([key, rec]) => (
                        <span
                          key={key}
                          data-testid={`milestone-sent-badge-${key}`}
                          className={`research-badge research-badge--${milestoneAlertTone(rec)}`}
                        >
                          {key} @ {formatUtcTimestamp(rec.sent_at_utc)}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              </>
            ) : (
              <p className="research-empty">No campaign data for the selected scope.</p>
            )}
          </section>

          {/* Section 3: Policy Registry & Promotion States */}
          <section className="research-section" data-testid="research-section-policies">
            <div className="research-section__head">
              <span className="research-section__title">3. Policy Registry &amp; Promotion States</span>
              <span className="research-badge research-badge--neutral">{policies.length}</span>
            </div>

            {policies.length === 0 ? (
              <p className="research-empty">No policy definitions registered.</p>
            ) : (
              <div className="research-policy-list">
                {policies.map((pol) => (
                  <div
                    key={pol.policy_id}
                    className={`research-policy-card ${
                      pol.barred ? "research-policy-card--barred" : ""
                    }`}
                    data-testid={`policy-card-${pol.policy_id}`}
                  >
                    <div className="research-policy-card__top">
                      <strong>{pol.policy_id}</strong>
                      <div className="research-chip-row">
                        {pol.barred && (
                          <span
                            data-testid={`policy-barred-${pol.policy_id}`}
                            className="research-badge research-badge--red"
                          >
                            BARRED ({pol.spec_completeness_status})
                          </span>
                        )}
                        <span
                          className={`research-badge research-badge--${policyStateTone(pol)}`}
                        >
                          {pol.state}
                        </span>
                      </div>
                    </div>
                    <div className="research-policy-card__meta">
                      <span>v{pol.policy_version}</span>
                      <span>status: {pol.policy_status}</span>
                      <span>exec: {pol.is_executable ? "yes" : "no"}</span>
                      <span>MGC: {pol.mgc_role}</span>
                    </div>
                    {(pol.incompleteness_reason ?? pol.transition_reason) !== null && (
                      <small className="research-policy-card__reason">
                        {pol.incompleteness_reason ?? pol.transition_reason}
                      </small>
                    )}
                  </div>
                ))}
              </div>
            )}
          </section>

          {/* Section 4: Evaluations (V09, Rolling 20/25, WP5B/CUSUM) */}
          <section className="research-section" data-testid="research-section-evaluations">
            <div className="research-section__head">
              <span className="research-section__title">4. Evaluations &amp; Drift Monitor</span>
              <span
                data-testid="auto-mutate-badge"
                className="research-badge research-badge--green"
              >
                auto_mutate_strategy: false
              </span>
            </div>

            {evaluations !== undefined ? (
              <div className="research-eval-grid">
                <div className="research-eval-card" data-testid="eval-v09-card">
                  <div className="research-tier-card__row">
                    <strong>V09 Historical Replay</strong>
                    <span
                      className={`research-badge research-badge--${
                        evaluations.v09_replay?.outcome_status === "REPRODUCED"
                          ? "green"
                          : evaluations.v09_replay
                            ? "amber"
                            : "neutral"
                      }`}
                    >
                      {evaluations.v09_replay?.outcome_status ?? "NONE"}
                    </span>
                  </div>
                  {evaluations.v09_replay !== null ? (
                    <small>
                      legacy: {evaluations.v09_replay.legacy_filled ?? "—"} (
                      {formatSignedUsd(evaluations.v09_replay.legacy_net_pnl)}) vs active:{" "}
                      {evaluations.v09_replay.active_filled ?? "—"} (
                      {formatSignedUsd(evaluations.v09_replay.active_net_pnl)}) · cutoff div:{" "}
                      {evaluations.v09_replay.cutoff_divergence_count ?? 0}
                    </small>
                  ) : (
                    <small>No V09 replay run recorded.</small>
                  )}
                </div>

                <div className="research-eval-card" data-testid="eval-rolling-card">
                  <div className="research-tier-card__row">
                    <strong>Rolling 20 / 25 Monitor</strong>
                    <span
                      data-testid="rolling-status-badge"
                      className={`research-badge research-badge--${rollingTone(
                        evaluations.rolling_20_25.status,
                      )}`}
                    >
                      {evaluations.rolling_20_25.status}
                    </span>
                  </div>
                  <small>
                    sample: {evaluations.rolling_20_25.sample_size} /{" "}
                    {evaluations.rolling_20_25.window_size} · WR:{" "}
                    {evaluations.rolling_20_25.win_rate_pct !== null
                      ? `${evaluations.rolling_20_25.win_rate_pct.toFixed(1)}%`
                      : "—"}{" "}
                    · PnL: {formatSignedUsd(evaluations.rolling_20_25.net_pnl_dollars)}
                    {evaluations.rolling_20_25.window_20 && evaluations.rolling_20_25.window_25
                      ? ` (20t: ${evaluations.rolling_20_25.window_20.status}, 25t: ${evaluations.rolling_20_25.window_25.status})`
                      : ""}
                  </small>
                </div>

                <div className="research-eval-card" data-testid="eval-cusum-card">
                  <div className="research-tier-card__row">
                    <strong>WP5B / CUSUM Drift</strong>
                    <span
                      data-testid="cusum-status-badge"
                      className={`research-badge research-badge--${cusumTone(
                        evaluations.wp5b_cusum.status,
                      )}`}
                    >
                      {evaluations.wp5b_cusum.status}
                    </span>
                  </div>
                  <small>
                    observed: {evaluations.wp5b_cusum.observed_count} /{" "}
                    {evaluations.wp5b_cusum.required_n_groups}
                    {evaluations.wp5b_cusum.detail_status &&
                    evaluations.wp5b_cusum.detail_status !== evaluations.wp5b_cusum.status
                      ? ` (${evaluations.wp5b_cusum.detail_status})`
                      : ""}
                    {" · "}max C+: {evaluations.wp5b_cusum.max_c_pos.toFixed(2)} · max C-:{" "}
                    {evaluations.wp5b_cusum.max_c_neg.toFixed(2)} · auto_mutate_strategy: false
                  </small>
                </div>
              </div>
            ) : (
              <p className="research-empty">No evaluation data for the selected scope.</p>
            )}
          </section>
        </>
      )}
    </aside>
  );
}
