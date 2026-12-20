import type { CSSProperties } from "react";
import type {
  AgentIndicatorTable,
  MtfTablePosition,
  TrendMagic405mGate,
  TrendMagic405mGateLevel,
  TrendMagicMtfTableRow,
  TrendMagicMtfTableRowStatus,
} from "../api/types";

export interface TrendMagicMtfTableProps {
  table: AgentIndicatorTable;
  position: MtfTablePosition;
  rightOffsetPx: number;
  bottomOffsetPx: number;
  precisionDigits: number;
}

const DEGRADED_STATUS_TOOLTIPS: Record<TrendMagicMtfTableRowStatus, string | null> = {
  ok: null,
  stale: "Stale data",
  incomplete: "Incomplete source bars",
  warmup: "Warming up",
  corrupted: "Corrupted coverage",
  no_data: "No local data",
};

const BULL_DOT_COLOR = "#22c55e";
const BEAR_DOT_COLOR = "#ef5350";
const UNAVAILABLE_DOT_COLOR = "#64748b";

function resolveRowDirectionVisual(row: TrendMagicMtfTableRow): {
  ariaLabel: "Bullish" | "Bearish" | "Unavailable";
  color: string;
  className: string;
} {
  if (row.direction === "bull" || (row.direction !== "bear" && row.is_bull === true)) {
    return {
      ariaLabel: "Bullish",
      color: BULL_DOT_COLOR,
      className: "tm-mtf-table__dot tm-mtf-table__dot--bull",
    };
  }
  if (row.direction === "bear" || row.is_bull === false) {
    return {
      ariaLabel: "Bearish",
      color: BEAR_DOT_COLOR,
      className: "tm-mtf-table__dot tm-mtf-table__dot--bear",
    };
  }
  return {
    ariaLabel: "Unavailable",
    color: UNAVAILABLE_DOT_COLOR,
    className: "tm-mtf-table__dot tm-mtf-table__dot--unavailable",
  };
}

function formatMtfLevel(level: number | null, precisionDigits: number): string {
  if (level === null || !Number.isFinite(level)) {
    return "—";
  }
  const safeDigits = Number.isInteger(precisionDigits)
    ? Math.max(0, Math.min(8, precisionDigits))
    : 2;
  return level.toFixed(safeDigits);
}

function stopPointerPropagation(event: { stopPropagation: () => void }): void {
  event.stopPropagation();
}

function roundHalfToEven(value: number): number {
  const floor = Math.floor(value);
  const diff = value - floor;
  let rounded: number;
  if (diff < 0.5) {
    rounded = floor;
  } else if (diff > 0.5) {
    rounded = floor + 1;
  } else {
    rounded = floor % 2 === 0 ? floor : floor + 1;
  }
  return Object.is(rounded, -0) ? 0 : rounded;
}

function formatGateCci(cci: number | null, level: TrendMagic405mGateLevel): string {
  if (cci === null || !Number.isFinite(cci)) {
    return "—";
  }
  if (level === "block" && Math.abs(cci) < 130.5) {
    return cci > 0 ? ">130" : "<-130";
  }
  const rounded = roundHalfToEven(cci);
  if (rounded === 0) {
    return cci < 0 || Object.is(cci, -0) ? "-0" : "+0";
  }
  return rounded > 0 ? `+${rounded}` : `${rounded}`;
}

function formatGateMetricsLine(gate: TrendMagic405mGate): string {
  if (gate.asset_class === "FX" || !gate.show_exhaustion_metrics) {
    const arrow = gate.tm_dir === "bull" ? "↑" : gate.tm_dir === "bear" ? "↓" : "—";
    return `405m FX · TM405 ${arrow}`;
  }
  if (
    gate.tm_age === null ||
    gate.cci === null ||
    gate.age_certainty === "unavailable"
  ) {
    return "405m FUT · Age — · CCI —";
  }
  const ageText = gate.age_certainty === "lower_bound" ? `≥${gate.tm_age}` : `${gate.tm_age}`;
  const cciText = formatGateCci(gate.cci, gate.level);
  return `405m FUT · Age ${ageText} · CCI ${cciText}`;
}

function formatGateTooltip(gate: TrendMagic405mGate): string {
  if (gate.cci === null || !Number.isFinite(gate.cci)) {
    return `405m Gate [${gate.asset_class}] · ${gate.source_status}`;
  }
  const ageText =
    gate.tm_age === null
      ? "—"
      : gate.age_certainty === "lower_bound"
        ? `≥${gate.tm_age}`
        : `${gate.tm_age}`;
  return `405m Gate [${gate.asset_class}] · CCI ${gate.cci} · Age ${ageText} (${gate.age_certainty}) · ${gate.reason_code}`;
}

export function TrendMagicMtfTable({
  table,
  position,
  rightOffsetPx,
  bottomOffsetPx,
  precisionDigits,
}: TrendMagicMtfTableProps) {
  const safeRight = Number.isFinite(rightOffsetPx) ? Math.max(0, Math.round(rightOffsetPx)) : 12;
  const safeBottom = Number.isFinite(bottomOffsetPx) ? Math.max(0, Math.round(bottomOffsetPx)) : 38;
  const positionStyle: CSSProperties =
    position === "bottom_right"
      ? {
          position: "absolute",
          pointerEvents: "auto",
          right: `${safeRight}px`,
          bottom: `${safeBottom}px`,
        }
      : {
          position: "absolute",
          pointerEvents: "auto",
          top: "10px",
          right: `${safeRight}px`,
        };

  return (
    <div
      className="tm-mtf-table-wrap"
      data-position={position}
      style={positionStyle}
      onPointerDown={stopPointerPropagation}
      onMouseDown={stopPointerPropagation}
    >
      <table className="tm-mtf-table" aria-label="Trend Magic Multi-Timeframe Table">
        <thead>
          <tr>
            <th scope="col">TF</th>
            <th scope="col">Level</th>
            <th scope="col">Dir</th>
          </tr>
        </thead>
        <tbody>
          {table.rows.map((row) => {
            const dot = resolveRowDirectionVisual(row);
            const statusTooltip = DEGRADED_STATUS_TOOLTIPS[row.status] ?? null;
            return (
              <tr
                key={row.timeframe}
                className={
                  statusTooltip !== null
                    ? "tm-mtf-table__row tm-mtf-table__row--degraded"
                    : "tm-mtf-table__row"
                }
                data-status={row.status}
                title={statusTooltip ?? undefined}
              >
                <td className="tm-mtf-table__cell tm-mtf-table__cell--tf">
                  <span>{row.timeframe}</span>
                </td>
                <td className="tm-mtf-table__cell tm-mtf-table__cell--level">
                  {formatMtfLevel(row.level, precisionDigits)}
                </td>
                <td className="tm-mtf-table__cell tm-mtf-table__cell--dir">
                  <div className="tm-mtf-table__dir-wrap">
                    <span
                      role="img"
                      aria-label={dot.ariaLabel}
                      className={dot.className}
                      style={{ backgroundColor: dot.color }}
                    />
                    {statusTooltip !== null && (
                      <span
                        className="tm-mtf-table__status-badge"
                        title={statusTooltip}
                        aria-label={statusTooltip}
                      >
                        !
                      </span>
                    )}
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {table.gate_405m && (
        <div
          className="tm-mtf-gate"
          data-level={table.gate_405m.level}
          data-reason={table.gate_405m.reason_code}
          title={formatGateTooltip(table.gate_405m)}
        >
          <div className="tm-mtf-gate__metrics">{formatGateMetricsLine(table.gate_405m)}</div>
          <div className={`tm-mtf-gate__pill tm-mtf-gate__pill--${table.gate_405m.level}`}>
            {table.gate_405m.action_label}
          </div>
        </div>
      )}
    </div>
  );
}
