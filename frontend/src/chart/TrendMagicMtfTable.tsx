import type { CSSProperties } from "react";
import type {
  AgentIndicatorTable,
  MtfTablePosition,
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
    </div>
  );
}
