/**
 * Snap an extrapolated future crosshair timestamp to the nearest bar-open boundary
 * ahead of `lastBarTime` for the active pane's timeframe (`>= 1` step ahead).
 */
export function snapFutureCrosshairTime(
  extrapolatedTime: number,
  lastBarTime: number,
  tfSec: number,
): number | null {
  if (
    !Number.isFinite(extrapolatedTime) ||
    !Number.isFinite(lastBarTime) ||
    !Number.isFinite(tfSec) ||
    tfSec <= 0 ||
    extrapolatedTime <= lastBarTime
  ) {
    return null;
  }
  const stepsAhead = Math.max(1, Math.round((extrapolatedTime - lastBarTime) / tfSec));
  return lastBarTime + stepsAhead * tfSec;
}
