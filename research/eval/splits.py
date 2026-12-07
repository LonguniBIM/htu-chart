"""WP5A-Harness: Grouped label-support purging, fold-local transforms, weekly 20/25 alerts & nullable PBO/PSI (SPEC §7.2, §7.6, S02)."""

from __future__ import annotations

import itertools
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class GroupedObservation:
    """Observation grouped by opportunity_id/group_id with explicit label-support interval."""

    event_id: str
    opportunity_id: str
    group_id: str
    decision_time_utc: int
    label_end_utc: int
    features: Mapping[str, float]
    label: float
    net_pnl_dollars: float | None = None
    week_key: str | None = None


@dataclass(frozen=True)
class PurgedFold:
    """Single grouped & label-support-purged CV fold."""

    fold_index: int
    train_indices: tuple[int, ...]
    test_indices: tuple[int, ...]
    purged_indices: tuple[int, ...]
    train_group_ids: tuple[str, ...]
    test_group_ids: tuple[str, ...]
    purged_group_ids: tuple[str, ...]


def count_groups(observations: Sequence[GroupedObservation]) -> int:
    """Report N_groups explicitly as the primary block count (SPEC §7.2, F19)."""
    return len({obs.group_id for obs in observations})


def _intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start <= b_end and b_start <= a_end


def build_grouped_purged_splits(
    observations: Sequence[GroupedObservation],
    *,
    n_splits: int = 5,
    embargo_sec: int = 0,
) -> tuple[PurgedFold, ...]:
    """Chronologically partition by group_id and purge all overlapping label-support train groups (S02).

    Guarantees:
    - Simultaneous indices, shared zones, and variants sharing group_id never split across train/test.
    - Any training group whose [min_decision_time_utc, max_label_end_utc] overlaps any test group's
      [min_decision_time_utc, max_label_end_utc + embargo_sec] is purged from train_indices.
    """
    if n_splits < 2:
        raise ValueError(f"n_splits must be >= 2, got {n_splits}")
    if embargo_sec < 0:
        raise ValueError(f"embargo_sec must be >= 0, got {embargo_sec}")

    group_to_indices: dict[str, list[int]] = {}
    group_bounds: dict[str, tuple[int, int]] = {}

    for idx, obs in enumerate(observations):
        if obs.label_end_utc < obs.decision_time_utc:
            raise ValueError(
                f"Observation {obs.event_id} has label_end_utc ({obs.label_end_utc}) < "
                f"decision_time_utc ({obs.decision_time_utc})"
            )
        group_to_indices.setdefault(obs.group_id, []).append(idx)
        if obs.group_id not in group_bounds:
            group_bounds[obs.group_id] = (obs.decision_time_utc, obs.label_end_utc)
        else:
            prev_s, prev_e = group_bounds[obs.group_id]
            group_bounds[obs.group_id] = (
                min(prev_s, obs.decision_time_utc),
                max(prev_e, obs.label_end_utc),
            )

    ordered_groups = sorted(group_bounds.keys(), key=lambda g: (group_bounds[g][0], g))
    if len(ordered_groups) < n_splits:
        raise ValueError(
            f"Not enough groups ({len(ordered_groups)}) for n_splits={n_splits}"
        )

    # Contiguous chronological partitioning of groups into n_splits folds
    base_size, remainder = divmod(len(ordered_groups), n_splits)
    fold_groups: list[list[str]] = []
    cursor = 0
    for k in range(n_splits):
        size = base_size + (1 if k < remainder else 0)
        fold_groups.append(ordered_groups[cursor : cursor + size])
        cursor += size

    folds: list[PurgedFold] = []
    for k, test_g_list in enumerate(fold_groups):
        test_g_set = set(test_g_list)
        test_intervals = [
            (group_bounds[g][0], group_bounds[g][1] + embargo_sec) for g in test_g_list
        ]

        train_g_list: list[str] = []
        purged_g_list: list[str] = []
        for g in ordered_groups:
            if g in test_g_set:
                continue
            g_start, g_end = group_bounds[g]
            overlaps_any_test = any(
                _intervals_overlap(g_start, g_end, t_start, t_end)
                for t_start, t_end in test_intervals
            )
            if overlaps_any_test:
                purged_g_list.append(g)
            else:
                train_g_list.append(g)

        train_idx = tuple(sorted(i for g in train_g_list for i in group_to_indices[g]))
        test_idx = tuple(sorted(i for g in test_g_list for i in group_to_indices[g]))
        purged_idx = tuple(sorted(i for g in purged_g_list for i in group_to_indices[g]))

        folds.append(
            PurgedFold(
                fold_index=k,
                train_indices=train_idx,
                test_indices=test_idx,
                purged_indices=purged_idx,
                train_group_ids=tuple(train_g_list),
                test_group_ids=tuple(test_g_list),
                purged_group_ids=tuple(purged_g_list),
            )
        )

    return tuple(folds)


def verify_no_label_support_leakage(
    observations: Sequence[GroupedObservation],
    fold: PurgedFold,
    *,
    embargo_sec: int = 0,
) -> bool:
    """Return True iff fold has zero group overlap and zero label-support interval overlap."""
    if set(fold.train_group_ids) & set(fold.test_group_ids):
        return False
    for ti in fold.train_indices:
        tr = observations[ti]
        for tei in fold.test_indices:
            te = observations[tei]
            if tr.group_id == te.group_id:
                return False
            if _intervals_overlap(
                tr.decision_time_utc,
                tr.label_end_utc,
                te.decision_time_utc,
                te.label_end_utc + embargo_sec,
            ):
                return False
    return True


@dataclass(frozen=True)
class FoldLocalStandardizer:
    """Strictly fold-local z-score standardizer fit ONLY on purged training observations (S02)."""

    feature_names: tuple[str, ...]
    means: Mapping[str, float]
    stds: Mapping[str, float]

    @classmethod
    def fit(
        cls,
        train_observations: Sequence[GroupedObservation],
        feature_names: Sequence[str],
    ) -> FoldLocalStandardizer:
        if not train_observations:
            raise ValueError("Cannot fit FoldLocalStandardizer on empty training fold")
        names = tuple(feature_names)
        means: dict[str, float] = {}
        stds: dict[str, float] = {}
        n = float(len(train_observations))
        for name in names:
            vals = [float(obs.features[name]) for obs in train_observations]
            mu = sum(vals) / n
            var = sum((v - mu) ** 2 for v in vals) / n
            sd = math.sqrt(var)
            means[name] = mu
            stds[name] = sd if sd > 1e-12 else 1.0
        return cls(feature_names=names, means=means, stds=stds)

    def transform_one(self, features: Mapping[str, float]) -> dict[str, float]:
        return {
            name: (float(features[name]) - self.means[name]) / self.stds[name]
            for name in self.feature_names
        }

    def transform_many(self, observations: Sequence[GroupedObservation]) -> list[dict[str, float]]:
        return [self.transform_one(obs.features) for obs in observations]


@dataclass(frozen=True)
class RollingWindowWarning:
    """Descriptive rolling 20/25 trade warning (SPEC §7.6; NEVER auto-mutates active strategy)."""

    window_size: Literal[20, 25]
    observed_trades: int
    rolling_wr_fraction: float | None
    rolling_net_pnl_dollars: float | None
    status: Literal["INSUFFICIENT_TRADES", "OK", "DESCRIPTIVE_WARNING"]
    warning_codes: tuple[str, ...]
    auto_mutate_strategy: Literal[False] = False


def compute_weekly_descriptive_alerts(
    closed_trade_net_pnls: Sequence[float],
    *,
    wr_warning_floor: float = 0.40,
) -> tuple[RollingWindowWarning, RollingWindowWarning]:
    """Compute descriptive rolling 20-trade and 25-trade warnings (SPEC §7.6)."""
    results: list[RollingWindowWarning] = []
    n_obs = len(closed_trade_net_pnls)
    for win in (20, 25):
        if n_obs < win:
            results.append(
                RollingWindowWarning(
                    window_size=win,  # type: ignore[arg-type]
                    observed_trades=n_obs,
                    rolling_wr_fraction=None,
                    rolling_net_pnl_dollars=None,
                    status="INSUFFICIENT_TRADES",
                    warning_codes=(),
                )
            )
            continue
        tail = [float(x) for x in closed_trade_net_pnls[-win:]]
        wr = sum(1 for x in tail if x > 0.0) / float(win)
        net_sum = sum(tail)
        codes: list[str] = []
        if wr < wr_warning_floor:
            codes.append(f"ROLLING_{win}_WR_BELOW_{int(round(wr_warning_floor * 100))}PCT")
        if net_sum < 0.0:
            codes.append(f"ROLLING_{win}_NEGATIVE_NET_PNL")
        results.append(
            RollingWindowWarning(
                window_size=win,  # type: ignore[arg-type]
                observed_trades=win,
                rolling_wr_fraction=round(wr, 6),
                rolling_net_pnl_dollars=round(net_sum, 4),
                status="DESCRIPTIVE_WARNING" if codes else "OK",
                warning_codes=tuple(codes),
            )
        )
    return results[0], results[1]


@dataclass(frozen=True)
class MetricEstimate:
    """Nullable diagnostic metric (PBO / PSI) that returns NULL / NOT_ESTIMABLE when sparse."""

    value: float | None
    status: Literal["ESTIMATED", "NOT_ESTIMABLE"]
    reason: str


def compute_pbo_or_not_estimable(
    strategy_block_returns: Mapping[str, Sequence[float]],
    *,
    min_blocks: int = 30,
    n_partitions: int = 6,
) -> MetricEstimate:
    """Compute CSCV Probability of Backtest Overfitting (PBO) or return NULL/NOT_ESTIMABLE when sparse.

    `strategy_block_returns`: mapping of strategy_id -> equal-length sequence of block returns.
    """
    if len(strategy_block_returns) < 2:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason="PBO requires >= 2 strategies for combinatorial selection",
        )
    if n_partitions < 4 or n_partitions % 2 != 0:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason=f"n_partitions must be an even integer >= 4, got {n_partitions}",
        )

    lengths = {len(v) for v in strategy_block_returns.values()}
    if len(lengths) != 1:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason="All strategies must have equal-length aligned block series",
        )
    n_blocks = next(iter(lengths))
    if n_blocks < min_blocks:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason=f"Sparse sample: n_blocks={n_blocks} < min_blocks={min_blocks}",
        )

    # Partition n_blocks into n_partitions contiguous sub-blocks
    part_size = n_blocks // n_partitions
    if part_size < 1:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason="Insufficient blocks per CSCV partition",
        )
    usable = part_size * n_partitions
    strat_ids = sorted(strategy_block_returns.keys())
    part_sums: dict[str, list[float]] = {
        sid: [
            sum(float(x) for x in strategy_block_returns[sid][p * part_size : (p + 1) * part_size])
            for p in range(n_partitions)
        ]
        for sid in strat_ids
    }
    _ = usable

    half = n_partitions // 2
    all_parts = set(range(n_partitions))
    overfit_count = 0
    total_combos = 0

    for is_parts in itertools.combinations(range(n_partitions), half):
        oos_parts = tuple(sorted(all_parts - set(is_parts)))
        is_scores = {
            sid: sum(part_sums[sid][p] for p in is_parts) for sid in strat_ids
        }
        best_is_sid = max(strat_ids, key=lambda s: (is_scores[s], s))
        oos_scores = {
            sid: sum(part_sums[sid][p] for p in oos_parts) for sid in strat_ids
        }
        # Relative OOS rank of IS winner (0 = worst, 1 = best)
        worse_or_equal = sum(1 for sid in strat_ids if oos_scores[sid] <= oos_scores[best_is_sid])
        rel_rank = worse_or_equal / float(len(strat_ids) + 1)
        if rel_rank <= 0.5:
            overfit_count += 1
        total_combos += 1

    pbo = overfit_count / float(total_combos)
    return MetricEstimate(
        value=round(pbo, 6),
        status="ESTIMATED",
        reason=f"CSCV estimated across {total_combos} combinations ({n_blocks} blocks, {len(strat_ids)} strategies)",
    )


def compute_psi_or_not_estimable(
    reference_values: Sequence[float],
    current_values: Sequence[float],
    *,
    min_samples_per_side: int = 30,
    n_bins: int = 5,
) -> MetricEstimate:
    """Compute Population Stability Index (PSI) or return NULL/NOT_ESTIMABLE when sparse."""
    if len(reference_values) < min_samples_per_side or len(current_values) < min_samples_per_side:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason=(
                f"Sparse sample: ref={len(reference_values)}, curr={len(current_values)} "
                f"(min_samples_per_side={min_samples_per_side})"
            ),
        )
    ref_sorted = sorted(float(x) for x in reference_values)
    curr = [float(x) for x in current_values]
    if ref_sorted[0] == ref_sorted[-1]:
        return MetricEstimate(
            value=None,
            status="NOT_ESTIMABLE",
            reason="Degenerate constant reference distribution",
        )

    # Quantile bin edges from reference distribution
    edges: list[float] = []
    for b in range(1, n_bins):
        pos = int(round(b * (len(ref_sorted) - 1) / float(n_bins)))
        edges.append(ref_sorted[pos])

    def _bin_props(values: Sequence[float]) -> list[float]:
        counts = [0] * n_bins
        for v in values:
            placed = False
            for idx, edge in enumerate(edges):
                if v <= edge:
                    counts[idx] += 1
                    placed = True
                    break
            if not placed:
                counts[-1] += 1
        n = float(len(values))
        eps = 1e-6
        return [max(c / n, eps) for c in counts]

    p_ref = _bin_props(ref_sorted)
    p_curr = _bin_props(curr)
    psi = sum((c - r) * math.log(c / r) for r, c in zip(p_ref, p_curr))
    return MetricEstimate(
        value=round(psi, 6),
        status="ESTIMATED",
        reason=f"PSI estimated across {n_bins} quantile bins (ref={len(ref_sorted)}, curr={len(curr)})",
    )
