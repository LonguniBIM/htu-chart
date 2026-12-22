"""WP2A B04 / IG-09 Windows live coexistence benchmark and telemetry gate."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psutil

from research.archive.config import (
    DEFAULT_RSS_STOP_BYTES,
    REQUIRED_POLARS_MAX_THREADS,
    verify_polars_thread_pool,
)

MAX_P95_LATENCY_INCREASE_PCT = 10.0
MAX_ADDED_DROPS = 0
ACCEPTABLE_PROBE_HTTP_CODES = frozenset({200, 401, 403})


@dataclass(frozen=True)
class LatencyStats:
    """Latency distribution and disconnect/drop count for one probe phase."""

    samples: int
    ok_samples: int
    disconnect_or_error_count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True)
class B04CoexistenceReport:
    """IG-09 / B04 live coexistence evaluation report."""

    schema_version: str
    measured_at_utc: int
    probe_url: str
    gate_status: str
    failure_reasons: tuple[str, ...]
    polars_max_threads: int
    batch_duration_sec: float
    peak_rss_bytes: int
    rss_stop_bytes: int
    baseline: LatencyStats
    concurrent: LatencyStats
    added_disconnects_or_drops: int
    p95_latency_delta_ms: float
    p95_latency_increase_pct: float
    max_allowed_p95_increase_pct: float
    min_available_ram_bytes: int | None = None

    def to_payload(self) -> dict[str, Any]:
        return asdict(self)


_UNSET_SAMPLES: Any = object()


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(float(ordered[idx]), 4)


def _probe_loop(
    probe_url: str,
    *,
    sample_count: int | None,
    interval_sec: float,
    timeout_sec: float,
    stop_event: threading.Event | None = None,
    min_samples: int = 1,
    min_ram_box: list[int] | None = None,
) -> LatencyStats:
    latencies_ms: list[float] = []
    ok_count = 0
    drop_count = 0

    def _record_ram() -> None:
        if min_ram_box is None:
            return
        avail = int(psutil.virtual_memory().available)
        if avail < min_ram_box[0]:
            min_ram_box[0] = avail

    with httpx.Client(timeout=timeout_sec) as client:
        idx = 0
        while True:
            if stop_event is None:
                if sample_count is not None and idx >= sample_count:
                    break
            else:
                if stop_event.is_set() and idx >= min_samples:
                    break
                if sample_count is not None and idx >= sample_count:
                    break

            _record_ram()
            t0 = time.perf_counter()
            try:
                resp = client.get(probe_url)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                if resp.status_code in ACCEPTABLE_PROBE_HTTP_CODES:
                    ok_count += 1
                    latencies_ms.append(elapsed_ms)
                else:
                    drop_count += 1
            except httpx.HTTPError:
                drop_count += 1

            idx += 1
            if interval_sec > 0:
                time.sleep(interval_sec)

    _record_ram()
    return LatencyStats(
        samples=idx,
        ok_samples=ok_count,
        disconnect_or_error_count=drop_count,
        p50_ms=_percentile(latencies_ms, 50.0),
        p95_ms=_percentile(latencies_ms, 95.0),
        p99_ms=_percentile(latencies_ms, 99.0),
        max_ms=round(max(latencies_ms), 4) if latencies_ms else 0.0,
    )


def _default_bounded_research_workload() -> dict[str, Any]:
    """Run bounded DuckDB (2GiB/2T) + Polars (2T) batch in an isolated subprocess (true OS coexistence)."""
    child_code = (
        "import json, os, time, psutil; "
        "from research.archive.config import verify_polars_thread_pool; "
        "t0 = time.perf_counter(); "
        "threads = verify_polars_thread_pool(); "
        "import duckdb, polars as pl; "
        "n_rows = 20000; "
        "df = pl.DataFrame({"
        "'ts': list(range(1796000000, 1796000000 + n_rows * 60, 60)), "
        "'close': [6000.0 + (i % 100) * 0.25 for i in range(n_rows)], "
        "'vol': [float(10 + (i % 50)) for i in range(n_rows)]"
        "}); "
        "_ = df.select(pl.col('close').mean().alias('m'), pl.col('vol').sum().alias('s')).to_dicts(); "
        "conn = duckdb.connect(':memory:', config={'memory_limit': '2GiB', 'threads': '2'}); "
        "conn.execute('SELECT COUNT(*), AVG(x) FROM range(0, 100000) t(x)').fetchall(); "
        "conn.close(); "
        "rss = int(psutil.Process(os.getpid()).memory_info().rss); "
        "print(json.dumps({'polars_max_threads': threads, 'peak_rss_bytes': rss, 'duration_sec': round(time.perf_counter() - t0, 6)}))"
    )
    child_env = {k: v for k, v in os.environ.items() if k != "PL_MAX_THREADS"}
    child_env["POLARS_MAX_THREADS"] = str(REQUIRED_POLARS_MAX_THREADS)
    creationflags = getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0)
    proc = subprocess.run(
        [sys.executable, "-c", child_code],
        env=child_env,
        capture_output=True,
        text=True,
        check=False,
        creationflags=creationflags,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"B04 child batch failed (exit {proc.returncode}): {proc.stderr.strip()}")
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    return json.loads(lines[-1]) if lines else {}


def run_b04_coexistence_benchmark(
    probe_url: str,
    *,
    batch_fn: Callable[[], Any] | None = None,
    baseline_samples: int = 25,
    concurrent_max_samples: int | None = 60,
    max_concurrent_samples: int | None = _UNSET_SAMPLES,
    min_concurrent_samples: int = 20,
    probe_interval_sec: float = 0.02,
    probe_timeout_sec: float = 2.0,
    max_p95_increase_pct: float = MAX_P95_LATENCY_INCREASE_PCT,
    rss_stop_bytes: int = DEFAULT_RSS_STOP_BYTES,
) -> B04CoexistenceReport:
    """Measure live app baseline vs concurrent research batch coexistence (IG-09 / B04)."""
    polars_threads = verify_polars_thread_pool()
    workload = _default_bounded_research_workload if batch_fn is None else batch_fn
    eff_max_concurrent: int | None = (
        concurrent_max_samples
        if max_concurrent_samples is _UNSET_SAMPLES
        else max_concurrent_samples
    )
    min_ram_box = [int(psutil.virtual_memory().available)]

    # Warmup 2 probes to stabilize connection/DNS/loopback
    _probe_loop(probe_url, sample_count=2, interval_sec=0.01, timeout_sec=probe_timeout_sec)

    baseline = _probe_loop(
        probe_url,
        sample_count=baseline_samples,
        interval_sec=probe_interval_sec,
        timeout_sec=probe_timeout_sec,
        min_ram_box=min_ram_box,
    )

    stop_event = threading.Event()
    batch_errors: list[BaseException] = []
    peak_rss = int(psutil.Process(os.getpid()).memory_info().rss)
    batch_dur_box = [0.0]

    def _run_batch() -> None:
        nonlocal peak_rss, polars_threads
        t_start = time.perf_counter()
        try:
            res = workload()
            if isinstance(res, dict):
                if "peak_rss_bytes" in res:
                    peak_rss = max(peak_rss, int(res["peak_rss_bytes"]))
                if "polars_max_threads" in res:
                    polars_threads = int(res["polars_max_threads"])
                if "min_available_ram_bytes" in res and res["min_available_ram_bytes"] is not None:
                    avail_child = int(res["min_available_ram_bytes"])
                    if avail_child < min_ram_box[0]:
                        min_ram_box[0] = avail_child
        except Exception as exc:
            batch_errors.append(exc)
        finally:
            batch_dur_box[0] = round(time.perf_counter() - t_start, 6)
            peak_rss = max(peak_rss, int(psutil.Process(os.getpid()).memory_info().rss))
            avail_end = int(psutil.virtual_memory().available)
            if avail_end < min_ram_box[0]:
                min_ram_box[0] = avail_end
            stop_event.set()

    worker = threading.Thread(target=_run_batch, name="bt7h-b04-batch", daemon=True)
    worker.start()
    concurrent = _probe_loop(
        probe_url,
        sample_count=eff_max_concurrent,
        interval_sec=probe_interval_sec,
        timeout_sec=probe_timeout_sec,
        stop_event=stop_event,
        min_samples=min_concurrent_samples,
        min_ram_box=min_ram_box,
    )
    worker.join(timeout=30.0)
    peak_rss = max(peak_rss, int(psutil.Process(os.getpid()).memory_info().rss))
    avail_final = int(psutil.virtual_memory().available)
    if avail_final < min_ram_box[0]:
        min_ram_box[0] = avail_final

    added_drops = concurrent.disconnect_or_error_count - baseline.disconnect_or_error_count
    p95_delta_ms = round(concurrent.p95_ms - baseline.p95_ms, 4)
    denom = max(baseline.p95_ms, 1e-6)
    p95_increase_pct = round((p95_delta_ms / denom) * 100.0, 4)

    failures: list[str] = []
    if batch_errors:
        failures.append(f"Batch workload raised exception: {batch_errors[0]!r}")
    if polars_threads != REQUIRED_POLARS_MAX_THREADS:
        failures.append(
            f"POLARS_MAX_THREADS mismatch: got {polars_threads}, expected {REQUIRED_POLARS_MAX_THREADS}"
        )
    if baseline.ok_samples == 0 or concurrent.ok_samples == 0:
        failures.append(
            f"Insufficient healthy live probes (baseline_ok={baseline.ok_samples}, concurrent_ok={concurrent.ok_samples})"
        )
    if added_drops > MAX_ADDED_DROPS:
        failures.append(
            f"Added disconnects/drops {added_drops} > {MAX_ADDED_DROPS}"
        )
    if p95_increase_pct > max_p95_increase_pct:
        failures.append(
            f"p95 latency increase {p95_increase_pct:.2f}% > {max_p95_increase_pct:.2f}% "
            f"(baseline={baseline.p95_ms}ms, concurrent={concurrent.p95_ms}ms)"
        )
    if peak_rss >= rss_stop_bytes:
        failures.append(
            f"Peak RSS {peak_rss} bytes reached/exceeded stop threshold {rss_stop_bytes} bytes"
        )

    return B04CoexistenceReport(
        schema_version="bt7h.ops.b04_coexistence.v1",
        measured_at_utc=int(datetime.now(UTC).timestamp()),
        probe_url=probe_url,
        gate_status="PASSED" if not failures else "FAILED",
        failure_reasons=tuple(failures),
        polars_max_threads=polars_threads,
        batch_duration_sec=batch_dur_box[0],
        peak_rss_bytes=peak_rss,
        rss_stop_bytes=rss_stop_bytes,
        baseline=baseline,
        concurrent=concurrent,
        added_disconnects_or_drops=added_drops,
        p95_latency_delta_ms=p95_delta_ms,
        p95_latency_increase_pct=p95_increase_pct,
        max_allowed_p95_increase_pct=max_p95_increase_pct,
        min_available_ram_bytes=min_ram_box[0],
    )


def _parse_optional_max_samples(raw: str | None) -> int | None:
    if raw is None:
        return None
    cleaned = raw.strip().lower()
    if not cleaned or cleaned in {"none", "unbounded", "0"}:
        return None
    val = int(cleaned)
    return None if val <= 0 else val


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m research.ops.coexistence_b04",
        description="WP2A B04 / IG-09 live chart-app coexistence benchmark.",
    )
    parser.add_argument("--probe-url", default="http://127.0.0.1:8001/api/status")
    parser.add_argument("--baseline-samples", type=int, default=25)
    parser.add_argument("--concurrent-max-samples", type=int, default=60)
    parser.add_argument("--max-concurrent-samples", default=None)
    parser.add_argument("--min-concurrent-samples", type=int, default=20)
    parser.add_argument("--probe-interval-sec", type=float, default=0.02)
    parser.add_argument("--output-json", default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    eff_max = (
        _parse_optional_max_samples(args.max_concurrent_samples)
        if args.max_concurrent_samples is not None
        else args.concurrent_max_samples
    )
    report = run_b04_coexistence_benchmark(
        args.probe_url,
        baseline_samples=args.baseline_samples,
        max_concurrent_samples=eff_max,
        min_concurrent_samples=args.min_concurrent_samples,
        probe_interval_sec=args.probe_interval_sec,
    )
    payload = json.dumps(report.to_payload(), indent=2, sort_keys=True)
    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(payload + "\n", encoding="utf-8")
    print(payload)
    return 0 if report.gate_status == "PASSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
