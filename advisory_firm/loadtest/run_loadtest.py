"""Воспроизводимый CLI-раннер нагрузочного тестирования ADM (4 сценария + stage breakdown).

Запуск из корня проекта или advisory_firm:
    advisory_firm\\.venv\\Scripts\\python.exe -m loadtest.run_loadtest \\
        --tag baseline --output advisory_firm/loadtest/results_baseline.json
"""
import argparse
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import urllib3

# Разрешаем запуск как скриптом, так и через python -m loadtest.run_loadtest
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from loadtest import generator, metrics

DEFAULT_URL = os.getenv("SERVICE_URL", "http://127.0.0.1:8765")
SANDBOX_SID = generator.SANDBOX_SESSION_ID


def _make_pool(maxsize=64, read_timeout=60.0):
    return urllib3.PoolManager(
        num_pools=4,
        maxsize=maxsize,
        retries=False,
        timeout=urllib3.Timeout(connect=10.0, read=read_timeout),
    )


def _post_ingest(http, base_url, rows, query=""):
    url = f"{base_url.rstrip('/')}/api/ingest" + (f"?{query}" if query else "")
    body = json.dumps(rows, ensure_ascii=False).encode("utf-8")
    t0 = time.perf_counter()
    try:
        resp = http.request(
            "POST",
            url,
            body=body,
            headers={"Content-Type": "application/json", "Connection": "close"},
        )
        dt_ms = (time.perf_counter() - t0) * 1000.0
        status = resp.status
        if status != 200:
            err_txt = resp.data.decode("utf-8", "replace")[:200]
            return {
                "ok": False,
                "status": status,
                "latency_ms": dt_ms,
                "trades": len(rows),
                "accepted": 0,
                "duplicates": 0,
                "rejected": 0,
                "skipped_batch": False,
                "error": f"HTTP {status}: {err_txt}",
            }
        data = json.loads(resp.data.decode("utf-8"))
        br = data.get("batch_result")
        if isinstance(br, dict):
            skipped = bool(br.get("skipped_batch", False))
            acc = int(br.get("accepted", 0))
            dup = int(br.get("duplicates", 0))
            rej = int(br.get("rejected", 0))
        else:
            # Режим dry=1 не содержит batch_result
            sm = data.get("summary") or {}
            skipped = False
            acc = int(sm.get("accepted", 0))
            dup = int(sm.get("duplicate", 0))
            rej = int(sm.get("rejected", 0))
        candles_n = (data.get("candles") or {}).get("n") if isinstance(data.get("candles"), dict) else None
        return {
            "ok": True,
            "status": status,
            "latency_ms": dt_ms,
            "trades": len(rows),
            "accepted": acc,
            "duplicates": dup,
            "rejected": rej,
            "skipped_batch": skipped,
            "candles_final": candles_n,
            "resp_bytes": len(resp.data),
            "req_bytes": len(body),
            "error": None,
        }
    except Exception as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "ok": False,
            "status": 0,
            "latency_ms": dt_ms,
            "trades": len(rows),
            "accepted": 0,
            "duplicates": 0,
            "rejected": 0,
            "skipped_batch": False,
            "error": f"{type(e).__name__}: {str(e)[:160]}",
        }


def _get_json(http, base_url, path):
    url = f"{base_url.rstrip('/')}{path}"
    t0 = time.perf_counter()
    try:
        resp = http.request("GET", url, headers={"Connection": "close"})
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if resp.status != 200:
            err_txt = resp.data.decode("utf-8", "replace")[:200]
            return {
                "ok": False,
                "status": resp.status,
                "latency_ms": dt_ms,
                "resp_bytes": len(resp.data),
                "error": f"HTTP {resp.status}: {err_txt}",
            }
        return {
            "ok": True,
            "status": resp.status,
            "latency_ms": dt_ms,
            "resp_bytes": len(resp.data),
            "error": None,
        }
    except Exception as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "ok": False,
            "status": 0,
            "latency_ms": dt_ms,
            "resp_bytes": 0,
            "error": f"{type(e).__name__}: {str(e)[:160]}",
        }


def _log(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


# ---------- Stage breakdown (микро-замер вклада этапов) ----------

def run_stage_breakdown(http, base_url, ch, pg_dsn, s3, tag):
    _log("=== Stage breakdown: dry=1 vs ingest clean vs ingest dirty vs ingest?candles=1 (batch=500, n=10) ===")
    metrics.reset_sandbox_all(ch, pg_dsn, s3, base_url)
    gen = generator.TradeLogGenerator(seed=1001, prefix=f"{tag}-brk")

    # Засеем 2000 базовых сделок, чтобы ?candles=1 и _existing_ids работали не на пустой таблице
    seed_rows = gen.next_batch(size=2000, dup_ratio=0.0, reject_ratio=0.0)
    _post_ingest(http, base_url, seed_rows, query="candles=1")

    stages = {}
    configs = [
        ("dry_clean_500", "dry=1", 0.0, 0.0),
        ("ingest_clean_500", "", 0.0, 0.0),
        ("ingest_dirty_500", "", 0.10, 0.05),
        ("ingest_candles_500", "candles=1", 0.0, 0.0),
    ]
    for name, query, dup_r, rej_r in configs:
        since_ts = metrics.ch_now(ch)
        samples = []
        t0 = time.perf_counter()
        for _ in range(10):
            rows = gen.next_batch(size=500, dup_ratio=dup_r, reject_ratio=rej_r)
            samples.append(_post_ingest(http, base_url, rows, query=query))
        elapsed = time.perf_counter() - t0
        st = metrics.summarize_samples(samples, elapsed)
        ql = metrics.ch_query_log_breakdown(ch, since_ts)
        stages[name] = {"stats": st, "query_log": ql}
        _log(
            f"  {name:20s}: avg={st['latency_ms']['avg']}ms p50={st['latency_ms']['p50']}ms "
            f"p95={st['latency_ms']['p95']}ms CH_total={ql['total_ms']}ms ({ql['total_queries']} queries)"
        )

    dry_avg = stages["dry_clean_500"]["stats"]["latency_ms"]["avg"] or 0.0
    clean_avg = stages["ingest_clean_500"]["stats"]["latency_ms"]["avg"] or 0.0
    dirty_avg = stages["ingest_dirty_500"]["stats"]["latency_ms"]["avg"] or 0.0
    candles_avg = stages["ingest_candles_500"]["stats"]["latency_ms"]["avg"] or 0.0

    derived = {
        "validate_and_dedup_dry_ms": round(dry_avg, 2),
        "persist_counts_s3_ch_pg_overhead_ms": round(max(0.0, clean_avg - dry_avg), 2),
        "dirty_25_rejects_pg_n_plus_1_overhead_ms": round(max(0.0, dirty_avg - clean_avg), 2),
        "online_candles_rebuild_overhead_ms": round(max(0.0, candles_avg - clean_avg), 2),
        "share_of_clean_ingest_pct": {
            "dry_validate_dedup_pct": round(dry_avg / clean_avg * 100.0, 1) if clean_avg > 0 else 0.0,
            "persist_counts_s3_ch_pg_pct": round(max(0.0, clean_avg - dry_avg) / clean_avg * 100.0, 1)
            if clean_avg > 0 else 0.0,
        },
        "share_of_candles_ingest_pct": {
            "base_ingest_pct": round(clean_avg / candles_avg * 100.0, 1) if candles_avg > 0 else 0.0,
            "candles_rebuild_pct": round(max(0.0, candles_avg - clean_avg) / candles_avg * 100.0, 1)
            if candles_avg > 0 else 0.0,
        },
    }
    return {"stages": stages, "derived_ms": derived}


# ---------- Сценарий 1: матрица размеров батча и брака ----------

def run_scenario_1(http, base_url, ch, pg_dsn, s3, tag):
    _log("=== Сценарий 1: Матрица POST /api/ingest (clean batch 1/50/500/2000 + dirty 500) ===")
    cases = [
        ("batch_1_clean", 1, 40, 0.0, 0.0),
        ("batch_50_clean", 50, 30, 0.0, 0.0),
        ("batch_500_clean", 500, 20, 0.0, 0.0),
        ("batch_2000_clean", 2000, 10, 0.0, 0.0),
        ("batch_500_dirty", 500, 20, 0.10, 0.05),
    ]
    results = {}
    for idx, (name, batch_size, n_req, dup_r, rej_r) in enumerate(cases):
        metrics.reset_sandbox_all(ch, pg_dsn, s3, base_url)
        gen = generator.TradeLogGenerator(seed=2000 + idx, prefix=f"{tag}-s1-{idx}")
        since_ts = metrics.ch_now(ch)
        samples = []
        t0 = time.perf_counter()
        for _ in range(n_req):
            rows = gen.next_batch(size=batch_size, dup_ratio=dup_r, reject_ratio=rej_r)
            samples.append(_post_ingest(http, base_url, rows))
        elapsed = time.perf_counter() - t0
        st = metrics.summarize_samples(samples, elapsed)
        snap = metrics.snapshot_all(ch, pg_dsn, s3, with_docker=True)
        ql = metrics.ch_query_log_breakdown(ch, since_ts)
        mt_parts = snap["clickhouse"]["parts"].get("market_trades", {}).get("parts", 0)
        results[name] = {
            "params": {"batch_size": batch_size, "requests": n_req, "dup_ratio": dup_r, "reject_ratio": rej_r},
            "stats": st,
            "telemetry": snap,
            "query_log": ql,
        }
        _log(
            f"  {name:18s}: rps={st['rps']:6.2f} trades/s={st['trades_per_sec']:8.1f} "
            f"p50={st['latency_ms']['p50']:6.1f}ms p95={st['latency_ms']['p95']:6.1f}ms "
            f"p99={st['latency_ms']['p99']:6.1f}ms CH_parts={mt_parts} err={st['errors']}"
        )

    c500 = results["batch_500_clean"]["stats"]
    d500 = results["batch_500_dirty"]["stats"]
    comparison = {
        "clean_vs_dirty_500": {
            "clean_p50_ms": c500["latency_ms"]["p50"],
            "dirty_p50_ms": d500["latency_ms"]["p50"],
            "p50_ratio": round(d500["latency_ms"]["p50"] / c500["latency_ms"]["p50"], 3)
            if c500["latency_ms"]["p50"] else None,
            "clean_p95_ms": c500["latency_ms"]["p95"],
            "dirty_p95_ms": d500["latency_ms"]["p95"],
            "clean_trades_per_sec": c500["trades_per_sec"],
            "dirty_trades_per_sec": d500["trades_per_sec"],
            "dirty_accepted_trades_per_sec": d500["accepted_trades_per_sec"],
        }
    }
    return {"cases": results, "comparison": comparison}


# ---------- Сценарий 2: онлайн-пересчёт свечей (?candles=1) ----------

def run_scenario_2(http, base_url, ch, pg_dsn, s3, tag, s1_clean500=None):
    _log("=== Сценарий 2: POST /api/ingest?candles=1 (30 батчей x 500 = 15 000 сделок) ===")
    metrics.reset_sandbox_all(ch, pg_dsn, s3, base_url)
    gen = generator.TradeLogGenerator(seed=3001, prefix=f"{tag}-s2")
    since_ts = metrics.ch_now(ch)

    samples = []
    curve = []
    cum_trades = 0
    t_total = time.perf_counter()

    for b_idx in range(1, 31):
        rows = gen.next_batch(size=500, dup_ratio=0.0, reject_ratio=0.0)
        s = _post_ingest(http, base_url, rows, query="candles=1")
        samples.append(s)
        cum_trades += s["accepted"]

        # Снимаем физические vs FINAL строки ВНЕ HTTP-таймера
        ch_tel = metrics.ch_table_telemetry(ch)
        cnt = ch_tel["counts"]
        agg_phys = cnt["agg_ohlcv_1m_physical_sandbox"]
        agg_fin = cnt["agg_ohlcv_1m_final_sandbox"]
        agg_parts = ch_tel["parts"].get("agg_ohlcv_1m", {}).get("parts", 0)
        amp = round(agg_phys / agg_fin, 2) if agg_fin > 0 else 0.0
        curve.append({
            "batch_idx": b_idx,
            "cumulative_trades": cum_trades,
            "latency_ms": round(s["latency_ms"], 2),
            "ok": s["ok"],
            "agg_physical_sandbox": agg_phys,
            "agg_final_sandbox": agg_fin,
            "agg_amplification": amp,
            "agg_parts": agg_parts,
        })
        if b_idx in (1, 5, 10, 15, 20, 25, 30):
            _log(
                f"  batch {b_idx:2d}/30 (trades={cum_trades:5d}): "
                f"latency={s['latency_ms']:6.1f}ms agg_phys={agg_phys:5d} "
                f"agg_final={agg_fin:3d} ({amp:.1f}x) parts={agg_parts}"
            )

    # Чистое время только HTTP-запросов (сумма latency_ms/1000) и общее wall time
    http_elapsed = sum(s["latency_ms"] for s in samples) / 1000.0
    wall_elapsed = time.perf_counter() - t_total
    st = metrics.summarize_samples(samples, http_elapsed)
    snap = metrics.snapshot_all(ch, pg_dsn, s3, with_docker=True)
    ql = metrics.ch_query_log_breakdown(ch, since_ts)

    first5 = sum(p["latency_ms"] for p in curve[:5]) / 5.0
    last5 = sum(p["latency_ms"] for p in curve[-5:]) / 5.0
    comp = {
        "first_5_avg_ms": round(first5, 2),
        "last_5_avg_ms": round(last5, 2),
        "growth_ratio_last5_vs_first5": round(last5 / first5, 3) if first5 > 0 else None,
        "final_amplification_ratio": curve[-1]["agg_amplification"] if curve else None,
        "wall_elapsed_sec": round(wall_elapsed, 3),
    }
    if s1_clean500:
        c0_p50 = s1_clean500["latency_ms"]["p50"]
        c0_tps = s1_clean500["trades_per_sec"]
        comp["vs_candles_0_p50_ms"] = c0_p50
        comp["vs_candles_0_p50_ratio"] = round(st["latency_ms"]["p50"] / c0_p50, 3) if c0_p50 else None
        comp["vs_candles_0_trades_per_sec"] = c0_tps
        comp["candles_1_trades_per_sec"] = st["trades_per_sec"]

    return {"stats": st, "curve": curve, "comparison": comp, "telemetry": snap, "query_log": ql}


# ---------- Сценарий 3: деградация от объёма (10k -> 30k -> 60k -> 100k) + Mixed OLTP/OLAP ----------

def _probe_olap_endpoints(http, base_url, repeats=5):
    endpoints = {
        "sessions": "/api/market/sessions",
        "butterfly": f"/api/market/butterfly?ticker_id=1&session_id={SANDBOX_SID}&top_percent=1",
        "twins_all": f"/api/market/twins?ticker_id=1&session_id={SANDBOX_SID}&mode=all&limit=10",
        "tables": "/api/tables",
    }
    out = {}
    for name, path in endpoints.items():
        samples = []
        t0 = time.perf_counter()
        for _ in range(repeats):
            samples.append(_get_json(http, base_url, path))
        elapsed = time.perf_counter() - t0
        out[name] = metrics.summarize_samples(samples, elapsed)
    return out


def _run_mixed_oltp_olap(base_url, gen, ch, pg_dsn, s3, duration_sec=15.0):
    _log(f"  Mixed OLTP/OLAP (100k): 4 writer (batch=200) + 2 reader ({duration_sec:.0f}s)...")
    http = _make_pool(maxsize=24, read_timeout=90.0)
    since_ts = metrics.ch_now(ch)
    deadline = time.perf_counter() + duration_sec
    writer_samples = []
    reader_samples = {"butterfly": [], "twins_all": [], "sessions": []}
    lock = threading.Lock()

    reader_paths = [
        ("butterfly", f"/api/market/butterfly?ticker_id=1&session_id={SANDBOX_SID}&top_percent=1"),
        ("twins_all", f"/api/market/twins?ticker_id=1&session_id={SANDBOX_SID}&mode=all&limit=10"),
        ("sessions", "/api/market/sessions"),
    ]

    def writer_fn():
        local = []
        while time.perf_counter() < deadline:
            rows = gen.next_batch(size=200, dup_ratio=0.05, reject_ratio=0.05)
            local.append(_post_ingest(http, base_url, rows))
        with lock:
            writer_samples.extend(local)

    def reader_fn(offset):
        idx = offset
        local = {"butterfly": [], "twins_all": [], "sessions": []}
        while time.perf_counter() < deadline:
            name, path = reader_paths[idx % len(reader_paths)]
            idx += 1
            local[name].append(_get_json(http, base_url, path))
        with lock:
            for k, v in local.items():
                reader_samples[k].extend(v)

    t0 = time.perf_counter()
    with metrics.PgActivitySampler(pg_dsn, interval=0.5) as pg_sampler:
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = [ex.submit(writer_fn) for _ in range(4)]
            futs += [ex.submit(reader_fn, i) for i in range(2)]
            for f in futs:
                f.result()
    elapsed = time.perf_counter() - t0

    w_stats = metrics.summarize_samples(writer_samples, elapsed)
    r_stats = {k: metrics.summarize_samples(v, elapsed) for k, v in reader_samples.items()}
    snap = metrics.snapshot_all(ch, pg_dsn, s3, with_docker=True)
    ql = metrics.ch_query_log_breakdown(ch, since_ts)
    _log(
        f"    Mixed writers: rps={w_stats['rps']:.2f} tps={w_stats['trades_per_sec']:.1f} "
        f"p50={w_stats['latency_ms']['p50']}ms p95={w_stats['latency_ms']['p95']}ms "
        f"skipped={w_stats['skipped_batch']}/{w_stats['ok']} err={w_stats['errors']}"
    )
    for k, rs in r_stats.items():
        _log(
            f"    Mixed reader {k:10s}: n={rs['count']} p50={rs['latency_ms']['p50']}ms "
            f"p95={rs['latency_ms']['p95']}ms err={rs['errors']}"
        )
    return {
        "duration_sec": round(elapsed, 2),
        "writers": w_stats,
        "readers": r_stats,
        "pg_activity_peak": pg_sampler.summary(),
        "telemetry": snap,
        "query_log": ql,
    }


def run_scenario_3(http, base_url, ch, pg_dsn, s3, tag):
    _log("=== Сценарий 3: Рост объёма лога (10k -> 30k -> 60k -> 100k) + Mixed OLTP/OLAP ===")
    metrics.reset_sandbox_all(ch, pg_dsn, s3, base_url)
    gen = generator.TradeLogGenerator(seed=4001, prefix=f"{tag}-s3")
    tiers = [10_000, 30_000, 60_000, 100_000]
    tier_results = []

    for target in tiers:
        current = metrics.ch_table_telemetry(ch)["counts"]["market_trades_sandbox"]
        fill_samples = []
        t_fill = time.perf_counter()
        while current < target:
            remaining = target - current
            bsz = min(2000, max(500, remaining))
            is_last = (current + bsz) >= target
            rows = gen.next_batch(size=bsz, dup_ratio=0.0, reject_ratio=0.0)
            s = _post_ingest(http, base_url, rows, query="candles=1" if is_last else "")
            fill_samples.append(s)
            if not s["ok"]:
                _log(f"  WARN fill batch failed at current={current}: {s['error']}")
                break
            current += s["accepted"]
        fill_elapsed = time.perf_counter() - t_fill

        # Замеры на ступени в покое: ingest clean/dirty (5x500) + OLAP (5x каждый)
        since_ts = metrics.ch_now(ch)
        clean_samples = []
        t_c = time.perf_counter()
        for _ in range(5):
            rows = gen.next_batch(size=500, dup_ratio=0.0, reject_ratio=0.0)
            clean_samples.append(_post_ingest(http, base_url, rows))
        clean_stats = metrics.summarize_samples(clean_samples, time.perf_counter() - t_c)

        dirty_samples = []
        t_d = time.perf_counter()
        for _ in range(5):
            rows = gen.next_batch(size=500, dup_ratio=0.10, reject_ratio=0.05)
            dirty_samples.append(_post_ingest(http, base_url, rows))
        dirty_stats = metrics.summarize_samples(dirty_samples, time.perf_counter() - t_d)

        olap_stats = _probe_olap_endpoints(http, base_url, repeats=5)
        snap = metrics.snapshot_all(ch, pg_dsn, s3, with_docker=True)
        ql = metrics.ch_query_log_breakdown(ch, since_ts)
        actual_rows = snap["clickhouse"]["counts"]["market_trades_sandbox"]
        s3_cnt = snap["minio"]["sandbox_objects"]
        mt_parts = snap["clickhouse"]["parts"].get("market_trades", {}).get("parts", 0)

        _log(
            f"  Tier {target // 1000:3d}k (actual={actual_rows:6d}, s3={s3_cnt:3d}, parts={mt_parts:2d}): "
            f"ingest_clean p50={clean_stats['latency_ms']['p50']:6.1f}ms | "
            f"dirty p50={dirty_stats['latency_ms']['p50']:6.1f}ms | "
            f"butterfly p50={olap_stats['butterfly']['latency_ms']['p50']:6.1f}ms | "
            f"twins p50={olap_stats['twins_all']['latency_ms']['p50']:6.1f}ms | "
            f"sessions p50={olap_stats['sessions']['latency_ms']['p50']:5.1f}ms | "
            f"tables p50={olap_stats['tables']['latency_ms']['p50']:5.1f}ms"
        )
        tier_results.append({
            "target_trades": target,
            "actual_sandbox_trades": actual_rows,
            "fill_stats": metrics.summarize_samples(fill_samples, fill_elapsed),
            "ingest_clean_500": clean_stats,
            "ingest_dirty_500": dirty_stats,
            "olap_idle": olap_stats,
            "telemetry": snap,
            "query_log": ql,
        })

    mixed = _run_mixed_oltp_olap(base_url, gen, ch, pg_dsn, s3, duration_sec=15.0)
    # Считаем коэффициенты деградации 100k vs 10k и mixed vs idle 100k
    t10, t100 = tier_results[0], tier_results[-1]

    def _ratio(a, b):
        return round(a / b, 3) if (a is not None and b and b > 0) else None

    degradation = {
        "tier_100k_vs_10k_p50_ratio": {
            "ingest_clean_500": _ratio(t100["ingest_clean_500"]["latency_ms"]["p50"], t10["ingest_clean_500"]["latency_ms"]["p50"]),
            "ingest_dirty_500": _ratio(t100["ingest_dirty_500"]["latency_ms"]["p50"], t10["ingest_dirty_500"]["latency_ms"]["p50"]),
            "butterfly": _ratio(t100["olap_idle"]["butterfly"]["latency_ms"]["p50"], t10["olap_idle"]["butterfly"]["latency_ms"]["p50"]),
            "twins_all": _ratio(t100["olap_idle"]["twins_all"]["latency_ms"]["p50"], t10["olap_idle"]["twins_all"]["latency_ms"]["p50"]),
            "sessions": _ratio(t100["olap_idle"]["sessions"]["latency_ms"]["p50"], t10["olap_idle"]["sessions"]["latency_ms"]["p50"]),
            "tables": _ratio(t100["olap_idle"]["tables"]["latency_ms"]["p50"], t10["olap_idle"]["tables"]["latency_ms"]["p50"]),
        },
        "mixed_vs_idle_100k_p50_ratio": {
            "butterfly": _ratio(mixed["readers"]["butterfly"]["latency_ms"]["p50"], t100["olap_idle"]["butterfly"]["latency_ms"]["p50"]),
            "twins_all": _ratio(mixed["readers"]["twins_all"]["latency_ms"]["p50"], t100["olap_idle"]["twins_all"]["latency_ms"]["p50"]),
            "sessions": _ratio(mixed["readers"]["sessions"]["latency_ms"]["p50"], t100["olap_idle"]["sessions"]["latency_ms"]["p50"]),
        },
    }
    return {"tiers": tier_results, "mixed_100k": mixed, "degradation": degradation}


# ---------- Сценарий 4: Step-up стресс по конкурентности (c = 1, 2, 4, 8, 16, 32) ----------

def run_scenario_4(base_url, ch, pg_dsn, s3, tag, duration_sec=15.0):
    _log(f"=== Сценарий 4: Step-up стресс по конкурентности c={{1,2,4,8,16,32}} ({duration_sec:.0f}с/ступень, batch=200) ===")
    levels = [1, 2, 4, 8, 16, 32]
    steps = []

    for c in levels:
        # Чистая база 5000 сделок перед каждой ступенью, чтобы изолировать чистый эффект конкурентности
        metrics.reset_sandbox_all(ch, pg_dsn, s3, base_url)
        base_http = _make_pool(maxsize=max(48, c + 16), read_timeout=60.0)
        gen = generator.TradeLogGenerator(seed=5000 + c, prefix=f"{tag}-s4-c{c}")
        _post_ingest(base_http, base_url, gen.next_batch(size=2000), query="")
        _post_ingest(base_http, base_url, gen.next_batch(size=2000), query="")
        _post_ingest(base_http, base_url, gen.next_batch(size=1000), query="candles=1")

        since_ts = metrics.ch_now(ch)
        deadline = time.perf_counter() + duration_sec
        writer_samples = []
        reader_samples = {"butterfly": [], "sessions": []}
        lock = threading.Lock()

        def writer_worker():
            local = []
            while time.perf_counter() < deadline:
                rows = gen.next_batch(size=200, dup_ratio=0.05, reject_ratio=0.05)
                local.append(_post_ingest(base_http, base_url, rows))
            with lock:
                writer_samples.extend(local)

        def reader_worker():
            paths = [
                ("butterfly", f"/api/market/butterfly?ticker_id=1&session_id={SANDBOX_SID}&top_percent=1"),
                ("sessions", "/api/market/sessions"),
            ]
            idx = 0
            local = {"butterfly": [], "sessions": []}
            while time.perf_counter() < deadline:
                name, path = paths[idx % 2]
                idx += 1
                local[name].append(_get_json(base_http, base_url, path))
            with lock:
                for k, v in local.items():
                    reader_samples[k].extend(v)

        t0 = time.perf_counter()
        with metrics.PgActivitySampler(pg_dsn, interval=0.5) as pg_sampler:
            with ThreadPoolExecutor(max_workers=c + 1) as ex:
                futs = [ex.submit(writer_worker) for _ in range(c)]
                futs.append(ex.submit(reader_worker))
                for f in futs:
                    f.result()
        elapsed = time.perf_counter() - t0

        w_stats = metrics.summarize_samples(writer_samples, elapsed)
        r_all = reader_samples["butterfly"] + reader_samples["sessions"]
        r_stats = {
            "total": metrics.summarize_samples(r_all, elapsed),
            "butterfly": metrics.summarize_samples(reader_samples["butterfly"], elapsed),
            "sessions": metrics.summarize_samples(reader_samples["sessions"], elapsed),
        }
        snap = metrics.snapshot_all(ch, pg_dsn, s3, with_docker=True)
        ql = metrics.ch_query_log_breakdown(ch, since_ts)
        pg_peak = pg_sampler.summary()
        mt_parts = snap["clickhouse"]["parts"].get("market_trades", {}).get("parts", 0)

        _log(
            f"  c={c:2d}: rps={w_stats['rps']:6.2f} ok_rps={w_stats['ok_rps']:6.2f} "
            f"acc_tps={w_stats['accepted_trades_per_sec']:7.1f} "
            f"p50={w_stats['latency_ms']['p50']}ms p95={w_stats['latency_ms']['p95']}ms "
            f"p99={w_stats['latency_ms']['p99']}ms "
            f"skipped={w_stats['skipped_batch']}/{w_stats['ok']} ({w_stats['skipped_batch_pct']:.1f}%) "
            f"err={w_stats['errors']} pg_peak={pg_peak['peak_total']} parts={mt_parts}"
        )
        steps.append({
            "concurrency": c,
            "duration_sec": round(elapsed, 2),
            "writers": w_stats,
            "reader": r_stats,
            "pg_activity_peak": pg_peak,
            "telemetry": snap,
            "query_log": ql,
        })

    peak_step = max(steps, key=lambda x: x["writers"]["ok_rps"])
    peak_acc_step = max(steps, key=lambda x: x["writers"]["accepted_trades_per_sec"])
    summary = {
        "peak_ok_rps": peak_step["writers"]["ok_rps"],
        "peak_ok_rps_at_c": peak_step["concurrency"],
        "peak_accepted_trades_per_sec": peak_acc_step["writers"]["accepted_trades_per_sec"],
        "peak_accepted_trades_at_c": peak_acc_step["concurrency"],
        "total_skipped_batches": sum(s["writers"]["skipped_batch"] for s in steps),
        "total_errors": sum(s["writers"]["errors"] for s in steps),
        "max_skipped_batch_pct": max(s["writers"]["skipped_batch_pct"] for s in steps),
        "max_pg_connections_observed": max(s["pg_activity_peak"]["peak_total"] for s in steps),
    }
    return {"steps": steps, "summary": summary}


def main():
    parser = argparse.ArgumentParser(description="Нагрузочное тестирование ADM через POST /api/ingest")
    parser.add_argument("--url", default=DEFAULT_URL, help="Базовый URL сервиса (default: http://127.0.0.1:8765)")
    parser.add_argument("--tag", default="baseline", help="Метка прогона (например baseline / optimized)")
    parser.add_argument(
        "--output",
        default=str(Path(__file__).resolve().parent / "results_baseline.json"),
        help="Путь для сохранения JSON-результатов",
    )
    parser.add_argument(
        "--scenarios",
        default="breakdown,1,2,3,4",
        help="Список сценариев через запятую (breakdown,1,2,3,4)",
    )
    parser.add_argument("--s4-duration", type=float, default=15.0, help="Длительность ступени в сценарии 4 (сек)")
    parser.add_argument("--skip-final-reset", action="store_true", help="Не очищать sandbox после прогона")
    args = parser.parse_args()

    selected = {s.strip().lower() for s in args.scenarios.split(",") if s.strip()}
    ch = metrics.connect_ch()
    s3 = metrics.connect_s3()
    pg_dsn = os.getenv("PG_DSN", metrics.DEFAULT_PG_DSN)
    http = _make_pool(maxsize=32, read_timeout=90.0)

    t_start = time.perf_counter()
    _log(f"Старт нагрузочного тестирования tag='{args.tag}' на {args.url}, сценарии={sorted(selected)}")

    # Убеждаемся, что sample_trades.jsonl существует
    sample_path = Path(__file__).resolve().parent / "sample_trades.jsonl"
    if not sample_path.exists():
        generator.write_sample_jsonl(sample_path, count=200)

    # Перед сбором паспорта приводим sandbox в чистое состояние
    metrics.reset_sandbox_all(ch, pg_dsn, s3, args.url)
    passport = metrics.collect_stand_passport(args.url, ch, pg_dsn, s3)

    report = {
        "meta": {
            "tag": args.tag,
            "started_at_utc": datetime.now(timezone.utc).isoformat(),
            "base_url": args.url,
            "scenarios": sorted(selected),
        },
        "stand_passport": passport,
        "results": {},
    }

    if "breakdown" in selected:
        report["results"]["stage_breakdown"] = run_stage_breakdown(http, args.url, ch, pg_dsn, s3, args.tag)

    s1_clean500 = None
    if "1" in selected:
        s1 = run_scenario_1(http, args.url, ch, pg_dsn, s3, args.tag)
        report["results"]["scenario_1_ingest_matrix"] = s1
        s1_clean500 = s1["cases"]["batch_500_clean"]["stats"]

    if "2" in selected:
        report["results"]["scenario_2_online_candles"] = run_scenario_2(
            http, args.url, ch, pg_dsn, s3, args.tag, s1_clean500=s1_clean500
        )

    if "3" in selected:
        report["results"]["scenario_3_volume_and_mixed"] = run_scenario_3(http, args.url, ch, pg_dsn, s3, args.tag)

    if "4" in selected:
        report["results"]["scenario_4_concurrency_ramp"] = run_scenario_4(
            args.url, ch, pg_dsn, s3, args.tag, duration_sec=args.s4_duration
        )

    if not args.skip_final_reset:
        _log("=== Финальная очистка sandbox-* артефактов (DEMO-SIM не затрагивается) ===")
        report["post_cleanup"] = metrics.reset_sandbox_all(ch, pg_dsn, s3, args.url)
        _log(
            f"  Очищено: CH sandbox trades={report['post_cleanup']['clickhouse_counts']['market_trades_sandbox']}, "
            f"DEMO-SIM trades={report['post_cleanup']['clickhouse_counts']['market_trades_demo_sim']}, "
            f"PG sandbox jobs={report['post_cleanup']['postgresql_counts']['ingest_jobs_sandbox']}, "
            f"MinIO sandbox={report['post_cleanup']['minio']['sandbox_objects']}"
        )

    report["meta"]["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    report["meta"]["total_elapsed_sec"] = round(time.perf_counter() - t_start, 2)

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    _log(f"Готово за {report['meta']['total_elapsed_sec']}с. Отчёт сохранён в {out_path}")


if __name__ == "__main__":
    main()
