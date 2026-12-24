"""Unit- и интеграционные тесты эквивалентности baseline vs optimized (контракт #43)."""
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from decimal import Decimal

import psycopg2.extensions
import pytest

from analytics_firm import analytics, demo_fill, market_analysis, optimized
from analytics_firm.reference import load_reference
from loadtest import generator
from service import load_runner, sandbox

TRADE_COLS = ["source_id", "event_id", "ticker_id", "session_id", "event_time", "price", "quantity"]
BAR_COLS = ["ticker_id", "trade_date", "open", "high", "low", "close", "volume", "turnover", "source_id", "loaded_at"]


class _MemS3:
    """Лёгкий in-memory S3 для изоляции тестов от живого бакета MinIO."""

    def __init__(self):
        self.buckets = set()
        self.objects = {}

    def bucket_exists(self, bucket):
        return bucket in self.buckets

    def make_bucket(self, bucket):
        self.buckets.add(bucket)

    def put_object(self, bucket, key, data, length, content_type=None):
        self.buckets.add(bucket)
        self.objects[(bucket, key)] = data.read(length)

    def list_objects(self, bucket, prefix="", recursive=True):
        class _Obj:
            def __init__(self, name, size):
                self.object_name = name
                self.size = size

        return [
            _Obj(k, len(v))
            for (b, k), v in self.objects.items()
            if b == bucket and k.startswith(prefix)
        ]


def _reset_optimized_globals():
    if optimized._pg_pool is not None:
        try:
            optimized._pg_pool.closeall()
        except Exception:
            pass
    optimized._pg_pool = None
    optimized._pg_pool_key = None
    optimized._pg_sem = None
    client = getattr(optimized._ch_local, "client", None)
    if client is not None:
        try:
            client.close()
        except Exception:
            pass
        optimized._ch_local.client = None
        optimized._ch_local.params = None
    optimized._ch_db_ready.clear()
    optimized.invalidate_caches()


@pytest.fixture
def opt_env(db, pg, monkeypatch):
    """Привязывает optimized.py к изолированным временным БД db (CH) и pg (PG) + _MemS3."""
    pg_dbname = psycopg2.extensions.parse_dsn(pg.dsn)["dbname"]
    monkeypatch.setenv("CH_SERVICE_DB", db.database)
    monkeypatch.setenv("PG_SERVICE_DB", pg_dbname)
    fake_s3 = _MemS3()
    _reset_optimized_globals()
    monkeypatch.setattr(optimized, "_get_s3", lambda: fake_s3)
    yield db, pg, fake_s3
    _reset_optimized_globals()


# ---------- 1. Совместимость Proxmox PG_DSN и метаданные каталога ----------

@pytest.mark.parametrize("pg_dsn,pg_ext,expect_external", [
    ("host=/home/advisory/advisory-stack/pgdata dbname=service user=postgres", "", False),
    ("host=/home/advisory/advisory-stack/pgdata dbname=advisory user=postgres", "", False),
    ("", "", False),
    ("host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory", "1", True),
    ("host=127.0.0.1 port=5433 dbname=service user=postgres", "", True),
    ("postgresql://postgres:advisory@127.0.0.1:5433/service", "", True),
])
def test_proxmox_unix_socket_and_tcp_pg_dsn_detection(monkeypatch, pg_dsn, pg_ext, expect_external):
    if pg_dsn:
        monkeypatch.setenv("PG_DSN", pg_dsn)
    else:
        monkeypatch.delenv("PG_DSN", raising=False)
    if pg_ext:
        monkeypatch.setenv("PG_EXTERNAL", pg_ext)
    else:
        monkeypatch.delenv("PG_EXTERNAL", raising=False)
    params = optimized._external_pg_params()
    assert (params is not None) is expect_external


def test_optimizations_catalog_and_pools_info_contract():
    cat = optimized.OPTIMIZATIONS_CATALOG
    assert len(cat) == 8
    req_keys = {"id", "title", "target_scenarios", "before", "after", "files", "expected_impact"}
    ids = set()
    for item in cat:
        assert req_keys.issubset(item.keys())
        assert item["id"] not in ids
        ids.add(item["id"])
        assert item["target_scenarios"]
        assert item["files"]

    info = optimized.get_pools_info()
    assert {"pg_pool", "ch_pool", "s3_client", "schema_optimizations_ready", "caches"}.issubset(info.keys())
    json.dumps(info, allow_nan=False)


# ---------- 2. Расчёт сравнения baseline vs optimized ----------

def test_compute_comparison_math_and_partial_runs():
    assert load_runner.compute_comparison(None, None) is None
    assert load_runner.compute_comparison({"scenarios": {}}, None) is None

    base = {
        "scenarios": {
            "ingest_volume": {
                "rps": 2.0,
                "trades_per_sec": 600.0,
                "latency_ms": {"p50": 400.0, "p95": 500.0},
                "pg_peak_conn": 4,
                "ch_queries_per_req": 26.0,
                "skipped_batch": 1,
            },
            "twins_storm": {
                "rps": 4.0,
                "trades_per_sec": 0.0,
                "latency_ms": {"p50": 1000.0, "p95": 1500.0},
                "pg_peak_conn": 0,
                "ch_queries_per_req": 3.0,
                "skipped_batch": 0,
            },
            "concurrency_stress": {
                "rps": 6.0,
                "trades_per_sec": 900.0,
                "latency_ms": {"p50": 2000.0, "p95": 3000.0},
                "pg_peak_conn": 16,
                "ch_queries_per_req": 22.0,
                "skipped_batch": 2,
            },
        }
    }
    opt = {
        "scenarios": {
            "ingest_volume": {
                "rps": 8.0,
                "trades_per_sec": 2400.0,
                "latency_ms": {"p50": 100.0, "p95": 125.0},
                "pg_peak_conn": 2,
                "ch_queries_per_req": 5.0,
                "skipped_batch": 0,
            },
            "twins_storm": {
                "rps": 36.0,
                "trades_per_sec": 0.0,
                "latency_ms": {"p50": 100.0, "p95": 150.0},
                "pg_peak_conn": 0,
                "ch_queries_per_req": 1.0,
                "skipped_batch": 0,
            },
            "concurrency_stress": {
                "rps": 24.0,
                "trades_per_sec": 3600.0,
                "latency_ms": {"p50": 500.0, "p95": 750.0},
                "pg_peak_conn": 8,
                "ch_queries_per_req": 4.0,
                "skipped_batch": 0,
            },
        }
    }
    cmp = load_runner.compute_comparison(base, opt)
    # Геометрическое среднее кратностей RPS: (4 * 9 * 4)^(1/3) = 144^(1/3) ≈ 5.24
    assert cmp["overall_rps_x"] == pytest.approx(144.0 ** (1.0 / 3.0), abs=0.02)
    # Снижение p95: (75% + 90% + 75%) / 3 = 80.0%
    assert cmp["avg_p95_reduction_pct"] == pytest.approx(80.0, abs=0.1)
    # Снижение max PG peak: 16 -> 8 => 50.0%
    assert cmp["pg_peak_reduction_pct"] == pytest.approx(50.0, abs=0.1)
    assert cmp["scenarios"]["ingest_volume"]["rps_speedup_x"] == 4.0
    assert cmp["scenarios"]["twins_storm"]["p95_speedup_x"] == 10.0
    assert cmp["scenarios"]["concurrency_stress"]["optimized_skipped"] == 0
    json.dumps(cmp, allow_nan=False)

    # Непересекающиеся сценарии -> None
    assert load_runner.compute_comparison(
        {"scenarios": {"ingest_volume": base["scenarios"]["ingest_volume"]}},
        {"scenarios": {"twins_storm": opt["scenarios"]["twins_storm"]}},
    ) is None


# ---------- 3. Эквивалентность butterfly_effect (top_n <= 30 и top_n > 30) ----------

def test_butterfly_effect_equivalence_small_and_large_top_n(opt_env):
    db, _, _ = opt_env
    start = datetime(2026, 10, 29, 10, 0, 0)
    rows = []
    for i in range(500):
        # Детерминированные цены и объёмы с несколькими крупными сделками и совпадениями оборота
        price = Decimal("298.50") + Decimal(i % 13) * Decimal("0.05")
        qty = 5000 + (i % 7) * 200 if i % 25 == 0 else 10 + (i % 9) * 5
        rows.append(["MOEX-ISS", f"bf-{i:04d}", 1, 20990103, start + timedelta(seconds=i * 3), price, qty])
    db.insert("market_trades", TRADE_COLS, rows)

    # 1) top_n <= 30 (1% от 500 -> top_n = 5, путь в 2 SQL-запроса)
    base_small = market_analysis.butterfly_effect(db, 1, 20990103, top_percent=1)
    opt_small = optimized.butterfly_effect_optimized(1, 20990103, top_percent=1)
    assert base_small["top_count"] == 5
    _assert_butterfly_equal(base_small, opt_small)

    # 2) top_n > 30 (10% от 500 -> top_n = 50, путь с 3-м SQL push-down запросом)
    base_large = market_analysis.butterfly_effect(db, 1, 20990103, top_percent=10)
    opt_large = optimized.butterfly_effect_optimized(1, 20990103, top_percent=10)
    assert base_large["top_count"] == 50
    assert len(opt_large["top_trades"]) == 30
    _assert_butterfly_equal(base_large, opt_large)

    # 3) Фильтрация по интервалу start/end
    t_s = start + timedelta(seconds=150)
    t_e = start + timedelta(seconds=900)
    base_win = market_analysis.butterfly_effect(db, 1, 20990103, start=t_s, end=t_e, top_percent=5)
    opt_win = optimized.butterfly_effect_optimized(1, 20990103, start=t_s, end=t_e, top_percent=5)
    _assert_butterfly_equal(base_win, opt_win)

    # 4) Идентичная валидация ошибок
    with pytest.raises(ValueError):
        optimized.butterfly_effect_optimized(1, 20990103, top_percent=0)
    with pytest.raises(ValueError):
        optimized.butterfly_effect_optimized(1, 20990103, top_percent=60)
    with pytest.raises(ValueError):
        optimized.butterfly_effect_optimized(999, 20990103, top_percent=1)


def _assert_butterfly_equal(a, b):
    for k in ("ticker_id", "session_id", "start", "end", "trade_count", "top_percent", "top_count", "disclaimer"):
        assert a[k] == b[k], (k, a[k], b[k])
    for k in ("vwap", "without_top_vwap", "difference", "difference_pct", "turnover",
              "top_turnover", "top_turnover_share_pct", "top_quantity_share_pct"):
        if a[k] is None:
            assert b[k] is None
        else:
            assert a[k] == pytest.approx(b[k], rel=1e-9, abs=1e-9), (k, a[k], b[k])
    assert len(a["top_trades"]) == len(b["top_trades"])
    for ta, tb in zip(a["top_trades"], b["top_trades"]):
        assert ta["event_id"] == tb["event_id"]
        assert ta["quantity"] == tb["quantity"]
        assert ta["price"] == pytest.approx(tb["price"], abs=1e-8)
        assert ta["turnover"] == pytest.approx(tb["turnover"], abs=1e-6)


# ---------- 4. Эквивалентность find_twins (Watermark-индекс + Lower-Bound Pruning) ----------

def _seed_five_ticker_demo(db):
    tickers = [
        (1, "SBER", Decimal("300.00")),
        (2, "GAZP", Decimal("135.00")),
        (3, "LKOH", Decimal("6800.00")),
        (4, "ROSN", Decimal("520.00")),
        (5, "GMKN", Decimal("125.00")),
    ]
    day = date(2026, 10, 29)
    load_reference(
        db,
        [{"session_id": 20261029, "session_date": day, "start_at": "2026-10-29T10:00:00",
          "end_at": "2026-10-29T18:50:00", "venue": "MOEX/TQBR"}],
        [{"session_id": 20261029, "ticker_id": tid, "instrument_id": tid, "ticker": name,
          "instrument_type": "stock", "nominal_value": "10", "currency": "SUR",
          "lot_size": 1, "tick_size": "0.01"} for tid, name, _ in tickers],
    )
    db.insert(
        "daily_bars",
        BAR_COLS,
        [[tid, day, p, p, p, p, 1000, p * 1000, "MOEX-ISS", datetime(2026, 10, 29, 19, 0)]
         for tid, _, p in tickers],
    )
    demo_fill.fill_market_analysis_demo(db, lambda _msg: None)
    sessions = market_analysis.market_sessions(db)
    return max(s["session_id"] for s in sessions)


def test_find_twins_equivalence_all_modes_and_confidence(opt_env):
    db, _, _ = opt_env
    latest_sid = _seed_five_ticker_demo(db)

    cases = [
        (1, latest_sid, None, 20, 10, "twins", 0.95),
        (1, latest_sid, None, 20, 10, "self", 0.99),
        (1, latest_sid, None, 20, 10, "all", 0.90),
        (2, latest_sid, None, 15, 5, "twins", 0.95),
        (3, latest_sid, None, 25, 8, "all", 0.95),
        (4, latest_sid, f"{str(latest_sid)[4:8]}-{str(latest_sid)[8:10]}-{str(latest_sid)[10:12]}T11:31", 20, 6, "twins", 0.95),
    ]
    for tid, sid, end, length, limit, mode, conf in cases:
        base = market_analysis.find_twins(db, tid, sid, end=end, length=length, limit=limit, mode=mode, confidence=conf)
        opt = optimized.find_twins_optimized(tid, sid, end=end, length=length, limit=limit, mode=mode, confidence=conf)

        assert opt["ticker_id"] == base["ticker_id"]
        assert opt["ticker"] == base["ticker"]
        assert opt["mode"] == base["mode"]
        assert opt["confidence_level"] == base["confidence_level"]
        assert opt["target"]["start"] == base["target"]["start"]
        assert opt["target"]["end"] == base["target"]["end"]
        assert opt["target"]["return"] == pytest.approx(base["target"]["return"], abs=1e-7)
        assert opt["target"]["volume_ratio"] == base["target"]["volume_ratio"]
        assert len(opt["matches"]) == len(base["matches"])

        for ma, mb in zip(base["matches"], opt["matches"]):
            assert ma["ticker_id"] == mb["ticker_id"]
            assert ma["ticker"] == mb["ticker"]
            assert ma["is_same_ticker"] == mb["is_same_ticker"]
            assert ma["session_id"] == mb["session_id"]
            assert ma["start"] == mb["start"]
            assert ma["end"] == mb["end"]
            assert ma["score"] == pytest.approx(mb["score"], abs=0.01)
            assert ma["distance"] == pytest.approx(mb["distance"], abs=1e-5)
            assert ma["pearson_r"] == pytest.approx(mb["pearson_r"], abs=1e-5)
            assert ma["outcomes"] == mb["outcomes"]

        assert opt["confidence"]["verdict"]["status"] == base["confidence"]["verdict"]["status"]
        assert opt["confidence"]["verdict"]["best_horizon"] == base["confidence"]["verdict"]["best_horizon"]
        for h in ("5", "15", "30"):
            ha, hb = base["confidence"]["horizons"][h], opt["confidence"]["horizons"][h]
            assert ha["n"] == hb["n"]
            assert ha["significant"] == hb["significant"]
            if ha["mean"] is not None:
                assert hb["mean"] == pytest.approx(ha["mean"], abs=1e-7)
            if ha["ci_low"] is not None:
                assert hb["ci_low"] == pytest.approx(ha["ci_low"], abs=1e-7)
                assert hb["ci_high"] == pytest.approx(ha["ci_high"], abs=1e-7)
        assert len(opt["confidence"]["trajectory"]) == len(base["confidence"]["trajectory"])
        json.dumps(opt, allow_nan=False, default=str)


# ---------- 5. Materialized View mv_session_trade_counts, market_sessions и tables_summary ----------

def test_market_sessions_mv_and_tables_summary_equivalence(opt_env):
    db, pg, _ = opt_env
    _seed_five_ticker_demo(db)

    # Идемпотентная инициализация MV с backfill из уже существующих 14 400 сделок
    res1 = optimized.init_schema_optimizations(db)
    res2 = optimized.init_schema_optimizations(db)
    assert res1["ready"] is True and res2["ready"] is True

    # Сравнение market_sessions (все 40 сессий + фильтр по ticker_id=1)
    base_all = market_analysis.market_sessions(db)
    opt_all = optimized.market_sessions_optimized()
    assert opt_all == base_all
    assert len(opt_all) == 40
    assert all(r["trades"] == 360 for r in opt_all)

    base_sber = market_analysis.market_sessions(db, ticker_id=1)
    opt_sber = optimized.market_sessions_optimized(ticker_id=1)
    assert opt_sber == base_sber
    assert len(opt_sber) == 8

    # Проверяем триггер MV при новой вставке сделок в песочницу 20990103
    sandbox.ensure(db)
    ts0 = datetime(2026, 10, 29, 10, 0, 0)
    db.insert("market_trades", TRADE_COLS, [
        ["MOEX-ISS", f"mv-{i}", 1, 20990103, ts0 + timedelta(minutes=i), Decimal("299.00"), 10]
        for i in range(15)
    ])
    analytics.build_ohlcv(db, 20990103)
    mv_cnt = db.rows("SELECT sum(trades) AS n FROM agg_session_trade_counts WHERE session_id=20990103")[0]["n"]
    assert int(mv_cnt) == 15
    assert optimized.market_sessions_optimized(ticker_id=1) == market_analysis.market_sessions(db, ticker_id=1)

    # Проверяем tables_summary_optimized 1-в-1 с прямыми count(*)
    summary = optimized.tables_summary_optimized()
    with pg.cursor() as cur:
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY 1")
        expected_pg = []
        for (name,) in cur.fetchall():
            cur.execute(f'SELECT count(*) FROM "{name}"')
            expected_pg.append({"name": name, "rows": int(cur.fetchone()[0])})
    assert summary["pg"] == expected_pg

    ch_map = {r["name"]: r["rows"] for r in summary["ch"]}
    assert ch_map["market_trades"] == 14415
    assert ch_map["mv_session_trade_counts"] == ch_map["agg_session_trade_counts"]

    # После DELETE в песочнице reset_sandbox_optimized синхронизирует MV к 0
    db.command("ALTER TABLE market_trades DELETE WHERE session_id=20990103 SETTINGS mutations_sync=1")
    optimized.reset_sandbox_optimized(db)
    mv_after = db.rows("SELECT coalesce(sum(trades), 0) AS n FROM agg_session_trade_counts WHERE session_id=20990103")[0]["n"]
    assert int(mv_after) == 0


# ---------- 6. Эквивалентность ingest_optimized, инкрементальные свечи и уникальность batch_id ----------

def test_ingest_optimized_equivalence_candles_quarantine_and_unique_batch_id(opt_env):
    db, pg, fake_s3 = opt_env
    optimized.init_schema_optimizations(db)

    gen = generator.TradeLogGenerator(seed=9090, prefix="eq")
    batch1 = gen.next_batch(size=60, dup_ratio=0.10, reject_ratio=0.10, time_mode="chronological")
    batch2 = gen.next_batch(size=60, dup_ratio=0.15, reject_ratio=0.10, time_mode="chronological")

    # 1) dry=True: вердикты 1-в-1 с baseline sandbox.check
    base_dry = sandbox.check(db, batch1)
    opt_dry = optimized.ingest_optimized(batch1, dry=True, compact=False)
    assert opt_dry["summary"] == base_dry["summary"]
    assert [(r["verdict"], r["rule"]) for r in opt_dry["rows"]] == [
        (r["verdict"], r["rule"]) for r in base_dry["rows"]
    ]

    # 2) Реальная запись batch1 + batch2 с ?candles=1 (инкрементальные свечи, межпакетные дубли, карантин в PG)
    res1 = optimized.ingest_optimized(batch1, dry=False, candles=True, compact=False)
    res2 = optimized.ingest_optimized(batch2, dry=False, candles=True, compact=True)
    assert res1["batch"] != res2["batch"]
    assert res1["batch"].startswith("sandbox-") and res2["batch"].startswith("sandbox-")
    assert res1["batch_result"]["skipped_batch"] is False
    assert res2["batch_result"]["skipped_batch"] is False
    assert res1["summary"]["accepted"] > 0 and res1["summary"]["rejected"] > 0
    assert res2["summary"]["duplicate"] > 0 and res2["summary"]["rejected"] > 0
    assert res2["rows"] == []  # compact=True не сериализует verdict_rows

    # Проверка маскирования запрещённых ID (user_id/account_id/broker_id) в сыром архиве S3
    raw_texts = [v.decode("utf-8") for v in fake_s3.objects.values()]
    assert len(raw_texts) == 2
    assert any('"***"' in txt for txt in raw_texts)

    # Проверка PG ingest_jobs и quarantine (execute_values)
    with pg.cursor() as cur:
        cur.execute("SELECT count(*), sum(accepted), sum(duplicates), sum(rejected) FROM ingest_jobs")
        jobs_n, acc_sum, dup_sum, rej_sum = cur.fetchone()
        cur.execute("SELECT count(*) FROM quarantine")
        q_n = cur.fetchone()[0]
    assert int(jobs_n) == 2
    assert int(acc_sum) == res1["summary"]["accepted"] + res2["summary"]["accepted"]
    assert int(dup_sum) == res1["summary"]["duplicate"] + res2["summary"]["duplicate"]
    assert int(rej_sum) == res1["summary"]["rejected"] + res2["summary"]["rejected"]
    assert int(q_n) == int(rej_sum)

    # Проверка MV agg_session_trade_counts == market_trades
    mv_cnt = int(db.rows("SELECT sum(trades) AS n FROM agg_session_trade_counts WHERE session_id=20990103")[0]["n"])
    mt_cnt = int(db.rows("SELECT count() AS n FROM market_trades WHERE session_id=20990103")[0]["n"])
    assert mv_cnt == mt_cnt == int(acc_sum)

    # Инкрементальные свечи agg_ohlcv_1m FINAL 1-в-1 с полным analytics.build_ohlcv
    inc_candles = db.rows(
        "SELECT minute, open, high, low, close, volume, trade_count, turnover "
        "FROM agg_ohlcv_1m FINAL WHERE session_id=20990103 ORDER BY minute"
    )
    analytics.build_ohlcv(db, 20990103)
    full_candles = db.rows(
        "SELECT minute, open, high, low, close, volume, trade_count, turnover "
        "FROM agg_ohlcv_1m FINAL WHERE session_id=20990103 ORDER BY minute"
    )
    assert inc_candles == full_candles

    # 3) Параллельная запись 8 потоками -> 8 уникальных batch_id, 0 skipped_batch, 0 ошибок
    conc_batches = [gen.next_batch(size=25, dup_ratio=0.05, reject_ratio=0.05) for _ in range(8)]
    with ThreadPoolExecutor(max_workers=8) as ex:
        outs = list(ex.map(lambda b: optimized.ingest_optimized(b, dry=False, candles=False, compact=True), conc_batches))
    batch_ids = [o["batch"] for o in outs]
    assert len(set(batch_ids)) == 8
    assert all(not o["batch_result"]["skipped_batch"] for o in outs)
