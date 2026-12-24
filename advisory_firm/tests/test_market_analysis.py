import json
import math
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from analytics_firm import demo_fill, market_analysis
from analytics_firm.reference import load_reference

CANDLE_COLS = ["ticker_id", "session_id", "minute", "open", "high", "low", "close",
               "volume", "trade_count", "turnover", "computed_at"]
TRADE_COLS = ["source_id", "event_id", "ticker_id", "session_id", "event_time", "price", "quantity"]


def candle(sid, minute, price, volume=100):
    price = Decimal(str(price))
    return [1, sid, minute, price, price * Decimal("1.001"), price * Decimal("0.999"), price, volume, 2,
            price * volume, datetime(2026, 1, 1)]


def test_twins_find_scaled_clone_and_future_returns(db):
    rows = []
    for sid, base in ((1, 100), (2, 40), (3, 250)):
        start = datetime(2026, 1, sid, 10)
        for i in range(80):
            change = i * 0.001 if sid != 2 else 0.002 * ((i % 7) - 3)
            rows.append(candle(sid, start + timedelta(minutes=i), base * (1 + change), 100 + i % 5))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, rows)
    end = datetime(2026, 1, 3, 10) + timedelta(minutes=19)
    out = market_analysis.find_twins(db, 1, 3, end, length=20)
    assert out["target"]["return"] == pytest.approx(1.019 - 1, abs=0.00001)
    assert out["matches"][0]["session_id"] == 1
    assert out["matches"][0]["score"] == pytest.approx(100, abs=0.01)
    assert out["matches"][0]["outcomes"]["5"] == pytest.approx(1.024 / 1.019 - 1, abs=0.00001)
    assert len(out["matches"][0]["candles"]) == 50


def test_twins_reject_short_or_gapped_target(db):
    start = datetime(2026, 1, 1, 10)
    db.insert("agg_ohlcv_1m", CANDLE_COLS,
              [candle(1, start + timedelta(minutes=i * 2), 100 + i) for i in range(20)])
    with pytest.raises(ValueError, match="пропущенные минуты"):
        market_analysis.find_twins(db, 1, 1, start + timedelta(minutes=38), length=15)
    with pytest.raises(ValueError, match="только 5"):
        market_analysis.find_twins(db, 1, 1, start + timedelta(minutes=8), length=15)


def test_butterfly_recomputes_vwap_and_turnover_share(db):
    start = datetime(2026, 10, 29, 10)
    rows = [["MOEX-ISS", str(i), 1, 1, start + timedelta(seconds=i), Decimal(100), 10]
            for i in range(99)]
    rows.append(["MOEX-ISS", "big", 1, 1, start + timedelta(seconds=99), Decimal(110), 1000])
    db.insert("market_trades", TRADE_COLS, rows)
    out = market_analysis.butterfly_effect(db, 1, 1, top_percent=1)
    expected = (Decimal(99 * 100 * 10) + Decimal(110 * 1000)) / Decimal(99 * 10 + 1000)
    assert out["top_count"] == 1
    assert out["vwap"] == pytest.approx(float(expected))
    assert out["without_top_vwap"] == 100
    assert out["difference"] == pytest.approx(float(expected - 100))
    assert out["top_turnover_share_pct"] == pytest.approx(110000 / 209000 * 100)
    assert out["top_trades"][0]["event_id"] == "big"


def test_butterfly_respects_interval(db):
    start = datetime(2026, 10, 29, 10)
    rows = [["MOEX-ISS", str(i), 1, 1, start + timedelta(minutes=i), Decimal(100 + i), 10]
            for i in range(3)]
    db.insert("market_trades", TRADE_COLS, rows)
    out = market_analysis.butterfly_effect(db, 1, 1, start=start + timedelta(minutes=1),
                                           end=start + timedelta(minutes=2), top_percent=1)
    assert out["trade_count"] == 2
    assert out["vwap"] == 101.5
    assert out["start"] == start + timedelta(minutes=1)
    assert out["end"] == start + timedelta(minutes=2)


def test_market_sessions_joins_references_and_trade_counts(db):
    from analytics_firm.reference import load_reference
    from conftest import SESSION, instrument, session

    load_reference(db, [session()], [instrument(1, "SBER")])
    start = datetime(2026, 10, 29, 10)
    db.insert("agg_ohlcv_1m", CANDLE_COLS,
              [candle(SESSION, start + timedelta(minutes=i), 100 + i) for i in range(20)])
    db.insert("market_trades", TRADE_COLS,
              [["MOEX-ISS", "1", 1, SESSION, start, Decimal(100), 10]])
    out = market_analysis.market_sessions(db, 1)
    assert len(out) == 1
    assert out[0]["ticker"] == "SBER" and out[0]["minutes"] == 20 and out[0]["trades"] == 1


def _candle_tid(tid, sid, minute, price, volume=100):
    p = Decimal(str(round(price, 4)))
    return [tid, sid, minute, p, p * Decimal("1.001"), p * Decimal("0.999"), p, volume, 2,
            p * volume, datetime(2026, 1, 1)]


def _series_rows(tid, sid, start_dt, base, rels, vols=None):
    rows = []
    for i, r in enumerate(rels):
        v = vols[i] if vols is not None else 100 + (i % 5) * 10
        rows.append(_candle_tid(tid, sid, start_dt + timedelta(minutes=i), base * (1.0 + r), v))
    return rows


def _wave_pattern(length=20):
    return [0.0005 * i + 0.002 * math.sin(i * math.pi / 10.0) for i in range(length)]


def _seed_multiticker_refs(db, sids, ticker_map):
    sessions = [
        {
            "session_id": sid,
            "session_date": f"2026-01-{idx + 1:02d}",
            "start_at": f"2026-01-{idx + 1:02d}T10:00:00",
            "end_at": f"2026-01-{idx + 1:02d}T18:50:00",
            "venue": "MOEX/TQBR",
        }
        for idx, sid in enumerate(sids)
    ]
    instruments = [
        {
            "session_id": sid,
            "ticker_id": tid,
            "instrument_id": tid,
            "ticker": name,
            "instrument_type": "stock",
            "nominal_value": "10",
            "currency": "RUB",
            "lot_size": 1,
            "tick_size": "0.01",
        }
        for sid in sids
        for tid, name in ticker_map.items()
    ]
    load_reference(db, sessions, instruments)


def test_twins_modes_self_twins_all_and_contract(db):
    ticker_map = {1: "SBER", 2: "GAZP", 3: "LKOH"}
    _seed_multiticker_refs(db, [1, 2, 3, 4], ticker_map)

    pat = _wave_pattern(20)
    up_cont = [pat[-1] + 0.0008 * k for k in range(1, 31)]
    rows = []
    # Исторические сессии 1..3: одинаковый масштабированный паттерн у всех 3 бумаг
    for sid in (1, 2, 3):
        st = datetime(2026, 1, sid, 10, 0)
        for tid, base in ((1, 300.0), (2, 130.0), (3, 6500.0)):
            # Небольшое отличие по тикерам, чтобы порядок был стабилен
            eps = 0.00005 * (tid - 1)
            rels = [x * (1.0 + eps) for x in pat] + [x * (1.0 + eps) for x in up_cont]
            rows.extend(_series_rows(tid, sid, st, base, rels))
    # Целевая сессия 4 для SBER (ticker_id=1)
    target_start = datetime(2026, 1, 4, 10, 0)
    rows.extend(_series_rows(1, 4, target_start, 310.0, pat))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, rows)

    target_end = target_start + timedelta(minutes=19)

    # 1. mode="self" — только SBER (в 50-мин сессии может быть >1 непересекающегося окна; топ-3 — точные копии)
    res_self = market_analysis.find_twins(db, 1, 4, target_end, length=20, limit=10, mode="self", confidence=0.95)
    assert res_self["mode"] == "self"
    assert res_self["ticker_id"] == 1 and res_self["ticker"] == "SBER"
    assert res_self["target"]["ticker_id"] == 1 and res_self["target"]["ticker"] == "SBER"
    assert res_self["limit"] == 10 and res_self["confidence_level"] == 0.95
    assert len(res_self["matches"]) >= 3
    assert all(m["ticker_id"] == 1 and m["ticker"] == "SBER" and m["is_same_ticker"] is True for m in res_self["matches"])
    assert all(m["score"] > 99.9 and m["pearson_r"] == pytest.approx(1.0, abs=1e-4) for m in res_self["matches"][:3])

    # 2. mode="twins" — только другие бумаги (GAZP, LKOH)
    res_twins = market_analysis.find_twins(db, 1, 4, target_end, length=20, limit=10, mode="twins", confidence=0.95)
    assert res_twins["mode"] == "twins"
    assert len(res_twins["matches"]) >= 6
    assert all(m["ticker_id"] != 1 and m["is_same_ticker"] is False for m in res_twins["matches"])
    assert {m["ticker"] for m in res_twins["matches"]} == {"GAZP", "LKOH"}
    assert all(m["score"] > 99.0 for m in res_twins["matches"][:6])

    # 3. mode="all" — весь рынок (SBER + GAZP + LKOH)
    res_all = market_analysis.find_twins(db, 1, 4, target_end, length=20, limit=10, mode="all", confidence=0.95)
    assert res_all["mode"] == "all"
    assert len(res_all["matches"]) >= 9
    assert {m["ticker"] for m in res_all["matches"][:9]} == {"SBER", "GAZP", "LKOH"}
    assert any(m["is_same_ticker"] is True for m in res_all["matches"])
    assert any(m["is_same_ticker"] is False for m in res_all["matches"])

    # Проверка контракта #5 и JSON-сериализуемости без NaN/Inf
    expected_top = {
        "ticker_id", "ticker", "session_id", "length", "limit", "mode",
        "confidence_level", "target", "matches", "confidence", "method", "disclaimer",
    }
    for res in (res_self, res_twins, res_all):
        assert set(res.keys()) == expected_top
        assert set(res["confidence"].keys()) == {"level", "alpha", "n_matches", "horizons", "trajectory", "verdict"}
        assert set(res["confidence"]["horizons"].keys()) == {"5", "15", "30"}
        assert res["confidence"]["n_matches"] == len(res["matches"])
        json.dumps(res, allow_nan=False, default=str)


def test_twins_non_overlapping_per_ticker_and_causality(db):
    _seed_multiticker_refs(db, [1, 2], {1: "SBER", 2: "GAZP", 3: "LKOH"})
    pat = _wave_pattern(20)
    # Один и тот же момент времени в прошлом (10:00..10:19) у GAZP и LKOH + будущее окно (11:00..11:19 >= target_start)
    past_start = datetime(2026, 1, 1, 10, 0)
    target_start = datetime(2026, 1, 1, 11, 0)
    future_start = datetime(2026, 1, 2, 10, 0)

    # Для GAZP в сессии 1 делаем 80 минут непрерывного линейного тренда (множество перекрывающихся окон)
    # и идентичный паттерн у GAZP и LKOH в один и тот же момент past_start
    rows = []
    # Прошлый участок у GAZP и LKOH (одновременный!) с продолжением
    cont = [pat[-1] + 0.0006 * k for k in range(1, 31)]
    rows.extend(_series_rows(2, 1, past_start, 140.0, pat + cont))
    rows.extend(_series_rows(3, 1, past_start, 6200.0, pat + cont))
    # Целевой участок SBER в 11:00..11:19
    rows.extend(_series_rows(1, 1, target_start, 300.0, pat))
    # Окна ПОСЛЕ target_start (в сессии 2): не должны попадать ни в один режим (каузальность)
    rows.extend(_series_rows(1, 2, future_start, 305.0, pat + cont))
    rows.extend(_series_rows(2, 2, future_start, 145.0, pat + cont))
    rows.extend(_series_rows(3, 2, future_start, 6300.0, pat + cont))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, rows)

    target_end = target_start + timedelta(minutes=19)
    res_twins = market_analysis.find_twins(db, 1, 1, target_end, length=20, limit=10, mode="twins")

    # Оба тикера GAZP и LKOH найдены в один и тот же момент past_start (непересечение — внутри тикера!)
    best_two = [m for m in res_twins["matches"] if m["start"] == past_start]
    assert {m["ticker_id"] for m in best_two} == {2, 3}

    # Строгая каузальность: end_at < target_start для каждого аналога
    assert all(m["end"] < target_start for m in res_twins["matches"])
    # Внутри одного тикера окна не пересекаются
    by_tid = {}
    for m in res_twins["matches"]:
        by_tid.setdefault(m["ticker_id"], []).append((m["start"], m["end"]))
    for intervals in by_tid.values():
        intervals.sort()
        for (_, prev_end), (cur_start, _) in zip(intervals, intervals[1:]):
            assert cur_start > prev_end

    # В режиме self прошлых окон SBER нет (окно в сессии 2 в будущем) -> 0 аналогов
    res_self = market_analysis.find_twins(db, 1, 1, target_end, length=20, limit=10, mode="self")
    assert res_self["matches"] == []
    assert res_self["confidence"]["verdict"]["status"] == "insufficient"


def test_twins_confidence_levels_and_trajectory_consistency(db):
    _seed_multiticker_refs(db, [1, 2, 3, 4, 5, 6], {1: "SBER", 2: "GAZP"})
    pat = _wave_pattern(20)
    drifts = [0.0005, 0.0009, 0.0003, 0.0011, 0.0007]
    rows = []
    for idx, drift in enumerate(drifts, start=1):
        st = datetime(2026, 1, idx, 10, 0)
        cont = [pat[-1] + drift * k for k in range(1, 31)]
        rows.extend(_series_rows(2, idx, st, 150.0, pat + cont))
    target_start = datetime(2026, 1, 6, 10, 0)
    rows.extend(_series_rows(1, 6, target_start, 300.0, pat))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, rows)

    target_end = target_start + timedelta(minutes=19)
    r90 = market_analysis.find_twins(db, 1, 6, target_end, length=20, limit=5, mode="twins", confidence=0.90)
    r95 = market_analysis.find_twins(db, 1, 6, target_end, length=20, limit=5, mode="twins", confidence=95)
    r99 = market_analysis.find_twins(db, 1, 6, target_end, length=20, limit=5, mode="twins", confidence=0.99)

    assert r90["confidence_level"] == 0.90 and r90["confidence"]["alpha"] == pytest.approx(0.10)
    assert r95["confidence_level"] == 0.95 and r95["confidence"]["alpha"] == pytest.approx(0.05)
    assert r99["confidence_level"] == 0.99 and r99["confidence"]["alpha"] == pytest.approx(0.01)

    # Ширина ДИ растёт: 90% < 95% < 99%
    for h in ("5", "15", "30"):
        w90 = r90["confidence"]["horizons"][h]["ci_high"] - r90["confidence"]["horizons"][h]["ci_low"]
        w95 = r95["confidence"]["horizons"][h]["ci_high"] - r95["confidence"]["horizons"][h]["ci_low"]
        w99 = r99["confidence"]["horizons"][h]["ci_high"] - r99["confidence"]["horizons"][h]["ci_low"]
        assert w90 < w95 < w99

    # Траектория строго согласована со сводкой horizons на точках 5, 15, 30
    traj_by_off = {p["offset"]: p for p in r95["confidence"]["trajectory"]}
    assert len(traj_by_off) == 30
    for h in (5, 15, 30):
        hs = r95["confidence"]["horizons"][str(h)]
        pt = traj_by_off[h]
        assert pt["n"] == hs["n"]
        assert pt["mean"] == pytest.approx(hs["mean"], abs=1e-7)
        assert pt["median"] == pytest.approx(hs["median"], abs=1e-7)
        assert pt["ci_low"] == pytest.approx(hs["ci_low"], abs=1e-7)
        assert pt["ci_high"] == pytest.approx(hs["ci_high"], abs=1e-7)


def test_twins_verdicts_reliable_weak_and_insufficient(db):
    _seed_multiticker_refs(db, [1, 2, 3, 4, 5, 6, 7], {1: "SBER", 2: "GAZP", 3: "LKOH"})
    pat_up = _wave_pattern(20)
    pat_v = [-0.009 * math.sin(i * math.pi / 19.0) for i in range(20)]

    rows = []
    # 6 сессий для GAZP: устойчивое продолжение вверх после pat_up -> reliable
    for sid, drift in zip((1, 2, 3, 4, 5, 6), (0.0006, 0.0007, 0.0008, 0.00065, 0.00075, 0.0007)):
        st = datetime(2026, 1, sid, 10, 0)
        cont = [pat_up[-1] + drift * k for k in range(1, 31)]
        rows.extend(_series_rows(2, sid, st, 150.0, pat_up + cont))

    # 6 сессий для LKOH: ровно 50/50 разнонаправленные продолжения после pat_v -> weak
    for sid, drift in zip((1, 2, 3, 4, 5, 6), (0.0008, -0.0008, 0.0007, -0.0007, 0.0009, -0.0009)):
        st = datetime(2026, 1, sid, 10, 0)
        cont = [pat_v[-1] + drift * k for k in range(1, 31)]
        rows.extend(_series_rows(3, sid, st, 5000.0, pat_v + cont))

    # Целевые участки SBER в сессии 7: 10:00 (pat_up) и 12:00 (pat_v)
    t_up = datetime(2026, 1, 7, 10, 0)
    t_v = datetime(2026, 1, 7, 12, 0)
    rows.extend(_series_rows(1, 7, t_up, 300.0, pat_up))
    rows.extend(_series_rows(1, 7, t_v, 300.0, pat_v))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, rows)

    res_rel = market_analysis.find_twins(db, 1, 7, t_up + timedelta(minutes=19), length=20, limit=6, mode="twins")
    assert res_rel["confidence"]["verdict"]["status"] == "reliable"
    assert res_rel["confidence"]["horizons"]["15"]["significant"] is True
    assert res_rel["confidence"]["horizons"]["15"]["excludes_zero"] is True

    res_weak = market_analysis.find_twins(db, 1, 7, t_v + timedelta(minutes=19), length=20, limit=6, mode="twins")
    assert res_weak["confidence"]["verdict"]["status"] == "weak"
    assert all(not h["significant"] for h in res_weak["confidence"]["horizons"].values())

    res_ins = market_analysis.find_twins(db, 1, 7, t_up + timedelta(minutes=19), length=20, limit=2, mode="twins")
    assert res_ins["confidence"]["verdict"]["status"] == "insufficient"


def test_twins_parameter_validation(db):
    start = datetime(2026, 1, 1, 10, 0)
    db.insert("agg_ohlcv_1m", CANDLE_COLS, _series_rows(1, 1, start, 100.0, [0.0005 * i for i in range(35)]))
    end = start + timedelta(minutes=34)

    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, length=14)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, length=31)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, limit=0)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, limit=31)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, mode="unknown")
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, confidence=0.50)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, confidence=1.0)
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, confidence="bad")
    with pytest.raises(ValueError):
        market_analysis.find_twins(db, 1, 1, end, confidence=float("nan"))

    # Граничные валидные параметры
    ok = market_analysis.find_twins(db, 1, 1, end, length=30, limit=30, mode="all", confidence=90)
    assert ok["length"] == 30 and ok["limit"] == 30 and ok["confidence_level"] == 0.90


def test_market_sessions_trade_counts_isolated_per_ticker_and_session(db):
    from conftest import SESSION, instrument, session

    load_reference(db, [session()], [instrument(1, "SBER"), instrument(2, "GAZP"), instrument(3, "LKOH")])
    start = datetime(2026, 10, 29, 10, 0)
    candles = []
    for tid in (1, 2, 3):
        candles.extend(_series_rows(tid, SESSION, start, 100.0 * tid, [0.0005 * i for i in range(20)]))
    db.insert("agg_ohlcv_1m", CANDLE_COLS, candles)

    # Общий SESSION: 3 сделки для SBER, 1 для GAZP, 0 для LKOH
    trades = [
        ["MOEX-ISS", "t1", 1, SESSION, start, Decimal(100), 10],
        ["MOEX-ISS", "t2", 1, SESSION, start + timedelta(minutes=1), Decimal(101), 10],
        ["MOEX-ISS", "t3", 1, SESSION, start + timedelta(minutes=2), Decimal(102), 10],
        ["MOEX-ISS", "t4", 2, SESSION, start, Decimal(200), 10],
    ]
    db.insert("market_trades", TRADE_COLS, trades)

    sessions = market_analysis.market_sessions(db)
    by_ticker = {s["ticker"]: s["trades"] for s in sessions}
    assert by_ticker == {"SBER": 3, "GAZP": 1, "LKOH": 0}


def test_demo_fill_multiticker_idempotent_and_scenarios(db):
    # Подготавливаем 5 бумаг в daily_bars и ref_session_instruments
    tickers = [(1, "SBER", Decimal("300.00")), (2, "GAZP", Decimal("135.00")),
               (3, "LKOH", Decimal("6800.00")), (4, "ROSN", Decimal("520.00")),
               (5, "GMKN", Decimal("125.00"))]
    day = date(2026, 10, 29)
    load_reference(
        db,
        [{"session_id": 20261029, "session_date": day, "start_at": "2026-10-29T10:00:00",
          "end_at": "2026-10-29T18:50:00", "venue": "MOEX/TQBR"}],
        [{"session_id": 20261029, "ticker_id": tid, "instrument_id": tid, "ticker": name,
          "instrument_type": "stock", "nominal_value": "10", "currency": "SUR",
          "lot_size": 1, "tick_size": "0.01"} for tid, name, _ in tickers],
    )
    bar_cols = ["ticker_id", "trade_date", "open", "high", "low", "close", "volume", "turnover", "source_id", "loaded_at"]
    db.insert(
        "daily_bars",
        bar_cols,
        [[tid, day, p, p, p, p, 1000, p * 1000, "MOEX-ISS", datetime(2026, 10, 29, 19, 0)]
         for tid, _, p in tickers],
    )

    logs = []
    demo_fill.fill_market_analysis_demo(db, logs.append)
    first_count = db.rows("SELECT count() AS n FROM market_trades WHERE source_id='DEMO-SIM'")[0]["n"]
    assert first_count == 8 * 5 * 180 * 2  # 8 сессий * 5 бумаг * 180 мин * 2 сделки

    # Повторный запуск идемпотентен
    demo_fill.fill_market_analysis_demo(db, logs.append)
    second_count = db.rows("SELECT count() AS n FROM market_trades WHERE source_id='DEMO-SIM'")[0]["n"]
    assert second_count == first_count

    sessions = market_analysis.market_sessions(db)
    assert len(sessions) == 40
    assert {s["ticker"] for s in sessions} == {"SBER", "GAZP", "LKOH", "ROSN", "GMKN"}
    assert all(s["trades"] == 360 for s in sessions)

    latest_sid = max(s["session_id"] for s in sessions)
    # SBER (k=7, 12:59) -> reliable рост
    sber = market_analysis.find_twins(db, 1, latest_sid, length=20, limit=10, mode="twins", confidence=0.95)
    assert sber["confidence"]["verdict"]["status"] == "reliable"
    assert sber["confidence"]["horizons"]["15"]["direction"] == "up"
    # GAZP (k=7, 12:59) -> reliable снижение
    gazp = market_analysis.find_twins(db, 2, latest_sid, length=20, limit=10, mode="twins", confidence=0.95)
    assert gazp["confidence"]["verdict"]["status"] == "reliable"
    assert gazp["confidence"]["horizons"]["15"]["direction"] == "down"
    # LKOH (k=7, 12:59) -> weak
    lkoh = market_analysis.find_twins(db, 3, latest_sid, length=20, limit=10, mode="twins", confidence=0.95)
    assert lkoh["confidence"]["verdict"]["status"] == "weak"
    # Крупные сделки SBER на k=7 сохранены для «Эффекта бабочки»
    bf = market_analysis.butterfly_effect(db, 1, latest_sid, top_percent=1)
    assert bf["top_turnover_share_pct"] > 30.0

