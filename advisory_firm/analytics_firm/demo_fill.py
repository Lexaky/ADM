"""Наполнение демонстрационных баз, чтобы не было пустых таблиц.
Рыночные данные (бары, справочники, сырьё) — реальные, с Мосбиржи. Брокеры, заказчики, счета,
поручения, дивиденды и клиенты фирмы — выдуманные демо-данные, они нужны только для показа структуры.
"""
import math
import random
from datetime import datetime, timedelta
from decimal import Decimal

from . import advisory, analytics, jobs, recommendations as rec
from .reference import load_reference
from .stack import run_batch

_FALLBACK_TICKERS = {1: "SBER", 2: "GAZP", 3: "LKOH", 4: "ROSN", 5: "GMKN"}


def _pg(pg, sql, args=None):
    with pg.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall() if cur.description else None


def fill_demo(pg, ch, s3, log, with_day=True):
    rnd = random.Random(2026)
    tickers = [r[0] for r in _pg(pg, "SELECT ticker_id FROM tickers ORDER BY 1")]

    # ---- брокеры, заказчики, аккаунты владельцев, поручения (внешний контур) ----
    _pg(pg, "INSERT INTO brokers VALUES (1,'Брокер «Альфа» (демо)','active'),(2,'Брокер «Бета» (демо)','active'),"
            "(3,'Брокер «Гамма» (демо)','suspended') ON CONFLICT DO NOTHING")
    for i in range(1, 7):
        _pg(pg, "INSERT INTO customers VALUES (%s,%s,%s) ON CONFLICT DO NOTHING", (i, (i - 1) % 3 + 1, f"заказчик-{i:03d}"))
    accounts = []
    for a in range(1, 9):
        cust = (a - 1) % 6 + 1
        accounts.append((a, cust, (cust - 1) % 3 + 1, tickers[(a - 1) % len(tickers)]))
        _pg(pg, "INSERT INTO owner_accounts VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING", accounts[-1])
    last = {t: _pg(pg, "SELECT max(session_id) FROM session_instruments WHERE ticker_id=%s", (t,))[0][0] for t in tickers}
    close = {r["ticker_id"]: r["close"] for r in ch.rows(
        "SELECT ticker_id, argMax(close, trade_date) close FROM daily_bars FINAL GROUP BY ticker_id")}
    for n in range(1, 13):
        acc = accounts[(n - 1) % len(accounts)]
        t = acc[3]
        price = (close[t] * Decimal(str(round(rnd.uniform(0.97, 1.03), 4)))).quantize(Decimal("0.01")) if n % 3 else None
        _pg(pg, "INSERT INTO client_requests VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (n, acc[0], t, last[t], "buy" if n % 2 else "sell", rnd.choice([10, 50, 100, 200]), price))
    log("PostgreSQL: брокеры, заказчики, аккаунты владельцев, поручения (демо-данные)")

    # ---- клиенты фирмы, портфели, корпоративные события ----
    profiles = [("conservative", 365, 25), ("moderate", 180, 35), ("aggressive", 90, 60), ("moderate", 270, 40)]
    for i, (p, h, m) in enumerate(profiles, start=3):
        _pg(pg, "INSERT INTO advisory_clients VALUES (%s,%s,%s,%s,%s,'active') ON CONFLICT DO NOTHING",
            (i, f"client-{chr(64 + i)}", p, h, m))
    for c in range(1, 7):
        for t in rnd.sample(tickers, 3):
            _pg(pg, "INSERT INTO positions VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (c, t, rnd.choice([50, 100, 300, 500]), (close[t] * Decimal(str(round(rnd.uniform(0.85, 1.05), 3)))).quantize(Decimal("0.01"))))
    dates = [r[0] for r in _pg(pg, "SELECT DISTINCT session_date FROM trading_sessions ORDER BY 1")]
    for n, t in enumerate(tickers, start=1):
        _pg(pg, "INSERT INTO corporate_events VALUES (%s,%s,'dividend',%s,%s,NULL) ON CONFLICT DO NOTHING",
            (n, t, dates[len(dates) // 2 + n], Decimal(str(round(close[t] * Decimal("0.02"), 2)))))
    pg.commit()
    log("PostgreSQL: клиенты фирмы, портфели, корпоративные события (демо-данные)")

    # ---- пакет сделок с браком: сырьё в MinIO, задание и карантин в PostgreSQL ----
    day = _pg(pg, "SELECT max(session_date) FROM trading_sessions")[0][0]
    sid = int(f"{day:%Y%m%d}") + 1_000_000_000          # отдельная демонстрационная сессия
    ses_rows = ch.rows("SELECT count() n FROM ref_sessions FINAL WHERE session_id=%(s)s", {"s": sid})[0]["n"]
    if not ses_rows:
        load_reference(ch, [{"session_id": sid, "session_date": day, "start_at": f"{day}T10:00:00", "end_at": f"{day}T18:50:00",
                             "venue": "MOEX/TQBR (демо-пакет)", "status": "open"}],
                       [{"session_id": sid, "ticker_id": 1, "instrument_id": 1, "ticker": "SBER", "instrument_type": "stock",
                         "nominal_value": "3", "currency": "SUR", "lot_size": 1, "tick_size": "0.01"}])
    base_price = close[1]
    mk = lambda i, minute, price=None, **kw: dict({"source_id": "MOEX-ISS", "event_id": f"pk-{i}", "ticker_id": 1, "session_id": sid,
        "event_time": datetime(day.year, day.month, day.day, 10, 0) + timedelta(minutes=minute),
        "price": price if price is not None else base_price + Decimal(i % 5) / 100, "quantity": 10 + i}, **kw)
    rows = [mk(i, 5 * i) for i in range(1, 21)]
    rows += [mk(21, 30, user_id=777), mk(22, 40, account_id=5), mk(23, 50, ticker_id=99), mk(24, 60, price=Decimal(-5)),
             mk(25, 9 * 60 + 40), mk(1, 5)]                                        # час вне торгов и повтор события
    out = run_batch(pg, ch, s3, "demo-batch-1", "MOEX-ISS", rows)
    log(f"Пакет сделок: принято {out['accepted']}, дублей {out['duplicates']}, в карантин {out['rejected']} "
        f"(сырьё в MinIO, задание и карантин в PostgreSQL)" if not out.get("skipped_batch") else "Пакет сделок уже загружен")

    # ---- журнал рекомендаций ----
    jobs.refresh_recommendations(pg, ch)
    ids = [r[0] for r in _pg(pg, "SELECT rec_id::text FROM recommendations ORDER BY created_at, rec_id")]
    for i, rid in enumerate(ids):
        if _pg(pg, "SELECT count(*) FROM recommendation_status_events WHERE rec_id=%s", (rid,))[0][0] > 1:
            continue
        if i % 5 == 4:
            continue                                   # остаётся черновиком
        if i % 10 == 0:
            advisory.review(pg, rid, "boris", False)
            continue
        advisory.review(pg, rid, "boris", True)
        if i % 3 != 0:
            advisory.publish(pg, rid, "boris")
    log(f"PostgreSQL: журнал рекомендаций ({len(ids)}), статусы: черновик, отклонено, согласовано, опубликовано")

    # ---- ClickHouse: котировки, сигналы, аудит ----
    if with_day:
        trades = ch.rows("SELECT event_time, price FROM market_trades WHERE session_id=20990101 ORDER BY event_time")
        if trades and ch.rows("SELECT count() n FROM market_quotes")[0]["n"] == 0:
            quotes = [["MOEX-ISS", f"q-{i}", 1, 20990101, t["event_time"].replace(tzinfo=None), t["price"] - Decimal("0.01"),
                       t["price"] + Decimal("0.01"), 100 + i, 120 + i] for i, t in enumerate(trades)]
            ch.insert("market_quotes", ["source_id", "event_id", "ticker_id", "session_id", "event_time", "bid", "ask", "bid_qty", "ask_qty"], quotes)
            log(f"ClickHouse: {len(quotes)} котировок bid/ask (смоделированы вокруг цен сделок)")
        if ch.rows("SELECT count() n FROM recommendations")[0]["n"] == 0:
            try:
                rid = rec.draft(ch, "anna", 1, 20990101)
                rec.review(ch, "boris", rid, True)
                rec.publish(ch, "boris", rid)
                log("ClickHouse: рекомендация прежней версии, журнал аудита заполнен")
            except Exception as e:                      # нет достаточного сигнала
                log(f"ClickHouse: прежний журнал рекомендаций пропущен ({e})")
    fill_market_analysis_demo(ch, log)
    return True


def _pattern_shape(kind, rnd, noise_scale=1.0):
    """Возвращает 20-минутный профиль (rel_prices, volumes) для одного из трёх типовых паттернов.

    - 'A': импульсный рост с волной (совместим со старым DEMO-SIM SBER k=7; устойчивое продолжение вверх)
    - 'B': V-образная просадка с отскоком (разнонаправленные продолжения -> ДИ пересекает 0)
    - 'C': ступенчатое снижение с ростом объёма (устойчивое продолжение вниз)
    """
    rels = []
    vols = []
    for i in range(20):
        jitter = 0.0 if i == 0 else rnd.gauss(0.0, 0.00022 * noise_scale)
        v_mult = rnd.uniform(1.0 - 0.06 * noise_scale, 1.0 + 0.06 * noise_scale)
        if kind == "A":
            rel = 0.00024 * i + 0.00155 * math.sin(i * math.pi / 10.0) + jitter
            vol = (80 + ((160 + i) * 7) % 90) * 2.2 * v_mult
        elif kind == "B":
            rel = -0.0095 * math.sin(i * math.pi / 19.0) + 0.0008 * math.sin(i * math.pi / 5.0) + jitter
            spike = 2.3 if 7 <= i <= 12 else 1.0
            vol = (95 + (i * 11) % 45) * spike * v_mult
        else:  # 'C'
            rel = -0.00060 * i - 0.0018 * math.sin(i * math.pi / 10.0) + jitter
            vol = (85 + 9 * i + (i * 5) % 30) * v_mult
        rels.append(rel)
        vols.append(max(20, int(round(vol))))
    return rels, vols


def _continuation_steps(kind, tid, k, rnd):
    """30-минутное продолжение (кумулятивные доходности от close[end]) после 20-мин паттерна."""
    if kind == "A":
        drift = rnd.uniform(0.00048, 0.00085)
    elif kind == "C":
        drift = -rnd.uniform(0.00045, 0.00082)
    else:
        # Паттерн B: половина исторических аналогов уходит вверх, половина — вниз (честный weak-сигнал)
        sign = 1.0 if ((tid + k) % 2 == 0) else -1.0
        drift = sign * rnd.uniform(0.00048, 0.00085)
    cum = 0.0
    out = []
    for j in range(30):
        step = drift + rnd.gauss(0.0, 0.00038)
        cum += step
        out.append(cum)
    return out


def _build_sim_session(tid, k, base):
    """Строит непрерывный 180-минутный ряд (price, volume) для тикера tid и сессии k in 0..7."""
    rnd = random.Random(202600 + tid * 97 + k * 13)
    prices = [0.0] * 180
    volumes = [100] * 180

    cur = base * (1.0 + 0.005 * math.sin(k * 1.1 + tid * 0.7))

    def fill_bridge(start_idx, end_idx):
        nonlocal cur
        for m in range(start_idx, end_idx):
            pull = (base - cur) / base * 0.03
            cur = max(base * 0.85, cur * (1.0 + pull + rnd.gauss(0.0, 0.00045)))
            prices[m] = cur
            volumes[m] = max(30, int(85 + (m * 13 + tid * 17 + k * 11) % 75))

    def place_pattern(start_idx, kind, with_future=True, noise_scale=1.0):
        nonlocal cur
        anchor = prices[start_idx - 1] if start_idx > 0 else cur
        rels, vols = _pattern_shape(kind, rnd, noise_scale=noise_scale)
        for i in range(20):
            prices[start_idx + i] = max(base * 0.80, anchor * (1.0 + rels[i]))
            volumes[start_idx + i] = vols[i]
        cur = prices[start_idx + 19]
        if with_future:
            cont = _continuation_steps(kind, tid, k, rnd)
            end_anchor = cur
            for j in range(30):
                prices[start_idx + 20 + j] = max(base * 0.80, end_anchor * (1.0 + cont[j]))
                volumes[start_idx + 20 + j] = max(30, int(110 + (j * 9 + tid * 7 + k * 5) % 80))
            cur = prices[start_idx + 49]

    if k < 7:
        # В исторических сессиях k=0..6 размещаем все 3 паттерна (A, B, C) с 30-мин продолжением
        shift = (k * 3 + tid * 5) % 9
        start_a = 10 + shift              # 10..18, с продолжением до 59..67
        start_b = 70 + (shift % 7)        # 70..76, с продолжением до 119..125
        start_c = 128 + (shift % 3)       # 128..130, с продолжением до 177..179
        b_noise = 0.35 + 0.28 * (k // 2)  # пары (0,1), (2,3), (4,5) дают точный баланс +1/-1

        fill_bridge(0, start_a)
        place_pattern(start_a, "A", with_future=True, noise_scale=1.0)
        fill_bridge(start_a + 50, start_b)
        place_pattern(start_b, "B", with_future=True, noise_scale=b_noise)
        fill_bridge(start_b + 50, start_c)
        place_pattern(start_c, "C", with_future=True, noise_scale=1.0)
        fill_bridge(start_c + 50, 180)
    else:
        # В последней сессии k=7 (открывается в UI по умолчанию на 12:59):
        # SBER (1), ROSN (4) -> паттерн A (reliable UP);
        # GAZP (2) -> паттерн C (reliable DOWN);
        # LKOH (3), GMKN (5) -> паттерн B (weak, ДИ пересекает 0).
        # Кроме того, в середине сессии (72..91) встроен паттерн B для проверки weak на SBER.
        final_map = {1: "A", 2: "C", 3: "B", 4: "A", 5: "B"}
        final_kind = final_map.get(tid, ("A", "C", "B")[(tid - 1) % 3])
        mid_kind = "B" if final_kind != "B" else "A"

        fill_bridge(0, 72)
        place_pattern(72, mid_kind, with_future=True, noise_scale=0.85)
        fill_bridge(122, 160)
        place_pattern(160, final_kind, with_future=False, noise_scale=0.30)

    return prices, volumes


def _load_ticker_meta(ch):
    meta = {}
    for r in ch.rows("""
        SELECT ticker_id, any(instrument_id) AS instrument_id, any(ticker) AS ticker,
               any(nominal_value) AS nominal_value, any(currency) AS currency,
               any(lot_size) AS lot_size, any(tick_size) AS tick_size
        FROM ref_session_instruments FINAL
        GROUP BY ticker_id
    """):
        cur = r["currency"]
        if isinstance(cur, bytes):
            cur = cur.decode("utf-8", "ignore")
        meta[int(r["ticker_id"])] = {
            "instrument_id": int(r["instrument_id"]),
            "ticker": str(r["ticker"]).strip(),
            "nominal_value": str(r["nominal_value"]),
            "currency": str(cur).strip() or "SUR",
            "lot_size": int(r["lot_size"]),
            "tick_size": str(r["tick_size"]),
        }
    return meta


def fill_market_analysis_demo(ch, log):
    """Непрерывные минутные серии DEMO-SIM для всех бумаг из daily_bars (идемпотентно по тикерам)."""
    daily_rows = ch.rows("""
        SELECT ticker_id, max(trade_date) AS day, argMax(close, trade_date) AS price
        FROM daily_bars FINAL
        GROUP BY ticker_id
        ORDER BY ticker_id
    """)
    if not daily_rows:
        return
    existing = {int(r["ticker_id"]) for r in ch.rows(
        "SELECT DISTINCT ticker_id FROM market_trades WHERE source_id='DEMO-SIM'"
    )}
    missing = [r for r in daily_rows if int(r["ticker_id"]) not in existing]
    if not missing:
        return

    last_day = max(r["day"] for r in daily_rows)
    meta = _load_ticker_meta(ch)
    columns = ["source_id", "event_id", "ticker_id", "session_id", "event_time", "price", "quantity"]
    total = 0
    added_names = []

    for r in missing:
        tid = int(r["ticker_id"])
        added_names.append(meta.get(tid, {}).get("ticker") or _FALLBACK_TICKERS.get(tid, f"T{tid}"))

    for k in range(8):
        day = last_day - timedelta(days=8 - k)
        sid = 290000000000 + int(f"{day:%Y%m%d}")
        instruments = []
        rows = []
        for r in missing:
            tid = int(r["ticker_id"])
            base = float(r["price"])
            info = meta.get(tid, {})
            ticker_name = info.get("ticker") or _FALLBACK_TICKERS.get(tid, f"T{tid}")
            instruments.append({
                "session_id": sid,
                "ticker_id": tid,
                "instrument_id": info.get("instrument_id", tid),
                "ticker": ticker_name,
                "instrument_type": "stock",
                "nominal_value": info.get("nominal_value", "1"),
                "currency": info.get("currency", "SUR"),
                "lot_size": info.get("lot_size", 1),
                "tick_size": info.get("tick_size", "0.01"),
            })
            prices, volumes = _build_sim_session(tid, k, base)
            for minute in range(180):
                price = prices[minute]
                vol = volumes[minute]
                half_spread = max(0.01, round(price * 0.0002, 2))
                for part, second in enumerate((5, 35)):
                    quantity = vol if part == 0 else max(1, vol // 2)
                    # Сохраняем крупные сделки SBER на k=7 для вкладки «Эффект бабочки»
                    if tid == 1 and k == 7 and minute in (20, 30, 40) and part == 0:
                        quantity = 15000 + minute * 10
                    raw_p = price - half_spread if part == 0 else price + half_spread
                    trade_price = Decimal(str(round(max(0.01, raw_p), 2)))
                    rows.append([
                        "DEMO-SIM",
                        f"sim-{sid}-{tid}-{minute}-{part}",
                        tid,
                        sid,
                        datetime(day.year, day.month, day.day, 10, 0) + timedelta(minutes=minute, seconds=second),
                        trade_price,
                        quantity,
                    ])
        load_reference(
            ch,
            [{
                "session_id": sid,
                "session_date": day,
                "start_at": f"{day}T10:00:00",
                "end_at": f"{day}T13:00:00",
                "venue": "DEMO-SIM (минутная история)",
                "status": "closed",
            }],
            instruments,
        )
        ch.insert("market_trades", columns, rows)
        analytics.build_ohlcv(ch, sid)
        total += len(rows)

    log(f"ClickHouse: 8 минутных сессий, {len(missing)} бумаг ({', '.join(added_names)}), "
        f"{total} сделок DEMO-SIM для поиска двойников и VWAP (смоделировано)")
