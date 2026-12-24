"""Детерминированный генератор реалистичного лога биржевых сделок по контракту POST /api/ingest.

Генерирует чистые и «грязные» пакеты для сессии-песочницы 20990103 (SBER, ticker_id=1,
source_id="MOEX-ISS", торговое окно 2026-10-29T10:00:00..18:50:00):
- случайное блуждание цены внутри дня с реалистичным микроспредом;
- U-кривая объёма (повышенная активность на открытии и закрытии);
- редкие крупные сделки (~0.8%) для осмысленного расчёта butterfly_effect (VWAP);
- контролируемые доли duplicates (внутрипакетные и межпакетные) и rejects всех 6 типов.
"""
import json
import math
import random
import threading
from datetime import datetime, timedelta
from pathlib import Path

SANDBOX_SESSION_ID = 20990103
SANDBOX_TICKER_ID = 1
SANDBOX_SOURCE_ID = "MOEX-ISS"
SANDBOX_DAY = "2026-10-29"
SESSION_START = datetime(2026, 10, 29, 10, 0, 0)
TRADING_MINUTES = 530  # 10:00 .. 18:49 (включительно 530 непрерывных минутных свечей)

REJECT_KINDS = (
    "forbidden_field",
    "outside_session_hours",
    "bad_price",
    "bad_quantity",
    "ticker_not_admitted_to_session",
    "foreign_source",
)


def _build_intraday_curve(seed=20261029, base_price=298.50):
    """Строит реалистичную 530-минутную кривую базовых цен (случайное блуждание + тренд/волны)."""
    rng = random.Random(seed)
    prices = []
    p = float(base_price)
    for m in range(TRADING_MINUTES):
        # Лёгкая внутридневная волна + случайное блуждание с возвратом к среднему
        mean_revert = (base_price - p) / base_price * 0.015
        wave = 0.00025 * math.sin(m * math.pi / 45.0)
        shock = rng.gauss(0.0, 0.00065)
        p = max(base_price * 0.85, min(base_price * 1.15, p * (1.0 + mean_revert + wave + shock)))
        prices.append(p)
    return prices


def _u_curve_multiplier(minute_idx):
    """Внутридневная U-кривая ликвидности: выше в начале (10:00) и конце (18:50), ниже в середине."""
    x = (minute_idx / max(1, TRADING_MINUTES - 1)) * 2.0 - 1.0  # [-1.0, +1.0]
    return 0.65 + 1.35 * (x * x)


class TradeLogGenerator:
    """Потокобезопасный детерминированный генератор пакетов сделок для POST /api/ingest."""

    def __init__(self, seed=2026, prefix="lt", base_price=298.50):
        self.seed = int(seed)
        self.prefix = str(prefix)
        self.base_price = float(base_price)
        self._curve = _build_intraday_curve(seed=self.seed ^ 0x5A5A, base_price=self.base_price)
        self._lock = threading.Lock()
        self._seq = 0
        self._batch_no = 0
        self._recent_valid_ids = []  # пул ранее выданных event_id для межпакетных дублей

    def _next_ticket(self, count):
        """Атомарно резервирует диапазон порядковых номеров и номер пакета."""
        with self._lock:
            start_seq = self._seq
            self._seq += count
            batch_no = self._batch_no
            self._batch_no += 1
            prior_ids = list(self._recent_valid_ids)
        return start_seq, batch_no, prior_ids

    def _remember_ids(self, new_ids):
        if not new_ids:
            return
        with self._lock:
            self._recent_valid_ids.extend(new_ids[-64:])
            if len(self._recent_valid_ids) > 512:
                self._recent_valid_ids = self._recent_valid_ids[-512:]

    def _make_valid_trade(self, seq, rng, time_mode="spread", chrono_step_sec=5):
        if time_mode == "chronological":
            total_sec = (seq * chrono_step_sec) % (TRADING_MINUTES * 60)
            minute_idx = total_sec // 60
            sec = total_sec % 60
        else:
            # Режим spread: равномерно покрывает все 530 непрерывных минут 10:00..18:49
            minute_idx = seq % TRADING_MINUTES
            sec = ((seq // TRADING_MINUTES) * 7 + (minute_idx % 5)) % 60

        ts = SESSION_START + timedelta(minutes=minute_idx, seconds=sec)
        mid = self._curve[minute_idx]
        spread = mid * rng.uniform(-0.0005, 0.0005)
        price = round(max(1.0, mid + spread), 2)

        u_mult = _u_curve_multiplier(minute_idx)
        base_qty = int(round(rng.lognormvariate(2.6, 0.75) * u_mult))
        # ~0.8% крупных институциональных сделок для показательного эффекта бабочки (VWAP)
        if seq % 125 == 17:
            qty = int(round(rng.uniform(2500, 12000)))
        else:
            qty = max(1, min(1500, base_qty))

        return {
            "source_id": SANDBOX_SOURCE_ID,
            "event_id": f"{self.prefix}-{seq:08d}",
            "ticker_id": SANDBOX_TICKER_ID,
            "session_id": SANDBOX_SESSION_ID,
            "event_time": ts.strftime("%Y-%m-%dT%H:%M:%S"),
            "price": f"{price:.2f}",
            "quantity": qty,
        }

    def _make_reject_trade(self, base_trade, reject_idx):
        rec = dict(base_trade)
        kind = REJECT_KINDS[reject_idx % len(REJECT_KINDS)]
        if kind == "forbidden_field":
            field = ("user_id", "account_id", "broker_id")[reject_idx % 3]
            rec[field] = 1000 + reject_idx
        elif kind == "outside_session_hours":
            rec["event_time"] = (
                f"{SANDBOX_DAY}T09:59:59" if reject_idx % 2 == 0 else f"{SANDBOX_DAY}T18:50:01"
            )
        elif kind == "bad_price":
            rec["price"] = ("-5.00", "0", "298.123456789")[reject_idx % 3]
        elif kind == "bad_quantity":
            rec["quantity"] = 0 if reject_idx % 2 == 0 else 2.5
        elif kind == "ticker_not_admitted_to_session":
            rec["ticker_id"] = 99
        elif kind == "foreign_source":
            rec["source_id"] = "OTHER"
        return rec, kind

    def next_batch(self, size=500, dup_ratio=0.0, reject_ratio=0.0, time_mode="spread"):
        """Формирует пакет из size записей с заданными долями дублей и брака."""
        size = int(size)
        if size < 1 or size > 5000:
            raise ValueError("Размер пакета должен быть от 1 до 5000")
        n_dup = int(round(size * float(dup_ratio)))
        n_rej = int(round(size * float(reject_ratio)))
        if n_dup + n_rej > size:
            n_rej = max(0, size - n_dup)
        n_valid = size - n_dup - n_rej

        start_seq, batch_no, prior_ids = self._next_ticket(size)
        rng = random.Random(self.seed + batch_no * 1009 + start_seq)

        rows = []
        valid_ids = []

        # 1. Валидные сделки
        for i in range(n_valid):
            rec = self._make_valid_trade(start_seq + i, rng, time_mode=time_mode)
            rows.append(rec)
            valid_ids.append(rec["event_id"])

        # 2. Дубликаты (половина межпакетных — бьют в CH _existing_ids, половина внутрипакетных)
        for j in range(n_dup):
            rec = self._make_valid_trade(start_seq + n_valid + j, rng, time_mode=time_mode)
            if prior_ids and (j % 2 == 0 or not valid_ids):
                rec["event_id"] = prior_ids[j % len(prior_ids)]
            elif valid_ids:
                rec["event_id"] = valid_ids[j % len(valid_ids)]
            rows.append(rec)

        # 3. Отбраковываемые сделки всех 6 правил
        for k in range(n_rej):
            base = self._make_valid_trade(start_seq + n_valid + n_dup + k, rng, time_mode=time_mode)
            bad, _ = self._make_reject_trade(base, batch_no * 17 + k)
            rows.append(bad)

        # Перемешиваем порядок внутри пакета (сохраняя хотя бы один валидный до внутрипакетных дублей)
        if n_dup > 0 or n_rej > 0:
            rng.shuffle(rows)

        self._remember_ids(valid_ids)
        return rows


def write_sample_jsonl(path, count=200, dup_ratio=0.10, reject_ratio=0.05, seed=2026):
    """Записывает демонстрационный JSONL-файл сгенерированного лога сделок."""
    gen = TradeLogGenerator(seed=seed, prefix="sample")
    rows = gen.next_batch(size=count, dup_ratio=dup_ratio, reject_ratio=reject_ratio, time_mode="chronological")
    # Сортируем по event_time, чтобы пример читался как естественный поток биржи
    rows.sort(key=lambda r: (str(r.get("event_time", "")), str(r.get("event_id", ""))))
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    text = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n"
    out.write_text(text, encoding="utf-8")
    return len(rows)


if __name__ == "__main__":
    sample_path = Path(__file__).resolve().parent / "sample_trades.jsonl"
    n = write_sample_jsonl(sample_path, count=200)
    print(f"Wrote {n} sample trade rows to {sample_path}")
