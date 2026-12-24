"""Живой фоновый раннер нагрузочного тестирования (5 сценариев × baseline/optimized/compare).

Выполняет реальные HTTP-запросы к http://127.0.0.1:<SERVICE_PORT> с параметром
?engine=baseline или ?engine=optimized, собирает метрики RPS/latency/PG/ClickHouse
и очищает только песочницу (session_id=20990103, sandbox-*), не затрагивая DEMO-SIM.
"""
import http.client
import json
import math
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode, urlparse

try:
    import urllib3
except Exception:  # pragma: no cover - fallback на stdlib http.client
    urllib3 = None

from minio.deleteobjects import DeleteObject

from analytics_firm import analytics, jobs
from analytics_firm.db import Db
from loadtest import generator, metrics
from service import sandbox

ROOT = Path(__file__).resolve().parent.parent
WEB_RUNS_PATH = ROOT / "loadtest" / "web_runs.json"
SANDBOX_SID = generator.SANDBOX_SESSION_ID
RAW_BUCKET = metrics.RAW_BUCKET

SCENARIO_IDS = (
    "ingest_volume",
    "analytics_summary",
    "twins_storm",
    "mixed_realtime",
    "concurrency_stress",
)

SCENARIOS_META = [
    {
        "id": "ingest_volume",
        "title": "Поток сделок с биржи",
        "short_title": "Поток сделок",
        "category": "OLTP Write",
        "description": (
            "Последовательные пакеты биржевых сделок (85% валидные, 10% дубли, 5% брак всех 6 типов) "
            "через POST /api/ingest?candles=1 с онлайн-пересчётом минутных свечей."
        ),
        "endpoints": ["POST /api/ingest?candles=1"],
        "bottleneck": "2× counts() + 2× MinIO list_objects(), двойной classify_rows, N+1 INSERT в PG quarantine, полный пересчёт свечей сессии",
    },
    {
        "id": "analytics_summary",
        "title": "Аналитика и сводки (OLAP)",
        "short_title": "Аналитика OLAP",
        "category": "OLAP Read",
        "description": (
            "Предзаливка 12 000 / 30 000 сделок в песочницу 20990103, затем конкурентные запросы "
            "(4 потока) к Эффекту бабочки (VWAP), списку сессий и сводке таблиц."
        ),
        "endpoints": [
            "GET /api/market/butterfly",
            "GET /api/market/sessions",
            "GET /api/tables",
        ],
        "bottleneck": "Выгрузка десятков тысяч сделок в Python для VWAP, full-scan market_trades в sessions, 27 отдельных SQL round-trips в /api/tables",
    },
    {
        "id": "twins_storm",
        "title": "Шквал запросов к «Двойникам»",
        "short_title": "Двойники (Шквал)",
        "category": "OLAP Compute",
        "description": (
            "Конкурентный шквал (6 потоков) уникальных запросов GET /api/market/twins по разным бумагам "
            "(SBER, GAZP, LKOH, ROSN, GMKN), разным минутам end и режимам twins/self/all с ДИ 95%."
        ),
        "endpoints": ["GET /api/market/twins"],
        "bottleneck": "Повторный SELECT * FROM agg_ohlcv_1m FINAL и пересчёт _features() (median/log1p) по всем окнам на каждый запрос",
    },
    {
        "id": "mixed_realtime",
        "title": "Смешанная нагрузка (OLTP + OLAP)",
        "short_title": "Смешанная OLTP+OLAP",
        "category": "Mixed Realtime",
        "description": (
            "Имитация биржи в реальном времени на базе 12 000 / 30 000 сделок: параллельно "
            "3 писателя POST /api/ingest (по 200 сделок) и 3 читателя (butterfly, twins, sessions)."
        ),
        "endpoints": [
            "POST /api/ingest",
            "GET /api/market/butterfly",
            "GET /api/market/twins",
            "GET /api/market/sessions",
        ],
        "bottleneck": "Конкуренция за соединения PG/CH, CPU GIL при вычислении двойников/VWAP и коллизии batch_id между писателями",
    },
    {
        "id": "concurrency_stress",
        "title": "Стресс конкурентности (Step-Up)",
        "short_title": "Стресс c=1..16",
        "category": "Concurrency",
        "description": (
            "Ступенчатый рост числа параллельных клиентов c = 1, 4, 8, 16 на POST /api/ingest "
            "(пакеты по 150 сделок, 5% дубли, 5% брак): замер RPS(c), p50/p95/p99, пика соединений PG и коллизий."
        ),
        "endpoints": ["POST /api/ingest"],
        "bottleneck": "Коллизии batch_id по миллисекундам (skipped_batch), рост соединений PG без пула, пересоздание клиентов CH/MinIO",
    },
]

SCENARIOS_BY_ID = {s["id"]: s for s in SCENARIOS_META}

PRESETS = {
    "quick": {
        "id": "quick",
        "title": "Быстрая демонстрация",
        "approx_sec": 35,
        "description": "~25–45 с на движок (идеально для живой демонстрации на защите)",
        "params": {
            "ingest_volume": {"batches": 15, "batch_size": 300, "dup_ratio": 0.10, "reject_ratio": 0.05},
            "analytics_summary": {"preload_trades": 12000, "threads": 4, "requests": 48},
            "twins_storm": {"threads": 6, "requests": 24},
            "mixed_realtime": {"preload_trades": 12000, "duration_s": 8.0, "writers": 3, "readers": 3, "batch_size": 200},
            "concurrency_stress": {"levels": [1, 4, 8, 16], "step_duration_s": 4.0, "batch_size": 150, "seed_trades": 1500},
        },
    },
    "full": {
        "id": "full",
        "title": "Полный прогон",
        "approx_sec": 115,
        "description": "~1.5–2.5 мин на движок (увеличенные объёмы данных и длительность)",
        "params": {
            "ingest_volume": {"batches": 30, "batch_size": 500, "dup_ratio": 0.10, "reject_ratio": 0.05},
            "analytics_summary": {"preload_trades": 30000, "threads": 4, "requests": 96},
            "twins_storm": {"threads": 6, "requests": 48},
            "mixed_realtime": {"preload_trades": 30000, "duration_s": 15.0, "writers": 3, "readers": 3, "batch_size": 200},
            "concurrency_stress": {"levels": [1, 4, 8, 16], "step_duration_s": 8.0, "batch_size": 150, "seed_trades": 3000},
        },
    },
}

_FALLBACK_OPTIMIZATIONS = [
    {
        "id": "connection_pools",
        "title": "Пулы соединений PG / CH / MinIO + HTTP/1.1 Keep-Alive",
        "target_scenarios": ["ingest_volume", "analytics_summary", "mixed_realtime", "concurrency_stress"],
        "before": "Новый TCP-коннект PG/CH/MinIO и CREATE DATABASE IF NOT EXISTS на каждый HTTP-запрос.",
        "after": "ThreadedConnectionPool(2..10) для PostgreSQL, thread-local ClickHouse-клиент без лишнего DDL, общий MinIO-клиент и HTTP/1.1 keep-alive.",
        "files": ["analytics_firm/optimized.py", "service/app.py"],
        "expected_impact": "Ограничение пика соединений PG ≤ 10 и устранение накладных расходов на handshake.",
    },
    {
        "id": "hot_path_counts",
        "title": "Устранение 2× counts() и 2× list_objects() на горячем пути ingest",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": "Каждый POST /api/ingest дважды опрашивал счётчики 6 таблиц CH/PG и дважды делал листинг бакета MinIO.",
        "after": "Убраны лишние подсчёты и листинги S3 с горячего пути; в режиме compact=1 не сериализуются тысячи текстовых строк вердикта.",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Сокращение числа запросов к CH/PG/MinIO в 2–3 раза на каждый пакет сделок.",
    },
    {
        "id": "single_pass_prefix_dedup",
        "title": "Однопроходная валидация + префиксная дедупликация по ключу CH",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": "Двойной прогон classify_rows и дедупликация по market_trades без фильтра по префиксу первичного ключа.",
        "after": "Однократный classify_rows + запрос дедупликации по (session_id, ticker_id, event_time BETWEEN, source_id, event_id IN).",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Использование первичного индекса ClickHouse вместо полного скана партиций.",
    },
    {
        "id": "pg_batch_quarantine_uuid",
        "title": "Батч-вставка карантина (execute_values) + UUID batch_id",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": "N+1 INSERT в PostgreSQL quarantine по одной строке и batch_id по миллисекундам (коллизии skipped_batch).",
        "after": "Один батч-запрос psycopg2.extras.execute_values без лишнего readback + уникальный sandbox-<uuid>.",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "0 коллизий skipped_batch при c=16 и кратное ускорение грязных пакетов.",
    },
    {
        "id": "incremental_candles_ref_cache",
        "title": "Инкрементальный пересчёт свечей + TTL-кэш справочников",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "analytics_summary"],
        "before": "Полный пересчёт всех свечей agg_ohlcv_1m сессии при ?candles=1 и повторное чтение ref_sessions FINAL.",
        "after": "Пересчёт только затронутых минут батча (toStartOfMinute IN) + TTL-кэш справочников с инвалидацией при reset/set_status.",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Устранение линейного роста задержки ?candles=1 при увеличении объёма сессии.",
    },
    {
        "id": "mv_session_trade_counts",
        "title": "ClickHouse Materialized View mv_session_trade_counts",
        "target_scenarios": ["analytics_summary", "mixed_realtime"],
        "before": "GET /api/market/sessions выполнял полный GROUP BY по всей таблице market_trades.",
        "after": "SummingMergeTree + Materialized View mv_session_trade_counts для мгновенного получения числа сделок по сессиям.",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Чтение десятков агрегированных строк вместо скана всей market_trades.",
    },
    {
        "id": "butterfly_sql_pushdown",
        "title": "SQL Push-Down расчёта VWAP («Эффект бабочки») в ClickHouse",
        "target_scenarios": ["analytics_summary", "mixed_realtime"],
        "before": "Выгрузка всех сделок сессии (12k–100k строк) с row_number() в Python для суммирования Decimal.",
        "after": "Агрегация total/top_n целиком в ClickHouse с передачей в Python только 6 чисел и до 30 строк top_trades (точность 1-в-1).",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ускорение /api/market/butterfly в 5–20 раз с нулевой потерей точности.",
    },
    {
        "id": "twins_index_and_tables_union",
        "title": "Индекс окон + Lower-Bound Pruning для «Двойников» и быстрый /api/tables",
        "target_scenarios": ["twins_storm", "analytics_summary", "mixed_realtime"],
        "before": "Полное чтение agg_ohlcv_1m FINAL и пересчёт признаков на каждый запрос twins; 27 запросов в /api/tables.",
        "after": "Кэшированный по watermark индекс нормированных окон с точным отсечением по нижней границе price_rmse + 1 запрос system.parts / UNION ALL в /api/tables.",
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ускорение уникальных cold-запросов /api/market/twins в 10–30 раз и быстрый /api/tables.",
    },
]


# ---------- глобальное состояние и хуки подключения ----------

_state_lock = threading.RLock()
_jobs = {}
_active_job_id = None
_last_baseline = None
_last_optimized = None
_state_loaded = False

_hooks = {
    "base_url": None,
    "pg_conn": None,
    "ch_conn": None,
    "s3_conn": None,
}


def configure(base_url=None, pg_conn=None, ch_conn=None, s3_conn=None):
    """Регистрирует фабрики подключений и URL из service/app.py (для Windows и Proxmox)."""
    if base_url is not None:
        _hooks["base_url"] = base_url.rstrip("/")
    if pg_conn is not None:
        _hooks["pg_conn"] = pg_conn
    if ch_conn is not None:
        _hooks["ch_conn"] = ch_conn
    if s3_conn is not None:
        _hooks["s3_conn"] = s3_conn


def _get_base_url():
    if _hooks["base_url"]:
        return _hooks["base_url"]
    port = int(os.getenv("SERVICE_PORT", "8765"))
    return f"http://127.0.0.1:{port}"


def _get_ch_db():
    if _hooks["ch_conn"]:
        return _hooks["ch_conn"]()
    return Db(
        host=os.getenv("CH_HOST", "127.0.0.1"),
        port=int(os.getenv("CH_PORT", "8123")),
        database=os.getenv("CH_SERVICE_DB", "service"),
    )


def _get_ch_client(ch_db):
    return ch_db.client if hasattr(ch_db, "client") else ch_db


def _get_pg_conn():
    if _hooks["pg_conn"]:
        return _hooks["pg_conn"]()
    return metrics.connect_pg()


def _get_s3():
    if _hooks["s3_conn"]:
        return _hooks["s3_conn"]()
    return jobs.connect_s3()


def _get_optimized_module():
    try:
        from analytics_firm import optimized
        return optimized
    except Exception:
        return None


def _invalidate_optimized_caches():
    opt = _get_optimized_module()
    if opt is not None and hasattr(opt, "invalidate_caches"):
        try:
            opt.invalidate_caches()
        except Exception:
            pass


def _ensure_optimized_schema(ch_db):
    opt = _get_optimized_module()
    if opt is not None and hasattr(opt, "init_schema_optimizations"):
        try:
            opt.init_schema_optimizations(ch_db)
        except Exception:
            pass


# ---------- персистентность web_runs.json ----------

def _load_persisted_runs():
    global _last_baseline, _last_optimized, _state_loaded
    with _state_lock:
        if _state_loaded:
            return
        _state_loaded = True
        if not WEB_RUNS_PATH.exists():
            return
        try:
            data = json.loads(WEB_RUNS_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                if isinstance(data.get("last_baseline"), dict):
                    _last_baseline = data["last_baseline"]
                if isinstance(data.get("last_optimized"), dict):
                    _last_optimized = data["last_optimized"]
        except Exception:
            pass


def _save_persisted_runs():
    try:
        WEB_RUNS_PATH.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "last_baseline": _last_baseline,
            "last_optimized": _last_optimized,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        tmp = WEB_RUNS_PATH.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        os.replace(tmp, WEB_RUNS_PATH)
    except Exception:
        pass


# ---------- HTTP-клиент (urllib3 + fallback на http.client) ----------

class _HttpClient:
    """Потокобезопасный HTTP/1.1 клиент с keep-alive (urllib3 или stdlib http.client)."""

    def __init__(self, base_url, maxsize=32, read_timeout=60.0):
        self.base_url = base_url.rstrip("/")
        self.read_timeout = float(read_timeout)
        parsed = urlparse(self.base_url)
        self._host = parsed.hostname or "127.0.0.1"
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._tls = threading.local()
        self._pool = None
        if urllib3 is not None:
            self._pool = urllib3.PoolManager(
                num_pools=4,
                maxsize=max(16, int(maxsize)),
                retries=False,
                timeout=urllib3.Timeout(connect=10.0, read=self.read_timeout),
            )

    def _get_stdlib_conn(self):
        conn = getattr(self._tls, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self._host, self._port, timeout=self.read_timeout)
            self._tls.conn = conn
        return conn

    def _reset_stdlib_conn(self):
        conn = getattr(self._tls, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._tls.conn = None

    def request(self, method, path, body=None, headers=None):
        hdrs = dict(headers or {})
        if self._pool is not None:
            resp = self._pool.request(method, f"{self.base_url}{path}", body=body, headers=hdrs)
            return resp.status, resp.data

        # Fallback на stdlib http.client (1 повтор при сброшенном keep-alive сокете)
        for attempt in range(2):
            conn = self._get_stdlib_conn()
            try:
                conn.request(method, path, body=body, headers=hdrs)
                resp = conn.getresponse()
                data = resp.read()
                status = resp.status
                if resp.will_close:
                    self._reset_stdlib_conn()
                return status, data
            except (http.client.HTTPException, OSError):
                self._reset_stdlib_conn()
                if attempt == 1:
                    raise

    def close(self):
        if self._pool is not None:
            try:
                self._pool.clear()
            except Exception:
                pass
        self._reset_stdlib_conn()


def _post_ingest(client, rows, query=""):
    path = "/api/ingest" + (f"?{query}" if query else "")
    body = json.dumps(rows, ensure_ascii=False).encode("utf-8")
    t0 = time.perf_counter()
    try:
        status, raw = client.request(
            "POST",
            path,
            body=body,
            headers={"Content-Type": "application/json"},
        )
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if status != 200:
            err_txt = raw.decode("utf-8", "replace")[:200]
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
        data = json.loads(raw.decode("utf-8"))
        br = data.get("batch_result")
        if isinstance(br, dict):
            skipped = bool(br.get("skipped_batch", False))
            acc = int(br.get("accepted", 0))
            dup = int(br.get("duplicates", 0))
            rej = int(br.get("rejected", 0))
        else:
            sm = data.get("summary") or {}
            skipped = False
            acc = int(sm.get("accepted", 0))
            dup = int(sm.get("duplicate", 0))
            rej = int(sm.get("rejected", 0))
        return {
            "ok": True,
            "status": status,
            "latency_ms": dt_ms,
            "trades": len(rows),
            "accepted": acc,
            "duplicates": dup,
            "rejected": rej,
            "skipped_batch": skipped,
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


def _get_json(client, path):
    t0 = time.perf_counter()
    try:
        status, raw = client.request("GET", path)
        dt_ms = (time.perf_counter() - t0) * 1000.0
        if status != 200:
            err_txt = raw.decode("utf-8", "replace")[:200]
            return {
                "ok": False,
                "status": status,
                "latency_ms": dt_ms,
                "error": f"HTTP {status}: {err_txt}",
            }
        return {
            "ok": True,
            "status": status,
            "latency_ms": dt_ms,
            "error": None,
        }
    except Exception as e:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        return {
            "ok": False,
            "status": 0,
            "latency_ms": dt_ms,
            "error": f"{type(e).__name__}: {str(e)[:160]}",
        }


# ---------- фоновый пробоотборник PG (совместим с TCP и unix-socket pgserver) ----------

class _PgSampler:
    """Сэмплирует pg_stat_activity каждые interval секунд через фабрику подключений сервиса."""

    def __init__(self, interval=0.2):
        self.interval = float(interval)
        self._stop = threading.Event()
        self._thread = None
        self.samples = []

    def _poll_once(self, conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*) AS total,
                       count(*) FILTER (WHERE state = 'active') AS active,
                       count(*) FILTER (WHERE state = 'idle in transaction') AS idle_in_tx,
                       count(*) FILTER (WHERE wait_event IS NOT NULL AND state = 'active') AS waiting
                FROM pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid()
                """
            )
            r = cur.fetchone()
            self.samples.append({
                "total": int(r[0]),
                "active": int(r[1]),
                "idle_in_tx": int(r[2]),
                "waiting": int(r[3]),
            })

    def _run(self):
        conn = None
        try:
            conn = _get_pg_conn()
            conn.autocommit = True
            while not self._stop.is_set():
                try:
                    self._poll_once(conn)
                except Exception:
                    pass
                self._stop.wait(self.interval)
        except Exception:
            pass
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def __enter__(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def peak_total(self):
        if not self.samples:
            return 0
        return max(s["total"] for s in self.samples)

    def summary(self):
        if not self.samples:
            return {"samples": 0, "peak_total": 0, "peak_active": 0, "avg_total": 0.0}
        return {
            "samples": len(self.samples),
            "peak_total": max(s["total"] for s in self.samples),
            "peak_active": max(s["active"] for s in self.samples),
            "avg_total": round(sum(s["total"] for s in self.samples) / len(self.samples), 2),
        }


# ---------- очистка песочницы и одинаковая предзаливка ----------

def clear_sandbox():
    """Очищает ТОЛЬКО данные песочницы (20990103 и sandbox-*) в CH, PG и MinIO; DEMO-SIM не трогает."""
    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)

    # 1. ClickHouse
    ch.command(
        "ALTER TABLE market_trades DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
        parameters={"s": SANDBOX_SID},
    )
    ch.command(
        "ALTER TABLE agg_ohlcv_1m DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
        parameters={"s": SANDBOX_SID},
    )
    ch.command("ALTER TABLE ingest_batches DELETE WHERE batch_id LIKE 'sandbox-%' SETTINGS mutations_sync = 1")
    ch.command("ALTER TABLE ingest_rejects DELETE WHERE batch_id LIKE 'sandbox-%' SETTINGS mutations_sync = 1")

    # Если создана оптимизированная таблица MV — очищаем её по session_id песочницы
    opt = _get_optimized_module()
    if opt is not None and hasattr(opt, "reset_sandbox_optimized"):
        try:
            opt.reset_sandbox_optimized(ch_db)
        except Exception:
            pass
    try:
        ch.command(
            "ALTER TABLE agg_session_trade_counts DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
            parameters={"s": SANDBOX_SID},
        )
    except Exception:
        pass

    for tbl in ("market_trades", "agg_ohlcv_1m", "ingest_batches", "ingest_rejects", "agg_session_trade_counts"):
        try:
            ch.command(f"OPTIMIZE TABLE {tbl} FINAL")
        except Exception:
            pass

    # 2. PostgreSQL
    pg = _get_pg_conn()
    try:
        with pg.cursor() as cur:
            cur.execute("DELETE FROM quarantine WHERE batch_id LIKE 'sandbox-%'")
            cur.execute("DELETE FROM ingest_jobs WHERE batch_id LIKE 'sandbox-%'")
        pg.commit()
    finally:
        pg.close()

    # 3. MinIO
    s3 = _get_s3()
    deleted_s3 = 0
    if s3.bucket_exists(RAW_BUCKET):
        keys = [o.object_name for o in s3.list_objects(RAW_BUCKET, prefix="sandbox-", recursive=True)]
        for i in range(0, len(keys), 500):
            chunk = [DeleteObject(k) for k in keys[i:i + 500]]
            errs = list(s3.remove_objects(RAW_BUCKET, chunk))
            deleted_s3 += len(chunk) - len(errs)

    # 4. Открываем сессию песочницы и сбрасываем кэши оптимизированного движка
    sandbox.set_session(ch_db, "open")
    _invalidate_optimized_caches()

    # Короткая сводка
    ch_counts = {}
    try:
        ch_counts = metrics.ch_table_telemetry(ch)["counts"]
    except Exception:
        pass
    pg_counts = {}
    pg2 = _get_pg_conn()
    try:
        with pg2.cursor() as cur:
            cur.execute("SELECT count(*) FROM ingest_jobs WHERE batch_id LIKE 'sandbox-%'")
            ij_sb = int(cur.fetchone()[0])
            cur.execute("SELECT count(*) FROM quarantine WHERE batch_id LIKE 'sandbox-%'")
            q_sb = int(cur.fetchone()[0])
            pg_counts = {"ingest_jobs_sandbox": ij_sb, "quarantine_sandbox": q_sb}
    finally:
        pg2.close()

    return {
        "deleted_minio_objects": deleted_s3,
        "clickhouse_counts": ch_counts,
        "postgresql_counts": pg_counts,
    }


def _preload_sandbox_trades(count, seed=7201):
    """Быстрая и абсолютно одинаковая предзаливка count сделок в 20990103 (вне таймера замера)."""
    clear_sandbox()
    ch_db = _get_ch_db()
    sandbox.ensure(ch_db)
    _ensure_optimized_schema(ch_db)

    gen = generator.TradeLogGenerator(seed=seed, prefix="preload")
    cols = ["source_id", "event_id", "ticker_id", "session_id", "event_time", "price", "quantity"]
    remaining = int(count)
    inserted = 0
    while remaining > 0:
        chunk_sz = min(5000, remaining)
        batch = gen.next_batch(size=chunk_sz, dup_ratio=0.0, reject_ratio=0.0, time_mode="spread")
        data = [
            [
                r["source_id"],
                r["event_id"],
                int(r["ticker_id"]),
                int(r["session_id"]),
                datetime.fromisoformat(r["event_time"]),
                Decimal(str(r["price"])),
                int(r["quantity"]),
            ]
            for r in batch
        ]
        ch_db.insert("market_trades", cols, data)
        inserted += len(data)
        remaining -= chunk_sz

    analytics.build_ohlcv(ch_db, SANDBOX_SID)
    _invalidate_optimized_caches()
    _ensure_optimized_schema(ch_db)
    return inserted


def _discover_twins_queries(count, engine):
    """Формирует детерминированный список уникальных запросов к /api/market/twins (разные тикеры/минуты/режимы)."""
    ch_db = _get_ch_db()
    from analytics_firm import market_analysis
    sessions = market_analysis.market_sessions(ch_db)

    # Предпочитаем DEMO-SIM сессии (не песочница) с достаточной историей
    demo_sessions = [s for s in sessions if int(s["session_id"]) != SANDBOX_SID and int(s["minutes"]) >= 45]
    if not demo_sessions:
        demo_sessions = [s for s in sessions if int(s["minutes"]) >= 30]
    if not demo_sessions:
        return []

    by_ticker = {}
    for s in demo_sessions:
        by_ticker.setdefault(int(s["ticker_id"]), []).append(s)

    # Для каждого тикера берём до 3 последних сессий (чтобы раньше них была богатая история)
    ticker_ids = sorted(by_ticker.keys())
    candidate_sessions = []
    for rank in range(3):
        for tid in ticker_ids:
            lst = by_ticker[tid]
            if rank < len(lst):
                candidate_sessions.append(lst[rank])

    modes = ("twins", "self", "all")
    lengths = (20, 20, 15, 25)
    offsets = (0, 5, 10, 15, 20, 25, 30, 40, 50, 60, 75, 90, 105, 120)

    queries = []
    seen = set()
    idx = 0
    max_attempts = max(count * 8, 200)
    while len(queries) < count and idx < max_attempts:
        ses = candidate_sessions[idx % len(candidate_sessions)]
        tid = int(ses["ticker_id"])
        sid = int(ses["session_id"])
        mode = modes[(idx // len(candidate_sessions) + idx) % len(modes)]
        length = lengths[idx % len(lengths)]
        offset_min = offsets[(idx // max(1, len(ticker_ids))) % len(offsets)]

        first_m = ses["first_minute"]
        last_m = ses["last_minute"]
        if isinstance(first_m, str):
            first_m = datetime.fromisoformat(first_m)
        if isinstance(last_m, str):
            last_m = datetime.fromisoformat(last_m)
        first_m = first_m.replace(tzinfo=None)
        last_m = last_m.replace(tzinfo=None)

        min_valid_end = first_m + timedelta(minutes=length + 2)
        cand_end = last_m - timedelta(minutes=offset_min)
        if cand_end < min_valid_end:
            cand_end = last_m
        end_str = cand_end.strftime("%Y-%m-%dT%H:%M:%S")

        key = (tid, sid, end_str, mode, length)
        idx += 1
        if key in seen:
            continue
        seen.add(key)

        qs = urlencode({
            "engine": engine,
            "ticker_id": tid,
            "session_id": sid,
            "end": end_str,
            "length": length,
            "limit": 5,
            "mode": mode,
            "confidence": "0.95",
        })
        queries.append({
            "ticker_id": tid,
            "ticker": str(ses.get("ticker", tid)),
            "session_id": sid,
            "end": end_str,
            "mode": mode,
            "length": length,
            "path": f"/api/market/twins?{qs}",
        })
    return queries


def _ch_queries_metric(ch_client, since_ts, req_count):
    ql = metrics.ch_query_log_breakdown(ch_client, since_ts)
    total_q = int(ql.get("total_queries", 0))
    per_req = round(total_q / max(int(req_count), 1), 2) if req_count else 0.0
    return per_req, ql


def _format_breakdown_item(samples, elapsed_s):
    st = metrics.summarize_samples(samples, elapsed_s)
    item = {
        "requests": st["count"],
        "ok": st["ok"],
        "errors": st["errors"],
        "rps": round(st["rps"], 2),
        "latency_ms": st["latency_ms"],
    }
    if st["trades_submitted"] > 0:
        item["skipped_batch"] = st["skipped_batch"]
        item["trades_submitted"] = st["trades_submitted"]
        item["trades_accepted"] = st["trades_accepted"]
        item["trades_per_sec"] = round(st["trades_per_sec"], 1)
    return item


def _build_scenario_result(
    sid,
    samples,
    elapsed_s,
    pg_peak_conn,
    ch_queries_per_req,
    extra=None,
    steps=None,
    breakdown=None,
):
    st = metrics.summarize_samples(samples, elapsed_s)
    out = {
        "id": sid,
        "title": SCENARIOS_BY_ID[sid]["title"],
        "requests": st["count"],
        "ok": st["ok"],
        "errors": st["errors"],
        "skipped_batch": st["skipped_batch"],
        "trades_submitted": st["trades_submitted"],
        "trades_accepted": st["trades_accepted"],
        "duration_s": round(max(float(elapsed_s), 0.001), 3),
        "rps": round(st["rps"], 2),
        "trades_per_sec": round(st["trades_per_sec"], 1),
        "latency_ms": st["latency_ms"],
        "pg_peak_conn": int(pg_peak_conn),
        "ch_queries_per_req": round(float(ch_queries_per_req), 2),
        "extra": extra or {},
    }
    if steps is not None:
        out["steps"] = steps
    if breakdown is not None:
        out["breakdown"] = breakdown
    return out


# ---------- 5 живых нагрузочных сценариев ----------

def _run_ingest_volume(engine, cfg, stop_event, log_fn, progress_cb):
    batches = int(cfg["batches"])
    batch_size = int(cfg["batch_size"])
    dup_ratio = float(cfg.get("dup_ratio", 0.10))
    reject_ratio = float(cfg.get("reject_ratio", 0.05))

    log_fn(f"[{engine}] ingest_volume: очистка песочницы и старт ({batches}×{batch_size} сделок, ?candles=1)")
    clear_sandbox()
    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)
    if engine == "optimized":
        _ensure_optimized_schema(ch_db)

    gen = generator.TradeLogGenerator(seed=7101, prefix=f"lt-{engine[:3]}-ing")
    query = f"engine={engine}&candles=1" + ("&compact=1" if engine == "optimized" else "")
    client = _HttpClient(_get_base_url(), maxsize=8, read_timeout=90.0)
    samples = []
    try:
        since_ts = metrics.ch_now(ch)
        t0 = time.perf_counter()
        with _PgSampler(interval=0.2) as pg_s:
            for i in range(batches):
                if stop_event.is_set():
                    break
                rows = gen.next_batch(size=batch_size, dup_ratio=dup_ratio, reject_ratio=reject_ratio)
                samples.append(_post_ingest(client, rows, query=query))
                progress_cb((i + 1) / max(batches, 1))
        elapsed = time.perf_counter() - t0
        pg_peak = pg_s.peak_total()
    finally:
        client.close()

    ch_q_per_req, ql = _ch_queries_metric(ch, since_ts, len(samples))
    tel = {}
    try:
        ch_tel = metrics.ch_table_telemetry(ch)
        tel = {
            "agg_ohlcv_1m_parts": ch_tel["parts"].get("agg_ohlcv_1m", {}).get("parts", 0),
            "agg_ohlcv_1m_physical_rows": ch_tel["counts"].get("agg_ohlcv_1m_physical_sandbox", 0),
            "agg_ohlcv_1m_final_rows": ch_tel["counts"].get("agg_ohlcv_1m_final_sandbox", 0),
        }
    except Exception:
        pass

    res = _build_scenario_result(
        "ingest_volume",
        samples,
        elapsed,
        pg_peak,
        ch_q_per_req,
        extra={
            "batches": len(samples),
            "batch_size": batch_size,
            "candles": True,
            "duplicates": sum(int(s.get("duplicates", 0)) for s in samples if s.get("ok")),
            "rejected": sum(int(s.get("rejected", 0)) for s in samples if s.get("ok")),
            "ch_total_queries": ql.get("total_queries", 0),
            "ch_total_ms": ql.get("total_ms", 0.0),
            **tel,
        },
    )
    log_fn(
        f"[{engine}] ingest_volume готов: RPS={res['rps']}, trades/s={res['trades_per_sec']}, "
        f"p50={res['latency_ms']['p50']}мс, p95={res['latency_ms']['p95']}мс, CH_q/req={res['ch_queries_per_req']}"
    )
    return res


def _run_analytics_summary(engine, cfg, stop_event, log_fn, progress_cb):
    preload_n = int(cfg["preload_trades"])
    threads = int(cfg["threads"])
    total_reqs = int(cfg["requests"])

    log_fn(f"[{engine}] analytics_summary: предзаливка {preload_n} сделок в 20990103...")
    _preload_sandbox_trades(preload_n, seed=7201)
    if stop_event.is_set():
        return None

    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)

    top_pcts = (1, 2, 5, 10)
    tasks = []
    for i in range(total_reqs):
        kind = ("butterfly", "sessions", "tables")[i % 3]
        if kind == "butterfly":
            tp = top_pcts[(i // 3) % len(top_pcts)]
            path = f"/api/market/butterfly?engine={engine}&ticker_id=1&session_id={SANDBOX_SID}&top_percent={tp}"
        elif kind == "sessions":
            if (i // 3) % 3 == 0:
                path = f"/api/market/sessions?engine={engine}&ticker_id=1"
            else:
                path = f"/api/market/sessions?engine={engine}"
        else:
            path = f"/api/tables?engine={engine}"
        tasks.append((kind, path))

    log_fn(f"[{engine}] analytics_summary: старт ({threads} потоков × {total_reqs} запросов: butterfly/sessions/tables)")
    client = _HttpClient(_get_base_url(), maxsize=max(16, threads * 2), read_timeout=90.0)
    by_kind = {"butterfly": [], "sessions": [], "tables": []}
    all_samples = []
    done_lock = threading.Lock()
    done_count = [0]

    def worker(item):
        if stop_event.is_set():
            return
        kind, path = item
        s = _get_json(client, path)
        with done_lock:
            by_kind[kind].append(s)
            all_samples.append(s)
            done_count[0] += 1
            if done_count[0] % 4 == 0 or done_count[0] == len(tasks):
                progress_cb(done_count[0] / max(len(tasks), 1))

    try:
        since_ts = metrics.ch_now(ch)
        t0 = time.perf_counter()
        with _PgSampler(interval=0.2) as pg_s:
            with ThreadPoolExecutor(max_workers=threads) as ex:
                futs = [ex.submit(worker, item) for item in tasks]
                for f in futs:
                    f.result()
        elapsed = time.perf_counter() - t0
        pg_peak = pg_s.peak_total()
    finally:
        client.close()

    ch_q_per_req, ql = _ch_queries_metric(ch, since_ts, len(all_samples))
    breakdown = {k: _format_breakdown_item(v, elapsed) for k, v in by_kind.items()}
    res = _build_scenario_result(
        "analytics_summary",
        all_samples,
        elapsed,
        pg_peak,
        ch_q_per_req,
        extra={
            "preload_trades": preload_n,
            "threads": threads,
            "ch_total_queries": ql.get("total_queries", 0),
            "ch_total_ms": ql.get("total_ms", 0.0),
        },
        breakdown=breakdown,
    )
    log_fn(
        f"[{engine}] analytics_summary готов: RPS={res['rps']}, "
        f"p50={res['latency_ms']['p50']}мс, p95={res['latency_ms']['p95']}мс "
        f"(butterfly p50={breakdown['butterfly']['latency_ms']['p50']}мс, "
        f"sessions p50={breakdown['sessions']['latency_ms']['p50']}мс, "
        f"tables p50={breakdown['tables']['latency_ms']['p50']}мс)"
    )
    return res


def _run_twins_storm(engine, cfg, stop_event, log_fn, progress_cb):
    threads = int(cfg["threads"])
    total_reqs = int(cfg["requests"])

    log_fn(f"[{engine}] twins_storm: подготовка уникальных запросов (DEMO-SIM, {threads} потоков, {total_reqs} запросов)...")
    clear_sandbox()
    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)
    if engine == "optimized":
        _ensure_optimized_schema(ch_db)

    queries = _discover_twins_queries(total_reqs, engine)
    if not queries:
        raise RuntimeError("Нет доступных минутных сессий в agg_ohlcv_1m для сценария twins_storm (наполните демо-данные)")

    client = _HttpClient(_get_base_url(), maxsize=max(16, threads * 2), read_timeout=90.0)
    all_samples = []
    by_mode = {"twins": [], "self": [], "all": []}
    done_lock = threading.Lock()
    done_count = [0]

    def worker(qitem):
        if stop_event.is_set():
            return
        s = _get_json(client, qitem["path"])
        with done_lock:
            all_samples.append(s)
            by_mode.setdefault(qitem["mode"], []).append(s)
            done_count[0] += 1
            if done_count[0] % 3 == 0 or done_count[0] == len(queries):
                progress_cb(done_count[0] / max(len(queries), 1))

    try:
        since_ts = metrics.ch_now(ch)
        t0 = time.perf_counter()
        with _PgSampler(interval=0.2) as pg_s:
            with ThreadPoolExecutor(max_workers=threads) as ex:
                futs = [ex.submit(worker, q) for q in queries]
                for f in futs:
                    f.result()
        elapsed = time.perf_counter() - t0
        pg_peak = pg_s.peak_total()
    finally:
        client.close()

    ch_q_per_req, ql = _ch_queries_metric(ch, since_ts, len(all_samples))
    tickers_used = sorted({q["ticker"] for q in queries})
    modes_breakdown = {m: _format_breakdown_item(v, elapsed) for m, v in by_mode.items() if v}

    res = _build_scenario_result(
        "twins_storm",
        all_samples,
        elapsed,
        pg_peak,
        ch_q_per_req,
        extra={
            "threads": threads,
            "unique_queries": len(queries),
            "tickers": tickers_used,
            "by_mode": modes_breakdown,
            "ch_total_queries": ql.get("total_queries", 0),
            "ch_total_ms": ql.get("total_ms", 0.0),
        },
    )
    log_fn(
        f"[{engine}] twins_storm готов: RPS={res['rps']}, p50={res['latency_ms']['p50']}мс, "
        f"p95={res['latency_ms']['p95']}мс, CH_q/req={res['ch_queries_per_req']}, err={res['errors']}"
    )
    return res


def _run_mixed_realtime(engine, cfg, stop_event, log_fn, progress_cb):
    preload_n = int(cfg["preload_trades"])
    duration_s = float(cfg["duration_s"])
    n_writers = int(cfg.get("writers", 3))
    n_readers = int(cfg.get("readers", 3))
    batch_size = int(cfg.get("batch_size", 200))

    log_fn(f"[{engine}] mixed_realtime: предзаливка {preload_n} сделок в 20990103...")
    _preload_sandbox_trades(preload_n, seed=7401)
    if stop_event.is_set():
        return None

    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)

    twins_queries = _discover_twins_queries(18, engine)
    if not twins_queries:
        twins_queries = [{"path": f"/api/market/sessions?engine={engine}"}]

    gen = generator.TradeLogGenerator(seed=7402, prefix=f"lt-{engine[:3]}-mix")
    writer_query = f"engine={engine}" + ("&compact=1" if engine == "optimized" else "")
    client = _HttpClient(_get_base_url(), maxsize=max(24, (n_writers + n_readers) * 3), read_timeout=90.0)

    buckets = {"ingest": [], "butterfly": [], "twins": [], "sessions": []}
    lock = threading.Lock()
    t0_ref = [0.0]
    deadline_ref = [0.0]

    def writer_fn():
        local = []
        while not stop_event.is_set() and time.perf_counter() < deadline_ref[0]:
            rows = gen.next_batch(size=batch_size, dup_ratio=0.05, reject_ratio=0.05)
            local.append(_post_ingest(client, rows, query=writer_query))
        with lock:
            buckets["ingest"].extend(local)

    def reader_fn(role_idx):
        local_kind = ("butterfly", "twins", "sessions")[role_idx % 3]
        local = []
        step = 0
        top_pcts = (1, 2, 5)
        while not stop_event.is_set() and time.perf_counter() < deadline_ref[0]:
            if local_kind == "butterfly":
                tp = top_pcts[step % len(top_pcts)]
                path = f"/api/market/butterfly?engine={engine}&ticker_id=1&session_id={SANDBOX_SID}&top_percent={tp}"
            elif local_kind == "twins":
                path = twins_queries[step % len(twins_queries)]["path"]
            else:
                path = f"/api/market/sessions?engine={engine}"
            step += 1
            local.append(_get_json(client, path))
        with lock:
            buckets[local_kind].extend(local)

    def ticker_fn():
        while not stop_event.is_set():
            now = time.perf_counter()
            frac = min(1.0, max(0.0, (now - t0_ref[0]) / max(duration_s, 0.1)))
            progress_cb(frac)
            if now >= deadline_ref[0]:
                break
            stop_event.wait(0.4)

    log_fn(
        f"[{engine}] mixed_realtime: старт на {duration_s:.0f}с "
        f"({n_writers} писателей × {batch_size} + {n_readers} читателя butterfly/twins/sessions)"
    )
    try:
        since_ts = metrics.ch_now(ch)
        t0 = time.perf_counter()
        t0_ref[0] = t0
        deadline_ref[0] = t0 + duration_s
        tick_thread = threading.Thread(target=ticker_fn, daemon=True)
        tick_thread.start()
        with _PgSampler(interval=0.2) as pg_s:
            with ThreadPoolExecutor(max_workers=n_writers + n_readers) as ex:
                futs = [ex.submit(writer_fn) for _ in range(n_writers)]
                futs += [ex.submit(reader_fn, i) for i in range(n_readers)]
                for f in futs:
                    f.result()
        elapsed = time.perf_counter() - t0
        tick_thread.join(timeout=1.0)
        pg_peak = pg_s.peak_total()
    finally:
        client.close()

    all_samples = buckets["ingest"] + buckets["butterfly"] + buckets["twins"] + buckets["sessions"]
    ch_q_per_req, ql = _ch_queries_metric(ch, since_ts, len(all_samples))
    breakdown = {k: _format_breakdown_item(v, elapsed) for k, v in buckets.items()}

    res = _build_scenario_result(
        "mixed_realtime",
        all_samples,
        elapsed,
        pg_peak,
        ch_q_per_req,
        extra={
            "preload_trades": preload_n,
            "writers": n_writers,
            "readers": n_readers,
            "batch_size": batch_size,
            "ch_total_queries": ql.get("total_queries", 0),
            "ch_total_ms": ql.get("total_ms", 0.0),
        },
        breakdown=breakdown,
    )
    log_fn(
        f"[{engine}] mixed_realtime готов: RPS={res['rps']}, trades/s={res['trades_per_sec']}, "
        f"p95={res['latency_ms']['p95']}мс, PG_peak={res['pg_peak_conn']}, skip={res['skipped_batch']}"
    )
    return res


def _run_concurrency_stress(engine, cfg, stop_event, log_fn, progress_cb):
    levels = [int(x) for x in cfg.get("levels", [1, 4, 8, 16])]
    step_duration_s = float(cfg.get("step_duration_s", 4.0))
    batch_size = int(cfg.get("batch_size", 150))
    seed_trades = int(cfg.get("seed_trades", 1500))

    log_fn(
        f"[{engine}] concurrency_stress: ступени c={levels} по {step_duration_s:.0f}с "
        f"(batch={batch_size}, 5% дубли, 5% брак)"
    )
    ch_db = _get_ch_db()
    ch = _get_ch_client(ch_db)
    writer_query = f"engine={engine}" + ("&compact=1" if engine == "optimized" else "")

    steps = []
    all_samples = []
    total_measure_s = 0.0
    total_ch_queries = 0
    max_pg_peak = 0

    for idx, c in enumerate(levels):
        if stop_event.is_set():
            break
        _preload_sandbox_trades(seed_trades, seed=7500 + c)
        if stop_event.is_set():
            break

        gen = generator.TradeLogGenerator(seed=7600 + c, prefix=f"lt-{engine[:3]}-c{c}")
        client = _HttpClient(_get_base_url(), maxsize=max(32, c * 2), read_timeout=60.0)
        step_samples = []
        lock = threading.Lock()
        def worker(step_deadline):
            local = []
            while not stop_event.is_set() and time.perf_counter() < step_deadline:
                rows = gen.next_batch(size=batch_size, dup_ratio=0.05, reject_ratio=0.05)
                local.append(_post_ingest(client, rows, query=writer_query))
            with lock:
                step_samples.extend(local)

        try:
            since_ts = metrics.ch_now(ch)
            t0 = time.perf_counter()
            step_deadline = t0 + step_duration_s
            with _PgSampler(interval=0.2) as pg_s:
                with ThreadPoolExecutor(max_workers=c) as ex:
                    futs = [ex.submit(worker, step_deadline) for _ in range(c)]
                    for f in futs:
                        f.result()
            elapsed = time.perf_counter() - t0
            pg_peak = pg_s.peak_total()
        finally:
            client.close()

        ch_q_per_req, ql = _ch_queries_metric(ch, since_ts, len(step_samples))
        st = metrics.summarize_samples(step_samples, elapsed)
        step_entry = {
            "concurrency": c,
            "duration_s": round(elapsed, 3),
            "requests": st["count"],
            "ok": st["ok"],
            "errors": st["errors"],
            "skipped_batch": st["skipped_batch"],
            "skipped_batch_pct": st["skipped_batch_pct"],
            "trades_submitted": st["trades_submitted"],
            "trades_accepted": st["trades_accepted"],
            "rps": round(st["rps"], 2),
            "ok_rps": round(st["ok_rps"], 2),
            "trades_per_sec": round(st["trades_per_sec"], 1),
            "latency_ms": st["latency_ms"],
            "pg_peak_conn": int(pg_peak),
            "ch_queries_per_req": round(float(ch_q_per_req), 2),
        }
        steps.append(step_entry)
        all_samples.extend(step_samples)
        total_measure_s += elapsed
        total_ch_queries += int(ql.get("total_queries", 0))
        max_pg_peak = max(max_pg_peak, int(pg_peak))
        progress_cb((idx + 1) / max(len(levels), 1))
        log_fn(
            f"[{engine}]   c={c:2d}: RPS={step_entry['rps']}, p50={step_entry['latency_ms']['p50']}мс, "
            f"p95={step_entry['latency_ms']['p95']}мс, PG_peak={pg_peak}, "
            f"skip={step_entry['skipped_batch']}/{step_entry['ok']}, err={step_entry['errors']}"
        )

    overall_ch_q = round(total_ch_queries / max(len(all_samples), 1), 2) if all_samples else 0.0
    peak_step = max(steps, key=lambda x: x["ok_rps"]) if steps else None
    res = _build_scenario_result(
        "concurrency_stress",
        all_samples,
        max(total_measure_s, 0.001),
        max_pg_peak,
        overall_ch_q,
        extra={
            "levels": levels,
            "batch_size": batch_size,
            "step_duration_s": step_duration_s,
            "peak_ok_rps": peak_step["ok_rps"] if peak_step else 0.0,
            "peak_ok_rps_at_c": peak_step["concurrency"] if peak_step else None,
            "ch_total_queries": total_ch_queries,
        },
        steps=steps,
    )
    return res


_SCENARIO_RUNNERS = {
    "ingest_volume": _run_ingest_volume,
    "analytics_summary": _run_analytics_summary,
    "twins_storm": _run_twins_storm,
    "mixed_realtime": _run_mixed_realtime,
    "concurrency_stress": _run_concurrency_stress,
}


# ---------- сборка <run> и <comparison> ----------

def _summarize_run(engine, preset, started_at, finished_at, elapsed_s, scenarios_dict):
    sc_list = list(scenarios_dict.values())
    total_req = sum(int(s.get("requests", 0)) for s in sc_list)
    total_trades = sum(int(s.get("trades_submitted", 0)) for s in sc_list)
    total_errors = sum(int(s.get("errors", 0)) for s in sc_list)
    total_skipped = sum(int(s.get("skipped_batch", 0)) for s in sc_list)
    measure_s = sum(float(s.get("duration_s", 0.0)) for s in sc_list)
    overall_rps = round(total_req / max(measure_s, 1e-6), 2) if total_req else 0.0
    p95_vals = [
        float(s["latency_ms"]["p95"])
        for s in sc_list
        if isinstance(s.get("latency_ms"), dict) and s["latency_ms"].get("p95") is not None
    ]
    pg_vals = [int(s.get("pg_peak_conn", 0)) for s in sc_list]
    return {
        "engine": engine,
        "preset": preset,
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_s": round(float(elapsed_s), 2),
        "measure_duration_s": round(measure_s, 2),
        "total_requests": total_req,
        "total_trades_processed": total_trades,
        "total_errors": total_errors,
        "total_skipped_batch": total_skipped,
        "overall_rps": overall_rps,
        "max_p95_ms": round(max(p95_vals), 2) if p95_vals else None,
        "max_pg_peak_conn": max(pg_vals) if pg_vals else 0,
        "scenarios": scenarios_dict,
    }


def _safe_ratio(num, den):
    if num is None or den is None:
        return None
    try:
        n, d = float(num), float(den)
    except (TypeError, ValueError):
        return None
    if d <= 0 or n < 0 or not math.isfinite(n) or not math.isfinite(d):
        return None
    return round(n / d, 2)


def compute_comparison(baseline_run, optimized_run):
    """Автоматически рассчитывает сравнение До (baseline) vs После (optimized) по общим сценариям."""
    if not isinstance(baseline_run, dict) or not isinstance(optimized_run, dict):
        return None
    b_sc = baseline_run.get("scenarios") or {}
    o_sc = optimized_run.get("scenarios") or {}
    common_ids = [sid for sid in SCENARIO_IDS if sid in b_sc and sid in o_sc]
    if not common_ids:
        return None

    scenarios_diff = {}
    rps_ratios = []
    p95_reductions = []
    b_pg_peaks = []
    o_pg_peaks = []

    for sid in common_ids:
        b = b_sc[sid]
        o = o_sc[sid]
        b_lat = b.get("latency_ms") or {}
        o_lat = o.get("latency_ms") or {}

        b_rps = float(b.get("rps") or 0.0)
        o_rps = float(o.get("rps") or 0.0)
        rps_x = _safe_ratio(o_rps, b_rps)
        if rps_x is not None and rps_x > 0:
            rps_ratios.append(rps_x)

        b_p50 = b_lat.get("p50")
        o_p50 = o_lat.get("p50")
        p50_x = _safe_ratio(b_p50, o_p50)

        b_p95 = b_lat.get("p95")
        o_p95 = o_lat.get("p95")
        p95_x = _safe_ratio(b_p95, o_p95)
        if b_p95 is not None and o_p95 is not None and float(b_p95) > 0:
            p95_reductions.append((1.0 - float(o_p95) / float(b_p95)) * 100.0)

        b_pg = int(b.get("pg_peak_conn") or 0)
        o_pg = int(o.get("pg_peak_conn") or 0)
        if b_pg > 0:
            b_pg_peaks.append(b_pg)
            o_pg_peaks.append(o_pg)

        scenarios_diff[sid] = {
            "baseline_rps": round(b_rps, 2),
            "optimized_rps": round(o_rps, 2),
            "rps_speedup_x": rps_x,
            "baseline_p50_ms": b_p50,
            "optimized_p50_ms": o_p50,
            "p50_speedup_x": p50_x,
            "baseline_p95_ms": b_p95,
            "optimized_p95_ms": o_p95,
            "p95_speedup_x": p95_x,
            "baseline_trades_s": round(float(b.get("trades_per_sec") or 0.0), 1),
            "optimized_trades_s": round(float(o.get("trades_per_sec") or 0.0), 1),
            "trades_speedup_x": _safe_ratio(o.get("trades_per_sec"), b.get("trades_per_sec")),
            "baseline_pg_peak": b_pg,
            "optimized_pg_peak": o_pg,
            "baseline_ch_q": round(float(b.get("ch_queries_per_req") or 0.0), 2),
            "optimized_ch_q": round(float(o.get("ch_queries_per_req") or 0.0), 2),
            "baseline_skipped": int(b.get("skipped_batch") or 0),
            "optimized_skipped": int(o.get("skipped_batch") or 0),
        }

    # Общее ускорение RPS: геометрическое среднее кратности по общим сценариям
    if rps_ratios:
        overall_rps_x = round(math.exp(sum(math.log(x) for x in rps_ratios) / len(rps_ratios)), 2)
    else:
        overall_rps_x = None

    avg_p95_red = round(sum(p95_reductions) / len(p95_reductions), 1) if p95_reductions else None

    if b_pg_peaks and max(b_pg_peaks) > 0:
        pg_red = round((1.0 - max(o_pg_peaks) / max(b_pg_peaks)) * 100.0, 1)
    else:
        pg_red = None

    return {
        "overall_rps_x": overall_rps_x,
        "avg_p95_reduction_pct": avg_p95_red,
        "pg_peak_reduction_pct": pg_red,
        "scenarios": scenarios_diff,
    }


def _merge_last_run(existing, new_run, selected_scenarios):
    """Сохраняет полную картину при точечном перезапуске одного сценария того же пресета."""
    if not existing or len(selected_scenarios) == len(SCENARIO_IDS) or existing.get("preset") != new_run.get("preset"):
        return new_run
    merged_sc = dict(existing.get("scenarios") or {})
    merged_sc.update(new_run.get("scenarios") or {})
    ordered = {sid: merged_sc[sid] for sid in SCENARIO_IDS if sid in merged_sc}
    return _summarize_run(
        engine=new_run["engine"],
        preset=new_run["preset"],
        started_at=existing.get("started_at") or new_run["started_at"],
        finished_at=new_run["finished_at"],
        elapsed_s=new_run["elapsed_s"],
        scenarios_dict=ordered,
    )


# ---------- управление фоновыми заданиями ----------

class LoadTestConflictError(Exception):
    """Возвращается как HTTP 409 при попытке запустить второй прогон параллельно."""

    def __init__(self, message, active_job_id=None):
        super().__init__(message)
        self.active_job_id = active_job_id


def _job_public_view(job):
    elapsed = (job.get("finished_ts") or time.time()) - job["started_ts"]
    return {
        "id": job["id"],
        "engine": job["engine"],
        "preset": job["preset"],
        "scenarios": list(job["scenarios"]),
        "status": job["status"],
        "elapsed_s": round(max(0.0, elapsed), 1),
        "progress_pct": round(min(100.0, max(0.0, job["progress_pct"])), 1),
        "current_scenario": job["current_scenario"],
        "current_engine": job["current_engine"],
        "log": list(job["log"][-400:]),
        "baseline": job["baseline"],
        "optimized": job["optimized"],
        "comparison": job["comparison"],
        "error": job["error"],
    }


def _execute_job(job):
    global _active_job_id, _last_baseline, _last_optimized

    stop_event = job["stop_event"]
    preset_id = job["preset"]
    preset_params = PRESETS[preset_id]["params"]
    selected = job["scenarios"]
    engines = ("baseline", "optimized") if job["engine"] == "compare" else (job["engine"],)
    total_units = max(1, len(engines) * len(selected))

    def log_fn(msg):
        ts = datetime.now().strftime("%H:%M:%S")
        with _state_lock:
            job["log"].append(f"[{ts}] {msg}")
            if len(job["log"]) > 500:
                job["log"] = job["log"][-500:]

    try:
        log_fn(
            f"Старт нагрузочного прогона: engine={job['engine']}, preset={preset_id}, "
            f"сценарии={', '.join(selected)}"
        )
        done_units = 0

        for eng in engines:
            if stop_event.is_set():
                break
            with _state_lock:
                job["current_engine"] = eng

            if eng == "optimized":
                _invalidate_optimized_caches()
                _ensure_optimized_schema(_get_ch_db())

            eng_started_iso = datetime.now(timezone.utc).isoformat()
            eng_t0 = time.perf_counter()
            eng_scenarios = {}

            for sid in selected:
                if stop_event.is_set():
                    break
                with _state_lock:
                    job["current_scenario"] = sid

                unit_base = done_units

                def progress_cb(frac, _base=unit_base):
                    with _state_lock:
                        job["progress_pct"] = min(99.0, ((_base + min(1.0, max(0.0, frac))) / total_units) * 100.0)

                runner_fn = _SCENARIO_RUNNERS[sid]
                sc_res = runner_fn(eng, preset_params[sid], stop_event, log_fn, progress_cb)
                if sc_res is not None:
                    eng_scenarios[sid] = sc_res
                    partial_run = _summarize_run(
                        eng,
                        preset_id,
                        eng_started_iso,
                        datetime.now(timezone.utc).isoformat(),
                        time.perf_counter() - eng_t0,
                        dict(eng_scenarios),
                    )
                    with _state_lock:
                        job[eng] = partial_run
                        if job["baseline"] and job["optimized"]:
                            job["comparison"] = compute_comparison(job["baseline"], job["optimized"])
                done_units += 1
                with _state_lock:
                    job["progress_pct"] = min(99.0, (done_units / total_units) * 100.0)

            if eng_scenarios:
                eng_run = _summarize_run(
                    eng,
                    preset_id,
                    eng_started_iso,
                    datetime.now(timezone.utc).isoformat(),
                    time.perf_counter() - eng_t0,
                    eng_scenarios,
                )
                with _state_lock:
                    job[eng] = eng_run
                    if eng == "baseline":
                        _last_baseline = _merge_last_run(_last_baseline, eng_run, selected)
                    else:
                        _last_optimized = _merge_last_run(_last_optimized, eng_run, selected)
                    if job["baseline"] and job["optimized"]:
                        job["comparison"] = compute_comparison(job["baseline"], job["optimized"])
                    _save_persisted_runs()

            # Между baseline и optimized в compare обязательно очищаем песочницу
            if len(engines) > 1 and eng == "baseline" and not stop_event.is_set():
                log_fn("Очистка песочницы между baseline и optimized...")
                clear_sandbox()

        was_stopped = stop_event.is_set()
        cmp_summary = None
        with _state_lock:
            if was_stopped:
                job["status"] = "stopped"
            else:
                job["status"] = "done"
                job["progress_pct"] = 100.0
                cmp_summary = job["comparison"]
        if was_stopped:
            log_fn("Прогон остановлен пользователем.")
        elif cmp_summary is not None:
            log_fn(
                f"Парное сравнение готово: общее ускорение RPS ×{cmp_summary['overall_rps_x']}, "
                f"снижение p95 {cmp_summary['avg_p95_reduction_pct']}%, "
                f"снижение PG peak {cmp_summary['pg_peak_reduction_pct']}%"
            )
        else:
            log_fn("Нагрузочный прогон успешно завершён.")
    except Exception as e:
        with _state_lock:
            job["status"] = "error"
            job["error"] = str(e)
            job["log"].append(f"[{datetime.now().strftime('%H:%M:%S')}] ОШИБКА: {e}")
    finally:
        try:
            log_fn("Финальная очистка песочницы sandbox-* (DEMO-SIM не затрагивается)...")
            clear_sandbox()
        except Exception as clean_err:
            log_fn(f"Предупреждение при очистке песочницы: {clean_err}")
        _invalidate_optimized_caches()
        with _state_lock:
            job["current_scenario"] = None
            job["current_engine"] = None
            job["finished_ts"] = time.time()
            if _active_job_id == job["id"]:
                _active_job_id = None


def get_optimizations_catalog():
    opt = _get_optimized_module()
    if opt is not None and isinstance(getattr(opt, "OPTIMIZATIONS_CATALOG", None), list):
        return opt.OPTIMIZATIONS_CATALOG
    return list(_FALLBACK_OPTIMIZATIONS)


def get_state():
    _load_persisted_runs()
    opt = _get_optimized_module()
    pools_info = None
    if opt is not None and hasattr(opt, "get_pools_info"):
        try:
            pools_info = opt.get_pools_info()
        except Exception:
            pools_info = None
    with _state_lock:
        active = _job_public_view(_jobs[_active_job_id]) if _active_job_id and _active_job_id in _jobs else None
        last_b = _last_baseline
        last_o = _last_optimized
    return {
        "scenarios": SCENARIOS_META,
        "optimizations": get_optimizations_catalog(),
        "presets": PRESETS,
        "active_job": active,
        "last_baseline": last_b,
        "last_optimized": last_o,
        "comparison": compute_comparison(last_b, last_o),
        "pools_info": pools_info,
    }


def start_loadtest(engine="baseline", scenarios=None, preset="quick"):
    global _active_job_id
    _load_persisted_runs()

    eng = str(engine or "baseline").strip().lower()
    if eng not in ("baseline", "optimized", "compare"):
        raise ValueError("engine должен быть 'baseline', 'optimized' или 'compare'")

    pr = str(preset or "quick").strip().lower()
    if pr not in PRESETS:
        raise ValueError("preset должен быть 'quick' или 'full'")

    if scenarios is None:
        selected = list(SCENARIO_IDS)
    else:
        if not isinstance(scenarios, list) or not scenarios:
            raise ValueError("scenarios должен быть непустым списком идентификаторов сценариев")
        unknown = [s for s in scenarios if s not in SCENARIOS_BY_ID]
        if unknown:
            raise ValueError(f"Неизвестные сценарии: {', '.join(map(str, unknown))}")
        # Сохраняем канонический порядок и убираем дубли
        wanted = set(scenarios)
        selected = [sid for sid in SCENARIO_IDS if sid in wanted]

    with _state_lock:
        if _active_job_id is not None and _active_job_id in _jobs and _jobs[_active_job_id]["status"] == "running":
            raise LoadTestConflictError(
                f"Нагрузочный тест уже выполняется (job {_active_job_id})",
                active_job_id=_active_job_id,
            )
        jid = f"lt-{uuid.uuid4().hex[:8]}"
        job = {
            "id": jid,
            "engine": eng,
            "preset": pr,
            "scenarios": selected,
            "status": "running",
            "started_ts": time.time(),
            "finished_ts": None,
            "progress_pct": 0.0,
            "current_scenario": selected[0],
            "current_engine": "baseline" if eng == "compare" else eng,
            "log": [],
            "baseline": None,
            "optimized": None,
            "comparison": None,
            "error": None,
            "stop_event": threading.Event(),
        }
        _jobs[jid] = job
        _active_job_id = jid

    threading.Thread(target=_execute_job, args=(job,), daemon=True).start()
    return jid


def get_job(job_id):
    with _state_lock:
        if job_id not in _jobs:
            raise KeyError(job_id)
        return _job_public_view(_jobs[job_id])


def stop_job(job_id):
    with _state_lock:
        if job_id not in _jobs:
            raise KeyError(job_id)
        job = _jobs[job_id]
        job["stop_event"].set()
        return {"ok": True, "id": job_id, "status": job["status"]}


def clear_sandbox_safe():
    with _state_lock:
        if _active_job_id is not None and _active_job_id in _jobs and _jobs[_active_job_id]["status"] == "running":
            raise LoadTestConflictError(
                f"Нельзя очищать песочницу во время активного прогона ({_active_job_id})",
                active_job_id=_active_job_id,
            )
    cleanup = clear_sandbox()
    return {
        "ok": True,
        "deleted_minio_objects": cleanup.get("deleted_minio_objects", 0),
        "cleanup": cleanup,
    }
