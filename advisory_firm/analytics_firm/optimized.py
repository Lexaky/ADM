"""Архитектурно оптимизированный движок ADM (режим ?engine=optimized).

Использует ТОЛЬКО Python stdlib и уже установленные зависимости
(clickhouse-connect, psycopg2, minio) — 0 новых пакетов (полная совместимость с Proxmox).

Реализованные 8 оптимизаций (см. OPTIMIZATIONS_CATALOG):
1. Пулы и переиспользование соединений: ThreadedConnectionPool PG (<=10 коннектов с
   BoundedSemaphore и поддержкой TCP PG_DSN и Proxmox pgserver), thread-local CH клиент
   без повторного CREATE DATABASE, общий MinIO клиент с кэшем bucket_exists.
2. Удаление 2x counts() и 2x s3.list_objects() с горячего пути POST /api/ingest + compact-ответ.
3. Однопроходная валидация + префиксная дедупликация market_trades по первичному ключу
   (session_id, ticker_id, event_time BETWEEN min_t AND max_t, source_id, event_id IN ...)
   + TTL-кэш справочников ref_sessions / ref_session_instruments.
4. Батч-вставка карантина в PG через psycopg2.extras.execute_values (1 запрос вместо N+1)
   без лишних readback + уникальный UUID batch_id (0 коллизий под конкурентностью).
5. Инкрементальный пересчёт свечей agg_ohlcv_1m только по затронутым минутам пакета.
6. ClickHouse Materialized View mv_session_trade_counts (SummingMergeTree) для мгновенных
   счётчиков сделок в market_sessions + пакетная сводка tables (1 CH + 1 PG UNION ALL).
7. SQL push-down агрегация VWAP (butterfly_effect) целиком в ClickHouse (<=30 строк в Python).
8. Watermark-индекс предвычисленных окон + математически точное отсечение по нижней границе
   price_rmse (Lower-Bound Pruning) для find_twins.
"""
import heapq
import io
import json
import math
import os
import threading
import time
import uuid
from bisect import bisect_left
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import median

import clickhouse_connect
import psycopg2
import psycopg2.extensions
import psycopg2.extras
import psycopg2.pool
import urllib3
from minio import Minio

from . import market_analysis, stats_ci
from .contract import FORBIDDEN_FIELDS, Reject, TRADE_FIELDS, validate_trade
from .reference import load_reference
from .stack import RAW_BUCKET

CH_DB = os.getenv("CH_SERVICE_DB", "service")
PG_DB = os.getenv("PG_SERVICE_DB", "service")
SANDBOX_SID = 20990103
SANDBOX_DAY = "2026-10-29"
SANDBOX_SOURCE = "MOEX-ISS"

PG_POOL_MIN = int(os.getenv("OPT_PG_POOL_MIN", "2"))
PG_POOL_MAX = int(os.getenv("OPT_PG_POOL_MAX", "10"))
REF_CACHE_TTL = float(os.getenv("OPT_REF_CACHE_TTL", "30.0"))

# ---------- каталог 8 архитектурных оптимизаций (для UI вкладки «Оптимизация») ----------

OPTIMIZATIONS_CATALOG = [
    {
        "id": "conn_pools",
        "title": "Пулы соединений PG / CH / MinIO и отказ от DDL на каждый запрос",
        "target_scenarios": [
            "ingest_volume",
            "analytics_summary",
            "twins_storm",
            "mixed_realtime",
            "concurrency_stress",
        ],
        "before": (
            "Каждый HTTP-запрос создавал 2 новых клиента ClickHouse с DDL CREATE DATABASE IF NOT EXISTS, "
            "открывал новое TCP-соединение к PostgreSQL (пик 1:1 с потоками до max_connections=100) "
            "и пересоздавал клиент MinIO с проверкой bucket_exists."
        ),
        "after": (
            "ThreadedConnectionPool PostgreSQL (2–10 соединений под BoundedSemaphore с поддержкой "
            "TCP PG_DSN и Proxmox pgserver), thread-local HTTP keep-alive клиент ClickHouse с однократной "
            "инициализацией БД и общий MinIO-клиент с пулом urllib3 и кэшем bucket_exists."
        ),
        "files": ["analytics_firm/optimized.py", "service/app.py"],
        "expected_impact": "Устранение накладных расходов на хендшейки/DDL, ограничение pg_peak <= 10 при c=16..32",
    },
    {
        "id": "no_hot_counts_s3",
        "title": "Устранение 2× counts() и 2× s3.list_objects() на горячем пути записи",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": (
            "Каждый POST /api/ingest дважды вызывал counts() (до и после записи): 8 тяжёлых COUNT-запросов "
            "в CH/PG (включая LIKE 'sandbox-%' и FINAL) и 2× полный рекурсивный обход MinIO list_objects "
            "(O(N²) по мере роста числа батчей), плюс сериализация тысяч текстовых verdict_rows."
        ),
        "after": (
            "Горячий путь записи не выполняет служебные counts() и list_objects() в MinIO; "
            "режим compact=1 отключает генерацию объёмного массива текстовых verdict_rows (сохраняя "
            "полную структуру при compact=0)."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Сокращение ~12 лишних запросов/HTTP-вызовов на батч и устранение O(N²) деградации MinIO",
    },
    {
        "id": "single_pass_prefix_dedup",
        "title": "Однопроходная валидация + префиксная дедупликация по PK market_trades",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": (
            "classify_rows() выполнялась дважды за один запрос, каждый раз делая полный скан всей таблицы "
            "market_trades (WHERE source_id=... AND event_id IN (...) без префикса первичного ключа) "
            "и 4–6 запросов ref_sessions/ref_session_instruments FINAL."
        ),
        "after": (
            "Единый проход classify_rows(), TTL-кэш справочников (30 с с мгновенной инвалидацией) "
            "и префиксный запрос дедупликации по ORDER BY (session_id, ticker_id, event_time BETWEEN min_t AND max_t, "
            "source_id, event_id IN (...))."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Снижение числа CH-запросов на батч с ~27 до 4–5 и отсечение чужих сессий/гранул",
    },
    {
        "id": "pg_batch_quarantine_uuid",
        "title": "Батч-вставка карантина (execute_values) и UUID batch_id",
        "target_scenarios": ["ingest_volume", "mixed_realtime", "concurrency_stress"],
        "before": (
            "Ошибки читались обратно из ClickHouse ingest_rejects и вставлялись в PostgreSQL quarantine "
            "по одной строке в цикле (N+1 round-trips), затем снова читались из PG; batch_id формировался "
            "из миллисекунды (int(time.time()*1000)), вызывая коллизии и skipped_batch под нагрузкой."
        ),
        "after": (
            "Уникальный batch_id = sandbox-<uuid4> (0 коллизий), одна пакетная вставка в PG quarantine "
            "через psycopg2.extras.execute_values и нулевое число обратных readback-запросов."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ликвидация N+1 вставок в PostgreSQL (1 SQL вместо 25+) и 0% коллизий skipped_batch",
    },
    {
        "id": "incremental_candles",
        "title": "Инкрементальный пересчёт свечей agg_ohlcv_1m по затронутым минутам",
        "target_scenarios": ["ingest_volume", "mixed_realtime"],
        "before": (
            "При ?candles=1 вызывался build_ohlcv(ch, session_id), который каждый раз перечитывал ВСЕ "
            "сделки сессии с начала дня и переписывал все 530 свечей в ReplacingMergeTree (раздувание до 5×)."
        ),
        "after": (
            "Пересчёт ограничен только затронутыми минутами принятых сделок текущего батча "
            "(WHERE session_id IN ... AND ticker_id IN ... AND event_time BETWEEN ... AND toStartOfMinute(event_time) IN ...)."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Резкое снижение read_rows и write-amplification ReplacingMergeTree при онлайн-свечах",
    },
    {
        "id": "mv_session_counts_and_tables",
        "title": "ClickHouse Materialized View mv_session_trade_counts + пакетная сводка tables",
        "target_scenarios": ["analytics_summary", "mixed_realtime"],
        "before": (
            "GET /api/market/sessions делал полный GROUP BY скан всей таблицы market_trades; "
            "GET /api/tables выполнял 27+ последовательных SELECT count(*) (16 в PG + 11 в CH)."
        ),
        "after": (
            "Реальная Materialized View mv_session_trade_counts -> SummingMergeTree agg_session_trade_counts "
            "инкрементально поддерживает счётчики сделок по (ticker_id, session_id); сводка таблиц "
            "выполняется за 1 запрос к system.parts (CH) и 1 UNION ALL запрос (PG)."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ускорение /api/market/sessions и /api/tables в 5–15× без сканирования market_trades",
    },
    {
        "id": "butterfly_sql_pushdown",
        "title": "SQL Push-Down агрегация VWAP (butterfly_effect) в ClickHouse",
        "target_scenarios": ["analytics_summary", "mixed_realtime"],
        "before": (
            "Запрос вычислял row_number() OVER и выгружал ВСЕ сделки сессии (15 000–100 000 строк) "
            "по HTTP в Python для суммирования Decimal и расчёта VWAP (p50 > 1000 мс на 100k)."
        ),
        "after": (
            "Полный перенос агрегации (total_qty, total_turnover, top_n qty/turnover) на сторону "
            "ClickHouse SQL; в Python передаётся максимум 30 строк top_trades и 6 чисел с точностью Decimal 1-в-1."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ускорение /api/market/butterfly в 10–40× и устранение деградации сети/RAM Python",
    },
    {
        "id": "twins_index_lb_pruning",
        "title": "Watermark-индекс окон и точное отсечение Lower-Bound Pruning для «Двойников»",
        "target_scenarios": ["twins_storm", "mixed_realtime"],
        "before": (
            "Каждый запрос GET /api/market/twins выгружал всю agg_ohlcv_1m FINAL в Python и заново "
            "пересчитывал _features() (median, log1p) и полные RMSE на всех ~7000 скользящих окнах под GIL."
        ),
        "after": (
            "По лёгкому watermark-чеку (count(), max(computed_at)) кэшируется индекс предвычисленных "
            "окон; поиск использует точную нижнюю границу price_rmse (60% веса) и best-first кучу "
            "с остановкой при lb > worst_selected — 100% математически эквивалентно полному перебору."
        ),
        "files": ["analytics_firm/optimized.py"],
        "expected_impact": "Ускорение уникальных cold-запросов /api/market/twins в 10–30× и снижение конкуренции за GIL",
    },
]


# ---------- глобальное состояние пулов и кэшей ----------

_init_lock = threading.Lock()
_ch_local = threading.local()
_ch_db_ready = set()
_ch_clients_created = 0

_pg_lock = threading.Lock()
_pg_pool = None
_pg_pool_key = None
_pg_sem = None
_pg_srv_instance = None

_s3_lock = threading.Lock()
_s3_client = None
_s3_key = None
_bucket_verified = False

_schema_lock = threading.Lock()
_schema_ready = False
_sandbox_ensured = False

_ref_lock = threading.Lock()
_ref_cache = {"expires_at": 0.0, "pairs": None, "windows": None}

_sessions_lock = threading.Lock()
_sessions_cache = {"watermark": None, "expires_at": 0.0, "rows": None}

_twins_lock = threading.Lock()
_twins_cache = {"watermark": None, "base": None, "by_length": {}}


# ---------- утилиты подключения (Windows TCP + Proxmox unix-socket/pgserver) ----------

def _ch_params():
    return (
        os.getenv("CH_HOST", "127.0.0.1"),
        int(os.getenv("CH_PORT", "8123")),
        os.getenv("CH_SERVICE_DB", CH_DB),
        os.getenv("CH_USER", "default"),
        os.getenv("CH_PASSWORD", ""),
    )


def _get_ch():
    """Возвращает переиспользуемый thread-local clickhouse-connect клиент без DDL на каждый запрос."""
    global _ch_clients_created
    params = _ch_params()
    host, port, database, username, password = params

    if params not in _ch_db_ready:
        with _init_lock:
            if params not in _ch_db_ready:
                admin = clickhouse_connect.get_client(
                    host=host, port=port, username=username, password=password
                )
                try:
                    admin.command(f"CREATE DATABASE IF NOT EXISTS {database}")
                finally:
                    try:
                        admin.close()
                    except Exception:
                        pass
                _ch_db_ready.add(params)

    client = getattr(_ch_local, "client", None)
    client_params = getattr(_ch_local, "params", None)
    if client is None or client_params != params:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=username,
            password=password,
            database=database,
        )
        _ch_local.client = client
        _ch_local.params = params
        with _init_lock:
            _ch_clients_created += 1
    return client


def _exec_rows(ch, sql, params=None):
    """Универсальный адаптер чтения строк для analytics_firm.db.Db и clickhouse_connect.Client."""
    if hasattr(ch, "rows"):
        return ch.rows(sql, params)
    return list(ch.query(sql, parameters=params).named_results())


def _exec_cmd(ch, sql, params=None):
    if hasattr(ch, "command"):
        return ch.command(sql, params) if hasattr(ch, "rows") else ch.command(sql, parameters=params)
    raise TypeError("Неподдерживаемый клиент ClickHouse")


def _ch_rows(client, sql, params=None):
    return list(client.query(sql, parameters=params).named_results())


def _ch_insert(client, table, columns, data):
    if data:
        client.insert(table, data, column_names=columns)


def _external_pg_params():
    dsn = os.getenv("PG_DSN", "").strip()
    if not dsn:
        return None
    try:
        params = psycopg2.extensions.parse_dsn(dsn)
    except Exception:
        return None
    if os.getenv("PG_EXTERNAL", "").strip().lower() in ("1", "true", "yes"):
        return params
    host = params.get("host", "")
    # На Linux/Proxmox PG_DSN указывает unix-сокет (host=/.../pgdata) -> pgserver.
    if host and not host.startswith("/"):
        return params
    return None


def _pg_connect_kwargs():
    global _pg_srv_instance
    params = _external_pg_params()
    db_name = os.getenv("PG_SERVICE_DB", PG_DB)
    if params is not None:
        conn_params = dict(params)
        conn_params["dbname"] = db_name
        return ("external", tuple(sorted(conn_params.items()))), conn_params
    # Ленивый импорт pgserver — только для Linux/Proxmox без внешнего TCP PG_DSN
    with _pg_lock:
        if _pg_srv_instance is None:
            import pgserver
            pg_data = os.getenv("PG_DATA", str(Path.home() / "advisory-stack" / "pgdata"))
            _pg_srv_instance = pgserver.get_server(pg_data, cleanup_mode=None)
        uri = _pg_srv_instance.get_uri(database=db_name)
    return ("pgserver", uri), {"dsn": uri}


def _get_pg_pool():
    global _pg_pool, _pg_pool_key, _pg_sem
    key, kwargs = _pg_connect_kwargs()
    if _pg_pool is not None and _pg_pool_key == key:
        return _pg_pool, _pg_sem
    with _pg_lock:
        if _pg_pool is not None and _pg_pool_key == key:
            return _pg_pool, _pg_sem
        if _pg_pool is not None:
            try:
                _pg_pool.closeall()
            except Exception:
                pass
        _pg_pool = psycopg2.pool.ThreadedConnectionPool(PG_POOL_MIN, PG_POOL_MAX, **kwargs)
        _pg_pool_key = key
        _pg_sem = threading.BoundedSemaphore(PG_POOL_MAX)
        return _pg_pool, _pg_sem


@contextmanager
def _pg_conn_ctx():
    """Берёт соединение из ThreadedConnectionPool под BoundedSemaphore (без PoolError при c=16..32)."""
    pool, sem = _get_pg_pool()
    sem.acquire()
    conn = None
    broken = False
    try:
        conn = pool.getconn()
        if conn.closed:
            pool.putconn(conn, close=True)
            conn = pool.getconn()
        yield conn
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        broken = True
        if conn is not None:
            try:
                if not conn.closed:
                    conn.rollback()
            except Exception:
                pass
        raise
    except Exception:
        if conn is not None:
            try:
                if not conn.closed:
                    conn.rollback()
            except Exception:
                pass
        raise
    finally:
        if conn is not None:
            try:
                pool.putconn(conn, close=(broken or bool(conn.closed)))
            except Exception:
                pass
        sem.release()


def _get_s3():
    global _s3_client, _s3_key, _bucket_verified
    key = (
        os.getenv("MINIO_ENDPOINT", "127.0.0.1:39010"),
        os.getenv("MINIO_USER", "testadmin"),
        os.getenv("MINIO_PASSWORD", "testpass123"),
    )
    if _s3_client is not None and _s3_key == key:
        return _s3_client
    with _s3_lock:
        if _s3_client is not None and _s3_key == key:
            return _s3_client
        http_client = urllib3.PoolManager(
            num_pools=4,
            maxsize=32,
            timeout=urllib3.Timeout(connect=5.0, read=30.0),
            retries=urllib3.Retry(total=1, backoff_factor=0.05),
        )
        _s3_client = Minio(key[0], key[1], key[2], secure=False, http_client=http_client)
        _s3_key = key
        _bucket_verified = False
        return _s3_client


def _ensure_bucket(s3):
    global _bucket_verified
    if _bucket_verified:
        return
    with _s3_lock:
        if not _bucket_verified:
            if not s3.bucket_exists(RAW_BUCKET):
                s3.make_bucket(RAW_BUCKET)
            _bucket_verified = True


def get_pools_info():
    """Возвращает текущее состояние пулов соединений, Materialized View и кэшей."""
    pg_open = 0
    pg_used = 0
    if _pg_pool is not None:
        pg_open = len(getattr(_pg_pool, "_pool", ())) + len(getattr(_pg_pool, "_used", ()))
        pg_used = len(getattr(_pg_pool, "_used", ()))
    with _twins_lock:
        twins_lengths = sorted(_twins_cache["by_length"].keys())
        twins_wm = _twins_cache["watermark"]
    return {
        "pg_pool": {
            "initialized": _pg_pool is not None,
            "minconn": PG_POOL_MIN,
            "maxconn": PG_POOL_MAX,
            "open_conns": pg_open,
            "in_use_conns": pg_used,
            "mode": _pg_pool_key[0] if _pg_pool_key else None,
        },
        "ch_pool": {
            "thread_local_clients_created": _ch_clients_created,
            "db_initialized": bool(_ch_db_ready),
        },
        "s3_client": {
            "initialized": _s3_client is not None,
            "bucket_verified": _bucket_verified,
        },
        "schema_optimizations_ready": _schema_ready,
        "caches": {
            "ref_ttl_sec": REF_CACHE_TTL,
            "ref_warm": _ref_cache["pairs"] is not None and time.monotonic() < _ref_cache["expires_at"],
            "sessions_warm": _sessions_cache["rows"] is not None,
            "twins_watermark": str(twins_wm) if twins_wm is not None else None,
            "twins_indexed_lengths": twins_lengths,
        },
    }


# ---------- ClickHouse Materialized View и управление кэшами ----------

def init_schema_optimizations(ch=None):
    """Идемпотентно создаёт SummingMergeTree + Materialized View mv_session_trade_counts.

    Безопасно для всех существующих таблиц и 15 тестов БД.
    """
    global _schema_ready
    client = ch if ch is not None else _get_ch()
    with _schema_lock:
        _exec_cmd(
            client,
            """
            CREATE TABLE IF NOT EXISTS agg_session_trade_counts (
                ticker_id UInt64,
                session_id UInt64,
                trades UInt64
            ) ENGINE = SummingMergeTree
            ORDER BY (ticker_id, session_id)
            """,
        )
        _exec_cmd(
            client,
            """
            CREATE MATERIALIZED VIEW IF NOT EXISTS mv_session_trade_counts
            TO agg_session_trade_counts
            AS
            SELECT ticker_id, session_id, count() AS trades
            FROM market_trades
            GROUP BY ticker_id, session_id
            """,
        )
        existing = int(_exec_rows(client, "SELECT count() AS n FROM agg_session_trade_counts")[0]["n"])
        if existing == 0:
            mt_total = int(_exec_rows(client, "SELECT count() AS n FROM market_trades")[0]["n"])
            if mt_total > 0:
                _exec_cmd(
                    client,
                    """
                    INSERT INTO agg_session_trade_counts
                    SELECT ticker_id, session_id, count() AS trades
                    FROM market_trades
                    GROUP BY ticker_id, session_id
                    """,
                )
        else:
            reset_sandbox_optimized(client)
        _schema_ready = True
    return {"table": "agg_session_trade_counts", "view": "mv_session_trade_counts", "ready": True}


def _ensure_schema_ready(client):
    if _schema_ready:
        return
    init_schema_optimizations(client)


def reset_sandbox_optimized(ch=None):
    """Синхронизирует agg_session_trade_counts для песочницы 20990103 (т.к. DELETE не триггерит MV)."""
    client = ch if ch is not None else _get_ch()
    try:
        has_tbl = int(
            _exec_rows(
                client,
                "SELECT count() AS n FROM system.tables "
                "WHERE database = currentDatabase() AND name = 'agg_session_trade_counts'",
            )[0]["n"]
        )
        if not has_tbl:
            return
        mt_sb = int(
            _exec_rows(
                client,
                "SELECT count() AS n FROM market_trades WHERE session_id = %(s)s",
                {"s": SANDBOX_SID},
            )[0]["n"]
        )
        mv_sb = int(
            _exec_rows(
                client,
                "SELECT coalesce(sum(trades), 0) AS n FROM agg_session_trade_counts WHERE session_id = %(s)s",
                {"s": SANDBOX_SID},
            )[0]["n"]
        )
        if mt_sb != mv_sb:
            _exec_cmd(
                client,
                "ALTER TABLE agg_session_trade_counts DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
                {"s": SANDBOX_SID},
            )
            if mt_sb > 0:
                _exec_cmd(
                    client,
                    """
                    INSERT INTO agg_session_trade_counts
                    SELECT ticker_id, session_id, count() AS trades
                    FROM market_trades
                    WHERE session_id = %(s)s
                    GROUP BY ticker_id, session_id
                    """,
                    {"s": SANDBOX_SID},
                )
    except Exception:
        pass


def invalidate_caches():
    """Сбрасывает все TTL/watermark-кэши и синхронизирует счётчик MV после reset/seed/set_status."""
    global _sandbox_ensured, _bucket_verified, _schema_ready
    with _ref_lock:
        _ref_cache["expires_at"] = 0.0
        _ref_cache["pairs"] = None
        _ref_cache["windows"] = None
    with _sessions_lock:
        _sessions_cache["watermark"] = None
        _sessions_cache["expires_at"] = 0.0
        _sessions_cache["rows"] = None
    with _twins_lock:
        _twins_cache["watermark"] = None
        _twins_cache["base"] = None
        _twins_cache["by_length"] = {}
    with _schema_lock:
        _sandbox_ensured = False
        _schema_ready = False
    with _s3_lock:
        _bucket_verified = False

    # Синхронизируем MV-таблицу счётчиков для песочницы, если CH доступен
    try:
        client = _get_ch()
        reset_sandbox_optimized(client)
    except Exception:
        pass


# ---------- вспомогательные функции ingest ----------

def _ensure_sandbox_cached(client):
    global _sandbox_ensured
    if _sandbox_ensured:
        return
    with _schema_lock:
        if _sandbox_ensured:
            return
        n = int(
            _ch_rows(
                client,
                "SELECT count() AS n FROM ref_sessions FINAL WHERE session_id = %(s)s",
                {"s": SANDBOX_SID},
            )[0]["n"]
        )
        if not n:
            # Создаём через стандартный load_reference с лёгким адаптером под clickhouse_connect.Client
            class _DbShim:
                def rows(self, sql, params=None):
                    return _ch_rows(client, sql, params)

                def insert(self, table, cols, data):
                    _ch_insert(client, table, cols, data)

            load_reference(
                _DbShim(),
                [
                    {
                        "session_id": SANDBOX_SID,
                        "session_date": SANDBOX_DAY,
                        "start_at": f"{SANDBOX_DAY}T10:00:00",
                        "end_at": f"{SANDBOX_DAY}T18:50:00",
                        "venue": "MOEX/TQBR (песочница)",
                        "status": "open",
                    }
                ],
                [
                    {
                        "session_id": SANDBOX_SID,
                        "ticker_id": 1,
                        "instrument_id": 1,
                        "ticker": "SBER",
                        "instrument_type": "stock",
                        "nominal_value": "3",
                        "currency": "SUR",
                        "lot_size": 1,
                        "tick_size": "0.01",
                    }
                ],
            )
            with _ref_lock:
                _ref_cache["expires_at"] = 0.0
        _sandbox_ensured = True


def _get_ref_cache(client):
    now = time.monotonic()
    with _ref_lock:
        if _ref_cache["pairs"] is not None and now < _ref_cache["expires_at"]:
            return _ref_cache["pairs"], _ref_cache["windows"]

    pairs = {
        (int(r["session_id"]), int(r["ticker_id"]))
        for r in _ch_rows(
            client,
            "SELECT session_id, ticker_id FROM ref_session_instruments FINAL "
            "WHERE trading_status != 'closed'",
        )
    }
    windows = {
        int(r["session_id"]): (
            r["start_at"].replace(tzinfo=None),
            r["end_at"].replace(tzinfo=None),
            r["status"],
        )
        for r in _ch_rows(
            client,
            "SELECT session_id, start_at, end_at, status FROM ref_sessions FINAL",
        )
    }
    with _ref_lock:
        _ref_cache["pairs"] = pairs
        _ref_cache["windows"] = windows
        _ref_cache["expires_at"] = time.monotonic() + REF_CACHE_TTL
    return pairs, windows


def _existing_ids_prefix(client, source_id, good_records, windows):
    """Префиксная дедупликация по PK (session_id, ticker_id, event_time, source_id, event_id) + pruning партиций."""
    if not good_records:
        return set()
    sids = tuple(sorted({r["session_id"] for _, r in good_records}))
    tids = tuple(sorted({r["ticker_id"] for _, r in good_records}))
    # Границы по окнам затронутых сессий: активирует PK-префикс и partition pruning toYYYYMM(event_time),
    # при этом гарантирует 100% отлов межпакетных дублей event_id внутри сессии даже при разном event_time.
    win_bounds = [windows[s] for s in sids if s in windows]
    if win_bounds:
        min_t = min(w[0] for w in win_bounds)
        max_t = max(w[1] for w in win_bounds)
    else:
        min_t = min(r["event_time"] for _, r in good_records)
        max_t = max(r["event_time"] for _, r in good_records)
    eids = tuple(dict.fromkeys(r["event_id"] for _, r in good_records))
    rows = _ch_rows(
        client,
        """
        SELECT DISTINCT event_id
        FROM market_trades
        WHERE session_id IN %(sids)s
          AND ticker_id IN %(tids)s
          AND event_time >= %(min_t)s
          AND event_time <= %(max_t)s
          AND source_id = %(s)s
          AND event_id IN %(ids)s
        """,
        {
            "sids": sids,
            "tids": tids,
            "min_t": min_t,
            "max_t": max_t,
            "s": source_id,
            "ids": eids,
        },
    )
    return {r["event_id"] for r in rows}


def _classify_rows_fast(client, source_id, raw_rows):
    """Однопроходная валидация + префиксная дедупликация (с использованием TTL-кэша справочников)."""
    pairs, windows = _get_ref_cache(client)
    verdicts = []
    good = []
    for n, raw in enumerate(raw_rows):
        try:
            if not isinstance(raw, dict):
                raise Reject("bad_record")
            rec = validate_trade(raw)
            if rec["source_id"] != source_id:
                raise Reject("foreign_source")
            if (rec["session_id"], rec["ticker_id"]) not in pairs:
                raise Reject("ticker_not_admitted_to_session")
            if rec["session_id"] not in windows:
                raise Reject("unknown_session")
            start, end, status = windows[rec["session_id"]]
            if status == "closed":
                raise Reject("session_closed")
            if not start <= rec["event_time"] <= end:
                raise Reject("outside_session_hours")
            good.append((n, rec))
        except Reject as e:
            verdicts.append({"n": n, "verdict": "rejected", "rule": e.rule})

    seen = _existing_ids_prefix(client, source_id, good, windows)
    fresh = []
    for n, rec in good:
        eid = rec["event_id"]
        if eid in seen:
            verdicts.append({"n": n, "verdict": "duplicate", "rule": None})
        else:
            seen.add(eid)
            fresh.append(rec)
            verdicts.append({"n": n, "verdict": "accepted", "rule": None})
    verdicts.sort(key=lambda v: v["n"])
    return verdicts, fresh


def _redact(row):
    return {k: ("***" if k in FORBIDDEN_FIELDS else v) for k, v in row.items()}


def _archive_raw_fast(s3, batch_id, rows):
    body = "\n".join(
        json.dumps(_redact(r), default=str, ensure_ascii=False) for r in rows
    ).encode("utf-8")
    _ensure_bucket(s3)
    key = f"{batch_id}.jsonl"
    s3.put_object(RAW_BUCKET, key, io.BytesIO(body), len(body), "application/x-ndjson")
    return key


def _parse_ingest_payload(payload):
    """Разбор JSON/списка/ISS-таблицы идентично service.sandbox.parse."""
    from service import sandbox
    return sandbox.parse(payload)


def _rebuild_candles_incremental(client, fresh_records, compact=False):
    """Инкрементальный пересчёт свечей agg_ohlcv_1m ТОЛЬКО по затронутым минутам текущего батча."""
    if not fresh_records:
        return {"n": 0}
    sids = tuple(sorted({r["session_id"] for r in fresh_records}))
    tids = tuple(sorted({r["ticker_id"] for r in fresh_records}))
    mins = sorted({r["event_time"].replace(second=0, microsecond=0) for r in fresh_records})
    min_m = mins[0]
    max_m_excl = mins[-1] + timedelta(minutes=1)
    client.command(
        """
        INSERT INTO agg_ohlcv_1m
        SELECT ticker_id, session_id, toStartOfMinute(event_time) AS minute,
               argMin(price, (event_time, event_id)),
               max(price), min(price),
               argMax(price, (event_time, event_id)),
               sum(quantity), count(),
               CAST(sum(toDecimal128(price, 8) * quantity) AS Decimal(30, 8)),
               now64(3)
        FROM market_trades
        WHERE session_id IN %(sids)s
          AND ticker_id IN %(tids)s
          AND event_time >= %(min_m)s
          AND event_time < %(max_m)s
          AND toStartOfMinute(event_time) IN %(mins)s
        GROUP BY ticker_id, session_id, minute
        """,
        parameters={
            "sids": sids,
            "tids": tids,
            "min_m": min_m,
            "max_m": max_m_excl,
            "mins": tuple(mins),
        },
    )
    if compact:
        return {"n": len(mins), "incremental_minutes": len(mins)}
    c = _ch_rows(
        client,
        """
        SELECT count() AS n, sum(volume) AS v, min(low) AS lo, max(high) AS hi,
               argMin(open, minute) AS o, argMax(close, minute) AS c
        FROM agg_ohlcv_1m FINAL
        WHERE session_id = %(s)s
        """,
        {"s": SANDBOX_SID},
    )[0]
    return c if c["n"] else {"n": 0}


# ---------- 1. Оптимизированный ingest ----------

def ingest_optimized(payload, dry=False, candles=False, compact=False):
    """Оптимизированный приём пакета сделок (100% эквивалентен baseline по контракту и валидации)."""
    from service import sandbox

    client = _get_ch()
    _ensure_schema_ready(client)
    _ensure_sandbox_cached(client)

    raw = _parse_ingest_payload(payload)
    verdicts, fresh = _classify_rows_fast(client, SANDBOX_SOURCE, raw)

    rejects = [(v["n"], v["rule"]) for v in verdicts if v["verdict"] == "rejected"]
    dups = sum(1 for v in verdicts if v["verdict"] == "duplicate")
    summary_dict = {"accepted": len(fresh), "duplicate": dups, "rejected": len(rejects)}

    if dry:
        return {
            "rows": [] if compact else sandbox.verdict_rows(raw, verdicts),
            "summary": summary_dict,
            "engine": "optimized",
        }

    # Уникальный batch_id без миллисекундных коллизий
    batch_id = f"sandbox-{uuid.uuid4().hex[:16]}"
    s3 = _get_s3()
    key = _archive_raw_fast(s3, batch_id, raw)

    # Запись в ClickHouse (на thread-local keep-alive клиенте)
    now = datetime.utcnow()
    if fresh:
        _ch_insert(client, "market_trades", list(TRADE_FIELDS), [[r[c] for c in TRADE_FIELDS] for r in fresh])
    if rejects:
        _ch_insert(
            client,
            "ingest_rejects",
            ["batch_id", "row_no", "rule", "logged_at"],
            [[batch_id, n, rule, now] for n, rule in rejects],
        )
    _ch_insert(
        client,
        "ingest_batches",
        ["batch_id", "source_id", "accepted", "duplicates", "rejected", "loaded_at"],
        [[batch_id, SANDBOX_SOURCE, len(fresh), dups, len(rejects), now]],
    )

    # Запись в PostgreSQL через пул (короткая транзакция, 1x execute_values вместо N+1)
    with _pg_conn_ctx() as pg:
        with pg.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingest_jobs (batch_id, source_id, raw_object, accepted, duplicates, rejected)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (batch_id) DO NOTHING
                """,
                (batch_id, SANDBOX_SOURCE, key, len(fresh), dups, len(rejects)),
            )
            if rejects:
                psycopg2.extras.execute_values(
                    cur,
                    "INSERT INTO quarantine (batch_id, row_no, rule) VALUES %s ON CONFLICT DO NOTHING",
                    [(batch_id, row_no, rule) for row_no, rule in rejects],
                )
        pg.commit()

    candles_out = None
    if candles:
        candles_out = _rebuild_candles_incremental(client, fresh, compact=compact)

    quarantine_out = [{"row": n + 1, "rule": rule} for n, rule in rejects]
    batch_result = {
        "skipped_batch": False,
        "accepted": len(fresh),
        "duplicates": dups,
        "rejected": len(rejects),
        "reject_rules": [r for _, r in rejects],
    }
    return {
        "batch": batch_id,
        "rows": [] if compact else sandbox.verdict_rows(raw, verdicts),
        "summary": summary_dict,
        "quarantine": quarantine_out,
        "before": None,
        "after": None,
        "candles": candles_out,
        "batch_result": batch_result,
        "engine": "optimized",
    }


# ---------- 2. Оптимизированные сводки: sessions, butterfly, tables ----------

def _agg_watermark(client):
    r = _ch_rows(client, "SELECT count() AS n, max(computed_at) AS ts FROM agg_ohlcv_1m")[0]
    return (int(r["n"]), r["ts"])


def market_sessions_optimized(ticker_id=None):
    """Сессии со счётчиком сделок из Materialized View agg_session_trade_counts (без скана market_trades)."""
    client = _get_ch()
    _ensure_schema_ready(client)

    wm = _agg_watermark(client)
    now = time.monotonic()
    with _sessions_lock:
        if (
            _sessions_cache["rows"] is not None
            and _sessions_cache["watermark"] == wm
            and now < _sessions_cache["expires_at"]
        ):
            base_rows = _sessions_cache["rows"]
        else:
            base_rows = None

    if base_rows is None:
        base_rows = _ch_rows(
            client,
            """
            SELECT a.ticker_id AS ticker_id, a.session_id AS session_id, any(i.ticker) AS ticker,
                   any(s.session_date) AS session_date, count() AS minutes,
                   min(a.minute) AS first_minute, max(a.minute) AS last_minute
            FROM agg_ohlcv_1m AS a FINAL
            INNER JOIN ref_session_instruments AS i FINAL
                ON a.session_id = i.session_id AND a.ticker_id = i.ticker_id
            INNER JOIN ref_sessions AS s FINAL ON a.session_id = s.session_id
            GROUP BY a.ticker_id, a.session_id
            ORDER BY session_date DESC, a.ticker_id, a.session_id DESC
            """,
        )
        with _sessions_lock:
            _sessions_cache["watermark"] = wm
            _sessions_cache["expires_at"] = time.monotonic() + REF_CACHE_TTL
            _sessions_cache["rows"] = base_rows

    # Мгновенное чтение счётчиков сделок из SummingMergeTree (вместо full-scan market_trades)
    if ticker_id is not None:
        tid = int(ticker_id)
        trade_rows = _ch_rows(
            client,
            "SELECT ticker_id, session_id, sum(trades) AS trades "
            "FROM agg_session_trade_counts WHERE ticker_id = %(t)s "
            "GROUP BY ticker_id, session_id",
            {"t": tid},
        )
        filtered = [r for r in base_rows if int(r["ticker_id"]) == tid]
    else:
        trade_rows = _ch_rows(
            client,
            "SELECT ticker_id, session_id, sum(trades) AS trades "
            "FROM agg_session_trade_counts GROUP BY ticker_id, session_id",
        )
        filtered = base_rows

    trades_map = {(int(r["ticker_id"]), int(r["session_id"])): int(r["trades"]) for r in trade_rows}
    out = []
    for r in filtered:
        row_copy = dict(r)
        row_copy["trades"] = trades_map.get((int(r["ticker_id"]), int(r["session_id"])), 0)
        out.append(row_copy)
    return out


def butterfly_effect_optimized(ticker_id, session_id, start=None, end=None, top_percent=1):
    """SQL push-down расчёт VWAP и топ-сделок целиком в ClickHouse (<=30 строк в Python)."""
    start_dt = market_analysis._parse_time(start, "start")
    end_dt = market_analysis._parse_time(end, "end")
    top_percent = float(top_percent)
    if not 0 < top_percent <= 50:
        raise ValueError("Доля крупнейших сделок должна быть больше 0 и не больше 50%")
    if start_dt and end_dt and start_dt > end_dt:
        raise ValueError("Начало интервала не может быть позже конца")

    tid = int(ticker_id)
    sid = int(session_id)
    conditions = ["ticker_id = %(t)s", "session_id = %(s)s"]
    params = {"t": tid, "s": sid}
    if start_dt is not None:
        conditions.append("event_time >= %(start)s")
        params["start"] = start_dt
    if end_dt is not None:
        conditions.append("event_time <= %(end)s")
        params["end"] = end_dt
    where_sql = " AND ".join(conditions)

    client = _get_ch()

    # Запрос 1: общие агрегаты в ClickHouse (1 строка)
    agg = _ch_rows(
        client,
        f"""
        SELECT count() AS cnt,
               sum(quantity) AS total_qty,
               sum(CAST(toDecimal128(price, 8) * quantity AS Decimal(30, 8))) AS total_turnover,
               min(event_time) AS min_t,
               max(event_time) AS max_t
        FROM market_trades
        WHERE {where_sql}
        """,
        params,
    )[0]
    cnt = int(agg["cnt"])
    if cnt == 0:
        raise ValueError("В выбранном интервале нет сделок")

    total_qty = int(agg["total_qty"])
    total_turnover = Decimal(str(agg["total_turnover"]))
    top_n = max(1, math.ceil(cnt * top_percent / 100.0))

    # Запрос 2 (только <= 30 строк для UI)
    top30_n = min(top_n, 30)
    top30_rows = _ch_rows(
        client,
        f"""
        SELECT event_id, event_time, price, quantity,
               CAST(toDecimal128(price, 8) * quantity AS Decimal(30, 8)) AS turnover
        FROM market_trades
        WHERE {where_sql}
        ORDER BY turnover DESC, event_time ASC, event_id ASC
        LIMIT %(top30)s
        """,
        {**params, "top30": top30_n},
    )

    if top_n <= 30:
        # Все top_n строк уже получены — 3-й запрос не нужен!
        top_qty = sum(int(r["quantity"]) for r in top30_rows)
        top_turnover = sum((Decimal(str(r["turnover"])) for r in top30_rows), Decimal(0))
    else:
        # Запрос 3: SQL push-down агрегат по top_n крупнейших сделок (1 строка)
        top_agg = _ch_rows(
            client,
            f"""
            SELECT sum(quantity) AS top_qty,
                   sum(turnover) AS top_turnover
            FROM (
                SELECT quantity,
                       CAST(toDecimal128(price, 8) * quantity AS Decimal(30, 8)) AS turnover
                FROM market_trades
                WHERE {where_sql}
                ORDER BY turnover DESC, event_time ASC, event_id ASC
                LIMIT %(top_n)s
            )
            """,
            {**params, "top_n": top_n},
        )[0]
        top_qty = int(top_agg["top_qty"])
        top_turnover = Decimal(str(top_agg["top_turnover"]))

    rest_qty = total_qty - top_qty
    rest_turnover = total_turnover - top_turnover
    vwap = total_turnover / total_qty
    without = rest_turnover / rest_qty if rest_qty else None

    return {
        "ticker_id": tid,
        "session_id": sid,
        "start": agg["min_t"].replace(tzinfo=None),
        "end": agg["max_t"].replace(tzinfo=None),
        "trade_count": cnt,
        "top_percent": top_percent,
        "top_count": top_n,
        "vwap": float(vwap),
        "without_top_vwap": float(without) if without is not None else None,
        "difference": float(vwap - without) if without is not None else None,
        "difference_pct": float((vwap / without - 1) * 100) if without else None,
        "turnover": float(total_turnover),
        "top_turnover": float(top_turnover),
        "top_turnover_share_pct": float(top_turnover / total_turnover * 100),
        "top_quantity_share_pct": float(Decimal(top_qty) / total_qty * 100),
        "top_trades": [
            {
                "event_id": r["event_id"],
                "event_time": r["event_time"],
                "price": float(r["price"]),
                "quantity": int(r["quantity"]),
                "turnover": float(r["turnover"]),
            }
            for r in top30_rows
        ],
        "disclaimer": "Показан вклад сделок в рассчитанную статистику, а не модель рынка без этих сделок.",
    }


def tables_summary_optimized(pg_tables=None, ch_tables=None):
    """Быстрая сводка таблиц: 1 UNION ALL запрос в PostgreSQL + 1 запрос к system.parts в ClickHouse."""
    # 1. PostgreSQL: один UNION ALL вместо 16 последовательных SELECT count(*)
    with _pg_conn_ctx() as pg:
        with pg.cursor() as cur:
            if pg_tables is None:
                cur.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'public' ORDER BY 1"
                )
                pg_names = [r[0] for r in cur.fetchall()]
            else:
                pg_names = sorted(str(n) for n in pg_tables)

            if pg_names:
                union_sql = " UNION ALL ".join(
                    f'SELECT %s AS name, count(*) AS rows FROM "{name.replace(chr(34), chr(34) * 2)}"'
                    for name in pg_names
                )
                cur.execute(union_sql, tuple(pg_names))
                pg_map = {r[0]: int(r[1]) for r in cur.fetchall()}
                out_pg = [{"name": n, "rows": pg_map.get(n, 0)} for n in pg_names]
            else:
                out_pg = []

    # 2. ClickHouse: 1 метаданный запрос к system.tables + system.parts
    client = _get_ch()
    ch_rows = _ch_rows(
        client,
        """
        SELECT t.name AS name, t.engine AS engine, coalesce(p.rows, 0) AS rows
        FROM (
            SELECT name, engine
            FROM system.tables
            WHERE database = currentDatabase()
        ) AS t
        LEFT JOIN (
            SELECT table, sum(rows) AS rows
            FROM system.parts
            WHERE database = currentDatabase() AND active = 1
            GROUP BY table
        ) AS p ON t.name = p.table
        ORDER BY t.name
        """,
    )
    ch_map = {r["name"]: int(r["rows"]) for r in ch_rows}
    # MaterializedView TO agg_session_trade_counts хранит данные в целевой таблице
    if "mv_session_trade_counts" in ch_map and "agg_session_trade_counts" in ch_map:
        ch_map["mv_session_trade_counts"] = ch_map["agg_session_trade_counts"]

    if ch_tables is None:
        out_ch = [{"name": r["name"], "rows": ch_map[r["name"]]} for r in ch_rows]
    else:
        out_ch = [{"name": str(n), "rows": ch_map.get(str(n), 0)} for n in sorted(ch_tables)]

    return {"pg": out_pg, "ch": out_ch}


# ---------- 3. Оптимизированный поиск двойников (Watermark-индекс + точный Lower-Bound Pruning) ----------

def _load_twins_base(client):
    """Загружает agg_ohlcv_1m FINAL и справочник тикеров один раз на watermark."""
    all_rows = _ch_rows(
        client,
        "SELECT * FROM agg_ohlcv_1m FINAL ORDER BY ticker_id, session_id, minute",
    )
    try:
        t_rows = _ch_rows(
            client,
            "SELECT ticker_id, any(ticker) AS ticker "
            "FROM ref_session_instruments FINAL GROUP BY ticker_id",
        )
        ticker_names = {int(r["ticker_id"]): str(r["ticker"]).strip() for r in t_rows if r.get("ticker")}
    except Exception:
        ticker_names = {}

    sessions = {}
    for row in all_rows:
        tid = int(row["ticker_id"])
        sid = int(row["session_id"])
        m = row["minute"].replace(tzinfo=None)
        pub = {
            "minute": m,
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
            "volume": int(row["volume"]),
            "trade_count": int(row["trade_count"]),
            "turnover": float(row["turnover"]),
        }
        sessions.setdefault((tid, sid), []).append(pub)

    # Предвычисляем массивы и префиксные суммы объёмов для O(1) volume_ratio
    session_data = {}
    for key, candles in sessions.items():
        minutes = [c["minute"] for c in candles]
        opens = [c["open"] for c in candles]
        highs = [c["high"] for c in candles]
        lows = [c["low"] for c in candles]
        closes = [c["close"] for c in candles]
        volumes = [c["volume"] for c in candles]
        prefix_vol = [0]
        acc = 0
        for v in volumes:
            acc += v
            prefix_vol.append(acc)
        session_data[key] = {
            "candles": candles,
            "minutes": minutes,
            "opens": opens,
            "highs": highs,
            "lows": lows,
            "closes": closes,
            "volumes": volumes,
            "prefix_vol": prefix_vol,
        }
    return {"sessions": session_data, "ticker_names": ticker_names}


def _vol_ratio_fast(prefix_vol, start, length):
    current = prefix_vol[start + length] - prefix_vol[start]
    prev_start = 0 if start < length else start - length
    previous = prefix_vol[start] - prefix_vol[prev_start]
    return round(current / previous, 4) if previous else None


def _paa4(vec):
    """4-блочная Piecewise Aggregate Approximation (суммы 4 четвертей) для точной нижней границы по Коши–Шварцу."""
    L = len(vec)
    q1 = L // 4
    q2 = L // 2
    q3 = (3 * L) // 4
    return (
        sum(vec[0:q1]),
        sum(vec[q1:q2]),
        sum(vec[q2:q3]),
        sum(vec[q3:L]),
    )


def _paa4_weights(L):
    q1 = L // 4
    q2 = L // 2
    q3 = (3 * L) // 4
    return (1.0 / q1, 1.0 / (q2 - q1), 1.0 / (q3 - q2), 1.0 / (L - q3))


def _build_length_index(base, length):
    """Предвычисляет все непрерывные окна длины length, сгруппированные по ticker_id и отсортированные по end_at."""
    by_tid = {}
    for (tid, sid), sd in base["sessions"].items():
        minutes = sd["minutes"]
        n = len(minutes)
        if n < length:
            continue
        opens = sd["opens"]
        highs = sd["highs"]
        lows = sd["lows"]
        closes = sd["closes"]
        volumes = sd["volumes"]
        prefix_vol = sd["prefix_vol"]

        run_len = 0
        prev_min = None
        tid_list = by_tid.setdefault(tid, [])

        for idx in range(n):
            cur_min = minutes[idx]
            if prev_min is not None and (cur_min - prev_min).total_seconds() == 60:
                run_len += 1
            else:
                run_len = 1
            prev_min = cur_min
            if run_len < length:
                continue

            start = idx - length + 1
            base_open = opens[start]
            if base_open <= 0.0:
                continue
            inv_base = 1.0 / base_open
            win_vols = volumes[start:idx + 1]
            typical = max(float(median(win_vols)), 1.0)
            inv_typ = 1.0 / typical

            price_vec = tuple(closes[k] * inv_base - 1.0 for k in range(start, idx + 1))
            vol_vec = tuple(math.log1p(v * inv_typ) for v in win_vols)
            rng_vec = tuple((highs[k] - lows[k]) * inv_base for k in range(start, idx + 1))

            # Предвычисления для O(L) корреляции Пирсона
            p_mean = sum(price_vec) / length
            p_centered = tuple(x - p_mean for x in price_vec)
            p_sxx = sum(x * x for x in p_centered)

            end_close = closes[idx]
            ret = round(end_close * inv_base - 1.0, 8)
            vol_ratio = _vol_ratio_fast(prefix_vol, start, length)

            future_avail = min(30, n - (idx + 1))
            outcomes = {}
            if end_close > 0.0:
                for h in (5, 15, 30):
                    if future_avail >= h:
                        outcomes[str(h)] = round(closes[idx + h] / end_close - 1.0, 8)

            # Храним компактный кортеж окна (включая 4-блочную PAA для O(4) точной нижней границы)
            p0, p1, p2, p3 = _paa4(price_vec)
            tid_list.append((
                cur_min,            # 0: end_at
                minutes[start],     # 1: start_at
                tid,                # 2: ticker_id
                sid,                # 3: session_id
                start,              # 4: start_idx в session_data['candles']
                price_vec,          # 5
                vol_vec,            # 6
                rng_vec,            # 7
                p_centered,         # 8
                p_sxx,              # 9
                ret,                # 10
                vol_ratio,          # 11
                outcomes,           # 12
                p0,                 # 13: PAA блок 0
                p1,                 # 14: PAA блок 1
                p2,                 # 15: PAA блок 2
                p3,                 # 16: PAA блок 3
            ))

    # Сортируем по end_at внутри каждого тикера для мгновенного bisect по target_start
    end_times_by_tid = {}
    for tid, lst in by_tid.items():
        lst.sort(key=lambda w: (w[0], w[3]))
        end_times_by_tid[tid] = [w[0] for w in lst]
    return {"by_tid": by_tid, "end_times": end_times_by_tid}


def _get_twins_index(client, length):
    wm = _agg_watermark(client)
    with _twins_lock:
        if _twins_cache["watermark"] == wm and _twins_cache["base"] is not None:
            base = _twins_cache["base"]
            l_idx = _twins_cache["by_length"].get(length)
            if l_idx is not None:
                return base, l_idx

    # Перестраиваем базовый снимок только при изменении watermark (или первом вызове)
    with _twins_lock:
        if _twins_cache["watermark"] != wm or _twins_cache["base"] is None:
            base = _load_twins_base(client)
            _twins_cache["watermark"] = wm
            _twins_cache["base"] = base
            _twins_cache["by_length"] = {}
        else:
            base = _twins_cache["base"]

        l_idx = _twins_cache["by_length"].get(length)
        if l_idx is None:
            l_idx = _build_length_index(base, length)
            _twins_cache["by_length"][length] = l_idx
        return base, l_idx


def _extract_target_from_base(base, ticker_id, session_id, end_dt, length):
    sd = base["sessions"].get((ticker_id, session_id))
    if not sd or not sd["minutes"]:
        if end_dt is None:
            raise ValueError("В выбранной сессии нет минутных свечей")
        raise ValueError(f"До выбранного момента есть только 0 свечей, нужно {length}")

    minutes = sd["minutes"]
    if end_dt is None:
        end_pos = len(minutes) - 1
    else:
        # Находим последний индекс с minute <= end_dt
        pos = bisect_left(minutes, end_dt)
        if pos < len(minutes) and minutes[pos] == end_dt:
            end_pos = pos
        else:
            end_pos = pos - 1

    avail = end_pos + 1
    if avail < length:
        raise ValueError(f"До выбранного момента есть только {max(0, avail)} свечей, нужно {length}")

    start_pos = end_pos - length + 1
    t_minutes = minutes[start_pos:end_pos + 1]
    if any((b - a).total_seconds() != 60 for a, b in zip(t_minutes, t_minutes[1:])):
        raise ValueError("В выбранном участке есть пропущенные минуты; нужен непрерывный интервал")

    opens = sd["opens"]
    highs = sd["highs"]
    lows = sd["lows"]
    closes = sd["closes"]
    volumes = sd["volumes"]

    base_open = opens[start_pos]
    inv_base = 1.0 / base_open
    win_vols = volumes[start_pos:end_pos + 1]
    typical = max(float(median(win_vols)), 1.0)
    inv_typ = 1.0 / typical

    t_price = tuple(closes[k] * inv_base - 1.0 for k in range(start_pos, end_pos + 1))
    t_vol = tuple(math.log1p(v * inv_typ) for v in win_vols)
    t_rng = tuple((highs[k] - lows[k]) * inv_base for k in range(start_pos, end_pos + 1))

    t_mean = sum(t_price) / length
    t_centered = tuple(x - t_mean for x in t_price)
    t_sxx = sum(x * x for x in t_centered)

    return {
        "start_pos": start_pos,
        "end_pos": end_pos,
        "start_at": t_minutes[0],
        "end_at": t_minutes[-1],
        "price_vec": t_price,
        "vol_vec": t_vol,
        "rng_vec": t_rng,
        "p_centered": t_centered,
        "p_sxx": t_sxx,
        "return": round(closes[end_pos] * inv_base - 1.0, 8),
        "volume_ratio": _vol_ratio_fast(sd["prefix_vol"], start_pos, length),
        "candles": sd["candles"][start_pos:end_pos + 1],
    }


def find_twins_optimized(
    ticker_id,
    session_id,
    end=None,
    length=20,
    limit=market_analysis.MAX_MATCHES,
    mode="self",
    confidence=0.95,
):
    """Оптимизированный поиск двойников (Watermark-индекс + математически точный Lower-Bound Pruning).

    Возвращает результат, 100% математически эквивалентный market_analysis.find_twins(...).
    """
    ticker_id = int(ticker_id)
    session_id = int(session_id)
    length = int(length)
    limit = int(limit)
    if not market_analysis.MIN_WINDOW <= length <= market_analysis.MAX_WINDOW:
        raise ValueError(
            f"Длина участка должна быть от {market_analysis.MIN_WINDOW} до {market_analysis.MAX_WINDOW} минут"
        )
    if not 1 <= limit <= market_analysis.MAX_LIMIT:
        raise ValueError(f"Количество аналогов должно быть от 1 до {market_analysis.MAX_LIMIT}")
    mode = str(mode or "self").strip().lower()
    if mode not in market_analysis.MODES:
        raise ValueError("Режим поиска должен быть 'self', 'twins' или 'all'")
    confidence_level = stats_ci.normalize_confidence(confidence)
    end_dt = market_analysis._parse_time(end, "end")

    client = _get_ch()
    base, l_idx = _get_twins_index(client, length)
    target = _extract_target_from_base(base, ticker_id, session_id, end_dt, length)

    target_start = target["start_at"]
    t_price = target["price_vec"]
    t_vol = target["vol_vec"]
    t_rng = target["rng_vec"]
    t_centered = target["p_centered"]
    t_sxx = target["p_sxx"]

    by_tid = l_idx["by_tid"]
    end_times = l_idx["end_times"]
    if mode == "self":
        candidate_tids = [ticker_id] if ticker_id in by_tid else []
    elif mode == "twins":
        candidate_tids = [t for t in by_tid if t != ticker_id]
    else:
        candidate_tids = list(by_tid.keys())

    # Коэффициенты квадрата дистанции:
    # d^2 = (0.60 / 0.01^2) * sp/L + (0.25 / 0.50^2) * sv/L + (0.15 / 0.005^2) * sr/L
    #     = (6000/L) * sp + (1/L) * sv + (6000/L) * sr
    inv_L = 1.0 / length
    coef_p = 6000.0 * inv_L
    coef_r = 6000.0 * inv_L

    # Этап 1: O(4) точная нижняя граница по 4-блочной PAA (неравенство Коши–Шварца:
    # coef_p * sum((P_b - Q_b)^2 / k_b) <= coef_p * sp <= distance^2) — без перебора всех L точек!
    tp0, tp1, tp2, tp3 = _paa4(t_price)
    w0, w1, w2, w3 = _paa4_weights(length)
    cw0, cw1, cw2, cw3 = coef_p * w0, coef_p * w1, coef_p * w2, coef_p * w3

    lb_heap = []
    seq_id = 0
    for cand_tid in candidate_tids:
        cutoff = bisect_left(end_times[cand_tid], target_start)
        if cutoff == 0:
            continue
        wins = by_tid[cand_tid]
        for i in range(cutoff):
            w = wins[i]
            d0 = tp0 - w[13]
            d1 = tp1 - w[14]
            d2 = tp2 - w[15]
            d3 = tp3 - w[16]
            lb2 = cw0 * d0 * d0 + cw1 * d1 * d1 + cw2 * d2 * d2 + cw3 * d3 * d3
            # stage=0 -> нижняя граница по 4-блочной PAA; stage=1 -> уточнённая по полному price_rmse
            lb_heap.append((lb2, 0, w[1], cand_tid, seq_id, w, 0.0))
            seq_id += 1

    # O(N) построение min-кучи без полной сортировки
    heapq.heapify(lb_heap)

    # Этап 2: Иерархический Best-First Lower-Bound Pruning (100% эквивалентен полному перебору!)
    eval_heap = []
    selected = []
    selected_by_tid = {}

    while len(selected) < limit and (lb_heap or eval_heap):
        while lb_heap and (
            not eval_heap or math.sqrt(lb_heap[0][0]) <= eval_heap[0][0] + 1e-6
        ):
            _, stage, start_at, cand_tid, item_seq, w, sp = heapq.heappop(lb_heap)
            if stage == 0:
                cp = w[5]
                sp = 0.0
                for a, b in zip(t_price, cp):
                    d = a - b
                    sp += d * d
                p_lb2 = coef_p * sp
                if eval_heap and math.sqrt(p_lb2) > eval_heap[0][0] + 1e-6:
                    heapq.heappush(lb_heap, (p_lb2, 1, start_at, cand_tid, item_seq, w, sp))
                    continue

            cv = w[6]
            sv = 0.0
            for a, b in zip(t_vol, cv):
                d = a - b
                sv += d * d
            cr = w[7]
            sr = 0.0
            for a, b in zip(t_rng, cr):
                d = a - b
                sr += d * d

            dist_raw = math.sqrt(coef_p * sp + inv_L * sv + coef_r * sr)
            dist_r = round(dist_raw, 6)
            price_rmse = math.sqrt(sp * inv_L)
            vol_rmse = math.sqrt(sv * inv_L)
            rng_rmse = math.sqrt(sr * inv_L)
            sim = {
                "score": round(100.0 / (1.0 + dist_raw), 2),
                "distance": dist_r,
                "price_rmse": round(price_rmse, 8),
                "volume_rmse": round(vol_rmse, 8),
                "volatility_rmse": round(rng_rmse, 8),
            }
            heapq.heappush(eval_heap, (dist_r, start_at, cand_tid, item_seq, w, sim))

        if not eval_heap:
            break

        dist_r, start_at, cand_tid, _, w, sim = heapq.heappop(eval_heap)
        end_at = w[0]
        intervals = selected_by_tid.get(cand_tid)
        if intervals and any(start_at <= m_end and end_at >= m_start for m_start, m_end in intervals):
            continue
        selected.append((w, sim))
        selected_by_tid.setdefault(cand_tid, []).append((start_at, end_at))

    ticker_names = base["ticker_names"]
    target_ticker = ticker_names.get(ticker_id, str(ticker_id))
    sessions = base["sessions"]

    matches = []
    for w, sim in selected:
        end_at, start_at, cand_tid, sid, start_idx = w[0], w[1], w[2], w[3], w[4]
        c_centered, c_sxx = w[8], w[9]
        if t_sxx <= 1e-30 or c_sxx <= 1e-30:
            pr = None
        else:
            sxy = sum(a * b for a, b in zip(t_centered, c_centered))
            r_val = max(-1.0, min(1.0, sxy / math.sqrt(t_sxx * c_sxx)))
            pr = round(r_val, 6)
        sd_cand = sessions[(cand_tid, sid)]
        matches.append({
            "ticker_id": cand_tid,
            "ticker": ticker_names.get(cand_tid, str(cand_tid)),
            "is_same_ticker": cand_tid == ticker_id,
            "session_id": sid,
            "start": start_at,
            "end": end_at,
            "return": w[10],
            "volume_ratio": w[11],
            "outcomes": dict(w[12]),
            "candles": sd_cand["candles"][start_idx:start_idx + length + 30],
            "pearson_r": pr,
            **sim,
        })

    horizons = {}
    for h in ("5", "15", "30"):
        vals = [m["outcomes"][h] for m in matches if h in m["outcomes"]]
        weights = [m["score"] for m in matches if h in m["outcomes"]]
        horizons[h] = stats_ci.summarize_horizon(vals, weights=weights, confidence=confidence_level)
    trajectory = stats_ci.build_trajectory(matches, length, confidence=confidence_level, max_horizon=30)
    verdict = stats_ci.build_verdict(horizons, matches, confidence=confidence_level)

    conf_pct = int(round(confidence_level * 100))
    return {
        "ticker_id": ticker_id,
        "ticker": target_ticker,
        "session_id": session_id,
        "length": length,
        "limit": limit,
        "mode": mode,
        "confidence_level": confidence_level,
        "target": {
            "ticker_id": ticker_id,
            "ticker": target_ticker,
            "start": target["start_at"],
            "end": target["end_at"],
            "return": target["return"],
            "volume_ratio": target["volume_ratio"],
            "candles": target["candles"],
        },
        "matches": matches,
        "confidence": {
            "level": confidence_level,
            "alpha": round(1.0 - confidence_level, 6),
            "n_matches": len(matches),
            "horizons": horizons,
            "trajectory": trajectory,
            "verdict": verdict,
        },
        "method": (
            f"Режим: {market_analysis._MODE_DESCRIPTIONS[mode]}; сходство: 60% траектория цены, "
            f"25% относительный объём, 15% диапазон свечей (RMSE) и корреляция Пирсона; "
            f"проверка достоверности: двусторонний {conf_pct}% t-интервал Стьюдента (H0: μ = 0), без нейросети"
        ),
        "disclaimer": (
            "Исторические аналоги и доверительный интервал оценивают статистическую устойчивость "
            "прошлых исходов, но не являются прогнозом или гарантией будущей доходности."
        ),
    }
