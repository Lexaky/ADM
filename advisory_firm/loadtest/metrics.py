"""Расчёт статистики нагрузочного тестирования, сбор телеметрии CH/PG/MinIO/Docker и очистка песочницы."""
import json
import math
import os
import platform
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import datetime, timezone

import clickhouse_connect
import psycopg2
import urllib3
from minio import Minio
from minio.deleteobjects import DeleteObject

from .generator import SANDBOX_SESSION_ID

RAW_BUCKET = "raw-market"
DEFAULT_CH_HOST = os.getenv("CH_HOST", "127.0.0.1")
DEFAULT_CH_PORT = int(os.getenv("CH_PORT", "8124"))
DEFAULT_CH_DB = os.getenv("CH_SERVICE_DB", "service")
DEFAULT_PG_DSN = os.getenv(
    "PG_DSN",
    "host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory",
)
DEFAULT_MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "127.0.0.1:39010")
DEFAULT_MINIO_USER = os.getenv("MINIO_USER", "testadmin")
DEFAULT_MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "testpass123")


# ---------- подключения ----------

def connect_ch(host=None, port=None, database=None):
    return clickhouse_connect.get_client(
        host=host or os.getenv("CH_HOST", DEFAULT_CH_HOST),
        port=int(port or os.getenv("CH_PORT", str(DEFAULT_CH_PORT))),
        database=database or os.getenv("CH_SERVICE_DB", DEFAULT_CH_DB),
    )


def connect_pg(dsn=None):
    return psycopg2.connect(dsn or os.getenv("PG_DSN", DEFAULT_PG_DSN))


def connect_s3(endpoint=None, user=None, password=None):
    return Minio(
        endpoint or os.getenv("MINIO_ENDPOINT", DEFAULT_MINIO_ENDPOINT),
        user or os.getenv("MINIO_USER", DEFAULT_MINIO_USER),
        password or os.getenv("MINIO_PASSWORD", DEFAULT_MINIO_PASSWORD),
        secure=False,
    )


# ---------- статистика запросов ----------

def percentile(sorted_vals, p):
    """Линейно интерполированный перцентиль p в диапазоне [0, 100]."""
    if not sorted_vals:
        return None
    n = len(sorted_vals)
    if n == 1:
        return float(sorted_vals[0])
    pos = (p / 100.0) * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(sorted_vals[lo])
    frac = pos - lo
    return float(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac)


def latency_stats(latencies_ms):
    if not latencies_ms:
        return {"min": None, "avg": None, "p50": None, "p90": None, "p95": None, "p99": None, "max": None}
    s = sorted(float(x) for x in latencies_ms)
    return {
        "min": round(s[0], 2),
        "avg": round(sum(s) / len(s), 2),
        "p50": round(percentile(s, 50), 2),
        "p90": round(percentile(s, 90), 2),
        "p95": round(percentile(s, 95), 2),
        "p99": round(percentile(s, 99), 2),
        "max": round(s[-1], 2),
    }


def summarize_samples(samples, elapsed_sec):
    """Считает итоговую сводку по серии HTTP-запросов."""
    elapsed = max(float(elapsed_sec), 1e-6)
    total = len(samples)
    ok_samples = [s for s in samples if s.get("ok")]
    ok_count = len(ok_samples)
    err_count = total - ok_count
    skipped_count = sum(1 for s in ok_samples if s.get("skipped_batch"))
    trades_submitted = sum(int(s.get("trades", 0)) for s in samples)
    trades_ok_submitted = sum(int(s.get("trades", 0)) for s in ok_samples)
    trades_accepted = sum(int(s.get("accepted", 0)) for s in ok_samples)
    trades_duplicates = sum(int(s.get("duplicates", 0)) for s in ok_samples)
    trades_rejected = sum(int(s.get("rejected", 0)) for s in ok_samples)

    ok_lat = [s["latency_ms"] for s in ok_samples]
    all_lat = [s["latency_ms"] for s in samples]

    err_counter = Counter(s.get("error") or f"HTTP {s.get('status')}" for s in samples if not s.get("ok"))
    status_counter = Counter(str(s.get("status", "ERR")) for s in samples)

    return {
        "count": total,
        "ok": ok_count,
        "errors": err_count,
        "error_pct": round(err_count / total * 100.0, 2) if total else 0.0,
        "skipped_batch": skipped_count,
        "skipped_batch_pct": round(skipped_count / ok_count * 100.0, 2) if ok_count else 0.0,
        "elapsed_sec": round(elapsed, 3),
        "rps": round(total / elapsed, 3),
        "ok_rps": round(ok_count / elapsed, 3),
        "trades_submitted": trades_submitted,
        "trades_ok_submitted": trades_ok_submitted,
        "trades_accepted": trades_accepted,
        "trades_duplicates": trades_duplicates,
        "trades_rejected": trades_rejected,
        "trades_per_sec": round(trades_ok_submitted / elapsed, 2),
        "accepted_trades_per_sec": round(trades_accepted / elapsed, 2),
        "latency_ms": latency_stats(ok_lat if ok_lat else all_lat),
        "all_latency_ms": latency_stats(all_lat),
        "status_codes": dict(status_counter),
        "error_breakdown": dict(err_counter.most_common(10)),
    }


# ---------- телеметрия ClickHouse ----------

def ch_now(ch):
    """Текущее время сервера ClickHouse (для точного среза system.query_log без рассинхрона часов)."""
    return ch.query("SELECT now64(6) AS ts").first_row[0]


def ch_table_telemetry(ch):
    """Собирает число активных партов, физические и FINAL-строки ключевых таблиц."""
    parts_rows = list(ch.query(
        """
        SELECT table,
               count() AS parts,
               sum(rows) AS physical_rows,
               sum(bytes_on_disk) AS bytes_on_disk,
               sum(marks) AS marks
        FROM system.parts
        WHERE database = currentDatabase() AND active = 1
        GROUP BY table
        ORDER BY table
        """
    ).named_results())
    parts = {
        r["table"]: {
            "parts": int(r["parts"]),
            "physical_rows": int(r["physical_rows"]),
            "bytes_on_disk": int(r["bytes_on_disk"]),
            "marks": int(r["marks"]),
        }
        for r in parts_rows
    }

    counts = {
        "market_trades_total": int(ch.query("SELECT count() FROM market_trades").first_row[0]),
        "market_trades_sandbox": int(
            ch.query(
                "SELECT count() FROM market_trades WHERE session_id = %(s)s",
                parameters={"s": SANDBOX_SESSION_ID},
            ).first_row[0]
        ),
        "market_trades_demo_sim": int(
            ch.query("SELECT count() FROM market_trades WHERE source_id = 'DEMO-SIM'").first_row[0]
        ),
        "agg_ohlcv_1m_physical_total": int(ch.query("SELECT count() FROM agg_ohlcv_1m").first_row[0]),
        "agg_ohlcv_1m_final_total": int(ch.query("SELECT count() FROM agg_ohlcv_1m FINAL").first_row[0]),
        "agg_ohlcv_1m_physical_sandbox": int(
            ch.query(
                "SELECT count() FROM agg_ohlcv_1m WHERE session_id = %(s)s",
                parameters={"s": SANDBOX_SESSION_ID},
            ).first_row[0]
        ),
        "agg_ohlcv_1m_final_sandbox": int(
            ch.query(
                "SELECT count() FROM agg_ohlcv_1m FINAL WHERE session_id = %(s)s",
                parameters={"s": SANDBOX_SESSION_ID},
            ).first_row[0]
        ),
        "ingest_batches_sandbox": int(
            ch.query("SELECT count() FROM ingest_batches WHERE batch_id LIKE 'sandbox-%'").first_row[0]
        ),
        "ingest_rejects_sandbox": int(
            ch.query("SELECT count() FROM ingest_rejects WHERE batch_id LIKE 'sandbox-%'").first_row[0]
        ),
    }
    return {"parts": parts, "counts": counts}


def _classify_ch_query(sql):
    q = " ".join(str(sql or "").split())
    ql = q.lower()
    if ql.startswith("create database if not exists"):
        return "create_db_ddl"
    if "select distinct event_id from market_trades" in ql:
        return "dedup_existing_ids"
    if "insert into market_trades" in ql:
        return "insert_trades"
    if "insert into agg_ohlcv_1m" in ql:
        return "build_ohlcv"
    if "insert into ingest_batches" in ql or "insert into ingest_rejects" in ql:
        return "insert_ingest_meta"
    if "select count()" in ql and (
        "market_trades" in ql or "ingest_batches" in ql or "ingest_rejects" in ql or "agg_ohlcv_1m" in ql
    ):
        return "counts_sandbox_and_seen"
    if "from ref_sessions" in ql or "from ref_session_instruments" in ql:
        return "ref_final_lookups"
    if "select row_no, rule from ingest_rejects" in ql:
        return "read_rejects_back"
    if "row_number() over" in ql:
        return "olap_butterfly"
    if "from agg_ohlcv_1m" in ql and "select count()" not in ql:
        return "olap_twins_or_candles"
    if "from market_trades" in ql and "group by" in ql:
        return "olap_sessions_trades"
    return "other"


def ch_query_log_breakdown(ch, since_ts):
    """Разбивка SQL-запросов ClickHouse по категориям за окно начиная с since_ts."""
    try:
        ch.command("SYSTEM FLUSH LOGS")
        rows = list(ch.query(
            """
            SELECT query,
                   query_duration_ms,
                   read_rows,
                   read_bytes,
                   memory_usage
            FROM system.query_log
            WHERE type = 'QueryFinish'
              AND event_time_microseconds >= %(since)s
              AND (current_database = %(db)s OR has(databases, %(db)s)
                   OR query ILIKE 'CREATE DATABASE IF NOT EXISTS %%')
              AND query NOT ILIKE '%%system.query_log%%'
              AND query NOT ILIKE '%%system.parts%%'
              AND query NOT ILIKE 'SYSTEM FLUSH%%'
              AND query NOT ILIKE 'SELECT now64%%'
              AND query NOT ILIKE 'ALTER TABLE%%'
              AND query NOT ILIKE 'OPTIMIZE TABLE%%'
            """,
            parameters={"since": since_ts, "db": ch.database},
        ).named_results())
    except Exception as e:
        return {"error": str(e), "total_queries": 0, "total_ms": 0.0, "categories": {}}

    buckets = {}
    for r in rows:
        cat = _classify_ch_query(r["query"])
        b = buckets.setdefault(cat, {"durations": [], "read_rows": 0, "read_bytes": 0, "max_mem": 0})
        b["durations"].append(float(r["query_duration_ms"]))
        b["read_rows"] += int(r["read_rows"])
        b["read_bytes"] += int(r["read_bytes"])
        b["max_mem"] = max(b["max_mem"], int(r["memory_usage"]))

    total_ms = sum(sum(b["durations"]) for b in buckets.values())
    total_q = sum(len(b["durations"]) for b in buckets.values())
    out_cats = {}
    for cat, b in sorted(buckets.items(), key=lambda kv: sum(kv[1]["durations"]), reverse=True):
        durs = sorted(b["durations"])
        cat_ms = sum(durs)
        out_cats[cat] = {
            "count": len(durs),
            "total_ms": round(cat_ms, 2),
            "share_pct": round(cat_ms / total_ms * 100.0, 2) if total_ms > 0 else 0.0,
            "avg_ms": round(cat_ms / len(durs), 2),
            "p95_ms": round(percentile(durs, 95), 2),
            "max_ms": round(durs[-1], 2),
            "read_rows": b["read_rows"],
            "read_bytes": b["read_bytes"],
            "max_memory_mb": round(b["max_mem"] / (1024 * 1024), 2),
        }
    return {
        "total_queries": total_q,
        "total_ms": round(total_ms, 2),
        "categories": out_cats,
    }


# ---------- телеметрия PostgreSQL ----------

def pg_telemetry(pg_dsn=None):
    conn = connect_pg(pg_dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW max_connections")
            max_conn = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT count(*) AS total,
                       count(*) FILTER (WHERE state = 'active') AS active,
                       count(*) FILTER (WHERE state = 'idle') AS idle,
                       count(*) FILTER (WHERE state = 'idle in transaction') AS idle_in_tx,
                       count(*) FILTER (WHERE wait_event IS NOT NULL AND state = 'active') AS waiting
                FROM pg_stat_activity
                WHERE datname = current_database()
                """
            )
            act = cur.fetchone()
            cur.execute("SELECT count(*), count(*) FILTER (WHERE batch_id LIKE 'sandbox-%') FROM ingest_jobs")
            ij_total, ij_sb = cur.fetchone()
            cur.execute("SELECT count(*), count(*) FILTER (WHERE batch_id LIKE 'sandbox-%') FROM quarantine")
            q_total, q_sb = cur.fetchone()
            cur.execute(
                """
                SELECT relname, seq_scan, idx_scan, n_tup_ins, n_tup_del, n_live_tup, n_dead_tup
                FROM pg_stat_user_tables
                WHERE relname IN ('ingest_jobs', 'quarantine')
                ORDER BY relname
                """
            )
            tables = {
                r[0]: {
                    "seq_scan": int(r[1] or 0),
                    "idx_scan": int(r[2] or 0),
                    "n_tup_ins": int(r[3] or 0),
                    "n_tup_del": int(r[4] or 0),
                    "n_live_tup": int(r[5] or 0),
                    "n_dead_tup": int(r[6] or 0),
                }
                for r in cur.fetchall()
            }
        return {
            "max_connections": max_conn,
            "activity": {
                "total": int(act[0]),
                "active": int(act[1]),
                "idle": int(act[2]),
                "idle_in_tx": int(act[3]),
                "waiting": int(act[4]),
            },
            "counts": {
                "ingest_jobs_total": int(ij_total),
                "ingest_jobs_sandbox": int(ij_sb),
                "quarantine_total": int(q_total),
                "quarantine_sandbox": int(q_sb),
            },
            "tables": tables,
        }
    finally:
        conn.close()


class PgActivitySampler:
    """Фоновый пробоотборник pg_stat_activity (каждые 0.5 с) для фиксации пиковых соединений."""

    def __init__(self, pg_dsn=None, interval=0.5):
        self.pg_dsn = pg_dsn
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None
        self.samples = []

    def _run(self):
        conn = None
        try:
            conn = connect_pg(self.pg_dsn)
            conn.autocommit = True
            while not self._stop.is_set():
                try:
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

    def summary(self):
        if not self.samples:
            return {"samples": 0, "peak_total": 0, "peak_active": 0, "peak_idle_in_tx": 0, "peak_waiting": 0, "avg_total": 0.0}
        return {
            "samples": len(self.samples),
            "peak_total": max(s["total"] for s in self.samples),
            "peak_active": max(s["active"] for s in self.samples),
            "peak_idle_in_tx": max(s["idle_in_tx"] for s in self.samples),
            "peak_waiting": max(s["waiting"] for s in self.samples),
            "avg_total": round(sum(s["total"] for s in self.samples) / len(self.samples), 2),
        }


# ---------- телеметрия MinIO и Docker ----------

def minio_telemetry(s3):
    if not s3.bucket_exists(RAW_BUCKET):
        return {"total_objects": 0, "total_bytes": 0, "sandbox_objects": 0, "sandbox_bytes": 0}
    total_n = total_b = sb_n = sb_b = 0
    for obj in s3.list_objects(RAW_BUCKET, recursive=True):
        total_n += 1
        total_b += int(obj.size or 0)
        if obj.object_name.startswith("sandbox-"):
            sb_n += 1
            sb_b += int(obj.size or 0)
    return {
        "total_objects": total_n,
        "total_bytes": total_b,
        "sandbox_objects": sb_n,
        "sandbox_bytes": sb_b,
    }


def docker_stats_snapshot():
    """Снимает docker stats --no-stream для контейнеров advisory_firm."""
    try:
        proc = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        if proc.returncode != 0:
            return {"error": proc.stderr.strip() or f"rc={proc.returncode}", "containers": {}}
        containers = {}
        for line in proc.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            item = json.loads(line)
            name = item.get("Name", "")
            if not name.startswith("advisory_firm"):
                continue
            containers[name] = {
                "cpu_perc": item.get("CPUPerc"),
                "mem_usage": item.get("MemUsage"),
                "mem_perc": item.get("MemPerc"),
                "net_io": item.get("NetIO"),
                "block_io": item.get("BlockIO"),
                "pids": item.get("PIDs"),
            }
        return {"containers": containers}
    except Exception as e:
        return {"error": str(e), "containers": {}}


def collect_stand_passport(base_url, ch, pg_dsn, s3):
    """Паспорт тестового стенда для отчёта."""
    docker_ver = None
    try:
        p = subprocess.run(["docker", "--version"], capture_output=True, text=True, timeout=5, check=False)
        if p.returncode == 0:
            docker_ver = p.stdout.strip()
    except Exception:
        pass

    api_status = None
    try:
        http = urllib3.PoolManager(retries=False, timeout=urllib3.Timeout(connect=5.0, read=10.0))
        resp = http.request("GET", f"{base_url.rstrip('/')}/api/status", headers={"Connection": "close"})
        api_status = json.loads(resp.data.decode("utf-8"))
    except Exception as e:
        api_status = {"error": str(e)}

    return {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "base_url": base_url,
        "os": platform.platform(),
        "python_version": sys.version.split()[0],
        "cpu_count_logical": os.cpu_count(),
        "docker_version": docker_ver,
        "api_status": api_status,
        "docker_stats": docker_stats_snapshot(),
        "clickhouse": ch_table_telemetry(ch),
        "postgresql": pg_telemetry(pg_dsn),
        "minio": minio_telemetry(s3),
    }


def snapshot_all(ch, pg_dsn, s3, with_docker=True):
    snap = {
        "clickhouse": ch_table_telemetry(ch),
        "postgresql": pg_telemetry(pg_dsn),
        "minio": minio_telemetry(s3),
    }
    if with_docker:
        snap["docker"] = docker_stats_snapshot()
    return snap


# ---------- полная очистка ТОЛЬКО sandbox-* артефактов ----------

def reset_sandbox_all(ch, pg_dsn, s3, base_url=None):
    """Удаляет ТОЛЬКО данные песочницы (session_id=20990103 и batch_id LIKE 'sandbox-%').

    DEMO-SIM (40 сессий по 5 бумагам) и реальные бары/справочники Мосбиржи НЕ затрагиваются!
    """
    # 1. ClickHouse: сделки, свечи, журнал батчей и реджектов песочницы
    ch.command(
        "ALTER TABLE market_trades DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
        parameters={"s": SANDBOX_SESSION_ID},
    )
    ch.command(
        "ALTER TABLE agg_ohlcv_1m DELETE WHERE session_id = %(s)s SETTINGS mutations_sync = 1",
        parameters={"s": SANDBOX_SESSION_ID},
    )
    ch.command(
        "ALTER TABLE ingest_batches DELETE WHERE batch_id LIKE 'sandbox-%' SETTINGS mutations_sync = 1"
    )
    ch.command(
        "ALTER TABLE ingest_rejects DELETE WHERE batch_id LIKE 'sandbox-%' SETTINGS mutations_sync = 1"
    )
    for tbl in ("market_trades", "agg_ohlcv_1m", "ingest_batches", "ingest_rejects"):
        try:
            ch.command(f"OPTIMIZE TABLE {tbl} FINAL")
        except Exception:
            pass

    # 2. PostgreSQL: карантин (FK -> ingest_jobs) и задания песочницы
    conn = connect_pg(pg_dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM quarantine WHERE batch_id LIKE 'sandbox-%'")
            cur.execute("DELETE FROM ingest_jobs WHERE batch_id LIKE 'sandbox-%'")
        conn.commit()
    finally:
        conn.close()

    # 3. MinIO: объекты sandbox-*.jsonl в raw-market
    deleted_s3 = 0
    if s3.bucket_exists(RAW_BUCKET):
        keys = [
            obj.object_name
            for obj in s3.list_objects(RAW_BUCKET, prefix="sandbox-", recursive=True)
        ]
        if keys:
            # Удаляем порциями по 500 объектов (обязательно итерируем генератор remove_objects!)
            for i in range(0, len(keys), 500):
                chunk = [DeleteObject(k) for k in keys[i:i + 500]]
                errs = list(s3.remove_objects(RAW_BUCKET, chunk))
                deleted_s3 += len(chunk) - len(errs)

    # 4. Убеждаемся, что сессия-песочница 20990103 открыта
    if base_url:
        http = urllib3.PoolManager(retries=False, timeout=urllib3.Timeout(connect=5.0, read=15.0))
        http.request(
            "POST",
            f"{base_url.rstrip('/')}/api/ingest/session?status=open",
            body=b"{}",
            headers={"Content-Type": "application/json", "Connection": "close"},
        )

    return {
        "deleted_minio_objects": deleted_s3,
        "clickhouse_counts": ch_table_telemetry(ch)["counts"],
        "postgresql_counts": pg_telemetry(pg_dsn)["counts"],
        "minio": minio_telemetry(s3),
    }
