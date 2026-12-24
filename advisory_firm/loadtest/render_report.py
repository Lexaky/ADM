"""Генератор автономного HTML- и Markdown-отчёта по результатам нагрузочного тестирования ADM.

Чистый Python stdlib (без сторонних библиотек и внешних CDN).

Пример запуска:
    advisory_firm\\.venv\\Scripts\\python.exe advisory_firm/loadtest/render_report.py ^
        advisory_firm/loadtest/results_baseline.json ^
        --html advisory_firm/loadtest/report.html ^
        --md advisory_firm/docs/LOAD_TEST_REPORT.md
"""
import argparse
import html
import json
import math
from pathlib import Path


# ---------------------------------------------------------------------------
# Форматирование и утилиты (0 NaN / None / Infinity в выводе)
# ---------------------------------------------------------------------------

def esc(text):
    return html.escape("" if text is None else str(text), quote=True)


def _finite(val):
    try:
        v = float(val)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def fnum(val, digits=1, suffix=""):
    v = _finite(val)
    if v is None:
        return "—"
    s = f"{v:,.{digits}f}".replace(",", "\u00a0")
    return f"{s}{suffix}"


def fint(val, suffix=""):
    v = _finite(val)
    if v is None:
        return "—"
    s = f"{int(round(v)):,}".replace(",", "\u00a0")
    return f"{s}{suffix}"


def frows_short(val):
    v = _finite(val)
    if v is None:
        return "—"
    if abs(v) >= 1_000_000:
        return f"{v / 1_000_000:.2f}M"
    if abs(v) >= 1_000:
        return f"{v / 1_000:.1f}k"
    return str(int(round(v)))


def fcpu_range(vals):
    nums = []
    for raw in vals:
        if isinstance(raw, str):
            raw = raw.strip().rstrip("%")
        v = _finite(raw)
        if v is not None:
            nums.append(v)
    if not nums:
        return "—"
    lo, hi = min(nums), max(nums)
    if abs(hi - lo) < 0.005:
        return f"{hi:.2f}%"
    return f"{lo:.2f}–{hi:.2f}%"


def nice_ticks(max_val, n_intervals=4, min_val=0.0):
    hi = _finite(max_val)
    lo = _finite(min_val)
    if hi is None or hi <= lo:
        hi = (lo or 0.0) + 1.0
    if lo is None:
        lo = 0.0
    span = max(hi - lo, 1e-6)
    raw_step = span / max(1, n_intervals)
    pow10 = 10.0 ** math.floor(math.log10(raw_step))
    norm = raw_step / pow10
    if norm <= 1.0:
        mult = 1.0
    elif norm <= 2.0:
        mult = 2.0
    elif norm <= 2.5:
        mult = 2.5
    elif norm <= 5.0:
        mult = 5.0
    else:
        mult = 10.0
    step = mult * pow10
    t_min = math.floor(lo / step) * step
    t_max = math.ceil(hi / step) * step
    if t_max <= t_min:
        t_max = t_min + step
    ticks = []
    count = min(10, max(2, int(round((t_max - t_min) / step))))
    for i in range(count + 1):
        v = t_min + i * step
        ticks.append(0.0 if abs(v) < 1e-9 else round(v, 6))
    return t_min, t_max, ticks


def fmt_tick(v):
    if abs(v) < 1e-9:
        return "0"
    if abs(v - round(v)) < 1e-6:
        return f"{int(round(v)):,}".replace(",", "\u00a0")
    if abs(v * 10 - round(v * 10)) < 1e-6:
        return f"{v:.1f}"
    return f"{v:.2f}"


# ---------------------------------------------------------------------------
# Извлечение сводных данных из JSON
# ---------------------------------------------------------------------------

def extract_summary(data):
    meta = data.get("meta") or {}
    passport = data.get("stand_passport") or {}
    results = data.get("results") or {}
    post_cleanup = data.get("post_cleanup") or {}

    sb = results.get("stage_breakdown") or {}
    sb_stages = sb.get("stages") or {}
    sb_derived = sb.get("derived_ms") or {}

    s1 = results.get("scenario_1_ingest_matrix") or {}
    s1_cases = s1.get("cases") or {}

    s2 = results.get("scenario_2_online_candles") or {}
    s2_curve = s2.get("curve") or []
    s2_cmp = s2.get("comparison") or {}
    s2_ql = (s2.get("query_log") or {}).get("categories") or {}

    s3 = results.get("scenario_3_volume_and_mixed") or {}
    s3_tiers = s3.get("tiers") or []
    s3_mixed = s3.get("mixed_100k") or {}
    s3_deg = s3.get("degradation") or {}

    s4 = results.get("scenario_4_concurrency_ramp") or {}
    s4_steps = s4.get("steps") or []
    s4_sum = s4.get("summary") or {}

    step_c16 = next((x for x in s4_steps if x.get("concurrency") == s4_sum.get("peak_ok_rps_at_c")), s4_steps[-1] if s4_steps else {})
    step_c32 = s4_steps[-1] if s4_steps else {}

    tier_10k = s3_tiers[0] if s3_tiers else {}
    tier_100k = s3_tiers[-1] if s3_tiers else {}

    idle_100k_ingest_p50 = ((tier_100k.get("ingest_clean_500") or {}).get("latency_ms") or {}).get("p50")
    mixed_writer_p50 = ((s3_mixed.get("writers") or {}).get("latency_ms") or {}).get("p50")
    writer_mixed_ratio = (
        round(mixed_writer_p50 / idle_100k_ingest_p50, 2)
        if _finite(mixed_writer_p50) and _finite(idle_100k_ingest_p50) and idle_100k_ingest_p50 > 0
        else None
    )

    max_amp = max((_finite(pt.get("agg_amplification")) or 0.0) for pt in s2_curve) if s2_curve else 0.0
    max_phys = max((int(pt.get("agg_physical_sandbox") or 0)) for pt in s2_curve) if s2_curve else 0
    max_fin = max((int(pt.get("agg_final_sandbox") or 0)) for pt in s2_curve) if s2_curve else 0
    max_parts_s2 = max((int(pt.get("agg_parts") or 0)) for pt in s2_curve) if s2_curve else 0

    # CPU-диапазоны по шагам Scenario 4 (под стрессом)
    ch_cpus, pg_cpus, minio_cpus = [], [], []
    for st in s4_steps:
        ct = ((st.get("telemetry") or {}).get("docker") or {}).get("containers") or {}
        if "advisory_firm-clickhouse-1" in ct:
            ch_cpus.append(ct["advisory_firm-clickhouse-1"].get("cpu_perc"))
        if "advisory_firm-postgres-1" in ct:
            pg_cpus.append(ct["advisory_firm-postgres-1"].get("cpu_perc"))
        if "advisory_firm-minio-1" in ct:
            minio_cpus.append(ct["advisory_firm-minio-1"].get("cpu_perc"))

    total_s4_reqs = sum(int((st.get("writers") or {}).get("count") or 0) for st in s4_steps)

    return {
        "input_label": str(data.get("_input_label") or "results_baseline.json"),
        "meta": meta,
        "passport": passport,
        "post_cleanup": post_cleanup,
        "sb": sb,
        "sb_stages": sb_stages,
        "sb_derived": sb_derived,
        "s1": s1,
        "s1_cases": s1_cases,
        "s2": s2,
        "s2_curve": s2_curve,
        "s2_cmp": s2_cmp,
        "s2_ql": s2_ql,
        "s3": s3,
        "s3_tiers": s3_tiers,
        "s3_mixed": s3_mixed,
        "s3_deg": s3_deg,
        "s4": s4,
        "s4_steps": s4_steps,
        "s4_sum": s4_sum,
        "step_c16": step_c16,
        "step_c32": step_c32,
        "tier_10k": tier_10k,
        "tier_100k": tier_100k,
        "writer_mixed_ratio": writer_mixed_ratio,
        "max_amp": max_amp,
        "max_phys": max_phys,
        "max_fin": max_fin,
        "max_parts_s2": max_parts_s2,
        "ch_cpu_range": fcpu_range(ch_cpus),
        "pg_cpu_range": fcpu_range(pg_cpus),
        "minio_cpu_range": fcpu_range(minio_cpus),
        "total_s4_reqs": total_s4_reqs,
    }


def build_bottlenecks(ctx):
    """10 подтверждённых узких мест (из аудита #25) с метриками из JSON."""
    sb_st = ctx["sb_stages"]
    sb_der = ctx["sb_derived"]
    s1_c = ctx["s1_cases"]
    s2_cmp = ctx["s2_cmp"]
    s2_ql = ctx["s2_ql"]
    s3_tiers = ctx["s3_tiers"]
    s3_mixed = ctx["s3_mixed"]
    s3_deg = ctx["s3_deg"]
    s4_sum = ctx["s4_sum"]
    step_c32 = ctx["step_c32"]

    clean_ql = ((sb_st.get("ingest_clean_500") or {}).get("query_log") or {}).get("categories") or {}
    clean_avg = ((sb_st.get("ingest_clean_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg")
    dry_avg = ((sb_st.get("dry_clean_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg")
    dirty_ov = sb_der.get("dirty_25_rejects_pg_n_plus_1_overhead_ms")
    candles_ov = sb_der.get("online_candles_rebuild_overhead_ms")
    candles_pct = (sb_der.get("share_of_candles_ingest_pct") or {}).get("candles_rebuild_pct")

    b1 = (s1_c.get("batch_1_clean") or {}).get("stats") or {}
    b2000 = (s1_c.get("batch_2000_clean") or {}).get("stats") or {}
    b1_parts = ((((s1_c.get("batch_1_clean") or {}).get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades", {}).get("parts")

    cnt_share = (clean_ql.get("counts_sandbox_and_seen") or {}).get("share_pct")
    cnt_s2_share = (s2_ql.get("counts_sandbox_and_seen") or {}).get("share_pct")
    cnt_s2_rows = (s2_ql.get("counts_sandbox_and_seen") or {}).get("read_rows")
    ref_share = (clean_ql.get("ref_final_lookups") or {}).get("share_pct")
    dedup_share = (clean_ql.get("dedup_existing_ids") or {}).get("share_pct")

    t10_dedup = (((ctx["tier_10k"].get("query_log") or {}).get("categories") or {}).get("dedup_existing_ids") or {}).get("read_rows")
    t100_dedup = (((ctx["tier_100k"].get("query_log") or {}).get("categories") or {}).get("dedup_existing_ids") or {}).get("read_rows")
    t10_s3 = (((ctx["tier_10k"].get("telemetry") or {}).get("minio") or {}).get("sandbox_objects"))
    t100_s3 = (((ctx["tier_100k"].get("telemetry") or {}).get("minio") or {}).get("sandbox_objects"))

    bf_ratio = (s3_deg.get("tier_100k_vs_10k_p50_ratio") or {}).get("butterfly")
    bf_10 = (((ctx["tier_10k"].get("olap_idle") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50")
    bf_100 = (((ctx["tier_100k"].get("olap_idle") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50")
    bf_mix = ((((s3_mixed.get("readers") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50"))
    bf_ql100_share = (((ctx["tier_100k"].get("query_log") or {}).get("categories") or {}).get("olap_butterfly") or {}).get("share_pct")

    tw_100 = (((ctx["tier_100k"].get("olap_idle") or {}).get("twins_all") or {}).get("latency_ms") or {}).get("p50")
    tw_mix = ((((s3_mixed.get("readers") or {}).get("twins_all") or {}).get("latency_ms") or {}).get("p50"))
    tw_mix_ratio = (s3_deg.get("mixed_vs_idle_100k_p50_ratio") or {}).get("twins_all")

    c32_parts = ((((step_c32.get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades") or {}).get("parts")
    c32_p50 = ((step_c32.get("writers") or {}).get("latency_ms") or {}).get("p50")
    c32_pg = (step_c32.get("pg_activity_peak") or {}).get("peak_total")
    c32_idle_tx = (step_c32.get("pg_activity_peak") or {}).get("peak_idle_in_tx")
    pg_max_conn = ((ctx["passport"].get("postgresql") or {}).get("max_connections")) or 100
    s2_build_rows = (s2_ql.get("build_ohlcv") or {}).get("read_rows")
    s2_growth_pct = ((_finite(s2_cmp.get("growth_ratio_last5_vs_first5")) or 1.0) - 1.0) * 100.0

    return [
        {
            "id": 1,
            "prio": "P0",
            "title": "Пересоздание клиентов CH/PG/MinIO и DDL на каждый HTTP-запрос",
            "loc": "service/app.py:97-107, analytics_firm/db.py:10-18",
            "evidence": (
                f"batch=1 даёт лишь {fnum(b1.get('ok_rps'), 2)} RPS (p50={fnum((b1.get('latency_ms') or {}).get('p50'), 1)} мс); "
                f"на c=32 pg_peak={fint(c32_pg)}/{fint(pg_max_conn)} ({fint(c32_idle_tx)} idle_in_tx) при CPU PG {ctx['pg_cpu_range']} и CH {ctx['ch_cpu_range']}."
            ),
            "plan": "Пул соединений PostgreSQL (ThreadedConnectionPool), thread-local клиенты CH и синглтон MinIO; вынести CREATE DATABASE IF NOT EXISTS однократно на старт.",
            "impact": "−150..250 мс/запрос, потолок RPS ×2–3, устранение роста соединений PG 1:1.",
        },
        {
            "id": 2,
            "prio": "P0",
            "title": "2× counts() с полным s3.list_objects('sandbox-') и LIKE/FINAL",
            "loc": "service/sandbox.py:107-118, 137, 151",
            "evidence": (
                f"counts_sandbox_and_seen забирает {fnum(cnt_share, 1)}% CH-времени в ingest_clean_500 и {fnum(cnt_s2_share, 1)}% "
                f"({frows_short(cnt_s2_rows)} строк) в Сценарии 2; в MinIO число объектов sandbox-* растёт {fint(t10_s3)} → {fint(t100_s3)} (O(N) на запрос)."
            ),
            "plan": "Убрать before/after counts() с горячего пути POST /api/ingest (вынести в отдельный ?with_counts=1 или UI-запрос), не сканировать MinIO при записи.",
            "impact": "−40..60% времени ClickHouse, снятие O(N²) деградации MinIO.",
        },
        {
            "id": 3,
            "prio": "P0",
            "title": "Двойная валидация и двойной full-scan _existing_ids() без фильтра ключа",
            "loc": "service/sandbox.py:138, analytics_firm/loader.py:14-20, 71",
            "evidence": (
                f"dedup_existing_ids линейно сканирует всю market_trades: {frows_short(t10_dedup)} → {frows_short(t100_dedup)} строк "
                f"({fnum(dedup_share, 1)}% CH в ingest_clean); ref_final_lookups добавляет ещё {fnum(ref_share, 1)}% CH."
            ),
            "plan": "Убрать повторный classify_rows(); добавить в _existing_ids() фильтр по session_id и диапазону event_time (попадание в первичный ключ); кеш справочников с коротким TTL.",
            "impact": "Снижение скана дедупликации на порядки и −50% ref_final_lookups.",
        },
        {
            "id": 4,
            "prio": "P0",
            "title": "Коллизия миллисекундного batch_id (sandbox-{ms}) и гонка дедупликации",
            "loc": "service/sandbox.py:139",
            "evidence": (
                f"На baseline потолке {fnum(s4_sum.get('peak_ok_rps'), 2)} RPS зафиксировано {fint(s4_sum.get('total_skipped_batches'))}/{fint(ctx['total_s4_reqs'])} "
                f"skipped_batch, но при росте до 30–100+ RPS совпадение мс неизбежно вызовет перезапись в MinIO и тихую потерю батча."
            ),
            "plan": "Генерировать batch_id с уникальным суффиксом sandbox-{ms}-{uuid8}, добавить детерминированную идемпотентность и явный статус конфликта.",
            "impact": "Полное устранение риска потери записей при высокой конкурентности.",
        },
        {
            "id": 5,
            "prio": "P1",
            "title": "N+1 вставка карантина в PostgreSQL + двойной readback из CH и PG",
            "loc": "analytics_firm/stack.py:81-84, service/sandbox.py:142",
            "evidence": (
                f"25 бракованных строк в ingest_dirty_500 добавляют +{fnum(dirty_ov, 1)} мс к clean ({fnum(clean_avg, 1)} → "
                f"{fnum(((sb_st.get('ingest_dirty_500') or {}).get('stats') or {}).get('latency_ms', {}).get('avg'), 1)} мс)."
            ),
            "plan": "Заменить цикл INSERT на пакетный psycopg2.extras.execute_values за 1 round-trip; передавать список реджектов в памяти без повторных SELECT из CH и PG.",
            "impact": f"Снижение штрафа за бракованный батч с +{fnum(dirty_ov, 0)} мс до < 10 мс.",
        },
        {
            "id": 6,
            "prio": "P1",
            "title": "Полный пересчёт свечей всей сессии на ?candles=1 и раздувание ReplacingMergeTree",
            "loc": "analytics_firm/analytics.py:10-24, service/sandbox.py:146",
            "evidence": (
                f"Пилообразное раздувание agg_ohlcv_1m до {fnum(ctx['max_amp'], 1)}× ({fint(ctx['max_phys'])} физ. vs {fint(ctx['max_fin'])} FINAL, "
                f"{fint(ctx['max_parts_s2'])} партов); build_ohlcv перечитал {frows_short(s2_build_rows)} строк (+{fnum(candles_ov, 1)} мс / {fnum(candles_pct, 1)}%, рост latency +{fnum(s2_growth_pct, 1)}%)."
            ),
            "plan": "Инкрементальный пересчёт только затронутых батчем минут [min_minute, max_minute] либо переход на Materialized View + AggregatingMergeTree.",
            "impact": "Сложность O(batch_minutes) вместо O(session_trades), кратное падение write amplification.",
        },
        {
            "id": 7,
            "prio": "P1",
            "title": "Тяжёлый butterfly_effect: оконная сортировка + выгрузка всей сессии в Python",
            "loc": "analytics_firm/market_analysis.py:302-322",
            "evidence": (
                f"Деградация p50 в {fnum(bf_ratio, 2)}× на 10k → 100k ({fnum(bf_10, 1)} → {fnum(bf_100, 1)} мс, {fnum(bf_ql100_share, 1)}% CH на тире 100k); "
                f"в Mixed на 100k — {fnum(bf_mix, 1)} мс."
            ),
            "plan": "Считать общий VWAP и VWAP без top-N% целиком в SQL ClickHouse, возвращая в Python только агрегаты и LIMIT 30 крупнейших сделок.",
            "impact": "Ускорение butterfly на 100k в 15–30× (с ~1000 мс до 20–60 мс).",
        },
        {
            "id": 8,
            "prio": "P1",
            "title": "Мелкие синхронные MergeTree-парты при частых батчах",
            "loc": "analytics_firm/loader.py:74-82",
            "evidence": (
                f"При batch=1 и batch=50 держится {fint(b1_parts)} активных партов market_trades, при c=32 — {fint(c32_parts)} партов; "
                f"при дальнейшем росте RPS возрастёт нагрузка на фоновые слияния и риск Too many parts."
            ),
            "plan": "Включить async_insert=1 (с wait_for_async_insert=1 для гарантии записи) или микро-буферизацию одиночных сделок.",
            "impact": "Стабильно малое число партов и ускорение SELECT ... FINAL.",
        },
        {
            "id": 9,
            "prio": "P2",
            "title": "Тяжёлый find_twins под Python GIL + ThreadingHTTPServer (HTTP/1.0 без лимита потоков)",
            "loc": "analytics_firm/market_analysis.py:144-205, service/app.py:461",
            "evidence": (
                f"twins_all в Mixed на 100k деградировал в {fnum(tw_mix_ratio, 2)}× ({fnum(tw_100, 1)} → {fnum(tw_mix, 1)} мс); "
                f"на c=32 p50 writers вырос до {fnum(c32_p50, 1)} мс при плато RPS ({fnum((step_c32.get('writers') or {}).get('ok_rps'), 2)})."
            ),
            "plan": "Включить HTTP/1.1 keep-alive и ограниченный пул воркеров (или multi-worker WSGI/ASGI); в find_twins фильтровать историю в SQL по minute < target_start и кешировать свечи.",
            "impact": "Снижение конкуренции за GIL и выравнивание p95/p99 в Mixed-нагрузке.",
        },
        {
            "id": 10,
            "prio": "P2",
            "title": "Объёмный синхронный JSON-ответ verdict_rows на каждую входную строку",
            "loc": "service/sandbox.py:92-100, 150",
            "evidence": (
                f"Для batch=2000 ({fnum(b2000.get('trades_per_sec'), 1)} trades/s, p50={fnum((b2000.get('latency_ms') or {}).get('p50'), 1)} мс) "
                f"и до 5000 строк сервис сериализует ~0.5–1.5 МБ JSON обратно на каждый вызов (на фоне dry={fnum(dry_avg, 1)} мс)."
            ),
            "plan": "Возвращать по умолчанию компактный summary + список rejects; полные построчные verdict_rows отдавать только по явному флагу ?verbose=1 для UI-песочницы.",
            "impact": "−80..95% объёма ответа и снижение нагрузки на JSON-сериализацию под GIL.",
        },
    ]


# ---------------------------------------------------------------------------
# SVG-диаграмма архитектуры потока POST /api/ingest
# ---------------------------------------------------------------------------

def render_arch_svg(ctx):
    return """<svg class="viz" viewBox="0 0 980 432" role="img" aria-label="Схема прохождения лога биржевых сделок через 9 таблиц и хранилищ">
  <defs>
    <marker id="arr" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M0,1 L9,5 L0,9 z" fill="var(--teal)"/>
    </marker>
    <marker id="arrGold" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M0,1 L9,5 L0,9 z" fill="var(--gold)"/>
    </marker>
    <marker id="arrBad" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M0,1 L9,5 L0,9 z" fill="var(--bad)"/>
    </marker>
  </defs>

  <!-- Заголовки колонок -->
  <text x="100" y="20" text-anchor="middle" fill="var(--muted)" font-size="11" font-weight="700" letter-spacing="0.06em">1. ТОЧКА ВХОДА</text>
  <text x="342" y="20" text-anchor="middle" fill="var(--muted)" font-size="11" font-weight="700" letter-spacing="0.06em">2. СЕРВИС PYTHON (HTTP :8765)</text>
  <text x="735" y="20" text-anchor="middle" fill="var(--muted)" font-size="11" font-weight="700" letter-spacing="0.06em">3. ХРАНИЛИЩА (9 ТАБЛИЦ / БАКЕТОВ)</text>

  <!-- Блок 1: Входной поток -->
  <rect x="14" y="36" width="176" height="148" rx="10" fill="var(--card)" stroke="var(--navy)" stroke-width="1.8"/>
  <rect x="14" y="36" width="176" height="28" rx="10" fill="var(--navy)"/>
  <rect x="14" y="52" width="176" height="12" fill="var(--navy)"/>
  <text x="102" y="54" text-anchor="middle" fill="var(--bg)" font-size="12" font-weight="700">POST /api/ingest</text>
  <text x="26" y="84" fill="var(--ink)" font-size="11.5" font-weight="600">Лог биржевых сделок</text>
  <text x="26" y="102" fill="var(--muted)" font-size="10.5">• JSON / JSONL (7 полей)</text>
  <text x="26" y="118" fill="var(--muted)" font-size="10.5">• До 5 000 строк / 1.5 МБ</text>
  <text x="26" y="134" fill="var(--muted)" font-size="10.5">• Сессия 20990103 · SBER</text>
  <text x="26" y="150" fill="var(--muted)" font-size="10.5">• Флаги: ?dry=1, ?candles=1</text>
  <text x="26" y="168" fill="var(--teal)" font-size="10.5" font-weight="600">• 6 правил reject + dedup</text>

  <!-- Блок 1b: OLAP-читатели -->
  <rect x="14" y="236" width="176" height="176" rx="10" fill="var(--card)" stroke="var(--gold)" stroke-width="1.6"/>
  <rect x="14" y="236" width="176" height="28" rx="10" fill="var(--gold)"/>
  <rect x="14" y="252" width="176" height="12" fill="var(--gold)"/>
  <text x="102" y="254" text-anchor="middle" fill="#fff" font-size="12" font-weight="700">OLAP-чтения</text>
  <text x="26" y="284" fill="var(--ink)" font-size="11" font-weight="600">GET /api/market/sessions</text>
  <text x="26" y="298" fill="var(--muted)" font-size="10">agg_ohlcv FINAL + full GROUP BY</text>
  <text x="26" y="318" fill="var(--ink)" font-size="11" font-weight="600">GET /api/market/butterfly</text>
  <text x="26" y="332" fill="var(--muted)" font-size="10">row_number OVER + выгрузка в Py</text>
  <text x="26" y="352" fill="var(--ink)" font-size="11" font-weight="600">GET /api/market/twins</text>
  <text x="26" y="366" fill="var(--muted)" font-size="10">agg_ohlcv FINAL + GIL окна/ДИ</text>
  <text x="26" y="386" fill="var(--ink)" font-size="11" font-weight="600">GET /api/tables</text>
  <text x="26" y="400" fill="var(--muted)" font-size="10">count(*) по 16 PG + 11 CH</text>

  <!-- Блок 2: Конвейер Python -->
  <rect x="226" y="36" width="232" height="202" rx="10" fill="var(--card)" stroke="var(--teal)" stroke-width="1.8"/>
  <rect x="226" y="36" width="232" height="28" rx="10" fill="var(--teal)"/>
  <rect x="226" y="52" width="232" height="12" fill="var(--teal)"/>
  <text x="342" y="54" text-anchor="middle" fill="#fff" font-size="12" font-weight="700">Конвейер ingest (синхронный)</text>
  <text x="238" y="82" fill="var(--ink)" font-size="11">1. app.py:434 → sandbox.py:134</text>
  <text x="238" y="99" fill="var(--muted)" font-size="10.5">2× counts() before/after (CH+PG+S3)</text>
  <text x="238" y="118" fill="var(--ink)" font-size="11">2. stack.py:70 → loader.py:30</text>
  <text x="238" y="135" fill="var(--muted)" font-size="10.5">2× classify_rows() + 2× _existing_ids()</text>
  <text x="238" y="154" fill="var(--ink)" font-size="11">3. analytics.py:10 (если ?candles=1)</text>
  <text x="238" y="171" fill="var(--muted)" font-size="10.5">build_ohlcv() — полный пересчёт сессии</text>
  <rect x="236" y="184" width="212" height="44" rx="7" fill="var(--soft)" stroke="var(--bad)" stroke-dasharray="4 3"/>
  <text x="342" y="201" text-anchor="middle" fill="var(--bad)" font-size="10.5" font-weight="700">⚠ На каждый запрос: новые CH/PG/S3</text>
  <text x="342" y="217" text-anchor="middle" fill="var(--bad)" font-size="10.5" font-weight="700">клиенты + CREATE DATABASE IF NOT EXISTS</text>

  <!-- Блок 2b: Бюджет запросов за 1 батч -->
  <rect x="226" y="256" width="232" height="156" rx="10" fill="var(--code)" stroke="var(--line)" stroke-width="1.4"/>
  <text x="342" y="278" text-anchor="middle" fill="var(--navy)" font-size="12" font-weight="700">Бюджет на 1 POST /api/ingest</text>
  <text x="240" y="302" fill="var(--ink)" font-size="11.5"><tspan font-weight="700" fill="var(--teal)">20–21</tspan> запросов к ClickHouse</text>
  <text x="240" y="318" fill="var(--muted)" font-size="10.5">(22–23 при ?candles=1 + 1 DDL)</text>
  <text x="240" y="340" fill="var(--ink)" font-size="11.5"><tspan font-weight="700" fill="var(--gold)">6 + R</tspan> запросов к PostgreSQL</text>
  <text x="240" y="356" fill="var(--muted)" font-size="10.5">(где R — число отклонённых строк)</text>
  <text x="240" y="378" fill="var(--ink)" font-size="11.5"><tspan font-weight="700" fill="var(--bad)">6+</tspan> HTTP-вызовов к MinIO (S3)</text>
  <text x="240" y="394" fill="var(--muted)" font-size="10.5">(3× bucket_exists + 2× list_objects + put)</text>

  <!-- Блок 3a: MinIO -->
  <rect x="504" y="36" width="462" height="66" rx="10" fill="var(--card)" stroke="var(--bad)" stroke-width="1.5"/>
  <text x="518" y="56" fill="var(--navy)" font-size="12" font-weight="700">MinIO (S3) · бакет raw-market</text>
  <text x="954" y="56" text-anchor="end" fill="var(--bad)" font-size="10.5" font-weight="700">O(total_batches) на запрос</text>
  <text x="518" y="75" fill="var(--ink)" font-size="10.8">R: 3× bucket_exists + <tspan font-weight="700" fill="var(--bad)">2× list_objects("sandbox-", recursive=True)</tspan></text>
  <text x="518" y="91" fill="var(--muted)" font-size="10.5">W: 1× put_object(sandbox-&lt;ms&gt;.jsonl) с маскированием запрещённых полей (***)</text>

  <!-- Блок 3b: PostgreSQL -->
  <rect x="504" y="114" width="462" height="84" rx="10" fill="var(--card)" stroke="var(--gold)" stroke-width="1.5"/>
  <text x="518" y="134" fill="var(--navy)" font-size="12" font-weight="700">PostgreSQL 15 (max_connections = 100)</text>
  <text x="954" y="134" text-anchor="end" fill="var(--gold)" font-size="10.5" font-weight="700">Без пула · N+1 на браке</text>
  <rect x="516" y="144" width="214" height="44" rx="7" fill="var(--code)" stroke="var(--line)"/>
  <text x="526" y="161" fill="var(--navy)" font-size="11" font-weight="700">ingest_jobs</text>
  <text x="526" y="177" fill="var(--muted)" font-size="10">2× R (LIKE 'sandbox-%'), 1× W INSERT</text>
  <rect x="740" y="144" width="214" height="44" rx="7" fill="var(--code)" stroke="var(--bad)"/>
  <text x="750" y="161" fill="var(--navy)" font-size="11" font-weight="700">quarantine</text>
  <text x="750" y="177" fill="var(--bad)" font-size="10" font-weight="600">3× R + R× W (INSERT в цикле N+1)</text>

  <!-- Блок 3c: ClickHouse (6 таблиц) -->
  <rect x="504" y="210" width="462" height="202" rx="10" fill="var(--card)" stroke="var(--teal)" stroke-width="1.6"/>
  <text x="518" y="230" fill="var(--navy)" font-size="12" font-weight="700">ClickHouse 23.11 (6 таблиц на пути ingest + OLAP)</text>
  <text x="954" y="230" text-anchor="end" fill="var(--teal)" font-size="10.5" font-weight="700">MergeTree / ReplacingMergeTree</text>

  <!-- Ряд 1 -->
  <rect x="516" y="242" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--line)"/>
  <text x="526" y="259" fill="var(--navy)" font-size="11" font-weight="700">ref_sessions</text>
  <text x="526" y="274" fill="var(--muted)" font-size="9.8">4× R (ensure + 2× window FINAL)</text>
  <text x="526" y="285" fill="var(--muted)" font-size="9.2">ReplacingMergeTree</text>

  <rect x="740" y="242" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--line)"/>
  <text x="750" y="259" fill="var(--navy)" font-size="11" font-weight="700">ref_session_instruments</text>
  <text x="750" y="274" fill="var(--muted)" font-size="9.8">2× R (admitted_pairs FINAL)</text>
  <text x="750" y="285" fill="var(--muted)" font-size="9.2">ReplacingMergeTree</text>

  <!-- Ряд 2 -->
  <rect x="516" y="298" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--bad)"/>
  <text x="526" y="315" fill="var(--navy)" font-size="11" font-weight="700">market_trades</text>
  <text x="526" y="330" fill="var(--bad)" font-size="9.8" font-weight="600">4× R (2× full-scan dedup) · 1× W</text>
  <text x="526" y="341" fill="var(--muted)" font-size="9.2">MergeTree · источник butterfly/sessions</text>

  <rect x="740" y="298" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--line)"/>
  <text x="750" y="315" fill="var(--navy)" font-size="11" font-weight="700">ingest_batches</text>
  <text x="750" y="330" fill="var(--muted)" font-size="9.8">3× R (LIKE + _batch_seen) · 1× W</text>
  <text x="750" y="341" fill="var(--muted)" font-size="9.2">MergeTree ORDER BY batch_id</text>

  <!-- Ряд 3 -->
  <rect x="516" y="354" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--line)"/>
  <text x="526" y="371" fill="var(--navy)" font-size="11" font-weight="700">ingest_rejects</text>
  <text x="526" y="386" fill="var(--muted)" font-size="9.8">3× R (LIKE + readback) · 1× W</text>
  <text x="526" y="397" fill="var(--muted)" font-size="9.2">MergeTree ORDER BY (batch_id, row_no)</text>

  <rect x="740" y="354" width="214" height="48" rx="7" fill="var(--code)" stroke="var(--gold)"/>
  <text x="750" y="371" fill="var(--navy)" font-size="11" font-weight="700">agg_ohlcv_1m</text>
  <text x="750" y="386" fill="var(--gold)" font-size="9.8" font-weight="600">2× R FINAL; ?candles: +W full +R</text>
  <text x="750" y="397" fill="var(--muted)" font-size="9.2">ReplacingMergeTree (до 5× раздувания)</text>

  <!-- Стрелки -->
  <line x1="190" y1="110" x2="221" y2="110" stroke="var(--teal)" stroke-width="2.2" marker-end="url(#arr)"/>
  <path d="M458,86 C480,86 480,69 499,69" fill="none" stroke="var(--bad)" stroke-width="1.8" marker-end="url(#arrBad)"/>
  <path d="M458,128 C482,128 482,155 499,155" fill="none" stroke="var(--gold)" stroke-width="1.8" marker-end="url(#arrGold)"/>
  <path d="M458,166 C484,166 484,295 499,295" fill="none" stroke="var(--teal)" stroke-width="2.0" marker-end="url(#arr)"/>
  <!-- OLAP стрелка в ClickHouse -->
  <path d="M190,412 L190,422 L482,422 L482,365 L499,365" fill="none" stroke="var(--gold)" stroke-width="1.6" stroke-dasharray="5 3" marker-end="url(#arrGold)"/>
</svg>"""


# ---------------------------------------------------------------------------
# График 1: Step-Up Concurrency (c = 1..32): RPS + PG peak | Latency p50/p95/p99
# ---------------------------------------------------------------------------

def render_chart1_stepup(ctx):
    steps = ctx["s4_steps"]
    if not steps:
        return '<div class="empty">Нет данных Сценария 4.</div>'

    cs = [int(s["concurrency"]) for s in steps]
    rps = [float((s.get("writers") or {}).get("ok_rps") or 0.0) for s in steps]
    pg_pk = [int((s.get("pg_activity_peak") or {}).get("peak_total") or 0) for s in steps]
    p50 = [float(((s.get("writers") or {}).get("latency_ms") or {}).get("p50") or 0.0) for s in steps]
    p95 = [float(((s.get("writers") or {}).get("latency_ms") or {}).get("p95") or 0.0) for s in steps]
    p99 = [float(((s.get("writers") or {}).get("latency_ms") or {}).get("p99") or 0.0) for s in steps]
    peak_idx = max(range(len(rps)), key=lambda i: rps[i])

    W, H = 960, 365
    # Левая панель: x=54..424, y=52..282
    lx0, lx1, ly0, ly1 = 54, 424, 52, 282
    _, rps_max, rps_ticks = nice_ticks(max(rps) * 1.18, 4)
    _, pg_max, pg_ticks = nice_ticks(max(max(pg_pk) * 1.12, 32), 4)

    n = len(cs)
    lx = lambda i: lx0 + (i + 0.5) * (lx1 - lx0) / n
    ly_rps = lambda v: ly1 - (v / (rps_max or 1.0)) * (ly1 - ly0)
    ly_pg = lambda v: ly1 - (v / (pg_max or 1.0)) * (ly1 - ly0)

    pg_max_cfg = ((ctx["passport"].get("postgresql") or {}).get("max_connections")) or 100
    parts = [
        f'<svg class="viz" viewBox="0 0 {W} {H}" role="img" aria-label="Step-Up Concurrency: RPS, соединения PG и latency p50/p95/p99">',
        f'<text x="{(lx0 + lx1)/2:.1f}" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">1A. Пропускная способность (RPS) и пик соединений PG</text>',
        f'<text x="735" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">1B. Задержка записи p50 / p95 / p99 (мс)</text>',
        f'<text x="{lx0}" y="40" fill="var(--teal)" font-size="10.5" font-weight="600">ok RPS (столбцы)</text>',
        f'<text x="{lx1}" y="40" text-anchor="end" fill="var(--gold)" font-size="10.5" font-weight="600">PG peak conn (линия, max={fint(pg_max_cfg)})</text>',
    ]

    # Сетка левой панели (RPS)
    for t in rps_ticks:
        yy = ly_rps(t)
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{lx0 - 7}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')
    # Правая ось Y левой панели (PG peak)
    for t in pg_ticks:
        yy = ly_pg(t)
        parts.append(f'<text x="{lx1 + 7}" y="{yy + 4:.1f}" text-anchor="start" fill="var(--gold)" font-size="10.5">{fmt_tick(t)}</text>')

    # Столбцы RPS
    bw = 30
    bar_tops = []
    rps_lbl_ys = []
    for i, (c, r) in enumerate(zip(cs, rps)):
        cx = lx(i)
        top = ly_rps(r)
        bar_tops.append(top)
        fill = "var(--ok)" if i == peak_idx else "var(--teal)"
        parts.append(f'<rect x="{cx - bw/2:.1f}" y="{top:.1f}" width="{bw}" height="{max(1.0, ly1 - top):.1f}" rx="4" fill="{fill}" fill-opacity="0.85"/>')
        # Подпись RPS внутри столбца или над ним (если низкий)
        if ly1 - top >= 26:
            ry_lbl = top + 14
            parts.append(f'<text x="{cx:.1f}" y="{ry_lbl:.1f}" text-anchor="middle" fill="#fff" font-size="10" font-weight="700">{r:.2f}</text>')
        else:
            ry_lbl = top - 5
            parts.append(f'<text x="{cx:.1f}" y="{ry_lbl:.1f}" text-anchor="middle" fill="var(--navy)" font-size="10" font-weight="700">{r:.2f}</text>')
        rps_lbl_ys.append(ry_lbl)
        if i == peak_idx:
            parts.append(f'<text x="{cx:.1f}" y="{top - 8:.1f}" text-anchor="middle" fill="var(--ok)" font-size="10" font-weight="700">★ пик</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ly1 + 18}" text-anchor="middle" fill="var(--ink)" font-size="11" font-weight="600">c={c}</text>')

    # Линия pg_peak
    pg_pts = " ".join(f"{lx(i):.1f},{ly_pg(v):.1f}" for i, v in enumerate(pg_pk))
    parts.append(f'<polyline points="{pg_pts}" fill="none" stroke="var(--gold)" stroke-width="2.5" stroke-linejoin="round"/>')
    for i, v in enumerate(pg_pk):
        cx, cy = lx(i), ly_pg(v)
        parts.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="4" fill="var(--gold)" stroke="var(--card)" stroke-width="1.5"/>')
        # Разводим подпись PG с подписью RPS внутри/над столбцом без наложения
        lbl_y = cy - 10
        lbl_x = cx
        anchor = "middle"
        if abs(lbl_y - rps_lbl_ys[i]) < 16 or (i == peak_idx and abs(lbl_y - (bar_tops[i] - 8)) < 16):
            if cy > bar_tops[i] + 6:
                # Точка PG ниже верхушки столбца — ставим подпись справа от столбца
                lbl_x = cx + bw / 2 + 4
                lbl_y = cy + 3
                anchor = "start"
            else:
                lbl_y = min(cy - 11, bar_tops[i] - 20)
        parts.append(
            f'<text x="{lbl_x:.1f}" y="{lbl_y:.1f}" text-anchor="{anchor}" fill="var(--gold)" '
            f'font-size="10.5" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3.5">{v}</text>'
        )

    # Правая панель: Latency p50/p95/p99 (x=538..930, y=52..282)
    rx0, rx1, ry0, ry1 = 538, 930, 52, 282
    _, lat_max, lat_ticks = nice_ticks(max(p99) * 1.12, 5)
    rx = lambda i: rx0 + 18 + i * (rx1 - rx0 - 36) / max(1, n - 1)
    ry = lambda v: ry1 - (v / (lat_max or 1.0)) * (ry1 - ry0)

    for t in lat_ticks:
        yy = ry(t)
        parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{rx0 - 8}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')

    for i, c in enumerate(cs):
        xx = rx(i)
        parts.append(f'<line x1="{xx:.1f}" y1="{ry0}" x2="{xx:.1f}" y2="{ry1}" stroke="var(--line)" stroke-dasharray="2 3" stroke-opacity="0.5"/>')
        parts.append(f'<text x="{xx:.1f}" y="{ry1 + 18}" text-anchor="middle" fill="var(--ink)" font-size="11" font-weight="600">c={c}</text>')

    series = [
        ("p99", p99, "var(--bad)", "2.2", "5 3"),
        ("p95", p95, "var(--gold)", "2.3", ""),
        ("p50", p50, "var(--navy)", "2.8", ""),
    ]
    for name, arr, col, sw, dash in series:
        pts = " ".join(f"{rx(i):.1f},{ry(v):.1f}" for i, v in enumerate(arr))
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{col}" stroke-width="{sw}"{dash_attr} stroke-linejoin="round"/>')
        for i, v in enumerate(arr):
            parts.append(f'<circle cx="{rx(i):.1f}" cy="{ry(v):.1f}" r="3.6" fill="{col}" stroke="var(--card)" stroke-width="1.3"/>')

    # Подписи ключевых точек (c=16 и c=32) без наложений
    last = n - 1
    parts.append(f'<text x="{rx(last) - 8:.1f}" y="{ry(p99[last]) - 8:.1f}" text-anchor="end" fill="var(--bad)" font-size="10.5" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3">p99: {fint(p99[last])}</text>')
    parts.append(f'<text x="{rx(last) - 10:.1f}" y="{ry(p95[last]) + 13:.1f}" text-anchor="end" fill="var(--gold)" font-size="10.5" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3">p95: {fint(p95[last])}</text>')
    parts.append(f'<text x="{rx(last) - 8:.1f}" y="{ry(p50[last]) + 15:.1f}" text-anchor="end" fill="var(--navy)" font-size="10.5" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3">p50: {fint(p50[last])}</text>')
    if n >= 2:
        k = peak_idx
        parts.append(f'<text x="{rx(k):.1f}" y="{ry(p99[k]) - 9:.1f}" text-anchor="middle" fill="var(--bad)" font-size="10" font-weight="600" paint-order="stroke" stroke="var(--code)" stroke-width="3">{fint(p99[k])}</text>')
        parts.append(f'<text x="{rx(k):.1f}" y="{ry(p50[k]) + 15:.1f}" text-anchor="middle" fill="var(--navy)" font-size="10" font-weight="600" paint-order="stroke" stroke="var(--code)" stroke-width="3">{fint(p50[k])}</text>')

    # Нижняя легенда
    parts.append(
        '<g transform="translate(54,328)" font-size="11" fill="var(--muted)">'
        '<rect x="0" y="-9" width="14" height="10" rx="2" fill="var(--teal)"/><text x="20" y="0">ok RPS</text>'
        f'<rect x="78" y="-9" width="14" height="10" rx="2" fill="var(--ok)"/><text x="98" y="0">Пик RPS (c={cs[peak_idx]})</text>'
        '<line x1="205" y1="-4" x2="225" y2="-4" stroke="var(--gold)" stroke-width="2.5"/><text x="231" y="0">PG peak conn</text>'
        '<line x1="484" y1="-4" x2="504" y2="-4" stroke="var(--navy)" stroke-width="2.8"/><text x="510" y="0">p50 (медиана)</text>'
        '<line x1="615" y1="-4" x2="635" y2="-4" stroke="var(--gold)" stroke-width="2.3"/><text x="641" y="0">p95</text>'
        '<line x1="680" y1="-4" x2="700" y2="-4" stroke="var(--bad)" stroke-width="2.2" stroke-dasharray="5 3"/><text x="706" y="0">p99 (мс)</text>'
        '</g>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# График 2: Stage Breakdown + ClickHouse Query Breakdown
# ---------------------------------------------------------------------------

def render_chart2_breakdown(ctx):
    st = ctx["sb_stages"]
    der = ctx["sb_derived"]
    if not st:
        return '<div class="empty">Нет данных stage breakdown.</div>'

    dry_ms = float(((st.get("dry_clean_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg") or 0.0)
    clean_ms = float(((st.get("ingest_clean_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg") or 0.0)
    cand_ms = float(((st.get("ingest_candles_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg") or 0.0)
    dirty_ms = float(((st.get("ingest_dirty_500") or {}).get("stats") or {}).get("latency_ms", {}).get("avg") or 0.0)

    persist_ov = max(0.0, float(der.get("persist_counts_s3_ch_pg_overhead_ms") or (clean_ms - dry_ms)))
    cand_ov = max(0.0, float(der.get("online_candles_rebuild_overhead_ms") or (cand_ms - clean_ms)))
    dirty_ov = max(0.0, float(der.get("dirty_25_rejects_pg_n_plus_1_overhead_ms") or (dirty_ms - clean_ms)))

    bars = [
        ("dry=1 (500)", [(dry_ms, "var(--navy)", f"{dry_ms:.0f}")], dry_ms),
        ("ingest clean", [(dry_ms, "var(--navy)", f"{dry_ms:.0f}"), (persist_ov, "var(--teal)", f"+{persist_ov:.0f}")], clean_ms),
        ("?candles=1", [(dry_ms, "var(--navy)", f"{dry_ms:.0f}"), (persist_ov, "var(--teal)", f"+{persist_ov:.0f}"), (cand_ov, "var(--gold)", "")], cand_ms),
        ("ingest dirty", [(dry_ms, "var(--navy)", f"{dry_ms:.0f}"), (persist_ov, "var(--teal)", f"+{persist_ov:.0f}"), (dirty_ov, "var(--bad)", f"+{dirty_ov:.0f}")], dirty_ms),
    ]

    W, H = 960, 336
    lx0, lx1, ly0, ly1 = 122, 422, 52, 268
    _, max_ms, ms_ticks = nice_ticks(max(b[2] for b in bars) * 1.15, 4)
    sx = lambda v: lx0 + (v / (max_ms or 1.0)) * (lx1 - lx0)

    parts = [
        f'<svg class="viz" viewBox="0 0 {W} {H}" role="img" aria-label="Разбивка времени запроса Stage Breakdown и долей ClickHouse">',
        f'<text x="260" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">2A. Разбивка времени POST /api/ingest (batch=500, avg мс)</text>',
        f'<text x="735" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">2B. Запросы внутри ClickHouse (ingest_clean_500)</text>',
    ]

    for t in ms_ticks:
        xx = sx(t)
        parts.append(f'<line x1="{xx:.1f}" y1="{ly0}" x2="{xx:.1f}" y2="{ly1}" stroke="var(--line)" stroke-opacity="0.65"/>')
        parts.append(f'<text x="{xx:.1f}" y="{ly1 + 16}" text-anchor="middle" fill="var(--muted)" font-size="10.5">{fmt_tick(t)} мс</text>')

    row_h = (ly1 - ly0) / len(bars)
    for idx, (lbl, segs, total) in enumerate(bars):
        cy = ly0 + idx * row_h + row_h * 0.5
        bh = 28
        parts.append(f'<text x="{lx0 - 10}" y="{cy + 4:.1f}" text-anchor="end" fill="var(--ink)" font-size="11.5" font-weight="600">{esc(lbl)}</text>')
        cur_x = lx0
        for val, col, inner in segs:
            w = max(1.0, (val / (max_ms or 1.0)) * (lx1 - lx0))
            parts.append(f'<rect x="{cur_x:.1f}" y="{cy - bh/2:.1f}" width="{w:.1f}" height="{bh}" rx="3" fill="{col}" fill-opacity="0.9"/>')
            if inner and w >= 36:
                parts.append(f'<text x="{cur_x + w/2:.1f}" y="{cy + 4:.1f}" text-anchor="middle" fill="#fff" font-size="10" font-weight="700">{inner}</text>')
            cur_x += w
        parts.append(f'<text x="{cur_x + 7:.1f}" y="{cy + 4:.1f}" text-anchor="start" fill="var(--navy)" font-size="11" font-weight="700">{total:.1f} мс</text>')

    # Правая панель: категории ClickHouse query_log на ingest_clean_500
    ql_clean = ((st.get("ingest_clean_500") or {}).get("query_log") or {})
    cats = ql_clean.get("categories") or {}
    cat_labels = {
        "counts_sandbox_and_seen": "counts / seen",
        "ref_final_lookups": "ref FINAL lookups",
        "dedup_existing_ids": "dedup full-scan",
        "other": "INSERT / прочее",
        "read_rejects_back": "read rejects back",
        "build_ohlcv": "build_ohlcv",
    }
    cat_colors = {
        "counts_sandbox_and_seen": "var(--bad)",
        "ref_final_lookups": "var(--gold)",
        "dedup_existing_ids": "var(--teal)",
        "other": "var(--navy)",
        "read_rejects_back": "var(--muted)",
        "build_ohlcv": "var(--ok)",
    }
    sorted_cats = sorted(
        [(k, v) for k, v in cats.items() if float(v.get("share_pct") or 0) > 0],
        key=lambda kv: float(kv[1].get("share_pct") or 0),
        reverse=True,
    )[:5]

    rx0, rx1, ry0, ry1 = 640, 845, 52, 268
    max_pct = max([float(v.get("share_pct") or 0) for _, v in sorted_cats] or [50.0])
    _, pct_max, pct_ticks = nice_ticks(max(max_pct * 1.15, 45.0), 4)
    rx = lambda p: rx0 + (p / (pct_max or 1.0)) * (rx1 - rx0)

    parts.append(f'<text x="{rx0}" y="40" fill="var(--muted)" font-size="10.5">Всего: {fint(ql_clean.get("total_queries"))} CH-запросов / 10 req · {fnum(ql_clean.get("total_ms"), 0)} мс</text>')
    for t in pct_ticks:
        xx = rx(t)
        parts.append(f'<line x1="{xx:.1f}" y1="{ry0}" x2="{xx:.1f}" y2="{ry1}" stroke="var(--line)" stroke-opacity="0.65"/>')
        parts.append(f'<text x="{xx:.1f}" y="{ry1 + 16}" text-anchor="middle" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}%</text>')

    crh = (ry1 - ry0) / max(1, len(sorted_cats))
    for idx, (k, v) in enumerate(sorted_cats):
        cy = ry0 + idx * crh + crh * 0.5
        bh = 24
        sh = float(v.get("share_pct") or 0.0)
        tms = float(v.get("total_ms") or 0.0)
        rrows = v.get("read_rows") or 0
        w = max(2.0, (sh / (pct_max or 1.0)) * (rx1 - rx0))
        col = cat_colors.get(k, "var(--teal)")
        parts.append(f'<text x="{rx0 - 10}" y="{cy + 4:.1f}" text-anchor="end" fill="var(--ink)" font-size="11" font-weight="600">{esc(cat_labels.get(k, k))}</text>')
        parts.append(f'<rect x="{rx0}" y="{cy - bh/2:.1f}" width="{w:.1f}" height="{bh}" rx="3" fill="{col}" fill-opacity="0.88"/>')
        parts.append(f'<text x="{rx0 + w + 7:.1f}" y="{cy + 4:.1f}" text-anchor="start" fill="var(--navy)" font-size="10.5" font-weight="700">{sh:.1f}% ({tms:.0f} мс · {frows_short(rrows)})</text>')

    # Легенда
    parts.append(
        '<g transform="translate(26,314)" font-size="10.8" fill="var(--muted)">'
        '<rect x="0" y="-9" width="13" height="10" rx="2" fill="var(--navy)"/><text x="18" y="0">dry (валидация + 1× dedup)</text>'
        '<rect x="195" y="-9" width="13" height="10" rx="2" fill="var(--teal)"/><text x="213" y="0">запись + 2× counts + S3 + PG</text>'
        '<rect x="405" y="-9" width="13" height="10" rx="2" fill="var(--gold)"/><text x="423" y="0">пересчёт свечей (?candles=1)</text>'
        '<rect x="615" y="-9" width="13" height="10" rx="2" fill="var(--bad)"/><text x="633" y="0">штраф N+1 PG quarantine (25 rejects)</text>'
        '</g>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# График 3: Сценарий 1 — Матрица размеров батча (RPS, trades/sec, p50/p95)
# ---------------------------------------------------------------------------

def render_chart3_matrix(ctx):
    cases = ctx["s1_cases"]
    order = [
        ("batch_1_clean", "1 clean"),
        ("batch_50_clean", "50 clean"),
        ("batch_500_clean", "500 clean"),
        ("batch_500_dirty", "500 dirty"),
        ("batch_2000_clean", "2000 clean"),
    ]
    rows = [(lbl, (cases.get(k) or {}).get("stats") or {}) for k, lbl in order if k in cases]
    if not rows:
        return '<div class="empty">Нет данных Сценария 1.</div>'

    W, H = 960, 348
    lx0, lx1, ly0, ly1 = 62, 456, 56, 276
    max_tps = max(max(float(s.get("trades_per_sec") or 0), float(s.get("accepted_trades_per_sec") or 0)) for _, s in rows)
    _, tps_top, tps_ticks = nice_ticks(max_tps * 1.18, 4)
    n = len(rows)
    lx = lambda i: lx0 + (i + 0.5) * (lx1 - lx0) / n
    ly = lambda v: ly1 - (v / (tps_top or 1.0)) * (ly1 - ly0)

    parts = [
        f'<svg class="viz" viewBox="0 0 {W} {H}" role="img" aria-label="Матрица размеров батча: trades/sec, RPS и p50/p95 latency">',
        f'<text x="{(lx0 + lx1)/2:.1f}" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">3A. Производительность (accepted trades/sec и RPS)</text>',
        f'<text x="735" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">3B. Задержка p50 и p95 по размеру батча (мс)</text>',
    ]

    for t in tps_ticks:
        yy = ly(t)
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{lx0 - 8}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')

    bw = 38
    for i, (lbl, s) in enumerate(rows):
        cx = lx(i)
        sub_tps = float(s.get("trades_per_sec") or 0.0)
        acc_tps = float(s.get("accepted_trades_per_sec") or 0.0)
        ok_rps = float(s.get("ok_rps") or 0.0)
        top_sub = ly(sub_tps)
        top_acc = ly(acc_tps)
        if sub_tps > acc_tps + 1.0:
            parts.append(f'<rect x="{cx - bw/2:.1f}" y="{top_sub:.1f}" width="{bw}" height="{max(1.5, ly1 - top_sub):.1f}" rx="4" fill="var(--gold)" fill-opacity="0.32" stroke="var(--gold)" stroke-dasharray="3 2"/>')
        parts.append(f'<rect x="{cx - bw/2:.1f}" y="{top_acc:.1f}" width="{bw}" height="{max(2.0, ly1 - top_acc):.1f}" rx="4" fill="var(--teal)" fill-opacity="0.88"/>')
        label_y = min(top_sub, top_acc)
        parts.append(f'<text x="{cx:.1f}" y="{label_y - 17:.1f}" text-anchor="middle" fill="var(--navy)" font-size="10.5" font-weight="700">{acc_tps:.1f}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{label_y - 5:.1f}" text-anchor="middle" fill="var(--muted)" font-size="9.5">{ok_rps:.2f} RPS</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ly1 + 18}" text-anchor="middle" fill="var(--ink)" font-size="10.8" font-weight="600">{esc(lbl)}</text>')

    # Правая панель: p50 и p95
    rx0, rx1, ry0, ry1 = 536, 936, 56, 276
    p50s = [float((s.get("latency_ms") or {}).get("p50") or 0.0) for _, s in rows]
    p95s = [float((s.get("latency_ms") or {}).get("p95") or 0.0) for _, s in rows]
    _, lat_top, lat_ticks = nice_ticks(max(p95s) * 1.18, 4)
    rx = lambda i: rx0 + (i + 0.5) * (rx1 - rx0) / n
    ry = lambda v: ry1 - (v / (lat_top or 1.0)) * (ry1 - ry0)

    for t in lat_ticks:
        yy = ry(t)
        parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{rx0 - 8}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')

    gbw = 22
    for i, (lbl, _) in enumerate(rows):
        cx = rx(i)
        y50, y95 = ry(p50s[i]), ry(p95s[i])
        parts.append(f'<rect x="{cx - gbw - 2:.1f}" y="{y50:.1f}" width="{gbw}" height="{max(1.5, ry1 - y50):.1f}" rx="3" fill="var(--navy)" fill-opacity="0.88"/>')
        parts.append(f'<rect x="{cx + 2:.1f}" y="{y95:.1f}" width="{gbw}" height="{max(1.5, ry1 - y95):.1f}" rx="3" fill="var(--gold)" fill-opacity="0.88"/>')
        parts.append(f'<text x="{cx - gbw/2 - 2:.1f}" y="{y50 - 5:.1f}" text-anchor="middle" fill="var(--navy)" font-size="9.5" font-weight="700">{p50s[i]:.0f}</text>')
        parts.append(f'<text x="{cx + gbw/2 + 2:.1f}" y="{y95 - 5:.1f}" text-anchor="middle" fill="var(--gold)" font-size="9.5" font-weight="700">{p95s[i]:.0f}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ry1 + 18}" text-anchor="middle" fill="var(--ink)" font-size="10.8" font-weight="600">{esc(lbl)}</text>')

    parts.append(
        '<g transform="translate(62,324)" font-size="10.8" fill="var(--muted)">'
        '<rect x="0" y="-9" width="13" height="10" rx="2" fill="var(--teal)"/><text x="18" y="0">Accepted trades/sec</text>'
        '<rect x="160" y="-9" width="13" height="10" rx="2" fill="var(--gold)" fill-opacity="0.35" stroke="var(--gold)" stroke-dasharray="3 2"/><text x="178" y="0">Submitted (для dirty, 15% dup+rej)</text>'
        '<rect x="474" y="-9" width="13" height="10" rx="2" fill="var(--navy)"/><text x="492" y="0">p50 latency (мс)</text>'
        '<rect x="615" y="-9" width="13" height="10" rx="2" fill="var(--gold)"/><text x="633" y="0">p95 latency (мс)</text>'
        '</g>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# График 4: Сценарий 2 (?candles=1, 30 батчей) — latency + пила agg_ohlcv_1m
# ---------------------------------------------------------------------------

def render_chart4_candles(ctx):
    curve = ctx["s2_curve"]
    cmp_ = ctx["s2_cmp"]
    if not curve:
        return '<div class="empty">Нет данных Сценария 2.</div>'

    idxs = [int(pt["batch_idx"]) for pt in curve]
    lats = [float(pt["latency_ms"]) for pt in curve]
    phys = [int(pt["agg_physical_sandbox"]) for pt in curve]
    fin = [int(pt["agg_final_sandbox"]) for pt in curve]
    first5 = float(cmp_.get("first_5_avg_ms") or 0.0)
    last5 = float(cmp_.get("last_5_avg_ms") or 0.0)
    growth_pct = ((float(cmp_.get("growth_ratio_last5_vs_first5") or 1.0)) - 1.0) * 100.0

    W, H = 960, 355
    lx0, lx1, ly0, ly1 = 56, 452, 52, 282
    lat_lo = max(0.0, math.floor(min(lats) / 50.0) * 50.0 - 50.0)
    lat_min, lat_max, lat_ticks = nice_ticks(max(lats) * 1.18, 5, min_val=lat_lo)
    n = len(idxs)
    lx = lambda i: lx0 + (i / max(1, n - 1)) * (lx1 - lx0)
    ly = lambda v: ly1 - ((v - lat_min) / (lat_max - lat_min or 1.0)) * (ly1 - ly0)

    parts = [
        f'<svg class="viz" viewBox="0 0 {W} {H}" role="img" aria-label="Сценарий 2: рост latency и пилообразное раздувание agg_ohlcv_1m">',
        f'<text x="{(lx0 + lx1)/2:.1f}" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">4A. Задержка POST /api/ingest?candles=1 по батчам 1..{idxs[-1]}</text>',
        f'<text x="735" y="22" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">4B. Пила ReplacingMergeTree: физические vs FINAL строки</text>',
        f'<text x="{lx1}" y="40" text-anchor="end" fill="var(--bad)" font-size="10.5" font-weight="700">Рост (последние 5 vs первые 5): +{growth_pct:.1f}%</text>',
    ]

    for t in lat_ticks:
        yy = ly(t)
        parts.append(f'<line x1="{lx0}" y1="{yy:.1f}" x2="{lx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{lx0 - 7}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')

    x_ticks = [1, 5, 10, 15, 20, 25, idxs[-1]]
    for xt in x_ticks:
        i = xt - 1
        if 0 <= i < n:
            xx = lx(i)
            parts.append(f'<line x1="{xx:.1f}" y1="{ly1}" x2="{xx:.1f}" y2="{ly1 + 5}" stroke="var(--muted)"/>')
            parts.append(f'<text x="{xx:.1f}" y="{ly1 + 18}" text-anchor="middle" fill="var(--muted)" font-size="10.5">#{xt}</text>')

    # Линии среднего первых 5 и последних 5
    if first5 > 0:
        y_f5 = ly(first5)
        parts.append(f'<line x1="{lx0}" y1="{y_f5:.1f}" x2="{lx(min(4, n-1)):.1f}" y2="{y_f5:.1f}" stroke="var(--teal)" stroke-width="2.4" stroke-dasharray="5 3"/>')
    if last5 > 0:
        y_l5 = ly(last5)
        parts.append(f'<line x1="{lx(max(0, n-5)):.1f}" y1="{y_l5:.1f}" x2="{lx1}" y2="{y_l5:.1f}" stroke="var(--bad)" stroke-width="2.4" stroke-dasharray="5 3"/>')

    lat_pts = " ".join(f"{lx(i):.1f},{ly(v):.1f}" for i, v in enumerate(lats))
    parts.append(f'<polyline points="{lat_pts}" fill="none" stroke="var(--navy)" stroke-width="2.2" stroke-linejoin="round"/>')
    for i, v in enumerate(lats):
        parts.append(f'<circle cx="{lx(i):.1f}" cy="{ly(v):.1f}" r="2.6" fill="var(--navy)"/>')

    # Выносим подписи средних в свободную верхнюю зону поверх графика (без пересечения с кривой)
    if first5 > 0:
        bx_f = lx0 + 8
        by_f = ly0 + 8
        parts.append(f'<rect x="{bx_f}" y="{by_f}" width="114" height="20" rx="5" fill="var(--card)" fill-opacity="0.94" stroke="var(--teal)" stroke-width="1.2"/>')
        parts.append(f'<text x="{bx_f + 57}" y="{by_f + 13.5:.1f}" text-anchor="middle" fill="var(--teal)" font-size="10.2" font-weight="700">1–5 ср: {first5:.0f} мс</text>')
    if last5 > 0:
        bx_l = lx1 - 134
        by_l = ly0 + 8
        parts.append(f'<rect x="{bx_l}" y="{by_l}" width="126" height="20" rx="5" fill="var(--card)" fill-opacity="0.94" stroke="var(--bad)" stroke-width="1.2"/>')
        parts.append(f'<text x="{bx_l + 63}" y="{by_l + 13.5:.1f}" text-anchor="middle" fill="var(--bad)" font-size="10.2" font-weight="700">26–30 ср: {last5:.0f} мс</text>')

    # Правая панель: Пила agg_ohlcv_1m
    rx0, rx1, ry0, ry1 = 532, 938, 52, 282
    _, row_max, row_ticks = nice_ticks(max(phys) * 1.15, 5)
    rx = lambda i: rx0 + (i / max(1, n - 1)) * (rx1 - rx0)
    ry = lambda v: ry1 - (v / (row_max or 1.0)) * (ry1 - ry0)

    parts.append(f'<text x="{rx1}" y="40" text-anchor="end" fill="var(--gold)" font-size="10.5" font-weight="700">Пик раздувания: {ctx["max_amp"]:.1f}× ({fint(ctx["max_phys"])} vs {fint(ctx["max_fin"])})</text>')
    for t in row_ticks:
        yy = ry(t)
        parts.append(f'<line x1="{rx0}" y1="{yy:.1f}" x2="{rx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{rx0 - 7}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10.5">{fmt_tick(t)}</text>')

    for xt in x_ticks:
        i = xt - 1
        if 0 <= i < n:
            xx = rx(i)
            parts.append(f'<line x1="{xx:.1f}" y1="{ry1}" x2="{xx:.1f}" y2="{ry1 + 5}" stroke="var(--muted)"/>')
            parts.append(f'<text x="{xx:.1f}" y="{ry1 + 18}" text-anchor="middle" fill="var(--muted)" font-size="10.5">#{xt}</text>')

    # Заливка под пилой
    poly_pts = " ".join(
        [f"{rx(0):.1f},{ry1:.1f}"]
        + [f"{rx(i):.1f},{ry(v):.1f}" for i, v in enumerate(phys)]
        + [f"{rx(n - 1):.1f},{ry1:.1f}"]
    )
    parts.append(f'<polygon points="{poly_pts}" fill="var(--gold)" fill-opacity="0.18"/>')
    phys_pts = " ".join(f"{rx(i):.1f},{ry(v):.1f}" for i, v in enumerate(phys))
    fin_pts = " ".join(f"{rx(i):.1f},{ry(v):.1f}" for i, v in enumerate(fin))
    parts.append(f'<polyline points="{phys_pts}" fill="none" stroke="var(--gold)" stroke-width="2.4" stroke-linejoin="round"/>')
    parts.append(f'<polyline points="{fin_pts}" fill="none" stroke="var(--teal)" stroke-width="2.4" stroke-dasharray="6 3"/>')

    # Точки на пиках (max_phys)
    first_peak_annotated = False
    for i, v in enumerate(phys):
        if v == ctx["max_phys"] and ctx["max_phys"] > 0:
            parts.append(f'<circle cx="{rx(i):.1f}" cy="{ry(v):.1f}" r="3.8" fill="var(--bad)" stroke="var(--card)" stroke-width="1.4"/>')
            if not first_peak_annotated:
                parts.append(f'<text x="{rx(i) + 4:.1f}" y="{ry(v) - 8:.1f}" text-anchor="middle" fill="var(--bad)" font-size="10" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3">{fint(v)} ({ctx["max_amp"]:.1f}×)</text>')
                first_peak_annotated = True

    parts.append(
        '<g transform="translate(56,330)" font-size="10.8" fill="var(--muted)">'
        '<line x1="0" y1="-4" x2="20" y2="-4" stroke="var(--navy)" stroke-width="2.4"/><text x="26" y="0">Latency батча (мс)</text>'
        '<line x1="168" y1="-4" x2="188" y2="-4" stroke="var(--teal)" stroke-width="2.2" stroke-dasharray="5 3"/><text x="194" y="0">Среднее 1–5</text>'
        '<line x1="292" y1="-4" x2="312" y2="-4" stroke="var(--bad)" stroke-width="2.2" stroke-dasharray="5 3"/><text x="318" y="0">Среднее 26–30</text>'
        '<line x1="476" y1="-4" x2="496" y2="-4" stroke="var(--gold)" stroke-width="2.4"/><text x="502" y="0">Физические строки agg_ohlcv_1m</text>'
        f'<line x1="726" y1="-4" x2="746" y2="-4" stroke="var(--teal)" stroke-width="2.4" stroke-dasharray="6 3"/><text x="752" y="0">FINAL строки ({fint(ctx["max_fin"])})</text>'
        '</g>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# График 5: Сценарий 3 (10k → 100k + Mixed OLTP/OLAP на 100k)
# ---------------------------------------------------------------------------

def render_chart5_volume_mixed(ctx):
    tiers = ctx["s3_tiers"]
    mixed = ctx["s3_mixed"]
    deg = ctx["s3_deg"]
    if not tiers:
        return '<div class="empty">Нет данных Сценария 3.</div>'

    t_labels = [f"{int(t['target_trades']) // 1000}k" for t in tiers]
    dedup_rows_m = [
        float((((t.get("query_log") or {}).get("categories") or {}).get("dedup_existing_ids") or {}).get("read_rows") or 0) / 1_000_000.0
        for t in tiers
    ]
    minio_objs = [int(((t.get("telemetry") or {}).get("minio") or {}).get("sandbox_objects") or 0) for t in tiers]

    bf_p50 = [float((((t.get("olap_idle") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50") or 0.0) for t in tiers]
    tw_p50 = [float((((t.get("olap_idle") or {}).get("twins_all") or {}).get("latency_ms") or {}).get("p50") or 0.0) for t in tiers]
    ing_p50 = [float(((t.get("ingest_clean_500") or {}).get("latency_ms") or {}).get("p50") or 0.0) for t in tiers]
    ses_p50 = [float((((t.get("olap_idle") or {}).get("sessions") or {}).get("latency_ms") or {}).get("p50") or 0.0) for t in tiers]

    W, H = 960, 565
    n = len(tiers)

    parts = [
        f'<svg class="viz" viewBox="0 0 {W} {H}" role="img" aria-label="Сценарий 3: деградация от объёма 10k-100k и сравнение Покой vs Mixed на 100k">',
        '<text x="242" y="20" text-anchor="middle" fill="var(--navy)" font-size="12.8" font-weight="700">5A. Скан dedup_existing_ids (млн строк) и MinIO (объекты)</text>',
        '<text x="735" y="20" text-anchor="middle" fill="var(--navy)" font-size="12.8" font-weight="700">5B. OLAP и Ingest p50 в покое (10k → 100k, мс)</text>',
    ]

    # 5A: x=54..424, y=46..226
    ax0, ax1, ay0, ay1 = 54, 424, 46, 226
    _, m_top, m_ticks = nice_ticks(max(dedup_rows_m) * 1.18, 4)
    _, s3_top, s3_ticks = nice_ticks(max(minio_objs) * 1.18, 4)
    ax = lambda i: ax0 + (i + 0.5) * (ax1 - ax0) / n
    ay_m = lambda v: ay1 - (v / (m_top or 1.0)) * (ay1 - ay0)
    ay_s3 = lambda v: ay1 - (v / (s3_top or 1.0)) * (ay1 - ay0)

    parts.append(f'<text x="{ax0}" y="36" fill="var(--teal)" font-size="10" font-weight="600">dedup read_rows (M)</text>')
    parts.append(f'<text x="{ax1}" y="36" text-anchor="end" fill="var(--gold)" font-size="10" font-weight="600">MinIO sandbox-* (шт)</text>')
    for t in m_ticks:
        yy = ay_m(t)
        parts.append(f'<line x1="{ax0}" y1="{yy:.1f}" x2="{ax1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{ax0 - 6}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10">{fmt_tick(t)}M</text>')
    for t in s3_ticks:
        yy = ay_s3(t)
        parts.append(f'<text x="{ax1 + 6}" y="{yy + 4:.1f}" text-anchor="start" fill="var(--gold)" font-size="10">{fmt_tick(t)}</text>')

    bw = 38
    bar_tops_5a = []
    for i, (lbl, mv) in enumerate(zip(t_labels, dedup_rows_m)):
        cx = ax(i)
        top = ay_m(mv)
        bar_tops_5a.append(top)
        parts.append(f'<rect x="{cx - bw/2:.1f}" y="{top:.1f}" width="{bw}" height="{max(2.0, ay1 - top):.1f}" rx="4" fill="var(--teal)" fill-opacity="0.82"/>')
        # Подпись объёма у основания столбца — гарантированно ниже золотых точек/линии MinIO
        lbl_y = ay1 - 7
        parts.append(f'<text x="{cx:.1f}" y="{lbl_y:.1f}" text-anchor="middle" fill="#fff" font-size="9.8" font-weight="700">{mv:.2f}M</text>')
        parts.append(f'<text x="{cx:.1f}" y="{ay1 + 17}" text-anchor="middle" fill="var(--ink)" font-size="11" font-weight="600">{lbl}</text>')

    s3_pts = " ".join(f"{ax(i):.1f},{ay_s3(v):.1f}" for i, v in enumerate(minio_objs))
    parts.append(f'<polyline points="{s3_pts}" fill="none" stroke="var(--gold)" stroke-width="2.5"/>')
    for i, v in enumerate(minio_objs):
        cx, cy = ax(i), ay_s3(v)
        parts.append(f'<circle cx="{cx:.1f}" cy="{cy:.1f}" r="4" fill="var(--gold)" stroke="var(--card)" stroke-width="1.5"/>')
        gold_lbl_y = min(cy - 9, bar_tops_5a[i] - 6)
        parts.append(f'<text x="{cx:.1f}" y="{gold_lbl_y:.1f}" text-anchor="middle" fill="var(--gold)" font-size="10.5" font-weight="700" paint-order="stroke" stroke="var(--code)" stroke-width="3.5">{v}</text>')

    # 5B: x=532..798 + правая колонка подписей x=806..956 (без пересечений с линиями)
    bx0, bx1, by0, by1 = 532, 798, 46, 226
    max_idle = max(bf_p50 + tw_p50 + ing_p50 + ses_p50)
    _, id_top, id_ticks = nice_ticks(max_idle * 1.14, 4)
    bx = lambda i: bx0 + 18 + i * (bx1 - bx0 - 30) / max(1, n - 1)
    by = lambda v: by1 - (v / (id_top or 1.0)) * (by1 - by0)

    for t in id_ticks:
        yy = by(t)
        parts.append(f'<line x1="{bx0}" y1="{yy:.1f}" x2="{bx1}" y2="{yy:.1f}" stroke="var(--line)" stroke-opacity="0.7"/>')
        parts.append(f'<text x="{bx0 - 7}" y="{yy + 4:.1f}" text-anchor="end" fill="var(--muted)" font-size="10">{fmt_tick(t)}</text>')
    for i, lbl in enumerate(t_labels):
        xx = bx(i)
        parts.append(f'<line x1="{xx:.1f}" y1="{by0}" x2="{xx:.1f}" y2="{by1}" stroke="var(--line)" stroke-dasharray="2 3" stroke-opacity="0.5"/>')
        parts.append(f'<text x="{xx:.1f}" y="{by1 + 17}" text-anchor="middle" fill="var(--ink)" font-size="11" font-weight="600">{lbl}</text>')

    idle_series = [
        ("butterfly", bf_p50, "var(--bad)", "2.8"),
        ("twins_all", tw_p50, "var(--navy)", "2.2"),
        ("ingest_500", ing_p50, "var(--teal)", "2.2"),
        ("sessions", ses_p50, "var(--gold)", "2.0"),
    ]
    for name, arr, col, sw in idle_series:
        pts = " ".join(f"{bx(i):.1f},{by(v):.1f}" for i, v in enumerate(arr))
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{col}" stroke-width="{sw}" stroke-linejoin="round"/>')
        for i, v in enumerate(arr):
            parts.append(f'<circle cx="{bx(i):.1f}" cy="{by(v):.1f}" r="3.5" fill="{col}" stroke="var(--card)" stroke-width="1.3"/>')

    # Выносим все 4 подписи серий справа от точки 100k с автоматическим разведением по Y
    bf_ratio = (deg.get("tier_100k_vs_10k_p50_ratio") or {}).get("butterfly")
    end_x = bx(n - 1)
    right_labels = [
        {"y": by(bf_p50[-1]), "col": "var(--bad)", "fw": "700", "text": f"butterfly {bf_p50[-1]:.0f} ({fnum(bf_ratio, 2)}×)"},
        {"y": by(tw_p50[-1]), "col": "var(--navy)", "fw": "600", "text": f"twins {tw_p50[-1]:.0f} мс"},
        {"y": by(ing_p50[-1]), "col": "var(--teal)", "fw": "600", "text": f"ingest {ing_p50[-1]:.0f} мс"},
        {"y": by(ses_p50[-1]), "col": "var(--gold)", "fw": "600", "text": f"sessions {ses_p50[-1]:.0f} мс"},
    ]
    right_labels.sort(key=lambda item: item["y"])
    min_gap = 16.0
    placed = []
    for item in right_labels:
        ly_pos = max(by0 + 8.0, min(by1 - 4.0, item["y"]))
        if placed and ly_pos - placed[-1]["ly"] < min_gap:
            ly_pos = placed[-1]["ly"] + min_gap
        placed.append({**item, "ly": ly_pos})
    # Если нижняя подпись вышла за by1, сдвигаем вверх цепочкой
    if placed and placed[-1]["ly"] > by1 - 2.0:
        placed[-1]["ly"] = by1 - 2.0
        for idx_p in range(len(placed) - 2, -1, -1):
            if placed[idx_p + 1]["ly"] - placed[idx_p]["ly"] < min_gap:
                placed[idx_p]["ly"] = placed[idx_p + 1]["ly"] - min_gap

    lbl_x = end_x + 12.0
    for item in placed:
        parts.append(f'<line x1="{end_x + 4:.1f}" y1="{item["y"]:.1f}" x2="{lbl_x - 3:.1f}" y2="{item["ly"]:.1f}" stroke="{item["col"]}" stroke-opacity="0.55" stroke-width="1.1"/>')
        parts.append(f'<text x="{lbl_x:.1f}" y="{item["ly"] + 3.5:.1f}" text-anchor="start" fill="{item["col"]}" font-size="10.2" font-weight="{item["fw"]}">{esc(item["text"])}</text>')

    # Разделитель и 5C: Покой vs Mixed OLTP/OLAP на 100k (y=282..516)
    parts.append('<line x1="20" y1="264" x2="940" y2="264" stroke="var(--line)" stroke-dasharray="4 4"/>')
    parts.append('<text x="480" y="288" text-anchor="middle" fill="var(--navy)" font-size="13" font-weight="700">5C. Покой vs Mixed OLTP/OLAP на 100k сделок (4 writers × 200 + 2 readers, p50 мс)</text>')

    m_writers = ((mixed.get("writers") or {}).get("latency_ms") or {}).get("p50") or 0.0
    m_readers = mixed.get("readers") or {}
    m_bf = ((m_readers.get("butterfly") or {}).get("latency_ms") or {}).get("p50") or 0.0
    m_tw = ((m_readers.get("twins_all") or {}).get("latency_ms") or {}).get("p50") or 0.0
    m_se = ((m_readers.get("sessions") or {}).get("latency_ms") or {}).get("p50") or 0.0

    mix_rows = [
        ("Writers (POST /ingest)", ing_p50[-1], float(m_writers), ctx["writer_mixed_ratio"]),
        ("GET /market/butterfly", bf_p50[-1], float(m_bf), (deg.get("mixed_vs_idle_100k_p50_ratio") or {}).get("butterfly")),
        ("GET /market/twins (all)", tw_p50[-1], float(m_tw), (deg.get("mixed_vs_idle_100k_p50_ratio") or {}).get("twins_all")),
        ("GET /market/sessions", ses_p50[-1], float(m_se), (deg.get("mixed_vs_idle_100k_p50_ratio") or {}).get("sessions")),
    ]
    cx0, cx1, cy0, cy1 = 175, 810, 304, 504
    _, mix_top, mix_ticks = nice_ticks(max(max(r[1], r[2]) for r in mix_rows) * 1.12, 5)
    cx_fn = lambda v: cx0 + (v / (mix_top or 1.0)) * (cx1 - cx0)

    for t in mix_ticks:
        xx = cx_fn(t)
        parts.append(f'<line x1="{xx:.1f}" y1="{cy0}" x2="{xx:.1f}" y2="{cy1}" stroke="var(--line)" stroke-opacity="0.65"/>')
        parts.append(f'<text x="{xx:.1f}" y="{cy1 + 16}" text-anchor="middle" fill="var(--muted)" font-size="10.5">{fmt_tick(t)} мс</text>')

    rh = (cy1 - cy0) / len(mix_rows)
    for idx, (lbl, idle_v, mix_v, ratio) in enumerate(mix_rows):
        ymid = cy0 + idx * rh + rh * 0.5
        parts.append(f'<text x="{cx0 - 10}" y="{ymid + 4:.1f}" text-anchor="end" fill="var(--ink)" font-size="11.5" font-weight="600">{esc(lbl)}</text>')
        w_idle = max(2.0, cx_fn(idle_v) - cx0)
        w_mix = max(2.0, cx_fn(mix_v) - cx0)
        parts.append(f'<rect x="{cx0}" y="{ymid - 17:.1f}" width="{w_idle:.1f}" height="14" rx="3" fill="var(--teal)" fill-opacity="0.88"/>')
        parts.append(f'<rect x="{cx0}" y="{ymid + 2:.1f}" width="{w_mix:.1f}" height="15" rx="3" fill="var(--bad)" fill-opacity="0.86"/>')
        parts.append(f'<text x="{cx0 + w_idle + 6:.1f}" y="{ymid - 6:.1f}" fill="var(--teal)" font-size="10.2" font-weight="600">{idle_v:.1f} мс</text>')
        r_str = f" ({fnum(ratio, 2)}×)" if _finite(ratio) else ""
        parts.append(f'<text x="{cx0 + w_mix + 6:.1f}" y="{ymid + 13:.1f}" fill="var(--bad)" font-size="10.8" font-weight="700">{mix_v:.1f} мс{r_str}</text>')

    parts.append(
        '<g transform="translate(175,546)" font-size="10.8" fill="var(--muted)">'
        '<rect x="0" y="-9" width="13" height="10" rx="2" fill="var(--teal)"/><text x="18" y="0">Покой на 100k (p50 мс)</text>'
        '<rect x="195" y="-9" width="13" height="10" rx="2" fill="var(--bad)"/><text x="213" y="0">Mixed OLTP/OLAP на 100k (p50 мс и кратность деградации)</text>'
        '</g>'
    )
    parts.append("</svg>")
    return "\n".join(parts)


# ---------------------------------------------------------------------------
# Рендеринг автономного HTML-отчёта
# ---------------------------------------------------------------------------

def render_html(data, ctx):
    meta = ctx["meta"]
    passport = ctx["passport"]
    post = ctx["post_cleanup"]
    s1_c = ctx["s1_cases"]
    s2 = ctx["s2"]
    s2_cmp = ctx["s2_cmp"]
    s3_tiers = ctx["s3_tiers"]
    s3_mixed = ctx["s3_mixed"]
    s3_deg = ctx["s3_deg"]
    s4_steps = ctx["s4_steps"]
    s4_sum = ctx["s4_sum"]
    step_c32 = ctx["step_c32"]
    sb_st = ctx["sb_stages"]
    sb_der = ctx["sb_derived"]
    bottlenecks = build_bottlenecks(ctx)

    b1 = (s1_c.get("batch_1_clean") or {}).get("stats") or {}
    b2000 = (s1_c.get("batch_2000_clean") or {}).get("stats") or {}
    c32_w = step_c32.get("writers") or {}
    c32_lat = c32_w.get("latency_ms") or {}
    bf_ratio = (s3_deg.get("tier_100k_vs_10k_p50_ratio") or {}).get("butterfly")
    m_ratios = s3_deg.get("mixed_vs_idle_100k_p50_ratio") or {}
    r_min = min((_finite(v) for v in m_ratios.values() if _finite(v) is not None), default=None)
    r_max = max((_finite(v) for v in m_ratios.values() if _finite(v) is not None), default=None)
    tag = str(meta.get("tag") or "baseline")

    # Таблица путей (9 таблиц/бакетов)
    path_rows_html = "".join(
        f"<tr><td><b>{esc(s)}</b></td><td><code>{esc(tbl)}</code></td><td>{esc(ops)}</td><td>{esc(eng)}</td></tr>"
        for s, tbl, ops, eng in [
            ("ClickHouse", "ref_sessions", "4× R (ensure, 2× session_windows, FINAL)", "ReplacingMergeTree ORDER BY session_id"),
            ("ClickHouse", "ref_session_instruments", "2× R (admitted_pairs, FINAL)", "ReplacingMergeTree ORDER BY (session_id, ticker_id)"),
            ("ClickHouse", "market_trades", "4× R (before/after + 2× full-scan dedup), 1× W INSERT", "MergeTree ORDER BY (session_id, ticker_id, event_time, source_id, event_id)"),
            ("ClickHouse", "ingest_batches", "3× R (before/after LIKE 'sandbox-%' + _batch_seen), 1× W INSERT", "MergeTree ORDER BY batch_id"),
            ("ClickHouse", "ingest_rejects", "3× R (before/after LIKE + readback), 1× W INSERT (при браке)", "MergeTree ORDER BY (batch_id, row_no)"),
            ("ClickHouse", "agg_ohlcv_1m", "2× R FINAL; с ?candles=1: +1× W full-rebuild, +1× R FINAL", "ReplacingMergeTree(computed_at) ORDER BY (ticker_id, session_id, minute)"),
            ("PostgreSQL", "ingest_jobs", "2× R (LIKE 'sandbox-%'), 1× W INSERT ON CONFLICT DO NOTHING", "PK (batch_id VARCHAR(80))"),
            ("PostgreSQL", "quarantine", "3× R (2× LIKE + readback), R× W (INSERT в цикле N+1)", "PK (batch_id, row_no), FK → ingest_jobs"),
            ("MinIO (S3)", "raw-market", "3× bucket_exists + 2× list_objects('sandbox-'), 1× put_object", "Объекты sandbox-<ms>.jsonl (маскирование запрещённых ID)"),
        ]
    )

    # Таблица Scenario 1
    s1_order = [
        ("batch_1_clean", "batch=1 clean (n=40)"),
        ("batch_50_clean", "batch=50 clean (n=30)"),
        ("batch_500_clean", "batch=500 clean (n=20)"),
        ("batch_2000_clean", "batch=2000 clean (n=10)"),
        ("batch_500_dirty", "batch=500 dirty 85/10/5% (n=20)"),
    ]
    s1_rows_html = []
    for k, title in s1_order:
        if k not in s1_c:
            continue
        st = (s1_c[k].get("stats") or {})
        lat = st.get("latency_ms") or {}
        mt_parts = ((((s1_c[k].get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades") or {}).get("parts")
        s1_rows_html.append(
            f"<tr><td><b>{esc(title)}</b></td><td class='num'>{fnum(st.get('ok_rps'), 2)}</td>"
            f"<td class='num'>{fnum(st.get('trades_per_sec'), 1)}</td><td class='num'><b>{fnum(st.get('accepted_trades_per_sec'), 1)}</b></td>"
            f"<td class='num'>{fnum(lat.get('p50'), 1)}</td><td class='num'>{fnum(lat.get('p95'), 1)}</td>"
            f"<td class='num'>{fnum(lat.get('p99'), 1)}</td><td class='num'>{fint(mt_parts)}</td>"
            f"<td class='num'>{fint(st.get('errors'))}</td></tr>"
        )

    # Таблица Scenario 3 (tiers + mixed)
    s3_rows_html = []
    for t in s3_tiers:
        ded = (((t.get("query_log") or {}).get("categories") or {}).get("dedup_existing_ids") or {}).get("read_rows")
        s3o = ((t.get("telemetry") or {}).get("minio") or {}).get("sandbox_objects")
        mtp = ((((t.get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades") or {}).get("parts")
        ic = ((t.get("ingest_clean_500") or {}).get("latency_ms") or {}).get("p50")
        bf = (((t.get("olap_idle") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50")
        tw = (((t.get("olap_idle") or {}).get("twins_all") or {}).get("latency_ms") or {}).get("p50")
        se = (((t.get("olap_idle") or {}).get("sessions") or {}).get("latency_ms") or {}).get("p50")
        tb = (((t.get("olap_idle") or {}).get("tables") or {}).get("latency_ms") or {}).get("p50")
        s3_rows_html.append(
            f"<tr><td><b>{int(t['target_trades'])//1000}k</b> <small class='mut'>({fint(t.get('actual_sandbox_trades'))})</small></td>"
            f"<td class='num'>{frows_short(ded)}</td><td class='num'>{fint(s3o)}</td><td class='num'>{fint(mtp)}</td>"
            f"<td class='num'>{fnum(ic, 1)}</td><td class='num'><b>{fnum(bf, 1)}</b></td>"
            f"<td class='num'>{fnum(tw, 1)}</td><td class='num'>{fnum(se, 1)}</td><td class='num'>{fnum(tb, 1)}</td></tr>"
        )

    # Таблица Scenario 4
    s4_rows_html = []
    for st in s4_steps:
        w = st.get("writers") or {}
        lat = w.get("latency_ms") or {}
        pg = st.get("pg_activity_peak") or {}
        ct = ((st.get("telemetry") or {}).get("docker") or {}).get("containers") or {}
        ch_c = (ct.get("advisory_firm-clickhouse-1") or {}).get("cpu_perc") or "—"
        pg_c = (ct.get("advisory_firm-postgres-1") or {}).get("cpu_perc") or "—"
        mi_c = (ct.get("advisory_firm-minio-1") or {}).get("cpu_perc") or "—"
        is_peak = st.get("concurrency") == s4_sum.get("peak_ok_rps_at_c")
        badge = " <span class='pill ok'>пик</span>" if is_peak else (" <span class='pill bad'>насыщение</span>" if st.get("concurrency") == step_c32.get("concurrency") else "")
        s4_rows_html.append(
            f"<tr><td><b>c={int(st['concurrency'])}</b>{badge}</td>"
            f"<td class='num'><b>{fnum(w.get('ok_rps'), 2)}</b></td><td class='num'>{fnum(w.get('accepted_trades_per_sec'), 1)}</td>"
            f"<td class='num'>{fnum(lat.get('p50'), 1)}</td><td class='num'>{fnum(lat.get('p95'), 1)}</td><td class='num'>{fnum(lat.get('p99'), 1)}</td>"
            f"<td class='num'><b>{fint(pg.get('peak_total'))}</b> <small class='mut'>({fint(pg.get('peak_idle_in_tx'))} idle_tx)</small></td>"
            f"<td class='num'>{esc(ch_c)} / {esc(pg_c)} / {esc(mi_c)}</td>"
            f"<td class='num'>{fint(w.get('errors'))} / {fint(w.get('skipped_batch'))}</td></tr>"
        )

    # Таблица 10 узких мест
    bn_rows_html = []
    for b in bottlenecks:
        pcls = "bad" if b["prio"] == "P0" else ("run" if b["prio"] == "P1" else "mut")
        bn_rows_html.append(
            f"<tr><td class='num'><b>{b['id']}</b></td>"
            f"<td><span class='pill {pcls}'>{esc(b['prio'])}</span></td>"
            f"<td><b>{esc(b['title'])}</b><br><code class='loc'>{esc(b['loc'])}</code></td>"
            f"<td>{esc(b['evidence'])}</td>"
            f"<td>{esc(b['plan'])}</td>"
            f"<td class='ok-txt'>{esc(b['impact'])}</td></tr>"
        )

    # Паспорт контейнеров (динамически из stand_passport)
    d_cont = ((passport.get("docker_stats") or {}).get("containers") or {})
    ch_info = ((passport.get("api_status") or {}).get("ClickHouse") or {}).get("info") or "23.11"
    pg_info = ((passport.get("api_status") or {}).get("PostgreSQL") or {}).get("info") or "15"
    mi_info = ((passport.get("api_status") or {}).get("MinIO") or {}).get("info") or "1 бакетов"
    ch_cnt = (passport.get("clickhouse") or {}).get("counts") or {}
    pg_cnt = (passport.get("postgresql") or {}).get("counts") or {}
    mi_cnt = passport.get("minio") or {}
    post_ch = post.get("clickhouse_counts") or {}
    post_pg = post.get("postgresql_counts") or {}
    post_mi = post.get("minio") or {}

    return f"""<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Отчёт по нагрузочному тестированию ADM · {esc(tag)}</title>
<style>
:root{{--bg:#f4f6f9;--card:#fff;--ink:#1e293b;--muted:#5b6b7f;--navy:#10243e;--teal:#1f7a7a;--gold:#b97d12;--line:#d5dce6;
--ok:#17803d;--bad:#b42318;--run:#b97d12;--soft:#e9eff6;--code:#f1f4f8;--btn:#10243e;--btnink:#fff}}
:root[data-theme=dark]{{--bg:#0e1726;--card:#16233a;--ink:#e2e8f0;--muted:#9fb0c5;--navy:#cfe0f5;
--teal:#4fc3c3;--gold:#f0b44c;--line:#2b4263;--ok:#4ade80;--bad:#f87171;--run:#f0b44c;--soft:#1c2d47;--code:#101c30;--btn:#cfe0f5;--btnink:#0e1726}}
@media(prefers-color-scheme:dark){{:root:not([data-theme=light]){{--bg:#0e1726;--card:#16233a;--ink:#e2e8f0;--muted:#9fb0c5;--navy:#cfe0f5;
--teal:#4fc3c3;--gold:#f0b44c;--line:#2b4263;--ok:#4ade80;--bad:#f87171;--run:#f0b44c;--soft:#1c2d47;--code:#101c30;--btn:#cfe0f5;--btnink:#0e1726}}}}
*{{box-sizing:border-box}}
body{{margin:0;background:var(--bg);color:var(--ink);font:15px/1.52 Calibri,"Segoe UI",system-ui,sans-serif;overflow-x:hidden}}
header{{padding:16px 24px;display:flex;flex-wrap:wrap;gap:12px;align-items:center;border-bottom:1px solid var(--line);background:var(--card)}}
header h1{{font:700 21px Cambria,Georgia,serif;margin:0;color:var(--navy);margin-right:auto}}
.badge-row{{display:flex;flex-wrap:wrap;gap:8px;align-items:center}}
.chip{{display:inline-flex;align-items:center;gap:6px;padding:3px 11px;border-radius:99px;background:var(--soft);font-size:12.5px;color:var(--ink);border:1px solid var(--line)}}
.chip b{{color:var(--navy)}}
.theme-btn{{border:1px solid var(--line);background:var(--soft);color:var(--navy);border-radius:8px;padding:5px 11px;font:600 12.5px inherit;cursor:pointer}}
.theme-btn:hover{{background:var(--code)}}
main{{max-width:1280px;margin:0 auto;padding:18px 20px 48px}}
section{{margin-bottom:20px}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px 18px}}
h2{{margin:0 0 8px;font:700 18px Cambria,Georgia,serif;color:var(--navy);display:flex;flex-wrap:wrap;align-items:center;gap:8px}}
h3{{margin:14px 0 8px;font-size:15px;color:var(--navy)}}
p{{margin:6px 0 10px}}
.mut{{color:var(--muted)}}
.kpi-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:10px;margin:12px 0}}
.kpi{{background:var(--code);border:1px solid var(--line);border-left:4px solid var(--teal);border-radius:10px;padding:11px 13px}}
.kpi.warn{{border-left-color:var(--gold)}}
.kpi.bad{{border-left-color:var(--bad)}}
.kpi.ok{{border-left-color:var(--ok)}}
.kpi small{{display:block;font-size:12px;color:var(--muted)}}
.kpi b{{display:block;font-size:21px;color:var(--navy);margin:2px 0;font-variant-numeric:tabular-nums}}
.kpi span{{font-size:12px;color:var(--muted)}}
.verdict-box{{border:1px solid var(--line);border-left:4px solid var(--gold);border-radius:10px;padding:12px 14px;background:var(--soft);margin:12px 0}}
.verdict-box b{{color:var(--navy)}}
.viz-box{{background:var(--code);border:1px solid var(--line);border-radius:10px;padding:12px;margin:12px 0}}
.viz{{width:100%;max-width:100%;height:auto;display:block;overflow:visible}}
.tbl-wrap{{overflow-x:auto;border:1px solid var(--line);border-radius:8px;margin:10px 0}}
table{{border-collapse:collapse;width:100%;font-size:13px}}
th{{background:var(--navy);color:var(--bg);text-align:left;padding:7px 10px;white-space:nowrap;font-weight:600}}
td{{padding:7px 10px;border-bottom:1px solid var(--line);vertical-align:top}}
tr:nth-child(even) td{{background:var(--code)}}
.num{{font-variant-numeric:tabular-nums;white-space:nowrap}}
code{{background:var(--code);padding:1px 5px;border-radius:5px;font:12px Consolas,monospace;color:var(--navy)}}
code.loc{{font-size:11.2px;color:var(--teal)}}
pre{{background:var(--code);border:1px solid var(--line);border-radius:8px;padding:10px 12px;overflow-x:auto;font:12.5px/1.45 Consolas,monospace;margin:8px 0;color:var(--ink)}}
.pill{{display:inline-flex;align-items:center;padding:1px 8px;border-radius:99px;font-size:11.5px;font-weight:700;white-space:nowrap}}
.pill.ok{{background:var(--soft);color:var(--ok);border:1px solid var(--ok)}}
.pill.bad{{background:var(--soft);color:var(--bad);border:1px solid var(--bad)}}
.pill.run{{background:var(--soft);color:var(--run);border:1px solid var(--run)}}
.pill.mut{{background:var(--soft);color:var(--muted);border:1px solid var(--line)}}
.ok-txt{{color:var(--ok);font-weight:600}}
.two-col{{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px}}
.note{{border-left:3px solid var(--teal);background:var(--soft);padding:10px 12px;border-radius:0 8px 8px 0;font-size:13.5px;margin:10px 0}}
.toc{{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:16px}}
.toc a{{text-decoration:none;color:var(--navy);background:var(--card);border:1px solid var(--line);border-radius:8px;padding:5px 11px;font-size:13px;font-weight:600}}
.toc a:hover{{background:var(--soft)}}
@media(max-width:720px){{header{{padding:12px 14px}}main{{padding:12px 12px 36px}}.kpi b{{font-size:18px}}}}
</style>
</head>
<body>
<header>
  <h1>Нагрузочное тестирование ADM · отчёт ({esc(tag)})</h1>
  <div class="badge-row">
    <span class="chip">Прогон: <b>{fnum(meta.get('total_elapsed_sec'), 2)} с</b></span>
    <span class="chip">Ошибки HTTP: <b>{fint(s4_sum.get('total_errors'))}</b></span>
    <span class="chip">ClickHouse <b>{esc(ch_info)}</b> · PG <b>{esc(pg_info)}</b></span>
    <button type="button" class="theme-btn" id="themeToggle" onclick="toggleTheme()">Сменить тему</button>
  </div>
</header>
<main>
  <nav class="toc" aria-label="Разделы отчёта">
    <a href="#summary">1. Резюме и KPI</a>
    <a href="#architecture">2. Схема точки входа</a>
    <a href="#chart1">3. Step-Up (c=1..32)</a>
    <a href="#chart2">4. Stage Breakdown</a>
    <a href="#chart3">5. Матрица батчей</a>
    <a href="#chart4">6. Онлайн-свечи</a>
    <a href="#chart5">7. Объём 100k и Mixed</a>
    <a href="#bottlenecks">8. 10 узких мест и план</a>
    <a href="#passport">9. Стенд и воспроизведение</a>
  </nav>

  <!-- 1. Резюме и KPI -->
  <section id="summary" class="card">
    <h2>1. Резюме и ключевые KPI (baseline до оптимизаций)</h2>
    <p class="mut">Исходные данные: <code>{esc(ctx['input_label'])}</code> · 0 изменённых строк продуктового кода и схем БД · старт <code>{esc(str(meta.get('started_at_utc') or '')[:19])}Z</code>, финиш <code>{esc(str(meta.get('finished_at_utc') or '')[:19])}Z</code>.</p>
    <div class="kpi-grid">
      <div class="kpi bad">
        <small>Потолок пропускной способности</small>
        <b>{fnum(s4_sum.get('peak_ok_rps'), 2)} RPS</b>
        <span>Пик на c={fint(s4_sum.get('peak_ok_rps_at_c'))} ({fnum(s4_sum.get('peak_accepted_trades_per_sec'), 1)} acc. trades/s); c={fint(step_c32.get('concurrency'))}: спад до {fnum(c32_w.get('ok_rps'), 2)} RPS</span>
      </div>
      <div class="kpi bad">
        <small>Задержка в насыщении (c={fint(step_c32.get('concurrency'))})</small>
        <b>p50 {fnum((_finite(c32_lat.get('p50')) or 0)/1000, 2)} с</b>
        <span>p95 = {fnum((_finite(c32_lat.get('p95')) or 0)/1000, 2)} с · p99 = {fnum((_finite(c32_lat.get('p99')) or 0)/1000, 2)} с</span>
      </div>
      <div class="kpi warn">
        <small>Одиночная сделка (batch=1)</small>
        <b>{fnum(b1.get('ok_rps'), 2)} RPS</b>
        <span>{fnum(b1.get('trades_per_sec'), 2)} trades/s · p50 = {fnum((b1.get('latency_ms') or {}).get('p50'), 1)} мс</span>
      </div>
      <div class="kpi ok">
        <small>Макс. батч (batch=2000 clean)</small>
        <b>{fnum(b2000.get('trades_per_sec'), 1)} tr/s</b>
        <span>{fnum(b2000.get('ok_rps'), 2)} RPS · p50 = {fnum((b2000.get('latency_ms') or {}).get('p50'), 1)} мс</span>
      </div>
      <div class="kpi warn">
        <small>Деградация butterfly (10k → 100k)</small>
        <b>{fnum(bf_ratio, 2)}×</b>
        <span>p50: {fnum((((ctx['tier_10k'].get('olap_idle') or {}).get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)} → {fnum((((ctx['tier_100k'].get('olap_idle') or {}).get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)} мс</span>
      </div>
      <div class="kpi bad">
        <small>Mixed OLTP/OLAP на 100k</small>
        <b>{fnum(ctx['writer_mixed_ratio'], 1)}× / {fnum(r_min, 2)}–{fnum(r_max, 2)}×</b>
        <span>Writers p50 = {fnum(((s3_mixed.get('writers') or {}).get('latency_ms') or {}).get('p50'), 1)} мс; Readers {fnum(r_min, 2)}–{fnum(r_max, 2)}×</span>
      </div>
      <div class="kpi warn">
        <small>Раздувание agg_ohlcv_1m (?candles=1)</small>
        <b>до {fnum(ctx['max_amp'], 1)}×</b>
        <span>{fint(ctx['max_phys'])} физ. строк vs {fint(ctx['max_fin'])} FINAL ({fint(ctx['max_parts_s2'])} партов)</span>
      </div>
      <div class="kpi">
        <small>CPU БД под стрессом (c=1..32)</small>
        <b>PG {esc(ctx['pg_cpu_range'])}</b>
        <span>CH {esc(ctx['ch_cpu_range'])} · MinIO {esc(ctx['minio_cpu_range'])} · PG peak {fint(s4_sum.get('max_pg_connections_observed'))}/{fint((passport.get('postgresql') or {}).get('max_connections'))}</span>
      </div>
    </div>
    <div class="verdict-box">
      <b>Главный диагноз baseline:</b> СУБД и объектное хранилище практически простаивают по CPU (<code>PG {esc(ctx['pg_cpu_range'])}</code>, <code>CH {esc(ctx['ch_cpu_range'])}</code>, <code>MinIO {esc(ctx['minio_cpu_range'])}</code>),
      но пропускная способность упирается в потолок <b>{fnum(s4_sum.get('peak_ok_rps'), 2)} RPS</b> уже при 16 потоках. Основную задержку создают <b>{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('persist_counts_s3_ch_pg_pct'), 1)}% накладных расходов</b>
      синхронного Python-слоя на каждый запрос: пересоздание клиентов CH/PG/MinIO с DDL, 2× вызов <code>counts()</code> с полным <code>list_objects</code>, двойной full-scan <code>market_trades</code>, N+1 вставки в PG <code>quarantine</code> и линейный рост открытых PG-соединений 1:1 к числу воркеров.
    </div>
  </section>

  <!-- 2. Схема точки входа -->
  <section id="architecture" class="card">
    <h2>2. Точка входа: лог биржевых сделок → 9 таблиц и хранилищ</h2>
    <p>Каждый вызов <code>POST /api/ingest</code> проходит через <b>MinIO</b>, <b>PostgreSQL</b> и <b>ClickHouse</b>, выполняя <b>20–21 запрос к CH</b> (22–23 при <code>?candles=1</code> + 1 DDL), <b>6 + R запросов к PG</b> и <b>6+ HTTP-вызовов к MinIO</b>.</p>
    <div class="viz-box">{render_arch_svg(ctx)}</div>
    <div class="tbl-wrap">
      <table>
        <thead><tr><th>Хранилище</th><th>Таблица / Бакет</th><th>Операции за 1 POST /api/ingest</th><th>Движок / Индекс / Примечание</th></tr></thead>
        <tbody>{path_rows_html}</tbody>
      </table>
    </div>
  </section>

  <!-- 3. График 1: Step-Up -->
  <section id="chart1" class="card">
    <h2>3. График 1 · Сценарий 4: Step-Up стресс до насыщения (c = 1 → 32)</h2>
    <p class="mut">Окно 15 с на каждую ступень, <code>batch=200</code> (90% valid / 5% dup / 5% reject) + 1 фоновый OLAP-читатель (<code>butterfly</code> + <code>sessions</code>). Потолок достигнут на <b>c={fint(s4_sum.get('peak_ok_rps_at_c'))} ({fnum(s4_sum.get('peak_ok_rps'), 2)} RPS)</b>, на c={fint(step_c32.get('concurrency'))} рост пропускной способности прекращается при росте p50 до <b>{fnum(c32_lat.get('p50'), 1)} мс</b>.</p>
    <div class="viz-box">{render_chart1_stepup(ctx)}</div>
    <div class="tbl-wrap">
      <table>
        <thead><tr><th>Ступень</th><th>ok RPS</th><th>Acc. trades/s</th><th>p50, мс</th><th>p95, мс</th><th>p99, мс</th><th>PG peak (idle_in_tx)</th><th>CPU CH / PG / MinIO</th><th>Err / Skip</th></tr></thead>
        <tbody>{"".join(s4_rows_html)}</tbody>
      </table>
    </div>
  </section>

  <!-- 4. График 2: Stage Breakdown -->
  <section id="chart2" class="card">
    <h2>4. График 2 · Разбивка времени запроса (Stage Breakdown, batch=500)</h2>
    <p class="mut">Сравнение <code>dry=1</code> (только валидация + 1× дедупликация: <b>{fnum(sb_der.get('validate_and_dedup_dry_ms'), 2)} мс</b> / <b>{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('dry_validate_dedup_pct'), 1)}%</b>) с полным <code>POST /api/ingest</code> (<b>+{fnum(sb_der.get('persist_counts_s3_ch_pg_overhead_ms'), 2)} мс</b> / <b>{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('persist_counts_s3_ch_pg_pct'), 1)}%</b>), 25 реджектами (<b>+{fnum(sb_der.get('dirty_25_rejects_pg_n_plus_1_overhead_ms'), 2)} мс</b>) и <code>?candles=1</code> (<b>+{fnum(sb_der.get('online_candles_rebuild_overhead_ms'), 2)} мс</b>).</p>
    <div class="viz-box">{render_chart2_breakdown(ctx)}</div>
  </section>

  <!-- 5. График 3: Матрица размеров батча -->
  <section id="chart3" class="card">
    <h2>5. График 3 · Сценарий 1: Матрица размеров батча и бракованного потока</h2>
    <p class="mut">Из-за фиксированных накладных расходов (~370–620 мс на HTTP-запрос) батчирование <code>1 → 2000</code> поднимает пропускную способность по сделкам в <b>{fint((_finite(b2000.get('trades_per_sec')) or 0) / max(0.01, (_finite(b1.get('trades_per_sec')) or 1)))}×</b> (<code>{fnum(b1.get('trades_per_sec'), 2)} → {fnum(b2000.get('trades_per_sec'), 1)} trades/s</code>).</p>
    <div class="viz-box">{render_chart3_matrix(ctx)}</div>
    <div class="tbl-wrap">
      <table>
        <thead><tr><th>Кейс</th><th>ok RPS</th><th>Submitted tr/s</th><th>Accepted tr/s</th><th>p50, мс</th><th>p95, мс</th><th>p99, мс</th><th>CH parts</th><th>Errors</th></tr></thead>
        <tbody>{"".join(s1_rows_html)}</tbody>
      </table>
    </div>
  </section>

  <!-- 6. График 4: Сценарий 2 -->
  <section id="chart4" class="card">
    <h2>6. График 4 · Сценарий 2: Онлайн-пересчёт свечей (<code>?candles=1</code>, 30 × 500 = 15 000 сделок)</h2>
    <p class="mut">Каждый батч заново агрегирует все сделки сессии в <code>agg_ohlcv_1m</code> (<code>ReplacingMergeTree</code>). За 30 батчей <code>build_ohlcv</code> перечитал <b>{fint((ctx['s2_ql'].get('build_ohlcv') or {}).get('read_rows'))}</b> строк, а <code>counts_sandbox_and_seen</code> — <b>{fint((ctx['s2_ql'].get('counts_sandbox_and_seen') or {}).get('read_rows'))}</b> строк ({fnum((ctx['s2_ql'].get('counts_sandbox_and_seen') or {}).get('share_pct'), 1)}% времени CH). Каждые 4–5 батчей число физических строк достигает <b>{fint(ctx['max_phys'])}</b> (<b>{fnum(ctx['max_amp'], 1)}×</b> к {fint(ctx['max_fin'])} FINAL) до фонового слияния ClickHouse.</p>
    <div class="viz-box">{render_chart4_candles(ctx)}</div>
  </section>

  <!-- 7. График 5: Сценарий 3 -->
  <section id="chart5" class="card">
    <h2>7. График 5 · Сценарий 3: Деградация от объёма (10k → 100k) и Mixed OLTP/OLAP</h2>
    <p class="mut">По мере накопления <code>market_trades</code> до 100k сделок линейно растут скан дедупликации (<b>{frows_short((((ctx['tier_10k'].get('query_log') or {}).get('categories') or {}).get('dedup_existing_ids') or {}).get('read_rows'))} → {frows_short((((ctx['tier_100k'].get('query_log') or {}).get('categories') or {}).get('dedup_existing_ids') or {}).get('read_rows'))}</b> строк на 10 батчей) и число объектов MinIO (<b>{fint(((ctx['tier_10k'].get('telemetry') or {}).get('minio') or {}).get('sandbox_objects'))} → {fint(((ctx['tier_100k'].get('telemetry') or {}).get('minio') or {}).get('sandbox_objects'))}</b>). При одновременных 4 писателях и 2 читателях на 100k p50 writers растёт в <b>{fnum(ctx['writer_mixed_ratio'], 2)}×</b>, а OLAP-читателей — в <b>{fnum(r_min, 2)}–{fnum(r_max, 2)}×</b>.</p>
    <div class="viz-box">{render_chart5_volume_mixed(ctx)}</div>
    <div class="tbl-wrap">
      <table>
        <thead><tr><th>Ступень (факт)</th><th>dedup scan</th><th>MinIO obj</th><th>CH parts</th><th>ingest p50</th><th>butterfly p50</th><th>twins p50</th><th>sessions p50</th><th>tables p50</th></tr></thead>
        <tbody>{"".join(s3_rows_html)}</tbody>
      </table>
    </div>
  </section>

  <!-- 8. 10 узких мест и план оптимизации -->
  <section id="bottlenecks" class="card">
    <h2>8. Топ-10 узких мест и план оптимизации на следующий этап</h2>
    <p class="mut">Каждое узкое место привязано к конкретным строкам кода (аудит #25) и подтверждено замерами из <code>results_baseline.json</code>. Все планируемые оптимизации сохраняют совместимость с Proxmox (чистый stdlib + существующие пакеты <code>requirements.txt</code>).</p>
    <div class="tbl-wrap">
      <table>
        <thead><tr><th>#</th><th>Приоритет</th><th>Узкое место и код</th><th>Подтверждение в baseline</th><th>План оптимизации</th><th>Ожидаемый эффект</th></tr></thead>
        <tbody>{"".join(bn_rows_html)}</tbody>
      </table>
    </div>
  </section>

  <!-- 9. Паспорт стенда, методика и воспроизведение -->
  <section id="passport" class="card">
    <h2>9. Паспорт стенда, методика и команды воспроизведения</h2>
    <div class="two-col">
      <div>
        <h3>Характеристики хоста и контейнеров</h3>
        <div class="tbl-wrap">
          <table>
            <tbody>
              <tr><td><b>CPU / RAM хоста</b></td><td>AMD Ryzen 5 7535HS (6C/{fint(passport.get('cpu_count_logical'))}T, 3.30 ГГц) · 15.24 GiB RAM</td></tr>
              <tr><td><b>ОС / Python</b></td><td>{esc(passport.get('os'))} · Python {esc(passport.get('python_version'))} (<code>.venv</code>)</td></tr>
              <tr><td><b>Docker / WSL2</b></td><td>{esc(passport.get('docker_version'))} · WSL2 (12 vCPU / 7.386 GiB RAM)</td></tr>
              <tr><td><b>ClickHouse</b></td><td><code>clickhouse/clickhouse-server:23.11-alpine</code> ({esc(ch_info)}, :8124→8123, RAM: {esc((d_cont.get('advisory_firm-clickhouse-1') or {}).get('mem_usage'))})</td></tr>
              <tr><td><b>PostgreSQL</b></td><td><code>postgres:15-alpine</code> ({esc(pg_info)}, :5433→5432, max_connections={fint((passport.get('postgresql') or {}).get('max_connections'))}, RAM: {esc((d_cont.get('advisory_firm-postgres-1') or {}).get('mem_usage'))})</td></tr>
              <tr><td><b>MinIO (S3)</b></td><td><code>minio/minio:latest</code> ({esc(mi_info)}, :39010→9000, RAM: {esc((d_cont.get('advisory_firm-minio-1') or {}).get('mem_usage'))})</td></tr>
              <tr><td><b>Исходные данные</b></td><td>CH <code>market_trades={fint(ch_cnt.get('market_trades_total'))}</code> (DEMO-SIM={fint(ch_cnt.get('market_trades_demo_sim'))}), <code>agg_ohlcv_1m={fint(ch_cnt.get('agg_ohlcv_1m_final_total'))}</code>; PG <code>ingest_jobs={fint(pg_cnt.get('ingest_jobs_total'))}</code>, <code>quarantine={fint(pg_cnt.get('quarantine_total'))}</code>; MinIO <code>{fint(mi_cnt.get('total_objects'))}</code> объектов ({fint(mi_cnt.get('total_bytes'))} Б)</td></tr>
              <tr><td><b>Пост-очистка</b></td><td>Удалено MinIO sandbox: <b>{fint(post.get('deleted_minio_objects'))}</b>; остаток sandbox: CH=<b>{fint(post_ch.get('market_trades_sandbox'))}</b>, PG=<b>{fint(post_pg.get('ingest_jobs_sandbox'))}</b>, MinIO=<b>{fint(post_mi.get('sandbox_objects'))}</b>; DEMO-SIM=<b>{fint(post_ch.get('market_trades_demo_sim'))}</b> (сохранён)</td></tr>
            </tbody>
          </table>
        </div>
      </div>
      <div>
        <h3>Методика и честные оговорки</h3>
        <div class="note">
          <b>Фоновые контейнеры Docker-хоста:</b> помимо 3 контейнеров ADM на хосте работал <b>21 сторонний контейнер</b> (<code>cvat_*</code> / <code>nuclio_*</code>), который намеренно не останавливался. Абсолютные задержки зафиксированы как единая точка отсчёта (baseline) для сравнения «до/после оптимизаций» на том же стенде.
        </div>
        <div class="note">
          <b>Эталонный лог сделок (<code>advisory_firm/loadtest/sample_trades.jsonl</code>):</b> 200 строк JSONL (<b>170 valid</b>, <b>20 duplicates</b> — внутри- и межпакетных, <b>10 rejects</b> всех 6 правил: <code>forbidden_field</code>, <code>outside_session_hours</code>, <code>bad_price</code>, <code>bad_quantity</code>, <code>ticker_not_admitted_to_session</code>, <code>foreign_source</code>). Детерминированный генератор <code>generator.py</code> моделирует сессию <code>20990103</code> (SBER, <code>2026-10-29T10:00:00..18:50:00</code>, 530 мин) со случайным блужданием цены от 298.50, U-кривой объёма и ~0.8% крупных сделок для <code>butterfly_effect</code>.
        </div>
        <h3>Команды воспроизведения (до / после оптимизации)</h3>
        <pre># 1. Проверка/перезапуск локального стенда (Windows)
powershell -ExecutionPolicy Bypass -File advisory_firm\\deploy\\local_win.ps1 -Action status

# 2. Полный прогон 4 сценариев + stage breakdown (сохранение JSON)
advisory_firm\\.venv\\Scripts\\python.exe -m loadtest.run_loadtest `
  --url http://127.0.0.1:8765 --tag baseline `
  --output advisory_firm/loadtest/results_baseline.json

# 3. Пересборка HTML и Markdown отчётов из любого JSON-прогона
advisory_firm\\.venv\\Scripts\\python.exe advisory_firm/loadtest/render_report.py `
  advisory_firm/loadtest/results_baseline.json `
  --html advisory_firm/loadtest/report.html `
  --md advisory_firm/docs/LOAD_TEST_REPORT.md</pre>
      </div>
    </div>
  </section>
</main>
<script>
function toggleTheme() {{
  const root = document.documentElement;
  const cur = root.getAttribute("data-theme");
  const prefersDark = window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
  const next = cur ? (cur === "dark" ? "light" : "dark") : (prefersDark ? "light" : "dark");
  root.setAttribute("data-theme", next);
}}
</script>
</body>
</html>
"""


# ---------------------------------------------------------------------------
# Рендеринг Markdown-отчёта для репозитория и защиты
# ---------------------------------------------------------------------------

def render_markdown(data, ctx):
    meta = ctx["meta"]
    passport = ctx["passport"]
    post = ctx["post_cleanup"]
    sb_st = ctx["sb_stages"]
    sb_der = ctx["sb_derived"]
    s1_c = ctx["s1_cases"]
    s2 = ctx["s2"]
    s2_cmp = ctx["s2_cmp"]
    s2_ql = ctx["s2_ql"]
    s3_tiers = ctx["s3_tiers"]
    s3_mixed = ctx["s3_mixed"]
    s3_deg = ctx["s3_deg"]
    s4_steps = ctx["s4_steps"]
    s4_sum = ctx["s4_sum"]
    step_c32 = ctx["step_c32"]
    bottlenecks = build_bottlenecks(ctx)

    b1 = (s1_c.get("batch_1_clean") or {}).get("stats") or {}
    b2000 = (s1_c.get("batch_2000_clean") or {}).get("stats") or {}
    c32_w = step_c32.get("writers") or {}
    c32_lat = c32_w.get("latency_ms") or {}
    bf_ratio = (s3_deg.get("tier_100k_vs_10k_p50_ratio") or {}).get("butterfly")
    m_ratios = s3_deg.get("mixed_vs_idle_100k_p50_ratio") or {}
    clean_ql = ((sb_st.get("ingest_clean_500") or {}).get("query_log") or {})
    clean_cats = clean_ql.get("categories") or {}

    ch_cnt = (passport.get("clickhouse") or {}).get("counts") or {}
    pg_cnt = (passport.get("postgresql") or {}).get("counts") or {}
    mi_cnt = passport.get("minio") or {}
    post_ch = post.get("clickhouse_counts") or {}
    post_pg = post.get("postgresql_counts") or {}
    post_mi = post.get("minio") or {}

    lines = [
        f"# Отчёт по нагрузочному тестированию ADM (`{meta.get('tag', 'baseline')}`)",
        "",
        f"- **Стенд:** `{meta.get('base_url', 'http://127.0.0.1:8765')}` | **Окно прогона:** `{meta.get('started_at_utc', '')}` — `{meta.get('finished_at_utc', '')}` (**{fnum(meta.get('total_elapsed_sec'), 2)} с**)",
        f"- **Источник данных:** `{ctx['input_label']}` (0 изменённых строк продуктового кода и схем БД)",
        "- **Интерактивный визуальный отчёт (5 SVG-графиков + схема потока):** `advisory_firm/loadtest/report.html`",
        "",
        "---",
        "",
        "## 1. Резюме и ключевые KPI (baseline до оптимизаций)",
        "",
        "| Метрика | Baseline-значение | Комментарий |",
        "|---|---|---|",
        f"| **Потолок пропускной способности (Step-Up)** | **{fnum(s4_sum.get('peak_ok_rps'), 2)} RPS** (`{fnum(s4_sum.get('peak_accepted_trades_per_sec'), 1)} acc. trades/s`) | Достигнут на `c={fint(s4_sum.get('peak_ok_rps_at_c'))}`; на `c={fint(step_c32.get('concurrency'))}` — плато/спад `{fnum(c32_w.get('ok_rps'), 2)} RPS` |",
        f"| **Задержка в насыщении (`c={fint(step_c32.get('concurrency'))}`)** | **p50 = {fnum((_finite(c32_lat.get('p50')) or 0)/1000, 2)} с**, p95 = {fnum((_finite(c32_lat.get('p95')) or 0)/1000, 2)} с, p99 = {fnum((_finite(c32_lat.get('p99')) or 0)/1000, 2)} с | `{fnum(c32_lat.get('p50'), 1)}` / `{fnum(c32_lat.get('p95'), 1)}` / `{fnum(c32_lat.get('p99'), 1)}` мс, HTTP-ошибок: `{fint(s4_sum.get('total_errors'))}` |",
        f"| **Single-trade ingest (`batch=1`)** | **{fnum(b1.get('ok_rps'), 2)} RPS** (`{fnum(b1.get('trades_per_sec'), 2)} trades/s`) | `p50={fnum((b1.get('latency_ms') or {}).get('p50'), 1)} мс`, `p95={fnum((b1.get('latency_ms') or {}).get('p95'), 1)} мс` |",
        f"| **Макс. скорость батча (`batch=2000 clean`)** | **{fnum(b2000.get('trades_per_sec'), 1)} trades/s** (`{fnum(b2000.get('ok_rps'), 2)} RPS`) | `p50={fnum((b2000.get('latency_ms') or {}).get('p50'), 1)} мс`, `p95={fnum((b2000.get('latency_ms') or {}).get('p95'), 1)} мс` |",
        f"| **Деградация `butterfly` (`10k → 100k`)** | **{fnum(bf_ratio, 2)}×** | `p50`: `{fnum((((ctx['tier_10k'].get('olap_idle') or {}).get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)}` → `{fnum((((ctx['tier_100k'].get('olap_idle') or {}).get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)} мс` (`{frows_short((((ctx['tier_100k'].get('query_log') or {}).get('categories') or {}).get('olap_butterfly') or {}).get('read_rows'))}` строк на 5 запросов) |",
        f"| **Mixed OLTP/OLAP на 100k** | Writers **{fnum(ctx['writer_mixed_ratio'], 1)}×** / Readers **{fnum(m_ratios.get('butterfly'), 2)}–{fnum(m_ratios.get('sessions'), 2)}×** | Writers `p50={fnum(((s3_mixed.get('writers') or {}).get('latency_ms') or {}).get('p50'), 1)} мс`; `butterfly {fnum(m_ratios.get('butterfly'), 2)}×`, `twins {fnum(m_ratios.get('twins_all'), 2)}×`, `sessions {fnum(m_ratios.get('sessions'), 2)}×` |",
        f"| **Раздувание `agg_ohlcv_1m` (`?candles=1`)** | **до {fnum(ctx['max_amp'], 1)}×** (`{fint(ctx['max_phys'])}` vs `{fint(ctx['max_fin'])}` `FINAL`) | Пилообразный рост до {fint(ctx['max_parts_s2'])} партов каждые 4–5 батчей до фонового слияния |",
        f"| **Утилизация CPU БД под стрессом (`c=1..32`)** | **PG `{ctx['pg_cpu_range']}` · CH `{ctx['ch_cpu_range']}` · MinIO `{ctx['minio_cpu_range']}`** | Линейный рост PG-соединений `pg_peak={fint(s4_sum.get('max_pg_connections_observed'))}/{fint((passport.get('postgresql') or {}).get('max_connections'))}` при простаивающем CPU БД |",
        "",
        "> **Главный вывод:** узкое место baseline — не ресурсы СУБД, а синхронные накладные расходы Python-слоя "
        f"(**{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('persist_counts_s3_ch_pg_pct'), 1)}%** времени чистого ingest): "
        "пересоздание клиентов CH/PG/MinIO с DDL на каждый HTTP-запрос, `2× counts()` с полным `s3.list_objects` и `FINAL`, "
        "двойной full-scan `_existing_ids()`, N+1 вставки в PG `quarantine` и отсутствие пула соединений PG.",
        "",
        "---",
        "",
        "## 2. Схема точки входа (лог биржевых сделок → 9 таблиц/хранилищ)",
        "",
        "```mermaid",
        "flowchart LR",
        '  LOG["Лог сделок: POST /api/ingest (20990103, SBER, <=5000)"] --> SVC["Python Service :8765 (20-23 CH + 6+R PG + 6+ MinIO)"]',
        '  SVC --> S3["MinIO raw-market (3x exists, 2x list_objects, 1x put)"]',
        '  SVC --> PG["PostgreSQL 15: ingest_jobs + quarantine (N+1 INSERT)"]',
        '  SVC --> CH["ClickHouse 23.11: ref_*, market_trades (2x full-scan), ingest_*, agg_ohlcv_1m"]',
        '  OLAP["OLAP: sessions, butterfly, twins, tables"] -.-> CH',
        "```",
        "",
        "| Хранилище | Таблица / Бакет | Операции за 1 `POST /api/ingest` | Движок / Индекс / Примечание |",
        "|---|---|---|---|",
        "| **ClickHouse** | `ref_sessions` | `4× R` (`ensure`, `2× session_windows`, `FINAL`) | `ReplacingMergeTree ORDER BY session_id` |",
        "| **ClickHouse** | `ref_session_instruments` | `2× R` (`admitted_pairs`, `FINAL`) | `ReplacingMergeTree ORDER BY (session_id, ticker_id)` |",
        "| **ClickHouse** | `market_trades` | `4× R` (`before`/`after` + **2× full-scan `_existing_ids`**), `1× W` (`INSERT`) | `MergeTree ORDER BY (session_id, ticker_id, event_time, source_id, event_id)` |",
        "| **ClickHouse** | `ingest_batches` | `3× R` (`before`/`after` `LIKE 'sandbox-%'` + `_batch_seen`), `1× W` | `MergeTree ORDER BY batch_id` |",
        "| **ClickHouse** | `ingest_rejects` | `3× R` (`before`/`after` `LIKE` + readback), `1× W` при браке | `MergeTree ORDER BY (batch_id, row_no)` |",
        "| **ClickHouse** | `agg_ohlcv_1m` | `2× R FINAL`; с `?candles=1`: `+1× W` полный пересчёт + `1× R FINAL` | `ReplacingMergeTree(computed_at) ORDER BY (ticker_id, session_id, minute)` |",
        "| **PostgreSQL** | `ingest_jobs` | `2× R` (`LIKE 'sandbox-%'`), `1× W` (`INSERT ON CONFLICT DO NOTHING`) | `PK (batch_id VARCHAR(80))` |",
        "| **PostgreSQL** | `quarantine` | `3× R` (`2× LIKE` + readback), **`R× W` (`INSERT` в цикле N+1)** | `PK (batch_id, row_no)`, `FK -> ingest_jobs` |",
        "| **MinIO (S3)** | `raw-market` | `3× bucket_exists` + **`2× list_objects('sandbox-')`**, `1× put_object` | Объекты `sandbox-<ms>.jsonl` с маскированием запрещённых ID |",
        "",
        "**Итого на 1 запрос `POST /api/ingest`:** **20–21 запрос к CH** (**22–23** с `?candles=1`, плюс `1× CREATE DATABASE IF NOT EXISTS`), **6 + R запросов к PG**, **6+ HTTP-вызовов к MinIO**.",
        "",
        "---",
        "",
        "## 3. Разбивка времени запроса (Stage Breakdown, `batch=500`, `n=10`)",
        "",
        "| Режим | avg, мс | p50, мс | p95, мс | CH-запросов / 10 req | Время CH, мс | Дельта / Доля |",
        "|---|---:|---:|---:|---:|---:|---|",
    ]

    for key, label, note in [
        ("dry_clean_500", "`POST /api/ingest?dry=1` (clean)", f"База валидации + 1× dedup (**{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('dry_validate_dedup_pct'), 1)}%** от clean)"),
        ("ingest_clean_500", "`POST /api/ingest` (clean)", f"**+{fnum(sb_der.get('persist_counts_s3_ch_pg_overhead_ms'), 2)} мс** (**{fnum((sb_der.get('share_of_clean_ingest_pct') or {}).get('persist_counts_s3_ch_pg_pct'), 1)}%**) на запись, 2× counts, S3, PG"),
        ("ingest_dirty_500", "`POST /api/ingest` (dirty, 25 rejects)", f"**+{fnum(sb_der.get('dirty_25_rejects_pg_n_plus_1_overhead_ms'), 2)} мс** к clean (N+1 PG `quarantine` + readback)"),
        ("ingest_candles_500", "`POST /api/ingest?candles=1` (clean)", f"**+{fnum(sb_der.get('online_candles_rebuild_overhead_ms'), 2)} мс** (**{fnum((sb_der.get('share_of_candles_ingest_pct') or {}).get('candles_rebuild_pct'), 1)}%**) на полный пересчёт `build_ohlcv`"),
    ]:
        st = (sb_st.get(key) or {}).get("stats") or {}
        lat = st.get("latency_ms") or {}
        ql = (sb_st.get(key) or {}).get("query_log") or {}
        lines.append(
            f"| {label} | {fnum(lat.get('avg'), 2)} | {fnum(lat.get('p50'), 2)} | {fnum(lat.get('p95'), 2)} | "
            f"{fint(ql.get('total_queries'))} | {fnum(ql.get('total_ms'), 1)} | {note} |"
        )

    lines += [
        "",
        f"### Распределение времени внутри ClickHouse (`ingest_clean_500`, всего `{fint(clean_ql.get('total_queries'))}` запросов, `{fnum(clean_ql.get('total_ms'), 0)} мс`):",
        "",
        "| Категория CH `system.query_log` | Запросов | Время, мс | Доля, % | Прочитано строк |",
        "|---|---:|---:|---:|---:|",
    ]
    for ck, cv in sorted(clean_cats.items(), key=lambda kv: float(kv[1].get("share_pct") or 0), reverse=True):
        if float(cv.get("share_pct") or 0) <= 0 and int(cv.get("count") or 0) == 0:
            continue
        lines.append(
            f"| `{ck}` | {fint(cv.get('count'))} | {fnum(cv.get('total_ms'), 1)} | **{fnum(cv.get('share_pct'), 2)}%** | {fint(cv.get('read_rows'))} |"
        )

    # Сценарий 1
    lines += [
        "",
        "---",
        "",
        "## 4. Сценарий 1 — Матрица размеров батча (`POST /api/ingest`, 1 воркер)",
        "",
        "| Кейс | ok RPS | Submitted trades/s | Accepted trades/s | p50, мс | p95, мс | p99, мс | CH `market_trades` parts | Ошибки |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for k, title in [
        ("batch_1_clean", "`batch=1` clean (n=40)"),
        ("batch_50_clean", "`batch=50` clean (n=30)"),
        ("batch_500_clean", "`batch=500` clean (n=20)"),
        ("batch_2000_clean", "`batch=2000` clean (n=10)"),
        ("batch_500_dirty", "`batch=500` dirty 85/10/5% (n=20)"),
    ]:
        if k not in s1_c:
            continue
        st = s1_c[k].get("stats") or {}
        lat = st.get("latency_ms") or {}
        mtp = ((((s1_c[k].get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades") or {}).get("parts")
        lines.append(
            f"| {title} | {fnum(st.get('ok_rps'), 2)} | {fnum(st.get('trades_per_sec'), 1)} | **{fnum(st.get('accepted_trades_per_sec'), 1)}** | "
            f"{fnum(lat.get('p50'), 1)} | {fnum(lat.get('p95'), 1)} | {fnum(lat.get('p99'), 1)} | {fint(mtp)} | {fint(st.get('errors'))} |"
        )

    # Сценарий 2
    s2_st = s2.get("stats") or {}
    s2_lat = s2_st.get("latency_ms") or {}
    peak_batches = ", ".join(f"#{int(pt['batch_idx'])}" for pt in ctx["s2_curve"] if int(pt.get("agg_physical_sandbox") or 0) == ctx["max_phys"]) or "—"
    lines += [
        "",
        "---",
        "",
        "## 5. Сценарий 2 — Онлайн-пересчёт свечей (`POST /api/ingest?candles=1`, 30 × 500 = 15 000 сделок)",
        "",
        f"- **Итого:** `{fnum(s2_st.get('ok_rps'), 2)} RPS` (`{fnum(s2_st.get('trades_per_sec'), 1)} trades/s`), `p50={fnum(s2_lat.get('p50'), 1)} мс`, `p95={fnum(s2_lat.get('p95'), 1)} мс`, `p99={fnum(s2_lat.get('p99'), 1)} мс`, 0 ошибок.",
        f"- **Дрейф задержки:** среднее первых 5 батчей `{fnum(s2_cmp.get('first_5_avg_ms'), 2)} мс` → последних 5 батчей `{fnum(s2_cmp.get('last_5_avg_ms'), 2)} мс` (**+{fnum(((float(s2_cmp.get('growth_ratio_last5_vs_first5') or 1.0)) - 1.0)*100, 1)}%**).",
        f"- **Пилообразное раздувание `agg_ohlcv_1m` (`ReplacingMergeTree`):** физические строки нарастают до **{fint(ctx['max_phys'])}** против **{fint(ctx['max_fin'])}** `FINAL` (**{fnum(ctx['max_amp'], 1)}×**, {fint(ctx['max_parts_s2'])} партов) каждые 4–5 батчей (пики на батчах {peak_batches}) и сбрасываются к `{fint(ctx['max_fin'])}` после фонового слияния.",
        f"- **Перечитывание данных в CH за 30 батчей:** `build_ohlcv` прочитал **{fint((s2_ql.get('build_ohlcv') or {}).get('read_rows'))}** строк ({fnum((s2_ql.get('build_ohlcv') or {}).get('share_pct'), 2)}% CH), `counts_sandbox_and_seen` — **{fint((s2_ql.get('counts_sandbox_and_seen') or {}).get('read_rows'))}** строк (**{fnum((s2_ql.get('counts_sandbox_and_seen') or {}).get('share_pct'), 2)}%** CH).",
        "",
        "---",
        "",
        "## 6. Сценарий 3 — Деградация от объёма (`10k → 100k`) и Mixed OLTP/OLAP",
        "",
        "| Ступень (факт sandbox) | `dedup` read_rows (10 req) | MinIO `sandbox-*` | CH `market_trades` parts | `ingest_clean` p50, мс | `butterfly` p50, мс | `twins_all` p50, мс | `sessions` p50, мс | `tables` p50, мс |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for t in s3_tiers:
        ded = (((t.get("query_log") or {}).get("categories") or {}).get("dedup_existing_ids") or {}).get("read_rows")
        s3o = ((t.get("telemetry") or {}).get("minio") or {}).get("sandbox_objects")
        mtp = ((((t.get("telemetry") or {}).get("clickhouse") or {}).get("parts") or {}).get("market_trades") or {}).get("parts")
        ic = ((t.get("ingest_clean_500") or {}).get("latency_ms") or {}).get("p50")
        bf = (((t.get("olap_idle") or {}).get("butterfly") or {}).get("latency_ms") or {}).get("p50")
        tw = (((t.get("olap_idle") or {}).get("twins_all") or {}).get("latency_ms") or {}).get("p50")
        se = (((t.get("olap_idle") or {}).get("sessions") or {}).get("latency_ms") or {}).get("p50")
        tb = (((t.get("olap_idle") or {}).get("tables") or {}).get("latency_ms") or {}).get("p50")
        lines.append(
            f"| **{int(t['target_trades'])//1000}k** ({fint(t.get('actual_sandbox_trades'))}) | {fint(ded)} | {fint(s3o)} | {fint(mtp)} | "
            f"{fnum(ic, 1)} | **{fnum(bf, 1)}** | {fnum(tw, 1)} | {fnum(se, 1)} | {fnum(tb, 1)} |"
        )

    m_w = s3_mixed.get("writers") or {}
    m_r = s3_mixed.get("readers") or {}
    idle_100 = ctx["tier_100k"]
    lines += [
        "",
        f"### Mixed OLTP/OLAP на 100k сделок (4 writer × 200 + 2 reader, {fnum(s3_mixed.get('duration_sec'), 1)} с, `pg_peak={fint((s3_mixed.get('pg_activity_peak') or {}).get('peak_total'))}`, `idle_in_tx={fint((s3_mixed.get('pg_activity_peak') or {}).get('peak_idle_in_tx'))}`):",
        "",
        "| Поток | Покой 100k p50, мс | Mixed 100k p50, мс | Mixed p95, мс | Деградация |",
        "|---|---:|---:|---:|---:|",
        f"| **Writers (`POST /api/ingest`)** ({fnum(m_w.get('ok_rps'), 2)} RPS, {fnum(m_w.get('trades_per_sec'), 1)} tr/s) | {fnum(((idle_100.get('ingest_clean_500') or {}).get('latency_ms') or {}).get('p50'), 1)} | **{fnum((m_w.get('latency_ms') or {}).get('p50'), 1)}** | {fnum((m_w.get('latency_ms') or {}).get('p95'), 1)} | **{fnum(ctx['writer_mixed_ratio'], 2)}×** |",
        f"| **`GET /api/market/butterfly`** | {fnum((((idle_100.get('olap_idle') or {}).get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)} | **{fnum(((m_r.get('butterfly') or {}).get('latency_ms') or {}).get('p50'), 1)}** | {fnum(((m_r.get('butterfly') or {}).get('latency_ms') or {}).get('p95'), 1)} | **{fnum(m_ratios.get('butterfly'), 2)}×** |",
        f"| **`GET /api/market/twins` (`mode=all`)** | {fnum((((idle_100.get('olap_idle') or {}).get('twins_all') or {}).get('latency_ms') or {}).get('p50'), 1)} | **{fnum(((m_r.get('twins_all') or {}).get('latency_ms') or {}).get('p50'), 1)}** | {fnum(((m_r.get('twins_all') or {}).get('latency_ms') or {}).get('p95'), 1)} | **{fnum(m_ratios.get('twins_all'), 2)}×** |",
        f"| **`GET /api/market/sessions`** | {fnum((((idle_100.get('olap_idle') or {}).get('sessions') or {}).get('latency_ms') or {}).get('p50'), 1)} | **{fnum(((m_r.get('sessions') or {}).get('latency_ms') or {}).get('p50'), 1)}** | {fnum(((m_r.get('sessions') or {}).get('latency_ms') or {}).get('p95'), 1)} | **{fnum(m_ratios.get('sessions'), 2)}×** |",
        "",
        "---",
        "",
        "## 7. Сценарий 4 — Step-Up стресс до насыщения (`c ∈ {1, 2, 4, 8, 16, 32}`, `batch=200` + фоновый OLAP)",
        "",
        "| Concurrency | ok RPS | Acc. trades/s | p50, мс | p95, мс | p99, мс | `pg_peak` (`idle_in_tx`) | CPU CH / PG / MinIO | Err / Skip |",
        "|---|---:|---:|---:|---:|---:|---:|---|---:|",
    ]
    for st in s4_steps:
        w = st.get("writers") or {}
        lat = w.get("latency_ms") or {}
        pg = st.get("pg_activity_peak") or {}
        ct = ((st.get("telemetry") or {}).get("docker") or {}).get("containers") or {}
        ch_c = (ct.get("advisory_firm-clickhouse-1") or {}).get("cpu_perc") or "—"
        pg_c = (ct.get("advisory_firm-postgres-1") or {}).get("cpu_perc") or "—"
        mi_c = (ct.get("advisory_firm-minio-1") or {}).get("cpu_perc") or "—"
        mark = " **(пик)**" if st.get("concurrency") == s4_sum.get("peak_ok_rps_at_c") else (" **(насыщение)**" if st.get("concurrency") == step_c32.get("concurrency") else "")
        lines.append(
            f"| `c={int(st['concurrency'])}`{mark} | **{fnum(w.get('ok_rps'), 2)}** | {fnum(w.get('accepted_trades_per_sec'), 1)} | "
            f"{fnum(lat.get('p50'), 1)} | {fnum(lat.get('p95'), 1)} | {fnum(lat.get('p99'), 1)} | "
            f"**{fint(pg.get('peak_total'))}** ({fint(pg.get('peak_idle_in_tx'))}) | {ch_c} / {pg_c} / {mi_c} | "
            f"{fint(w.get('errors'))} / {fint(w.get('skipped_batch'))} |"
        )

    lines += [
        "",
        f"*(За все 6 ступеней выполнено {fint(ctx['total_s4_reqs'])} батч-запросов: `errors={fint(s4_sum.get('total_errors'))}`, `skipped_batch={fint(s4_sum.get('total_skipped_batches'))}` — при потолке ~6 RPS коллизии миллисекундного `batch_id` ещё не проявились, но станут неизбежны после ускорения ingest.)*",
        "",
        "---",
        "",
        "## 8. 10 реальных узких мест и план оптимизации на следующий этап",
        "",
        "| # | Приоритет | Узкое место и код | Подтверждение в baseline | План оптимизации | Ожидаемый эффект |",
        "|---:|---|---|---|---|---|",
    ]
    for b in bottlenecks:
        lines.append(
            f"| {b['id']} | **{b['prio']}** | **{b['title']}** (`{b['loc']}`) | {b['evidence']} | {b['plan']} | {b['impact']} |"
        )

    lines += [
        "",
        "---",
        "",
        "## 9. Паспорт стенда, методика и команды воспроизведения",
        "",
        "### Паспорт тестового стенда",
        "",
        "| Параметр | Значение |",
        "|---|---|",
        f"| **CPU / RAM хоста** | AMD Ryzen 5 7535HS (6 ядер / {fint(passport.get('cpu_count_logical'))} потоков, 3.30 ГГц), 15.24 GiB RAM |",
        f"| **ОС / Python** | `{passport.get('os')}` / Python `{passport.get('python_version')}` (`advisory_firm\\.venv`) |",
        f"| **Docker / WSL2** | `{passport.get('docker_version')}`, WSL2 (`5.15.167.4-microsoft-standard-WSL2`, пул ВМ: `12 vCPU`, `7.386 GiB RAM`) |",
        f"| **ClickHouse** | `clickhouse/clickhouse-server:23.11-alpine` (`{((passport.get('api_status') or {}).get('ClickHouse') or {}).get('info')}`, `127.0.0.1:8124→8123`, `nofile=262144`) |",
        f"| **PostgreSQL** | `postgres:15-alpine` (`{((passport.get('api_status') or {}).get('PostgreSQL') or {}).get('info')}`, `127.0.0.1:5433→5432`, `max_connections={fint((passport.get('postgresql') or {}).get('max_connections'))}`) |",
        f"| **MinIO (S3)** | `minio/minio:latest` (`{((passport.get('api_status') or {}).get('MinIO') or {}).get('info')}`, `127.0.0.1:39010→9000`, консоль `:39011`) |",
        f"| **Исходные данные** | CH `market_trades={fint(ch_cnt.get('market_trades_total'))}` (`DEMO-SIM={fint(ch_cnt.get('market_trades_demo_sim'))}`), `agg_ohlcv_1m={fint(ch_cnt.get('agg_ohlcv_1m_final_total'))}`; PG `ingest_jobs={fint(pg_cnt.get('ingest_jobs_total'))}`, `quarantine={fint(pg_cnt.get('quarantine_total'))}`; MinIO `{fint(mi_cnt.get('total_objects'))}` объектов (`{fint(mi_cnt.get('total_bytes'))}` Б) |",
        f"| **Очистка после прогона** | Удалено `{fint(post.get('deleted_minio_objects'))}` объектов MinIO `sandbox-*`; остаток `sandbox`: CH=`{fint(post_ch.get('market_trades_sandbox'))}`, PG=`{fint(post_pg.get('ingest_jobs_sandbox'))}`, MinIO=`{fint(post_mi.get('sandbox_objects'))}`; `DEMO-SIM={fint(post_ch.get('market_trades_demo_sim'))}` (не затронут) |",
        "",
        "### Методика и оговорки",
        "",
        "- **Фоновая нагрузка Docker-хоста:** помимо 3 контейнеров ADM на хосте работал **21 сторонний контейнер** (`cvat_*` / `nuclio_*`), который не останавливался. Замеры фиксируют честный baseline этого стенда для сопоставимого сравнения «до/после оптимизаций».",
        "- **Генератор и эталонный лог (`advisory_firm/loadtest/sample_trades.jsonl`):** детерминированный `TradeLogGenerator` (`advisory_firm/loadtest/generator.py`) формирует пакеты для сессии-песочницы `20990103` (`SBER`, `ticker_id=1`, `source_id=\"MOEX-ISS\"`, окно `2026-10-29T10:00:00..18:50:00`, 530 минут): random walk цены от `298.50`, U-кривая объёма, ~0.8% крупных сделок для `butterfly_effect`. Файл `sample_trades.jsonl` содержит 200 записей (**170 valid / 20 duplicates / 10 rejects** всех 6 правил: `forbidden_field`, `outside_session_hours`, `bad_price`, `bad_quantity`, `ticker_not_admitted_to_session`, `foreign_source`).",
        "",
        "### Команды воспроизведения (сравнение «до/после оптимизации»)",
        "",
        "```powershell",
        "# 1. Проверить статус локального стенда",
        "powershell -ExecutionPolicy Bypass -File advisory_firm\\deploy\\local_win.ps1 -Action status",
        "",
        "# 2. Повторить нагрузочный прогон (замените --tag и --output на optimized после оптимизаций)",
        "advisory_firm\\.venv\\Scripts\\python.exe -m loadtest.run_loadtest `",
        "  --url http://127.0.0.1:8765 `",
        "  --tag baseline `",
        "  --output advisory_firm/loadtest/results_baseline.json",
        "",
        "# 3. Пересобрать HTML- и Markdown-отчёты одной командой",
        "advisory_firm\\.venv\\Scripts\\python.exe advisory_firm/loadtest/render_report.py `",
        "  advisory_firm/loadtest/results_baseline.json `",
        "  --html advisory_firm/loadtest/report.html `",
        "  --md advisory_firm/docs/LOAD_TEST_REPORT.md",
        "```",
        "",
    ]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Генерация HTML и Markdown отчётов по JSON-результатам нагрузочного теста ADM")
    parser.add_argument("input_json", help="Путь к JSON-файлу результатов (например advisory_firm/loadtest/results_baseline.json)")
    parser.add_argument("--html", dest="html_out", default="advisory_firm/loadtest/report.html", help="Путь к выходному HTML-отчёту")
    parser.add_argument("--md", dest="md_out", default="advisory_firm/docs/LOAD_TEST_REPORT.md", help="Путь к выходному Markdown-отчёту")
    args = parser.parse_args()

    in_path = Path(args.input_json)
    data = json.loads(in_path.read_text(encoding="utf-8"))
    data["_input_label"] = args.input_json.replace("\\", "/")
    ctx = extract_summary(data)

    if args.html_out:
        html_path = Path(args.html_out)
        html_path.parent.mkdir(parents=True, exist_ok=True)
        html_text = render_html(data, ctx)
        html_path.write_text(html_text, encoding="utf-8")
        print(f"HTML report written: {html_path} ({len(html_text):,} chars)")

    if args.md_out:
        md_path = Path(args.md_out)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_text = render_markdown(data, ctx)
        md_path.write_text(md_text, encoding="utf-8")
        print(f"Markdown report written: {md_path} ({len(md_text):,} chars)")


if __name__ == "__main__":
    main()
