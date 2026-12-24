# Отчёт по нагрузочному тестированию ADM (`baseline`)

- **Стенд:** `http://127.0.0.1:8765` | **Окно прогона:** `2026-12-19T06:32:59.042869+00:00` — `2026-12-19T06:39:38.865777+00:00` (**405.12 с**)
- **Источник данных:** `advisory_firm/loadtest/results_baseline.json` (0 изменённых строк продуктового кода и схем БД)
- **Интерактивный визуальный отчёт (5 SVG-графиков + схема потока):** `advisory_firm/loadtest/report.html`

---

## 1. Резюме и ключевые KPI (baseline до оптимизаций)

| Метрика | Baseline-значение | Комментарий |
|---|---|---|
| **Потолок пропускной способности (Step-Up)** | **6.02 RPS** (`1 085.0 acc. trades/s`) | Достигнут на `c=16`; на `c=32` — плато/спад `5.88 RPS` |
| **Задержка в насыщении (`c=32`)** | **p50 = 5.54 с**, p95 = 6.71 с, p99 = 6.98 с | `5 539.5` / `6 705.1` / `6 975.2` мс, HTTP-ошибок: `0` |
| **Single-trade ingest (`batch=1`)** | **2.42 RPS** (`2.42 trades/s`) | `p50=399.0 мс`, `p95=538.5 мс` |
| **Макс. скорость батча (`batch=2000 clean`)** | **2 822.5 trades/s** (`1.41 RPS`) | `p50=618.9 мс`, `p95=753.4 мс` |
| **Деградация `butterfly` (`10k → 100k`)** | **2.53×** | `p50`: `398.4` → `1 008.5 мс` (`543.1k` строк на 5 запросов) |
| **Mixed OLTP/OLAP на 100k** | Writers **5.4×** / Readers **1.95–3.08×** | Writers `p50=2 549.3 мс`; `butterfly 1.95×`, `twins 2.43×`, `sessions 3.08×` |
| **Раздувание `agg_ohlcv_1m` (`?candles=1`)** | **до 5.0×** (`2 650` vs `530` `FINAL`) | Пилообразный рост до 5 партов каждые 4–5 батчей до фонового слияния |
| **Утилизация CPU БД под стрессом (`c=1..32`)** | **PG `0.01–0.02%` · CH `1.50–23.68%` · MinIO `0.00–1.48%`** | Линейный рост PG-соединений `pg_peak=32/100` при простаивающем CPU БД |

> **Главный вывод:** узкое место baseline — не ресурсы СУБД, а синхронные накладные расходы Python-слоя (**72.7%** времени чистого ingest): пересоздание клиентов CH/PG/MinIO с DDL на каждый HTTP-запрос, `2× counts()` с полным `s3.list_objects` и `FINAL`, двойной full-scan `_existing_ids()`, N+1 вставки в PG `quarantine` и отсутствие пула соединений PG.

---

## 2. Схема точки входа (лог биржевых сделок → 9 таблиц/хранилищ)

```mermaid
flowchart LR
  LOG["Лог сделок: POST /api/ingest (20990103, SBER, <=5000)"] --> SVC["Python Service :8765 (20-23 CH + 6+R PG + 6+ MinIO)"]
  SVC --> S3["MinIO raw-market (3x exists, 2x list_objects, 1x put)"]
  SVC --> PG["PostgreSQL 15: ingest_jobs + quarantine (N+1 INSERT)"]
  SVC --> CH["ClickHouse 23.11: ref_*, market_trades (2x full-scan), ingest_*, agg_ohlcv_1m"]
  OLAP["OLAP: sessions, butterfly, twins, tables"] -.-> CH
```

| Хранилище | Таблица / Бакет | Операции за 1 `POST /api/ingest` | Движок / Индекс / Примечание |
|---|---|---|---|
| **ClickHouse** | `ref_sessions` | `4× R` (`ensure`, `2× session_windows`, `FINAL`) | `ReplacingMergeTree ORDER BY session_id` |
| **ClickHouse** | `ref_session_instruments` | `2× R` (`admitted_pairs`, `FINAL`) | `ReplacingMergeTree ORDER BY (session_id, ticker_id)` |
| **ClickHouse** | `market_trades` | `4× R` (`before`/`after` + **2× full-scan `_existing_ids`**), `1× W` (`INSERT`) | `MergeTree ORDER BY (session_id, ticker_id, event_time, source_id, event_id)` |
| **ClickHouse** | `ingest_batches` | `3× R` (`before`/`after` `LIKE 'sandbox-%'` + `_batch_seen`), `1× W` | `MergeTree ORDER BY batch_id` |
| **ClickHouse** | `ingest_rejects` | `3× R` (`before`/`after` `LIKE` + readback), `1× W` при браке | `MergeTree ORDER BY (batch_id, row_no)` |
| **ClickHouse** | `agg_ohlcv_1m` | `2× R FINAL`; с `?candles=1`: `+1× W` полный пересчёт + `1× R FINAL` | `ReplacingMergeTree(computed_at) ORDER BY (ticker_id, session_id, minute)` |
| **PostgreSQL** | `ingest_jobs` | `2× R` (`LIKE 'sandbox-%'`), `1× W` (`INSERT ON CONFLICT DO NOTHING`) | `PK (batch_id VARCHAR(80))` |
| **PostgreSQL** | `quarantine` | `3× R` (`2× LIKE` + readback), **`R× W` (`INSERT` в цикле N+1)** | `PK (batch_id, row_no)`, `FK -> ingest_jobs` |
| **MinIO (S3)** | `raw-market` | `3× bucket_exists` + **`2× list_objects('sandbox-')`**, `1× put_object` | Объекты `sandbox-<ms>.jsonl` с маскированием запрещённых ID |

**Итого на 1 запрос `POST /api/ingest`:** **20–21 запрос к CH** (**22–23** с `?candles=1`, плюс `1× CREATE DATABASE IF NOT EXISTS`), **6 + R запросов к PG**, **6+ HTTP-вызовов к MinIO**.

---

## 3. Разбивка времени запроса (Stage Breakdown, `batch=500`, `n=10`)

| Режим | avg, мс | p50, мс | p95, мс | CH-запросов / 10 req | Время CH, мс | Дельта / Доля |
|---|---:|---:|---:|---:|---:|---|
| `POST /api/ingest?dry=1` (clean) | 113.98 | 114.16 | 134.55 | 86 | 415.0 | База валидации + 1× dedup (**27.3%** от clean) |
| `POST /api/ingest` (clean) | 417.92 | 413.00 | 490.37 | 277 | 1 199.0 | **+303.94 мс** (**72.7%**) на запись, 2× counts, S3, PG |
| `POST /api/ingest` (dirty, 25 rejects) | 511.33 | 506.32 | 627.38 | 270 | 1 226.0 | **+93.41 мс** к clean (N+1 PG `quarantine` + readback) |
| `POST /api/ingest?candles=1` (clean) | 459.03 | 431.57 | 598.10 | 286 | 1 563.0 | **+41.11 мс** (**9.0%**) на полный пересчёт `build_ohlcv` |

### Распределение времени внутри ClickHouse (`ingest_clean_500`, всего `277` запросов, `1 199 мс`):

| Категория CH `system.query_log` | Запросов | Время, мс | Доля, % | Прочитано строк |
|---|---:|---:|---:|---:|
| `counts_sandbox_and_seen` | 90 | 490.0 | **40.87%** | 356 097 |
| `ref_final_lookups` | 66 | 317.0 | **26.44%** | 24 260 |
| `dedup_existing_ids` | 26 | 218.0 | **18.18%** | 472 908 |
| `other` | 70 | 163.0 | **13.59%** | 18 985 |
| `read_rejects_back` | 10 | 11.0 | **0.92%** | 0 |
| `create_db_ddl` | 15 | 0.0 | **0.00%** | 0 |

---

## 4. Сценарий 1 — Матрица размеров батча (`POST /api/ingest`, 1 воркер)

| Кейс | ok RPS | Submitted trades/s | Accepted trades/s | p50, мс | p95, мс | p99, мс | CH `market_trades` parts | Ошибки |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `batch=1` clean (n=40) | 2.42 | 2.4 | **2.4** | 399.0 | 538.5 | 661.8 | 5 | 0 |
| `batch=50` clean (n=30) | 2.53 | 126.6 | **126.6** | 371.0 | 523.5 | 555.1 | 5 | 0 |
| `batch=500` clean (n=20) | 1.52 | 762.3 | **762.3** | 556.8 | 973.1 | 1 111.7 | 1 | 0 |
| `batch=2000` clean (n=10) | 1.41 | 2 822.5 | **2 822.5** | 618.9 | 753.4 | 790.7 | 1 | 0 |
| `batch=500` dirty 85/10/5% (n=20) | 2.19 | 1 093.1 | **929.1** | 433.1 | 498.9 | 508.6 | 1 | 0 |

---

## 5. Сценарий 2 — Онлайн-пересчёт свечей (`POST /api/ingest?candles=1`, 30 × 500 = 15 000 сделок)

- **Итого:** `2.20 RPS` (`1 100.0 trades/s`), `p50=437.7 мс`, `p95=551.9 мс`, `p99=584.4 мс`, 0 ошибок.
- **Дрейф задержки:** среднее первых 5 батчей `474.34 мс` → последних 5 батчей `532.78 мс` (**+12.3%**).
- **Пилообразное раздувание `agg_ohlcv_1m` (`ReplacingMergeTree`):** физические строки нарастают до **2 650** против **530** `FINAL` (**5.0×**, 5 партов) каждые 4–5 батчей (пики на батчах #9, #14, #19, #24, #29) и сбрасываются к `530` после фонового слияния.
- **Перечитывание данных в CH за 30 батчей:** `build_ohlcv` прочитал **385 640** строк (10.97% CH), `counts_sandbox_and_seen` — **3 525 088** строк (**60.30%** CH).

---

## 6. Сценарий 3 — Деградация от объёма (`10k → 100k`) и Mixed OLTP/OLAP

| Ступень (факт sandbox) | `dedup` read_rows (10 req) | MinIO `sandbox-*` | CH `market_trades` parts | `ingest_clean` p50, мс | `butterfly` p50, мс | `twins_all` p50, мс | `sessions` p50, мс | `tables` p50, мс |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **10k** (14 625) | 577 576 | 15 | 1 | 423.1 | **398.4** | 1 029.8 | 294.1 | 324.6 |
| **30k** (34 625) | 1 059 909 | 33 | 4 | 408.2 | **474.6** | 1 295.7 | 77.8 | 503.0 |
| **60k** (64 625) | 1 678 826 | 56 | 5 | 490.8 | **948.7** | 1 130.0 | 310.5 | 275.9 |
| **100k** (104 625) | 2 445 743 | 84 | 6 | 469.5 | **1 008.5** | 688.0 | 87.4 | 262.4 |

### Mixed OLTP/OLAP на 100k сделок (4 writer × 200 + 2 reader, 16.6 с, `pg_peak=4`, `idle_in_tx=4`):

| Поток | Покой 100k p50, мс | Mixed 100k p50, мс | Mixed p95, мс | Деградация |
|---|---:|---:|---:|---:|
| **Writers (`POST /api/ingest`)** (1.45 RPS, 289.4 tr/s) | 469.5 | **2 549.3** | 3 351.8 | **5.43×** |
| **`GET /api/market/butterfly`** | 1 008.5 | **1 968.6** | 2 509.2 | **1.95×** |
| **`GET /api/market/twins` (`mode=all`)** | 688.0 | **1 674.4** | 2 307.2 | **2.43×** |
| **`GET /api/market/sessions`** | 87.4 | **269.3** | 564.7 | **3.08×** |

---

## 7. Сценарий 4 — Step-Up стресс до насыщения (`c ∈ {1, 2, 4, 8, 16, 32}`, `batch=200` + фоновый OLAP)

| Concurrency | ok RPS | Acc. trades/s | p50, мс | p95, мс | p99, мс | `pg_peak` (`idle_in_tx`) | CPU CH / PG / MinIO | Err / Skip |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| `c=1` | **1.23** | 220.9 | 674.3 | 1 500.6 | 1 896.1 | **2** (1) | 23.68% / 0.02% / 0.03% | 0 / 0 |
| `c=2` | **2.60** | 467.1 | 734.2 | 947.4 | 1 150.6 | **2** (2) | 5.57% / 0.02% / 0.05% | 0 / 0 |
| `c=4` | **2.80** | 503.6 | 1 291.9 | 2 065.2 | 2 334.7 | **5** (5) | 1.50% / 0.02% / 0.08% | 0 / 0 |
| `c=8` | **3.51** | 632.3 | 2 459.7 | 3 202.9 | 3 304.0 | **8** (8) | 9.41% / 0.01% / 0.02% | 0 / 0 |
| `c=16` **(пик)** | **6.02** | 1 085.0 | 2 579.3 | 3 073.1 | 3 324.6 | **16** (16) | 2.02% / 0.02% / 0.00% | 0 / 0 |
| `c=32` **(насыщение)** | **5.88** | 1 062.9 | 5 539.5 | 6 705.1 | 6 975.2 | **32** (32) | 2.45% / 0.01% / 1.48% | 0 / 0 |

*(За все 6 ступеней выполнено 352 батч-запросов: `errors=0`, `skipped_batch=0` — при потолке ~6 RPS коллизии миллисекундного `batch_id` ещё не проявились, но станут неизбежны после ускорения ingest.)*

---

## 8. 10 реальных узких мест и план оптимизации на следующий этап

| # | Приоритет | Узкое место и код | Подтверждение в baseline | План оптимизации | Ожидаемый эффект |
|---:|---|---|---|---|---|
| 1 | **P0** | **Пересоздание клиентов CH/PG/MinIO и DDL на каждый HTTP-запрос** (`service/app.py:97-107, analytics_firm/db.py:10-18`) | batch=1 даёт лишь 2.42 RPS (p50=399.0 мс); на c=32 pg_peak=32/100 (32 idle_in_tx) при CPU PG 0.01–0.02% и CH 1.50–23.68%. | Пул соединений PostgreSQL (ThreadedConnectionPool), thread-local клиенты CH и синглтон MinIO; вынести CREATE DATABASE IF NOT EXISTS однократно на старт. | −150..250 мс/запрос, потолок RPS ×2–3, устранение роста соединений PG 1:1. |
| 2 | **P0** | **2× counts() с полным s3.list_objects('sandbox-') и LIKE/FINAL** (`service/sandbox.py:107-118, 137, 151`) | counts_sandbox_and_seen забирает 40.9% CH-времени в ingest_clean_500 и 60.3% (3.53M строк) в Сценарии 2; в MinIO число объектов sandbox-* растёт 15 → 84 (O(N) на запрос). | Убрать before/after counts() с горячего пути POST /api/ingest (вынести в отдельный ?with_counts=1 или UI-запрос), не сканировать MinIO при записи. | −40..60% времени ClickHouse, снятие O(N²) деградации MinIO. |
| 3 | **P0** | **Двойная валидация и двойной full-scan _existing_ids() без фильтра ключа** (`service/sandbox.py:138, analytics_firm/loader.py:14-20, 71`) | dedup_existing_ids линейно сканирует всю market_trades: 577.6k → 2.45M строк (18.2% CH в ingest_clean); ref_final_lookups добавляет ещё 26.4% CH. | Убрать повторный classify_rows(); добавить в _existing_ids() фильтр по session_id и диапазону event_time (попадание в первичный ключ); кеш справочников с коротким TTL. | Снижение скана дедупликации на порядки и −50% ref_final_lookups. |
| 4 | **P0** | **Коллизия миллисекундного batch_id (sandbox-{ms}) и гонка дедупликации** (`service/sandbox.py:139`) | На baseline потолке 6.02 RPS зафиксировано 0/352 skipped_batch, но при росте до 30–100+ RPS совпадение мс неизбежно вызовет перезапись в MinIO и тихую потерю батча. | Генерировать batch_id с уникальным суффиксом sandbox-{ms}-{uuid8}, добавить детерминированную идемпотентность и явный статус конфликта. | Полное устранение риска потери записей при высокой конкурентности. |
| 5 | **P1** | **N+1 вставка карантина в PostgreSQL + двойной readback из CH и PG** (`analytics_firm/stack.py:81-84, service/sandbox.py:142`) | 25 бракованных строк в ingest_dirty_500 добавляют +93.4 мс к clean (417.9 → 511.3 мс). | Заменить цикл INSERT на пакетный psycopg2.extras.execute_values за 1 round-trip; передавать список реджектов в памяти без повторных SELECT из CH и PG. | Снижение штрафа за бракованный батч с +93 мс до < 10 мс. |
| 6 | **P1** | **Полный пересчёт свечей всей сессии на ?candles=1 и раздувание ReplacingMergeTree** (`analytics_firm/analytics.py:10-24, service/sandbox.py:146`) | Пилообразное раздувание agg_ohlcv_1m до 5.0× (2 650 физ. vs 530 FINAL, 5 партов); build_ohlcv перечитал 385.6k строк (+41.1 мс / 9.0%, рост latency +12.3%). | Инкрементальный пересчёт только затронутых батчем минут [min_minute, max_minute] либо переход на Materialized View + AggregatingMergeTree. | Сложность O(batch_minutes) вместо O(session_trades), кратное падение write amplification. |
| 7 | **P1** | **Тяжёлый butterfly_effect: оконная сортировка + выгрузка всей сессии в Python** (`analytics_firm/market_analysis.py:302-322`) | Деградация p50 в 2.53× на 10k → 100k (398.4 → 1 008.5 мс, 40.4% CH на тире 100k); в Mixed на 100k — 1 968.6 мс. | Считать общий VWAP и VWAP без top-N% целиком в SQL ClickHouse, возвращая в Python только агрегаты и LIMIT 30 крупнейших сделок. | Ускорение butterfly на 100k в 15–30× (с ~1000 мс до 20–60 мс). |
| 8 | **P1** | **Мелкие синхронные MergeTree-парты при частых батчах** (`analytics_firm/loader.py:74-82`) | При batch=1 и batch=50 держится 5 активных партов market_trades, при c=32 — 6 партов; при дальнейшем росте RPS возрастёт нагрузка на фоновые слияния и риск Too many parts. | Включить async_insert=1 (с wait_for_async_insert=1 для гарантии записи) или микро-буферизацию одиночных сделок. | Стабильно малое число партов и ускорение SELECT ... FINAL. |
| 9 | **P2** | **Тяжёлый find_twins под Python GIL + ThreadingHTTPServer (HTTP/1.0 без лимита потоков)** (`analytics_firm/market_analysis.py:144-205, service/app.py:461`) | twins_all в Mixed на 100k деградировал в 2.43× (688.0 → 1 674.4 мс); на c=32 p50 writers вырос до 5 539.5 мс при плато RPS (5.88). | Включить HTTP/1.1 keep-alive и ограниченный пул воркеров (или multi-worker WSGI/ASGI); в find_twins фильтровать историю в SQL по minute < target_start и кешировать свечи. | Снижение конкуренции за GIL и выравнивание p95/p99 в Mixed-нагрузке. |
| 10 | **P2** | **Объёмный синхронный JSON-ответ verdict_rows на каждую входную строку** (`service/sandbox.py:92-100, 150`) | Для batch=2000 (2 822.5 trades/s, p50=618.9 мс) и до 5000 строк сервис сериализует ~0.5–1.5 МБ JSON обратно на каждый вызов (на фоне dry=114.0 мс). | Возвращать по умолчанию компактный summary + список rejects; полные построчные verdict_rows отдавать только по явному флагу ?verbose=1 для UI-песочницы. | −80..95% объёма ответа и снижение нагрузки на JSON-сериализацию под GIL. |

---

## 9. Паспорт стенда, методика и команды воспроизведения

### Паспорт тестового стенда

| Параметр | Значение |
|---|---|
| **CPU / RAM хоста** | AMD Ryzen 5 7535HS (6 ядер / 12 потоков, 3.30 ГГц), 15.24 GiB RAM |
| **ОС / Python** | `Windows-11-10.0.26300-SP0` / Python `3.12.0` (`advisory_firm\.venv`) |
| **Docker / WSL2** | `Docker version 27.4.0, build bde2b89`, WSL2 (`5.15.167.4-microsoft-standard-WSL2`, пул ВМ: `12 vCPU`, `7.386 GiB RAM`) |
| **ClickHouse** | `clickhouse/clickhouse-server:23.11-alpine` (`23.11.5.29`, `127.0.0.1:8124→8123`, `nofile=262144`) |
| **PostgreSQL** | `postgres:15-alpine` (`15.18`, `127.0.0.1:5433→5432`, `max_connections=100`) |
| **MinIO (S3)** | `minio/minio:latest` (`1 бакетов`, `127.0.0.1:39010→9000`, консоль `:39011`) |
| **Исходные данные** | CH `market_trades=14 458` (`DEMO-SIM=14 400`), `agg_ohlcv_1m=7 238`; PG `ingest_jobs=2`, `quarantine=5`; MinIO `11` объектов (`78 315` Б) |
| **Очистка после прогона** | Удалено `99` объектов MinIO `sandbox-*`; остаток `sandbox`: CH=`0`, PG=`0`, MinIO=`0`; `DEMO-SIM=14 400` (не затронут) |

### Методика и оговорки

- **Фоновая нагрузка Docker-хоста:** помимо 3 контейнеров ADM на хосте работал **21 сторонний контейнер** (`cvat_*` / `nuclio_*`), который не останавливался. Замеры фиксируют честный baseline этого стенда для сопоставимого сравнения «до/после оптимизаций».
- **Генератор и эталонный лог (`advisory_firm/loadtest/sample_trades.jsonl`):** детерминированный `TradeLogGenerator` (`advisory_firm/loadtest/generator.py`) формирует пакеты для сессии-песочницы `20990103` (`SBER`, `ticker_id=1`, `source_id="MOEX-ISS"`, окно `2026-10-29T10:00:00..18:50:00`, 530 минут): random walk цены от `298.50`, U-кривая объёма, ~0.8% крупных сделок для `butterfly_effect`. Файл `sample_trades.jsonl` содержит 200 записей (**170 valid / 20 duplicates / 10 rejects** всех 6 правил: `forbidden_field`, `outside_session_hours`, `bad_price`, `bad_quantity`, `ticker_not_admitted_to_session`, `foreign_source`).

### Команды воспроизведения (сравнение «до/после оптимизации»)

```powershell
# 1. Проверить статус локального стенда
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action status

# 2. Повторить нагрузочный прогон (замените --tag и --output на optimized после оптимизаций)
advisory_firm\.venv\Scripts\python.exe -m loadtest.run_loadtest `
  --url http://127.0.0.1:8765 `
  --tag baseline `
  --output advisory_firm/loadtest/results_baseline.json

# 3. Пересобрать HTML- и Markdown-отчёты одной командой
advisory_firm\.venv\Scripts\python.exe advisory_firm/loadtest/render_report.py `
  advisory_firm/loadtest/results_baseline.json `
  --html advisory_firm/loadtest/report.html `
  --md advisory_firm/docs/LOAD_TEST_REPORT.md
```
