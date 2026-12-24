# ADM — Аналитика и хранилище данных Мосбиржи

Учебная и демонстрационная система хранения и аналитики рыночных данных Московской биржи на базе **PostgreSQL**, **ClickHouse**, **MinIO (S3)**, **Airflow** и веб-сервиса на **Python** (stdlib HTTP + OpenAPI/Swagger, без тяжёлых фреймворков).

## Что реализовано

- **Трёхконтурное хранилище данных** (PostgreSQL — справочники, клиенты, рекомендации, карантин; ClickHouse — дневные бары, тиковые сделки, минутные свечи `agg_ohlcv_1m`, журналы загрузки, Materialized View `mv_session_trade_counts`; MinIO — сырой слой `raw-market`) и **15 сложных тестов БД** ([`advisory_firm/tests/test_db_complex.py`](advisory_firm/tests/test_db_complex.py)).
- **«Киллер фича» — Поиск двойников рыночных ситуаций** ([`advisory_firm/analytics_firm/market_analysis.py`](advisory_firm/analytics_firm/market_analysis.py), [`advisory_firm/analytics_firm/stats_ci.py`](advisory_firm/analytics_firm/stats_ci.py)):
  - 3 режима поиска: **«Двойники (другие бумаги)»** (`mode=twins`), **«Авторегрессия (та же бумага)»** (`mode=self`), **«Весь рынок»** (`mode=all`);
  - точный двусторонний **доверительный интервал Стьюдента** (`90%` / `95%` / `99%`), `p-value`, корреляция Пирсона `r`, поминутный доверительный коридор (`+1..+30` мин) и автоматический вердикт достоверности (`reliable` / `weak` / `insufficient`) — на чистом Python stdlib;
  - мультитикерные демо-данные `DEMO-SIM` по 5 бумагам (`SBER`, `GAZP`, `LKOH`, `ROSN`, `GMKN`).
- **Биржевой эффект бабочки (VWAP)** — оценка влияния `top-%` крупнейших сделок на средневзвешенную цену и оборот сессии.
- **Нагрузочное тестирование (Baseline) и Оптимизация прямо в веб-интерфейсе** ([`advisory_firm/analytics_firm/optimized.py`](advisory_firm/analytics_firm/optimized.py), [`advisory_firm/service/load_runner.py`](advisory_firm/service/load_runner.py)):
  - 5 живых HTTP-сценариев нагрузки (`ingest_volume`, `analytics_summary`, `twins_storm`, `mixed_realtime`, `concurrency_stress`);
  - реальный переключатель движка `?engine=baseline|optimized` с 8 архитектурными оптимизациями (пулы соединений, ClickHouse Materialized View, SQL push-down VWAP, префиксная дедупликация по PK, пакетный карантин `execute_values`, инкрементальные свечи, watermark-индекс «Двойников» с PAA lower-bound pruning, компактный JSON-ответ) при 1-в-1 эквивалентности результатов;
  - живой парный прогон **«До → После»** в браузере (зафиксированное ускорение на стенде: **×5.12 RPS**, **−73.1% p95**, **−62.5% пик соединений PG**) + подробный baseline-отчёт ([`advisory_firm/docs/LOAD_TEST_REPORT.md`](advisory_firm/docs/LOAD_TEST_REPORT.md) и [`advisory_firm/loadtest/report.html`](advisory_firm/loadtest/report.html)).

---

## Быстрый старт после `git clone` / `git pull`

### Требования

- **Git**
- **Docker Desktop** (Windows / macOS) или **Docker Engine + Docker Compose** (Linux / WSL)
- **Python 3.12+** (на Windows — `py -3.12`)

### Шаг 1. Клонирование или обновление репозитория

```bash
git clone https://github.com/Lexaky/ADM.git
cd ADM
```

Если репозиторий уже склонирован ранее:

```bash
git pull origin main
```

### Шаг 2. Запуск инфраструктуры в Docker (ClickHouse, PostgreSQL, MinIO)

```bash
docker compose -f advisory_firm/docker-compose.yml up -d
docker compose -f advisory_firm/docker-compose.yml ps
```

Дождитесь статуса `Up (healthy)` у всех трёх контейнеров:

| Сервис | Образ | Порт на хосте | Примечание |
|---|---|---|---|
| **ClickHouse** | `clickhouse/clickhouse-server:23.11-alpine` | `127.0.0.1:8124` | БД `service` |
| **PostgreSQL** | `postgres:15-alpine` | `127.0.0.1:5433` | `postgres` / `advisory`, БД `service` |
| **MinIO (S3)** | `minio/minio:latest` | `127.0.0.1:39010` (API), `:39011` (UI) | `testadmin` / `testpass123` |

> Все контейнеры используют Docker named volumes (`clickhouse_data`, `postgres_data`, `minio_data`), поэтому путь к проекту с кириллицей или пробелами не вызывает проблем. Порты `8124` и `5433` выбраны специально, чтобы не конфликтовать с локально установленными ClickHouse (`8123`) и PostgreSQL (`5432`); при желании их можно переопределить через `advisory_firm/.env.local` (шаблон — [`advisory_firm/.env.local.example`](advisory_firm/.env.local.example)).

### Шаг 3. Создание виртуального окружения Python и установка зависимостей

**Windows (PowerShell):**

```powershell
py -3.12 -m venv advisory_firm\.venv
advisory_firm\.venv\Scripts\python.exe -m pip install --upgrade pip
advisory_firm\.venv\Scripts\python.exe -m pip install clickhouse-connect psycopg2-binary minio pytest
```

*(Пакет `pgserver` из `requirements.txt` на Windows не нужен, так как PostgreSQL работает в Docker-контейнере.)*

**Linux / macOS / WSL:**

```bash
python3 -m venv advisory_firm/.venv
advisory_firm/.venv/bin/pip install --upgrade pip
advisory_firm/.venv/bin/pip install clickhouse-connect psycopg2-binary minio pytest
```

### Шаг 4. Запуск веб-сервиса (`http://127.0.0.1:8765`)

**Windows (PowerShell, через готовый скрипт [`advisory_firm/deploy/local_win.ps1`](advisory_firm/deploy/local_win.ps1)):**

```powershell
# Интерактивный запуск (логи в консоли, остановка Ctrl+C)
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action run
```

Управление фоновым процессом на Windows:

```powershell
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action restart  # запуск/перезапуск в фоне
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action status   # проверка /api/status
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action stop     # остановка сервиса
```

**Linux / macOS / WSL (в одну команду):**

```bash
CH_HOST=127.0.0.1 CH_PORT=8124 PG_EXTERNAL=1 \
PG_DSN="host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory" \
MINIO_ENDPOINT=127.0.0.1:39010 MINIO_USER=testadmin MINIO_PASSWORD=testpass123 \
SERVICE_PORT=8765 PYTHONPATH=advisory_firm \
advisory_firm/.venv/bin/python advisory_firm/service/app.py
```

### Шаг 5. Загрузка демо-данных (MOEX + 5 тикеров `DEMO-SIM`)

Выберите один из способов:

1. **Через веб-интерфейс:** откройте `http://127.0.0.1:8765` → вкладка **«Загрузка»** → нажмите **«Загрузить данные (сохранённые ответы биржи)»**.
2. **Через терминал (Windows PowerShell):**
   ```powershell
   powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action seed
   ```
3. **Через терминал (Linux / macOS / WSL):**
   ```bash
   curl -X POST http://127.0.0.1:8765/api/seed \
     -H "Content-Type: application/json" \
     -d '{"live":false,"day":true}'
   ```

### Шаг 6. Что открыть и проверить

- **Веб-интерфейс ADM:** `http://127.0.0.1:8765`
- **OpenAPI / Swagger UI:** `http://127.0.0.1:8765/docs` (схема: `http://127.0.0.1:8765/openapi.json`)
- **MinIO Console:** `http://127.0.0.1:39011` (логин `testadmin`, пароль `testpass123`)
- **Автономный HTML-отчёт baseline-нагрузки:** [`advisory_firm/loadtest/report.html`](advisory_firm/loadtest/report.html)
- **Markdown-отчёт baseline-нагрузки:** [`advisory_firm/docs/LOAD_TEST_REPORT.md`](advisory_firm/docs/LOAD_TEST_REPORT.md)

#### 7 вкладок веб-интерфейса (`http://127.0.0.1:8765`)

| Вкладка | Назначение |
|---|---|
| **Данные** | Просмотр таблиц PostgreSQL (16), ClickHouse (11+) и сырых объектов MinIO (`raw-market`) с пагинацией |
| **Двойники** | Поиск аналогов в 3 режимах (`Двойники`, `Авторегрессия`, `Весь рынок`), сводный SVG-график с доверительным коридором Стьюдента (90/95/99%), таблица горизонтов `+5/+15/+30` мин, `p-value` и вердикт |
| **Эффект бабочки** | Расчёт вклада крупнейших по обороту сделок (`top-%`) в VWAP и оборот сессии |
| **Тесты** | Интерактивный запуск 15 сложных тестов БД с прогрессом, SQL-трассировкой (PG/CH) и выводом `pytest` |
| **Загрузка** | Наполнение БД сохранёнными ответами Мосбиржи или из живого ISS API, моделирование дня и очистка баз |
| **Нагрузка** | Живой запуск 5 сценариев baseline-нагрузки (`quick` / `full`), прогресс, лог, 3 SVG-графика и детализация |
| **Оптимизация** | Карточки 8 архитектурных исправлений, запуск `optimized` и кнопка **«⚡ Парный прогон: Baseline → Оптимизация»** с 3 парными SVG-графиками и таблицей ускорения |

---

## Запуск тестов (`pytest`) и CLI-нагрузки

### Тесты (`pytest`)

**Windows (PowerShell):**

```powershell
# Полный прогон ключевых наборов (119 тестов: БД, контракт, ДИ/двойники, эквивалентность оптимизаций)
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action test `
  tests/test_db_complex.py tests/test_contract.py tests/test_stats_ci.py tests/test_market_analysis.py tests/test_optimized.py

# Отдельно 15 сложных тестов БД
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action test tests/test_db_complex.py -vv

# Отдельно тесты ДИ, двойников и 1-в-1 эквивалентности optimized vs baseline
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action test `
  tests/test_stats_ci.py tests/test_market_analysis.py tests/test_optimized.py -vv
```

**Linux / macOS / WSL:**

```bash
CH_HOST=127.0.0.1 CH_PORT=8124 PG_EXTERNAL=1 \
PG_DSN="host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory" \
MINIO_ENDPOINT=127.0.0.1:39010 MINIO_USER=testadmin MINIO_PASSWORD=testpass123 \
PYTHONPATH=advisory_firm \
advisory_firm/.venv/bin/pytest -q \
  advisory_firm/tests/test_db_complex.py \
  advisory_firm/tests/test_contract.py \
  advisory_firm/tests/test_stats_ci.py \
  advisory_firm/tests/test_market_analysis.py \
  advisory_firm/tests/test_optimized.py
```

### CLI нагрузочное тестирование и пересборка отчётов

**Windows (PowerShell):**

```powershell
# 1. Прогон 4 сценариев + stage breakdown через POST /api/ingest (сохранение в JSON)
$env:CH_HOST="127.0.0.1"; $env:CH_PORT="8124"; $env:PG_EXTERNAL="1"
$env:PG_DSN="host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory"
$env:MINIO_ENDPOINT="127.0.0.1:39010"; $env:MINIO_USER="testadmin"; $env:MINIO_PASSWORD="testpass123"
$env:PYTHONPATH="advisory_firm"
advisory_firm\.venv\Scripts\python.exe -m loadtest.run_loadtest `
  --url http://127.0.0.1:8765 --tag baseline `
  --output advisory_firm/loadtest/results_baseline.json

# 2. Пересборка HTML- и Markdown-отчётов из JSON одной командой
advisory_firm\.venv\Scripts\python.exe advisory_firm/loadtest/render_report.py `
  advisory_firm/loadtest/results_baseline.json `
  --html advisory_firm/loadtest/report.html `
  --md advisory_firm/docs/LOAD_TEST_REPORT.md
```

**Linux / macOS / WSL:**

```bash
CH_HOST=127.0.0.1 CH_PORT=8124 PG_EXTERNAL=1 \
PG_DSN="host=127.0.0.1 port=5433 dbname=service user=postgres password=advisory" \
MINIO_ENDPOINT=127.0.0.1:39010 MINIO_USER=testadmin MINIO_PASSWORD=testpass123 \
PYTHONPATH=advisory_firm \
advisory_firm/.venv/bin/python -m loadtest.run_loadtest \
  --url http://127.0.0.1:8765 --tag baseline \
  --output advisory_firm/loadtest/results_baseline.json

advisory_firm/.venv/bin/python advisory_firm/loadtest/render_report.py \
  advisory_firm/loadtest/results_baseline.json \
  --html advisory_firm/loadtest/report.html \
  --md advisory_firm/docs/LOAD_TEST_REPORT.md
```

---

## Остановка и очистка

```bash
# Остановить контейнеры с сохранением данных в volumes
docker compose -f advisory_firm/docker-compose.yml down

# Остановить контейнеры и полностью удалить volumes (чистая переустановка БД)
docker compose -f advisory_firm/docker-compose.yml down -v
```

На Windows перед остановкой контейнеров можно остановить фоновый Python-сервис:

```powershell
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action stop
```

---

## Структура репозитория

```text
ADM/
├── README.md                                  # Быстрый старт и обзор проекта (этот файл)
└── advisory_firm/
    ├── README.md                              # Подробное описание, Proxmox/WSL/Airflow и ограничения
    ├── docker-compose.yml                     # Локальный стек ClickHouse + PostgreSQL + MinIO
    ├── .env.local.example                     # Шаблон локальных переменных окружения
    ├── requirements.txt                       # Зависимости Python
    ├── schema.sql                             # Схема ClickHouse (бары, сделки, свечи, журналы)
    ├── schema_pg.sql / schema_advisory.sql    # Схема PostgreSQL (справочники, клиенты, рекомендации)
    ├── analytics_firm/
    │   ├── market_analysis.py                 # Поиск двойников (3 режима) и эффект бабочки (VWAP)
    │   ├── stats_ci.py                        # Точный t-ДИ Стьюдента, p-value и вердикт (stdlib)
    │   ├── optimized.py                       # Оптимизированный движок (пулы, MV, SQL push-down, PAA)
    │   ├── demo_fill.py                       # Мультитикерный генератор DEMO-SIM (5 бумаг)
    │   └── loader.py / stack.py / contract.py # Загрузка, дедупликация, обезличивание, карантин
    ├── service/
    │   ├── app.py                             # HTTP/1.1 веб-сервис и API (?engine=baseline|optimized)
    │   ├── index.html                         # Веб-интерфейс (7 вкладок, светлая/тёмная темы, inline SVG)
    │   ├── load_runner.py                     # Фоновый раннер 5 живых нагрузочных сценариев и До/После
    │   ├── openapi.py                         # OpenAPI 3.0.3 спецификация для /docs
    │   └── sandbox.py                         # Песочница загрузки сделок POST /api/ingest
    ├── loadtest/
    │   ├── generator.py / metrics.py          # Генератор лога сделок и сбор телеметрии CH/PG/MinIO
    │   ├── run_loadtest.py                    # CLI нагрузочного тестирования (4 сценария + breakdown)
    │   ├── render_report.py                   # Генератор отчётов из JSON (чистый stdlib)
    │   ├── sample_trades.jsonl                # Эталонный лог сделок (200 записей: valid/dup/6×reject)
    │   ├── results_baseline.json              # Зафиксированные результаты baseline-прогона
    │   └── report.html                        # Автономный HTML-отчёт с 5 SVG-графиками
    ├── deploy/
    │   ├── local_win.ps1                      # Управление стеком и тестами на Windows
    │   └── setup.sh / start.sh / ct/          # Скрипты для Linux / WSL / Proxmox
    ├── dags/advisory_pipeline.py              # DAG Airflow
    ├── docs/
    │   ├── LOAD_TEST_REPORT.md                # Подробный Markdown-отчёт по нагрузке и 10 узким местам
    │   ├── DOCUMENTATION.md / TESTS.md        # Архитектура, модель данных и описание 15 тестов БД
    │   └── DEPLOYMENT_PROXMOX.md              # Развёртывание на Proxmox
    └── tests/
        ├── test_db_complex.py                 # 15 сложных тестов БД (PG + CH)
        ├── test_stats_ci.py                   # 57 unit-тестов статистики и t-ДИ
        ├── test_market_analysis.py            # Интеграционные тесты двойников и VWAP
        ├── test_optimized.py                  # Тесты 1-в-1 эквивалентности optimized vs baseline
        └── test_contract.py                   # Тесты контракта данных и правил карантина
```

Подробная документация по архитектуре, Airflow и развёртыванию на Proxmox находится в [`advisory_firm/README.md`](advisory_firm/README.md) и каталоге [`advisory_firm/docs/`](advisory_firm/docs/).
