# Инвестиционное консультирование на данных Мосбиржи

> Для быстрого локального запуска в Docker на Windows / Linux / macOS см. корневой [`../README.md`](../README.md).

Учебный прототип фирмы-аналитика. Фирма берёт рыночные данные Московской биржи, считает показатели
(доходность, волатильность, просадка), готовит рекомендации по акциям с учётом риск-профиля клиента
и публикует их только после проверки вторым человеком. Это не биржа и не торговая система.

Стек (из презентации «Биржа (2).pptx»): **PostgreSQL**, **ClickHouse**, **MinIO**, **Airflow**.
Kafka не используется: консультанту нужны дневные бары, а не поток тиков.

## Что внутри

| Путь | Что это |
|---|---|
| `slides/Консультирование_Мосбиржа.pptx` | презентация (23 слайда: блок-схема, ER-диаграммы PostgreSQL и ClickHouse, процессы, роли, подробное описание тестов, заметки докладчика) |
| `slides/build_deck.js` | скрипт сборки презентации (`npm install pptxgenjs && node build_deck.js`) |
| `schema_pg.sql`, `schema_advisory.sql` | PostgreSQL: справочники, участники, клиенты, журнал рекомендаций |
| `schema.sql` | ClickHouse: бары, сделки, котировки, свечи, журналы |
| `analytics_firm/` | код: контракт данных, загрузка, обезличивание, показатели, рекомендации, задачи, поиск двойников (`market_analysis.py`), точный t-ДИ Стьюдента (`stats_ci.py`), оптимизированный движок (`optimized.py`) и мультитикерные демо-данные (`demo_fill.py`) |
| `dags/advisory_pipeline.py` | DAG Airflow: `init → fetch → load → check → recommend`, по будням в 19:00 |
| `tests/test_db_complex.py` | 15 тестов на сложные задачи БД (PostgreSQL, ClickHouse, сверка между ними) |
| `tests/test_stats_ci.py`, `tests/test_market_analysis.py`, `tests/test_optimized.py` | тесты статистики t-ДИ (57), двойников/VWAP (12) и 1-в-1 эквивалентности оптимизированного движка (12) |
| `tests/fixtures/moex` | реальные данные Мосбиржи для тестов |
| `docker-compose.yml`, `.env.local.example` | локальный Docker-стек (ClickHouse `:8124`, PostgreSQL `:5433`, MinIO `:39010`/`:39011`) на named volumes |
| `deploy/` | скрипты установки и запуска, включая `deploy/local_win.ps1` для Windows PowerShell |
| Swagger | `http://10.50.16.246/docs` (на контейнере) или `/docs` у локального сервиса; спецификация `/openapi.json`, код `service/openapi.py` |
| `service/` | веб-сервис (`http://127.0.0.1:8765`, 7 вкладок в `service/index.html`): **Данные**, **Двойники** (3 режима + ДИ Стьюдента), **Эффект бабочки** (VWAP), **Тесты**, **Загрузка**, **Нагрузка** (baseline), **Оптимизация** (8 исправлений + живое сравнение До/После через `service/load_runner.py`) |
| `loadtest/` | CLI-нагрузчик (`run_loadtest.py`, `generator.py`, `metrics.py`), генератор отчётов (`render_report.py`), эталонный лог (`sample_trades.jsonl`), `results_baseline.json` и автономный HTML-отчёт `report.html` |
| `docs/LOAD_TEST_REPORT.md` | подробный отчёт по baseline нагрузочному тестированию, 10 узким местам и плану оптимизаций |
| `demo/run_demo.py` | демонстрация: данные в БД, открытие/закрытие биржи, тесты, результаты → `demo/report.html` |
| `docs/block_scheme.png`, `docs/how_it_works.gif` | блок-схема и GIF-анимация процесса (`python docs/make_animation.py`) |
| `docs/TESTS.md` | 15 тестов подробно: задача, данные, запрос, ожидаемый результат, что доказывает |
| `docs/DOCUMENTATION.md` | полная документация: архитектура, модель данных, правила загрузки, 15 тестов, сервис, развёртывание, ограничения |
| `docs/examples/` | JSON-примеры для `POST /api/ingest`: чистый пакет, чужие ID, вне часов, дубли, плохие значения, формат ISS |
| `docs/DEPLOYMENT_PROXMOX.md` | развёртывание на Proxmox: контейнер 107, сеть, службы, команды |
| `deploy/ct/` | службы systemd, nginx и скрипт `install_ct.sh` для контейнера |
| `docs/DB_STRUCTURE.md` | структура БД и отличия от слайдов |
| `docs/RECOMMENDATIONS.md` | что не так на исходных слайдах и что лучше |

## Быстрый старт через Docker (Windows / Linux / macOS)

Из корня репозитория (подробная пошаговая инструкция — в [`../README.md`](../README.md)):

```bash
docker compose -f advisory_firm/docker-compose.yml up -d
```

На **Windows (PowerShell)** после создания `.venv` (`py -3.12 -m venv advisory_firm\.venv` и установки `clickhouse-connect psycopg2-binary minio pytest`):

```powershell
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action restart
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action seed
powershell -ExecutionPolicy Bypass -File advisory_firm\deploy\local_win.ps1 -Action test tests/test_db_complex.py tests/test_stats_ci.py tests/test_market_analysis.py tests/test_optimized.py
```

Веб-интерфейс со всеми 7 вкладками (**Данные**, **Двойники**, **Эффект бабочки**, **Тесты**, **Загрузка**, **Нагрузка**, **Оптимизация**) будет доступен на `http://127.0.0.1:8765`, Swagger — на `http://127.0.0.1:8765/docs`.

## Как развернуть (Linux / WSL / Proxmox без Docker)

Нужны: Linux или Ubuntu WSL, Python 3.12, Go (для сборки MinIO), интернет, свободные порты
8123 (ClickHouse), 39010 (MinIO), 8080 (веб-интерфейс Airflow). Sudo не требуется.
Все сервисы слушают только `127.0.0.1`.

```bash
bash deploy/setup.sh                      # установка, около 1 ГБ
bash deploy/start.sh                      # запуск ClickHouse, MinIO, PostgreSQL
bash deploy/airflow.sh test 2026-10-29    # прогон задач DAG по API Мосбиржи
bash deploy/run_tests.sh tests/test_db_complex.py -vv   # 15 тестов БД
bash deploy/demo.sh                       # наглядный отчёт demo/report.html
bash deploy/service.sh                    # сервис просмотра таблиц и тестов, http://127.0.0.1:8765
bash deploy/airflow.sh standalone         # планировщик и веб-интерфейс (не проверялся)
```

Данные и бинарники лежат в `~/advisory-stack` (меняется в `deploy/env.sh`).

На сервере `10.50.16.246` ветка `main` разворачивается автоматически: после push таймер забирает изменения
примерно в течение минуты и перезапускает веб-сервис и Airflow. Подробности и журналы: `docs/DEPLOYMENT_PROXMOX.md`.

## Что проверено, а что нет

- **Проверено.** 15 тестов БД проходят в Ubuntu WSL на настоящих ClickHouse 26.x, PostgreSQL 16,
  MinIO и Airflow 2.10.5. Каждая из пяти задач DAG прогнана вживую: данные забираются из публичного
  API Мосбиржи, сырьё попадает в MinIO, справочники в PostgreSQL, бары в ClickHouse (325 баров,
  5 бумаг, ошибок качества 0), создаётся 10 черновиков рекомендаций. `deploy/start.sh` и
  `deploy/airflow.sh test` запускались из этой папки.
- **Развёрнуто на Proxmox:** контейнер 107, `http://10.50.16.246/`, Airflow `:8080`, PostgreSQL `:5432`, ClickHouse `:8123` (подключение и пароли: `docs/DEPLOYMENT_PROXMOX.md`). Там `setup.sh` прошёл с нуля, все службы подняты, DAG выполнен планировщиком Airflow (два запуска, оба `success`).
- **Не проверено.** Локальный `airflow dags test` в WSL завис; запуск по расписанию в 19:00 МСК дождаться не удалось.
- **Слайды.** Файл прошёл структурную проверку, но визуально не просматривался: в среде не было
  LibreOffice/PowerPoint. Откройте и проверьте, не вылезает ли текст за рамки.

## Ограничения

- Публичный API Мосбиржи отдаёт сделки пустыми, поэтому реальны только дневные бары и справочники.
  Тесты по сделкам используют записи в формате ответа ISS, собранные вручную.
- Дивиденды из API не получены; корпоративные события в тестах заведены вручную.
- Правила рекомендаций учебные (импульс за 20 сессий, фильтр по классу риска, лимит доли позиции).
  Это не инвестиционная методика, и рекомендациями для реальных клиентов считаться не может.
- ClickHouse не проверяет внешние ключи и уникальность: это делает загрузчик.
- Роли реализованы в коде приложения, а не в правах БД.
- Условия лицензии на данные Мосбиржи нужно проверить отдельно.
- Таблицы `signals` и `recommendations` в ClickHouse остались от прежней версии и дублируют журнал
  в PostgreSQL; их стоит удалить.
- Учётные данные MinIO (`testadmin`) тестовые; для чего-либо кроме локальной проверки замените их.
