# Диагностика, готовность и перенос Job

## 7.1–7.2 События Job и связь запросов

Приложение выдаёт JSON-события в stdout. В каждом есть время UTC, уровень и имя события. `job.started` публикуется после сохранения `running`. `job.finished` публикуется после сохранения итогового состояния и содержит операцию, исход и код ошибки. Фоновые события используют `correlation_id` запроса создания. У каждого HTTP-запроса свой UUID и заголовок `X-Correlation-ID`, в том числе у повторного POST. Логи чтения состояния и результата связываются с исходным POST по `job_id`.

В событиях HTTP указываются шаблон маршрута, статус и код ошибки. Приложение не переносит в журнал тело запроса, данные изображения, ключ идемпотентности, заголовки авторизации, фактический URL или текст исключения. Compose отключает стандартный access log Uvicorn, чтобы не записывать пути с пользовательским вводом.

```sh
uv run --python 3.12 --locked pytest tests/test_api.py -k 'job_and_http_events or readiness_recovers'
docker compose logs --no-color app
```

## 7.3 Liveness и readiness

Запустите `docker compose up --build -d --wait`. Приложение применяет миграции, затем запускает процесс HTTP и Runner. `/health/live` проверяет только HTTP-процесс. `/health/ready` проверяет наличие доступной схемы Job и готовность Runner. `/health` оставлен для существующих клиентов readiness.

```sh
base=http://127.0.0.1:8000
app=$(docker compose ps -q app)
docker inspect -f '{{.State.StartedAt}}' "$app"
curl -sS -i "$base/health/ready"
docker compose stop db
curl -sS -i "$base/health/ready"
curl -sS -i "$base/health/live"
docker compose start db
curl -sS --retry 10 --retry-delay 1 -i "$base/health/ready"
docker inspect -f '{{.State.StartedAt}}' "$(docker compose ps -q app)"
```

При прогоне с PostgreSQL 17 получены `200 → 503 storage_unavailable → 200` для readiness и `200 {"status":"ok"}` для liveness во время остановки БД. ID и время запуска контейнера приложения совпали до и после. Runner при потере связи ждёт восстановления, завершает оставшиеся `running` с `execution_interrupted` и продолжает очередь.

## 7.4 Перенос Job из SQLite

Подготовьте тестовый SQLite-файл при помощи прежней версии. Коммит `e6691ae` — `main` после практики 6. В отдельном терминале из родительского каталога рабочего клона:

```sh
git clone https://github.com/AIProgramIngeneering2026/team-meandme.git meandme-p6
cd meandme-p6
git switch --detach e6691ae
export MEANDME_DB="$PWD/p7-legacy.sqlite3"
uv run --python 3.12 --locked alembic upgrade head
uv run --python 3.12 --locked uvicorn meandme.api:create_app --factory --port 8001 --no-access-log
```

Из каталога практики 7, где Compose уже запущен, создайте Job в старом API и сохраните её ID. Здесь `jq` используется только для извлечения полей из JSON.

```sh
legacy=http://127.0.0.1:8001
new=http://127.0.0.1:8000
job_id=$(curl -fsS "$legacy/jobs" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: p7-migration' \
  -d '{"dataset_id":"demo-01","operation":"find_duplicates"}' | jq -r .id)
curl -fsS "$legacy/jobs/$job_id"
```

После состояния `done` сохраните ответы и остановите старое приложение клавишами Ctrl+C в его терминале. Импортируйте файл и сравните ответы.

```sh
evidence=$(mktemp -d)
curl -fsS "$legacy/jobs/$job_id" | jq -S . > "$evidence/job.json"
curl -fsS "$legacy/jobs/$job_id/result" | jq -S . > "$evidence/result.json"
# Остановите старое приложение и укажите фактический путь к его SQLite.
docker compose cp ../meandme-p6/p7-legacy.sqlite3 app:/tmp/p7-legacy.sqlite3
docker compose exec -T app python tools/import_sqlite_jobs.py /tmp/p7-legacy.sqlite3
docker compose exec -T app python tools/import_sqlite_jobs.py /tmp/p7-legacy.sqlite3
curl -fsS "$new/jobs/$job_id" | jq -S . | diff -u "$evidence/job.json" -
curl -fsS "$new/jobs/$job_id/result" | jq -S . | diff -u "$evidence/result.json" -
docker compose exec -T db psql -U meandme -d meandme -Atc 'SELECT version_num FROM alembic_version'
```

Миграция `0001` создала схему PostgreSQL. В пробном переносе Job `09a71e05-c30f-41dc-89cc-abe17a2d6fb5` сохранила состояние `done` и отчёт. Первый импорт добавил одну запись, второй пропустил её. Оба GET вернули `200` с такими же данными, повтор POST с прежним ключом вернул `200` и тот же ID. Импорт сохраняет снимок задания вместе с ключом, корреляцией и результатом. При конфликте с другой записью вся транзакция откатывается.

## 7.5 Запуск из чистого клона

Из корня клона выполните `docker compose up --build -d --wait`, затем вызовите `curl -fsS http://127.0.0.1:8000/health/ready`. База доступна только внутри сети Compose, API размещён на loopback. Профиль по умолчанию использует встроенные изображения. Пример настройки порта и источника находится в `.env.example`. Полный прогон тестов выполняется командой `uv run --python 3.12 --locked pytest --cov`. Остановка — `docker compose down`.

## 7.6 Разбор отказа внешней зависимости

Этот тест поднимает локальный HTTP fake и возвращает три HTTP 503 для первого изображения. Он использует штатный бюджет повторов из практики 6.

```sh
uv run --python 3.12 --locked pytest tests/test_source.py::test_job_stops_after_two_retries \
  -q --log-cli-level=INFO --log-cli-format='%(message)s'
```

Фрагмент прогона для одной Job. В POST и фоновых событиях совпадает `correlation_id`. Запрос результата использует другой `correlation_id` и тот же `job_id`.

```jsonl
{"timestamp":"2026-12-20T12:25:03.581244+00:00","level":"INFO","event":"http.request_finished","correlation_id":"fd07dee8-a0e4-44b5-8318-fe6b66a775e1","job_id":"99cc119b-c6b8-4d45-bfb5-ae1aeedcd83d","route":"/jobs","status":202,"error_code":null}
{"timestamp":"2026-12-20T12:25:03.784774+00:00","level":"INFO","event":"job.started","correlation_id":"fd07dee8-a0e4-44b5-8318-fe6b66a775e1","job_id":"99cc119b-c6b8-4d45-bfb5-ae1aeedcd83d","operation":"find_duplicates","outcome":"running","error_code":null}
{"timestamp":"2026-12-20T12:25:05.311382+00:00","level":"WARNING","event":"job.finished","correlation_id":"fd07dee8-a0e4-44b5-8318-fe6b66a775e1","job_id":"99cc119b-c6b8-4d45-bfb5-ae1aeedcd83d","operation":"find_duplicates","outcome":"failed","error_code":"source_unavailable"}
{"timestamp":"2026-12-20T12:25:05.321996+00:00","level":"WARNING","event":"http.request_finished","correlation_id":"7fc094c2-007b-4d20-98ae-9795028b5931","job_id":"99cc119b-c6b8-4d45-bfb5-ae1aeedcd83d","route":"/jobs/{id}/result","status":409,"error_code":"job_failed"}
```

**Факты из журнала.** API принял задание. Runner начал анализ и сохранил `failed` с кодом `source_unavailable`. Запрос результата вернул `409 job_failed`.

**Гипотезы и проверка.** Код `source_unavailable` может означать недоступность источника, ограничение частоты или сетевой сбой. Журнал приложения не содержит статусы и счётчик отдельных попыток. В тесте три HTTP 503 подтверждает управляемый сервер, а в рабочей среде для проверки причины понадобятся события HTTP-адаптера с номером попытки, статусом или классом сетевой ошибки и временем, либо журнал поставщика.
