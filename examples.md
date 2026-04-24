# Примеры

Краткий сценарий использования. Предполагается, что `podman machine start` выполнен и установлен `podman-compose`.

## Запуск

```bash
cp deploy/.env.example deploy/.env
podman-compose -f deploy/docker-compose.yml up -d --build
podman-compose -f deploy/docker-compose.yml ps   # ждём "healthy" (~90 сек)
```

## Отправка события

```bash
curl -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "event_id":"11111111-1111-1111-1111-111111111111",
    "user_id":"demo-user-1",
    "movie_id":"demo-movie-42",
    "event_type":"VIEW_STARTED",
    "timestamp":"2026-04-24T15:00:00Z",
    "device_type":"DESKTOP",
    "session_id":"demo-session-1",
    "progress_seconds":0
  }'
# → {"event_id":"11111111-1111-1111-1111-111111111111"}
```

Встроенный генератор параллельно пишет около 2 событий/сек автоматически.

## Проверка в ClickHouse

```bash
curl "http://localhost:8123/?query=SELECT+count()+FROM+analytics.events_raw"
# → 43517

curl -G http://localhost:8123/ --data-urlencode \
  "query=SELECT event_type_name, count() FROM analytics.events_raw
         GROUP BY event_type_name ORDER BY 2 DESC FORMAT PrettyCompact"
```
```
┌─event_type_name─┬─count()─┐
│ VIEW_STARTED    │   13149 │
│ VIEW_FINISHED   │    9171 │
│ VIEW_PAUSED     │    7914 │
│ VIEW_RESUMED    │    7914 │
│ LIKED           │    2821 │
│ SEARCHED        │    2586 │
└─────────────────┴─────────┘
```

## Запуск агрегации и проверка PostgreSQL

```bash
curl -X POST "http://localhost:8081/recompute?date=$(date -u +%F)"
# → {"date":"2026-04-24","metrics_written":18}

podman exec deploy_postgres_1 psql -U movie -d movie_analytics -c \
  "SELECT metric, dimension, value FROM daily_metrics
   WHERE event_date=CURRENT_DATE ORDER BY metric, dimension;"
```
```
         metric         | dimension |        value
------------------------+-----------+----------------------
 avg_watch_time_seconds |           |   234.4183640126348
 cohort_size            |           |                  56
 dau                    |           |                  56
 retention_d1           |           |                   0
 retention_d7           |           |                   0
 top_movie_views        | movie-001 |                 694
 top_movie_views        | movie-002 |                 598
 ...
 view_conversion        |           |              0.6977
 views_finished         |           |                9171
 views_started          |           |               13149
```

Повторный вызов `POST /recompute` оставляет количество строк прежним (идемпотентный UPSERT).

## Запуск тестов

Для интеграционных тестов требуется поднятый стек и доступный сокет Podman:

```bash
export DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')"
go test -tags=integration -count=1 -timeout=5m ./tests/integration/...
```
```
ok  github.com/soa/hw5/tests/integration  2.3s
```

## Остановка

```bash
podman-compose -f deploy/docker-compose.yml down -v
```
