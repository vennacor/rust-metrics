# Demo

A small shop in two languages that counts into the same metrics:

- `web/` is a Django app with [django-metrics](https://pypi.org/project/django-metrics/). Each
  order it takes goes on a Redis list as a mail job.
- `worker/` is a Rust program with this library. It takes the jobs, pretends to send the mail and
  counts the result.

Both write `shop_jobs_total` to Redis, so Django's one `/metrics` page has the totals of both.

## Run it

You need Docker with Compose. From the root of the repository:

```bash
docker compose -f demo/docker-compose.yml up -d --build --wait
curl -X POST "http://127.0.0.1:8000/orders"
curl -X POST "http://127.0.0.1:8000/orders?fail=1"
```

Stop it with `docker compose -f demo/docker-compose.yml down -v`. If port 8000 or 9100 is taken,
set `WEB_PORT` or `WORKER_PORT`.

## What to look at

The shared totals, served by Django:

```bash
curl -s http://127.0.0.1:8000/metrics | grep -E 'shop_(jobs_total|job_seconds)'
```

`result="queued"` is counted by Django, `done` and `failed` by the worker. The worker also records
how long each job took in `shop_job_seconds`, which Django never defines.

The worker's own metrics, which are not shared (busy or not, mail time, memory and CPU):

```bash
curl -s http://127.0.0.1:9100/metrics
```

In the code, `worker/src/metrics.rs` has the metric definitions, the `/metrics` port and the flush.
`worker/src/main.rs` has the job loop, records the metrics and has a test that uses the fake.

The namespace, the prefix and the default label are set in both `web/shop.py` and
`worker/src/metrics.rs`. They must be the same, or the two apps do not add up.

## Check it

```bash
docker compose -f demo/docker-compose.yml up -d --build --wait
python3 demo/check.py
docker compose -f demo/docker-compose.yml down -v
```

The check needs a fresh stack. It places orders, compares the totals, then stops the worker with
SIGTERM three times and checks that no count is lost. The worker sends what it has not sent yet
before it exits.
