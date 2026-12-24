# Demo

A small shop in two languages that counts into the same metrics:

- `web/` is a Django app with [django-metrics](https://pypi.org/project/django-metrics/). Each
  order it takes goes on a Redis list as a mail job.
- `worker/` is a Rust program with this library. It takes the jobs, pretends to send the mail and
  counts the result.
- `worker-plain/` is the same Rust program without this library, to compare the two.

Django and the worker both write `shop_jobs_total` to Redis, so Django's one `/metrics` page has the
totals of both.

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

## With and without the library

`worker-plain` does the same job with the `prometheus` and `redis` crates in place of the library. It
passes the same check. Set `WORKER` to run it, here and in the commands above:

```bash
export WORKER=worker-plain
docker compose -f demo/docker-compose.yml up -d --build --wait
```

| | `worker`, with the library | `worker-plain`, without it |
| --- | --- | --- |
| Lines of metrics code | 80 (65 + 15) | 188 (173 + 15) |
| Crates it builds | 78 | 70 |
| Wrong number of labels, shared metric | Does not compile | Does not compile |
| Wrong number of labels, local metric | Does not compile | Panics when it records, and the worker exits. The test finds it |
| Redis is down | A job never waits to be counted. While it cannot connect, counts stay in memory. They are lost if the worker stops first. If the connection breaks while a group of up to 200 series is being sent, or the answer takes longer than a second, the group is not sent again, and the totals may already include it | A job never waits to be counted. While it cannot connect, counts stay in memory. They are lost if the worker stops first. If the connection breaks while a batch is being sent, or the answer takes longer than a second, the batch is not sent again, and the totals may already include it |
| Redis stalls for a moment | The same as the plain worker: it waits up to one second for an answer. It checks the connection before each group, and if it cannot connect again, the counts stay in memory | It waits up to one second for an answer. It checks the connection before each batch, and if it cannot connect again, the counts stay in memory |
| Redis answers but refuses the write, for example when it is out of memory | The refused counts are dropped. Each series is stored completely or not at all | That batch is dropped. If only some of its commands fail, it is stored in part |
| How it is tested | `handle` with the library's fake, no Redis. The library tests its own writes to Redis | `handle`, then it reads its own totals, no Redis. The writes to Redis are tested only by `check.py` on the full stack |

In this demo the jobs are in the same Redis, so neither worker gets a new job while it is down.

### How the lines are counted

Counted are the lines of `src/metrics.rs` that are not blank, plus the lines of `src/main.rs` that
mention `metrics`. Tests are left out. `tracing_subscriber::fmt::init()` in the library's worker also
counts, because it is only there to show the library's reports. A call that is split over several
lines counts once in `main.rs`. From the root of the repository:

```bash
for w in worker worker-plain; do
  echo "$w"
  awk '/^#\[cfg\(test\)\]/ { exit } NF' "demo/$w/src/metrics.rs" | wc -l
  awk '/^#\[cfg\(test\)\]/ { exit } /metrics|tracing_subscriber::fmt::init/' "demo/$w/src/main.rs" | wc -l
done
```

The plain worker connects with the job loop's `connect` function. Both workers have it in `main.rs`,
so it is not counted.

The library itself is 1,852 lines, counted the same way: not blank, without tests, but with its
doc comments. Someone has to maintain them, but an app does not write them:

```bash
find src -name '*.rs' ! -name tests.rs -exec awk '
  FNR == 1 { tests = 0 }
  /^#\[cfg\(test\)\]/ { getline; tests = /\{/; next }
  !tests && NF' {} + | wc -l
```

The crates, without the worker itself:

```bash
for w in worker worker-plain; do
  cargo tree --locked --manifest-path demo/Cargo.toml -p "$w" -e normal \
    --target x86_64-unknown-linux-gnu --prefix none --no-dedupe | sort -u | grep -vc '^worker'
done
```

### What only the library does

- It refuses to write when the metric in Redis has other labels or buckets, or when the store has
  another layout version. The plain worker does not look and adds its values anyway.
- It ties the label names to the number of values. In the plain worker both are written by hand in
  `pipeline`. If they do not match, a wrong series ends up in Redis and nothing reports it.
- It limits the number of series of a shared metric, though not of a local one. The plain worker has
  no limit at all. That is safe here because its label values are fixed, but not with a label like a
  user id.
- It writes any label text the way the other languages do: cut to 200 characters, with `/` and
  letters like `é` escaped. The plain worker is only right for simple text like `mail`.
- It checks values, for example that one is a number. In a release build it reports a bad one and
  does not send it. In a debug build it panics, so that a test finds it.
- It reports each problem at most once an hour. The plain worker prints a line for every failed send.
- One more shared metric is a field and a definition. In the plain worker it is a field, a method and a
  block in `pipeline`.

### Where the plain worker is as good or better

- It loses no more when Redis is down. In two runs like the one below, all 12,000 jobs of both workers
  reached the totals.
- The same goes for a slow Redis. With 6,000 jobs, neither worker lost any in four stalls of half a
  second or in one of a second and a half.
- The job loop is as easy to read: `main.rs` has the same number of lines about metrics.
- The totals are the same, also after a SIGTERM.
- When Redis hangs at shutdown, it also gives up on the last counts after one second.
- The test of `handle` needs no Redis and is about as long.
- It has fewer crates and needs no log setup.
- There is no library to learn, to keep up to date or to wait for when something must change. All of
  the code is in the worker itself.

To see what is lost, start a fresh stack with one of the workers and stop Redis for 10 seconds while
it has work:

```bash
compose() { docker compose -f demo/docker-compose.yml "$@"; }
compose exec -T redis redis-cli eval \
  'for i = 1, 12000 do redis.call("RPUSH", "jobs", "{\"id\":1,\"fail\":false}") end' 0
sleep 5; compose stop redis; sleep 10; compose start redis
```

After about a minute and a half, compare the jobs the worker did with the shared total:

```bash
curl -s http://127.0.0.1:9100/metrics | grep worker_mail_seconds_count
curl -s http://127.0.0.1:8000/metrics | grep shop_job_seconds_count
```
