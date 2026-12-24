#!/usr/bin/env python3
import os
import re
import subprocess
import sys
import time
import urllib.request

WEB = f"http://127.0.0.1:{os.environ.get('WEB_PORT', '8000')}"
WORKER = f"http://127.0.0.1:{os.environ.get('WORKER_PORT', '9100')}"
COMPOSE = ["docker", "compose", "-f", os.path.join(os.path.dirname(os.path.abspath(__file__)), "docker-compose.yml")]


def fail(message):
    sys.exit(f"demo failed: {message}")


def compose(*args):
    return subprocess.run(COMPOSE + list(args), check=True, capture_output=True, text=True).stdout.strip()


def scrape(url):
    with urllib.request.urlopen(f"{url}/metrics", timeout=5) as response:
        return response.read().decode()


def shared():
    def attempt():
        try:
            return scrape(WEB)
        except OSError as error:
            print(f"Django's scrape failed, trying again: {error}")
            raise

    return wait("Django's scrape", 20, attempt)


def value(text, name, **labels):
    for line in text.splitlines():
        match = re.fullmatch(r"(\w+)(?:\{(.*)\})? (\S+)", line)
        if match and match[1] == name and dict(re.findall(r'(\w+)="([^"]*)"', match[2] or "")) == labels:
            return float(match[3])
    return 0.0


def jobs(text, result):
    return value(text, "shop_jobs_total", environment="demo", queue="mail", result=result)


def job_count(text):
    return value(text, "shop_job_seconds_count", environment="demo", queue="mail")


def mails(text):
    return value(text, "worker_mail_seconds_count", provider="ses")


def wait(what, seconds, ready):
    deadline = time.monotonic() + seconds
    while True:
        try:
            result = ready()
        except OSError:
            result = None
        if result:
            return result
        if time.monotonic() > deadline:
            fail(f"timed out waiting for {what}")
        time.sleep(0.05)


def post(count, fail_them=False):
    for _ in range(count):
        urllib.request.urlopen(f"{WEB}/orders?fail={int(fail_them)}", data=b"", timeout=5).close()


def expect(found, wanted):
    wrong = [f"{name} is {found[name]:g}, not {wanted[name]}" for name in wanted if found[name] != wanted[name]]
    if wrong:
        fail(", ".join(wrong))


def totals(text):
    return {
        "queued": jobs(text, "queued"),
        "done": jobs(text, "done"),
        "failed": jobs(text, "failed"),
        "shop_job_seconds_count": job_count(text),
    }


def check_counts():
    if "shop_jobs_total{" in shared():
        fail("the stack already has jobs; run `docker compose down -v` and start it again")
    post(15)
    post(5, fail_them=True)
    wanted = {"queued": 20, "done": 15, "failed": 5, "shop_job_seconds_count": 20}
    deadline = time.monotonic() + 20
    while totals(text := shared()) != wanted and time.monotonic() < deadline:
        time.sleep(0.2)
    expect(totals(text), wanted)
    if text.splitlines().count("# TYPE shop_jobs_total counter") != 1:
        fail("Django's scrape does not have exactly one TYPE line for shop_jobs_total")

    own = wait("20 mails on the worker's port", 20, lambda: mails(t := scrape(WORKER)) == 20 and t)
    for name in ("worker_busy", "process_resident_memory_bytes"):
        if not re.search(rf"^{name} ", own, re.M):
            fail(f"the worker's scrape has no {name}")
    if "shop_jobs_total" in own:
        fail("the worker's scrape has the shared shop_jobs_total")


def stopped(container):
    state = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", container],
        check=True, capture_output=True, text=True,
    ).stdout.split()
    return state[0] == "exited" and state


def check_shutdown():
    container = compose("ps", "-q", "worker")
    total = 20
    for round_number in range(1, 4):
        for _ in range(10):
            before = mails(scrape(WORKER))
            post(10)
            total += 10
            wait("the worker to send 10 mails", 20, lambda: mails(scrape(WORKER)) == before + 10)
            text = shared()
            if jobs(text, "done") + jobs(text, "failed") < total:
                break
            print("the periodic send came first, trying again")
        else:
            fail("could not test shutdown")
        compose("kill", "-s", "SIGTERM", "worker")
        state = wait("the worker to exit", 5, lambda: stopped(container))
        if state[1] != "0":
            fail(f"the worker exited with code {state[1]}")
        expect(totals(shared()), {"queued": total, "done": total - 5, "failed": 5, "shop_job_seconds_count": total})
        print(f"shutdown round {round_number} passed")
        compose("start", "worker")
        wait("the worker to start again", 20, lambda: scrape(WORKER))


shared()
check_counts()
check_shutdown()
print("demo passed")
