"""Сквозной запуск сервиса по TCP на локальном интерфейсе."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from time import monotonic, sleep
from urllib.request import Request, urlopen

import pytest

ROOT = Path(__file__).resolve().parents[1]
LISTENING_URL = re.compile(r"Uvicorn running on (http://127\.0\.0\.1:\d+)")


@pytest.fixture
def live_server(tmp_path):
    env = {**os.environ, "MEANDME_DB": str(tmp_path / "jobs.sqlite3")}
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=ROOT, env=env, check=True, timeout=20,
    )

    log = tmp_path / "uvicorn.log"
    command = [
        sys.executable, "-m", "uvicorn", "meandme.api:create_app", "--factory", "--workers", "1",
        "--host", "127.0.0.1", "--port", "0", "--log-level", "info", "--no-access-log",
    ]
    with log.open("wb") as output, subprocess.Popen(
        command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT,
    ) as process:
        try:
            deadline = monotonic() + 15
            while process.poll() is None and monotonic() < deadline:
                match = LISTENING_URL.search(log.read_text(encoding="utf-8", errors="replace"))
                if match is not None:
                    yield match.group(1)
                    break
                sleep(0.03)
            else:
                pytest.fail(f"Uvicorn не запустился\n{log.read_text(encoding='utf-8', errors='replace')}")
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def test_api_when_started_as_process_returns_duplicate_report(live_server):
    body = json.dumps({"dataset_id": "demo-01", "operation": "find_duplicates"}).encode()
    request = Request(
        f"{live_server}/jobs", data=body,
        headers={"Content-Type": "application/json", "Idempotency-Key": "practice-5-e2e"},
    )

    with urlopen(request, timeout=3) as response:
        assert response.status == 202
        location = response.headers["Location"]
        created = json.load(response)
    assert location == f"/jobs/{created['id']}"
    assert created["state"] == "created"

    deadline = monotonic() + 10
    while monotonic() < deadline:
        with urlopen(f"{live_server}{location}", timeout=3) as response:
            job = json.load(response)
        if job["state"] == "done":
            break
        assert job["state"] in {"created", "running"}, job
        sleep(0.03)
    else:
        pytest.fail("Job не завершился в отведённое время")

    with urlopen(f"{live_server}{location}/result", timeout=3) as response:
        assert response.status == 200
        report = json.load(response)

    assert report["job_id"] == created["id"]
    assert report["operation"] == "find_duplicates"
    assert report["data"]["image_count"] == 3
    assert [group["image_ids"] for group in report["data"]["groups"]] == [["photo-10", "photo-10-copy"]]
