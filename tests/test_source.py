"""HTTP-интеграция Job с управляемым сервером вместо Picsum."""

import json
from collections import defaultdict, deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from time import monotonic, sleep

import pytest
from fastapi.testclient import TestClient

from meandme.api import create_app
from meandme.catalog import demo_image
from meandme.contracts import MAX_FILE_BYTES
from meandme.repository import MemoryJobRepository
from meandme.source import PicsumImageSource, SourceError

FIRST = "/id/10/800/600.jpg"
SECOND = "/id/29/800/600.jpg"


@dataclass(frozen=True)
class Reply:
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    pause: float = 0
    chunk_size: int = 64 * 1024


@pytest.fixture
def fake_picsum():
    replies = defaultdict(deque)
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            queue = replies[self.path]
            reply = queue.popleft() if queue else Reply(500)
            self.send_response(reply.status)
            for name, value in reply.headers.items():
                self.send_header(name, value)
            self.end_headers()
            try:
                for offset in range(0, len(reply.body), reply.chunk_size):
                    sleep(reply.pause)
                    self.wfile.write(reply.body[offset:offset + reply.chunk_size])
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", replies, requests
        finally:
            server.shutdown()
            thread.join()


def jpeg(image_id):
    return Reply(headers={"Content-Type": "image/jpeg"}, body=demo_image(f"local-1/{image_id}"))


def run_job(monkeypatch, base_url, **policy):
    monkeypatch.setenv("MEANDME_IMAGE_SOURCE", "picsum")
    monkeypatch.setenv("MEANDME_PICSUM_BASE_URL", base_url)
    kwargs = {"read_image": PicsumImageSource(base_url, **policy)} if policy else {}
    with TestClient(create_app(repository=MemoryJobRepository(), **kwargs)) as client:
        created = client.post(
            "/jobs", json={"dataset_id": "demo-01", "operation": "find_duplicates"},
            headers={"Idempotency-Key": "practice-6"},
        )
        assert created.status_code == 202
        path = created.headers["Location"]
        deadline = monotonic() + 5
        while monotonic() < deadline:
            response = client.get(path)
            assert response.status_code == 200
            job = response.json()
            if job["state"] in {"done", "failed"}:
                return job, client.get(f"{path}/result")
            sleep(0.01)
        pytest.fail(f"Job не завершился: {job}")


def assert_failed(job, result, code):
    assert job["state"] == "failed"
    assert job["error"]["code"] == code
    assert job["error"]["details"][0]["field"] == "images.photo-10.content"
    assert result.status_code == 409
    assert result.json()["code"] == "job_failed"


def test_job_rejects_png_declared_as_jpeg(fake_picsum, image_bytes, monkeypatch):
    base_url, replies, requests = fake_picsum
    replies[FIRST].append(Reply(headers={"Content-Type": "image/jpeg"}, body=image_bytes("red")))
    replies[SECOND].append(jpeg(29))

    job, result = run_job(monkeypatch, base_url)

    assert_failed(job, result, "invalid_image")
    assert requests == [FIRST]


def test_job_finds_duplicate_after_http_redirect(fake_picsum, monkeypatch):
    base_url, replies, requests = fake_picsum
    cdn = "/cdn/10.jpg"
    replies[FIRST].append(Reply(302, {"Location": cdn}))
    replies[cdn].append(jpeg(10))
    replies[SECOND].append(jpeg(29))

    job, result = run_job(monkeypatch, base_url)

    assert job["state"] == "done"
    assert job["catalog_version"] == "picsum-1"
    assert result.status_code == 200
    assert result.json()["data"]["groups"][0]["image_ids"] == ["photo-10", "photo-10-copy"]
    assert requests == [FIRST, cdn, SECOND]


@pytest.mark.parametrize(("status", "headers", "code"), [
    (200, {}, "invalid_image"),
    (200, {"Content-Type": "text/plain"}, "invalid_image"),
    (200, {"Content-Type": "image/jpeg", "Content-Encoding": "gzip"}, "source_invalid_response"),
    (206, {"Content-Type": "image/jpeg"}, "source_invalid_response"),
    (403, {"Content-Type": "image/jpeg"}, "source_rejected"),
    (404, {"Content-Type": "image/jpeg"}, "source_not_found"),
])
def test_job_rejects_wrong_http_metadata_without_retry(fake_picsum, monkeypatch, status, headers, code):
    base_url, replies, requests = fake_picsum
    replies[FIRST].extend([Reply(status, headers, jpeg(10).body), jpeg(10)])

    job, result = run_job(monkeypatch, base_url, retry_delays=(0, 0))

    assert_failed(job, result, code)
    assert requests == [FIRST]


@pytest.mark.parametrize(("body", "code"), [
    (b"", "invalid_image"),
    (b"not an image", "invalid_image"),
    (b"x" * (MAX_FILE_BYTES + 1), "image_too_large"),
], ids=["empty", "damaged", "stream-over-limit"])
def test_job_rejects_invalid_body_without_retry(fake_picsum, monkeypatch, body, code):
    base_url, replies, requests = fake_picsum
    replies[FIRST].extend([Reply(headers={"Content-Type": "image/jpeg"}, body=body), jpeg(10)])

    job, result = run_job(monkeypatch, base_url, retry_delays=(0, 0))

    assert_failed(job, result, code)
    assert requests == [FIRST]


@pytest.mark.parametrize("temporary_status", [429, 503])
def test_job_retries_temporary_http_failure_then_finishes(fake_picsum, monkeypatch, temporary_status):
    base_url, replies, requests = fake_picsum
    replies[FIRST].extend([Reply(temporary_status), jpeg(10)])
    replies[SECOND].append(jpeg(29))

    job, result = run_job(monkeypatch, base_url, retry_delays=(0.01, 0.02))

    assert job["state"] == "done"
    assert result.status_code == 200
    assert requests == [FIRST, FIRST, SECOND]


def test_job_stops_after_two_retries(fake_picsum, monkeypatch, caplog):
    base_url, replies, requests = fake_picsum
    replies[FIRST].extend([Reply(503), Reply(503), Reply(503), jpeg(10)])

    with caplog.at_level("INFO", logger="meandme.diagnostics"):
        job, result = run_job(monkeypatch, base_url)

    assert_failed(job, result, "source_unavailable")
    assert requests == [FIRST, FIRST, FIRST]
    entries = [json.loads(record.getMessage()) for record in caplog.records
               if record.name == "meandme.diagnostics"]
    linked = [entry for entry in entries if entry.get("job_id") == job["id"]]
    assert any(entry["route"] == "/jobs" and entry["status"] == 202
               for entry in linked if entry["event"] == "http.request_finished")
    events = [entry for entry in linked if entry["event"].startswith("job.")]
    assert [(entry["event"], entry["error_code"]) for entry in events] == [
        ("job.started", None), ("job.finished", "source_unavailable"),
    ]
    assert all(entry["correlation_id"] == job["correlation_id"] for entry in events)


def test_job_times_out_while_reading_slow_body(fake_picsum, monkeypatch):
    base_url, replies, requests = fake_picsum
    # Каждый отдельный фрагмент приходит быстрее таймаута, весь ответ длится дольше.
    replies[FIRST].append(Reply(
        headers={"Content-Type": "image/jpeg"}, body=jpeg(10).body, pause=0.07, chunk_size=1024,
    ))

    job, result = run_job(monkeypatch, base_url, attempt_timeout=0.3, total_timeout=2, retry_delays=())

    assert_failed(job, result, "source_timeout")
    assert job["error"]["message"] == "Picsum не ответил вовремя"
    assert requests == [FIRST]


@pytest.mark.parametrize(("delays", "expected_requests"), [((0.05, 0), 2), ((2, 0), 1)])
def test_job_respects_total_budget_during_retry_or_pause(fake_picsum, monkeypatch, delays, expected_requests):
    base_url, replies, requests = fake_picsum
    slow = Reply(headers={"Content-Type": "image/jpeg"}, body=jpeg(10).body, pause=2)
    replies[FIRST].extend([Reply(503), slow, jpeg(10)])

    started = monotonic()
    job, result = run_job(monkeypatch, base_url, attempt_timeout=2, total_timeout=0.5, retry_delays=delays)

    assert_failed(job, result, "source_timeout")
    assert job["error"]["message"] == "Истёк общий срок загрузки изображения"
    assert requests == [FIRST] * expected_requests
    assert monotonic() - started < 1.8


@pytest.mark.parametrize("location", [None, "http://localhost:80/other", "http://127.0.0.1:bad/", FIRST])
def test_job_rejects_unusable_redirects(fake_picsum, monkeypatch, location):
    base_url, replies, requests = fake_picsum
    headers = {"Location": location} if location else {}
    replies[FIRST].extend([Reply(302, headers)] * 4)

    job, result = run_job(monkeypatch, base_url)

    assert_failed(job, result, "source_invalid_response")
    assert requests == [FIRST] * (4 if location == FIRST else 1)


def test_job_retries_connection_lost_while_reading_body(fake_picsum, monkeypatch):
    base_url, replies, requests = fake_picsum
    truncated = Reply(headers={"Content-Type": "image/jpeg", "Content-Length": "4096"}, body=b"incomplete")
    replies[FIRST].extend([truncated, jpeg(10)])
    replies[SECOND].append(jpeg(29))

    job, result = run_job(monkeypatch, base_url, retry_delays=(0.01, 0.02))

    assert job["state"] == "done"
    assert result.status_code == 200
    assert requests == [FIRST, FIRST, SECOND]


def test_source_rejects_invalid_configuration_and_asset():
    with pytest.raises(ValueError, match="базовый URL"):
        PicsumImageSource("file:///tmp/image.jpg")
    with pytest.raises(SourceError) as raised:
        PicsumImageSource()("picsum-1/../29")
    assert raised.value.code == "source_rejected"


def test_api_rejects_unknown_source_profile(monkeypatch):
    monkeypatch.setenv("MEANDME_IMAGE_SOURCE", "unknown")
    with pytest.raises(ValueError, match="MEANDME_IMAGE_SOURCE"):
        create_app(repository=MemoryJobRepository())
