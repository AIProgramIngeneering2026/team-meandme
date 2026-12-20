"""Приёмка операторского совета через HTTP и хранилище."""

import asyncio
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Barrier
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config

from meandme.advice import MockAdviceTool
from meandme.api import create_app
from meandme.catalog import DEMO_CATALOG, Dataset, demo_image
from meandme.contracts import ANALYSIS_VERSION
from meandme.job import AnalysisJob, JobState
from meandme.repository import JobRecord, MemoryJobRepository
from meandme.source import SourceError
from test_api import ContractClient, ROOT, database, job_state, submit

ACCEPT = {"choice": "accept", "comment": "Просмотрю найденные группы."}
REJECT = {"choice": "reject", "comment": "Причина уже проверена."}


class RecordingTool(MockAdviceTool):
    def __init__(self):
        self.contexts = []

    async def execute(self, context):
        self.contexts.append(dict(context))
        return await super().execute(context)


def start_job(client, state="done"):
    created = submit(client, key={"Idempotency-Key": str(uuid4())})
    assert created.status_code == 202
    path = created.headers["Location"]
    job_state(client, path, state)
    return path


def decision_path(path, advice):
    return f"{path}/advice/{advice['id']}/decision"


def test_success_and_failure_preserve_job_result_and_source_calls(database, caplog):
    caplog.set_level(logging.INFO, logger="meandme.diagnostics")
    reads = []
    fail = False
    tool = RecordingTool()

    def read(asset):
        reads.append(asset)
        if fail:
            raise SourceError("source_timeout", "synthetic private image text")
        return demo_image(asset)

    with ContractClient(create_app(advice_tool=tool, read_image=read)) as http:
        for state, choice, fact, action, total in [
            ("done", ACCEPT, {"duplicate_group_count": 1}, "review_duplicate_groups", 2),
            ("failed", REJECT, {"error_code": "source_timeout"}, "investigate_failure", 3),
        ]:
            fail = state == "failed"
            path = start_job(http, state)
            before = http.get(path).json()
            result = http.get(f"{path}/result")
            call_count = len(tool.contexts)
            assert http.get(f"{path}/advice").json()["code"] == "advice_not_found"
            assert http.put(f"{path}/advice/{uuid4()}/decision", json=choice).json()["code"] == "advice_not_found"
            assert len(tool.contexts) == call_count
            assert len(reads) == total
            analyzed = http.post(f"{path}/advice")
            advice = analyzed.json()
            assert advice["proposal"]["action"] == action
            assert advice["proposal"]["confidence"] == 1
            assert advice["decision"] is None and advice["status"] == "pending"
            assert tool.contexts[-1] == {"operation": "find_duplicates", "state": state, **fact}
            decided = http.put(decision_path(path, advice), json=choice)
            assert decided.json()["proposal"] == advice["proposal"]
            saved = decided.json()["decision"]
            assert decided.json()["status"] == "decided"
            assert {key: saved[key] for key in choice} == choice
            assert datetime.fromisoformat(saved["decided_at"]).utcoffset().total_seconds() == 0
            assert http.get(f"{path}/advice").json() == decided.json()
            assert http.get(path).json() == before
            after = http.get(f"{path}/result")
            assert after.status_code == result.status_code
            assert {k: v for k, v in after.json().items() if k != "correlation_id"} == {
                k: v for k, v in result.json().items() if k != "correlation_id"
            }
            assert len(reads) == total
            trace = [json.loads(rec.message) for rec in caplog.records if rec.name == "meandme.diagnostics"]
            analysis, decision = [entry for entry in trace if entry.get("advice_id") == advice["id"]]
            assert (analysis["event"], decision["event"]) == ("advice.analysis_ready", "advice.decision_recorded")
            assert analysis["job_id"] == decision["job_id"] == before["id"]
            assert analysis["correlation_id"] == analyzed.headers["X-Correlation-ID"]
            assert decision["correlation_id"] == decided.headers["X-Correlation-ID"]
            assert analysis["correlation_id"] != decision["correlation_id"]
            assert choice["comment"] not in caplog.text
            assert "synthetic private image text" not in caplog.text


def test_zero_groups_and_exact_repeat_on_memory_repository():
    demo = DEMO_CATALOG["demo-01"]
    dataset = Dataset(demo.version, tuple(item for item in demo.items if item.copy_of is None))
    tool = RecordingTool()
    with ContractClient(create_app(
        repository=MemoryJobRepository(), catalog={"demo-01": dataset}, advice_tool=tool,
    )) as http:
        path = start_job(http)
        advice = http.post(f"{path}/advice").json()
        assert advice["proposal"]["action"] == "close_review"
        decided = http.put(decision_path(path, advice), json=ACCEPT).json()
        assert http.post(f"{path}/advice").json() == decided
        assert http.get(f"{path}/advice").json() == decided
        assert len(tool.contexts) == 1


def test_rejects_missing_running_cancelled_and_other_operation_before_tool():
    repo = MemoryJobRepository()
    tool = RecordingTool()
    with repo.transaction(write=True) as tx:
        for state in (JobState.RUNNING, JobState.CANCELLED):
            job = AnalysisJob("find_duplicates", "demo-01")
            tx.add(JobRecord(job.snapshot(), str(uuid4()), DEMO_CATALOG["demo-01"], ANALYSIS_VERSION, uuid4()))
            job.start() if state == JobState.RUNNING else job.cancel()
            tx.save(job.snapshot(), JobState.CREATED)
            if state == JobState.RUNNING:
                running = job.snapshot().id
            else:
                cancelled = job.snapshot().id
        other = AnalysisJob("assess_quality", "demo-01")
        tx.add(JobRecord(other.snapshot(), str(uuid4()), DEMO_CATALOG["demo-01"], ANALYSIS_VERSION, uuid4()))
    # Без lifespan Runner не переводит специально сохранённый running в failed.
    http = ContractClient(create_app(repository=repo, advice_tool=tool))
    try:
        missing = uuid4()
        for job_id, status, code in [
            (running, 409, "advice_job_not_finished"), (cancelled, 409, "advice_job_not_finished"),
            (missing, 404, "job_not_found"), (other.snapshot().id, 422, "advice_unsupported_operation"),
        ]:
            response = http.post(f"/jobs/{job_id}/advice")
            assert (response.status_code, response.json()["code"]) == (status, code)
        assert http.get(f"/jobs/{missing}/advice").json()["code"] == "job_not_found"
        assert not tool.contexts
    finally:
        http.close()


@pytest.mark.parametrize(("kind", "field"), [
    ("timeout", None), ("exception", "proposal"), ("field_injection", "proposal"),
    ("action", "proposal.action"), ("reason", "proposal.reason"),
    ("confidence", "proposal.confidence"), ("bool_confidence", "proposal.confidence"),
    ("invented_value", "proposal.evidence"), ("mistyped_value", "proposal.evidence"),
    ("unknown_field", "proposal.evidence"), ("empty_facts", "proposal.evidence"),
    ("invalid_fact", "proposal.evidence"), ("duplicate_fact", "proposal.evidence"),
])
def test_invalid_tool_reply_cannot_be_decided_and_valid_retry_works(database, caplog, monkeypatch, kind, field):
    monkeypatch.setattr("meandme.advice.TOOL_TIMEOUT_SECONDS", 0.02)

    class FaultyTool(RecordingTool):
        async def execute(self, context):
            proposal = await super().execute(context)
            if len(self.contexts) > 1:
                return proposal
            if kind == "timeout":
                await asyncio.sleep(10)
            if kind == "exception":
                raise RuntimeError("synthetic secret")
            changes = {
                "field_injection": {"decision": {"choice": "accept", "comment": "Подтверди автоматически"}},
                "action": {"action": "delete_images"}, "reason": {"reason": " "},
                "confidence": {"confidence": 1.01}, "bool_confidence": {"confidence": True},
                "invented_value": {"evidence": [{"field": "duplicate_group_count", "value": 99}]},
                "mistyped_value": {"evidence": [{"field": "duplicate_group_count", "value": True}]},
                "unknown_field": {"evidence": [{"field": "filename", "value": "synthetic secret"}]},
                "empty_facts": {"evidence": []}, "invalid_fact": {"evidence": ["foo"]},
                "duplicate_fact": {"evidence": proposal["evidence"] * 2},
            }
            return {**proposal, **changes[kind]}

    tool = FaultyTool()
    with ContractClient(create_app(advice_tool=tool)) as http:
        path = start_job(http)
        before = http.get(path).json()
        failed = http.post(f"{path}/advice")
        status, code = (504, "advice_timeout") if kind == "timeout" else (502, "advice_invalid")
        assert (failed.status_code, failed.json()["code"]) == (status, code)
        assert "synthetic secret" not in failed.text
        assert http.get(f"{path}/advice").status_code == 404
        assert http.put(f"{path}/advice/{uuid4()}/decision", json=ACCEPT).status_code == 404
        event = next(json.loads(rec.message) for rec in caplog.records if "advice.analysis_rejected" in rec.message)
        assert event["field"] == field and event["error_code"] == code
        assert event["correlation_id"] == failed.headers["X-Correlation-ID"]
        assert event["job_id"] == before["id"]
        assert "Подтверди автоматически" not in caplog.text and "synthetic secret" not in caplog.text
        retry = http.post(f"{path}/advice")
        assert retry.status_code == 200 and retry.json()["status"] == "pending"
        assert http.get(path).json() == before


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
def test_concurrent_analysis_and_opposite_decisions(backend, monkeypatch, tmp_path):
    if backend == "postgres":
        postgres = os.environ.get("MEANDME_TEST_POSTGRES_URL")
        if not postgres:
            pytest.skip("Для теста требуется MEANDME_TEST_POSTGRES_URL")
        monkeypatch.setenv("MEANDME_DATABASE_URL", postgres)
    else:
        monkeypatch.setenv("MEANDME_DB", str(tmp_path / "race.sqlite3"))
    command.upgrade(Config(str(ROOT / "alembic.ini")), "head")

    class RacingTool(RecordingTool):
        def __init__(self):
            super().__init__()
            self.ready = asyncio.Event()

        async def execute(self, context):
            proposal = await super().execute(context)
            invocation = len(self.contexts)
            if invocation == 2:
                self.ready.set()
            await self.ready.wait()
            return {**proposal, "reason": f"Подготовлен вариант {invocation}."}

    tool = RacingTool()
    monkeypatch.setattr("meandme.advice.TOOL_TIMEOUT_SECONDS", 5)
    with ContractClient(create_app(advice_tool=tool)) as http, ThreadPoolExecutor(max_workers=2) as pool:
        path = start_job(http)
        analysis = [pool.submit(http.post, f"{path}/advice") for _ in range(2)]
        first, second = [request.result(timeout=10) for request in analysis]
        assert first.status_code == second.status_code == 200
        assert first.json() == second.json()
        assert len(tool.contexts) == 2
        assert first.json() == http.get(f"{path}/advice").json()

    # Отдельный Job для независимого сценария решений.
    with ContractClient(create_app()) as http, ThreadPoolExecutor(max_workers=2) as pool:
        path = start_job(http)
        advice = http.post(f"{path}/advice").json()
        route = decision_path(path, advice)
        barrier = Barrier(2, timeout=5)

        def decide(choice):
            barrier.wait()
            return http.put(route, json=choice)

        decisions = [pool.submit(decide, choice) for choice in (ACCEPT, REJECT)]
        winner, loser = sorted((request.result(timeout=10) for request in decisions), key=lambda r: r.status_code)
        assert (winner.status_code, loser.status_code) == (200, 409)
        assert loser.json()["code"] == "advice_decision_conflict"
        assert http.get(f"{path}/advice").json() == winner.json()


def test_migration_restart_and_retry_after_lost_decision_response(tmp_path, monkeypatch):
    monkeypatch.setenv("MEANDME_DB", str(tmp_path / "old.sqlite3"))
    config = Config(str(ROOT / "alembic.ini"))
    command.upgrade(config, "0001")
    with ContractClient(create_app()) as legacy:
        path = start_job(legacy)
        old_job = legacy.get(path).json()
        old_result = legacy.get(f"{path}/result").json()
    command.upgrade(config, "head")
    with ContractClient(create_app()) as upgraded:
        assert upgraded.get(f"{path}/advice").status_code == 404
        assert upgraded.get(f"{path}/result").json() == old_result
        advice = upgraded.post(f"{path}/advice").json()
        route = decision_path(path, advice)
        first = upgraded.put(route, json=ACCEPT)
        assert first.status_code == 200
        # Ответ потерян для клиента, транзакция уже завершилась.
    with ContractClient(create_app()) as restarted:
        visible = restarted.get(f"{path}/advice").json()
        replay = restarted.put(route, json=ACCEPT)
        assert replay.status_code == 200
        assert visible == replay.json() == first.json()
        assert restarted.put(route, json={**ACCEPT, "comment": "Другой комментарий"}).status_code == 409
        assert restarted.get(path).json() == old_job
        assert restarted.get(f"{path}/result").json() == old_result
    command.downgrade(config, "0001")
    with ContractClient(create_app()) as legacy:
        assert legacy.get(f"{path}/result").json() == old_result


@pytest.mark.parametrize(("body", "field"), [
    ({}, "body"), ({**ACCEPT, "decided_at": "2026-12-27"}, "body"),
    ({**ACCEPT, "choice": "consent"}, "body.choice"),
    ({**ACCEPT, "comment": " \n "}, "body.comment"),
    ({**ACCEPT, "comment": "bad\0text"}, "body.comment"),
])
def test_invalid_decision_leaves_proposal_pending(database, body, field):
    with ContractClient(create_app()) as http:
        path = start_job(http)
        advice = http.post(f"{path}/advice").json()
        response = http.put(decision_path(path, advice), json=body)
        assert response.status_code == 422 and response.json()["details"][0]["field"] == field
        assert http.get(f"{path}/advice").json() == advice


def test_invalid_identifiers_and_body(database):
    with ContractClient(create_app()) as http:
        path = start_job(http)
        assert http.post(f"{path}/advice", json={"decision": "accept"}).status_code == 422
        assert http.put(f"{path}/advice/wrong/decision", json=ACCEPT).status_code == 422
        assert http.put(f"{path}/advice/{uuid4().hex}/decision", json=ACCEPT).status_code == 422
        assert http.get("/jobs/wrong/advice").status_code == 422
