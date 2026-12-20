"""Совет для ручного разбора сохранённого результата поиска дубликатов."""

import asyncio
import logging
from dataclasses import replace
from datetime import UTC, datetime
from typing import Protocol
from uuid import UUID, uuid4

from starlette.concurrency import run_in_threadpool

from .diagnostics import event
from .job import JobSnapshot, JobState
from .repository import JobAdvice, JobRepository, JobTransaction, OperatorDecision
from .service import JobError, JobService

TOOL_TIMEOUT_SECONDS = 1.0


class AdviceTool(Protocol):
    async def execute(self, context: dict[str, str | int]) -> object: ...


def _next_step(context: dict[str, str | int]) -> tuple[str, str, str]:
    if context["state"] == JobState.FAILED:
        return "investigate_failure", "Проверьте причину сбоя перед ручным разбором.", "error_code"
    if context["duplicate_group_count"]:
        return "review_duplicate_groups", "Просмотрите найденные группы одинаковых файлов.", "duplicate_group_count"
    return "close_review", "Групп дубликатов нет. Завершите ручной разбор.", "duplicate_group_count"


class MockAdviceTool:
    async def execute(self, context: dict[str, str | int]) -> object:
        action, reason, field = _next_step(context)
        return {
            "action": action, "reason": reason,
            "evidence": [{"field": field, "value": context[field]}], "confidence": 1,
        }


def _invalid(field: str) -> JobError:
    return JobError("advice_invalid", "Ответ Tool не прошёл проверку", field)


def is_text(value: object, max_length: int) -> bool:
    if not isinstance(value, str) or not value.strip() or len(value) > max_length or "\0" in value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _validated(proposal: object, context: dict[str, str | int]) -> dict[str, object]:
    if not isinstance(proposal, dict) or proposal.keys() != {"action", "reason", "evidence", "confidence"}:
        raise _invalid("proposal")
    action, _, _ = _next_step(context)
    if proposal["action"] != action:
        raise _invalid("proposal.action")
    if not is_text(proposal["reason"], 500):
        raise _invalid("proposal.reason")
    confidence = proposal["confidence"]
    if type(confidence) not in (int, float) or not 0 <= confidence <= 1:
        raise _invalid("proposal.confidence")
    evidence = proposal["evidence"]
    if not isinstance(evidence, list) or not 1 <= len(evidence) <= len(context):
        raise _invalid("proposal.evidence")
    facts = {}
    for fact in evidence:
        if not isinstance(fact, dict) or fact.keys() != {"field", "value"}:
            raise _invalid("proposal.evidence")
        field, value = fact["field"], fact["value"]
        if not isinstance(field, str) or field not in context or field in facts:
            raise _invalid("proposal.evidence")
        if type(value) is not type(context[field]) or value != context[field]:
            raise _invalid("proposal.evidence")
        facts[field] = value
    return {
        "action": action, "reason": proposal["reason"], "confidence": confidence,
        "evidence": [{"field": field, "value": value} for field, value in facts.items()],
    }


def _context(job: JobSnapshot) -> dict[str, str | int]:
    if job.operation != "find_duplicates":
        raise JobError("advice_unsupported_operation", "Совет доступен для поиска дубликатов")
    context = {"operation": job.operation, "state": job.state.value}
    if job.state == JobState.DONE:
        assert job.result is not None
        return {**context, "duplicate_group_count": len(job.result["data"]["groups"])}
    if job.state == JobState.FAILED:
        assert job.error is not None
        return {**context, "error_code": job.error["code"]}
    raise JobError("advice_job_not_finished", "Нужен успешный или неуспешный итог Job", "job.state")


def _existing(transaction: JobTransaction, job_id: UUID, advice_id: UUID | None = None) -> JobAdvice:
    if transaction.get(job_id) is None:
        raise JobError("job_not_found", "Задание не найдено", "path.id", "Job с этим UUID отсутствует")
    advice = transaction.get_advice(job_id)
    if advice is None or (advice_id is not None and advice_id != advice.id):
        raise JobError("advice_not_found", "Предложение не найдено")
    return advice


class AdviceService:
    def __init__(self, repository: JobRepository, jobs: JobService, tool: AdviceTool):
        self.repository = repository
        self.jobs = jobs
        self.tool = tool

    def _input(self, job_id: UUID) -> tuple[dict[str, str | int], JobAdvice | None]:
        context = _context(self.jobs.get(job_id).job)
        with self.repository.transaction() as transaction:
            return context, transaction.get_advice(job_id)

    def _save(self, job_id: UUID, proposal: dict[str, object]) -> JobAdvice:
        with self.repository.transaction(write=True) as transaction:
            saved = transaction.get_advice(job_id)
            if saved is not None:
                return saved
            advice = JobAdvice(uuid4(), job_id, proposal)
            transaction.add_advice(advice)
            return advice

    async def analyze(self, job_id: UUID, correlation_id: UUID) -> JobAdvice:
        context, advice = await run_in_threadpool(self._input, job_id)
        if advice is None:
            try:
                try:
                    response = await asyncio.wait_for(self.tool.execute(dict(context)), TOOL_TIMEOUT_SECONDS)
                except TimeoutError as exc:
                    raise JobError("advice_timeout", "Tool не ответил вовремя") from exc
                except Exception as exc:
                    raise _invalid("proposal") from exc
                proposal = _validated(response, context)
            except JobError as exc:
                details = exc.error["details"]
                event(
                    "advice.analysis_rejected", logging.WARNING, job_id=str(job_id),
                    correlation_id=str(correlation_id), error_code=exc.error["code"],
                    field=details[0]["field"] if details else None,
                )
                raise
            advice = await run_in_threadpool(self._save, job_id, proposal)
        event(
            "advice.analysis_ready", job_id=str(job_id), advice_id=str(advice.id),
            correlation_id=str(correlation_id),
        )
        return advice

    def get(self, job_id: UUID) -> JobAdvice:
        with self.repository.transaction() as transaction:
            return _existing(transaction, job_id)

    def decide(self, job_id: UUID, advice_id: UUID, choice: str, comment: str, correlation_id: UUID) -> JobAdvice:
        with self.repository.transaction(write=True) as transaction:
            advice = _existing(transaction, job_id, advice_id)
            previous = advice.decision
            if previous is not None:
                if (previous.choice, previous.comment) != (choice, comment):
                    raise JobError("advice_decision_conflict", "Решение уже сохранено и не меняется")
                return advice
            decision = OperatorDecision(choice, comment, datetime.now(UTC))
            transaction.decide_advice(job_id, decision)
        event(
            "advice.decision_recorded", job_id=str(job_id), advice_id=str(advice_id),
            correlation_id=str(correlation_id), choice=choice,
        )
        return replace(advice, decision=decision)
