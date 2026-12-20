"""Интерфейс хранения Job и реализация для модульных тестов."""

from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from threading import Lock
from typing import Protocol
from uuid import UUID

from .catalog import Dataset
from .job import JobSnapshot, JobState


@dataclass(frozen=True, slots=True)
class JobRecord:
    job: JobSnapshot
    key: str
    dataset: Dataset
    analysis_version: str
    correlation_id: UUID


@dataclass(frozen=True, slots=True)
class OperatorDecision:
    choice: str
    comment: str
    decided_at: datetime


@dataclass(frozen=True, slots=True)
class JobAdvice:
    id: UUID
    job_id: UUID
    proposal: dict[str, object]
    decision: OperatorDecision | None = None


class StorageUnavailable(RuntimeError):
    pass


class StorageDisconnected(StorageUnavailable):
    """Временный отказ соединения, после которого Runner восстанавливает очередь."""


class JobTransaction(Protocol):
    def get(self, job_id: UUID) -> JobRecord | None: ...
    def by_key(self, key: str) -> JobRecord | None: ...
    def pending_count(self) -> int: ...
    def first_created(self) -> JobRecord | None: ...
    def running(self) -> list[JobRecord]: ...
    def add(self, record: JobRecord) -> None: ...
    def save(self, snapshot: JobSnapshot, previous: JobState) -> None: ...
    def get_advice(self, job_id: UUID) -> JobAdvice | None: ...
    def add_advice(self, advice: JobAdvice) -> None: ...
    def decide_advice(self, job_id: UUID, decision: OperatorDecision) -> None: ...


class JobRepository(Protocol):
    def transaction(self, *, write: bool = False) -> AbstractContextManager[JobTransaction]: ...
    def check(self) -> None: ...


class MemoryJobRepository:
    def __init__(self) -> None:
        self._records: dict[UUID, JobRecord] = {}
        self._advice: dict[UUID, JobAdvice] = {}
        self._lock = Lock()

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[JobTransaction]:
        with self._lock:
            transaction = _MemoryTransaction(deepcopy(self._records), deepcopy(self._advice))
            yield transaction
            if write:
                self._records = transaction.records
                self._advice = transaction.advice

    def check(self) -> None:
        pass


class _MemoryTransaction:
    def __init__(self, records: dict[UUID, JobRecord], advice: dict[UUID, JobAdvice]):
        self.records = records
        self.advice = advice

    def get(self, job_id: UUID) -> JobRecord | None:
        return self.records.get(job_id)

    def by_key(self, key: str) -> JobRecord | None:
        return next((record for record in self.records.values() if record.key == key), None)

    def pending_count(self) -> int:
        return sum(
            record.job.state in (JobState.CREATED, JobState.RUNNING)
            for record in self.records.values()
        )

    def first_created(self) -> JobRecord | None:
        created = (record for record in self.records.values() if record.job.state == JobState.CREATED)
        return min(created, default=None, key=lambda record: (record.job.created_at, record.job.id))

    def running(self) -> list[JobRecord]:
        return [record for record in self.records.values() if record.job.state == JobState.RUNNING]

    def add(self, record: JobRecord) -> None:
        if record.job.id in self.records or self.by_key(record.key) is not None:
            raise StorageUnavailable("Повтор ID или ключа")
        self.records[record.job.id] = deepcopy(record)

    def save(self, snapshot: JobSnapshot, previous: JobState) -> None:
        record = self.records.get(snapshot.id)
        if record is None or record.job.state != previous:
            raise StorageUnavailable("Сохранённое состояние Job изменилось")
        self.records[snapshot.id] = JobRecord(
            deepcopy(snapshot), record.key, record.dataset, record.analysis_version, record.correlation_id
        )

    def get_advice(self, job_id: UUID) -> JobAdvice | None:
        return self.advice.get(job_id)

    def add_advice(self, advice: JobAdvice) -> None:
        self.advice[advice.job_id] = deepcopy(advice)

    def decide_advice(self, job_id: UUID, decision: OperatorDecision) -> None:
        self.advice[job_id] = replace(self.advice[job_id], decision=decision)
