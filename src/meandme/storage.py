"""SQLAlchemy-адаптер JobRepository для PostgreSQL и прежней SQLite."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.engine import Connection, Engine, RowMapping, URL, make_url
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

from .catalog import CatalogItem, Dataset
from .job import JobSnapshot, JobState
from .repository import (
    JobAdvice, JobRecord, JobTransaction, OperatorDecision, StorageDisconnected, StorageUnavailable,
)

jobs = sa.table(
    "jobs",
    sa.column("id"),
    sa.column("idempotency_key"),
    sa.column("dataset_id"),
    sa.column("operation"),
    sa.column("state"),
    sa.column("items", sa.JSON),
    sa.column("catalog_version"),
    sa.column("analysis_version"),
    sa.column("correlation_id"),
    sa.column("created_at"),
    sa.column("started_at"),
    sa.column("finished_at"),
    sa.column("result", sa.JSON(none_as_null=True)),
    sa.column("error", sa.JSON(none_as_null=True)),
)


job_advice = sa.table(
    "job_advice",
    sa.column("id"),
    sa.column("job_id"),
    sa.column("proposal", sa.JSON),
    sa.column("decision_choice"),
    sa.column("decision_comment"),
    sa.column("decided_at"),
)


def sqlite_engine(path: str | None = None) -> Engine:
    database = path if path is not None else os.environ.get("MEANDME_DB", "meandme.sqlite3")
    return sa.create_engine(
        URL.create("sqlite+pysqlite", database=database),
        connect_args={"timeout": 5},
        hide_parameters=True,
    )


def configured_engine() -> Engine:
    database_url = os.environ.get("MEANDME_DATABASE_URL")
    if not database_url:
        return sqlite_engine()
    url = make_url(database_url)
    if url.drivername != "postgresql+psycopg":
        raise ValueError("MEANDME_DATABASE_URL требует схему postgresql+psycopg")
    return sa.create_engine(
        url, isolation_level="READ COMMITTED", pool_pre_ping=True,
        connect_args={"connect_timeout": 2}, hide_parameters=True,
    )


def serialize_writes(connection: Connection) -> None:
    # Одна транзакция должна видеть все предыдущие записи очереди и ключей.
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql("BEGIN IMMEDIATE")
    else:
        connection.exec_driver_sql("SELECT pg_advisory_xact_lock(726715, 1)")


def _lost_connection(exc: SQLAlchemyError) -> bool:
    if not isinstance(exc, DBAPIError):
        return False
    state = getattr(exc.orig, "sqlstate", None)
    # psycopg не возвращает SQLSTATE, если TCP-соединение не удалось установить.
    return exc.connection_invalidated or (
        isinstance(exc, sa.exc.OperationalError)
        and (state is None or state.startswith("08") or state in {"57P01", "57P02", "57P03"})
    )


class SQLJobRepository:
    def __init__(self, engine: Engine):
        self.engine = engine

    @contextmanager
    def transaction(self, *, write: bool = False) -> Iterator[JobTransaction]:
        try:
            with self.engine.begin() as connection:
                if write:
                    serialize_writes(connection)
                yield _SQLTransaction(connection)
        except SQLAlchemyError as exc:
            if self.engine.dialect.name == "postgresql" and _lost_connection(exc):
                raise StorageDisconnected("Соединение с хранилищем прервано") from exc
            raise StorageUnavailable("Хранилище недоступно") from exc

    def check(self) -> None:
        with self.transaction() as transaction:
            transaction.pending_count()


SQLiteJobRepository = SQLJobRepository


class _SQLTransaction:
    def __init__(self, connection: Connection):
        self._connection = connection

    def get(self, job_id: UUID) -> JobRecord | None:
        row = self._connection.execute(sa.select(jobs).where(jobs.c.id == str(job_id))).mappings().one_or_none()
        return _record(row) if row is not None else None

    def by_key(self, key: str) -> JobRecord | None:
        row = self._connection.execute(
            sa.select(jobs).where(jobs.c.idempotency_key == key)
        ).mappings().one_or_none()
        return _record(row) if row is not None else None

    def pending_count(self) -> int:
        return self._connection.execute(
            sa.select(sa.func.count()).select_from(jobs)
            .where(jobs.c.state.in_([JobState.CREATED, JobState.RUNNING]))
        ).scalar_one()

    def first_created(self) -> JobRecord | None:
        row = self._connection.execute(
            sa.select(jobs).where(jobs.c.state == JobState.CREATED)
            .order_by(jobs.c.created_at, jobs.c.id).limit(1)
        ).mappings().one_or_none()
        return _record(row) if row is not None else None

    def running(self) -> list[JobRecord]:
        rows = self._connection.execute(sa.select(jobs).where(jobs.c.state == JobState.RUNNING)).mappings()
        return [_record(row) for row in rows]

    def add(self, record: JobRecord) -> None:
        job = record.job
        self._connection.execute(
            jobs.insert().values(
                id=str(job.id),
                idempotency_key=record.key,
                dataset_id=job.dataset_id,
                operation=job.operation,
                state=job.state,
                items=[asdict(item) for item in record.dataset.items],
                catalog_version=record.dataset.version,
                analysis_version=record.analysis_version,
                correlation_id=str(record.correlation_id),
                created_at=job.created_at.isoformat(),
            )
        )

    def save(self, snapshot: JobSnapshot, previous: JobState) -> None:
        updated = self._connection.execute(
            jobs.update().where(jobs.c.id == str(snapshot.id), jobs.c.state == previous)
            .values(
                state=snapshot.state,
                started_at=_timestamp(snapshot.started_at),
                finished_at=_timestamp(snapshot.finished_at),
                result=snapshot.result,
                error=snapshot.error,
            )
        )
        if updated.rowcount != 1:
            raise StorageUnavailable("Сохранённое состояние Job изменилось")


    def get_advice(self, job_id: UUID) -> JobAdvice | None:
        row = self._connection.execute(
            sa.select(job_advice).where(job_advice.c.job_id == str(job_id))
        ).mappings().one_or_none()
        if row is None:
            return None
        decision = None
        if row["decided_at"] is not None:
            decision = OperatorDecision(
                row["decision_choice"], row["decision_comment"], datetime.fromisoformat(row["decided_at"])
            )
        return JobAdvice(UUID(row["id"]), job_id, row["proposal"], decision)

    def add_advice(self, advice: JobAdvice) -> None:
        self._connection.execute(job_advice.insert().values(
            id=str(advice.id), job_id=str(advice.job_id), proposal=advice.proposal,
        ))

    def decide_advice(self, job_id: UUID, decision: OperatorDecision) -> None:
        self._connection.execute(
            job_advice.update().where(job_advice.c.job_id == str(job_id)).values(
                decision_choice=decision.choice, decision_comment=decision.comment,
                decided_at=decision.decided_at.isoformat(),
            )
        )


def _timestamp(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_timestamp(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value is not None else None


def _record(row: RowMapping) -> JobRecord:
    return JobRecord(
        JobSnapshot(
            id=UUID(row["id"]),
            operation=row["operation"],
            dataset_id=row["dataset_id"],
            state=JobState(row["state"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            started_at=_parse_timestamp(row["started_at"]),
            finished_at=_parse_timestamp(row["finished_at"]),
            result=row["result"],
            error=row["error"],
        ),
        row["idempotency_key"],
        Dataset(row["catalog_version"], tuple(CatalogItem(**item) for item in row["items"])),
        row["analysis_version"],
        UUID(row["correlation_id"]),
    )
