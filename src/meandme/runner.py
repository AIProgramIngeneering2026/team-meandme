"""Фоновый обработчик очереди одного процесса."""

import logging
from threading import Event, Thread

from .catalog import ImageReader, load_dataset
from .contracts import ImageError, tool_error
from .diagnostics import event, job_event
from .dispatch import Dispatcher
from .job import AnalysisJob, JobState
from .repository import JobRepository, StorageDisconnected, StorageUnavailable


class JobRunner:
    def __init__(
        self, repository: JobRepository, dispatcher: Dispatcher, read_image: ImageReader
    ):
        self.repository = repository
        self.dispatcher = dispatcher
        self.read_image = read_image
        self._stop = Event()
        self._ready = Event()
        self._thread: Thread | None = None

    @property
    def ready(self) -> bool:
        return self._ready.is_set() and self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        self._stop.clear()
        self._ready.clear()
        try:
            self.recover()
        except StorageDisconnected:
            event("runner.storage_disconnected", logging.WARNING)
        else:
            self._ready.set()
        self._thread = Thread(target=self._work, name="meandme-runner")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._ready.clear()
        if self._thread is not None:
            self._thread.join()

    def recover(self) -> None:
        with self.repository.transaction(write=True) as transaction:
            interrupted = transaction.running()
            for record in interrupted:
                job = AnalysisJob.restore(record.job)
                job.mark_interrupted()
                transaction.save(job.snapshot(), JobState.RUNNING)
        for record in interrupted:
            job_event("job.finished", record, JobState.FAILED, "execution_interrupted")

    def run_next(self) -> bool:
        with self.repository.transaction() as transaction:
            if transaction.first_created() is None:
                return False
        with self.repository.transaction(write=True) as transaction:
            record = transaction.first_created()
            if record is None:
                return False
            job = AnalysisJob.restore(record.job)
            job.start()
            transaction.save(job.snapshot(), JobState.CREATED)
        job_event("job.started", record, JobState.RUNNING)

        try:
            request = load_dataset(record.dataset, record.analysis_version, self.read_image)
        except ImageError as exc:
            job.fail(exc.error)
        except Exception:
            job.fail(tool_error("internal_error", "Ошибка выполнения анализа"))
        else:
            result = self.dispatcher.execute(job.operation, request)
            if result["status"] == "ok":
                job.finish(result)
            else:
                job.fail(result["error"])

        snapshot = job.snapshot()
        with self.repository.transaction(write=True) as transaction:
            transaction.save(snapshot, JobState.RUNNING)
        job_event("job.finished", record, snapshot.state, snapshot.error["code"] if snapshot.error else None)
        return True

    def _work(self) -> None:
        try:
            while not self._stop.is_set():
                try:
                    if not self._ready.is_set():
                        self.recover()
                        self._ready.set()
                        event("runner.storage_restored")
                    if not self.run_next():
                        self._stop.wait(0.2)
                except StorageDisconnected:
                    if self._ready.is_set():
                        event("runner.storage_disconnected", logging.WARNING)
                    self._ready.clear()
                    self._stop.wait(0.5)
        except StorageUnavailable:
            event("runner.stopped", logging.ERROR, error_code="storage_unavailable")
        except Exception:
            event("runner.stopped", logging.ERROR, error_code="internal_error")
        finally:
            self._ready.clear()
