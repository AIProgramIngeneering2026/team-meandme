from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import Barrier, Event

import pytest

from meandme.contracts import AnalysisInput, tool_error
from meandme.dispatch import Dispatcher, Registry
from meandme.job import AnalysisJob, InvalidTransition, JobState


class BlockingTool:
    def __init__(self):
        self.entered = Event()
        self.release = Event()
        self.calls = 0

    def execute(self, request):
        self.calls += 1
        self.entered.set()
        assert self.release.wait(timeout=5)
        return {"status": "ok", "operation": "test_tool", "data": {}}


def successful_result():
    return {"status": "ok", "operation": "find_duplicates", "data": {"image_count": 1, "groups": []}}


def test_job_when_dispatcher_succeeds_saves_result(dispatcher, request_with_duplicates):
    job = AnalysisJob("find_duplicates", "demo-01")
    initial = job.snapshot()
    assert initial.state == JobState.CREATED
    assert initial.result is initial.error is None

    result = dispatcher.run(job, request_with_duplicates)

    final = job.snapshot()
    assert final.id == initial.id
    assert final.state == JobState.DONE
    assert final.created_at <= final.started_at <= final.finished_at
    assert final.error is None
    assert final.result == result == {
        "status": "ok",
        "operation": "find_duplicates",
        "data": {
            "image_count": 3,
            "groups": [{
                "image_ids": ["a", "b"],
                "sha256": sha256(request_with_duplicates.images[0].content).hexdigest(),
            }],
        },
    }


def test_job_when_started_twice_calls_tool_once():
    job = AnalysisJob("test_tool", "demo-01")
    tool = BlockingTool()
    dispatcher = Dispatcher(Registry({"test_tool": tool}))
    request = AnalysisInput(())
    with ThreadPoolExecutor(max_workers=2) as workers:
        active = workers.submit(dispatcher.run, job, request)
        try:
            assert tool.entered.wait(timeout=5)
            other = workers.submit(dispatcher.run, job, request)
            with pytest.raises(InvalidTransition) as exc:
                other.result(timeout=5)
            assert exc.value.details == {"from": "running", "to": "running"}
            assert job.state == JobState.RUNNING
            assert tool.calls == 1
        finally:
            tool.release.set()
        assert active.result(timeout=5)["status"] == "ok"
    assert job.state == JobState.DONE


def test_job_when_execution_is_interrupted_records_failure():
    class StoppedTool:
        def execute(self, request):
            raise SystemExit("Остановка процесса")

    job = AnalysisJob("find_duplicates", "demo-01")
    dispatcher = Dispatcher(Registry({"find_duplicates": StoppedTool()}))
    with pytest.raises(SystemExit):
        dispatcher.run(job, AnalysisInput(()))

    assert job.state == JobState.RUNNING
    job.mark_interrupted()
    failed = job.snapshot()
    assert failed.state == JobState.FAILED
    assert failed.error["code"] == "execution_interrupted"
    assert failed.result is None
    with pytest.raises(InvalidTransition):
        job.finish(successful_result())
    assert job.snapshot() == failed


def test_job_when_cancelled_rejects_start_and_result(dispatcher, request_with_duplicates):
    job = AnalysisJob("find_duplicates", "demo-01")
    job.cancel()
    cancelled = job.snapshot()
    assert cancelled.state == JobState.CANCELLED
    assert cancelled.finished_at >= cancelled.created_at
    assert cancelled.started_at is cancelled.result is cancelled.error is None
    with pytest.raises(InvalidTransition):
        job.finish(successful_result())
    with pytest.raises(InvalidTransition):
        dispatcher.run(job, request_with_duplicates)
    assert job.snapshot() == cancelled


def test_job_when_failed_rejects_late_success():
    job = AnalysisJob("find_duplicates", "demo-01")
    job.start()
    job.fail(tool_error("invalid_image", "Файл повреждён"))
    failed = job.snapshot()
    with pytest.raises(InvalidTransition) as exc:
        job.finish(successful_result())
    assert exc.value.details == {"from": "failed", "to": "done"}
    assert job.snapshot() == failed


def test_job_when_created_rejects_success():
    job = AnalysisJob("find_duplicates", "demo-01")
    initial = job.snapshot()
    with pytest.raises(InvalidTransition) as exc:
        job.finish(successful_result())
    assert exc.value.code == "invalid_transition"
    assert exc.value.details == {"from": "created", "to": "done"}
    assert job.snapshot() == initial


def test_job_when_completed_rejects_repeat_run(dispatcher, request_with_duplicates):
    job = AnalysisJob("find_duplicates", "demo-01")
    dispatcher.run(job, request_with_duplicates)
    done = job.snapshot()
    with pytest.raises(InvalidTransition) as exc:
        dispatcher.run(job, request_with_duplicates)
    assert exc.value.details == {"from": "done", "to": "running"}
    assert job.snapshot() == done


def test_job_when_start_and_cancel_race_allows_one_transition():
    job = AnalysisJob("find_duplicates", "demo-01")
    barrier = Barrier(2, timeout=5)

    def attempt(action):
        barrier.wait()
        try:
            action()
        except InvalidTransition:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as workers:
        start = workers.submit(attempt, job.start)
        cancel = workers.submit(attempt, job.cancel)
        started, cancelled = start.result(timeout=5), cancel.result(timeout=5)

    assert started != cancelled
    assert job.state == (JobState.RUNNING if started else JobState.CANCELLED)


def test_job_when_result_copy_changes_preserves_saved_result(dispatcher, request_with_duplicates):
    job = AnalysisJob("find_duplicates", "demo-01")
    result = dispatcher.run(job, request_with_duplicates)
    result["data"]["groups"].clear()
    snapshot = job.snapshot()
    snapshot.result["data"]["groups"].clear()
    assert len(job.snapshot().result["data"]["groups"]) == 1


@pytest.mark.parametrize("current", list(JobState), ids=lambda state: state.value)
@pytest.mark.parametrize("target", [JobState.RUNNING, JobState.CANCELLED, JobState.DONE, JobState.FAILED],
                         ids=lambda state: state.value)
def test_job_when_transition_requested_matches_state_table(current, target):
    allowed = {
        (JobState.CREATED, JobState.RUNNING),
        (JobState.CREATED, JobState.CANCELLED),
        (JobState.RUNNING, JobState.DONE),
        (JobState.RUNNING, JobState.FAILED),
    }
    error = tool_error("invalid_image", "Файл повреждён")
    job = AnalysisJob("find_duplicates", "demo-01")
    actions = {
        JobState.RUNNING: job.start,
        JobState.CANCELLED: job.cancel,
        JobState.DONE: lambda: job.finish(successful_result()),
        JobState.FAILED: lambda: job.fail(error),
    }
    if current in (JobState.DONE, JobState.FAILED):
        job.start()
    if current != JobState.CREATED:
        actions[current]()
    before = job.snapshot()

    if (current, target) in allowed:
        actions[target]()

        after = job.snapshot()
        assert after.state == target
        assert after.id == before.id
        assert (after.result is not None) == (target == JobState.DONE)
        assert (after.error is not None) == (target == JobState.FAILED)
        assert (after.finished_at is not None) == (target != JobState.RUNNING)
    else:
        with pytest.raises(InvalidTransition) as exc:
            actions[target]()

        assert exc.value.code == "invalid_transition"
        assert exc.value.details == {"from": current.value, "to": target.value}
        assert job.snapshot() == before


@pytest.mark.parametrize("result", [
    pytest.param(None, id="missing-result"),
    pytest.param({"status": "ok", "operation": "assess_quality", "data": {}}, id="other-operation"),
    pytest.param({"status": "ok", "operation": "find_duplicates", "data": []}, id="non-object-data"),
])
def test_job_when_success_result_invalid_remains_running(result):
    job = AnalysisJob("find_duplicates", "demo-01")
    job.start()
    before = job.snapshot()

    with pytest.raises(ValueError, match="нужен результат выбранной операции"):
        job.finish(result)

    assert job.snapshot() == before


def test_job_when_failure_has_no_error_remains_running():
    job = AnalysisJob("find_duplicates", "demo-01")
    job.start()
    before = job.snapshot()

    with pytest.raises(ValueError, match="нужна причина ошибки"):
        job.fail(None)

    assert job.snapshot() == before


def test_job_when_restore_input_changes_preserves_saved_error():
    original = AnalysisJob("find_duplicates", "demo-01")
    original.start()
    original.fail(tool_error("invalid_image", "Файл повреждён", "images.a"))
    saved = original.snapshot()

    restored = AnalysisJob.restore(saved)
    saved.error["details"].clear()

    assert restored.snapshot() == original.snapshot()
    assert restored.snapshot().error["details"][0]["field"] == "images.a"
