"""Update-paused agent cron fires wait for the gateway before creating admission side effects."""
from __future__ import annotations

import asyncio
import importlib
import platform
import struct
import threading
import time
from collections import Counter
from contextlib import asynccontextmanager
from datetime import timedelta, timezone

import pytest


@pytest.fixture

def cron_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "cron" / "output").mkdir(parents=True)
    (home / "scripts").mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.delenv("HERMES_MACHINE_ID", raising=False)

    import cron.executions as executions
    import cron.jobs as jobs
    import cron.scheduler as scheduler
    import cron.scheduler_authority as authority

    importlib.reload(jobs)
    importlib.reload(executions)
    importlib.reload(scheduler)
    importlib.reload(authority)
    pointer_bits = struct.calcsize("P") * 8
    monkeypatch.setattr(platform, "architecture", lambda *args, **kwargs: (f"{pointer_bits}bit", ""))
    yield home, jobs, executions, scheduler, authority
    scheduler._shutdown_parallel_pool()


def _create_due_job(jobs, schedule: str, name: str) -> dict:
    job = jobs.create_job(prompt=f"Run {name}", schedule=schedule, name=name, deliver="local")
    now = jobs._hermes_now()
    if (job.get("schedule") or {}).get("kind") == "cron":
        due = now.replace(second=0, microsecond=0) - timedelta(minutes=1)
    else:
        due = now - timedelta(minutes=1)
    rows = jobs.load_jobs()
    next(row for row in rows if row["id"] == job["id"])["next_run_at"] = due.isoformat()
    jobs.save_jobs(rows)
    return job


def _install_gateway(monkeypatch, scheduler, *, paused: bool):
    state = {"paused": paused}
    lock = threading.Lock()
    waiting_for_resume = threading.Event()
    connection_attempts: list[str] = []
    rpc_calls: list[tuple[str, str]] = []
    saved: list[str] = []
    delivered: list[str] = []

    class Peer:
        async def rpc(self, method: str, **params):
            job_id = str(params.get("job_id") or params.get("session_id") or "")
            if job_id.startswith("session-"):
                job_id = job_id.removeprefix("session-")
            rpc_calls.append((method, job_id))
            if method == "cron.submit":
                return {"session_id": f"session-{job_id}", "admission_id": f"admission-{job_id}"}
            if method == "cron.cancel":
                return {"cancelled": True}
            assert method == "cron.status"
            return {"status": "terminal", "result": [True, "document", f"answer-{job_id}", None]}

    @asynccontextmanager
    async def connect():
        with lock:
            is_paused = state["paused"]
            connection_attempts.append("paused" if is_paused else "ready")
        if is_paused:
            from hermes_cli.gateway_client import GatewayUnavailableError
            raise GatewayUnavailableError("Gateway draining: update_paused", "draining", "update_paused")
        yield Peer()

    original_sleep = asyncio.sleep

    async def wait_for_resume(delay: float) -> None:
        waiting_for_resume.set()
        await original_sleep(delay)

    from hermes_cli import gateway_client
    monkeypatch.setattr(gateway_client, "connect_gateway", connect)
    if paused:
        monkeypatch.setattr(asyncio, "sleep", wait_for_resume)
    else:
        async def unexpected_sleep(_delay: float) -> None:
            raise AssertionError("normal dispatch must not enter the pause retry path")
        monkeypatch.setattr(asyncio, "sleep", unexpected_sleep)

    monkeypatch.setattr(scheduler, "_launch_external_cron_worker", lambda _job: False)
    original_save = scheduler.save_job_output
    original_deliver = scheduler._save_compose_deliver

    def save_once(job_id, *args, **kwargs):
        saved.append(str(job_id))
        return original_save(job_id, *args, **kwargs)

    def deliver_once(delivery, *args, **kwargs):
        delivered.append(str(delivery.job["id"]))
        return original_deliver(delivery, *args, **kwargs)

    monkeypatch.setattr(scheduler, "save_job_output", save_once)
    monkeypatch.setattr(scheduler, "_save_compose_deliver", deliver_once)

    def resume_gateway() -> None:
        with lock:
            state["paused"] = False

    return resume_gateway, waiting_for_resume, connection_attempts, rpc_calls, saved, delivered


def _assert_successful_fire(job_id, jobs, executions, rpc_calls, saved, delivered):
    calls = [method for method, fired_id in rpc_calls if fired_id == job_id]
    assert calls == ["cron.submit", "cron.status"]
    assert saved.count(job_id) == 1
    assert delivered.count(job_id) == 1
    row = executions.latest_execution(job_id)
    assert row["status"] == "completed"
    job = jobs.get_job(job_id)
    assert job["last_status"] == "ok"
    assert job["last_run_at"]
    next_run = jobs._parse_aware(job["next_run_at"])
    assert next_run > jobs._hermes_now()
    if job["schedule"]["kind"] == "interval":
        last_run = jobs._parse_aware(job["last_run_at"])
        expected = last_run.astimezone(timezone.utc) + timedelta(minutes=job["schedule"]["minutes"])
        assert next_run.astimezone(timezone.utc) == expected
    else:
        assert job["schedule"]["kind"] == "cron"
        assert jobs._cron_next_run_matches_expr(job["schedule"], next_run)


def test_update_pause_defers_interval_and_wall_clock_fires_until_resume_once(cron_home, monkeypatch):
    home, jobs, executions, scheduler, _authority = cron_home
    interval = _create_due_job(jobs, "every 30m", "interval-due")
    wall_clock = _create_due_job(jobs, "* * * * *", "wall-clock-due")
    resume_gateway, waiting, attempts, rpc_calls, saved, delivered = _install_gateway(
        monkeypatch, scheduler, paused=True)

    tick_result: list[int] = []
    tick_errors: list[BaseException] = []

    def tick():
        try:
            tick_result.append(scheduler.tick(verbose=False, sync=True))
        except BaseException as exc:
            tick_errors.append(exc)

    worker = threading.Thread(target=tick)
    worker.start()
    try:
        assert waiting.wait(10), "the due fire did not observe the paused gateway"
        assert not [method for method, _ in rpc_calls if method == "cron.submit"]
        assert saved == []
        assert delivered == []
    finally:
        resume_gateway()
        worker.join(timeout=30)

    assert not worker.is_alive(), "the cron tick did not finish after the gateway resumed"
    assert tick_errors == []
    assert tick_result == [2]
    assert "paused" in attempts and "ready" in attempts
    assert Counter(method for method, _ in rpc_calls)["cron.submit"] == 2
    _assert_successful_fire(interval["id"], jobs, executions, rpc_calls, saved, delivered)
    _assert_successful_fire(wall_clock["id"], jobs, executions, rpc_calls, saved, delivered)


def test_normal_interval_and_wall_clock_dispatch_do_not_retry(cron_home, monkeypatch):
    _home, jobs, executions, scheduler, _authority = cron_home
    interval = _create_due_job(jobs, "every 30m", "interval-ready")
    wall_clock = _create_due_job(jobs, "* * * * *", "wall-clock-ready")
    _resume_gateway, _waiting, attempts, rpc_calls, saved, delivered = _install_gateway(
        monkeypatch, scheduler, paused=False)

    assert scheduler.tick(verbose=False, sync=True) == 2
    assert attempts == ["ready", "ready"]
    assert Counter(method for method, _ in rpc_calls)["cron.submit"] == 2
    _assert_successful_fire(interval["id"], jobs, executions, rpc_calls, saved, delivered)
    _assert_successful_fire(wall_clock["id"], jobs, executions, rpc_calls, saved, delivered)


def test_cancel_during_update_pause_exits_promptly_without_admission_or_delivery(
    cron_home, monkeypatch,
):
    _home, jobs, executions, scheduler, _authority = cron_home
    monkeypatch.setattr(_authority, "_UPDATE_PAUSE_RETRY_INITIAL_SECONDS", 30.0)
    job = _create_due_job(jobs, "every 30m", "cancel-during-pause")
    resume_gateway, waiting, attempts, rpc_calls, saved, delivered = _install_gateway(
        monkeypatch, scheduler, paused=True)
    results: list[bool] = []
    errors: list[BaseException] = []

    def run():
        try:
            results.append(scheduler.run_one_job(job))
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=run)
    worker.daemon = True
    worker.start()
    try:
        assert waiting.wait(10), "the due fire did not enter the update-pause retry wait"
        started = time.monotonic()
        from cron.cancellation import request_cancel
        request_cancel(job["execution_id"], reason="operator cancelled while update paused")
        resume_gateway()
        worker.join(timeout=8)
        elapsed = time.monotonic() - started

        assert not worker.is_alive(), "cancellation did not release the update-pause wait"
        assert elapsed < 5, "cancellation waited for the normal retry backoff"
    finally:
        resume_gateway()

    assert errors == []
    assert results == [True]
    assert attempts == ["paused"], "cancelled fire reconnected after the gateway resumed"
    assert rpc_calls == [], "cancelled fire submitted or polled an agent execution"
    assert saved == []
    assert delivered == []
    assert executions.get_execution(job["execution_id"])["status"] == "cancelled"
