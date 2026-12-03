"""Job state machine and test-process supervision.

Lifecycle::

    allocate() -> ALLOCATED (port physically held, then handed over)
    start()    -> STARTING  (worker process spawned, /health polled)
                   ├── 200 + matching job/instance -> READY
                   ├── process death / timeout      -> FAILED (port kept)
                   └── start() again on same port   -> STARTING (retry)
    release()  -> RELEASING (polling stopped immediately; late replies are
                             ignored by a state guard on every READY write)
                   -> process stopped -> port re-bound -> RELEASED

A READY reply is accepted *only* for the exact instance created by the most
recent start() call and *only* while the job is in STARTING. Once release has
been accepted, no response — however late — can flip the job back to READY.
"""
from __future__ import annotations

import asyncio
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from .config import Settings
from .http_client import HealthCheckError, get_json
from .port_pool import PortPool

WORKER_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "test_worker.py")


class JobState(str, Enum):
    ALLOCATED = "ALLOCATED"
    STARTING = "STARTING"
    READY = "READY"
    FAILED = "FAILED"
    RELEASING = "RELEASING"
    RELEASED = "RELEASED"


# States in which a start() call is legal.
_STARTABLE = {JobState.ALLOCATED, JobState.FAILED}


class JobConflict(Exception):
    """Illegal transition for the current job state (HTTP 409)."""


class JobNotFound(Exception):
    """Unknown job id (HTTP 404)."""


class WorkerStartError(Exception):
    """The worker process could not even be spawned (HTTP 500)."""


@dataclass
class StartSpec:
    startup_delay: float = 0.0
    fail_before_listen: bool = False
    ignore_sigterm: bool = False
    sigterm_grace: float = 0.0
    no_reuseaddr: bool = False


@dataclass
class Job:
    job_id: str
    port: int
    state: JobState
    instance_id: Optional[str] = None
    pid: Optional[int] = None
    error: Optional[str] = None
    health: Optional[dict[str, object]] = None
    created_at: float = field(default_factory=time.monotonic)
    # Supervision bookkeeping — only touched inside the manager.
    proc: Optional[asyncio.subprocess.Process] = None
    supervisor_task: Optional[asyncio.Task[None]] = None
    exit_task: Optional[asyncio.Task[None]] = None
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    stderr_tail: list[str] = field(default_factory=list)
    # Diagnostics for the most recent release attempt (None while the job is
    # not in a failed-release state). The job stays RELEASING after a rebind
    # timeout so a later release call can retry the same flow.
    release_error: Optional[str] = None

    def public(self) -> dict[str, object]:
        return {
            "job_id": self.job_id,
            "port": self.port,
            "state": self.state.value,
            "instance_id": self.instance_id,
            "pid": self.pid,
            "error": self.error,
            "release_error": self.release_error,
            "health": self.health,
            "worker_stderr_tail": list(self.stderr_tail[-20:]),
        }


class JobManager:
    def __init__(self, pool: PortPool, settings: Settings):
        self._pool = pool
        self._settings = settings
        self._jobs: dict[str, Job] = {}
        # job_id -> the single release attempt task currently/last tracked.
        # Concurrent POST /release calls for one job await the same task, so
        # duplicate requests observe exactly the same success/timeout outcome
        # as the first request. The entry is removed when the task settles.
        self._release_tasks: dict[str, asyncio.Task[Job]] = {}

    # ------------------------------------------------------------ allocation
    async def allocate(self) -> Job:
        port = await self._pool.acquire()
        job = Job(job_id=uuid.uuid4().hex[:12], port=port, state=JobState.ALLOCATED)
        self._jobs[job.job_id] = job
        print(f"[manager] allocated port {port} to job {job.job_id}", flush=True)
        return job

    # --------------------------------------------------------------- spawning
    async def start(self, job_id: str, spec: StartSpec) -> Job:
        job = self._get(job_id)
        if job.state not in _STARTABLE:
            raise JobConflict(
                f"job {job_id} is {job.state.value}, start requires "
                f"{'/'.join(s.value for s in _STARTABLE)}"
            )

        # Cancel any supervision left from a previous failed attempt.
        await self._cancel_supervision(job)

        instance_id = uuid.uuid4().hex[:12]
        argv = [
            sys.executable,
            "-I",
            WORKER_PATH,
            "--host",
            self._pool.host,
            "--port",
            str(job.port),
            "--job-id",
            job.job_id,
            "--instance-id",
            instance_id,
            "--startup-delay",
            str(spec.startup_delay),
        ]
        for flag, enabled in (
            ("--fail-before-listen", spec.fail_before_listen),
            ("--ignore-sigterm", spec.ignore_sigterm),
            ("--no-reuseaddr", spec.no_reuseaddr),
        ):
            if enabled:
                argv.append(flag)
        if spec.sigterm_grace > 0:
            argv.extend(["--sigterm-grace", str(spec.sigterm_grace)])

        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
        except OSError as exc:
            raise WorkerStartError(f"could not spawn worker: {exc}") from exc

        job.instance_id = instance_id
        job.pid = proc.pid
        job.proc = proc
        job.error = None
        job.health = None
        job.state = JobState.STARTING
        job.changed.set()
        print(
            f"[manager] job {job.job_id} starting instance {instance_id} "
            f"pid={proc.pid} on port {job.port}",
            flush=True,
        )

        job.exit_task = asyncio.create_task(self._watch_exit(job))
        job.supervisor_task = asyncio.create_task(self._supervise(job))
        return job

    # ---------------------------------------------------------- supervision
    async def _supervise(self, job: Job) -> None:
        """Poll /health until the expected instance answers or startup fails."""
        expected_instance = job.instance_id
        deadline = time.monotonic() + self._settings.startup_timeout
        try:
            while time.monotonic() < deadline:
                await asyncio.sleep(self._settings.poll_interval)

                # State guard: release/cancel wins over every late response.
                if job.state is not JobState.STARTING:
                    return
                if job.instance_id != expected_instance:
                    return  # superseded by a retry with a new instance
                if job.proc is None or job.proc.returncode is not None:
                    self._mark_failed(
                        job,
                        f"worker exited (code={job.proc.returncode if job.proc else 'n/a'}) "
                        f"before becoming ready",
                    )
                    return

                try:
                    resp = await get_json(
                        self._pool.host,
                        job.port,
                        "/health",
                        timeout=self._settings.health_timeout,
                    )
                except HealthCheckError:
                    continue  # still starting / port not open yet

                if job.state is not JobState.STARTING or job.instance_id != expected_instance:
                    return
                if resp.status != 200:
                    continue
                body = resp.body
                if (
                    body.get("job_id") == job.job_id
                    and body.get("instance_id") == expected_instance
                ):
                    job.health = body
                    job.state = JobState.READY
                    job.changed.set()
                    print(
                        f"[manager] job {job.job_id} READY: verified instance "
                        f"{expected_instance} on port {job.port}",
                        flush=True,
                    )
                    return
                # An answer from an unexpected process is never accepted.
                print(
                    f"[manager] job {job.job_id} ignoring reply with identity "
                    f"{body.get('job_id')}/{body.get('instance_id')}",
                    flush=True
                )

            if job.state is JobState.STARTING and job.instance_id == expected_instance:
                self._mark_failed(
                    job,
                    f"startup timeout after {self._settings.startup_timeout:.0f}s",
                )
        except asyncio.CancelledError:
            # Release path: stop polling. Any response already in flight will
            # hit the state guard when it returns, so late replies cannot win.
            raise

    async def _watch_exit(self, job: Job) -> None:
        """Drain worker stderr (kept as a diagnostic tail) until it exits.

        State transitions are owned solely by :meth:`_supervise`, which
        observes ``proc.returncode`` on its next poll; this coroutine never
        mutates job state itself.
        """
        proc = job.proc
        if proc is None or proc.stderr is None:
            return
        tail = job.stderr_tail
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            text = line.decode("utf-8", "replace").rstrip()
            if text:
                tail.append(text)
                del tail[:-20]
        await proc.wait()

    def _mark_failed(self, job: Job, reason: str) -> None:
        job.error = reason
        job.state = JobState.FAILED
        job.changed.set()
        print(f"[manager] job {job.job_id} FAILED: {reason}", flush=True)

    # --------------------------------------------------------------- release
    async def release(self, job_id: str) -> Job:
        """Release a job, coalescing concurrent duplicate requests.

        Semantics:

        * ``RELEASED`` is terminal and idempotent: the job is returned
          immediately without touching the port pool. This stays correct even
          after the port has been handed to a brand-new job — a late/duplicate
          release for the *old* job must not interfere with the new tenant.
        * While a release attempt is running (a live entry in
          ``_release_tasks``), every caller awaits that one task and receives
          the identical result: the released ``Job`` or the same exception
          (e.g. :class:`PortRebindError`). Duplicate HTTP requests therefore
          never wait on a second, differently-timed outcome.
        * If the previous attempt settled with an error (typically a rebind
          timeout), the task handle is gone and a new call starts a fresh
          attempt: the process-stop step is a no-op for an already-reaped
          worker and the rebind probe runs again with a full timeout, so CI
          retries can confirm the release once the port is bindable.
        """
        job = self._get(job_id)

        if job.state is JobState.RELEASED:
            return job

        task = self._release_tasks.get(job_id)
        if task is not None and not task.done():
            return await task

        task = asyncio.create_task(self._run_release(job))
        self._release_tasks[job_id] = task
        task.add_done_callback(self._on_release_task_done)
        return await task

    def _on_release_task_done(self, task: asyncio.Task[Job]) -> None:
        """Drop the settled task handle and consume its exception.

        Consuming ``task.exception()`` prevents "Task exception was never
        retrieved" noise when every HTTP waiter was cancelled (e.g. client
        disconnect) while the release attempt kept running.
        """
        job_id = next(
            (jid for jid, t in self._release_tasks.items() if t is task),
            None,
        )
        if job_id is not None and self._release_tasks.get(job_id) is task:
            self._release_tasks.pop(job_id, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            print(
                f"[manager] release attempt failed: {type(exc).__name__}: {exc}",
                flush=True,
            )

    async def _run_release(self, job: Job) -> Job:
        """The actual release sequence, executed by exactly one task per attempt."""
        previous = job.state
        if job.state is not JobState.RELEASING:
            job.state = JobState.RELEASING  # accepted immediately; guards READY
            job.release_error = None
            job.changed.set()
            print(
                f"[manager] release accepted for job {job.job_id} "
                f"(was {previous.value}); late replies now rejected",
                flush=True,
            )

        try:
            await self._cancel_supervision(job)
            await self._stop_process(job)
            # This returns only after a fresh holder socket is bound and
            # registered in the pool — i.e. the port is physically
            # re-bindable AND re-held. The RELEASED transition below is the
            # first release confirmation, so the ordering guarantee
            # (old process exited -> service re-bound -> confirmed) holds.
            await self._pool.rebind_and_return(job.port)
        except BaseException as exc:
            # The attempt failed (most commonly PortRebindError). Leave the
            # job in RELEASING and the port out of the free list so it cannot
            # be allocated; record the reason and wake long-pollers. The
            # exception is delivered to every coalesced caller by the task.
            job.release_error = f"{type(exc).__name__}: {exc}"
            job.changed.set()
            print(
                f"[manager] release attempt for job {job.job_id} failed "
                f"on port {job.port}: {job.release_error}; "
                f"port stays leased until a retry succeeds",
                flush=True,
            )
            raise

        job.release_error = None
        job.state = JobState.RELEASED
        job.changed.set()
        print(
            f"[manager] job {job.job_id} RELEASED; port {job.port} "
            f"re-bound and available",
            flush=True,
        )
        return job

    async def _stop_process(self, job: Job) -> None:
        proc = job.proc
        if proc is None:
            return
        if proc.returncode is not None:
            return  # already dead (e.g. fail-before-listen); nothing to kill

        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=self._settings.sigterm_grace)
            return
        except asyncio.TimeoutError:
            pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()
        # The stderr StreamReader/transport is closed by the event loop once
        # the child has been reaped; no manual close() exists on StreamReader.

    async def _cancel_supervision(self, job: Job) -> None:
        for attr in ("supervisor_task", "exit_task"):
            task = getattr(job, attr)
            if task is not None and not task.done():
                task.cancel()
            if task is not None:
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    # Cancellation is expected on the release path; a task
                    # that already died with another error must not block
                    # process stop / port rebind.
                    pass
            setattr(job, attr, None)

    # ----------------------------------------------------------------- queries
    def _get(self, job_id: str) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFound(job_id)
        return job

    def get(self, job_id: str) -> Job:
        return self._get(job_id)

    async def wait_for_state(
        self, job_id: str, any_of: set[JobState], timeout: float
    ) -> Job:
        job = self._get(job_id)
        deadline = asyncio.get_running_loop().time() + timeout
        while job.state not in any_of:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError(
                    f"job {job_id} still {job.state.value} after {timeout:.1f}s"
                )
            try:
                await asyncio.wait_for(job.changed.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                continue
            job.changed.clear()
        return job

    def list_jobs(self) -> list[dict[str, object]]:
        return [j.public() for j in self._jobs.values()]
