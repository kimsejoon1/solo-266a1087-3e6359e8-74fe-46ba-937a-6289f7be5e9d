#!/usr/bin/env python3
"""Regression suite for the release-flow fix.

Covers the incident requirements that the original suite did not:

  1. While a release attempt is in progress, concurrent duplicate
     POST /jobs/{id}/release calls are coalesced onto ONE release task and
     all receive the identical outcome (same success Job / same
     PortRebindError, same timing) — never a second 30s-long wait.
  2. A rebind timeout raises (HTTP 500 over the API); the blocked port stays
     out of the free list (still ``leased``) and cannot be allocated; other
     ports are allocated, started and released normally *while the rebind
     probe loop is waiting* (the pool lock is not held across probes).
  3. After the port becomes bindable again, a fresh release call retries the
     rebind and confirms RELEASED; the confirmation only happens after the
     old process is reaped and a holder socket is re-bound.
  4. Once the port is handed to a NEW job, releasing the OLD job returns
     RELEASED immediately (idempotent short-circuit) and the new job keeps
     running.
  5. Over real HTTP (self-spawned uvicorn + app/port_blocker.py): three
     concurrent release requests against a blocked port all get the same
     timeout error; retry succeeds; the recycled port serves a new job and
     the stale old-job release is idempotent.

Stdlib-only. Modes:
  python3 -I tests/test_release_fix.py            # self-contained (spawns uvicorn)
  BASE_URL=http://127.0.0.1:8000 python3 -I ...    # HTTP coalescing checks only
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

PASS = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAILURES.append(f"{name} {detail}".strip())
        print(f"  FAIL  {name} {detail}")


# ----------------------------------------------------------------- HTTP utils
class HttpError(Exception):
    def __init__(self, status: int, body: bytes):
        super().__init__(f"HTTP {status}: {body[:200]!r}")
        self.status = status
        self.body = body


def http(method: str, url: str, payload: dict[str, Any] | None = None,
         timeout: float = 30.0) -> Any:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        raise HttpError(exc.code, exc.read()) from exc
    return json.loads(raw.decode()) if raw else {}, status


def http_raw_status(method: str, url: str, payload: dict[str, Any] | None = None,
                    timeout: float = 30.0) -> tuple[int, Any, float]:
    """Like http() but returns (status, json-or-None, elapsed) and never raises."""
    t0 = time.monotonic()
    try:
        body, status = http(method, url, payload, timeout)
        return status, body, time.monotonic() - t0
    except HttpError as exc:
        try:
            parsed = json.loads(exc.body.decode())
        except (ValueError, UnicodeDecodeError):
            parsed = {"raw": exc.body.decode("replace")}
        return exc.status, parsed, time.monotonic() - t0


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def bind_listener(host: str, port: int, reuse: bool = True) -> socket.socket:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if reuse:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((host, port))
    s.listen(8)
    return s


def second_listener_fails(port: int) -> bool:
    """True when another listening socket cannot bind the port right now."""
    try:
        s = bind_listener("127.0.0.1", port)
    except OSError:
        return True
    s.close()
    return False


# ============================================================ in-process suite
class _Blocker:
    """External listener that temporarily occupies a target port."""

    def __init__(self, host: str, port: int):
        self.sock = bind_listener(host, port)

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


class _FaultManager:
    """Mix-in hook via subclass: install a blocker right after the worker is
    reaped and before the pool starts rebind probing — deterministic fault
    injection with real kernel socket contention."""


def _build_fault_manager(pool, settings, target_port: int):
    from app.manager import JobManager

    class FaultManager(JobManager):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.target_port = target_port
            self.blocker: _Blocker | None = None

        async def _stop_process(self, job):  # type: ignore[override]
            await super()._stop_process(job)
            if job.port == self.target_port and self.blocker is None:
                self.blocker = _Blocker(self._pool.host, job.port)
                print(f"[test] blocker installed on port {job.port}", flush=True)

    return FaultManager(pool, settings)


async def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return predicate()


async def inproc_suite() -> None:
    print("\n--- in-process release-coordination suite ---")
    sys.path.insert(0, ROOT)
    from app.config import Settings
    from app.manager import JobState, StartSpec
    from app.port_pool import PortPool, PortRebindError

    p_p, p_q, p_r = free_port(), free_port(), free_port()
    settings = Settings(
        bind_host="127.0.0.1", ports=(p_p, p_q, p_r),
        poll_interval=0.05, health_timeout=0.5, startup_timeout=10,
        release_timeout=1.0, sigterm_grace=0.4,
    )
    pool = PortPool("127.0.0.1", [p_p, p_q, p_r], settings.release_timeout)
    pool.bind_all()
    mgr = _build_fault_manager(pool, settings, target_port=p_p)
    try:
        # ---- narrative job on P: healthy worker -----------------------------
        job = await mgr.allocate()
        check("target job allocated on first pool port P", job.port == p_p,
              f"{job.port} != {p_p}")
        await mgr.start(job.job_id, StartSpec())
        job = await mgr.wait_for_state(job.job_id, {JobState.READY}, 10)
        check("target job READY before release", job.state is JobState.READY)

        # ---- 4 concurrent releases while P is blocked beyond deadline ------
        t0 = time.monotonic()
        group = asyncio.gather(
            *[mgr.release(job.job_id) for _ in range(4)],
            return_exceptions=True,
        )
        check("blocker installed after worker exit",
              await _wait_until(lambda: mgr.blocker is not None),
              "FaultManager hook never installed the blocker")
        await asyncio.sleep(0.2)  # let the rebind probe loop enter its wait

        # ---- other port must remain fully usable DURING the blocked rebind --
        t_alloc = time.monotonic()
        jq = await mgr.allocate()
        alloc_dt = time.monotonic() - t_alloc
        check("allocate on another port is not blocked by P rebind wait",
              jq.port == p_q and alloc_dt < 1.0,
              f"port={jq.port} dt={alloc_dt:.2f}s")
        await mgr.start(jq.job_id, StartSpec())
        jq = await mgr.wait_for_state(jq.job_id, {JobState.READY}, 10)
        check("other-port worker becomes READY while P release is timing out",
              jq.state is JobState.READY)
        jq_rel = await mgr.release(jq.job_id)
        check("other-port release succeeds while P is blocked",
              jq_rel.state is JobState.RELEASED and jq_rel.port == p_q)

        outcomes = await asyncio.wait_for(group, timeout=15)
        group_dt = time.monotonic() - t0
        errors = [o for o in outcomes if isinstance(o, BaseException)]
        jobs_ok = [o for o in outcomes if not isinstance(o, BaseException)]
        check("all 4 concurrent releases fail with the rebind timeout",
              len(errors) == 4 and all(isinstance(e, PortRebindError) for e in errors),
              f"outcomes={[type(o).__name__ for o in outcomes]}")
        check("concurrent duplicate outcomes are identical (same message)",
              len({str(e) for e in errors}) == 1,
              str([str(e) for e in errors]))
        check("coalesced failure returns at the rebind deadline (~1s), not 40s",
              0.8 <= group_dt < 8.0, f"group took {group_dt:.2f}s")
        check("no caller got a successful release on the blocked port",
              len(jobs_ok) == 0)
        check("job stays RELEASING after the failed attempt",
              job.state is JobState.RELEASING, job.state.value)
        check("release_error recorded for diagnostics",
              bool(job.release_error) and "PortRebindError" in job.release_error,
              str(job.release_error))
        snap = {r["port"]: r["state"] for r in pool.snapshot()}
        check("blocked port P stays leased (not allocatable)",
              snap[p_p] == "leased", str(snap))
        check("other port Q is free+re-held after its release",
              snap[p_q] == "free", str(snap))
        check("pool lock did not serialize the whole probe window",
              alloc_dt < 1.0)

        # ---- recovery: blocker gone -> CI retry confirms release ------------
        assert mgr.blocker is not None
        mgr.blocker.close()
        t_retry = time.monotonic()
        retry_job = await asyncio.wait_for(mgr.release(job.job_id), timeout=10)
        retry_dt = time.monotonic() - t_retry
        check("retry release after recovery -> RELEASED quickly",
              retry_job.state is JobState.RELEASED and retry_dt < 3.0,
              f"state={retry_job.state} dt={retry_dt:.2f}")
        check("old worker process was reaped before confirmation",
              job.proc is not None and job.proc.returncode is not None,
              f"rc={job.proc.returncode if job.proc else None}")
        check("port P is re-bound by a pool holder after confirmation",
              second_listener_fails(p_p))
        snap = {r["port"]: r["state"] for r in pool.snapshot()}
        check("port P reported free after successful retry", snap[p_p] == "free",
              str(snap))

        # ---- P reassigned to a NEW job; old job release is idempotent ------
        async def allocate_until(wanted: int):
            for _ in range(10):
                j = await mgr.allocate()
                if j.port == wanted:
                    return j
                await mgr.release(j.job_id)  # rotate the free list
            raise AssertionError(f"could not allocate {wanted}")

        jn = await allocate_until(p_p)
        check("recycled P handed to a NEW job", jn.job_id != job.job_id and jn.port == p_p)
        await mgr.start(jn.job_id, StartSpec())
        jn = await mgr.wait_for_state(jn.job_id, {JobState.READY}, 10)
        check("new job on recycled P reaches READY with its own instance",
              jn.state is JobState.READY and jn.instance_id != job.instance_id)

        t_old = time.monotonic()
        old_again = await mgr.release(job.job_id)
        old_dt = time.monotonic() - t_old
        check("OLD job release after reassignment returns RELEASED",
              old_again.state is JobState.RELEASED and old_again.job_id == job.job_id)
        check("old-job idempotent release is an immediate state short-circuit",
              old_dt < 0.5, f"took {old_dt:.3f}s")
        check("new job is still READY after the old job's release",
              jn.state is JobState.READY)
        health = jn.health or {}
        check("new job identity untouched on P",
              health.get("job_id") == jn.job_id
              and health.get("instance_id") == jn.instance_id, str(health))
        jn_rel = await mgr.release(jn.job_id)
        check("new job releases cleanly afterwards",
              jn_rel.state is JobState.RELEASED)

        # ---- success-path coalescing on another port ------------------------
        js = await mgr.allocate()
        await mgr.start(js.job_id, StartSpec())
        js = await mgr.wait_for_state(js.job_id, {JobState.READY}, 10)
        t0 = time.monotonic()
        succ = await asyncio.gather(*[mgr.release(js.job_id) for _ in range(5)])
        succ_dt = time.monotonic() - t0
        check("5 concurrent healthy releases all return the same RELEASED job",
              all(r is js and r.state is JobState.RELEASED for r in succ),
              f"states={[r.state.value for r in succ]}")
        check("successful coalesced releases are fast", succ_dt < 5.0,
              f"{succ_dt:.2f}s")
        check("port of coalesced job is re-held exactly once (second bind fails)",
              second_listener_fails(js.port))
    finally:
        if mgr.blocker is not None:
            mgr.blocker.close()
        await pool.aclose()


# ================================================================ HTTP suite
def http_concurrent_success_suite(base: str) -> None:
    print("\n--- HTTP concurrent-release coalescing (happy path) ---")
    j = http("POST", f"{base}/jobs/allocate")[0]
    check("http: allocated job", j["state"] == "ALLOCATED", str(j))
    started = http("POST", f"{base}/jobs/{j['job_id']}/start",
                  {"wait": True, "wait_timeout": 15})[0]
    check("http: job READY", started["state"] == "READY", str(started))

    def one_release(_i: int) -> tuple[int, dict[str, Any], float]:
        return http_raw_status("POST", f"{base}/jobs/{j['job_id']}/release",
                               timeout=30)

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=4) as ex:
        results = list(ex.map(one_release, range(4)))
    wall = time.monotonic() - t0
    codes = [r[0] for r in results]
    states = [r[1].get("state") for r in results]
    check("http: 4 concurrent releases all HTTP 200", codes == [200] * 4,
          f"codes={codes}")
    check("http: all concurrent releases report RELEASED",
          states == ["RELEASED"] * 4, str(states))
    check("http: coalesced happy path completes promptly", wall < 10.0,
          f"wall={wall:.2f}s")
    row = next(r for r in http("GET", f"{base}/ports")[0]["ports"]
               if r["port"] == j["port"])
    check("http: port free and re-held after coalesced release",
          row["state"] == "free", str(row))


def http_timeout_retry_suite(base: str, blocker_argv: list[str]) -> None:
    """Full timeout -> duplicate coalescing -> retry -> reassignment over HTTP."""
    print("\n--- HTTP release-timeout / retry / reassignment suite ---")
    host = http("GET", f"{base}/ports")[0]["host"]

    j1 = http("POST", f"{base}/jobs/allocate")[0]
    p = j1["port"]
    print(f"  target job {j1['job_id']} port {p}")

    # Worker exits before listen: process is already gone, port is free.
    status, body, _ = http_raw_status(
        "POST", f"{base}/jobs/{j1['job_id']}/start",
        {"fail_before_listen": True, "wait": True, "wait_timeout": 10})
    check("http: pre-listen failure -> 502", status == 502, f"{status} {body}")
    state = http("GET", f"{base}/jobs/{j1['job_id']}")[0]["state"]
    check("http: failed job stays FAILED on same port", state == "FAILED", state)

    # External blocker grabs the free port and holds it.
    proc = subprocess.Popen(
        blocker_argv + ["--host", host, "--port", str(p), "--hold", "8"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    lines: list[str] = []

    def _drain() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            lines.append(line.strip())

    reader = threading.Thread(target=_drain, daemon=True)
    reader.start()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not any("BLOCKER_LISTENING" in ln for ln in lines):
        time.sleep(0.05)
    check("http: fault blocker is listening on target port",
          any("BLOCKER_LISTENING" in ln for ln in lines), str(lines[-5:]))

    try:
        # Three concurrent releases -> identical timeout error.
        def release_one(_i: int) -> tuple[int, dict[str, Any], float]:
            return http_raw_status("POST", f"{base}/jobs/{j1['job_id']}/release",
                                   timeout=30)

        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=3) as ex:
            results = list(ex.map(release_one, range(3)))
        wall = time.monotonic() - t0
        codes = [r[0] for r in results]
        messages = []
        for _status, b, _dt in results:
            detail = b.get("detail")
            messages.append(detail.get("message") if isinstance(detail, dict) else detail)
        check("http: concurrent blocked releases all return 500",
              codes == [500, 500, 500], f"codes={codes} bodies={results}")
        check("http: duplicate timeout responses are identical",
              len(set(messages)) == 1 and messages[0] and "not re-bindable" in messages[0],
              str(messages))
        check("http: coalesced timeout lands at the configured deadline (~2s)",
              1.2 <= wall < 12.0, f"wall={wall:.2f}")

        row = next(r for r in http("GET", f"{base}/ports")[0]["ports"]
                   if r["port"] == p)
        check("http: blocked port remains leased (not allocatable)",
              row["state"] == "leased", str(row))

        # Other port lifecycle during the block.
        j2 = http("POST", f"{base}/jobs/allocate")[0]
        check("http: allocator hands out a DIFFERENT port while P blocked",
              j2["port"] != p, f"p={p} other={j2['port']}")
        r2 = http("POST", f"{base}/jobs/{j2['job_id']}/start",
                  {"wait": True, "wait_timeout": 10})[0]
        check("http: other-port job READY during block", r2["state"] == "READY", str(r2))
        rel2 = http("POST", f"{base}/jobs/{j2['job_id']}/release")[0]
        check("http: other-port job RELEASED during block",
              rel2["state"] == "RELEASED", str(rel2))

        # Wait for the blocker window to elapse.
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        reader.join(timeout=2)
        check("http: blocker exited and released the port",
              any("BLOCKER_STOPPED" in ln for ln in lines), str(lines[-5:]))

        # CI retry now confirms release.
        t0 = time.monotonic()
        retry_status, retry_body, retry_dt = http_raw_status(
            "POST", f"{base}/jobs/{j1['job_id']}/release", timeout=20)
        check("http: retry release after recovery -> 200 RELEASED",
              retry_status == 200 and retry_body.get("state") == "RELEASED",
              f"status={retry_status} body={retry_body} dt={retry_dt:.2f}")
        row = next(r for r in http("GET", f"{base}/ports")[0]["ports"]
                   if r["port"] == p)
        check("http: target port free after retry", row["state"] == "free", str(row))

        # Rotate the free list until P is allocated to a NEW job.
        new_job = None
        for _ in range(10):
            cand = http("POST", f"{base}/jobs/allocate")[0]
            if cand["port"] == p:
                new_job = cand
                break
            http("POST", f"{base}/jobs/{cand['job_id']}/release")
        check("http: recycled P re-allocated to a new job",
              new_job is not None and new_job["job_id"] != j1["job_id"], str(new_job))
        if new_job is not None:
            started_new = http("POST", f"{base}/jobs/{new_job['job_id']}/start",
                               {"wait": True, "wait_timeout": 10})[0]
            check("http: new job on P READY", started_new["state"] == "READY",
                  str(started_new))
            t0 = time.monotonic()
            old_status, old_body, old_dt = http_raw_status(
                "POST", f"{base}/jobs/{j1['job_id']}/release", timeout=10)
            check("http: old-job release after reassignment -> 200 RELEASED",
                  old_status == 200 and old_body.get("state") == "RELEASED",
                  f"status={old_status} body={old_body}")
            check("http: stale old-job release is fast (idempotent short-circuit)",
                  old_dt < 2.0, f"{old_dt:.3f}s")
            still = http("GET", f"{base}/jobs/{new_job['job_id']}")[0]
            check("http: new job remains READY after old-job release",
                  still["state"] == "READY", str(still))
            http("POST", f"{base}/jobs/{new_job['job_id']}/release")

        # Final pristine pool.
        for job in http("GET", f"{base}/jobs")[0]["jobs"]:
            if job["state"] != "RELEASED":
                http("POST", f"{base}/jobs/{job['job_id']}/release", timeout=20)
        pool_rows = http("GET", f"{base}/ports")[0]["ports"]
        check("http: all ports free at suite end",
              all(r["state"] == "free" for r in pool_rows), str(pool_rows))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


# ------------------------------------------------------------------- launcher
def spawn_server() -> tuple[subprocess.Popen, str, list[int]]:
    api_port, w1, w2, w3 = (free_port() for _ in range(4))
    env = dict(os.environ)
    env["PYTHONPATH"] = ROOT + os.pathsep + env.get("PYTHONPATH", "")
    env.update({
        "PORT_RANGE": f"{w1},{w2},{w3}",
        "BIND_HOST": "127.0.0.1",
        "POLL_INTERVAL": "0.05",
        "HEALTH_TIMEOUT": "1.0",
        "STARTUP_TIMEOUT": "15",
        "RELEASE_TIMEOUT": "2",
        "RELEASE_SIGTERM_GRACE": "0.3",
        "PYTHONUNBUFFERED": "1",
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(api_port)],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    base = f"http://127.0.0.1:{api_port}"
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        try:
            http("GET", f"{base}/healthz", timeout=1)
            break
        except OSError:
            if proc.poll() is not None:
                out = proc.stdout.read() if proc.stdout else ""
                raise AssertionError(f"server exited early:\n{out}") from None
            time.sleep(0.15)
    else:
        raise AssertionError("server did not start in time")
    return proc, base, [w1, w2, w3]


def main() -> int:
    base = os.getenv("BASE_URL")
    if base:
        http_concurrent_success_suite(base.rstrip("/"))
        print(f"\n{PASS} checks passed, {len(FAILURES)} failed")
        return 1 if FAILURES else 0

    asyncio.run(inproc_suite())

    proc, base, _ports = spawn_server()
    try:
        http_concurrent_success_suite(base)
        blocker_argv = [sys.executable, "-I", os.path.join(ROOT, "app", "port_blocker.py")]
        http_timeout_retry_suite(base, blocker_argv)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    print(f"\n{PASS} checks passed, {len(FAILURES)} failed")
    if FAILURES:
        for f in FAILURES:
            print("  -", f)
        return 1
    print("ALL RELEASE-FIX TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
