"""Live end-to-end conformance tests against real `taktd` processes."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest

import takt
from takt.v1 import takt_pb2 as v1


def _taktd_bin() -> Path:
    env = os.environ.get("TAKTD_BIN")
    if env:
        return Path(env).resolve(strict=True)
    root = Path(__file__).resolve().parents[3]
    for candidate in (root / "target/release/taktd", root / "target/debug/taktd"):
        if candidate.exists():
            return candidate
    raise FileNotFoundError("Set TAKTD_BIN or build target/release/taktd first")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _uuid(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


def _job_spec(
    n: int,
    kind: str,
    *,
    shard_key: str = "",
    exclusive_key: str = "",
    retention_hold: int = takt.RetentionHold.RECLAIMABLE,
) -> v1.JobSpec:
    return v1.JobSpec(
        id=_uuid(n),
        shard_key=shard_key,
        namespace="py-test",
        idempotency_key=_uuid(n),
        exclusive_key=exclusive_key,
        work=v1.WorkPayload(kind=kind, payload=b"private-body"),
        execution=v1.ExecutionSpec(
            timeout_ms=15_000,
            max_failures=2,
            fixed=v1.FixedBackoff(),
        ),
        retention_hold=retention_hold,
    )


def _start_daemon(workdir: Path, config_toml: str) -> tuple[subprocess.Popen[str], str, str]:
    cfg = workdir / "node.toml"
    cfg.write_text(config_toml)
    proc = subprocess.Popen(
        [str(_taktd_bin()), "--config", str(cfg)],
        cwd=workdir,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    line = proc.stdout.readline().strip()
    match = re.match(r"grpc=(\S+)\s+http=(\S+)", line)
    if not match:
        stderr = proc.stderr.read() if proc.stderr else ""
        proc.kill()
        raise RuntimeError(f"taktd failed to start: stdout={line!r} stderr={stderr!r}")
    return proc, match.group(1), match.group(2)


def _stop_daemon(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


async def test_standalone_conformance_auth_governor_emit_and_cancel() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        proc, grpc_addr, _ = _start_daemon(
            Path(tmp),
            """
grpc_addr = "127.0.0.1:0"
http_addr = "127.0.0.1:0"
control_token = "ctrl-secret"
worker_token = "work-secret"
[pools.a]
concurrency = 2
acquire_on_charge = true
[pools.b]
concurrency = 1
acquire_on_charge = true
""",
        )
        try:
            # Unauthorized control call is rejected.
            async with takt.Client(
                takt.Config(address=grpc_addr, control_token="wrong")
            ) as bad_client:
                with pytest.raises(takt.RpcError):
                    await bad_client.get_admission_budgets()

            async with takt.Client(
                takt.Config(
                    address=grpc_addr,
                    control_token="ctrl-secret",
                    worker_token="work-secret",
                )
            ) as client:
                await client.put_policy(
                    v1.SchedulePolicy(
                        name="periodic",
                        default_cadence_ms=50,
                        rules=[
                            v1.OutcomeRule(
                                outcome_tag=1,
                                variant=0,
                                fixed_delay=v1.FixedDelayAction(delay_ms=50),
                                counter_op=v1.CounterOp(kind=v1.COUNTER_OP_KIND_PRESERVE),
                                class_transition=v1.ClassTransition(
                                    kind=v1.CLASS_TRANSITION_KIND_KEEP
                                ),
                            )
                        ],
                    )
                )

                rounds = 0
                emitted = False
                cancel_started = asyncio.Event()
                cancel_observed = asyncio.Event()
                cancelled_leases: list[int] = []
                gov_ok = asyncio.Event()

                async def handle_round(inv: takt.Invocation) -> takt.Outcome:
                    nonlocal rounds
                    rounds += 1
                    return takt.Outcome.policy_result(1, 0)

                async def handle_fan(inv: takt.Invocation) -> takt.Outcome:
                    nonlocal emitted
                    if not inv.checkpoint:
                        emitted = True
                        return takt.Outcome.emit_batch(
                            int(time.time() * 1000) + 60_000,
                            checkpoint=b"page-1",
                            children=[_job_spec(10, "fast")],
                        )
                    return takt.Outcome.completion_next(int(time.time() * 1000) + 60_000)

                async def handle_fast(inv: takt.Invocation) -> takt.Outcome:
                    grants = await inv.governor.acquire_batch(
                        [takt.Demand.scoped("a", 1), takt.Demand.scoped("b", 1)]
                    )
                    await inv.governor.report_all(grants, takt.CallOutcome.HEALTHY)
                    gov_ok.set()
                    return takt.Outcome.completed()

                async def handle_block(inv: takt.Invocation) -> takt.Outcome:
                    cancel_started.set()
                    try:
                        await asyncio.sleep(30)
                        return takt.Outcome.completed()
                    except asyncio.CancelledError:
                        cancel_observed.set()
                        raise

                stop = asyncio.Event()
                worker = takt.Worker(
                    client=client,
                    worker_id="py-conformance",
                    credits=8,
                    handlers={
                        "round": handle_round,
                        "fan": handle_fan,
                        "fast": handle_fast,
                        "block": handle_block,
                    },
                    on_cancel=cancelled_leases.append,
                )
                runner = asyncio.create_task(worker.run(stop))

                try:
                    now_ms = int(time.time() * 1000)
                    await client.upsert_monitor(
                        v1.MonitorSpec(
                            id=_uuid(1),
                            enabled=True,
                            cursor_mode=v1.CURSOR_UPDATE_MODE_CONTINUE,
                            work=v1.WorkPayload(kind="round"),
                            execution=v1.ExecutionSpec(
                                timeout_ms=5000, max_failures=2, fixed=v1.FixedBackoff()
                            ),
                            policy_driven=v1.PolicyDrivenCadence(
                                policy_name="periodic", initial_due_ms=now_ms
                            ),
                        )
                    )
                    await client.upsert_monitor(
                        v1.MonitorSpec(
                            id=_uuid(2),
                            enabled=True,
                            cursor_mode=v1.CURSOR_UPDATE_MODE_CONTINUE,
                            work=v1.WorkPayload(kind="fan"),
                            execution=v1.ExecutionSpec(
                                timeout_ms=5000, max_failures=2, fixed=v1.FixedBackoff()
                            ),
                            completion_driven=v1.CompletionDrivenCadence(
                                min_spacing_ms=10, initial_due_ms=now_ms
                            ),
                        )
                    )

                    # Wait for EmitBatch child job + Governor AcquireBatch to succeed.
                    await asyncio.wait_for(gov_ok.wait(), timeout=5.0)
                    for _ in range(100):
                        child_view = await client.job(_uuid(10))
                        if child_view.summary.phase == v1.JOB_PHASE_SUCCEEDED:
                            break
                        await asyncio.sleep(0.05)
                    assert child_view.summary.phase == v1.JOB_PHASE_SUCCEEDED
                    assert emitted and rounds >= 1

                    # Exact live cancellation.
                    await client.submit_job(_job_spec(20, "block"))
                    await asyncio.wait_for(cancel_started.wait(), timeout=5.0)
                    await client.cancel_job(_uuid(20))
                    await asyncio.wait_for(cancel_observed.wait(), timeout=5.0)
                    assert len(cancelled_leases) >= 1
                    for _ in range(100):
                        cancelled_view = await client.job(_uuid(20))
                        if cancelled_view.summary.phase == v1.JOB_PHASE_CANCELLED:
                            break
                        await asyncio.sleep(0.05)
                    assert cancelled_view.summary.phase == v1.JOB_PHASE_CANCELLED
                finally:
                    stop.set()
                    await asyncio.wait_for(runner, timeout=10.0)
        finally:
            _stop_daemon(proc)


async def test_multi_raft_three_node_routing_and_worker_sessions() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        grpc_ports = [_free_port() for _ in range(3)]
        raft_ports = [_free_port() for _ in range(3)]
        http_ports = [_free_port() for _ in range(3)]
        members = ",\n".join(
            f'{{ id = {i + 1}, client_addr = "127.0.0.1:{grpc_ports[i]}", '
            f'raft_addr = "127.0.0.1:{raft_ports[i]}" }}'
            for i in range(3)
        )
        procs: list[subprocess.Popen[str]] = []
        try:
            for i in range(3):
                node_dir = base / f"node-{i + 1}"
                node_dir.mkdir()
                proc, _, _ = _start_daemon(
                    node_dir,
                    f"""
grpc_addr = "127.0.0.1:{grpc_ports[i]}"
http_addr = "127.0.0.1:{http_ports[i]}"
control_token = "control-current"
worker_token = "worker-current"
[cluster]
cluster_id = "py-multi"
node_id = {i + 1}
bootstrap_node = 1
total_shards = 3
listen = "127.0.0.1:{raft_ports[i]}"
members = [
{members}
]
""",
                )
                procs.append(proc)

            seeds = [f"127.0.0.1:{p}" for p in grpc_ports]
            # The worker's control credential was rotated away. Discovery and
            # the watch must still use the worker credential and serve all shards.
            async with (
                takt.Client(takt.Config(seeds=seeds, control_token="control-current")) as client,
                takt.Client(
                    takt.Config(
                        seeds=seeds, control_token="control-expired", worker_token="worker-current"
                    )
                ) as worker_client,
            ):
                # Wait for all 4 groups (meta 0 + data 1..3) to elect leaders.
                for _ in range(100):
                    try:
                        top = await client.topology()
                        if len(top.shards) == 4 and all(s.leader_node_id > 0 for s in top.shards):
                            break
                    except takt.TaktError:
                        pass
                    await asyncio.sleep(0.05)
                assert top.total_shards == 3

                with pytest.raises(takt.RoutingRequiredError):
                    await client.job(_uuid(100))

                seen_shards: set[int] = set()
                for n in range(1, 13):
                    key = f"tenant-{n}"
                    receipt = await client.submit_job(_job_spec(100 + n, "multi", shard_key=key))
                    seen_shards.add(receipt.position.shard_id)
                assert seen_shards == {1, 2, 3}

                async def handle_multi(inv: takt.Invocation) -> takt.Outcome:
                    return takt.Outcome.completed()

                stop = asyncio.Event()
                worker = takt.Worker(
                    client=worker_client,
                    worker_id="py-multi-worker",
                    credits=4,
                    handlers={"multi": handle_multi},
                )
                runner = asyncio.create_task(worker.run(stop))
                try:
                    for n in range(1, 13):
                        key = f"tenant-{n}"
                        for _ in range(100):
                            view = await client.job_with_key(_uuid(100 + n), key)
                            if view.summary.phase == v1.JOB_PHASE_SUCCEEDED:
                                break
                            await asyncio.sleep(0.05)
                        assert view.summary.phase == v1.JOB_PHASE_SUCCEEDED
                    assert worker_client.routes.total == 3
                finally:
                    stop.set()
                    await asyncio.wait_for(runner, timeout=10.0)
        finally:
            for proc in procs:
                _stop_daemon(proc)


async def test_quickstart_reports_timeout_when_dispatch_is_disabled() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        proc, grpc_addr, _ = _start_daemon(
            Path(tmp),
            'grpc_addr = "127.0.0.1:0"\nhttp_addr = "127.0.0.1:0"\ndispatch = false\n',
        )
        try:
            sample = Path(__file__).parents[1] / "examples" / "quickstart.py"
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                sample,
                env={**os.environ, "TAKT_ENDPOINT": grpc_addr},
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                stdout, stderr = await asyncio.wait_for(child.communicate(), 12)
                assert child.returncode != 0 and b"succeeded" not in stdout
                assert b"job did not finish" in stderr
            finally:
                if child.returncode is None:
                    child.kill()
                    await child.wait()
        finally:
            _stop_daemon(proc)


async def test_offline_first_seed_and_oversized_completion(tmp_path: Path) -> None:
    proc, addr, _ = _start_daemon(
        tmp_path, 'grpc_addr = "127.0.0.1:0"\nhttp_addr = "127.0.0.1:0"\n'
    )
    calls: list[str] = []

    async def handle(inv: takt.Invocation) -> takt.Outcome:
        calls.append(inv.kind)
        if inv.kind == "oversized":
            return takt.Outcome.yield_(inv.deadline_ms + 60_000, checkpoint=bytes(513 << 10))
        return takt.Outcome.completed()

    try:
        async with takt.Client(takt.Config(seeds=["127.0.0.1:0", addr])) as client:
            assert client.routes.target_for(1) == addr
            stop = asyncio.Event()
            worker = takt.Worker(
                client=client,
                worker_id="bounded",
                handlers={"oversized": handle, "healthy": handle},
                credits=2,
            )
            await client.submit_job(_job_spec(40, "oversized"))
            await client.submit_job(_job_spec(41, "healthy"))
            task = asyncio.create_task(worker.run(stop))
            try:
                for _ in range(100):
                    failed = await client.job(_uuid(40), timeout=1)
                    ok = await client.job(_uuid(41), timeout=1)
                    if (
                        failed.summary.phase == v1.JOB_PHASE_FAILED
                        and ok.summary.phase == v1.JOB_PHASE_SUCCEEDED
                    ):
                        break
                    await asyncio.sleep(0.02)
                assert failed.summary.phase == v1.JOB_PHASE_FAILED
                assert failed.summary.failure_reason == "completion exceeds frame limit"
                assert failed.summary.failures == 1 and not failed.checkpoint
                assert ok.summary.phase == v1.JOB_PHASE_SUCCEEDED
                assert sorted(calls) == ["healthy", "oversized"]
            finally:
                stop.set()
                await asyncio.wait_for(task, timeout=5)
    finally:
        _stop_daemon(proc)


async def test_replaced_worker_exits_without_reconnecting(tmp_path: Path) -> None:
    proc, addr, _ = _start_daemon(
        tmp_path, 'grpc_addr = "127.0.0.1:0"\nhttp_addr = "127.0.0.1:0"\n'
    )
    entered, joined, takeover = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls: list[str] = []

    async def old(_: takt.Invocation) -> takt.Outcome:
        calls.append("old")
        entered.set()
        try:
            await asyncio.Future()
        finally:
            joined.set()
        return takt.Outcome.completed()

    async def new(_: takt.Invocation) -> takt.Outcome:
        calls.append("new")
        takeover.set()
        return takt.Outcome.completed()

    try:
        # Seeds enables automatic reconnect. A genuine takeover must be terminal.
        async with takt.Client(takt.Config(seeds=[addr])) as client:
            await client.submit_job(_job_spec(42, "work"))
            stop = asyncio.Event()

            def run(handler: takt.Handler) -> asyncio.Task[None]:
                worker = takt.Worker(client=client, worker_id="stable", handlers={"work": handler})
                return asyncio.create_task(worker.run(stop))

            workers = [run(old)]
            try:
                await asyncio.wait_for(entered.wait(), 3)
                workers.append(run(new))
                with pytest.raises(takt.WorkerReplacedError):
                    await asyncio.wait_for(workers[0], 3)
                assert joined.is_set()
                await asyncio.wait_for(takeover.wait(), 3)
                stop.set()
                await asyncio.wait_for(workers[1], 3)
                summary = (await client.job(_uuid(42))).summary
                assert summary.phase == v1.JOB_PHASE_SUCCEEDED and summary.failures == 0
                assert calls == ["old", "new"]
            finally:
                for task in workers:
                    task.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
    finally:
        _stop_daemon(proc)
