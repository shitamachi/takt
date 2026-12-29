"""Async Takt control, cluster, and governor client."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import cast

import grpc

from takt.errors import InvalidConfigError
from takt.routes import Routes, TlsConfig
from takt.types import UpdateMode
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc


@dataclass(frozen=True)
class Config:
    """Configuration for connecting to a standalone or HA/Multi-Raft Takt cluster."""

    address: str = ""
    seeds: Sequence[str] = ()
    control_token: str | None = None
    worker_token: str | None = None
    tls: TlsConfig | None = None
    allow_insecure: bool = False

    def __repr__(self) -> str:
        return "takt.Config([redacted])"

    __str__ = __repr__


class Client:
    """Topology-aware async Takt client."""

    def __init__(self, config: Config) -> None:
        ha = len(config.seeds) > 0
        endpoints = list(config.seeds) if ha else ([config.address] if config.address else [])
        if not endpoints:
            raise InvalidConfigError("either address or seeds must be configured")
        self._routes = Routes(
            seeds=endpoints,
            control_token=config.control_token,
            worker_token=config.worker_token,
            tls=config.tls,
            allow_insecure=config.allow_insecure,
            ha=ha,
        )

    def __repr__(self) -> str:
        return "takt.Client([redacted])"

    __str__ = __repr__

    @property
    def routes(self) -> Routes:
        """Internal routing table shared with attached workers."""
        return self._routes

    async def __aenter__(self) -> Client:
        if self._routes.ha:
            try:
                await self._routes.refresh()
            except BaseException:
                await self.close()
                raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close all underlying gRPC channels."""
        await self._routes.close()

    async def topology(self, *, timeout: float | None = None) -> v1.ClusterTopology:
        """Fetch and cache the current cluster topology."""
        return await self._routes.topology(timeout)

    async def put_policy(
        self, policy: v1.SchedulePolicy, *, timeout: float | None = None
    ) -> v1.MutationReceipt:
        """Install a schedule policy on a single-shard deployment."""
        timeout = await self._routes.require_single(timeout)
        return await self.put_policy_on(1, policy, timeout=timeout)

    async def put_policy_on(
        self,
        shard_id: int,
        policy: v1.SchedulePolicy,
        *,
        timeout: float | None = None,
    ) -> v1.MutationReceipt:
        """Install a schedule policy on a specific data shard (1..N)."""
        if shard_id <= 0:
            raise InvalidConfigError("shard_id must be >= 1")
        req = v1.PutPolicyRequest(shard_id=shard_id, policy=policy)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.MutationReceipt, await stub.PutPolicy(req, metadata=md, timeout=timeout))

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)

    async def upsert_monitor(
        self,
        spec: v1.MonitorSpec,
        *,
        expected_revision: int = 0,
        update_mode: UpdateMode = UpdateMode.APPLY_WHEN_IDLE,
        timeout: float | None = None,
    ) -> v1.MutationReceipt:
        """Create or update a monitor definition with compare-and-set revision checks."""
        req = v1.UpsertMonitorRequest(
            spec=spec,
            expected_revision=expected_revision,
            update_mode=cast(v1.UpdateMode, int(update_mode)),
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.MutationReceipt, await stub.UpsertMonitor(req, metadata=md, timeout=timeout)
            )

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)

    async def monitor(self, monitor_id: str, *, timeout: float | None = None) -> v1.MonitorDetail:
        """Read a linearizable monitor detail on a single-shard deployment."""
        timeout = await self._routes.require_single(timeout)
        return await self.monitor_with_key(monitor_id, "", timeout=timeout)

    async def monitor_with_key(
        self,
        monitor_id: str,
        shard_key: str = "",
        *,
        timeout: float | None = None,
    ) -> v1.MonitorDetail:
        """Read a linearizable monitor detail using its submission routing key."""
        req = v1.GetMonitorRequest(
            id=monitor_id,
            shard_key=shard_key,
            consistency=v1.CONSISTENCY_LINEARIZABLE,
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MonitorDetail:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.MonitorDetail, await stub.GetMonitor(req, metadata=md, timeout=timeout))

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=True)

    async def submit_job(
        self, spec: v1.JobSpec, *, timeout: float | None = None
    ) -> v1.MutationReceipt:
        """Submit an idempotent job specification using its embedded shard key."""
        req = v1.SubmitJobRequest(spec=spec)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.MutationReceipt, await stub.SubmitJob(req, metadata=md, timeout=timeout))

        return await self._routes.invoke_unary(
            req, _call, timeout=timeout, safe=True, is_submit=True
        )

    async def job(self, job_id: str, *, timeout: float | None = None) -> v1.JobView:
        """Read a linearizable job view on a single-shard deployment."""
        timeout = await self._routes.require_single(timeout)
        return await self.job_with_key(job_id, "", timeout=timeout)

    async def job_with_key(
        self,
        job_id: str,
        shard_key: str = "",
        *,
        timeout: float | None = None,
    ) -> v1.JobView:
        """Read a linearizable job view using its submission routing key."""
        req = v1.GetJobRequest(
            id=job_id,
            shard_key=shard_key,
            consistency=v1.CONSISTENCY_LINEARIZABLE,
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.JobView:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.JobView, await stub.GetJob(req, metadata=md, timeout=timeout))

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=True)

    async def cancel_job(self, job_id: str, *, timeout: float | None = None) -> v1.MutationReceipt:
        """Cancel a job on a single-shard deployment."""
        timeout = await self._routes.require_single(timeout)
        return await self.cancel_job_with_key(job_id, "", timeout=timeout)

    async def cancel_job_with_key(
        self,
        job_id: str,
        shard_key: str = "",
        *,
        timeout: float | None = None,
    ) -> v1.MutationReceipt:
        """Cancel a job using its submission routing key."""
        req = v1.CancelJobRequest(id=job_id, shard_key=shard_key)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.MutationReceipt, await stub.CancelJob(req, metadata=md, timeout=timeout))

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)

    async def ack_failure(
        self,
        job_id: str,
        shard_key: str = "",
        *,
        timeout: float | None = None,
    ) -> v1.MutationReceipt:
        """Acknowledge a held failed job so it can be reclaimed."""
        req = v1.AcknowledgeJobRequest(id=job_id, shard_key=shard_key)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.MutationReceipt,
                await stub.AcknowledgeFailure(req, metadata=md, timeout=timeout),
            )

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)

    async def ack_terminal(
        self,
        job_id: str,
        shard_key: str = "",
        *,
        timeout: float | None = None,
    ) -> v1.MutationReceipt:
        """Acknowledge a held terminal job so it can be reclaimed."""
        req = v1.AcknowledgeJobRequest(id=job_id, shard_key=shard_key)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.MutationReceipt:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.MutationReceipt,
                await stub.AcknowledgeTerminal(req, metadata=md, timeout=timeout),
            )

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)

    async def get_admission_budgets(
        self, shard_id: int = 1, *, timeout: float | None = None
    ) -> v1.GetAdmissionBudgetsResponse:
        """Inspect admission budgets and log position for a data shard."""
        req = v1.GetAdmissionBudgetsRequest(shard_id=shard_id)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.GetAdmissionBudgetsResponse:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.GetAdmissionBudgetsResponse,
                await stub.GetAdmissionBudgets(req, metadata=md, timeout=timeout),
            )

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=True)

    async def trigger_snapshot(
        self, shard_id: int = 1, *, timeout: float | None = None
    ) -> v1.TriggerSnapshotResponse:
        """Request a durable snapshot on a data shard."""
        req = v1.TriggerSnapshotRequest(shard_id=shard_id)

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.TriggerSnapshotResponse:
            stub = rpc.ControlServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.TriggerSnapshotResponse,
                await stub.TriggerSnapshot(req, metadata=md, timeout=timeout),
            )

        return await self._routes.invoke_unary(req, _call, timeout=timeout, safe=False)
