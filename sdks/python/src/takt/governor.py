"""Lease-scoped async resource governor client."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import cast

import grpc

from takt.routes import Routes
from takt.types import CallOutcome, Demand, Grant
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc


class GovernorClient:
    """Resource operations bound to a single live attempt lease."""

    def __init__(self, routes: Routes, lease_id: int, fencing_token: v1.FencingToken) -> None:
        self._routes = routes
        self._lease_id = lease_id
        self._token = fencing_token

    def __repr__(self) -> str:
        return "takt.GovernorClient([redacted])"

    __str__ = __repr__

    async def acquire_batch(
        self,
        demands: Sequence[Demand],
        *,
        timeout: float | None = None,
    ) -> list[Grant]:
        """Atomically wait for all demands to be granted or until cancelled."""
        return await self._acquire(demands, v1.ACQUIRE_WAIT_MODE_WAIT, timeout=timeout)

    async def try_acquire(
        self,
        demands: Sequence[Demand],
        *,
        timeout: float | None = None,
    ) -> list[Grant]:
        """Attempt to acquire all demands immediately without waiting."""
        return await self._acquire(demands, v1.ACQUIRE_WAIT_MODE_NON_BLOCKING, timeout=timeout)

    async def _acquire(
        self,
        demands: Sequence[Demand],
        wait_mode: int,
        *,
        timeout: float | None,
    ) -> list[Grant]:
        req = v1.AcquireBatchRequest(
            lease_id=self._lease_id,
            fencing_token=self._token,
            demands=[
                v1.AcquireDemand(
                    pool=d.pool,
                    tokens=d.tokens,
                    units=d.units,
                    scoped=d.is_scoped,
                )
                for d in demands
            ],
            wait_mode=cast(v1.AcquireWaitMode, wait_mode),
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.AcquireBatchResponse:
            stub = rpc.GovernorServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(
                v1.AcquireBatchResponse,
                await stub.AcquireBatch(req, metadata=md, timeout=timeout),
            )

        resp = await self._routes.invoke_unary(
            req, _call, timeout=timeout, safe=False, metadata_kind="worker"
        )
        return [Grant(pool=g.pool, ticket=g.ticket) for g in resp.grants]

    async def report_all(
        self,
        grants: Sequence[Grant],
        outcome: CallOutcome,
        *,
        timeout: float | None = None,
    ) -> None:
        """Report every grant concurrently so a single error never strands remaining grants."""
        if not grants:
            return
        results = await asyncio.gather(
            *(self._report_one(grant, outcome, timeout=timeout) for grant in grants),
            return_exceptions=True,
        )
        for item in results:
            if isinstance(item, BaseException):
                raise item

    async def _report_one(
        self,
        grant: Grant,
        outcome: CallOutcome,
        *,
        timeout: float | None,
    ) -> None:
        req = v1.ReportCallRequest(
            lease_id=self._lease_id,
            fencing_token=self._token,
            pool=grant.pool,
            ticket=grant.ticket,
            outcome=cast(v1.CallOutcome, int(outcome)),
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.Empty:
            stub = rpc.GovernorServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.Empty, await stub.ReportCall(req, metadata=md, timeout=timeout))

        await self._routes.invoke_unary(
            req, _call, timeout=timeout, safe=False, metadata_kind="worker"
        )

    async def release(self, pool: str, *, timeout: float | None = None) -> None:
        """Release an eligible declared resource reservation early."""
        req = v1.ReleaseResourceRequest(
            lease_id=self._lease_id,
            fencing_token=self._token,
            pool=pool,
        )

        async def _call(
            ch: grpc.aio.Channel, md: tuple[tuple[str, str], ...], timeout: float | None
        ) -> v1.Empty:
            stub = rpc.GovernorServiceStub(ch)  # type: ignore[no-untyped-call]
            return cast(v1.Empty, await stub.ReleaseResource(req, metadata=md, timeout=timeout))

        await self._routes.invoke_unary(
            req, _call, timeout=timeout, safe=False, metadata_kind="worker"
        )
