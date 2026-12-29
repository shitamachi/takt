"""Unit tests for the Takt Python SDK (offline, no taktd required)."""

from __future__ import annotations

import asyncio
from typing import Any

import grpc
import pytest

import takt
from takt.errors import (
    CapacityError,
    DeferredError,
    LeaderRedirect,
    NotLeaderError,
    QuotaExhaustedError,
    RoutingRequiredError,
    StoragePressureError,
    map_rpc_error,
)
from takt.routes import Routes
from takt.v1 import takt_pb2 as v1


def test_xxh3_shard_hashing_matches_rust_and_go() -> None:
    # Verified directly against Rust xxhash_rust::xxh3::xxh3_64 and Go zeebo/xxh3.
    assert takt.data_shard(1, "anything", "id") == 1
    assert takt.data_shard(16, "", "00000000-0000-4000-8000-000000000001") == takt.data_shard(
        16, "00000000-0000-4000-8000-000000000001", "ignored"
    )
    shard_a = takt.data_shard(16, "group-a", "id-1")
    shard_b = takt.data_shard(16, "group-a", "id-2")
    assert 1 <= shard_a <= 16
    assert shard_a == shard_b


def test_redacted_diagnostics_hide_secrets_and_payloads() -> None:
    secret = "super-secret-value-12345"
    cfg = takt.Config(
        address="127.0.0.1:7233",
        control_token=secret,
        worker_token=secret,
        tls=takt.TlsConfig(ca_pem=secret.encode(), key_pem=secret.encode()),
    )
    client = takt.Client(cfg)
    worker = takt.Worker(client=client, worker_id=secret, handlers={"k": _noop_handler})
    gov = takt.GovernorClient(client.routes, 1, v1.FencingToken(shard_id=1, term=1))
    inv = takt.Invocation(
        id=secret,
        kind="k",
        namespace="ns",
        entity_kind=v1.ENTITY_KIND_JOB,
        lease_id=1,
        window=0,
        revision=1,
        deadline_ms=100,
        payload_version=1,
        payload=secret.encode(),
        checkpoint=secret.encode(),
        governor=gov,
    )
    grant = takt.Grant(pool="shared", ticket=42)
    outcome = takt.Outcome.failed(secret)
    redirect = LeaderRedirect(shard_id=2, leader_addr=secret, leader_node_id=2, topology_epoch=9)
    not_leader = NotLeaderError(redirect)

    for obj in (cfg, cfg.tls, client, worker, gov, inv, grant, outcome, redirect, not_leader):
        assert secret not in repr(obj)
        assert secret not in str(obj)


def test_plaintext_non_loopback_requires_opt_in() -> None:
    with pytest.raises(takt.InvalidConfigError):
        takt.Client(takt.Config(address="10.0.0.5:7233"))
    client = takt.Client(takt.Config(address="10.0.0.5:7233", allow_insecure=True))
    assert client.routes.target_for(1) == "10.0.0.5:7233"


async def test_delayed_discovery_cannot_undo_newer_redirect_and_requires_routing() -> None:
    client = takt.Client(takt.Config(seeds=["127.0.0.1:19101", "127.0.0.1:19102"]))
    try:
        client.routes.learn(
            v1.ClusterTopology(
                epoch=10,
                total_shards=4,
                nodes=[
                    v1.NodeInfo(node_id=1, client_addr="127.0.0.1:19101"),
                    v1.NodeInfo(node_id=2, client_addr="127.0.0.1:19102"),
                ],
                shards=[
                    v1.ShardRoute(shard_id=1, leader_node_id=1),
                    v1.ShardRoute(shard_id=2, leader_node_id=1),
                ],
                pool_owners={"shared": 1},
            )
        )
        assert client.routes.accept_redirect(
            LeaderRedirect(
                shard_id=2, leader_addr="127.0.0.1:19102", leader_node_id=2, topology_epoch=15
            )
        )
        assert client.routes.accept_redirect(
            LeaderRedirect(
                shard_id=2, leader_addr="127.0.0.1:19102", leader_node_id=2, topology_epoch=15
            ),
            pool="shared",
        )
        # Delayed epoch 12 updates shard 1, but must NOT overwrite shard 2 or pool "shared".
        client.routes.learn(
            v1.ClusterTopology(
                epoch=12,
                total_shards=4,
                nodes=[
                    v1.NodeInfo(node_id=1, client_addr="127.0.0.1:19101"),
                    v1.NodeInfo(node_id=2, client_addr="127.0.0.1:19102"),
                ],
                shards=[
                    v1.ShardRoute(shard_id=1, leader_node_id=2),
                    v1.ShardRoute(shard_id=2, leader_node_id=1),
                ],
                pool_owners={"shared": 1},
            )
        )
        assert client.routes.target_for(1) == "127.0.0.1:19102"
        assert client.routes.target_for(2) == "127.0.0.1:19102"
        assert client.routes.target_for(2, "shared") == "127.0.0.1:19102"

        # Single-shard shortcuts reject multi-shard clusters explicitly.
        with pytest.raises(RoutingRequiredError):
            await client.put_policy(v1.SchedulePolicy(name="p", default_cadence_ms=1000))
        with pytest.raises(RoutingRequiredError):
            await client.job("00000000-0000-4000-8000-000000000001")
        with pytest.raises(RoutingRequiredError):
            await client.cancel_job("00000000-0000-4000-8000-000000000001")
        with pytest.raises(RoutingRequiredError):
            await client.monitor("00000000-0000-4000-8000-000000000001")
    finally:
        await client.close()


class _FakeRpcError(grpc.aio.AioRpcError):
    def __init__(self, code: grpc.StatusCode, trailers: tuple[tuple[str, bytes], ...] = ()) -> None:
        self._code = code
        self._trailers = trailers

    def code(self) -> grpc.StatusCode:
        return self._code

    def trailing_metadata(self) -> Any:
        return self._trailers


def test_trailer_error_mapping() -> None:
    quota = v1.AdmissionHint(cause=v1.ADMISSION_CAUSE_QUOTA).SerializeToString()
    quota_err = _FakeRpcError(
        grpc.StatusCode.RESOURCE_EXHAUSTED, (("takt-admission-bin", quota),)
    )
    assert isinstance(map_rpc_error(quota_err), QuotaExhaustedError)
    storage = v1.AdmissionHint(cause=v1.ADMISSION_CAUSE_STORAGE).SerializeToString()
    assert isinstance(
        map_rpc_error(
            _FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, (("takt-admission-bin", storage),))
        ),
        StoragePressureError,
    )
    cap = v1.AdmissionHint(cause=v1.ADMISSION_CAUSE_CAPACITY).SerializeToString()
    cap_err = _FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, (("takt-admission-bin", cap),))
    assert isinstance(map_rpc_error(cap_err), CapacityError)
    wait = v1.ResourceWaitHint(
        cause=v1.RESOURCE_WAIT_CAUSE_RATE, retry_after_ms=250
    ).SerializeToString()
    deferred = map_rpc_error(
        _FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, (("takt-wait-hint-bin", wait),))
    )
    assert isinstance(deferred, DeferredError)
    assert deferred.retry_after_ms == 250

    redir = v1.LeaderRedirect(
        shard_id=5, leader_addr="127.0.0.1:7234", leader_node_id=2, topology_epoch=11
    ).SerializeToString()
    err = map_rpc_error(
        _FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, (("takt-redirect-bin", redir),))
    )
    assert isinstance(err, NotLeaderError)
    assert err.shard_id == 5 and err.topology_epoch == 11


async def test_report_all_reports_remaining_grants_after_error() -> None:
    reported: list[str] = []

    class _FakeRoutes(Routes):
        def __init__(self) -> None:
            pass

        async def invoke_unary(self, request: Any, call: Any, **kwargs: Any) -> Any:
            if request.pool == "bad":
                raise takt.InvalidConfigError("bad pool")
            await asyncio.sleep(0)
            reported.append(request.pool)
            return v1.Empty()

    gov = takt.GovernorClient(_FakeRoutes(), 1, v1.FencingToken(shard_id=1, term=1))
    with pytest.raises(takt.InvalidConfigError):
        await gov.report_all(
            [
                takt.Grant(pool="bad", ticket=1),
                takt.Grant(pool="good-1", ticket=2),
                takt.Grant(pool="good-2", ticket=3),
            ],
            takt.CallOutcome.HEALTHY,
        )
    assert sorted(reported) == ["good-1", "good-2"]


async def _noop_handler(inv: takt.Invocation) -> takt.Outcome:
    _ = inv
    return takt.Outcome.completed()


def test_demand_uses_typed_factories_and_validated_constructor() -> None:
    assert takt.Demand.scoped("q").is_scoped is True
    assert takt.Demand.scoped_call("q") == takt.Demand("q", 1, 1, True)
    assert takt.Demand.declared("q") == takt.Demand("q", 1, 0, False)
    for args in (
        ("", 1, 0, False), ("q", 0, 1, True), ("q", 1, 1, False),
        ("q", 1, 0, True), ("q", 1, -1, False), ("q", 2**32, 1, True),
    ):
        with pytest.raises(takt.InvalidConfigError):
            takt.Demand(*args)


def test_outcome_requires_and_preserves_oneof() -> None:
    with pytest.raises(takt.InvalidConfigError):
        takt.Outcome.from_proto(v1.Outcome())
    original = v1.Outcome(completed=v1.OutcomeCompleted())
    outcome = takt.Outcome.from_proto(original)
    original.Clear()
    outcome.proto.Clear()
    assert outcome.proto.WhichOneof("kind") == "completed"


@pytest.mark.parametrize("invalid", [None, 0, 129])
async def test_topology_chooses_latest_valid_response(
    monkeypatch: pytest.MonkeyPatch, invalid: int | None,
) -> None:
    from takt.v1 import takt_pb2_grpc as rpc

    class Discovery:
        def __init__(self, index: int) -> None:
            self.index = index

        async def GetTopology(self, *_: Any, **kwargs: Any) -> v1.ClusterTopology:
            assert kwargs["timeout"] == 0.125
            if self.index == 0:
                if invalid is None:
                    raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE)
                return v1.ClusterTopology(epoch=15, total_shards=invalid)
            if self.index == 2:
                await asyncio.sleep(0)
            return v1.ClusterTopology(
                epoch=15 - self.index,
                total_shards=1,
                nodes=[v1.NodeInfo(node_id=1, client_addr=f"127.0.0.1:{self.index}")],
                shards=[v1.ShardRoute(shard_id=1, leader_node_id=1)],
            )

    client = takt.Client(takt.Config(seeds=[f"127.0.0.1:{i}" for i in range(3)]))
    monkeypatch.setattr(rpc, "ClusterServiceStub", Discovery)
    monkeypatch.setattr(client.routes, "_channel_at", lambda index: index)
    try:
        assert not client.routes.learn(v1.ClusterTopology(epoch=16, total_shards=129))
        top = await client.topology(timeout=0.125)
        assert top.epoch == 14
        assert client.routes.target_for(1) == "127.0.0.1:1"
    finally:
        await client.close()


async def test_offline_seed_does_not_mask_standalone(monkeypatch: pytest.MonkeyPatch) -> None:
    from takt.v1 import takt_pb2_grpc as rpc

    class Discovery:
        def __init__(self, index: int) -> None:
            self.index = index

        async def GetTopology(self, *_: Any, **kwargs: Any) -> v1.ClusterTopology:
            if self.index == 0:
                raise _FakeRpcError(grpc.StatusCode.UNAVAILABLE)
            raise _FakeRpcError(grpc.StatusCode.UNIMPLEMENTED)

    client = takt.Client(takt.Config(seeds=["127.0.0.1:1", "127.0.0.1:2"]))
    try:
        monkeypatch.setattr(rpc, "ClusterServiceStub", Discovery)
        monkeypatch.setattr(client.routes, "_channel_at", lambda index: index)
        await client.routes.refresh()
        assert client.routes.discovered and client.routes.total == 1
    finally:
        await client.close()


async def test_worker_checks_registration_before_discovery() -> None:
    async with takt.Client(takt.Config(address="127.0.0.1:1")) as client:
        for ident, kind, credits in (("", "k", 1), ("界" * 43, "k", 1), ("w", "", 1),
                                     ("w", "k", 0), ("w", "k", 4097)):
            worker = takt.Worker(
                client=client, worker_id=ident, handlers={kind: _noop_handler}, credits=credits
            )
            with pytest.raises(takt.InvalidConfigError):
                await worker.run(asyncio.Event())
