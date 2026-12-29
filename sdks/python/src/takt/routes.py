"""Async topology cache, seed allow-list, and routed unary RPC retry engine."""

from __future__ import annotations

import asyncio
import ipaddress
import math
import random
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from dataclasses import dataclass
from typing import Any, TypeVar, cast

import grpc

from takt._async import within
from takt.errors import (
    ConnectionError,
    InvalidConfigError,
    LeaderRedirect,
    NotLeaderError,
    RoutingRequiredError,
    RpcError,
    TaktError,
    map_rpc_error,
)
from takt.sharding import pool_name, target_shard
from takt.v1 import takt_pb2 as v1
from takt.v1 import takt_pb2_grpc as rpc

T = TypeVar("T")

MAX_SEND_BYTES = 512 * 1024
MAX_RECV_BYTES = 8 * 1024 * 1024
MAX_WORKER_FRAME_BYTES = 512 * 1024
_AUTH_FAILURES = (
    grpc.StatusCode.PERMISSION_DENIED,
    grpc.StatusCode.UNAUTHENTICATED,
)


def _deadline(timeout: float | None) -> float | None:
    if timeout is None:
        return None
    if not math.isfinite(timeout):
        raise InvalidConfigError("timeout must be finite")
    if timeout <= 0:
        raise RpcError(grpc.StatusCode.DEADLINE_EXCEEDED)
    return asyncio.get_running_loop().time() + timeout


def _remaining(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    left = deadline - asyncio.get_running_loop().time()
    if left <= 0:
        raise RpcError(grpc.StatusCode.DEADLINE_EXCEEDED)
    return left


async def _bounded_rpc(work: Awaitable[T], timeout: float | None) -> T:
    try:
        return await within(work, timeout)
    except asyncio.TimeoutError:
        raise RpcError(grpc.StatusCode.DEADLINE_EXCEEDED) from None


async def _until_stopped(work: Coroutine[Any, Any, None], stop: asyncio.Event) -> None:
    """Keep the losing task owned until cancellation is complete."""
    task = asyncio.create_task(work)
    stopped = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait({task, stopped}, return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            task.result()
    finally:
        stopped.cancel()
        task.cancel()
        await asyncio.gather(stopped, task, return_exceptions=True)


@dataclass(frozen=True)
class TlsConfig:
    """TLS / mTLS PEM credentials for connecting to remote Takt nodes."""

    ca_pem: bytes
    cert_pem: bytes | None = None
    key_pem: bytes | None = None

    def __repr__(self) -> str:
        return "takt.TlsConfig([redacted])"

    __str__ = __repr__


def _normalize_target(addr: str) -> str:
    target = addr.strip()
    if target.startswith("http://"):
        target = target[len("http://") :]
    elif target.startswith("https://"):
        target = target[len("https://") :]
    return target.rstrip("/")


def _is_loopback_host(target: str) -> bool:
    if target.startswith("["):
        end = target.find("]")
        if end < 0:
            return False
        host = target[1:end]
    else:
        host, sep, _ = target.rpartition(":")
        if not sep:
            return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _make_channel(target: str, tls: TlsConfig | None, allow_insecure: bool) -> grpc.aio.Channel:
    options = [
        ("grpc.max_receive_message_length", MAX_RECV_BYTES),
        ("grpc.max_send_message_length", MAX_SEND_BYTES),
    ]
    if tls is not None:
        creds = grpc.ssl_channel_credentials(
            root_certificates=tls.ca_pem,
            private_key=tls.key_pem,
            certificate_chain=tls.cert_pem,
        )
        return grpc.aio.secure_channel(target, creds, options=options)
    if not allow_insecure and not _is_loopback_host(target):
        raise InvalidConfigError("plaintext gRPC outside loopback requires allow_insecure=True")
    return grpc.aio.insecure_channel(target, options=options)


@dataclass(frozen=True)
class _Destination:
    seed_index: int
    epoch: int


class Routes:
    """Shared topology table and seed allow-list for a Takt Client and its Workers."""

    def __init__(
        self,
        *,
        seeds: Sequence[str],
        control_token: str | None,
        worker_token: str | None,
        tls: TlsConfig | None,
        allow_insecure: bool,
        ha: bool,
    ) -> None:
        if not seeds:
            raise InvalidConfigError("at least one endpoint address is required")
        self.ha = ha
        self._control_token = control_token
        self._worker_token = worker_token
        self._tls = tls
        self._allow_insecure = allow_insecure
        self._targets: list[str] = []
        for raw in seeds:
            target = _normalize_target(raw)
            if not target:
                raise InvalidConfigError("empty endpoint address")
            if tls is None and not allow_insecure and not _is_loopback_host(target):
                raise InvalidConfigError(
                    "plaintext gRPC outside loopback requires allow_insecure=True"
                )
            self._targets.append(target)
        self._channels: list[grpc.aio.Channel | None] = [None] * len(self._targets)

        self._closed = False
        self._epoch: int = 0
        self._total: int = 0 if ha else 1
        self._shards: dict[int, _Destination] = {}
        self._pools: dict[str, _Destination] = {}
        self._changed: asyncio.Event | None = None

    def _channel_at(self, idx: int) -> grpc.aio.Channel:
        if self._closed:
            raise ConnectionError("client is closed")
        ch = self._channels[idx]
        if ch is None:
            ch = _make_channel(self._targets[idx], self._tls, self._allow_insecure)
            self._channels[idx] = ch
        return ch

    async def close(self) -> None:
        """Close all underlying gRPC channels."""
        self._closed = True
        open_channels = [ch for ch in self._channels if ch is not None]
        self._channels = [None] * len(self._targets)
        if open_channels:
            await asyncio.gather(*(ch.close() for ch in open_channels), return_exceptions=True)

    def control_metadata(self) -> tuple[tuple[str, str], ...]:
        if self._control_token:
            return (("authorization", f"Bearer {self._control_token}"),)
        return ()

    def worker_metadata(self) -> tuple[tuple[str, str], ...]:
        if self._worker_token:
            return (("authorization", f"Bearer {self._worker_token}"),)
        return ()

    def cluster_metadata(self) -> tuple[tuple[str, str], ...]:
        token = self._control_token or self._worker_token
        if token:
            return (("authorization", f"Bearer {token}"),)
        return ()

    @property
    def total(self) -> int:
        return max(1, self._total)

    @property
    def discovered(self) -> bool:
        return self._total > 0

    def _notify(self) -> None:
        if self._changed is not None:
            self._changed.set()
            self._changed = asyncio.Event()

    def change_event(self) -> asyncio.Event:
        if self._changed is None:
            self._changed = asyncio.Event()
        return self._changed

    def _find_seed(self, addr: str) -> int | None:
        normalized = _normalize_target(addr)
        for idx, target in enumerate(self._targets):
            if target == normalized:
                return idx
        return None

    def selected_index(self, shard: int, pool: str = "") -> int:
        if pool:
            dest = self._pools.get(pool)
            if dest is not None:
                return dest.seed_index
        dest = self._shards.get(shard)
        if dest is not None:
            return dest.seed_index
        return 0

    def channel_for(self, shard: int, pool: str = "") -> grpc.aio.Channel:
        return self._channel_at(self.selected_index(shard, pool))

    def target_for(self, shard: int, pool: str = "") -> str:
        return self._targets[self.selected_index(shard, pool)]

    def accept_redirect(self, hint: LeaderRedirect, pool: str = "") -> bool:
        """Apply a pre-execution redirect if its address is in the seed allow-list and fresh."""
        if hint.shard_id > 128:
            return False
        idx = self._find_seed(hint.leader_addr)
        if idx is None:
            return False
        if hint.topology_epoch < self._epoch:
            return False
        if pool:
            cur = self._pools.get(pool)
            if cur is not None and hint.topology_epoch < cur.epoch:
                return False
            self._pools[pool] = _Destination(seed_index=idx, epoch=hint.topology_epoch)
            return True
        cur = self._shards.get(hint.shard_id)
        if cur is not None and hint.topology_epoch < cur.epoch:
            return False
        prev = cur.seed_index if cur is not None else None
        self._shards[hint.shard_id] = _Destination(seed_index=idx, epoch=hint.topology_epoch)
        if prev != idx:
            self._notify()
        return True

    def learn(self, topology: v1.ClusterTopology) -> bool:
        """Merge a ClusterTopology response without rolling back newer per-shard/pool redirects."""
        epoch = topology.epoch
        if not 1 <= topology.total_shards <= 128 or epoch < self._epoch:
            return False
        nodes: dict[int, _Destination] = {}
        for node in topology.nodes:
            if node.node_id == 0:
                continue
            idx = self._find_seed(node.client_addr)
            if idx is not None:
                nodes[node.node_id] = _Destination(seed_index=idx, epoch=epoch)

        self._epoch = epoch
        self._total = topology.total_shards
        moved = False
        for route in topology.shards:
            dest = nodes.get(route.leader_node_id)
            if dest is None:
                continue
            cur = self._shards.get(route.shard_id)
            if cur is not None and cur.epoch > epoch:
                continue
            if cur is None or cur.seed_index != dest.seed_index:
                moved = True
            self._shards[route.shard_id] = dest

        for pool_key in list(self._pools):
            if pool_key not in topology.pool_owners and self._pools[pool_key].epoch <= epoch:
                del self._pools[pool_key]
        for pool_key, owner_id in topology.pool_owners.items():
            dest = nodes.get(owner_id)
            if dest is None:
                continue
            cur = self._pools.get(pool_key)
            if cur is not None and cur.epoch > epoch:
                continue
            self._pools[pool_key] = dest

        if moved:
            self._notify()
        return moved

    async def topology(
        self, timeout: float | None = None, *, worker: bool = False
    ) -> v1.ClusterTopology:
        """Return the freshest topology obtained within one discovery round."""

        metadata = self.worker_metadata() if worker else self.cluster_metadata()

        async def query(index: int) -> v1.ClusterTopology | grpc.aio.AioRpcError:
            stub = rpc.ClusterServiceStub(self._channel_at(index))  # type: ignore[no-untyped-call]
            try:
                return cast(
                    v1.ClusterTopology,
                    await stub.GetTopology(
                        v1.Empty(),
                        timeout=0.3 if timeout is None else timeout,
                        metadata=metadata,
                    ),
                )
            except grpc.aio.AioRpcError as err:
                return err

        responses = await asyncio.gather(*(query(i) for i in range(len(self._targets))))
        topologies = [
            r for r in responses if isinstance(r, v1.ClusterTopology) and 1 <= r.total_shards <= 128
        ]
        if topologies:
            best = max(topologies, key=lambda top: top.epoch)
            self.learn(best)
            return best
        failures = [(i, r) for i, r in enumerate(responses) if isinstance(r, grpc.aio.AioRpcError)]
        # Authentication errors cannot establish deployment mode. Only a
        # reachable server explicitly lacking discovery can pin standalone.
        for _, error in failures:
            if error.code() in _AUTH_FAILURES:
                raise map_rpc_error(error)
        for index, error in failures:
            if error.code() == grpc.StatusCode.UNIMPLEMENTED:
                if not self.discovered:
                    self._total = 1
                    self._shards[1] = _Destination(index, 0)
                    self._notify()
                raise map_rpc_error(error)
        if failures:
            raise map_rpc_error(failures[0][1])
        raise ConnectionError("cluster topology unavailable")

    async def refresh(self, *, worker: bool = False) -> None:
        """Warm the cache. Worker discovery cannot continue on invalid credentials."""
        try:
            await self.topology(worker=worker)
        except TaktError as error:
            if self._closed or (
                worker and isinstance(error, RpcError) and error.code in _AUTH_FAILURES
            ):
                raise

    async def refresh_until_stopped(self, stop: asyncio.Event) -> None:
        await _until_stopped(self.refresh(worker=True), stop)

    async def discover(self, stop: asyncio.Event) -> None:
        """Wait until HA topology shard count is discovered or stop is signalled."""
        attempt = 0
        while self.ha and not self.discovered and not stop.is_set():
            await self.refresh_until_stopped(stop)
            if self.discovered or stop.is_set():
                return
            await self.backoff(attempt, stop)
            attempt += 1

    async def require_single(self, timeout: float | None = None) -> float | None:
        """Return the remaining call budget after single-shard discovery."""
        if self._total == 0 and self.ha:
            deadline = _deadline(timeout)
            await _bounded_rpc(self.refresh(), timeout)
            timeout = _remaining(deadline)
        if self._total == 0:
            raise ConnectionError("cluster topology unavailable")
        if self._total > 1:
            raise RoutingRequiredError("explicit shard or routing key required")

        return timeout

    async def backoff(self, attempt: int, stop: asyncio.Event | None = None) -> bool:
        """Jittered exponential backoff matching Rust and Go SDKs. Returns False if stopped."""
        base_ms = 10 << min(attempt, 3)
        delay = (base_ms + random.uniform(0.0, float(base_ms))) / 1000.0
        if stop is None:
            await asyncio.sleep(delay)
            return True
        try:
            await within(stop.wait(), delay)
            return False
        except asyncio.TimeoutError:
            return True

    async def watch_shared(self, stop: asyncio.Event) -> None:
        """Maintain a single WatchTopology stream across all worker shard sessions."""
        if not self.ha:
            return
        seed_idx = self.selected_index(1)
        attempt = 0
        while not stop.is_set():
            ch = self._channel_at(seed_idx % len(self._targets))
            stub = rpc.ClusterServiceStub(ch)  # type: ignore[no-untyped-call]
            stream = stub.WatchTopology(
                v1.WatchTopologyRequest(),
                metadata=self.worker_metadata(),
            )

            async def receive(stream: grpc.aio.UnaryStreamCall[Any, Any]) -> None:
                nonlocal attempt
                while True:
                    top = await stream.read()
                    if top is grpc.aio.EOF:
                        return
                    attempt = 0
                    self.learn(top)

            try:
                await _until_stopped(receive(stream), stop)
            except grpc.aio.AioRpcError as err:
                if err.code() in (
                    grpc.StatusCode.UNIMPLEMENTED,
                    grpc.StatusCode.UNAUTHENTICATED,
                    grpc.StatusCode.PERMISSION_DENIED,
                ):
                    return
            finally:
                stream.cancel()
            seed_idx += 1
            if not await self.backoff(attempt, stop):
                return
            attempt += 1

    async def invoke_unary(
        self,
        request: object,
        call: Callable[[grpc.aio.Channel, tuple[tuple[str, str], ...], float | None], Awaitable[T]],
        *,
        safe: bool,
        timeout: float | None,
        is_submit: bool = False,
        metadata_kind: str = "control",
    ) -> T:
        """Route a unary RPC to its shard/pool owner with redirect and safe retry handling."""
        deadline = _deadline(timeout)
        pool = pool_name(request)
        if metadata_kind == "worker":
            md = self.worker_metadata()
        elif metadata_kind == "cluster":
            md = self.cluster_metadata()
        else:
            md = self.control_metadata()

        async def attempts() -> T:
            for attempt in range(33):
                shard = target_shard(self.total, request)
                ch = self.channel_for(shard, pool)
                try:
                    return await call(ch, md, _remaining(deadline))
                except grpc.aio.AioRpcError as raw_err:
                    mapped = map_rpc_error(raw_err, is_submit=is_submit)
                    if not self.ha or attempt >= 32:
                        raise mapped from None
                    if isinstance(mapped, NotLeaderError):
                        if (
                            mapped.shard_id == shard
                            and self.accept_redirect(mapped.redirect, pool)
                            and attempt == 0
                        ):
                            continue
                    elif not safe or raw_err.code() != grpc.StatusCode.UNAVAILABLE:
                        # A transport failure may follow a committed mutation.
                        raise mapped from None
                await self.backoff(attempt)
                await self.refresh(worker=metadata_kind == "worker")
            raise ConnectionError("retry limit exceeded")

        return await _bounded_rpc(attempts(), timeout)
