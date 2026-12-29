"""Consistent XXH3-64 shard hashing matching Rust and Go SDKs byte-for-byte."""

from __future__ import annotations

from typing import Any

import xxhash

from takt.v1 import takt_pb2 as v1


def data_shard(total: int, shard_key: str, entity_id: str) -> int:
    """Compute the 1-based data shard index: `XXH3_64(UTF8(shard_key or entity_id)) % total + 1`."""
    effective = shard_key if shard_key else entity_id
    count = max(1, total)
    digest = xxhash.xxh3_64_intdigest(effective.encode("utf-8"))
    return (digest % count) + 1


def target_shard(total: int, request: Any) -> int:
    """Select the target data shard for a typed Takt RPC request."""
    if isinstance(request, v1.SubmitJobRequest):
        return data_shard(total, request.spec.shard_key, request.spec.id)
    if isinstance(request, v1.UpsertMonitorRequest):
        return data_shard(total, request.spec.shard_key, request.spec.id)
    if isinstance(request, v1.GetRequestInput):
        return data_shard(total, request.shard_key, request.job_id)
    if isinstance(request, v1.GetFailedExclusiveRequest):
        if request.shard_key:
            return data_shard(total, request.shard_key, "")
        return max(1, request.shard_id)
    if hasattr(request, "shard_key") and hasattr(request, "id"):
        return data_shard(total, request.shard_key, request.id)
    if hasattr(request, "shard_id"):
        return max(1, int(request.shard_id))
    if hasattr(request, "fencing_token") and request.HasField("fencing_token"):
        return max(1, int(request.fencing_token.shard_id))
    return 1


def pool_name(request: Any) -> str:
    """Extract the routing pool name from a Governor RPC request."""
    if isinstance(request, v1.AcquireBatchRequest):
        return request.demands[0].pool if request.demands else ""
    if isinstance(request, (v1.ReportCallRequest, v1.ReleaseResourceRequest)):
        return str(request.pool)
    return ""
