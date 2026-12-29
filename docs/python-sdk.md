# Python SDK

The [async Python SDK](../sdks/python) is distributed as `takt-sdk` and imported
as `takt`. It requires Python 3.10+. Start with the [runnable quickstart](../sdks/python/examples/quickstart.py)
against an unconfigured standalone daemon. It checks the final job phase,
fails on timeout and awaits worker shutdown.

## Routing and credentials

- Use `Config(address="127.0.0.1:7233")` for standalone or `Config(seeds=[...])`
  for HA and Multi-Raft. List all eligible leaders. The client only sends
  credentials to explicitly configured addresses. For non-loopback endpoints
  supply `TlsConfig(ca_pem=..., cert_pem=..., key_pem=...)`. Plaintext outside
  loopback requires explicit `allow_insecure=True`.
- One topology watch serves all shard sessions. A fresh route to another
  leader interrupts an in-progress registration or an established stream.
  `await client.topology()` queries seeds concurrently and selects the highest
  epoch that responds within the discovery deadline.
- Data placement uses `XXH3_64(UTF8(shard_key or entity_id)) % total_shards + 1`.
  Pass the original key to `job_with_key`, `cancel_job_with_key`, `monitor_with_key`,
  `ack_failure` and `ack_terminal`. The single-shard helpers `put_policy`, `job`,
  `cancel_job` and `monitor` raise `RoutingRequiredError` on a known multi-shard
  deployment.
- Use the generated `v1.RETENTION_HOLD_RECLAIMABLE` and related constants
  for typed `v1.JobSpec` constructors. Diagnostic representations of SDK
  wrappers redact credentials, payloads and checkpoints. Raw protobuf
  messages and user exceptions can contain caller data. Keep them out of logs.

## Worker lifetime

Choose a unique worker ID of 1–128 UTF-8 bytes. Each shard grants credits
independently. A worker configured with four credits on sixteen shards can
run 64 handlers. Handlers should yield to the event loop and propagate
`asyncio.CancelledError` after releasing application resources.

Set the stop event and await the worker before closing its client.
Setup is interruptible during discovery, connection and registration.
After registration, the worker sends Drain and awaits outstanding completions
and acknowledgements. A Cancel targets only the handler for that lease.
The session owns the completion even when the handler is cancelled before
starting or while the writer is blocked.

During normal service and drain, three negotiated heartbeat intervals
without a received frame or with a blocked write interrupt the stream.
A responsive session can finish a longer handler. An unexpected disconnect
during service in HA mode triggers reconnection. A failed drain raises
`SessionError`. Reconcile unacknowledged work by idempotency key before
repeating external effects. Cancelling the worker task directly aborts
the session and awaits its child tasks.

## Governed calls

For a configured acquire-on-charge pool named `shared`, an async handler can
use the following pattern. Declared demands charge tokens against a slot
reserved at dispatch. Scoped demands obtain their own units for one call.

```python
import takt


async def handle(inv: takt.Invocation) -> takt.Outcome:
    grants = await inv.governor.acquire_batch([takt.Demand.scoped("shared", 1)])
    # Perform the governed operation here and classify its result.
    await inv.governor.report_all(grants, takt.CallOutcome.HEALTHY)
    return takt.Outcome.completed()
```

In 0.1.1 the boolean field is `demand.is_scoped`. Prefer `Demand.scoped(...)`
or `Demand.declared(...)` to direct construction. Invalid units or token
counts raise `InvalidConfigError`. An empty `Outcome` is also rejected.
`Outcome.proto` returns an independent protobuf copy.

## Development

Run `make generate-python` after schema changes and `make python-check`
with a built daemon. The [release check](../sdks/python/check-release.sh)
uses the actual wheel at both dependency bounds and verifies a typed
external caller against the daemon. See the [Python README](../sdks/python/README.md)
for version selection.
