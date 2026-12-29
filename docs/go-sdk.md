# Go SDK

Use the [Go module](../sdks/go/go.mod) with Go 1.25 or newer. For local development point a separate consumer module at the checkout via a Go workspace. The example below runs against the three-voter [loopback demo](quickstart.md) and its shared pool.

```go
package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "time"

    takt "github.com/shitamachi/takt/sdks/go"
    v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

func refresh(ctx context.Context, in takt.Invocation) (takt.Outcome, error) {
    grants, err := in.Governor.AcquireBatch(ctx, []takt.Demand{takt.Scoped("shared", 1)})
    if err != nil {
        return takt.Retryable(nil), err
    }
    // Pass ctx into the bounded operation and report its outcome.
    if err := in.Governor.ReportAll(ctx, grants, takt.CallHealthy); err != nil {
        return takt.Retryable(nil), err
    }
    return takt.Completed(), nil
}

func run() error {
    c, err := takt.NewClient(takt.Config{
        Seeds: []string{"127.0.0.1:17231", "127.0.0.1:17232", "127.0.0.1:17233"},
        ControlToken: os.Getenv("TAKT_CONTROL_TOKEN"),
        WorkerToken: os.Getenv("TAKT_WORKER_TOKEN"),
    })
    if err != nil { return err }
    defer c.Close()
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
    defer stop()
    submit, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()
    _, err = c.Submit(submit, takt.Job{JobSpec: &v1.JobSpec{
        Id: "00000000-0000-4000-8000-000000000001",
        ShardKey: "group-a", Namespace: "demo", IdempotencyKey: "refresh-once",
        Work: &v1.WorkPayload{Kind: "refresh"},
        Execution: &v1.ExecutionSpec{TimeoutMs: 5000, MaxFailures: 2,
            Backoff: &v1.ExecutionSpec_Fixed{Fixed: &v1.FixedBackoff{}}},
        RetentionHold: takt.Reclaimable,
    }})
    if err != nil { return err }
    w := takt.Worker{Client: c, ID: "runner-1", Credits: 4,
        Handlers: map[string]takt.Handler{"refresh": refresh}}
    return w.Run(ctx)
}

func main() {
    if err := run(); err != nil { log.Print("worker stopped") }
}
```

## Operating rules

- Use `Config.Address` for standalone. For HA supply every advertised client address in `Seeds`. The list is also the credential allow-list. Configure `Config.TLS` with trusted roots and a client identity outside loopback. Keep control and worker credentials separate in production.
- Preserve the same canonical ID, namespace, idempotency key and shard key across retries. Use `PutOn`, `JobWithKey`, `CancelWithKey`, `MonitorWithKey`, `AckFailure` and `AckTerminal` on Multi-Raft clusters; single-shard shortcuts (`Put`, `Job`, `Cancel`, `Monitor`) return `ErrRoutingRequired` when multiple shards are discovered. Use a revision check for updates and reconcile ambiguous writes with a linearizable read.
- `Topology(ctx)` queries all seeds concurrently and updates the cache with the highest valid epoch received within 300 ms or the caller's deadline, whichever comes first. `Cluster(shard)` gives you a raw client pinned to the selected endpoint.
- Choose a unique worker ID of 1–128 bytes. **Credits apply per shard stream.** With 16 data shards and `Credits: 4`, the worker can receive 64 concurrent invocations across its sessions. Size downstream resources accordingly and make handlers safe for concurrent use.
- `Worker.Run` shares one `WatchTopology` stream across shard sessions. A leader move interrupts the affected sessions even if the previous leader still responds. Stream loss cancels the affected handler contexts. Optionally set `Worker.OnHandlerError` to classify failures without logging payloads.
- Cancelling the parent context interrupts registration immediately. Registered sessions send Drain and wait for in-flight completion acknowledgements. During operation and drain, three heartbeat intervals without an inbound frame or with a blocked send interrupt a session. A responsive handler may run longer. Reconcile unacknowledged work before retrying and never reuse grants after cancellation.
- Use `TryAcquire` for an immediate decision. `AcquireBatch` waits subject to the context. Give pools used together the same affinity group. `ReportAll` reports all grants concurrently without stranding remaining grants on partial errors. To relinquish an execution reservation early use `Release`. Keep handlers idempotent across redelivery. Never record invocation data in errors or labels.

The [conformance tests](../sdks/go/conformance_test.go) show monitor policy updates, receipt queries and cancellation. Run `go vet ./...` and `go test -race -count=1 ./...` from `sdks/go`.
