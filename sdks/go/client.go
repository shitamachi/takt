package takt

import (
	"context"
	"crypto/tls"
	"net"
	"strings"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Config configures a standalone or topology-aware Takt gRPC client.
type Config struct {
	// Seeds lists all advertised client endpoints for HA or Multi-Raft clusters.
	// Seeds also defines the credential and redirect allow-list.
	Seeds []string
	// Address is used for single-node standalone deployments when Seeds is empty.
	Address string
	// ControlToken authenticates control and cluster administration RPCs.
	ControlToken string
	// WorkerToken authenticates worker sessions, their topology discovery and GovernorService.
	WorkerToken string
	// TLS enables mTLS/TLS transport; required outside loopback unless AllowInsecure is true.
	TLS *tls.Config
	// AllowInsecure permits plaintext gRPC to non-loopback hosts.
	AllowInsecure bool
}

// Client is a safe-for-concurrent-use Takt control, cluster, and governor RPC client.
type Client struct {
	v1.ControlServiceClient
	conn   *grpc.ClientConn
	routes *routes
}

const workerFrameLimit = 512 << 10

// A shared client may have two independently rotating credentials. Mark only
// the worker's read-only discovery RPCs, never an administrative request.
type workerDiscoveryKey struct{}

func (c Config) token(ctx context.Context, method string) string {
	switch method {
	case v1.ClusterService_GetTopology_FullMethodName, v1.ClusterService_WatchTopology_FullMethodName:
		if ctx.Value(workerDiscoveryKey{}) != nil || c.ControlToken == "" {
			return c.WorkerToken
		}
	}
	if strings.HasPrefix(method, "/takt.v1.WorkerService/") || strings.HasPrefix(method, "/takt.v1.GovernorService/") {
		return c.WorkerToken
	}
	return c.ControlToken
}

func dial(c Config) (*grpc.ClientConn, error) {
	var cred credentials.TransportCredentials
	if c.TLS != nil {
		cred = credentials.NewTLS(c.TLS)
	} else {
		host, _, err := net.SplitHostPort(c.Address)
		if err != nil || (!c.AllowInsecure && host != "localhost" && !net.ParseIP(host).IsLoopback()) {
			return nil, ErrInvalid
		}
		cred = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(c.Address,
		grpc.WithTransportCredentials(cred),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20), grpc.MaxCallSendMsgSize(workerFrameLimit)),
		grpc.WithChainUnaryInterceptor(intercept, func(ctx context.Context, m string, req, resp any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, o ...grpc.CallOption) error {
			return invoke(authorize(ctx, c.token(ctx, m)), m, req, resp, cc, o...)
		}),
		grpc.WithStreamInterceptor(func(ctx context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, m string, f grpc.Streamer, o ...grpc.CallOption) (grpc.ClientStream, error) {
			return f(authorize(ctx, c.token(ctx, m)), d, cc, m, append(o, grpc.MaxCallRecvMsgSize(workerFrameLimit))...)
		}),
	)
	if err != nil {
		return nil, ErrInvalid
	}
	return conn, nil
}

func authorize(ctx context.Context, t string) context.Context {
	if t == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+t)
}

// Close closes all underlying seed gRPC connections.
func (c *Client) Close() error { return c.routes.close() }

// Pools returns a routed GovernorServiceClient for inspecting pool policies and usage.
func (c *Client) Pools() v1.GovernorServiceClient {
	return v1.NewGovernorServiceClient(c.routes)
}

// Cluster returns a raw client pinned to the current endpoint for shard.
// Use Topology to query all seeds during a leadership change.
func (c *Client) Cluster(shard uint32) v1.ClusterServiceClient {
	return v1.NewClusterServiceClient(c.routes.connection(shard, ""))
}

// Topology queries all configured seeds concurrently and returns the newest
// response within the discovery timeout or ctx deadline, whichever comes first.
func (c *Client) Topology(ctx context.Context) (*v1.ClusterTopology, error) {
	return c.routes.refresh(ctx)
}

// Submit submits an idempotent job specification using its embedded shard key.
func (c *Client) Submit(ctx context.Context, j Job) (*v1.MutationReceipt, error) {
	return c.SubmitJob(ctx, &v1.SubmitJobRequest{Spec: j.JobSpec})
}

// Upsert creates or updates a monitor definition with compare-and-set revision checks.
func (c *Client) Upsert(ctx context.Context, m Monitor, revision uint64, mode v1.UpdateMode) (*v1.MutationReceipt, error) {
	return c.UpsertMonitor(ctx, &v1.UpsertMonitorRequest{Spec: m.MonitorSpec, ExpectedRevision: revision, UpdateMode: mode})
}

// Put installs a schedule policy in a single-shard deployment.
// Returns ErrRoutingRequired on a multi-shard cluster; use PutOn instead.
func (c *Client) Put(ctx context.Context, p Policy) (*v1.MutationReceipt, error) {
	if err := c.routes.requireSingle(ctx); err != nil {
		return nil, err
	}
	return c.PutOn(ctx, 1, p)
}

// PutOn installs a schedule policy on a specific data shard (1..N).
func (c *Client) PutOn(ctx context.Context, shardID uint32, p Policy) (*v1.MutationReceipt, error) {
	if shardID == 0 {
		return nil, ErrInvalid
	}
	return c.PutPolicy(ctx, &v1.PutPolicyRequest{ShardId: shardID, Policy: p.SchedulePolicy})
}

// Job fetches a linearizable job view in a single-shard deployment.
// Returns ErrRoutingRequired on a multi-shard cluster; use JobWithKey instead.
func (c *Client) Job(ctx context.Context, id string) (*v1.JobView, error) {
	if err := c.routes.requireSingle(ctx); err != nil {
		return nil, err
	}
	return c.JobWithKey(ctx, id, "")
}

// JobWithKey fetches a linearizable job view using the original submission shard key.
func (c *Client) JobWithKey(ctx context.Context, id, shardKey string) (*v1.JobView, error) {
	return c.GetJob(ctx, &v1.GetJobRequest{
		Id:          id,
		ShardKey:    shardKey,
		Consistency: v1.Consistency_CONSISTENCY_LINEARIZABLE,
	})
}

// Cancel requests cancellation of a job in a single-shard deployment.
// Returns ErrRoutingRequired on a multi-shard cluster; use CancelWithKey instead.
func (c *Client) Cancel(ctx context.Context, id string) error {
	if err := c.routes.requireSingle(ctx); err != nil {
		return err
	}
	return c.CancelWithKey(ctx, id, "")
}

// CancelWithKey requests cancellation of a job using its original submission shard key.
func (c *Client) CancelWithKey(ctx context.Context, id, shardKey string) error {
	_, err := c.CancelJob(ctx, &v1.CancelJobRequest{Id: id, ShardKey: shardKey})
	return err
}

// Monitor fetches a linearizable monitor detail in a single-shard deployment.
// Returns ErrRoutingRequired on a multi-shard cluster; use MonitorWithKey instead.
func (c *Client) Monitor(ctx context.Context, id string) (*v1.MonitorDetail, error) {
	if err := c.routes.requireSingle(ctx); err != nil {
		return nil, err
	}
	return c.MonitorWithKey(ctx, id, "")
}

// MonitorWithKey fetches a linearizable monitor detail using its original shard key.
func (c *Client) MonitorWithKey(ctx context.Context, id, shardKey string) (*v1.MonitorDetail, error) {
	return c.GetMonitor(ctx, &v1.GetMonitorRequest{
		Id:          id,
		ShardKey:    shardKey,
		Consistency: v1.Consistency_CONSISTENCY_LINEARIZABLE,
	})
}

// AckFailure acknowledges a held failed job so it can be reclaimed.
func (c *Client) AckFailure(ctx context.Context, id, shardKey string) (*v1.MutationReceipt, error) {
	return c.AcknowledgeFailure(ctx, &v1.AcknowledgeJobRequest{Id: id, ShardKey: shardKey})
}

// AckTerminal acknowledges a held terminal job so it can be reclaimed.
func (c *Client) AckTerminal(ctx context.Context, id, shardKey string) (*v1.MutationReceipt, error) {
	return c.AcknowledgeTerminal(ctx, &v1.AcknowledgeJobRequest{Id: id, ShardKey: shardKey})
}
