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

type Config struct {
	Seeds                              []string
	Address, ControlToken, WorkerToken string
	TLS                                *tls.Config
	AllowInsecure                      bool
}
type Client struct {
	v1.ControlServiceClient
	conn   *grpc.ClientConn
	routes *routes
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
	conn, err := grpc.NewClient(c.Address, grpc.WithTransportCredentials(cred), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20), grpc.MaxCallSendMsgSize(512<<10)), grpc.WithChainUnaryInterceptor(intercept, func(ctx context.Context, m string, req, resp any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, o ...grpc.CallOption) error {
		token := c.WorkerToken
		if strings.HasPrefix(m, "/takt.v1.ControlService/") || (strings.HasPrefix(m, "/takt.v1.ClusterService/") && c.ControlToken != "") {
			token = c.ControlToken
		}
		return invoke(authorize(ctx, token), m, req, resp, cc, o...)
	}), grpc.WithStreamInterceptor(func(ctx context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, m string, f grpc.Streamer, o ...grpc.CallOption) (grpc.ClientStream, error) {
		return f(authorize(ctx, c.WorkerToken), d, cc, m, append(o, grpc.MaxCallRecvMsgSize(512<<10))...)
	}))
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
func (c *Client) Close() error { return c.routes.close() }
func (c *Client) Pools() v1.GovernorServiceClient {
	return v1.NewGovernorServiceClient(c.routes.current())
}
func (c *Client) Submit(ctx context.Context, j Job) (*v1.MutationReceipt, error) {
	return c.SubmitJob(ctx, &v1.SubmitJobRequest{Spec: j.JobSpec})
}
func (c *Client) Upsert(ctx context.Context, m Monitor, revision uint64, mode v1.UpdateMode) (*v1.MutationReceipt, error) {
	return c.UpsertMonitor(ctx, &v1.UpsertMonitorRequest{Spec: m.MonitorSpec, ExpectedRevision: revision, UpdateMode: mode})
}
func (c *Client) Put(ctx context.Context, p Policy) (*v1.MutationReceipt, error) {
	return c.PutPolicy(ctx, &v1.PutPolicyRequest{Policy: p.SchedulePolicy})
}
func (c *Client) Cancel(ctx context.Context, id string) error {
	_, err := c.CancelJob(ctx, &v1.CancelJobRequest{Id: id})
	return err
}
