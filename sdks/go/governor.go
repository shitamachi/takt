package takt

import (
	"context"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

type GovernorClient struct {
	rpc   v1.GovernorServiceClient
	id    uint64
	token *v1.FencingToken
}
type Demand struct {
	Pool          string
	Tokens, Units uint32
	Scoped        bool
}

func Scoped(name string, tokens uint32) Demand   { return Demand{name, tokens, 1, true} }
func Declared(name string, tokens uint32) Demand { return Demand{name, tokens, 0, false} }

type Grant struct {
	Pool   string
	ticket uint64
}

func (g *GovernorClient) AcquireBatch(ctx context.Context, ds []Demand) ([]Grant, error) {
	return g.acquire(ctx, ds, v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_WAIT)
}
func (g *GovernorClient) TryAcquire(ctx context.Context, ds []Demand) ([]Grant, error) {
	return g.acquire(ctx, ds, v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_NON_BLOCKING)
}
func (g *GovernorClient) acquire(ctx context.Context, ds []Demand, mode v1.AcquireWaitMode) ([]Grant, error) {
	req := &v1.AcquireBatchRequest{LeaseId: g.id, FencingToken: g.token, WaitMode: mode}
	for _, d := range ds {
		req.Demands = append(req.Demands, &v1.AcquireDemand{Pool: d.Pool, Tokens: d.Tokens, Units: d.Units, Scoped: d.Scoped})
	}
	r, err := g.rpc.AcquireBatch(ctx, req)
	if err != nil {
		return nil, err
	}
	grants := make([]Grant, 0, len(r.Grants))
	for _, v := range r.Grants {
		grants = append(grants, Grant{v.Pool, v.Ticket})
	}
	return grants, nil
}
func (g *GovernorClient) ReportAll(ctx context.Context, grants []Grant, result v1.CallOutcome) error {
	for _, v := range grants {
		if _, err := g.rpc.ReportCall(ctx, &v1.ReportCallRequest{LeaseId: g.id, FencingToken: g.token, Pool: v.Pool, Ticket: v.ticket, Outcome: result}); err != nil {
			return err
		}
	}
	return nil
}
func (g *GovernorClient) Release(ctx context.Context, pool string) error {
	_, err := g.rpc.ReleaseResource(ctx, &v1.ReleaseResourceRequest{LeaseId: g.id, FencingToken: g.token, Pool: pool})
	return err
}
