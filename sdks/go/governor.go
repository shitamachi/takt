package takt

import (
	"context"
	"sync"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

// GovernorClient performs lease-scoped resource acquisition, reporting, and early release.
type GovernorClient struct {
	rpc   v1.GovernorServiceClient
	id    uint64
	token *v1.FencingToken
}

// Demand describes a single pool demand within an atomic AcquireBatch request.
type Demand struct {
	Pool          string
	Tokens, Units uint32
	Scoped        bool
}

// Scoped requests one concurrency unit and rate tokens scoped to a single call (acquire-on-charge pool).
func Scoped(name string, tokens uint32) Demand { return Demand{name, tokens, 1, true} }

// Declared charges rate tokens against a concurrency slot already reserved at dispatch time.
// Passing tokens == 0 verifies that the live lease holds the reservation without charging rate tokens or issuing a ticket.
func Declared(name string, tokens uint32) Demand { return Demand{name, tokens, 0, false} }

// Grant represents an acquired resource call ticket that must be reported via ReportAll.
type Grant struct {
	Pool   string
	ticket uint64
}

// AcquireBatch waits atomically for all demands to be granted or until ctx is cancelled.
func (g *GovernorClient) AcquireBatch(ctx context.Context, ds []Demand) ([]Grant, error) {
	return g.acquire(ctx, ds, v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_WAIT)
}

// TryAcquire attempts to acquire all demands immediately without waiting, returning *DeferredError if blocked.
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

// ReportAll reports every grant concurrently so a single failure never strands remaining grants.
// Returns the first error in input order, if any.
func (g *GovernorClient) ReportAll(ctx context.Context, grants []Grant, result v1.CallOutcome) error {
	if len(grants) == 0 {
		return nil
	}
	errs := make([]error, len(grants))
	var wg sync.WaitGroup
	for i, v := range grants {
		wg.Add(1)
		go func(idx int, grant Grant) {
			defer wg.Done()
			_, errs[idx] = g.rpc.ReportCall(ctx, &v1.ReportCallRequest{
				LeaseId:      g.id,
				FencingToken: g.token,
				Pool:         grant.Pool,
				Ticket:       grant.ticket,
				Outcome:      result,
			})
		}(i, v)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// Release releases an eligible declared resource reservation before completion.
func (g *GovernorClient) Release(ctx context.Context, pool string) error {
	_, err := g.rpc.ReleaseResource(ctx, &v1.ReleaseResourceRequest{LeaseId: g.id, FencingToken: g.token, Pool: pool})
	return err
}
