package takt

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
)

type acquireRPC struct {
	v1.GovernorServiceClient
	acquire func(context.Context, *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error)
}

func (r acquireRPC) AcquireBatch(ctx context.Context, req *v1.AcquireBatchRequest, _ ...grpc.CallOption) (*v1.AcquireBatchResponse, error) {
	return r.acquire(ctx, req)
}

func TestGovernorRejectsMalformedAtomicGrants(t *testing.T) {
	a := &v1.AcquireGrant{Pool: "a", Ticket: 8}
	b := &v1.AcquireGrant{Pool: "b", Ticket: 9}
	verify := &v1.AcquireGrant{Pool: "held", Ticket: 10}
	for name, reply := range map[string]*v1.AcquireBatchResponse{
		"missing response":               nil,
		"no grants":                      {},
		"partial":                        {Grants: []*v1.AcquireGrant{a}},
		"extra":                          {Grants: []*v1.AcquireGrant{a, b, verify}},
		"unexpected verification ticket": {Grants: []*v1.AcquireGrant{a, verify}},
		"nil grant":                      {Grants: []*v1.AcquireGrant{a, nil}},
		"zero ticket":                    {Grants: []*v1.AcquireGrant{a, {Pool: "b"}}},
		"foreign pool":                   {Grants: []*v1.AcquireGrant{a, {Pool: "c", Ticket: 10}}},
		"duplicate pool":                 {Grants: []*v1.AcquireGrant{a, {Pool: "a", Ticket: 9}}},
		"duplicate ticket":               {Grants: []*v1.AcquireGrant{a, {Pool: "b", Ticket: 8}}},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			g := &GovernorClient{rpc: acquireRPC{acquire: func(context.Context, *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error) {
				calls++
				return reply, nil
			}}}
			demands := []Demand{Scoped("a", 1), Declared("held", 0), Declared("b", 2)}
			grants, err := g.TryAcquire(t.Context(), demands)
			if !errors.Is(err, ErrInvalid) || grants != nil || calls != 1 {
				t.Fatal("ambiguous grant set was accepted, partially returned or retried")
			}
		})
	}
}

func TestGovernorRejectsInvalidBatchBeforeAdmission(t *testing.T) {
	g := &GovernorClient{rpc: acquireRPC{acquire: func(context.Context, *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error) {
		t.Fatal("invalid demand sent")
		return nil, nil
	}}}
	for _, ds := range [][]Demand{
		nil, make([]Demand, 17), {Scoped("", 1)}, {Scoped("a", 0)},
		{Declared("a", 0), Declared("a", 1)}, {Scoped("a", 1), Scoped("a", 1)},
		{{Pool: "a", Scoped: true, Tokens: 1}}, {{Pool: "a", Tokens: 1, Units: 1}},
	} {
		if got, err := g.AcquireBatch(t.Context(), ds); got != nil || !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid batch accepted")
		}
	}
}

func TestGovernorMixedGrantsInDemandOrder(t *testing.T) {
	token := &v1.FencingToken{ShardId: 1, Term: 7, LogIndex: 9, Attempt: 1}
	g := &GovernorClient{id: 16, token: token, rpc: acquireRPC{acquire: func(_ context.Context, req *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error) {
		if req.FencingToken != token || req.LeaseId != 16 {
			t.Fatal("wrong lease")
		}
		if req.WaitMode == v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_NON_BLOCKING {
			return &v1.AcquireBatchResponse{}, nil
		}
		if req.WaitMode != v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_WAIT || len(req.Demands) != 3 || req.Demands[1].Units != 2 {
			t.Fatal("wrong demand batch")
		}
		return &v1.AcquireBatchResponse{Grants: []*v1.AcquireGrant{
			{Pool: "rate", Ticket: 7}, {Pool: "scoped", Ticket: 6},
		}}, nil
	}}}
	if got, err := g.TryAcquire(t.Context(), []Demand{Declared("held", 0)}); err != nil || len(got) != 0 {
		t.Fatal("zero-token verification must not require a ticket")
	}
	grants, err := g.AcquireBatch(t.Context(), []Demand{Declared("held", 0), {Pool: "scoped", Tokens: 2, Units: 2, Scoped: true}, Declared("rate", 3)})
	if err != nil || !slices.Equal(grants, []Grant{{"scoped", 6}, {"rate", 7}}) {
		t.Fatal("expected one ordered grant per positive token demand")
	}
}

func TestGovernorOverlappingSamePoolResponsesCanArriveOutOfOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		g := &GovernorClient{rpc: acquireRPC{acquire: func(ctx context.Context, req *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error) {
			if req.WaitMode == v1.AcquireWaitMode_ACQUIRE_WAIT_MODE_WAIT {
				select {
				case <-gate:
					return &v1.AcquireBatchResponse{Grants: []*v1.AcquireGrant{{Pool: "a", Ticket: 1}}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &v1.AcquireBatchResponse{Grants: []*v1.AcquireGrant{{Pool: "a", Ticket: 2}}}, nil
		}}}
		ds := []Demand{Scoped("a", 1)}
		done := make(chan bool, 1)
		go func() {
			grants, err := g.AcquireBatch(t.Context(), ds)
			done <- err == nil && slices.Equal(grants, []Grant{{"a", 1}})
		}()
		synctest.Wait()
		grants, err := g.TryAcquire(t.Context(), ds)
		close(gate)
		if err != nil || !slices.Equal(grants, []Grant{{"a", 2}}) || !<-done {
			t.Fatal("ticket order across responses must not reject either acquisition")
		}
	})
}

func TestGovernorAcquisitionErrorsArePreserved(t *testing.T) {
	for _, want := range []error{context.Canceled, context.DeadlineExceeded, ErrFenced, &DeferredError{Cause: v1.ResourceWaitCause_RESOURCE_WAIT_CAUSE_RATE, RetryAfterMS: 100}} {
		g := &GovernorClient{rpc: acquireRPC{acquire: func(context.Context, *v1.AcquireBatchRequest) (*v1.AcquireBatchResponse, error) {
			return nil, want
		}}}
		if got, err := g.TryAcquire(t.Context(), []Demand{Declared("held", 0)}); got != nil || err != want {
			t.Fatal("transport error was masked by grant validation")
		}
	}
}
