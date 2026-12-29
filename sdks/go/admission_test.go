package takt

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNamedAdmissionBeforeFirstUseAndAfterRelease(t *testing.T) {
	c, _, _ := launchConfig(t, "job_capacity=3\n", `
[admission.priority]
kinds = ["write", "copy"]
classes = ["fast"]
max_unfinished = 1
reserved_slots = 1
`)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(active, used, retained uint64) {
		t.Helper()
		r, err := c.GetAdmissionBudgets(ctx, &v1.GetAdmissionBudgetsRequest{ShardId: 1})
		must(t, err)
		if r.Unfinished == nil || r.GetUnfinished() != active || r.JobCapacity != 3 || r.JobRetained != retained || len(r.Budgets) != 1 || r.ReservedUnfilled != 1-used {
			t.Fatal("wrong aggregate capacity or retention")
		}
		g := r.Budgets[0]
		if g.Name != "priority" || g.MaxUnfinished != 1 || g.ReservedSlots != 1 || g.Unfinished != used ||
			len(g.Kinds) != 2 || g.Kinds[0] != "copy" || g.Kinds[1] != "write" || len(g.Classes) != 1 || g.Classes[0] != "fast" {
			t.Fatal("incorrect group projection")
		}
	}
	send := func(i int, kind, class string, want error) {
		t.Helper()
		j := job(i, kind)
		j.AdmissionClass = class
		_, err := c.Submit(ctx, j)
		if !errors.Is(err, want) {
			t.Fatalf("job %d: expected %v, got %v", i, want, err)
		}
	}
	check(0, 0, 0)
	send(1, "copy", "fast", nil)
	send(2, "write", "fast", ErrCapacity)
	send(3, "copy", "slow", nil)
	send(4, "other", "fast", nil)
	check(3, 1, 3)
	must(t, c.Cancel(ctx, id(1)))
	check(2, 0, 3)
	send(5, "other", "fast", ErrCapacity)
	send(2, "write", "fast", nil)
	check(3, 1, 4)
}

func TestSparseLookupHasOnePositionAndPreservesOrder(t *testing.T) {
	c, _, _ := launch(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, n := range []int{1, 3} {
		_, err := c.Upsert(ctx, serialMonitor(n, "fixed", 60000), 0, UpdateApplyWhenIdle)
		must(t, err)
	}
	req := &v1.GetMonitorsRequest{Ids: []string{id(3), id(2), id(1), id(3)}}
	if _, err := c.GetMonitors(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatal("strict lookup accepted missing id")
	}
	req.AllowMissing = true
	res, err := c.GetMonitors(ctx, req)
	must(t, err)
	if res.GetPosition().GetLogIndex() == 0 || len(res.Monitors) != 3 {
		t.Fatal("missing read position or existing definitions")
	}
	for i, n := range []int{3, 1, 3} {
		if res.Monitors[i].GetSpec().GetId() != id(n) {
			t.Fatal("order or duplicates lost")
		}
	}
	req.Ids = []string{id(2)}
	res, err = c.GetMonitors(ctx, req)
	must(t, err)
	if res.GetPosition().GetLogIndex() == 0 || len(res.Monitors) != 0 {
		t.Fatal("missing batch lost its read position")
	}
	req.Ids = []string{"invalid"}
	if _, err := c.GetMonitors(ctx, req); status.Code(err) != codes.InvalidArgument {
		t.Fatal("invalid id was silently omitted")
	}
}
