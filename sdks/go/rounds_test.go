package takt

import (
	"context"
	"errors"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/protobuf/proto"
)

func serialMonitor(i int, kind string, interval uint64) Monitor {
	return Monitor{&v1.MonitorSpec{
		Id: id(i), ShardKey: "route", Enabled: true,
		Work:       &v1.WorkPayload{Kind: kind, PayloadVersion: 1},
		Execution:  execution(),
		CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_RESET,
		Cadence: &v1.MonitorSpec_FixedInterval{FixedInterval: &v1.FixedIntervalCadence{
			AnchorMs: uint64(time.Now().UnixMilli()), IntervalMs: interval,
			Missed:  &v1.MissedPolicy{Kind: v1.MissedPolicyKind_MISSED_POLICY_KIND_COALESCE},
			Overlap: v1.OverlapPolicy_OVERLAP_POLICY_SERIAL,
		}},
	}}
}

func TestSerialMonitorPageIdentityAndNextDeadline(t *testing.T) {
	c, _, _ := launch(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	m := serialMonitor(91, "paged", 60_000)
	child := job(92, "child")
	child.ShardKey = m.ShardKey
	_, err := c.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
	must(t, err)
	type step struct {
		window, revision, attempt uint64
		progress                  string
	}
	steps := make(chan step, 3)
	start(t, Worker{Client: c, ID: "page-worker", Credits: 1, Handlers: map[string]Handler{
		"paged": func(ctx context.Context, inv Invocation) (Outcome, error) {
			select {
			case steps <- step{inv.Window, inv.Revision, inv.Token.Attempt, string(inv.Checkpoint)}:
			case <-ctx.Done():
				return Completed(), ctx.Err()
			}
			switch inv.Token.Attempt {
			case 1:
				return Yield(1, []byte("start"), false), nil
			case 2:
				return EmitBatch(1, []byte("next"), []Job{child}), nil
			default:
				return Completed(), nil
			}
		},
		"child": func(context.Context, Invocation) (Outcome, error) { return Completed(), nil },
	}})
	for i, progress := range []string{"", "start", "next"} {
		select {
		case s := <-steps:
			if s.window != 0 || s.revision != 1 || s.attempt != uint64(i+1) || s.progress != progress {
				t.Fatalf("incorrect page identity or checkpoint at step %d, window=%d revision=%d attempt=%d", i+1, s.window, s.revision, s.attempt)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	waitJob(t, c, 92, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	eventually(t, func() bool {
		v, err := c.GetMonitor(ctx, &v1.GetMonitorRequest{Id: m.Id})
		return err == nil && !v.Summary.InFlight && v.Summary.LastAttempt == 3 &&
			v.Summary.NextWindow == 1 && v.Summary.GetNextDueMs() == m.GetFixedInterval().AnchorMs+60_000
	})
}

func TestDeferredMonitorRefusesIdleRetimeWithoutCheckpoint(t *testing.T) {
	c, _, _ := launch(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	m := serialMonitor(93, "deferred", 1_000)
	const due = 1 << 50
	_, err := c.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
	must(t, err)
	start(t, Worker{Client: c, ID: "defer-worker", Credits: 1, Handlers: map[string]Handler{
		"deferred": func(context.Context, Invocation) (Outcome, error) { return Deferred(due), nil },
	}})
	req := &v1.GetMonitorRequest{Id: m.Id}
	eventually(t, func() bool {
		v, err := c.GetMonitor(ctx, req)
		return err == nil && !v.Summary.InFlight && v.Summary.GetNextDueMs() == due
	})
	changed := proto.Clone(m.MonitorSpec).(*v1.MonitorSpec)
	changed.GetFixedInterval().AnchorMs += 2_000
	changed.GetFixedInterval().IntervalMs = 2_000
	if _, err := c.Upsert(ctx, Monitor{changed}, 1, UpdateApplyWhenIdle); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected an idle-update conflict, got %v", err)
	}
	after, err := c.GetMonitor(ctx, req)
	must(t, err)
	if after.Summary.Revision != 1 || after.Summary.GetNextDueMs() != due || !proto.Equal(after.Spec, m.MonitorSpec) {
		t.Fatal("rejected retime changed the definition or deadline")
	}
}
