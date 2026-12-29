package takt

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func eventually(t *testing.T, f func() bool) {
	t.Helper()
	end := time.Now().Add(10 * time.Second)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition timed out")
}
func daemon(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	must(t, err)
	binary := os.Getenv("TAKTD_BIN")
	if binary == "" {
		binary = filepath.Join(root, "target/debug/taktd")
		build := exec.Command("cargo", "build", "-p", "taktd", "--locked")
		build.Dir = root
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build failed %v %s", err, out)
		}
	}
	return binary
}
func launch(t *testing.T) (*Client, string, string) {
	t.Helper()
	return launchWith(t, "")
}
func launchWith(t *testing.T, settings string) (*Client, string, string) {
	t.Helper()
	return launchConfig(t, settings, "")
}
func launchConfig(t *testing.T, topLevel, tables string) (*Client, string, string) {
	t.Helper()
	binary := daemon(t)
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.toml")
	must(t, os.WriteFile(cfg, []byte(topLevel+`grpc_addr="127.0.0.1:0"
http_addr="127.0.0.1:0"
[pools.a]
concurrency=2
acquire_on_charge=true
[pools.b]
concurrency=1
acquire_on_charge=true
`+tables), 0600))
	ctx, stop := context.WithTimeout(context.Background(), 60*time.Second)
	cmd := exec.CommandContext(ctx, binary, "--config", cfg)
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	must(t, err)
	must(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		err := cmd.Wait()
		stop()
		if err != nil {
			t.Errorf("daemon shutdown %v", err)
		}
	})
	var addr, httpAddr string
	_, err = fmt.Fscanf(bufio.NewReader(stdout), "grpc=%s http=%s\n", &addr, &httpAddr)
	must(t, err)
	c, err := NewClient(Config{Address: addr})
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c, addr, "http://" + httpAddr
}
func id(i int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", i) }
func execution() *v1.ExecutionSpec {
	return &v1.ExecutionSpec{TimeoutMs: 15000, MaxFailures: 2, Backoff: &v1.ExecutionSpec_Fixed{Fixed: &v1.FixedBackoff{}}}
}
func job(i int, k string) Job {
	return Job{&v1.JobSpec{Id: id(i), Namespace: "test", IdempotencyKey: id(i), Work: &v1.WorkPayload{Kind: k, Payload: []byte("private-body")}, Execution: execution(), RetentionHold: Reclaimable}}
}
func start(t *testing.T, w Worker) {
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-result:
			must(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("worker drain timed out")
		}
	})
}
func waitJob(t *testing.T, c *Client, i int, phase v1.JobPhase) {
	t.Helper()
	eventually(t, func() bool {
		v, err := c.GetJob(t.Context(), &v1.GetJobRequest{Id: id(i)})
		return err == nil && v.Summary.Phase == phase
	})
}
func TestConformance(t *testing.T) {
	c, addr, probe := launch(t)
	ctx := t.Context()
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		resp, err := http.Get(probe + path)
		must(t, err)
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		must(t, err)
		if resp.StatusCode != 200 || path == "/metrics" && !strings.Contains(string(b), "takt_build_info") {
			t.Fatal(path)
		}
	}
	var rounds atomic.Int32
	first := job(1, "fail")
	first.RetentionHold = HoldUntilFailureAck
	first.ExclusiveKey = "slot"
	second := job(2, "pass")
	second.ExclusiveKey = "slot"
	other := job(3, "pass")
	phase := make(chan struct{})
	start(t, Worker{Client: c, ID: "local", Credits: 8, Handlers: map[string]Handler{
		"round": func(context.Context, Invocation) (Outcome, error) { rounds.Add(1); return PolicyResult(1, 2), nil },
		"fan": func(ctx context.Context, v Invocation) (Outcome, error) {
			if len(v.Checkpoint) == 0 {
				return EmitBatch(1, []byte{1}, []Job{first, other}), nil
			}
			select {
			case <-phase:
			case <-ctx.Done():
				return Completed(), ctx.Err()
			}
			return EmitBatch(1<<55, []byte{2}, []Job{second}), nil
		},
		"fail": func(context.Context, Invocation) (Outcome, error) { return Failed("failed"), nil },
		"pass": func(context.Context, Invocation) (Outcome, error) { return Completed(), nil },
	}})
	pol := Policy{&v1.SchedulePolicy{Name: "policy", DefaultCadenceMs: 30000, Rules: []*v1.OutcomeRule{{OutcomeTag: 1, Variant: 2, NextSchedule: &v1.OutcomeRule_StreakBackoff{StreakBackoff: &v1.StreakBackoffAction{BaseMs: 1, MaxMs: 3, ParkAt: 3}}, CounterOp: &v1.CounterOp{Kind: v1.CounterOpKind_COUNTER_OP_KIND_INCREMENT_SLOT, Cap: 9}, ClassTransition: &v1.ClassTransition{Kind: v1.ClassTransitionKind_CLASS_TRANSITION_KIND_TO_HEALTHY}}}}}
	_, err := c.Put(ctx, pol)
	must(t, err)
	m := Monitor{&v1.MonitorSpec{Id: id(10), ShardKey: "route", Work: &v1.WorkPayload{Kind: "round"}, Execution: execution(), Enabled: true, CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_RESET, ResetFirstWindow: 7, Cadence: &v1.MonitorSpec_PolicyDriven{PolicyDriven: &v1.PolicyDrivenCadence{PolicyName: "policy", HealthyClass: "healthy", InitialDueMs: 1}}}}
	_, err = c.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
	must(t, err)
	eventually(t, func() bool {
		v, e := c.GetMonitor(ctx, &v1.GetMonitorRequest{Id: m.Id})
		return e == nil && rounds.Load() == 3 && v.Summary.NextDueMs == nil && !v.Summary.InFlight && v.Summary.Streak_0 == 3 && v.Summary.CurrentClass == "healthy" && proto.Equal(v.Spec, m.MonitorSpec)
	})
	fan := Monitor{&v1.MonitorSpec{Id: id(11), Work: &v1.WorkPayload{Kind: "fan"}, Execution: execution(), Enabled: true, CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_CONTINUE, Cadence: &v1.MonitorSpec_CompletionDriven{CompletionDriven: &v1.CompletionDrivenCadence{MinSpacingMs: 1}}}}
	_, err = c.Upsert(ctx, fan, 0, UpdateApplyWhenIdle)
	must(t, err)
	waitJob(t, c, 1, v1.JobPhase_JOB_PHASE_FAILED)
	waitJob(t, c, 3, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	held, err := c.GetFailedExclusive(ctx, &v1.GetFailedExclusiveRequest{ExclusiveKey: "slot"})
	must(t, err)
	if held.Id != id(1) {
		t.Fatal("wrong held owner")
	}
	close(phase)
	waitJob(t, c, 2, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	old, err := c.GetJob(ctx, &v1.GetJobRequest{Id: id(1)})
	must(t, err)
	if old.Summary.RetentionHold != Reclaimable {
		t.Fatal("failure not acknowledged")
	}
	j := job(5, "pass")
	j.DueAtMs = 1 << 55
	j.ExclusiveKey = "exclusive"
	j.Receipt = &v1.RequestReceiptSpec{Fingerprint: make([]byte, 32), Subject: "subject", Actor: "caller", SubmittedAtMs: 123}
	j.Quota = &QuotaGuard{Pool: "quota", Window: 1, Lane: "lane", Units: 1, LaneLimit: 1, PoolLimit: 1}
	receipt, err := c.Submit(ctx, j)
	must(t, err)
	dup, err := c.Submit(ctx, j)
	must(t, err)
	if !dup.Duplicate || !proto.Equal(dup.Position, receipt.Position) {
		t.Fatal("duplicate")
	}
	contender := job(6, "pass")
	contender.ExclusiveKey = j.ExclusiveKey
	if _, e := c.Submit(ctx, contender); !errors.Is(e, ErrOccupied) {
		t.Fatalf("occupied: %v", e)
	}
	contender.ExclusiveKey = ""
	contender.Quota = j.Quota
	if _, e := c.Submit(ctx, contender); !errors.Is(e, ErrQuotaExhausted) {
		t.Fatalf("quota: %v", e)
	}
	q, err := c.GetQuotaUsage(ctx, &v1.GetQuotaUsageRequest{Pools: []string{"quota"}})
	must(t, err)
	if q.Pools[0].Lanes["lane"] != 1 {
		t.Fatal("duplicate quota")
	}
	must(t, c.Cancel(ctx, j.Id))
	_, err = c.ReclaimJobs(ctx, &v1.ReclaimJobsRequest{Limit: 100})
	must(t, err)
	req, err := c.GetRequest(ctx, &v1.GetRequestInput{JobId: j.Id, Fingerprint: j.Receipt.Fingerprint})
	must(t, err)
	if req.Phase != v1.JobPhase_JOB_PHASE_CANCELLED || req.Actor != "caller" || !proto.Equal(req.AcceptedAt, receipt.Position) {
		t.Fatal("receipt after reclaim")
	}
	contention(t, c)
	cancelledWait(t, c)
	exact(t, c, addr)
	_, err = c.TriggerSnapshot(ctx, &v1.TriggerSnapshotRequest{})
	must(t, err)
}
func contention(t *testing.T, c *Client) {
	const count = 32
	var active atomic.Int32
	results := make(chan error, count)
	gate := make(chan struct{})
	start(t, Worker{Client: c, ID: "calls", Credits: count, Handlers: map[string]Handler{"call": func(ctx context.Context, i Invocation) (Outcome, error) {
		ds := []Demand{Scoped("a", 1), Scoped("b", 1)}
		grants, err := i.Governor.AcquireBatch(ctx, ds)
		if err == nil {
			if active.Add(1) != 1 {
				err = errors.New("oversubscription")
			}
			select {
			case <-gate:
			case <-ctx.Done():
				err = ctx.Err()
			}
			active.Add(-1)
			if e := i.Governor.ReportAll(ctx, grants, CallHealthy); e != nil {
				err = e
			}
		}
		results <- err
		return Completed(), nil
	}}})
	for i := range count {
		_, err := c.Submit(t.Context(), job(100+i, "call"))
		must(t, err)
	}
	eventually(t, func() bool {
		r, err := c.Pools().GetPoolUsage(t.Context(), &v1.Empty{})
		return err == nil && len(r.Pools) == 2 && r.Pools[0].Available == 1 && r.Pools[1].Waiting == count-1
	})
	close(gate)
	for range count {
		select {
		case err := <-results:
			must(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("contention timeout")
		}
	}
	eventually(t, func() bool {
		r, e := c.Pools().GetPoolUsage(t.Context(), &v1.Empty{})
		return e == nil && r.Pools[0].Available == 2 && r.Pools[1].Available == 1 && r.Pools[1].Waiting == 0
	})
}
func TestWorkerProcess(t *testing.T) {
	addr := os.Getenv("TAKT_CHILD_ADDRESS")
	if addr == "" {
		t.Skip("subprocess only")
	}
	c, err := NewClient(Config{Address: addr})
	must(t, err)
	defer c.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, _ = io.ReadAll(os.Stdin); cancel() }()
	w := Worker{Client: c, ID: os.Getenv("TAKT_CHILD_ID"), Credits: 1, OnCancel: func(id uint64) { fmt.Println("cancel", id, "-") }, Handlers: map[string]Handler{"block": func(ctx context.Context, v Invocation) (Outcome, error) {
		fmt.Println("start", v.LeaseID, v.ID)
		<-ctx.Done()
		fmt.Println("stop", v.LeaseID, v.ID)
		return Completed(), nil
	}}}
	must(t, w.Run(ctx))
}

type trace struct {
	worker int
	event  string
	lease  uint64
	id     string
}

func exact(t *testing.T, c *Client, addr string) {
	binary, err := os.Executable()
	must(t, err)
	events := make(chan trace, 128)
	var procs []*exec.Cmd
	var pipes []io.WriteCloser
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	for i := range 3 {
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestWorkerProcess$")
		cmd.Env = append(os.Environ(), "TAKT_CHILD_ADDRESS="+addr, fmt.Sprintf("TAKT_CHILD_ID=worker%d", i))
		cmd.Stderr = os.Stderr
		out, err := cmd.StdoutPipe()
		must(t, err)
		in, err := cmd.StdinPipe()
		must(t, err)
		must(t, cmd.Start())
		pipes = append(pipes, in)
		procs = append(procs, cmd)
		go func() {
			s := bufio.NewScanner(out)
			for s.Scan() {
				v := trace{worker: i}
				if _, e := fmt.Sscan(s.Text(), &v.event, &v.lease, &v.id); e == nil {
					events <- v
				}
			}
		}()
	}
	next := func() trace {
		select {
		case v := <-events:
			return v
		case <-ctx.Done():
			t.Fatal("no worker event")
			return trace{}
		}
	}
	for round := range 4 {
		for i := range 3 {
			_, err := c.Submit(ctx, job(500+round*3+i, "block"))
			must(t, err)
		}
		var running []trace
		seen := map[int]bool{}
		for range 3 {
			v := next()
			if v.event != "start" || seen[v.worker] {
				t.Fatal("invalid dispatch", v)
			}
			seen[v.worker] = true
			running = append(running, v)
		}
		for _, v := range running {
			must(t, c.Cancel(ctx, v.id))
			for _, kind := range []string{"cancel", "stop"} {
				e := next()
				if e.event != kind || e.worker != v.worker || e.lease != v.lease {
					t.Fatalf("misrouted %#v %#v", v, e)
				}
			}
		}
		for i := range 3 {
			waitJob(t, c, 500+round*3+i, v1.JobPhase_JOB_PHASE_CANCELLED)
		}
	}
	for _, p := range pipes {
		must(t, p.Close())
	}
	for _, cmd := range procs {
		must(t, cmd.Wait())
	}
	if len(events) != 0 {
		t.Fatal("extra cancel")
	}
	t.Log("12/12 cancellations matched across three worker processes")
}
func TestRedaction(t *testing.T) {
	for _, v := range []any{job(1, "a"), Invocation{Payload: []byte("private-body")}, Config{ControlToken: "private-body"}, Yield(1, []byte("private-body"), false)} {
		var out strings.Builder
		slog.New(slog.NewJSONHandler(&out, nil)).Info("redaction", "v", v)
		if strings.Contains(fmt.Sprintf("%v %#v", v, v)+out.String(), "private-body") {
			t.Fatal("redaction")
		}
	}
}

// Keep the first grant live while cancelling a second waiter. Closing the
// lease must not be what removes that waiter.
func cancelledWait(t *testing.T, c *Client) {
	ready := make(chan error, 1)
	release := make(chan struct{})
	defer close(release)
	startCtx := t.Context()
	w := Worker{Client: c, ID: "waiter", Credits: 1, Handlers: map[string]Handler{
		"waiter": func(ctx context.Context, i Invocation) (Outcome, error) {
			ds := []Demand{Scoped("b", 1)}
			held, err := i.Governor.AcquireBatch(ctx, ds)
			if err != nil {
				ready <- err
				return Failed("acquire"), nil
			}
			_, err = i.Governor.TryAcquire(ctx, ds)
			var hint *DeferredError
			if !errors.As(err, &hint) || hint.Cause != v1.ResourceWaitCause_RESOURCE_WAIT_CAUSE_CAPACITY {
				ready <- errors.New("missing capacity trailer")
				return Failed("hint"), nil
			}
			wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			_, err = i.Governor.AcquireBatch(wait, ds)
			if !errors.Is(err, context.DeadlineExceeded) {
				ready <- fmt.Errorf("wait deadline lost (RPC %v, context %v)", status.Code(err), wait.Err())
				return Failed("deadline"), nil
			}
			ready <- nil
			select {
			case <-release:
			case <-ctx.Done():
				return Completed(), ctx.Err()
			}
			return Completed(), i.Governor.ReportAll(ctx, held, CallNeutral)
		},
	}}
	start(t, w)
	_, err := c.Submit(startCtx, job(200, "waiter"))
	must(t, err)
	waiting := func(n uint32) bool {
		r, err := c.Pools().GetPoolUsage(startCtx, &v1.Empty{})
		return err == nil && r.Pools[1].Waiting == n && r.Pools[1].Available == 0
	}
	eventually(t, func() bool { return waiting(1) })
	select {
	case err := <-ready:
		must(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("wait timeout")
	}
	eventually(t, func() bool { return waiting(0) })
}

func TestHandlerFailuresStayOnOneAttempt(t *testing.T) {
	ctl, addr, _ := launch(t)
	// Querying the first seed cannot discover standalone mode. The reachable
	// second seed returns Unimplemented and must become the session target.
	client, err := NewClient(Config{Seeds: []string{"127.0.0.1:0", addr}})
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	w := testWorker(client)
	w.Credits = 3
	var oversize, panics, healthy atomic.Int32
	w.OnHandlerError = func(kind string, err error) {
		if (kind == "oversize" && err == ErrCompletionTooLarge) || (kind == "panic" && err == ErrHandlerPanic) {
			return
		}
		t.Errorf("unexpected callback error for %s", kind)
	}
	w.Handlers = map[string]Handler{
		"oversize": func(context.Context, Invocation) (Outcome, error) {
			oversize.Add(1)
			return Yield(uint64(time.Now().Add(time.Hour).UnixMilli()), make([]byte, 513<<10), true), nil
		},
		"panic": func(context.Context, Invocation) (Outcome, error) {
			panics.Add(1)
			panic("private callback details")
		},
		"healthy": func(context.Context, Invocation) (Outcome, error) {
			healthy.Add(1)
			return Completed(), nil
		},
	}
	for i, kind := range []string{"oversize", "panic", "healthy"} {
		j := job(81+i, kind)
		j.Execution.MaxFailures = 1
		_, err = client.Submit(t.Context(), j)
		must(t, err)
	}
	start(t, w)
	waitJob(t, ctl, 81, v1.JobPhase_JOB_PHASE_FAILED)
	waitJob(t, ctl, 82, v1.JobPhase_JOB_PHASE_FAILED)
	waitJob(t, ctl, 83, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	if oversize.Load() != 1 || panics.Load() != 1 || healthy.Load() != 1 {
		t.Fatalf("handler calls oversized=%d panic=%d healthy=%d", oversize.Load(), panics.Load(), healthy.Load())
	}
}

func TestMonitorRoundLifecycleIdleProtectionAndZeroCostCheck(t *testing.T) {
	c, _, _ := launchConfig(t, "", "[pools.held]\nconcurrency=2\nacquire_on_charge=false\n")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	_, err := c.Put(ctx, Policy{&v1.SchedulePolicy{
		Name:             "round-policy",
		DefaultCadenceMs: 50,
		Rules: []*v1.OutcomeRule{{
			OutcomeTag:      1,
			NextSchedule:    &v1.OutcomeRule_FixedDelay{FixedDelay: &v1.FixedDelayAction{DelayMs: 25}},
			CounterOp:       &v1.CounterOp{Kind: v1.CounterOpKind_COUNTER_OP_KIND_RESET_ALL},
			ClassTransition: &v1.ClassTransition{Kind: v1.ClassTransitionKind_CLASS_TRANSITION_KIND_TO_HEALTHY},
		}},
	}})
	must(t, err)

	spec := &v1.MonitorSpec{
		Id:      id(90),
		Enabled: true,
		Work:    &v1.WorkPayload{Kind: "two-step", PayloadVersion: 1},
		Execution: &v1.ExecutionSpec{
			TimeoutMs:   5000,
			MaxFailures: 2,
			Backoff:     &v1.ExecutionSpec_Fixed{Fixed: &v1.FixedBackoff{}},
			Resources:   []*v1.ResourceDemand{{Resource: "held", Units: 1, ReleaseEarly: true}},
		},
		InitialClass:     "initial",
		CursorMode:       v1.CursorUpdateMode_CURSOR_UPDATE_MODE_RESET,
		ResetFirstWindow: 7,
		Cadence: &v1.MonitorSpec_PolicyDriven{PolicyDriven: &v1.PolicyDrivenCadence{
			PolicyName:   "round-policy",
			HealthyClass: "healthy",
			InitialDueMs: 1,
		}},
	}
	_, err = c.Upsert(ctx, Monitor{spec}, 0, UpdateApplyWhenIdle)
	must(t, err)

	type step struct {
		window uint64
		hasCP  bool
		token  FencingToken
	}
	steps := make(chan step, 4)
	resume := make(chan struct{})
	var stepCount atomic.Int32
	start(t, Worker{Client: c, ID: "lifecycle", Credits: 1, Handlers: map[string]Handler{
		"two-step": func(ctx context.Context, inv Invocation) (Outcome, error) {
			grants, err := inv.Governor.TryAcquire(ctx, []Demand{Declared("held", 0)})
			if err != nil {
				return Failed("reservation check failed"), err
			}
			if len(grants) != 0 {
				return Failed("unexpected grant for zero-token check"), errors.New("unexpected grant")
			}
			if err := inv.Governor.Release(ctx, "held"); err != nil {
				return Failed("early release blocked"), err
			}
			if _, err := inv.Governor.TryAcquire(ctx, []Demand{Declared("held", 0)}); err == nil {
				return Failed("released reservation still accepted"), errors.New("expected error")
			}

			n := stepCount.Add(1)
			steps <- step{window: inv.Window, hasCP: len(inv.Checkpoint) > 0, token: inv.Token}
			switch n {
			case 1:
				return Yield(uint64(time.Now().Add(40*time.Millisecond).UnixMilli()), []byte("sample-1"), false), nil
			case 2:
				<-resume
				return PolicyResult(1, 0), nil
			case 3:
				return Yield(uint64(time.Now().Add(10*time.Millisecond).UnixMilli()), []byte("sample-2"), false), nil
			default:
				return PolicyResult(1, 0), nil
			}
		},
	}})

	s1 := <-steps
	if s1.window != 7 || s1.hasCP || s1.token.ShardID != 1 || s1.token.Term == 0 || s1.token.LogIndex == 0 || s1.token.Attempt != 1 {
		t.Fatalf("unexpected step 1: %+v", s1)
	}
	// Wait until step 1's protected Yield commits and the monitor is no longer in-flight.
	eventually(t, func() bool {
		v, e := c.GetMonitor(ctx, &v1.GetMonitorRequest{Id: spec.Id})
		return e == nil && !v.Summary.InFlight && v.Summary.NextDueMs != nil
	})
	// ApplyWhenIdle must refuse a reset while the protected checkpoint is still pending delivery.
	reset := proto.Clone(spec).(*v1.MonitorSpec)
	reset.ResetFirstWindow = 99
	if _, err := c.Upsert(ctx, Monitor{reset}, 1, UpdateApplyWhenIdle); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for idle reset over protected checkpoint, got %v", err)
	}
	close(resume)

	s2 := <-steps
	if s2.window != 7 || !s2.hasCP || s2.token.Attempt != 2 {
		t.Fatalf("unexpected step 2: %+v", s2)
	}
	s3 := <-steps
	if s3.window != 8 || s3.hasCP || s3.token.Attempt != 3 {
		t.Fatalf("unexpected step 3 (checkpoint not cleared or window not advanced): %+v", s3)
	}
	s4 := <-steps
	if s4.window != 8 || !s4.hasCP || s4.token.Attempt != 4 {
		t.Fatalf("unexpected step 4: %+v", s4)
	}
}
