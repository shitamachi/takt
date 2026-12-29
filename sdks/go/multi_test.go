package takt

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"github.com/zeebo/xxh3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type deployment struct {
	t      *testing.T
	bin    string
	dirs   []string
	probes []string
	procs  []*exec.Cmd
	cli    *Client
}

func (d *deployment) boot(i int) {
	cmd := exec.Command(d.bin, "--config", "node.toml")
	cmd.Dir = d.dirs[i]
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	must(d.t, cmd.Start())
	d.procs[i] = cmd
}
func (d *deployment) stop(i int, grace bool) {
	cmd := d.procs[i]
	if cmd == nil {
		return
	}
	d.procs[i] = nil
	if !grace {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return
	}
	must(d.t, cmd.Process.Signal(syscall.SIGTERM))
	ch := make(chan error, 1)
	go func() { ch <- cmd.Wait() }()
	select {
	case err := <-ch:
		must(d.t, err)
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		<-ch
		d.t.Fatal("shutdown timeout")
	}
}
func (d *deployment) close() {
	if d.cli != nil {
		_ = d.cli.Close()
	}
	for i := range d.procs {
		d.stop(i, false)
	}
}
func deploy(t *testing.T, total int, policies string) *deployment {
	return deployWithControl(t, total, policies, "", nil)
}
func deployWithControl(t *testing.T, total int, policies, key string, prepare func([]string)) *deployment {
	d := &deployment{t: t, bin: daemon(t), procs: make([]*exec.Cmd, 3)}
	a := endpoints(t, 9)
	d.probes = a[6:]
	tls := peerTLS(t)
	members := ""
	for i := range 3 {
		members += fmt.Sprintf("{id=%d,client_addr=%q,raft_addr=%q,zone=%q},", i+1, a[i], a[i+3], fmt.Sprintf("z%d", i+1))
	}
	for i := range 3 {
		dir := t.TempDir()
		d.dirs = append(d.dirs, dir)
		cfg := fmt.Sprintf(`grpc_addr=%q
http_addr=%q
data_dir="./replica"
[cluster]
total_shards=%d
node_id=%d
cluster_id="multi"
bootstrap_node=1
listen=%q
forwarding=false
members=[%s]
%s
%s
`, a[i], a[6+i], total, i+1, a[3+i], members, tls, policies)
		if key != "" {
			cfg = fmt.Sprintf("control_token=%q\n", key) + cfg
		}
		must(t, os.WriteFile(filepath.Join(dir, "node.toml"), []byte(cfg), 0600))
	}
	if prepare != nil {
		prepare(d.dirs)
	}
	// Cleanup runs in reverse order. Reap every process before TempDir
	// removes its live WAL and snapshot directory, even on partial startup.
	t.Cleanup(d.close)
	for i := range 3 {
		d.boot(i)
	}
	var err error
	d.cli, err = NewClient(Config{Seeds: a[:3], ControlToken: key})
	must(t, err)
	var balance map[uint64]int
	eventually(t, func() bool {
		d.cli.routes.refresh(t.Context())
		top, e := v1.NewClusterServiceClient(d.cli.conn).GetTopology(t.Context(), &v1.Empty{})
		if e != nil || top.Epoch == 0 || int(top.TotalShards) != total {
			return false
		}
		// Discovery on one voter can precede other listeners or their
		// local application of the same metadata entry.
		for _, cc := range d.cli.routes.seeds {
			replica, err := v1.NewClusterServiceClient(cc).GetTopology(t.Context(), &v1.Empty{})
			if err != nil || replica.Epoch != top.Epoch || len(replica.Shards) != len(top.Shards) {
				return false
			}
		}
		d.cli.routes.learn(top)
		balance = map[uint64]int{}
		for _, s := range top.Shards {
			if s.LeaderNodeId == 0 {
				return false
			}
			if s.ShardId > 0 {
				balance[s.LeaderNodeId]++
				if _, err := d.cli.GetAdmissionBudgets(t.Context(), &v1.GetAdmissionBudgetsRequest{ShardId: s.ShardId}); err != nil {
					return false
				}
			}
		}
		if total == 1 {
			return balance[1] == 1
		}
		return len(top.Shards) == total+1 && (prepare != nil || len(balance) == 3)
	})
	t.Log("initial leaders", balance)
	return d
}
func TestShardScaling(t *testing.T) {
	if os.Getenv("TAKT_SCALE") == "" {
		t.Skip("set TAKT_SCALE=1 for the release throughput gate")
	}
	var single float64
	for _, total := range []int{1, 16} {
		d := deploy(t, total, "")
		if total == 16 {
			top, err := v1.NewClusterServiceClient(d.cli.conn).GetTopology(t.Context(), &v1.Empty{})
			must(t, err)
			counts := map[uint64]int{}
			for _, s := range top.Shards {
				if s.ShardId > 0 {
					counts[s.LeaderNodeId]++
				}
			}
			for node := uint64(1); node <= 3; node++ {
				if counts[node] < 5 || counts[node] > 6 {
					t.Fatalf("unbalanced leaders: %v", counts)
				}
			}
		}
		const rounds = 100
		results := make(chan error, 16)
		begin := time.Now()
		for lane := range 16 {
			go func() {
				for j := range rounds {
					work := job(1+j*16+lane, "queued")
					r, e := d.cli.Submit(t.Context(), work)
					if e != nil {
						results <- e
						return
					}
					if r.Duplicate || r.Position.ShardId != dataShard(uint32(total), "", work.Id) {
						results <- fmt.Errorf("bad position")
						return
					}
				}
				results <- nil
			}()
		}
		for range 16 {
			must(t, <-results)
		}
		elapsed := time.Since(begin)
		rate := 16 * rounds / elapsed.Seconds()
		t.Logf("shards=%d jobs=%d elapsed=%s jobs/s=%.2f", total, 16*rounds, elapsed, rate)
		d.close()
		if total == 1 {
			single = rate
		} else {
			t.Logf("speedup=%.3f", rate/single)
			if rate/single <= 2.5 {
				t.Fatal("scaling gate failed")
			}
		}
	}
}

const compound = `
[pools.left]
affinity_group="joint"
concurrency=2
acquire_on_charge=true
[pools.right]
affinity_group="joint"
concurrency=2
acquire_on_charge=true
[pools.slot]
affinity_group="separate"
concurrency=64
acquire_on_charge=false
[pools.near]
affinity_group="other"
concurrency=2
acquire_on_charge=true
[pools.foreign]
affinity_group="separate"
concurrency=2
acquire_on_charge=true
`

func (d *deployment) metrics(i int) string {
	d.t.Helper()
	req, err := http.NewRequestWithContext(d.t.Context(), http.MethodGet, "http://"+d.probes[i]+"/metrics", nil)
	must(d.t, err)
	resp, err := http.DefaultClient.Do(req)
	must(d.t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	must(d.t, err)
	return string(raw)
}

func TestMultiOwner(t *testing.T) {
	d := deploy(t, 16, compound)
	top, err := v1.NewClusterServiceClient(d.cli.conn).GetTopology(t.Context(), &v1.Empty{})
	must(t, err)
	best := uint64(1)
	for node := uint64(2); node <= 3; node++ {
		if xxh3.HashStringSeed("joint", node) > xxh3.HashStringSeed("joint", best) {
			best = node
		}
	}
	if top.PoolOwners["left"] != best || top.PoolOwners["right"] != best ||
		top.PoolOwners["near"] != best || top.PoolOwners["foreign"] != 3 || top.PoolOwners["slot"] != 3 {
		t.Fatal("incorrect HRW placement")
	}
	cc := d.cli.routes.seeds[best%3]
	_, err = v1.NewGovernorServiceClient(cc).AcquireBatch(t.Context(), &v1.AcquireBatchRequest{FencingToken: &v1.FencingToken{ShardId: 13}, Demands: []*v1.AcquireDemand{{Pool: "left", Units: 1}}})
	if h, ok := err.(*leaderHint); !ok || h.addr != d.cli.routes.seeds[best-1].Target() || h.shard != 13 || h.epoch == 0 {
		t.Fatalf("missing owner redirect: %v", err)
	}
	var live, peak, completed, bad atomic.Int32
	start(t, Worker{Client: d.cli, ID: "multi", Credits: 4, Handlers: map[string]Handler{
		"atomic": func(ctx context.Context, in Invocation) (Outcome, error) {
			g := in.Governor
			if err := g.Release(ctx, "slot"); err != nil {
				bad.Add(1)
				return Failed("release"), err
			}
			for _, other := range []string{"foreign", "near"} {
				if _, err := g.TryAcquire(ctx, []Demand{Scoped("left", 1), Scoped(other, 1)}); status.Code(err) != codes.InvalidArgument {
					bad.Add(1)
				}
			}
			grants, err := g.AcquireBatch(ctx, []Demand{Scoped("left", 1), Scoped("right", 1)})
			if err != nil || len(grants) != 2 {
				bad.Add(1)
				return Failed("acquire"), err
			}
			n := live.Add(1)
			for prev := peak.Load(); n > prev && !peak.CompareAndSwap(prev, n); prev = peak.Load() {
			}
			time.Sleep(40 * time.Millisecond)
			live.Add(-1)
			if err = g.ReportAll(ctx, grants, v1.CallOutcome_CALL_OUTCOME_HEALTHY); err != nil {
				bad.Add(1)
			}
			completed.Add(1)
			return Completed(), err
		},
	}})
	jobs := make(chan error, 64)
	for i := 1; i <= 64; i++ {
		go func() {
			j := job(i, "atomic")
			j.Execution.Resources = []*v1.ResourceDemand{{Resource: "slot", Units: 1, ReleaseEarly: true}}
			_, err := d.cli.Submit(t.Context(), j)
			jobs <- err
		}()
	}
	for range 64 {
		must(t, <-jobs)
	}
	eventually(t, func() bool { return completed.Load()+bad.Load() >= 64 })
	for i := 1; i <= 64; i++ {
		waitJob(t, d.cli, i, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	}
	if peak.Load() != 2 || completed.Load() != 64 || bad.Load() != 0 {
		t.Fatalf("peak=%d complete=%d bad=%d", peak.Load(), completed.Load(), bad.Load())
	}
	eventually(t, func() bool {
		redirected := d.metrics(int(best % 3))
		owner := d.metrics(int(best - 1))
		return strings.Contains(redirected, `takt_rpc_requests_total{service="governor",method="acquire_batch",code="FailedPrecondition",shard="node"} 1`) &&
			strings.Contains(owner, `takt_rpc_requests_total{service="governor",method="acquire_batch",code="InvalidArgument",shard="node"} 128`) &&
			strings.Contains(owner, `takt_rpc_requests_total{service="worker",method="session",code="Ok",shard="node"}`) &&
			strings.Contains(owner, `takt_governor_acquire_duration_seconds_count{pool="left",outcome="granted"} 64`)
	})
	t.Logf("owner=%d peak=%d completed=%d rejected=%d", best, peak.Load(), completed.Load(), 2*completed.Load()-bad.Load())
	for _, cc := range d.cli.routes.seeds {
		u, e := v1.NewGovernorServiceClient(cc).GetPoolUsage(t.Context(), &v1.Empty{})
		must(t, e)
		for _, p := range u.Pools {
			if p.Available != p.Capacity || p.Waiting != 0 {
				t.Fatal("pool leak")
			}
		}
	}
}

func TestMultiRollingRestart(t *testing.T) {
	d := deploy(t, 16, "")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	var ticks, jobs atomic.Int32
	start(t, Worker{Client: d.cli, ID: "rolling", Credits: 2, Handlers: map[string]Handler{
		"tick": func(context.Context, Invocation) (Outcome, error) {
			ticks.Add(1)
			return CompletionNext(uint64(time.Now().Add(2*time.Second).UnixMilli()), false, nil), nil
		},
		"done": func(context.Context, Invocation) (Outcome, error) { jobs.Add(1); return Completed(), nil },
	}})
	monitors := make(map[uint32]string)
	for i := 1000; len(monitors) < 16; i++ {
		mid := id(i)
		shard := dataShard(16, "", mid)
		if _, ok := monitors[shard]; ok {
			continue
		}
		m := Monitor{&v1.MonitorSpec{Id: mid, Work: &v1.WorkPayload{Kind: "tick"}, Execution: execution(), Enabled: true, CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_CONTINUE, Cadence: &v1.MonitorSpec_CompletionDriven{CompletionDriven: &v1.CompletionDrivenCadence{MinSpacingMs: 10}}}}
		r, e := d.cli.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
		must(t, e)
		if r.Position.ShardId != shard {
			t.Fatal("cross-language shard mismatch")
		}
		monitors[shard] = mid
	}
	eventually(t, func() bool { return ticks.Load() >= 16 })
	var submitted, reads atomic.Int32
	stop := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		for i := 1; ; i++ {
			select {
			case <-stop:
				result <- nil
				return
			default:
			}
			_, err := d.cli.Submit(ctx, job(10000+i, "done"))
			if err != nil {
				result <- fmt.Errorf("submit %d: %w", i, err)
				return
			}
			submitted.Add(1)
			m, e := d.cli.GetMonitor(ctx, &v1.GetMonitorRequest{Id: monitors[uint32(i%16+1)]})
			if e != nil || m.GetSpec() == nil {
				result <- fmt.Errorf("read %d: %v", i, e)
				return
			}
			reads.Add(1)
			time.Sleep(15 * time.Millisecond)
		}
	}()
	for i := range 3 {
		d.stop(i, true)
		d.boot(i)
		eventual := func() bool {
			conn := d.cli.routes.seeds[i]
			top, e := v1.NewClusterServiceClient(conn).GetTopology(ctx, &v1.Empty{})
			if e != nil || top.Epoch == 0 || len(top.Shards) != 17 {
				return false
			}
			for _, mid := range monitors {
				m, e := v1.NewControlServiceClient(conn).GetMonitor(ctx, &v1.GetMonitorRequest{Id: mid, Consistency: v1.Consistency_CONSISTENCY_EVENTUAL})
				if e != nil || m.GetSpec() == nil {
					return false
				}
			}
			return true
		}
		eventually(t, eventual)
		time.Sleep(1200 * time.Millisecond)
	}
	close(stop)
	must(t, <-result)
	for _, mid := range monitors {
		m, e := d.cli.GetMonitor(ctx, &v1.GetMonitorRequest{Id: mid})
		must(t, e)
		if m.GetSpec().GetId() != mid {
			t.Fatal("monitor lost")
		}
	}
	for i := 1; i <= int(submitted.Load()); i++ {
		waitJob(t, d.cli, 10000+i, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	}
	if reads.Load() < 3 || jobs.Load() < submitted.Load() || ticks.Load() <= 16 {
		t.Fatal("insufficient live load")
	}
	t.Logf("submitted=%d reads=%d monitors=%d callbacks=%d", submitted.Load(), reads.Load(), len(monitors), ticks.Load())
}

func TestCrossShardEmit(t *testing.T) {
	d := deploy(t, 3, "")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	mid := id(1000)
	shard := dataShard(3, "", mid)
	stream, err := v1.NewWorkerServiceClient(d.cli.routes.connection(shard, "")).Session(ctx)
	must(t, err)
	must(t, stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: &v1.WorkerRegister{WorkerId: "fan", MaxCredits: 1, ShardId: shard, Kinds: []string{"fan"}}}}))
	frame, err := stream.Recv()
	must(t, err)
	if frame.GetRegistered() == nil {
		t.Fatal("registration missing")
	}
	m := Monitor{&v1.MonitorSpec{Id: mid, Work: &v1.WorkPayload{Kind: "fan"}, Execution: execution(), Enabled: true, CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_CONTINUE, Cadence: &v1.MonitorSpec_CompletionDriven{CompletionDriven: &v1.CompletionDrivenCadence{MinSpacingMs: 10}}}}
	_, err = d.cli.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
	must(t, err)
	frame, err = stream.Recv()
	must(t, err)
	dispatch := frame.GetDispatch()
	if dispatch == nil {
		t.Fatal("dispatch missing")
	}
	first, second := job(1, "queue"), job(2, "queue")
	first.ShardKey = mid
	for n := 2; dataShard(3, "", second.Id) == shard; n++ {
		second = job(n+1, "queue")
	}
	out := EmitBatch(uint64(time.Now().Add(time.Hour).UnixMilli()), []byte("page"), []Job{first, second})
	must(t, stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: &v1.WorkerComplete{LeaseId: dispatch.LeaseId, FencingToken: dispatch.FencingToken, Outcome: out.value, CreditReplenish: 1}}}))
	_, err = stream.Recv()
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "cross-shard mutation rejected" {
		t.Fatalf("unexpected stream result %v", err)
	}
	for _, j := range []Job{first, second} {
		_, err = d.cli.GetJob(ctx, &v1.GetJobRequest{Id: j.Id, ShardKey: j.ShardKey})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("non-atomic batch %v", err)
		}
	}
}

func TestUnusedRemotePoolKeepsMonitorBatch(t *testing.T) {
	d := deploy(t, 3, `
[pools.idle]
affinity_group="separate"
concurrency=1
acquire_on_charge=false
`)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	// All 64 monitors are due on one shard before a worker registers.
	top, err := v1.NewClusterServiceClient(d.cli.conn).GetTopology(ctx, &v1.Empty{})
	must(t, err)
	var shard uint32
	for _, s := range top.Shards {
		if s.ShardId != 0 && s.LeaderNodeId != top.PoolOwners["idle"] {
			shard = s.ShardId
			break
		}
	}
	if shard == 0 || top.PoolOwners["idle"] == 0 {
		t.Fatal("missing remote owner")
	}
	key := "batch"
	for n := 1; dataShard(3, key, "") != shard; n++ {
		key = id(n)
	}
	for i := 1; i <= 64; i++ {
		m := Monitor{&v1.MonitorSpec{
			Id: id(i), ShardKey: key, Work: &v1.WorkPayload{Kind: "batch"}, Execution: execution(), Enabled: true,
			CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_CONTINUE,
			Cadence:    &v1.MonitorSpec_CompletionDriven{CompletionDriven: &v1.CompletionDrivenCadence{MinSpacingMs: 10}},
		}}
		r, err := d.cli.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
		must(t, err)
		if r.Position.ShardId != shard {
			t.Fatal("misrouted monitor")
		}
	}
	stream, err := v1.NewWorkerServiceClient(d.cli.routes.connection(shard, "")).Session(ctx)
	must(t, err)
	must(t, stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: &v1.WorkerRegister{WorkerId: "batch", MaxCredits: 64, ShardId: shard, Kinds: []string{"batch"}}}}))
	frame, err := stream.Recv()
	must(t, err)
	if frame.GetRegistered() == nil {
		t.Fatal("missing registration")
	}
	var position uint64
	for range 64 {
		frame, err = stream.Recv()
		must(t, err)
		token := frame.GetDispatch().GetFencingToken()
		if token.GetShardId() != shard || token.LogIndex == 0 || (position != 0 && position != token.LogIndex) {
			t.Fatal("64 dispatches did not share a Raft entry")
		}
		position = token.LogIndex
	}
	t.Logf("64 monitors on shard %d dispatched at index %d", shard, position)
}

func TestWorkerDiscoveryIgnoresExpiredControlCredential(t *testing.T) {
	const shards = 3
	d := deployWithControl(t, shards, "", "test-current", func(dirs []string) {
		for _, dir := range dirs {
			path := filepath.Join(dir, "node.toml")
			data, err := os.ReadFile(path)
			must(t, err)
			must(t, os.WriteFile(path, append([]byte("worker_token=\"test-worker\"\n"), data...), 0600))
		}
	})
	var seeds []string
	for _, cc := range d.cli.routes.seeds {
		seeds = append(seeds, cc.Target())
	}
	connect := func(worker string) *Client {
		c, err := NewClient(Config{Seeds: seeds, WorkerToken: worker, ControlToken: "test-expired"})
		must(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := testWorker(connect("test-invalid")).Run(ctx); err != ErrInvalid {
		t.Fatalf("both credentials rejected, got %v", err)
	}
	client := connect("test-worker")
	start(t, testWorker(client))
	jobs := make(map[uint32]int)
	for i := 1; len(jobs) < shards; i++ {
		shard := dataShard(shards, "", id(i))
		if _, seen := jobs[shard]; seen {
			continue
		}
		jobs[shard] = i
		_, err := d.cli.Submit(t.Context(), job(i, "job"))
		must(t, err)
	}
	for _, i := range jobs {
		waitJob(t, d.cli, i, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	}
	if client.routes.count() != shards {
		t.Fatal("worker did not learn all shards")
	}
}
