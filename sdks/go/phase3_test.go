package takt

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestConsole(t *testing.T) {
	out := os.Getenv("TAKT_CONSOLE")
	if out == "" {
		t.Skip("set TAKT_CONSOLE to an empty metrics output directory")
	}
	must(t, os.MkdirAll(out, 0700))
	key := rand.Text()
	const shards = 16
	begin := time.Now()
	var prepare func([]string)
	if !testing.Short() && os.Getenv("TAKT_GRPC_SEED") == "" {
		prepare = func(dirs []string) {
			cmd := exec.CommandContext(t.Context(), "cargo", "test", "--release", "--locked", "-p", "takt-cluster", "--lib", "phase3_fixture", "--", "--ignored", "--nocapture")
			cmd.Dir = "../.."
			cmd.Env = append(os.Environ(), "TAKT_FIXTURE_DIRS="+strings.Join(dirs, string(os.PathListSeparator)))
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			must(t, cmd.Run())
		}
	}
	d := deployWithControl(t, shards, compound, key, prepare)
	ctx := t.Context()
	// Restored topology can predate the current metadata election. Resolve
	// each independent group just before the requests that need its leader.
	leaderFor := func(shard uint32) int {
		t.Helper()
		top, err := v1.NewClusterServiceClient(d.cli.conn).GetTopology(ctx, &v1.Empty{})
		must(t, err)
		for _, route := range top.Shards {
			if route.ShardId == shard && route.LeaderNodeId > 0 && route.LeaderNodeId <= uint64(len(d.probes)) {
				t.Logf("shard %d leader %d epoch %d", shard, route.LeaderNodeId, top.Epoch)
				return int(route.LeaderNodeId) - 1
			}
		}
		t.Fatalf("missing leader for shard %d at epoch %d", shard, top.Epoch)
		return -1
	}

	if prepare == nil {
		for i := 1; i <= shards; i++ {
			_, err := d.cli.PutPolicy(ctx, &v1.PutPolicyRequest{ShardId: uint32(i), Policy: &v1.SchedulePolicy{Name: "periodic", DefaultCadenceMs: 60000}})
			must(t, err)
		}
	}
	n := 333673
	if testing.Short() {
		n = 8192
	}
	first := 0
	if prepare != nil {
		first = n - 1
	}
	const lanes = 64
	results := make(chan error, lanes)
	for lane := range lanes {
		go func() {
			for i := first + lane; i < n; i += lanes {
				m := Monitor{&v1.MonitorSpec{Id: id(i + 1), Work: &v1.WorkPayload{Kind: []string{"sync", "inspect", "refresh"}[i%3], Payload: []byte("private-body")}, Execution: execution(), Enabled: true, CursorMode: v1.CursorUpdateMode_CURSOR_UPDATE_MODE_CONTINUE, Cadence: &v1.MonitorSpec_PolicyDriven{PolicyDriven: &v1.PolicyDrivenCadence{PolicyName: "periodic", InitialDueMs: uint64(begin.UnixMilli())}}}}
				if e := createFixture(ctx, d.cli, m); e != nil {
					results <- e
					return
				}
			}
			results <- nil
		}()
	}
	for range lanes {
		must(t, <-results)
	}
	t.Logf("prepared %d via replicated batches and %d via gRPC in %s", first, n-first, time.Since(begin))
	started := make(chan struct{})
	finish := make(chan struct{})
	var once sync.Once
	start(t, Worker{Client: d.cli, ID: "runner", Credits: 8, Handlers: map[string]Handler{
		"active": func(ctx context.Context, in Invocation) (Outcome, error) {
			_, e := in.Governor.AcquireBatch(ctx, []Demand{Scoped("left", 1)})
			if e != nil {
				return Failed("acquire"), e
			}
			once.Do(func() { close(started) })
			select {
			case <-ctx.Done():
			case <-finish:
			}
			return Completed(), nil
		},
		"fast": func(context.Context, Invocation) (Outcome, error) { return Completed(), nil },
	}})
	defer close(finish)
	active := job(n+1, "active")
	active.Execution.TimeoutMs = 600000
	_, err := d.cli.Submit(ctx, active)
	must(t, err)
	select {
	case <-started:
	case <-time.After(8 * time.Second):
		t.Fatal("no active pool grant")
	}
	_, err = d.cli.Submit(ctx, job(n+2, "fast"))
	must(t, err)
	waitJob(t, d.cli, n+2, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	queued := job(n+3, "queued")
	queued.Receipt = &v1.RequestReceiptSpec{Fingerprint: make([]byte, 32), Subject: "private-body", Actor: "private-body", SubmittedAtMs: 123}
	r, err := d.cli.Submit(ctx, queued)
	must(t, err)
	shard := r.Position.ShardId
	node := leaderFor(shard)
	root := fmt.Sprintf("/api/v1/shards/%d", shard)
	t.Logf("admin http://%s shard %d", d.probes[node], shard)
	type page struct {
		Items    []struct{ ID, Condition, Phase string }
		After    string
		Monitors int
		Missing  []uint64 `json:"missing_nodes"`
	}
	leak := regexp.MustCompile(`(?i)"[^"]*(payload|checkpoint|token|output)[^"]*"\s*:|private-body`)
	call := func(i int, path, body, auth string, want int) page {
		method := "GET"
		if body != "" {
			method = "POST"
		}
		req, err := http.NewRequestWithContext(ctx, method, "http://"+d.probes[i]+path, strings.NewReader(body))
		must(t, err)
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		req.Header.Set("Content-Type", "application/json")
		start := time.Now()
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		must(t, err)
		elapsed := time.Since(start)
		t.Log(method, path, res.StatusCode, elapsed)
		if elapsed >= 100*time.Millisecond || res.StatusCode != want || leak.Match(b) || strings.Contains(string(b), key) || res.Header.Get("X-Frame-Options") != "DENY" {
			t.Fatalf("gate failed for %s (%d)", path, res.StatusCode)
		}
		var p page
		if len(b) > 0 {
			must(t, json.Unmarshal(b, &p))
			if len(p.Missing) > 0 {
				t.Fatal("partial data")
			}
		}
		return p
	}
	read := func(path string) page { return call(node, path, "", "", 200) }
	checkConsole(t, d.probes[node])
	read("/api/v1/cluster")
	total := 0
	for i := 1; i <= shards; i++ {
		total += read(fmt.Sprintf("/api/v1/shards/%d/summary", i)).Monitors
	}
	if total != n {
		t.Fatalf("count %d", total)
	}
	monitors := read(root + "/monitors?limit=200")
	if len(monitors.Items) != 200 || monitors.After == "" {
		t.Fatal("first page")
	}
	next := read(root + "/monitors?limit=1&after=" + monitors.After)
	if len(next.Items) != 1 || next.Items[0].ID == monitors.Items[0].ID {
		t.Fatal("cursor")
	}
	read(root + "/monitors?kind=absent")
	read(root + "/jobs?kind=queued&phase=scheduled")
	read(root + "/requests")
	read(root + "/requests/" + queued.Id)
	if len(read("/api/v1/workers").Items) == 0 || len(read("/api/v1/governor/pools").Items) == 0 {
		t.Fatal("empty live data")
	}
	call(node, root+"/monitors?limit=201", "", "", 400)
	call(node, root+"/dispatch", "{}", "", 401)
	call(node, root+"/snapshot", "{}", "incorrect", 401)
	call((node+1)%3, root+"/dispatch", `{"enabled":false}`, key, 409)
	call(node, root+"/dispatch", `{"enabled":false}`, key, 200)
	call(node, root+"/dispatch", `{"enabled":true}`, key, 200)
	path := root + "/monitors/" + monitors.Items[0].ID
	call(node, path+"/pause", "{}", key, 200)
	if read(root + "/monitors?limit=1").Items[0].Condition != "Paused" {
		t.Fatal("pause failed")
	}
	call(node, path+"/resume", "{}", key, 200)
	if read(root + "/monitors?limit=1").Items[0].Condition != "Active" {
		t.Fatal("resume failed")
	}
	call(node, root+"/jobs/"+queued.Id+"/cancel", "{}", key, 200)
	if len(read(root+"/jobs?kind=queued&phase=cancelled").Items) != 1 {
		t.Fatal("cancel failed")
	}
	call(node, root+"/snapshot", "{}", key, 202)
	time.Sleep(500 * time.Millisecond)
	for i := range 3 {
		metrics := d.metrics(i)
		if strings.Contains(metrics, key) || strings.Contains(metrics, "private-body") {
			t.Fatal("metrics disclosure")
		}
		must(t, os.WriteFile(filepath.Join(out, fmt.Sprintf("%d.prom", i+1)), []byte(metrics), 0600))
	}
	if wait := os.Getenv("TAKT_UI_WAIT"); wait != "" {
		duration, err := time.ParseDuration(wait)
		must(t, err)
		time.Sleep(duration)
	}
	meta := leaderFor(0)
	call(meta, fmt.Sprintf("/api/v1/nodes/%d/drain", (meta+1)%len(d.probes)+1), "{}", key, 204)
}

// Verify the contents of the daemon response without a frontend dev server.
func checkConsole(t *testing.T, addr string) {
	t.Helper()
	get := func(path, mime string, code int) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+path, nil)
		must(t, err)
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		must(t, err)
		if res.StatusCode != code || !strings.HasPrefix(res.Header.Get("Content-Type"), mime) {
			t.Fatalf("bad resource %s", path)
		}
		if code == 200 && (!strings.Contains(res.Header.Get("Content-Security-Policy"), "connect-src 'self'") || res.Header.Get("X-Content-Type-Options") != "nosniff") {
			t.Fatal("security headers")
		}
		if strings.HasPrefix(path, "/assets/") && code == 200 && !strings.Contains(res.Header.Get("Cache-Control"), "immutable") {
			t.Fatal("missing cache policy")
		}
		return string(b)
	}
	index := get("/", "text/html", 200)
	for _, path := range []string{"/monitors", "/jobs", "/governor", "/workers"} {
		if get(path, "text/html", 200) != index {
			t.Fatal("SPA fallback")
		}
	}
	get("/api/v1/unknown", "", 404)
	get("/assets/missing.js", "", 404)
	assets := regexp.MustCompile(`(?:src|href)="([^"]+)"`).FindAllStringSubmatch(index, -1)
	if len(assets) < 2 {
		t.Fatal("no assets")
	}
	for _, a := range assets {
		if !strings.HasPrefix(a[1], "/assets/") {
			t.Fatal("non-local resource")
		}
		mime := "text/javascript"
		if strings.HasSuffix(a[1], ".css") {
			mime = "text/css"
		}
		data := get(a[1], mime, 200)
		if regexp.MustCompile(`(?i)(url\(|@import |fetch\(|import\()[ '"\x60]*(https?:)?//`).MatchString(data) || strings.Contains(data, "localStorage") || strings.Contains(data, "sessionStorage") {
			t.Fatal("external resource or persistent storage")
		}
	}
}

// A failed create can still have committed. Reconcile against the serving
// leader before repeating the create-only CAS. Never update an existing row.
func createFixture(ctx context.Context, c *Client, m Monitor) error {
	_, err := c.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
	if err == nil {
		return nil
	}
	for range 20 {
		time.Sleep(100 * time.Millisecond)
		v, readErr := c.GetMonitor(ctx, &v1.GetMonitorRequest{Id: m.Id, Consistency: v1.Consistency_CONSISTENCY_LINEARIZABLE})
		if readErr == nil {
			if proto.Equal(v.Spec, m.MonitorSpec) {
				return nil
			}
			return fmt.Errorf("seed definition mismatch")
		}
		if status.Code(readErr) == codes.NotFound {
			_, err = c.Upsert(ctx, m, 0, UpdateApplyWhenIdle)
			if err == nil {
				return nil
			}
		}
	}
	return err
}
