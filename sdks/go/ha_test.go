package takt

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func endpoints(t *testing.T, n int) []string {
	var result []string
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		defer l.Close()
		result = append(result, l.Addr().String())
	}
	return result
}

// Build ephemeral peer credentials. No keys leave the temporary directory.
func peerTLS(t *testing.T) string {
	dir := t.TempDir()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	start := time.Now().Add(-time.Minute)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: start, NotAfter: start.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	must(t, err)
	peer, private, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	cert := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: start, NotAfter: start.Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	leaf, err := x509.CreateCertificate(rand.Reader, cert, ca, peer, key)
	must(t, err)
	pk, err := x509.MarshalPKCS8PrivateKey(private)
	must(t, err)
	save := func(name, kind string, b []byte) string {
		path := filepath.Join(dir, name)
		must(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: b}), 0600))
		return path
	}
	return fmt.Sprintf("tls_ca=%q\ntls_cert=%q\ntls_key=%q", save("ca", "CERTIFICATE", caDER), save("leaf", "CERTIFICATE", leaf), save("key", "PRIVATE KEY", pk))
}
func TestLeaderKill(t *testing.T) {
	binary := daemon(t)
	addresses := endpoints(t, 6)
	seeds := addresses[:3]
	members := ""
	for i, a := range seeds {
		members += fmt.Sprintf("{id=%d,client_addr=%q,raft_addr=%q},", i+1, a, addresses[i+3])
	}
	peerSettings := peerTLS(t)
	nodes := map[string]*exec.Cmd{}
	for i, a := range seeds {
		dir := t.TempDir()
		cfg := filepath.Join(dir, "node.toml")
		must(t, os.WriteFile(cfg, []byte(fmt.Sprintf(`grpc_addr=%q
http_addr="127.0.0.1:0"
[cluster]
node_id=%d
cluster_id="test"
bootstrap_node=1
listen=%q
forwarding=%t
members=[%s]
%s
`, a, i+1, addresses[i+3], i == 2, members, peerSettings)), 0600))
		cmd := exec.Command(binary, "--config", cfg)
		cmd.Dir = dir
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		must(t, cmd.Start())
		nodes[a] = cmd
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Second)
	defer cancel()
	c, err := NewClient(Config{Seeds: seeds})
	must(t, err)
	t.Cleanup(func() { _ = c.Close() })
	eventually(t, func() bool {
		c.routes.refresh(ctx)
		c.routes.mu.RLock()
		defer c.routes.mu.RUnlock()
		return c.routes.epoch > 0
	})
	leader := c.routes.current()
	t.Log("elected", leader.Target())
	for _, cc := range c.routes.seeds {
		if cc == leader {
			continue
		}
		eventually(t, func() bool {
			var header metadata.MD
			top, e := v1.NewClusterServiceClient(cc).GetTopology(ctx, &v1.Empty{}, grpc.Header(&header))
			return e == nil && len(header.Get("x-takt-topology-epoch")) == 1 && top.Shards[0].LeaderNodeId != 0
		})
		stream, err := v1.NewWorkerServiceClient(cc).Session(ctx)
		must(t, err)
		_, err = stream.Recv()
		if h := redirect(stream.Trailer()); status.Code(err) != codes.FailedPrecondition || h == nil || h.addr != leader.Target() {
			t.Fatal("missing worker redirect")
		}
		_, err = v1.NewGovernorServiceClient(cc).GetPoolUsage(ctx, &v1.Empty{})
		if h, ok := err.(*leaderHint); !ok || h.addr != leader.Target() {
			t.Fatal("missing governor redirect", err)
		}
	}
	top, err := v1.NewClusterServiceClient(leader).GetTopology(ctx, &v1.Empty{})
	must(t, err)
	initialTerm := top.Shards[0].Term
	type delivery struct {
		Invocation
		at time.Time
	}
	started := make(chan delivery, 32)
	start(t, Worker{ID: "continuous", Client: c, Credits: 4, Handlers: map[string]Handler{"run": func(ctx context.Context, i Invocation) (Outcome, error) {
		started <- delivery{i, time.Now()}
		if i.Governor.token.Term == initialTerm {
			<-ctx.Done()
		}
		return Completed(), nil
	}}})
	for i := 1; i <= 12; i++ {
		_, err = c.Submit(ctx, job(i, "run"))
		must(t, err)
	}
	var old []Invocation
	for range 4 {
		select {
		case x := <-started:
			old = append(old, x.Invocation)
		case <-ctx.Done():
			t.Fatal("no dispatch")
		}
	}
	for _, cc := range c.routes.seeds {
		if cc == leader {
			continue
		}
		raw := v1.NewControlServiceClient(cc)
		_, err = raw.GetJob(ctx, &v1.GetJobRequest{Id: id(1)})
		if cc.Target() == seeds[2] {
			must(t, err)
			limited := metadata.AppendToOutgoingContext(ctx, "x-takt-forward-hop", "1")
			if _, err = raw.GetJob(limited, &v1.GetJobRequest{Id: id(1)}); err == nil {
				t.Fatal("second hop allowed")
			}
		} else if h, ok := err.(*leaderHint); !ok || h.addr != leader.Target() {
			t.Fatal("missing control redirect", err)
		}
		_, err = raw.GetJob(ctx, &v1.GetJobRequest{Id: id(1), Consistency: v1.Consistency_CONSISTENCY_EVENTUAL})
		must(t, err)
	}
	var elapsed time.Duration
	killed := time.Now()
	cmd := nodes[leader.Target()]
	must(t, cmd.Process.Kill())
	_ = cmd.Wait()
	_, err = c.Submit(ctx, job(13, "run"))
	must(t, err)
	select {
	case next := <-started:
		elapsed = next.at.Sub(killed)
		if next.Governor.token.Term <= old[0].Governor.token.Term {
			t.Fatal("stale dispatch")
		}
	case <-ctx.Done():
		t.Fatal("no recovery")
	}
	t.Log("SIGKILL to first new-term dispatch", elapsed)
	if elapsed >= 3*time.Second {
		t.Fatal("slow failover")
	}
	for _, x := range old {
		stream, e := v1.NewWorkerServiceClient(c.routes.current()).Session(ctx)
		must(t, e)
		must(t, stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: &v1.WorkerRegister{WorkerId: "late", MaxCredits: 1, ShardId: 1, Kinds: []string{"unused"}}}}))
		_, e = stream.Recv()
		must(t, e)
		must(t, stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: &v1.WorkerComplete{LeaseId: x.LeaseID, FencingToken: x.Governor.token, Outcome: Completed().value, CreditReplenish: 1}}}))
		_, e = stream.Recv()
		if status.Code(e) != codes.FailedPrecondition {
			t.Fatal("stale completion", status.Code(e))
		}
	}
	for i := 1; i <= 13; i++ {
		waitJob(t, c, i, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	}
}

func TestSeededStandaloneSession(t *testing.T) {
	_, addr, _ := launchWith(t, "worker_token=\"test-session\"\n")
	connect := func(token string) *Client {
		c, err := NewClient(Config{Seeds: []string{addr}, WorkerToken: token})
		must(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	seen := make(chan struct{}, 2)
	worker := Worker{Client: connect("invalid"), ID: "seeded", Credits: 1, Handlers: map[string]Handler{
		"complete": func(context.Context, Invocation) (Outcome, error) { return Completed(), nil },
		"wait": func(ctx context.Context, _ Invocation) (Outcome, error) {
			seen <- struct{}{}
			<-ctx.Done()
			return Completed(), nil
		},
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := worker.Run(ctx); err != ErrInvalid || ctx.Err() != nil {
		t.Fatal("worker authentication did not fail promptly", err)
	}
	c := connect("test-session")
	worker.Client = c
	start(t, worker)
	_, err := c.Submit(t.Context(), job(30, "complete"))
	must(t, err)
	waitJob(t, c, 30, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	_, err = c.Submit(t.Context(), job(31, "wait"))
	must(t, err)
	select {
	case <-seen:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not receive the job")
	}
	must(t, c.Cancel(t.Context(), id(31)))
	waitJob(t, c, 31, v1.JobPhase_JOB_PHASE_CANCELLED)
}

func TestSupersededSessionStopsReconnecting(t *testing.T) {
	ctl, addr, _ := launch(t)
	// Seeds enables the automatic reconnect path even for one endpoint.
	client, err := NewClient(Config{Seeds: []string{addr}})
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = ctl.Submit(ctx, job(1, "job"))
	must(t, err)
	first := testWorker(client)
	started := make(chan struct{}, 1)
	first.Handlers["job"] = func(ctx context.Context, _ Invocation) (Outcome, error) {
		select {
		case started <- struct{}{}:
		case <-ctx.Done():
		}
		<-ctx.Done()
		return Completed(), nil
	}
	done := make(chan error, 1)
	go func() { done <- first.Run(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first worker did not enter the handler")
	}
	start(t, testWorker(client))
	select {
	case err := <-done:
		if err != ErrSuperseded {
			t.Fatalf("old worker returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("old worker tried to reclaim the session")
	}
	waitJob(t, ctl, 1, v1.JobPhase_JOB_PHASE_SUCCEEDED)
	view, err := ctl.Job(ctx, id(1))
	must(t, err)
	if view.Summary.LastAttempt != 2 || view.Summary.Failures != 0 {
		t.Fatalf("expected one takeover, got %d attempts, %d failures", view.Summary.LastAttempt, view.Summary.Failures)
	}
}
