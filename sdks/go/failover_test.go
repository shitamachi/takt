package takt

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type testSession func(grpc.BidiStreamingServer[v1.WorkerFrame, v1.EngineFrame], *v1.WorkerRegister) error

// The old leader remains healthy throughout a move. A worker relying on
// transport errors instead of the topology notification will never reconnect.
type testReplica struct {
	v1.UnimplementedClusterServiceServer
	v1.UnimplementedWorkerServiceServer
	top        atomic.Pointer[v1.ClusterTopology]
	changed    chan struct{}
	watches    atomic.Int32
	sessions   atomic.Int32
	registered chan uint32
	session    testSession
}

func (r *testReplica) GetTopology(context.Context, *v1.Empty) (*v1.ClusterTopology, error) {
	return r.top.Load(), nil
}

func (r *testReplica) WatchTopology(_ *v1.WatchTopologyRequest, stream grpc.ServerStreamingServer[v1.ClusterTopology]) error {
	r.watches.Add(1)
	select {
	case <-stream.Context().Done():
		return nil
	case <-r.changed:
		if err := stream.Send(r.top.Load()); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func (r *testReplica) Session(stream grpc.BidiStreamingServer[v1.WorkerFrame, v1.EngineFrame]) error {
	frame, err := stream.Recv()
	if err != nil {
		return err
	}
	r.sessions.Add(1)
	reg := frame.GetRegister()
	if r.session != nil {
		return r.session(stream, reg)
	}
	registered := &v1.EngineRegistered{ShardId: reg.GetShardId(), HeartbeatIntervalMs: 100}
	if err := stream.Send(&v1.EngineFrame{Payload: &v1.EngineFrame_Registered{Registered: registered}}); err != nil {
		return err
	}
	first := true
	for {
		f, err := stream.Recv()
		if err != nil {
			return err
		}
		if f.GetDrain() != nil {
			return nil
		}
		if first {
			// Wait for a heartbeat to prove the client accepted Registered.
			select {
			case r.registered <- reg.GetShardId():
			case <-stream.Context().Done():
				return nil
			}
			first = false
		}
		if err := stream.Send(heartbeatAck()); err != nil {
			return err
		}
	}
}

func startReplica(t *testing.T) (string, *testReplica, *grpc.Server) {
	t.Helper()
	return startReplicaWithSession(t, nil)
}

func startReplicaWithSession(t *testing.T, session testSession, opts ...grpc.ServerOption) (string, *testReplica, *grpc.Server) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	r := &testReplica{changed: make(chan struct{}), registered: make(chan uint32, 128), session: session}
	s := grpc.NewServer(opts...)
	v1.RegisterClusterServiceServer(s, r)
	v1.RegisterWorkerServiceServer(s, r)
	go s.Serve(l)
	t.Cleanup(s.Stop)
	return l.Addr().String(), r, s
}

func testTopology(a, b string, epoch uint64, leaders ...uint64) *v1.ClusterTopology {
	top := &v1.ClusterTopology{TotalShards: uint32(len(leaders)), Epoch: epoch, Nodes: []*v1.NodeInfo{{NodeId: 1, ClientAddr: a}, {NodeId: 2, ClientAddr: b}}}
	for i, id := range leaders {
		top.Shards = append(top.Shards, &v1.ShardRoute{ShardId: uint32(i + 1), LeaderNodeId: id})
	}
	return top
}

func TestTopologyUsesFreshestReachableSeed(t *testing.T) {
	// Single-shard deployments have no shard 0. Each subtest starts
	// with the first endpoint cached as the current leader.
	for _, state := range []string{"stale", "offline", "invalid"} {
		t.Run(state, func(t *testing.T) {
			a, old, server := startReplica(t)
			b, current, _ := startReplica(t)
			old.top.Store(testTopology(a, b, 10, 1))
			current.top.Store(testTopology(a, b, 10, 1))
			client, err := NewClient(Config{Seeds: []string{a, b}})
			must(t, err)
			defer client.Close()
			switch state {
			case "offline":
				server.Stop()
			case "invalid":
				old.top.Store(&v1.ClusterTopology{Epoch: 12, TotalShards: 129})
			}
			current.top.Store(testTopology(a, b, 11, 2))
			top, err := client.Topology(t.Context())
			must(t, err)
			if top.Epoch != 11 || client.routes.current().Target() != b {
				t.Fatalf("expected epoch 11 on second seed, got %d on %s", top.Epoch, client.routes.current().Target())
			}
		})
	}
}

func testWorker(c *Client) Worker {
	return Worker{Client: c, ID: "test", Credits: 1, Handlers: map[string]Handler{
		"job": func(context.Context, Invocation) (Outcome, error) { return Completed(), nil },
	}}
}

func TestWorkerCancelDuringHandshake(t *testing.T) {
	l, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	must(t, err)
	defer l.Close()
	client, err := NewClient(Config{Address: l.Addr().String()})
	must(t, err)
	defer client.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testWorker(client).Run(ctx) }()
	// Accept TCP but never finish the HTTP/2 handshake.
	must(t, l.SetDeadline(time.Now().Add(3*time.Second)))
	peer, err := l.Accept()
	must(t, err)
	defer peer.Close()
	cancel()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(time.Second):
		t.Fatal("worker did not cancel pending registration")
	}
}

func TestSharedWatchMovesOnlyAffectedSessions(t *testing.T) {
	const shards = 16
	a, first, _ := startReplica(t)
	b, second, _ := startReplica(t)
	leaders := make([]uint64, shards)
	for i := range leaders {
		leaders[i] = 1
	}
	publish := func(epoch uint64) {
		top := testTopology(a, b, epoch, leaders...)
		first.top.Store(top)
		second.top.Store(top)
	}
	publish(1)
	client, err := NewClient(Config{Seeds: []string{a, b}})
	must(t, err)
	defer client.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- testWorker(client).Run(ctx) }()
	await := func(r *testReplica, from uint32) {
		t.Helper()
		seen := make(map[uint32]bool)
		timeout := time.After(3 * time.Second)
		for i := from; i <= shards; i++ {
			select {
			case id := <-r.registered:
				if id < from || id > shards || seen[id] {
					t.Fatalf("unexpected registration for shard %d", id)
				}
				seen[id] = true
			case err := <-done:
				t.Fatalf("worker stopped before all registrations: %v", err)
			case <-timeout:
				t.Fatalf("only %d of %d sessions registered", len(seen), shards-from+1)
			}
		}
	}
	await(first, 1)
	for i := 1; i < shards; i++ {
		leaders[i] = 2
	}
	publish(2)
	close(first.changed)
	await(second, 2)
	cancel()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("worker drain timed out")
	}
	if first.sessions.Load() != shards || second.sessions.Load() != shards-1 || first.watches.Load()+second.watches.Load() != 1 {
		t.Fatalf("sessions %d/%d, watches %d/%d", first.sessions.Load(), second.sessions.Load(), first.watches.Load(), second.watches.Load())
	}
}

func TestWorkerFollowsPostRegistrationRedirect(t *testing.T) {
	b, current, _ := startReplica(t)
	raw, err := proto.Marshal(&v1.LeaderRedirect{LeaderAddr: b, LeaderNodeId: 2, ShardId: 1, TopologyEpoch: 11})
	must(t, err)
	a, old, _ := startReplicaWithSession(t, func(st grpc.BidiStreamingServer[v1.WorkerFrame, v1.EngineFrame], reg *v1.WorkerRegister) error {
		if err := st.Send(&v1.EngineFrame{Payload: &v1.EngineFrame_Registered{Registered: &v1.EngineRegistered{ShardId: reg.ShardId, HeartbeatIntervalMs: 100}}}); err != nil {
			return err
		}
		st.SetTrailer(metadata.Pairs("takt-redirect-bin", string(raw)))
		return status.Error(codes.FailedPrecondition, "not leader")
	})
	// Discovery lags the stream's final status. Only its trailer knows
	// the new leader and the next refresh must not undo the newer epoch.
	old.top.Store(testTopology(a, b, 10, 1))
	current.top.Store(old.top.Load())
	client, err := NewClient(Config{Seeds: []string{a, b}})
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	start(t, testWorker(client))
	select {
	case <-current.registered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker ignored redirect from the established stream")
	}
	if old.sessions.Load() != 1 || current.sessions.Load() != 1 {
		t.Fatalf("unexpected registrations %d/%d", old.sessions.Load(), current.sessions.Load())
	}
}

func TestRegistrationDeadlineRetriesSilentPeer(t *testing.T) {
	addr, r, _ := startReplicaWithSession(t, func(st grpc.BidiStreamingServer[v1.WorkerFrame, v1.EngineFrame], _ *v1.WorkerRegister) error {
		<-st.Context().Done()
		return nil
	})
	r.top.Store(testTopology(addr, addr, 1, 1))
	client, err := NewClient(Config{Seeds: []string{addr}})
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	start(t, testWorker(client))
	eventually(t, func() bool { return r.sessions.Load() >= 2 })
}

func TestRegisteredShardMustMatchRequest(t *testing.T) {
	addr, r, _ := startReplicaWithSession(t, func(st grpc.BidiStreamingServer[v1.WorkerFrame, v1.EngineFrame], _ *v1.WorkerRegister) error {
		return st.Send(&v1.EngineFrame{Payload: &v1.EngineFrame_Registered{Registered: &v1.EngineRegistered{ShardId: 2, HeartbeatIntervalMs: 100}}})
	})
	r.top.Store(testTopology(addr, addr, 1, 1))
	client, err := NewClient(Config{Seeds: []string{addr}})
	must(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := testWorker(client).Run(ctx); err != ErrInvalid || r.sessions.Load() != 1 {
		t.Fatalf("unexpected result %v after %d registrations", err, r.sessions.Load())
	}
}

func TestWorkerDiscoveryUsesOwnCredentialForWatch(t *testing.T) {
	watched := make(chan bool, 1)
	check := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if info.FullMethod == v1.ClusterService_WatchTopology_FullMethodName {
			values := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
			watched <- len(values) == 1 && values[0] == "Bearer test-worker"
		}
		return next(srv, stream)
	})
	addr, r, _ := startReplicaWithSession(t, nil, check)
	r.top.Store(testTopology(addr, addr, 1, 1))
	client, err := NewClient(Config{Seeds: []string{addr}, ControlToken: "test-expired", WorkerToken: "test-worker"})
	must(t, err)
	t.Cleanup(func() { _ = client.Close() })
	start(t, testWorker(client))
	select {
	case ok := <-watched:
		if !ok {
			t.Fatal("watch used the wrong credential")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start a topology watch")
	}
}

func TestDeniedDiscoveryOutranksStandaloneHint(t *testing.T) {
	reject := func(code codes.Code) grpc.ServerOption {
		return grpc.UnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
			return nil, status.Error(code, "unavailable")
		})
	}
	a, denied, _ := startReplicaWithSession(t, nil, reject(codes.PermissionDenied))
	b, standalone, _ := startReplicaWithSession(t, nil, reject(codes.Unimplemented))
	client, err := NewClient(Config{Seeds: []string{a, b}})
	must(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := testWorker(client).Run(ctx); err != ErrInvalid || denied.sessions.Load()+standalone.sessions.Load() != 0 {
		t.Fatalf("unexpected partial discovery, worker returned %v", err)
	}
}
