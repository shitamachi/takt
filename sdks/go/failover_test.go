package takt

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
)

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
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	r := &testReplica{changed: make(chan struct{}), registered: make(chan uint32, 128)}
	s := grpc.NewServer()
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
