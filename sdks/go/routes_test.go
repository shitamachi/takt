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
	"google.golang.org/grpc/status"
)

type scriptedTopology struct {
	v1.UnimplementedClusterServiceServer
	attempts  atomic.Int32
	endpoints []string
	final     codes.Code
}

func (s *scriptedTopology) WatchTopology(_ *v1.WatchTopologyRequest, stream grpc.ServerStreamingServer[v1.ClusterTopology]) error {
	switch s.attempts.Add(1) {
	case 1:
		return status.Error(codes.Unavailable, "transient")
	case 2:
		return nil // EOF
	}
	send := func(epoch, id uint64) error {
		return stream.Send(testTopology(s.endpoints[0], s.endpoints[1], epoch, id))
	}
	if err := send(5, 1); err != nil {
		return err
	}
	if err := send(3, 2); err != nil {
		return err
	} // stale
	if s.final != codes.OK {
		return status.Error(s.final, "watch disabled")
	}
	if err := send(7, 2); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func TestWatchRequiresNewLeader(t *testing.T) {
	for _, code := range []codes.Code{codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated, codes.OK} {
		t.Run(code.String(), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			must(t, err)
			svc := &scriptedTopology{endpoints: []string{listener.Addr().String(), "127.0.0.1:0"}, final: code}
			server := grpc.NewServer()
			v1.RegisterClusterServiceServer(server, svc)
			go server.Serve(listener)
			defer server.Stop()
			client, err := NewClient(Config{Seeds: svc.endpoints})
			must(t, err)
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			client.routes.learn(testTopology(svc.endpoints[0], svc.endpoints[1], 4, 1))
			changed := client.routes.waitChange()
			done := make(chan struct{})
			go func() {
				defer close(done)
				client.routes.watchShared(ctx)
			}()
			select {
			case <-changed:
				if code != codes.OK || client.routes.current() == client.conn {
					t.Fatal("only a newer leader should cancel the session")
				}
				cancel()
				<-done
			case <-done:
				if code == codes.OK || client.routes.current() != client.conn {
					t.Fatal("unexpected topology after watch ended")
				}
			}
			if svc.attempts.Load() != 3 || ctx.Err() == context.DeadlineExceeded {
				t.Fatal("unexpected watch attempts", svc.attempts.Load(), ctx.Err())
			}
		})
	}
}

func TestDelayedDiscoveryCannotUndoNewerRedirect(t *testing.T) {
	client, err := NewClient(Config{Seeds: []string{"127.0.0.1:19001", "127.0.0.1:19002"}})
	must(t, err)
	defer client.Close()

	// Learn initial topology at epoch 10 with 4 shards.
	client.routes.learn(&v1.ClusterTopology{
		Epoch:       10,
		TotalShards: 4,
		Nodes: []*v1.NodeInfo{
			{NodeId: 1, ClientAddr: "127.0.0.1:19001"},
			{NodeId: 2, ClientAddr: "127.0.0.1:19002"},
		},
		Shards: []*v1.ShardRoute{
			{ShardId: 1, LeaderNodeId: 1},
			{ShardId: 2, LeaderNodeId: 1},
		},
		PoolOwners: map[string]uint64{"shared": 1},
	})

	// Receive newer redirects at epoch 15 for shard 2 and pool "shared".
	if !client.routes.accept(&leaderHint{shard: 2, addr: "127.0.0.1:19002", epoch: 15}, "") {
		t.Fatal("expected shard redirect to be accepted")
	}
	if !client.routes.accept(&leaderHint{shard: 2, addr: "127.0.0.1:19002", epoch: 15}, "shared") {
		t.Fatal("expected pool redirect to be accepted")
	}

	// A delayed topology snapshot at epoch 12 must NOT overwrite shard 2 or pool "shared",
	// while still updating shard 1.
	client.routes.learn(&v1.ClusterTopology{
		Epoch:       12,
		TotalShards: 4,
		Nodes: []*v1.NodeInfo{
			{NodeId: 1, ClientAddr: "127.0.0.1:19001"},
			{NodeId: 2, ClientAddr: "127.0.0.1:19002"},
		},
		Shards: []*v1.ShardRoute{
			{ShardId: 1, LeaderNodeId: 2},
			{ShardId: 2, LeaderNodeId: 1},
		},
		PoolOwners: map[string]uint64{"shared": 1},
	})

	if got := client.routes.connection(1, "").Target(); got != "127.0.0.1:19002" {
		t.Fatalf("shard 1 should advance to node 2, got %s", got)
	}
	if got := client.routes.connection(2, "").Target(); got != "127.0.0.1:19002" {
		t.Fatalf("shard 2 redirect at epoch 15 must not roll back, got %s", got)
	}
	if got := client.routes.connection(2, "shared").Target(); got != "127.0.0.1:19002" {
		t.Fatalf("pool redirect at epoch 15 must not roll back, got %s", got)
	}

	// Single-shard shortcuts must return ErrRoutingRequired on multi-shard topology.
	ctx := t.Context()
	if _, err := client.Put(ctx, Policy{&v1.SchedulePolicy{Name: "p"}}); err != ErrRoutingRequired {
		t.Fatalf("Put got %v, want ErrRoutingRequired", err)
	}
	if _, err := client.Job(ctx, id(1)); err != ErrRoutingRequired {
		t.Fatalf("Job got %v, want ErrRoutingRequired", err)
	}
	if err := client.Cancel(ctx, id(1)); err != ErrRoutingRequired {
		t.Fatalf("Cancel got %v, want ErrRoutingRequired", err)
	}
	if _, err := client.Monitor(ctx, id(1)); err != ErrRoutingRequired {
		t.Fatalf("Monitor got %v, want ErrRoutingRequired", err)
	}
}

type mockGovClient struct {
	v1.GovernorServiceClient
	reported atomic.Int32
}

func (m *mockGovClient) ReportCall(_ context.Context, req *v1.ReportCallRequest, _ ...grpc.CallOption) (*v1.Empty, error) {
	if req.Pool == "bad" {
		return nil, ErrInvalid
	}
	m.reported.Add(1)
	return &v1.Empty{}, nil
}

func TestReportAllDoesNotStrandRemainingGrants(t *testing.T) {
	mock := &mockGovClient{}
	gov := &GovernorClient{rpc: mock, id: 1}
	err := gov.ReportAll(t.Context(), []Grant{
		{Pool: "bad", ticket: 1},
		{Pool: "good-1", ticket: 2},
		{Pool: "good-2", ticket: 3},
	}, CallHealthy)
	if err != ErrInvalid {
		t.Fatalf("got %v, want ErrInvalid", err)
	}
	if mock.reported.Load() != 2 {
		t.Fatalf("reported %d remaining grants, want 2", mock.reported.Load())
	}
}
