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
		return stream.Send(&v1.ClusterTopology{Epoch: epoch,
			Nodes:  []*v1.NodeInfo{{NodeId: 1, ClientAddr: s.endpoints[0]}, {NodeId: 2, ClientAddr: s.endpoints[1]}},
			Shards: []*v1.ShardRoute{{ShardId: 1, LeaderNodeId: id}}})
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
	return send(7, 2)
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
			client.routes.watch(ctx, client.conn, cancel, 1)
			if svc.attempts.Load() != 3 || ctx.Err() == context.DeadlineExceeded {
				t.Fatal("unexpected watch attempts", svc.attempts.Load(), ctx.Err())
			}
			changed := code == codes.OK
			if changed != (ctx.Err() == context.Canceled) || changed != (client.routes.current() != client.conn) {
				t.Fatal("only a newer leader should cancel the session")
			}
		})
	}
}
