package takt

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type leaderHint struct {
	addr  string
	epoch uint64
}

func (*leaderHint) Error() string { return "not leader" }
func redirect(md metadata.MD) *leaderHint {
	for _, raw := range md.Get("takt-redirect-bin") {
		var h v1.LeaderRedirect
		if proto.Unmarshal([]byte(raw), &h) == nil && h.ShardId == 1 {
			return &leaderHint{h.LeaderAddr, h.TopologyEpoch}
		}
	}
	return nil
}

// The configured seeds are also the allow-list for sending credentials.
type routes struct {
	ha     bool
	seeds  []*grpc.ClientConn
	mu     sync.RWMutex
	epoch  uint64
	leader *grpc.ClientConn
}

func NewClient(c Config) (*Client, error) {
	r := &routes{ha: len(c.Seeds) > 0}
	seeds := c.Seeds
	if !r.ha {
		seeds = []string{c.Address}
	}
	for _, addr := range seeds {
		c.Address = addr
		cc, err := dial(c)
		if err != nil {
			_ = r.close()
			return nil, err
		}
		r.seeds = append(r.seeds, cc)
	}
	r.leader = r.seeds[0]
	if r.ha {
		r.refresh(context.Background())
	}
	return &Client{v1.NewControlServiceClient(r), r.current(), r}, nil
}
func (r *routes) close() error {
	var err error
	for _, cc := range r.seeds {
		err = errors.Join(err, cc.Close())
	}
	return err
}
func (r *routes) current() *grpc.ClientConn { r.mu.RLock(); defer r.mu.RUnlock(); return r.leader }
func (r *routes) accept(addr string, epoch uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if epoch < r.epoch {
		return false
	}
	for _, cc := range r.seeds {
		if cc.Target() == addr {
			r.epoch = epoch
			r.leader = cc
			return true
		}
	}
	return false
}
func (r *routes) learn(t *v1.ClusterTopology) string {
	for _, s := range t.GetShards() {
		if s.ShardId == 1 && s.LeaderNodeId != 0 {
			for _, n := range t.Nodes {
				if n.NodeId == s.LeaderNodeId && r.accept(n.ClientAddr, t.Epoch) {
					return n.ClientAddr
				}
			}
		}
	}
	return ""
}
func (r *routes) refresh(ctx context.Context) {
	query, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	done := make(chan struct{}, len(r.seeds))
	for _, cc := range r.seeds {
		go func() {
			top, _ := v1.NewClusterServiceClient(cc).GetTopology(query, &v1.Empty{})
			r.learn(top)
			done <- struct{}{}
		}()
	}
	for range r.seeds {
		select {
		case <-done:
		case <-query.Done():
			return
		}
	}
}
func (r *routes) watch(ctx context.Context, cc *grpc.ClientConn, cancel context.CancelFunc) {
	client := v1.NewClusterServiceClient(cc)
	for attempt := 0; ctx.Err() == nil; attempt++ {
		s, err := client.WatchTopology(ctx, &v1.WatchTopologyRequest{})
		if err == nil {
			for {
				var top *v1.ClusterTopology
				top, err = s.Recv()
				if err != nil {
					break
				}
				attempt = 0
				if leader := r.learn(top); leader != "" && leader != cc.Target() {
					cancel()
					return
				}
			}
		}
		switch status.Code(err) {
		case codes.Unimplemented, codes.Unauthenticated, codes.PermissionDenied:
			return
		}
		if !backoff(ctx, attempt) {
			return
		}
	}
}
func backoff(ctx context.Context, n int) bool {
	d := 10 * time.Millisecond << min(n, 3)
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d + rand.N(d)):
		return true
	}
}
func (r *routes) NewStream(ctx context.Context, d *grpc.StreamDesc, m string, o ...grpc.CallOption) (grpc.ClientStream, error) {
	return r.current().NewStream(ctx, d, m, o...)
}
func (r *routes) Invoke(ctx context.Context, m string, req, reply any, o ...grpc.CallOption) error {
	safe := strings.Contains(m, "/Get") || strings.Contains(m, "/List") || m == v1.ControlService_SubmitJob_FullMethodName
	for n := 0; ; n++ {
		err := r.current().Invoke(ctx, m, req, reply, o...)
		if err == nil || !r.ha || n >= 32 {
			return err
		}
		if h, ok := err.(*leaderHint); ok {
			if r.accept(h.addr, h.epoch) && n == 0 {
				continue
			}
		} else if status.Code(err) != codes.Unavailable {
			return err
		} else if !safe {
			r.refresh(ctx)
			return err
		}
		if !backoff(ctx, n) {
			return ctx.Err()
		}
		r.refresh(ctx)
	}
}
