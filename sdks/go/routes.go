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
	shard uint32
	addr  string
	epoch uint64
}

func (*leaderHint) Error() string { return "not leader" }
func redirect(md metadata.MD) *leaderHint {
	for _, raw := range md.Get("takt-redirect-bin") {
		var h v1.LeaderRedirect
		if proto.Unmarshal([]byte(raw), &h) == nil {
			return &leaderHint{h.ShardId, h.LeaderAddr, h.TopologyEpoch}
		}
	}
	return nil
}

// The configured seeds are also the allow-list for sending credentials.
type routes struct {
	ha      bool
	seeds   []*grpc.ClientConn
	mu      sync.RWMutex
	epoch   uint64
	leader  *grpc.ClientConn
	byShard map[uint32]*grpc.ClientConn
	byPool  map[string]*grpc.ClientConn
	total   uint32
}

func NewClient(c Config) (*Client, error) {
	r := &routes{byShard: make(map[uint32]*grpc.ClientConn), byPool: make(map[string]*grpc.ClientConn), ha: len(c.Seeds) > 0}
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
func (r *routes) count() uint32             { r.mu.RLock(); defer r.mu.RUnlock(); return max(1, r.total) }
func (r *routes) connection(shard uint32, pool string) *grpc.ClientConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if c := r.byPool[pool]; c != nil {
		return c
	}
	if c := r.byShard[shard]; c != nil {
		return c
	}
	return r.leader
}
func (r *routes) accept(h *leaderHint, pool string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h.epoch < r.epoch {
		return false
	}
	for _, cc := range r.seeds {
		if cc.Target() == h.addr {
			if pool != "" {
				r.byPool[pool] = cc
				return true
			}
			r.byShard[h.shard] = cc
			if h.shard == 1 {
				r.leader = cc
			}
			return true
		}
	}
	return false
}
func (r *routes) learn(t *v1.ClusterTopology, shard uint32) string {
	if t == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.Epoch < r.epoch {
		return ""
	}
	r.epoch = t.Epoch
	r.total = min(128, max(1, t.TotalShards))
	known := make(map[uint64]*grpc.ClientConn)
	for _, n := range t.Nodes {
		for _, cc := range r.seeds {
			if n.NodeId != 0 && cc.Target() == n.ClientAddr {
				known[n.NodeId] = cc
			}
		}
	}
	var selected string
	for _, s := range t.Shards {
		if c := known[s.LeaderNodeId]; c != nil {
			r.byShard[s.ShardId] = c
			if s.ShardId == 1 {
				r.leader = c
			}
			if s.ShardId == shard {
				selected = c.Target()
			}
		}
	}
	r.byPool = make(map[string]*grpc.ClientConn, len(t.PoolOwners))
	for pool, id := range t.PoolOwners {
		r.byPool[pool] = known[id]
	}
	return selected
}
func (r *routes) refresh(ctx context.Context) {
	query, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	done := make(chan struct{}, len(r.seeds))
	for _, cc := range r.seeds {
		go func() {
			top, err := v1.NewClusterServiceClient(cc).GetTopology(query, &v1.Empty{})
			switch status.Code(err) {
			case codes.Unimplemented, codes.PermissionDenied, codes.Unauthenticated:
				r.mu.Lock()
				r.total = max(1, r.total)
				r.mu.Unlock()
			}
			r.learn(top, 1)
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
func (r *routes) watch(ctx context.Context, cc *grpc.ClientConn, cancel context.CancelFunc, shard uint32) {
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
				if leader := r.learn(top, shard); leader != "" && leader != cc.Target() {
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
	pool := poolName(req)
	for n := 0; ; n++ {
		shard := target(r.count(), req)
		err := r.connection(shard, pool).Invoke(ctx, m, req, reply, o...)
		if err == nil || !r.ha || n >= 32 {
			return err
		}
		if h, ok := err.(*leaderHint); ok {
			if r.accept(h, pool) && n == 0 {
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
