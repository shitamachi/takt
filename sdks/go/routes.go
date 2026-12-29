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

type routeTarget struct {
	conn  *grpc.ClientConn
	epoch uint64
}

// The configured seeds are also the allow-list for sending credentials.
type routes struct {
	ha      bool
	seeds   []*grpc.ClientConn
	mu      sync.RWMutex
	epoch   uint64
	leader  *grpc.ClientConn
	byShard map[uint32]routeTarget
	byPool  map[string]routeTarget
	total   uint32
	changed chan struct{}
}

// NewClient dials a standalone address or a set of HA/Multi-Raft seed endpoints.
// In HA mode, Seeds acts as the credential and redirect allow-list.
func NewClient(c Config) (*Client, error) {
	r := &routes{
		byShard: make(map[uint32]routeTarget),
		byPool:  make(map[string]routeTarget),
		ha:      len(c.Seeds) > 0,
		changed: make(chan struct{}),
	}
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
	} else {
		r.total = 1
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

func (r *routes) notifyLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *routes) waitChange() <-chan struct{} {
	r.mu.RLock()
	ch := r.changed
	r.mu.RUnlock()
	return ch
}

func (r *routes) current() *grpc.ClientConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.leader
}

func (r *routes) count() uint32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return max(1, r.total)
}

func (r *routes) requireSingle(ctx context.Context) error {
	r.mu.RLock()
	total := r.total
	r.mu.RUnlock()
	if total == 0 && r.ha {
		r.refresh(ctx)
		r.mu.RLock()
		total = r.total
		r.mu.RUnlock()
	}
	switch total {
	case 0:
		return status.Error(codes.Unavailable, "cluster topology unavailable")
	case 1:
		return nil
	default:
		return ErrRoutingRequired
	}
}

func (r *routes) connection(shard uint32, pool string) *grpc.ClientConn {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if pool != "" {
		if t, ok := r.byPool[pool]; ok && t.conn != nil {
			return t.conn
		}
	}
	if t, ok := r.byShard[shard]; ok && t.conn != nil {
		return t.conn
	}
	return r.leader
}

func (r *routes) findSeed(addr string) *grpc.ClientConn {
	for _, cc := range r.seeds {
		if cc.Target() == addr {
			return cc
		}
	}
	return nil
}

func (r *routes) accept(h *leaderHint, pool string) bool {
	if h == nil || h.shard > 128 {
		return false
	}
	cc := r.findSeed(h.addr)
	if cc == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if h.epoch < r.epoch {
		return false
	}
	if pool != "" {
		if cur, ok := r.byPool[pool]; ok && h.epoch < cur.epoch {
			return false
		}
		r.byPool[pool] = routeTarget{conn: cc, epoch: h.epoch}
		return true
	}
	if cur, ok := r.byShard[h.shard]; ok && h.epoch < cur.epoch {
		return false
	}
	prev := r.byShard[h.shard].conn
	r.byShard[h.shard] = routeTarget{conn: cc, epoch: h.epoch}
	if h.shard == 1 {
		r.leader = cc
	}
	if prev != cc {
		r.notifyLocked()
	}
	return true
}

func validTopology(t *v1.ClusterTopology) bool {
	return t.GetTotalShards() >= 1 && t.GetTotalShards() <= 128
}

func (r *routes) learn(t *v1.ClusterTopology) {
	if !validTopology(t) {
		return
	}
	known := make(map[uint64]*grpc.ClientConn, len(t.Nodes))
	for _, n := range t.Nodes {
		if n.NodeId == 0 {
			continue
		}
		if cc := r.findSeed(n.ClientAddr); cc != nil {
			known[n.NodeId] = cc
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.Epoch < r.epoch {
		return
	}
	r.epoch = t.Epoch
	r.total = t.TotalShards
	moved := false
	for _, s := range t.Shards {
		c := known[s.LeaderNodeId]
		if c == nil {
			continue
		}
		if cur, ok := r.byShard[s.ShardId]; ok && cur.epoch > t.Epoch {
			continue
		}
		if r.byShard[s.ShardId].conn != c {
			moved = true
		}
		r.byShard[s.ShardId] = routeTarget{conn: c, epoch: t.Epoch}
		if s.ShardId == 1 {
			r.leader = c
		}
	}
	for pool, cur := range r.byPool {
		if _, exists := t.PoolOwners[pool]; !exists && cur.epoch <= t.Epoch {
			delete(r.byPool, pool)
		}
	}
	for pool, id := range t.PoolOwners {
		c := known[id]
		if c == nil {
			continue
		}
		if cur, ok := r.byPool[pool]; ok && cur.epoch > t.Epoch {
			continue
		}
		r.byPool[pool] = routeTarget{conn: c, epoch: t.Epoch}
	}
	if moved {
		r.notifyLocked()
	}
}

// Select a single snapshot before publishing changes. A stale peer must
// neither win a race with a newer reply nor cause a transient leader switch.
func (r *routes) refresh(ctx context.Context) (*v1.ClusterTopology, error) {
	query, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	type response struct {
		conn *grpc.ClientConn
		top  *v1.ClusterTopology
		err  error
	}
	replies := make(chan response, len(r.seeds))
	for _, cc := range r.seeds {
		go func() {
			top, err := v1.NewClusterServiceClient(cc).GetTopology(query, &v1.Empty{})
			replies <- response{cc, top, err}
		}()
	}

	var newest *v1.ClusterTopology
	var failure, denied error
	var standalone *grpc.ClientConn
	var ambiguous bool
	for range r.seeds {
		reply := <-replies
		if reply.err != nil {
			switch status.Code(reply.err) {
			case codes.PermissionDenied, codes.Unauthenticated:
				denied = reply.err
			case codes.Unimplemented:
				// Only this peer is known to lack discovery. Never fail
				// writes over between independent standalone databases.
				if standalone == nil {
					standalone = reply.conn
				} else if standalone.Target() != reply.conn.Target() {
					ambiguous = true
				}
			}
			if failure == nil {
				failure = reply.err
			}
			continue
		}
		if !validTopology(reply.top) {
			failure = ErrInvalid
			continue
		}
		if newest == nil || reply.top.Epoch > newest.Epoch {
			newest = reply.top
		}
	}
	if newest != nil {
		r.learn(newest)
		return newest, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if denied != nil {
		return nil, denied
	}
	if ambiguous || failure == ErrInvalid {
		return nil, ErrInvalid
	}
	if standalone != nil {
		r.mu.Lock()
		if r.total == 0 {
			r.total = 1
			r.leader = standalone
			r.notifyLocked()
		}
		r.mu.Unlock()
		return nil, status.Error(codes.Unimplemented, "topology unavailable on standalone")
	}
	return nil, failure
}

func (r *routes) discoverWorker(ctx context.Context) error {
	_, err := r.refresh(context.WithValue(ctx, workerDiscoveryKey{}, true))
	switch status.Code(err) {
	case codes.PermissionDenied, codes.Unauthenticated:
		return ErrInvalid
	}
	if err == ErrInvalid {
		return err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.total == 0 {
		return ErrSession
	}
	return nil
}

// watchShared maintains a single topology watch stream for all shard sessions of a Worker.
func (r *routes) watchShared(ctx context.Context) {
	if !r.ha || len(r.seeds) == 0 {
		return
	}
	ctx = context.WithValue(ctx, workerDiscoveryKey{}, true)
	seedIdx := 0
	for attempt := 0; ctx.Err() == nil; attempt++ {
		cc := r.seeds[seedIdx%len(r.seeds)]
		s, err := v1.NewClusterServiceClient(cc).WatchTopology(ctx, &v1.WatchTopologyRequest{})
		if err == nil {
			for {
				var top *v1.ClusterTopology
				top, err = s.Recv()
				if err != nil {
					break
				}
				attempt = 0
				r.learn(top)
			}
		}
		switch status.Code(err) {
		case codes.Unimplemented, codes.Unauthenticated, codes.PermissionDenied:
			return
		}
		seedIdx++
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
	// Governor retries can trigger their own discovery on the worker's behalf.
	if strings.HasPrefix(m, "/takt.v1.GovernorService/") {
		ctx = context.WithValue(ctx, workerDiscoveryKey{}, true)
	}
	pool := poolName(req)
	for n := 0; ; n++ {
		shard := target(r.count(), req)
		err := r.connection(shard, pool).Invoke(ctx, m, req, reply, o...)
		if err == nil || !r.ha || n >= 32 {
			return err
		}
		if h, ok := err.(*leaderHint); ok {
			if h.shard == shard && r.accept(h, pool) && n == 0 {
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
