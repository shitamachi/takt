package takt

import (
	"context"
	"io"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Worker struct {
	Client   *Client
	ID       string
	Handlers map[string]Handler
	Credits  uint32
	// OnCancel observes the exact incoming frame, before cancelling the handler.
	OnCancel func(leaseID uint64)
}
type event struct {
	frame *v1.EngineFrame
	err   error
}

// Run reconnects seeded sessions on leader changes. Cancelling ctx sends Drain, waits for in-flight ACKs
// and then closes. Stream loss cancels all remaining invocation contexts.
func (w Worker) Run(ctx context.Context) error {
	if w.Client == nil || len(w.Handlers) == 0 || w.Credits == 0 || w.Credits > 4096 {
		return ErrInvalid
	}
	if r := w.Client.routes; r.ha {
		for attempt := 0; ; attempt++ {
			r.refresh(ctx)
			r.mu.RLock()
			discovered := r.total != 0
			r.mu.RUnlock()
			if discovered {
				break
			}
			if !backoff(ctx, attempt) {
				return nil
			}
		}
	}
	count := w.Client.routes.count()
	if count == 1 {
		return w.runShard(ctx, 1)
	}
	pool, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, count)
	for shard := uint32(1); shard <= count; shard++ {
		go func() { done <- w.runShard(pool, shard) }()
	}
	var first error
	for range count {
		if err := <-done; err != nil && first == nil {
			first = err
			cancel()
		}
	}
	return first
}
func (w Worker) runShard(ctx context.Context, shard uint32) error {
	for attempt := 0; ; attempt++ {
		r := w.Client.routes
		if r.ha && attempt > 0 {
			r.refresh(ctx)
		}
		err := w.session(ctx, r.connection(shard, ""), &attempt, shard)
		if !r.ha || err != ErrSession {
			return err
		}
		if !backoff(ctx, attempt) {
			return nil
		}
	}
}
func (w Worker) session(ctx context.Context, conn *grpc.ClientConn, attempt *int, shard uint32) error {
	streamCtx, closeStream := context.WithCancel(context.WithoutCancel(ctx))
	defer closeStream()
	stream, err := v1.NewWorkerServiceClient(conn).Session(streamCtx)
	if err != nil {
		return sessionError(err)
	}
	r := &v1.WorkerRegister{WorkerId: w.ID, MaxCredits: w.Credits, ShardId: shard}
	for k, h := range w.Handlers {
		if h == nil {
			return ErrInvalid
		}
		r.Kinds = append(r.Kinds, k)
	}
	if err := stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: r}}); err != nil {
		// gRPC may return EOF here and deliver the actual status on Recv.
		if err == io.EOF {
			_, err = stream.Recv()
		}
		return sessionError(err)
	}
	events := make(chan event, 1)
	go func() {
		for {
			f, err := stream.Recv()
			select {
			case events <- event{f, err}:
			case <-streamCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	done := make(chan *v1.WorkerComplete, w.Credits)
	active := map[uint64]context.CancelFunc{}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	registered := false
	drain := ctx.Done()
	for {
		var send *v1.WorkerFrame
		select {
		case <-drain:
			drain = nil
			send = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Drain{Drain: &v1.WorkerDrain{}}}
		case <-ticker.C:
			hb := &v1.WorkerHeartbeat{}
			for id := range active {
				hb.InflightLeaseIds = append(hb.InflightLeaseIds, id)
			}
			send = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Heartbeat{Heartbeat: hb}}
		case v := <-done:
			send = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: v}}
		case e := <-events:
			if e.err != nil {
				if hint := redirect(stream.Trailer()); hint != nil {
					w.Client.routes.accept(hint, "")
				}
				if registered && e.err == io.EOF && drain == nil && len(active) == 0 {
					return nil
				}
				return sessionError(e.err)
			}
			if !validFrame(e.frame, registered) {
				return ErrSession
			}
			switch p := e.frame.Payload.(type) {
			case *v1.EngineFrame_Registered:
				registered = true
				*attempt = 0
				if w.Client.routes.ha {
					go w.Client.routes.watch(streamCtx, conn, closeStream, shard)
				}
				interval := time.Duration(p.Registered.HeartbeatIntervalMs) * time.Millisecond
				if interval <= 0 {
					return ErrSession
				}
				ticker.Reset(interval)
			case *v1.EngineFrame_Cancel:
				if w.OnCancel != nil {
					w.OnCancel(p.Cancel.LeaseId)
				}
				if cancel := active[p.Cancel.LeaseId]; cancel != nil {
					cancel()
				}
			case *v1.EngineFrame_Dispatch:
				d := p.Dispatch
				handler := w.Handlers[d.Kind]
				if handler == nil || active[d.LeaseId] != nil || len(active) >= int(w.Credits) {
					return ErrSession
				}
				run, cancel := context.WithCancel(streamCtx)
				active[d.LeaseId] = cancel
				go func() {
					defer cancel()
					inv := Invocation{ID: d.EntityId, Kind: d.Kind, Namespace: d.Namespace, EntityKind: d.EntityKind, Window: d.MonitorWindow, Revision: d.MonitorRevision, LeaseID: d.LeaseId, DeadlineMS: d.DeadlineMs, PayloadVersion: d.PayloadVersion, Payload: d.Payload, Checkpoint: d.Checkpoint, Governor: &GovernorClient{v1.NewGovernorServiceClient(w.Client.routes), d.LeaseId, d.FencingToken}}
					o, err := handler(run, inv)
					if err != nil || o.value == nil {
						o = Retryable(nil)
					}
					select {
					case done <- &v1.WorkerComplete{LeaseId: d.LeaseId, FencingToken: d.FencingToken, Outcome: o.value, CreditReplenish: 1}:
					case <-streamCtx.Done():
					}
				}()
			case *v1.EngineFrame_CompleteAck:
				delete(active, p.CompleteAck.LeaseId)
			}
		}
		if send != nil && stream.Send(send) != nil {
			return ErrSession
		}
	}
}

func validFrame(f *v1.EngineFrame, registered bool) bool {
	switch p := f.GetPayload().(type) {
	case *v1.EngineFrame_Registered:
		return !registered && p != nil && p.Registered != nil
	case *v1.EngineFrame_Dispatch:
		return registered && p != nil && p.Dispatch != nil
	case *v1.EngineFrame_Cancel:
		return registered && p != nil && p.Cancel != nil
	case *v1.EngineFrame_CompleteAck:
		return registered && p != nil && p.CompleteAck != nil
	case *v1.EngineFrame_HeartbeatAck:
		return registered && p != nil && p.HeartbeatAck != nil
	default:
		return false
	}
}

func sessionError(err error) error {
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument:
		return ErrInvalid
	default:
		return ErrSession
	}
}
