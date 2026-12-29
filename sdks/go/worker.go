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

// Worker runs credit-paced bidirectional gRPC sessions across all data shards.
type Worker struct {
	Client   *Client
	ID       string
	Handlers map[string]Handler
	Credits  uint32
	// OnCancel observes the exact incoming Cancel frame before cancelling the handler context.
	OnCancel func(leaseID uint64)
	// OnHandlerError optionally observes handler errors before they are mapped to Retryable.
	OnHandlerError func(kind string, err error)
}

type event struct {
	frame *v1.EngineFrame
	err   error
}

// Run connects to all data shards and follows leader changes via a shared topology watch.
// Cancelling ctx sends Drain, waits for in-flight ACKs (bounded by three heartbeat intervals
// of silence in either direction), and closes cleanly. Stream loss cancels all remaining
// invocation contexts.
func (w Worker) Run(ctx context.Context) error {
	if w.Client == nil || len(w.Handlers) == 0 || w.Credits == 0 || w.Credits > 4096 {
		return ErrInvalid
	}
	for _, h := range w.Handlers {
		if h == nil {
			return ErrInvalid
		}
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
	pool, cancel := context.WithCancel(ctx)
	defer cancel()
	if w.Client.routes.ha {
		watchCtx, stopWatch := context.WithCancel(pool)
		defer stopWatch()
		go w.Client.routes.watchShared(watchCtx)
	}
	count := w.Client.routes.count()
	if count == 1 {
		return w.runShard(pool, 1)
	}
	done := make(chan error, count)
	for shard := uint32(1); shard <= count; shard++ {
		go func(s uint32) { done <- w.runShard(pool, s) }(shard)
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
		if ctx.Err() != nil {
			return nil
		}
		r := w.Client.routes
		if r.ha && attempt > 0 {
			r.refresh(ctx)
		}
		conn := r.connection(shard, "")
		err := w.session(ctx, conn, &attempt, shard)
		if !r.ha || err != ErrSession || ctx.Err() != nil {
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

	// Observe route changes from the shared topology watcher and close this
	// stream only if the shard moved to a different endpoint.
	if w.Client.routes.ha {
		go func() {
			for {
				ch := w.Client.routes.waitChange()
				if cur := w.Client.routes.connection(shard, ""); cur != conn {
					closeStream()
					return
				}
				select {
				case <-ch:
				case <-streamCtx.Done():
					return
				}
			}
		}()
	}

	stream, err := v1.NewWorkerServiceClient(conn).Session(streamCtx)
	if err != nil {
		return sessionError(err)
	}
	r := &v1.WorkerRegister{WorkerId: w.ID, MaxCredits: w.Credits, ShardId: shard}
	for k := range w.Handlers {
		r.Kinds = append(r.Kinds, k)
	}
	if err := stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: r}}); err != nil {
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

	// Decouple outbound sends so HTTP/2 backpressure never stalls Cancel or CompleteAck reads.
	outbound := make(chan *v1.WorkerFrame, 64)
	sendErr := make(chan error, 1)
	wrote := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-streamCtx.Done():
				return
			case f := <-outbound:
				if err := stream.Send(f); err != nil {
					select {
					case sendErr <- err:
					default:
					}
					return
				}
				select {
				case wrote <- struct{}{}:
				default:
				}
			}
		}
	}()

	done := make(chan *v1.WorkerComplete, w.Credits)
	active := map[uint64]context.CancelFunc{}
	heartbeat := 5 * time.Second
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()

	registered := false
	draining := false
	drainSent := false
	var pending *v1.WorkerFrame

	var readTimer, writeTimer *time.Timer
	var readCh, writeCh <-chan time.Time
	resetTimer := func(t **time.Timer, ch *<-chan time.Time, d time.Duration) {
		if *t == nil {
			*t = time.NewTimer(d)
			*ch = (*t).C
			return
		}
		if !(*t).Stop() {
			select {
			case <-(*t).C:
			default:
			}
		}
		(*t).Reset(d)
	}
	defer func() {
		if readTimer != nil {
			readTimer.Stop()
		}
		if writeTimer != nil {
			writeTimer.Stop()
		}
	}()

	for {
		if draining && !drainSent && pending == nil && registered {
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Drain{Drain: &v1.WorkerDrain{}}}
		}

		var outCh chan<- *v1.WorkerFrame
		if pending != nil {
			outCh = outbound
		}
		var tickCh <-chan time.Time
		var doneCh <-chan *v1.WorkerComplete
		if registered && pending == nil {
			tickCh = ticker.C
			doneCh = done
		}
		var stopCh <-chan struct{}
		if !draining {
			stopCh = ctx.Done()
		}

		select {
		case <-stopCh:
			if !registered {
				return nil
			}
			draining = true
			silence := 3 * heartbeat
			resetTimer(&readTimer, &readCh, silence)
			resetTimer(&writeTimer, &writeCh, silence)
		case <-readCh:
			return ErrSession
		case <-writeCh:
			return ErrSession
		case <-sendErr:
			return ErrSession
		case <-wrote:
			if draining {
				resetTimer(&writeTimer, &writeCh, 3*heartbeat)
			}
		case outCh <- pending:
			if _, ok := pending.Payload.(*v1.WorkerFrame_Drain); ok {
				drainSent = true
			}
			pending = nil
		case <-tickCh:
			hb := &v1.WorkerHeartbeat{}
			for id := range active {
				hb.InflightLeaseIds = append(hb.InflightLeaseIds, id)
			}
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Heartbeat{Heartbeat: hb}}
		case v := <-doneCh:
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: v}}
		case e := <-events:
			if e.err != nil {
				if hint := redirect(stream.Trailer()); hint != nil {
					w.Client.routes.accept(hint, "")
				}
				if registered && e.err == io.EOF && drainSent && len(active) == 0 {
					return nil
				}
				return sessionError(e.err)
			}
			if draining {
				resetTimer(&readTimer, &readCh, 3*heartbeat)
			}
			if !validFrame(e.frame, registered) {
				return ErrSession
			}
			switch p := e.frame.Payload.(type) {
			case *v1.EngineFrame_Registered:
				registered = true
				*attempt = 0
				interval := time.Duration(p.Registered.HeartbeatIntervalMs) * time.Millisecond
				if interval <= 0 {
					return ErrSession
				}
				heartbeat = interval
				ticker.Reset(heartbeat)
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
					inv := Invocation{
						ID:             d.EntityId,
						Kind:           d.Kind,
						Namespace:      d.Namespace,
						EntityKind:     d.EntityKind,
						Window:         d.MonitorWindow,
						Revision:       d.MonitorRevision,
						LeaseID:        d.LeaseId,
						DeadlineMS:     d.DeadlineMs,
						PayloadVersion: d.PayloadVersion,
						Payload:        d.Payload,
						Checkpoint:     d.Checkpoint,
						Governor: &GovernorClient{
							rpc:   v1.NewGovernorServiceClient(w.Client.routes),
							id:    d.LeaseId,
							token: d.FencingToken,
						},
					}
					o, err := handler(run, inv)
					if err != nil {
						if w.OnHandlerError != nil {
							w.OnHandlerError(d.Kind, err)
						}
						o = Retryable(nil)
					} else if o.value == nil {
						o = Retryable(nil)
					}
					select {
					case done <- &v1.WorkerComplete{
						LeaseId:         d.LeaseId,
						FencingToken:    d.FencingToken,
						Outcome:         o.value,
						CreditReplenish: 1,
					}:
					case <-streamCtx.Done():
					}
				}()
			case *v1.EngineFrame_CompleteAck:
				delete(active, p.CompleteAck.LeaseId)
			}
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
