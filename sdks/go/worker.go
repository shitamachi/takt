package takt

import (
	"context"
	"io"
	"math"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Worker runs credit-paced bidirectional gRPC sessions across all data shards.
type Worker struct {
	Client *Client
	// ID is 1–128 bytes and must be unique among running workers.
	ID       string
	Handlers map[string]Handler
	// Credits limits concurrent invocations on each shard stream (1–4096).
	Credits uint32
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
// Cancelling ctx aborts registration or drains an established session until
// its last acknowledgement. Three heartbeat intervals without inbound frames
// or with a blocked send interrupt the stream and cancel its invocations.
func (w Worker) Run(ctx context.Context) error {
	if w.Client == nil || w.Client.routes == nil || len(w.ID) == 0 || len(w.ID) > 128 ||
		len(w.Handlers) == 0 || len(w.Handlers) > 256 || w.Credits == 0 || w.Credits > 4096 {
		return ErrInvalid
	}
	for kind, h := range w.Handlers {
		if h == nil || len(kind) == 0 || len(kind) > 64 {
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
		go w.Client.routes.watchShared(pool)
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

	// Registration has no work to drain. Once Registered is accepted, the
	// session loop owns shutdown and keeps the stream alive for final ACKs.
	stopSetup := context.AfterFunc(ctx, closeStream)
	stream, heartbeat, err := w.register(streamCtx, conn, shard)
	if !stopSetup() {
		return nil
	}
	if err != nil {
		return err
	}
	*attempt = 0
	return w.drive(ctx, streamCtx, stream, heartbeat)
}

func (w Worker) register(ctx context.Context, conn *grpc.ClientConn, shard uint32) (v1.WorkerService_SessionClient, time.Duration, error) {
	stream, err := v1.NewWorkerServiceClient(conn).Session(ctx)
	if err != nil {
		return nil, 0, sessionError(err)
	}
	r := &v1.WorkerRegister{WorkerId: w.ID, MaxCredits: w.Credits, ShardId: shard}
	for k := range w.Handlers {
		r.Kinds = append(r.Kinds, k)
	}
	// When Send returns EOF, Recv still carries the final gRPC status.
	if err := stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: r}}); err != nil && err != io.EOF {
		return nil, 0, sessionError(err)
	}
	first, err := stream.Recv()
	if err != nil {
		if hint := redirect(stream.Trailer()); hint != nil && hint.shard == shard {
			w.Client.routes.accept(hint, "")
		}
		return nil, 0, sessionError(err)
	}
	ms := first.GetRegistered().GetHeartbeatIntervalMs()
	if !validFrame(first, false) || ms == 0 || ms > math.MaxInt64/(3*uint64(time.Millisecond)) {
		return nil, 0, ErrSession
	}
	return stream, time.Duration(ms) * time.Millisecond, nil
}

func receiveFrames(ctx context.Context, stream v1.WorkerService_SessionClient, events chan<- event) {
	for {
		f, err := stream.Recv()
		select {
		case events <- event{f, err}:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

// Exactly one Send can be in flight. Report each result before accepting
// another frame so an outstanding write has a single, unambiguous deadline.
func sendFrames(ctx context.Context, stream v1.WorkerService_SessionClient, frames <-chan *v1.WorkerFrame, sent chan<- error) {
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-frames:
			err := stream.Send(f)
			select {
			case sent <- err:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}
}

type sessionPhase uint8

const (
	serving sessionPhase = iota
	drainRequested
	drainSent
)

func (w Worker) drive(ctx, streamCtx context.Context, stream v1.WorkerService_SessionClient, heartbeat time.Duration) error {
	events := make(chan event, 1)
	outbound := make(chan *v1.WorkerFrame)
	sent := make(chan error)
	go receiveFrames(streamCtx, stream, events)
	go sendFrames(streamCtx, stream, outbound, sent)

	done := make(chan *v1.WorkerComplete, w.Credits)
	active := map[uint64]context.CancelFunc{}
	ticker := time.NewTicker(heartbeat)
	defer ticker.Stop()
	silence := 3 * heartbeat
	readTimer := time.NewTimer(silence)
	defer readTimer.Stop()
	writeTimer := time.NewTimer(silence)
	writeTimer.Stop()
	defer writeTimer.Stop()

	phase := serving
	stop := ctx.Done()
	var pending *v1.WorkerFrame
	for {
		if phase == drainRequested && pending == nil {
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Drain{Drain: &v1.WorkerDrain{}}}
		}

		// Keep reading cancellation and ACK frames even under send backpressure.
		var outCh chan<- *v1.WorkerFrame
		var tickCh <-chan time.Time
		var doneCh <-chan *v1.WorkerComplete
		if pending != nil {
			outCh = outbound
		} else {
			tickCh = ticker.C
			doneCh = done
		}

		select {
		case <-streamCtx.Done():
			// A leader move cancels both pumps. Neither owes a terminal event.
			return ErrSession
		case <-stop:
			stop = nil
			phase = drainRequested
		case <-readTimer.C:
			return ErrSession
		case <-writeTimer.C:
			return ErrSession
		case err := <-sent:
			writeTimer.Stop()
			if err != nil && err != io.EOF {
				return sessionError(err)
			}
		case outCh <- pending:
			writeTimer.Reset(silence)
			if pending.GetDrain() != nil {
				phase = drainSent
			}
			pending = nil
		case <-tickCh:
			hb := &v1.WorkerHeartbeat{InflightLeaseIds: make([]uint64, 0, len(active))}
			for id := range active {
				hb.InflightLeaseIds = append(hb.InflightLeaseIds, id)
			}
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Heartbeat{Heartbeat: hb}}
		case v := <-doneCh:
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: v}}
		case e := <-events:
			if e.err != nil {
				if e.err == io.EOF && phase == drainSent && len(active) == 0 {
					return nil
				}
				return sessionError(e.err)
			}
			if !validFrame(e.frame, true) {
				return ErrSession
			}
			readTimer.Reset(silence)
			switch p := e.frame.Payload.(type) {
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
					completion := w.invoke(run, handler, d)
					select {
					case done <- completion:
					case <-streamCtx.Done():
					}
				}()
			case *v1.EngineFrame_CompleteAck:
				delete(active, p.CompleteAck.LeaseId)
			}
		}
	}
}

func (w Worker) invoke(ctx context.Context, handler Handler, d *v1.EngineDispatch) *v1.WorkerComplete {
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
	o, err := handler(ctx, inv)
	if err != nil {
		if w.OnHandlerError != nil {
			w.OnHandlerError(d.Kind, err)
		}
		o = Retryable(nil)
	} else if o.value == nil {
		o = Retryable(nil)
	}
	return &v1.WorkerComplete{
		LeaseId:         d.LeaseId,
		FencingToken:    d.FencingToken,
		Outcome:         o.value,
		CreditReplenish: 1,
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
