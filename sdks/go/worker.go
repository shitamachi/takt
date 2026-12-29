package takt

import (
	"context"
	"io"
	"math"
	"sync"
	"time"
	"unicode/utf8"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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
	// It runs on the session loop and must return promptly.
	OnCancel func(leaseID uint64)
	// OnHandlerError observes handler errors, ErrHandlerPanic and ErrCompletionTooLarge.
	// It can run concurrently and must return promptly.
	OnHandlerError func(kind string, err error)
}

// Run connects to all data shards and follows leader changes via a shared topology watch.
// Cancelling ctx aborts registration or drains an established session until
// its last acknowledgement. Three heartbeat intervals without inbound frames
// or with a blocked send interrupt the stream and cancel its invocations.
func (w Worker) Run(ctx context.Context) error {
	return w.run(ctx, 0)
}

// RunWithDrainTimeout works like Run and bounds the wait after cancellation.
// A positive timeout applies to all in-flight work, including unacknowledged
// results. ErrDrainTimeout means the caller needs to reconcile those results.
func (w Worker) RunWithDrainTimeout(ctx context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		return ErrInvalid
	}
	return w.run(ctx, timeout)
}

func (w Worker) run(ctx context.Context, drainTimeout time.Duration) error {
	if w.Client == nil || w.Client.routes == nil || len(w.ID) == 0 || len(w.ID) > 128 ||
		len(w.Handlers) == 0 || len(w.Handlers) > 256 || w.Credits == 0 || w.Credits > 4096 {
		return ErrInvalid
	}
	for kind, h := range w.Handlers {
		if h == nil || len(kind) == 0 || len(kind) > 64 {
			return ErrInvalid
		}
	}
	r := w.Client.routes
	if r.ha {
		for attempt := 0; ; attempt++ {
			err := r.discoverWorker(ctx)
			if err == nil {
				break
			}
			if err != ErrSession {
				return err
			}
			if !backoff(ctx, attempt) {
				return nil
			}
		}
	}
	pool, cancel := context.WithCancel(ctx)
	var watches sync.WaitGroup
	defer func() {
		cancel()
		watches.Wait()
	}()
	if r.ha {
		watches.Go(func() { r.watchShared(pool) })
	}
	count := r.count()
	done := make(chan error, count)
	for shard := uint32(1); shard <= count; shard++ {
		s := shardWorker{Worker: w, shard: shard, drainTimeout: drainTimeout}
		go func() { done <- s.serve(pool) }()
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

type shardWorker struct {
	Worker
	shard        uint32
	drainTimeout time.Duration
}

func (w shardWorker) serve(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil
		}
		r := w.Client.routes
		if r.ha && attempt > 0 {
			if err := r.discoverWorker(ctx); err == ErrInvalid {
				return err
			}
		}
		conn := r.connection(w.shard, "")
		err := w.session(ctx, conn, &attempt)
		if !r.ha || err != ErrSession || ctx.Err() != nil {
			return err
		}
		if !backoff(ctx, attempt) {
			return nil
		}
	}
}

const registrationTimeout = 3 * time.Second

func (w shardWorker) session(ctx context.Context, conn *grpc.ClientConn, attempt *int) error {
	streamCtx, closeStream := context.WithCancel(context.WithoutCancel(ctx))
	// A reconnect starts only after the old watch and transport pumps exit.
	// User callbacks receive cancellation but may take longer to return.
	var pumps sync.WaitGroup
	defer func() {
		closeStream()
		pumps.Wait()
	}()

	// Observe route changes from the shared topology watcher and close this
	// stream only if the shard moved to a different endpoint.
	if w.Client.routes.ha {
		pumps.Go(func() {
			for {
				ch := w.Client.routes.waitChange()
				if cur := w.Client.routes.connection(w.shard, ""); cur != conn {
					closeStream()
					return
				}
				select {
				case <-ch:
				case <-streamCtx.Done():
					return
				}
			}
		})
	}

	// Registration has no work to drain. Once Registered is accepted, the
	// session loop owns shutdown and keeps the stream alive for final ACKs.
	// Bound only the initial handshake. A deadline on the RPC context
	// would eventually tear down a healthy long-lived session.
	timer := time.AfterFunc(registrationTimeout, closeStream)
	stopSetup := context.AfterFunc(ctx, closeStream)
	stream, heartbeat, err := w.register(streamCtx, conn)
	timedOut := !timer.Stop()
	if !stopSetup() {
		return nil
	}
	if timedOut {
		return ErrSession
	}
	if err != nil {
		return err
	}
	*attempt = 0
	return w.drive(ctx, streamCtx, stream, heartbeat, &pumps)
}

func (w shardWorker) register(ctx context.Context, conn *grpc.ClientConn) (v1.WorkerService_SessionClient, time.Duration, error) {
	stream, err := v1.NewWorkerServiceClient(conn).Session(ctx)
	if err != nil {
		return nil, 0, sessionError(err)
	}
	r := &v1.WorkerRegister{WorkerId: w.ID, MaxCredits: w.Credits, ShardId: w.shard}
	for k := range w.Handlers {
		r.Kinds = append(r.Kinds, k)
	}
	// When Send returns EOF, Recv still carries the final gRPC status.
	if err := stream.Send(&v1.WorkerFrame{Payload: &v1.WorkerFrame_Register{Register: r}}); err != nil && err != io.EOF {
		return nil, 0, sessionError(err)
	}
	first, err := stream.Recv()
	if err != nil {
		return nil, 0, w.receiveError(stream, err)
	}
	if !validFrame(first, false) || first.GetRegistered().ShardId != w.shard {
		return nil, 0, ErrInvalid
	}
	ms := first.GetRegistered().HeartbeatIntervalMs
	if ms == 0 || ms > math.MaxInt64/(3*uint64(time.Millisecond)) {
		return nil, 0, ErrInvalid
	}
	return stream, time.Duration(ms) * time.Millisecond, nil
}

func (w shardWorker) receiveError(stream v1.WorkerService_SessionClient, err error) error {
	// Recv is the only point at which the final gRPC trailers are available.
	if status.Code(err) == codes.AlreadyExists && len(stream.Trailer().Get("takt-superseded-bin")) != 0 {
		return ErrSuperseded
	}
	if status.Code(err) == codes.FailedPrecondition {
		if hint := redirect(stream.Trailer()); hint != nil && hint.shard == w.shard {
			w.Client.routes.accept(hint, "")
		}
	}
	return sessionError(err)
}

func sessionError(err error) error {
	switch status.Code(err) {
	case codes.AlreadyExists:
		return ErrConflict
	case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument:
		return ErrInvalid
	default:
		return ErrSession
	}
}

// Recover only panics raised in the application callback on this goroutine.
// The panic value may contain invocation data and must never reach the wire.
func callHandler(ctx context.Context, handler Handler, inv Invocation) (out Outcome, err error) {
	defer func() {
		if recover() != nil {
			err = ErrHandlerPanic
		}
	}()
	return handler(ctx, inv)
}

func (w Worker) invoke(ctx context.Context, handler Handler, d *v1.EngineDispatch) *v1.WorkerFrame {
	var token FencingToken
	if ft := d.GetFencingToken(); ft != nil {
		token = FencingToken{
			ShardID:  ft.ShardId,
			Term:     ft.Term,
			LogIndex: ft.LogIndex,
			Attempt:  ft.Attempt,
		}
	}
	inv := Invocation{
		ID:             d.EntityId,
		Kind:           d.Kind,
		Namespace:      d.Namespace,
		EntityKind:     d.EntityKind,
		Window:         d.MonitorWindow,
		Revision:       d.MonitorRevision,
		LeaseID:        d.LeaseId,
		DeadlineMS:     d.DeadlineMs,
		Token:          token,
		PayloadVersion: d.PayloadVersion,
		Payload:        d.Payload,
		Checkpoint:     d.Checkpoint,
		Governor: &GovernorClient{
			rpc:   v1.NewGovernorServiceClient(w.Client.routes),
			id:    d.LeaseId,
			token: d.FencingToken,
		},
	}
	o, err := callHandler(ctx, handler, inv)
	if err != nil || o.value.GetKind() == nil {
		o = Retryable(nil)
	}
	complete := &v1.WorkerComplete{
		LeaseId:         d.LeaseId,
		FencingToken:    d.FencingToken,
		Outcome:         o.value,
		CreditReplenish: 1,
	}
	frame := &v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: complete}}
	if sizeErr := validateCompletion(frame); sizeErr != nil {
		err = sizeErr
	}
	if err != nil && w.OnHandlerError != nil {
		w.OnHandlerError(d.Kind, err)
	}
	return frame
}

// Check the encoded envelope, including the fencing token. Keep this
// attempt local to the existing stream without mutating caller-owned data.
func validateCompletion(frame *v1.WorkerFrame) error {
	complete := frame.GetComplete()
	if proto.Size(frame) > workerFrameLimit {
		complete.Outcome = Failed("completion exceeds frame limit").value
		return ErrCompletionTooLarge
	}
	retry := complete.Outcome.GetRetryable()
	reason := complete.Outcome.GetPermanentFailure().GetReason()
	if retry != nil {
		reason = retry.Reason
	}
	var err error
	switch {
	case len(reason) > 256:
		reason, err = "failure reason exceeds limit", ErrCompletionTooLarge
	case !utf8.ValidString(reason):
		reason, err = "invalid failure reason", ErrInvalid
	default:
		return nil
	}
	if retry != nil {
		complete.Outcome = Retryable(retry.UntilMs).value
		complete.Outcome.GetRetryable().Reason = reason
	} else {
		complete.Outcome = Failed(reason).value
	}
	return err
}
