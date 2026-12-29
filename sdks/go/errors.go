package takt

import (
	"context"
	"errors"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrConflict indicates a duplicate identity, idempotency conflict, or CAS revision mismatch.
	ErrConflict = errors.New("conflicting identity or revision")
	// ErrQuotaExhausted indicates a windowed quota pool rejected the submission.
	ErrQuotaExhausted = errors.New("quota exhausted")
	// ErrStoragePressure indicates the shard WAL exceeded its admission reserve.
	ErrStoragePressure = errors.New("storage admission pressure")
	// ErrCapacity indicates the shard job capacity or admission budget is full.
	ErrCapacity = errors.New("capacity exhausted")
	// ErrOccupied indicates an active or held job already owns the exclusive key.
	ErrOccupied = errors.New("exclusive key occupied")
	// ErrFenced indicates a stale fencing token, expired lease, or lost leadership.
	ErrFenced = errors.New("stale execution")
	// ErrSession indicates the worker bidirectional stream closed before completion.
	ErrSession = errors.New("worker session closed")
	// ErrSuperseded means a newer session took this worker ID. Do not reconnect it.
	ErrSuperseded = errors.New("worker session superseded")
	// ErrDrainTimeout means graceful shutdown expired with an unknown delivery result.
	ErrDrainTimeout = errors.New("worker drain timed out")
	// ErrHandlerPanic is reported to OnHandlerError without exposing the panic value.
	ErrHandlerPanic = errors.New("handler panicked")
	// ErrCompletionTooLarge means the worker replaced an oversized result or reason.
	ErrCompletionTooLarge = errors.New("completion exceeds limit")
	// ErrInvalid indicates invalid client configuration, arguments, or wire frames.
	ErrInvalid = errors.New("invalid configuration or input")
	// ErrRoutingRequired indicates a single-shard helper was called on a multi-shard cluster.
	ErrRoutingRequired = errors.New("explicit shard or routing key required")
)

// DeferredError is returned by non-blocking resource acquisition when a pool cannot immediately grant units.
type DeferredError struct {
	Cause        v1.ResourceWaitCause
	RetryAfterMS uint64
}

// Error implements error without exposing caller payload data.
func (e *DeferredError) Error() string { return "resource deferred" }

func intercept(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var trailer metadata.MD
	err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Trailer(&trailer))...)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.Canceled:
		// Tonic can deliver a timeout as Canceled before Go runs the
		// context timer. Only classify it as a timeout past our deadline.
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		return context.Canceled
	case codes.AlreadyExists, codes.Aborted:
		return ErrConflict
	case codes.FailedPrecondition:
		if hint := redirect(trailer); hint != nil {
			return hint
		}
		if method == v1.ControlService_SubmitJob_FullMethodName {
			return ErrOccupied
		}
		return ErrFenced
	case codes.ResourceExhausted:
		for _, raw := range trailer.Get("takt-wait-hint-bin") {
			var hint v1.ResourceWaitHint
			if proto.Unmarshal([]byte(raw), &hint) == nil {
				return &DeferredError{hint.Cause, hint.RetryAfterMs}
			}
		}
		for _, raw := range trailer.Get("takt-admission-bin") {
			var hint v1.AdmissionHint
			if proto.Unmarshal([]byte(raw), &hint) == nil {
				switch hint.Cause {
				case v1.AdmissionCause_ADMISSION_CAUSE_QUOTA:
					return ErrQuotaExhausted
				case v1.AdmissionCause_ADMISSION_CAUSE_STORAGE:
					return ErrStoragePressure
				}
			}
		}
		return ErrCapacity
	default:
		return status.Error(status.Code(err), "request failed")
	}
}
