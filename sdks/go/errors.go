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
	ErrConflict        = errors.New("conflicting identity or revision")
	ErrQuotaExhausted  = errors.New("quota exhausted")
	ErrStoragePressure = errors.New("storage admission pressure")
	ErrCapacity        = errors.New("capacity exhausted")
	ErrOccupied        = errors.New("exclusive key occupied")
	ErrFenced          = errors.New("stale execution")
	ErrSession         = errors.New("worker session closed")
	ErrInvalid         = errors.New("invalid configuration or input")
)

type DeferredError struct {
	Cause        v1.ResourceWaitCause
	RetryAfterMS uint64
}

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
