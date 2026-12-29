package takt

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestWorkerFrameOrdering(t *testing.T) {
	registration := &v1.EngineFrame{Payload: &v1.EngineFrame_Registered{Registered: &v1.EngineRegistered{HeartbeatIntervalMs: 100}}}
	if !validFrame(registration, false) || validFrame(registration, true) {
		t.Fatal("registration must occur exactly once")
	}
	for _, f := range []*v1.EngineFrame{
		{Payload: &v1.EngineFrame_Dispatch{Dispatch: &v1.EngineDispatch{}}},
		{Payload: &v1.EngineFrame_Cancel{Cancel: &v1.EngineCancel{}}},
		{Payload: &v1.EngineFrame_CompleteAck{CompleteAck: &v1.EngineCompleteAck{}}},
		{Payload: &v1.EngineFrame_HeartbeatAck{HeartbeatAck: &v1.EngineHeartbeatAck{}}},
	} {
		if validFrame(f, false) || !validFrame(f, true) {
			t.Fatal("unexpected frame ordering")
		}
	}
	for _, f := range []*v1.EngineFrame{nil, {}, {Payload: &v1.EngineFrame_Registered{}}, {Payload: &v1.EngineFrame_Dispatch{}}} {
		if validFrame(f, false) || validFrame(f, true) {
			t.Fatal("accepted empty frame")
		}
	}
}

func TestAdmissionErrors(t *testing.T) {
	for cause, want := range map[v1.AdmissionCause]error{
		v1.AdmissionCause_ADMISSION_CAUSE_STORAGE:  ErrStoragePressure,
		v1.AdmissionCause_ADMISSION_CAUSE_QUOTA:    ErrQuotaExhausted,
		v1.AdmissionCause_ADMISSION_CAUSE_CAPACITY: ErrCapacity,
	} {
		raw, err := proto.Marshal(&v1.AdmissionHint{Cause: cause})
		must(t, err)
		got := intercept(context.Background(), v1.ControlService_SubmitJob_FullMethodName, nil, nil, nil,
			func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
				*opts[0].(grpc.TrailerCallOption).TrailerAddr = metadata.Pairs("takt-admission-bin", string(raw))
				return status.Error(codes.ResourceExhausted, "denied")
			})
		if got != want {
			t.Fatalf("cause %v got %v, want %v", cause, got, want)
		}
	}
}

// Simulate an elapsed deadline whose timer callback has not run yet.
type delayedTimer struct{ context.Context }

func (delayedTimer) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func TestDeadlineStatusBeforeContextTimer(t *testing.T) {
	for _, tc := range []struct {
		ctx  context.Context
		code codes.Code
		want error
	}{
		{context.Background(), codes.DeadlineExceeded, context.DeadlineExceeded},
		{delayedTimer{context.Background()}, codes.Canceled, context.DeadlineExceeded},
		{context.Background(), codes.Canceled, context.Canceled},
	} {
		err := intercept(tc.ctx, v1.GovernorService_AcquireBatch_FullMethodName, nil, nil, nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				return status.Error(tc.code, "cancelled")
			})
		if err != tc.want {
			t.Fatalf("code %v got %v, want %v", tc.code, err, tc.want)
		}
	}
}

func TestCompletionEnvelopeLimit(t *testing.T) {
	// The nested length prefixes stay the same width across this boundary.
	frame := func(size int) *v1.WorkerFrame {
		return &v1.WorkerFrame{Payload: &v1.WorkerFrame_Complete{Complete: &v1.WorkerComplete{
			LeaseId: 1, FencingToken: testDispatch(1, 1).GetDispatch().FencingToken, CreditReplenish: 1,
			Outcome: Yield(1, make([]byte, size), true).value,
		}}}
	}
	overhead := proto.Size(frame(workerFrameLimit)) - workerFrameLimit
	for _, size := range []int{workerFrameLimit - 1, workerFrameLimit, workerFrameLimit + 1} {
		f := frame(size - overhead)
		if proto.Size(f) != size {
			t.Fatalf("wrong boundary %d", size)
		}
		err := validateCompletion(f)
		out := f.GetComplete().Outcome
		if size > workerFrameLimit {
			if err != ErrCompletionTooLarge || out.GetPermanentFailure() == nil || proto.Size(f) > workerFrameLimit {
				t.Fatal("oversized result escaped the worker")
			}
		} else if err != nil || len(out.GetYield().GetCheckpoint()) != size-overhead {
			t.Fatal("in-bounds checkpoint changed")
		}
	}
}

func TestFailureReasonPreservesRetryPolicy(t *testing.T) {
	w := testWorker(&Client{routes: &routes{}})
	until := uint64(12345)
	for _, n := range []int{256, 257} {
		reason := strings.Repeat("x", n)
		retry := Retryable(&until)
		retry.value.GetRetryable().Reason = reason
		for _, o := range []Outcome{retry, Failed(reason)} {
			call := func(context.Context, Invocation) (Outcome, error) { return o, nil }
			result := w.invoke(t.Context(), call, testDispatch(1, 1).GetDispatch()).GetComplete().Outcome
			want := reason
			if n > 256 {
				want = "failure reason exceeds limit"
			}
			if original := o.value.GetRetryable(); original != nil {
				got := result.GetRetryable()
				if got.GetReason() != want || got.GetUntilMs() != until || original.Reason != reason {
					t.Fatal("retry changed or input mutated")
				}
			} else if result.GetPermanentFailure().GetReason() != want || o.value.GetPermanentFailure().Reason != reason {
				t.Fatal("permanent failure changed or input mutated")
			}
		}
	}
}

func TestSessionChildConflictIsNotReplacement(t *testing.T) {
	if err := sessionError(status.Error(codes.AlreadyExists, "conflict")); err != ErrConflict {
		t.Fatalf("unexpected session status: %v", err)
	}
}
