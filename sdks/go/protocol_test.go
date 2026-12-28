package takt

import (
	"context"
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
