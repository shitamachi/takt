package takt

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"google.golang.org/grpc"
)

// A synchronous transport lets the test stall either direction, independently
// of TCP buffering. synctest advances heartbeat deadlines only when all the
// pumps and the session goroutine are blocked.
type sessionPipe struct {
	grpc.ClientStream
	ctx       context.Context
	interrupt context.CancelFunc
	in        chan *v1.EngineFrame
	out       chan *v1.WorkerFrame
}

func (p *sessionPipe) Send(frame *v1.WorkerFrame) error {
	select {
	case p.out <- frame:
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

func (p *sessionPipe) Recv() (*v1.EngineFrame, error) {
	select {
	case frame, open := <-p.in:
		if !open {
			return nil, io.EOF
		}
		return frame, nil
	case <-p.ctx.Done():
		return nil, p.ctx.Err()
	}
}

func startPipe(t *testing.T, w Worker) (*sessionPipe, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	streamCtx, closeStream := context.WithCancel(t.Context())
	p := &sessionPipe{ctx: streamCtx, interrupt: closeStream, in: make(chan *v1.EngineFrame), out: make(chan *v1.WorkerFrame)}
	done := make(chan error, 1)
	go func() {
		defer closeStream()
		done <- w.drive(ctx, streamCtx, p, time.Second)
	}()
	synctest.Wait()
	return p, stop, done
}

func heartbeatAck() *v1.EngineFrame {
	return &v1.EngineFrame{Payload: &v1.EngineFrame_HeartbeatAck{HeartbeatAck: &v1.EngineHeartbeatAck{}}}
}

func (p *sessionPipe) keepWriting() {
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-time.After(time.Second):
		}
		select {
		case <-p.ctx.Done():
			return
		case p.in <- heartbeatAck():
		}
	}
}

func (p *sessionPipe) keepReading() {
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.out:
		}
	}
}

func TestLeaderMoveInterruptsSessionImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _, done := startPipe(t, testWorker(nil))
		p.interrupt()
		synctest.Wait()
		select {
		case err := <-done:
			if err != ErrSession {
				t.Fatalf("unexpected result %v", err)
			}
		default:
			t.Fatal("leader move waited for the heartbeat timeout")
		}
	})
}

func TestSessionDetectsOneWayStalls(t *testing.T) {
	for _, tc := range []struct {
		name      string
		drain     bool
		keepAlive func(*sessionPipe)
		want      time.Duration
	}{
		{"running/read", false, (*sessionPipe).keepReading, 3 * time.Second},
		// The first pending write is the heartbeat at t=1s.
		{"running/write", false, (*sessionPipe).keepWriting, 4 * time.Second},
		{"draining/read", true, (*sessionPipe).keepReading, 3 * time.Second},
		{"draining/write", true, (*sessionPipe).keepWriting, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, stop, done := startPipe(t, testWorker(nil))
				begin := time.Now()
				if tc.drain {
					stop()
				}
				go tc.keepAlive(p)
				select {
				case err := <-done:
					if err != ErrSession {
						t.Fatalf("unexpected result %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("stalled session remained open")
				}
				if got := time.Since(begin); got != tc.want {
					t.Fatalf("interrupted after %v, want %v", got, tc.want)
				}
			})
		})
	}
}

func TestDrainWaitsForFinalAckWhileHeartbeatsContinue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := testWorker(&Client{routes: &routes{}})
		release := make(chan struct{})
		w.Handlers["job"] = func(ctx context.Context, _ Invocation) (Outcome, error) {
			select {
			case <-release:
				return Completed(), nil
			case <-ctx.Done():
				return Outcome{}, ctx.Err()
			}
		}
		p, stop, done := startPipe(t, w)
		p.in <- &v1.EngineFrame{Payload: &v1.EngineFrame_Dispatch{Dispatch: &v1.EngineDispatch{LeaseId: 1, Kind: "job"}}}
		synctest.Wait()
		stop()
		if (<-p.out).GetDrain() == nil {
			t.Fatal("expected drain")
		}
		for range 8 {
			if (<-p.out).GetHeartbeat() == nil {
				t.Fatal("lost heartbeat")
			}
			p.in <- heartbeatAck()
		}
		close(release)
		if (<-p.out).GetComplete().GetLeaseId() != 1 {
			t.Fatal("missing completion")
		}
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("exited without final acknowledgement")
		default:
		}
		p.in <- &v1.EngineFrame{Payload: &v1.EngineFrame_CompleteAck{CompleteAck: &v1.EngineCompleteAck{LeaseId: 1}}}
		close(p.in)
		must(t, <-done)
	})
}
