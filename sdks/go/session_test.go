package takt

import (
	"context"
	"io"
	"sync"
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
	return startShardPipe(t, shardWorker{Worker: w, shard: 1})
}

func startShardPipe(t *testing.T, w shardWorker) (*sessionPipe, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	streamCtx, closeStream := context.WithCancel(t.Context())
	p := &sessionPipe{ctx: streamCtx, interrupt: closeStream, in: make(chan *v1.EngineFrame), out: make(chan *v1.WorkerFrame)}
	done := make(chan error, 1)
	go func() {
		var pumps sync.WaitGroup
		err := w.drive(ctx, streamCtx, p, time.Second, &pumps)
		closeStream()
		pumps.Wait()
		done <- err
	}()
	synctest.Wait()
	return p, stop, done
}

func testDispatch(id uint64, shard uint32) *v1.EngineFrame {
	return &v1.EngineFrame{Payload: &v1.EngineFrame_Dispatch{Dispatch: &v1.EngineDispatch{
		LeaseId: id, Kind: "job", FencingToken: &v1.FencingToken{ShardId: shard, Term: 1, LogIndex: 1, Attempt: 1},
	}}}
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
		p.in <- testDispatch(1, 1)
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

func testAck(id uint64) *v1.EngineFrame {
	return &v1.EngineFrame{Payload: &v1.EngineFrame_CompleteAck{CompleteAck: &v1.EngineCompleteAck{LeaseId: id}}}
}

func TestAckRequiresCompletionHandedToWriter(t *testing.T) {
	for _, state := range []string{"running", "pending", "duplicate", "unknown"} {
		t.Run(state, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := testWorker(&Client{routes: &routes{}})
				w.Handlers["job"] = func(ctx context.Context, _ Invocation) (Outcome, error) {
					if state == "running" {
						<-ctx.Done()
					}
					return Completed(), nil
				}
				p, _, done := startPipe(t, w)
				if state == "pending" {
					// Block the writer on a heartbeat so the completion cannot be handed off.
					time.Sleep(time.Second)
					synctest.Wait()
				}
				if state != "unknown" {
					p.in <- testDispatch(1, 1)
					synctest.Wait()
				}
				if state == "duplicate" {
					if (<-p.out).GetComplete().GetLeaseId() != 1 {
						t.Fatal("missing completion")
					}
					p.in <- testAck(1)
				}
				p.in <- testAck(1)
				if err := <-done; err != ErrInvalid {
					t.Fatalf("unexpected ACK result %v", err)
				}
			})
		})
	}
}

func TestDispatchRequiresMatchingShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := testWorker(&Client{routes: &routes{}})
		w.Handlers["job"] = func(context.Context, Invocation) (Outcome, error) {
			t.Error("wrong-shard handler invoked")
			return Completed(), nil
		}
		p, _, done := startPipe(t, w)
		p.in <- testDispatch(1, 2)
		if err := <-done; err != ErrInvalid {
			t.Fatalf("cross-shard dispatch: %v", err)
		}
	})
}

func TestDrainBudgetBoundsMissingAckDespiteHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := testWorker(&Client{routes: &routes{}})
		const budget = 5500 * time.Millisecond
		p, stop, done := startShardPipe(t, shardWorker{Worker: w, shard: 1, drainTimeout: budget})
		p.in <- testDispatch(1, 1)
		if (<-p.out).GetComplete().GetLeaseId() != 1 {
			t.Fatal("missing completion")
		}
		now := time.Now()
		stop()
		if (<-p.out).GetDrain() == nil {
			t.Fatal("missing drain")
		}
		go p.keepWriting()
		go p.keepReading()
		if err := <-done; err != ErrDrainTimeout || time.Since(now) != budget {
			t.Fatalf("unexpected drain outcome %v after %v", err, time.Since(now))
		}
	})
}
