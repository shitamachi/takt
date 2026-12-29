package takt

import (
	"context"
	"io"
	"sync"
	"time"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

type event struct {
	frame *v1.EngineFrame
	err   error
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

type attemptPhase uint8

const (
	running attemptPhase = iota
	pendingSend
	awaitingAck
)

// Only the session loop owns these transitions. The handler can return a
// result, but cannot replenish its own credit or retire another invocation.
type attempt struct {
	cancel context.CancelFunc
	phase  attemptPhase
}

func (w shardWorker) drive(ctx, streamCtx context.Context, stream v1.WorkerService_SessionClient, heartbeat time.Duration, pumps *sync.WaitGroup) error {
	events := make(chan event, 1)
	outbound := make(chan *v1.WorkerFrame)
	sent := make(chan error)
	pumps.Go(func() { receiveFrames(streamCtx, stream, events) })
	pumps.Go(func() { sendFrames(streamCtx, stream, outbound, sent) })

	done := make(chan *v1.WorkerFrame, w.Credits)
	active := make(map[uint64]*attempt)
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
	var drainDeadline <-chan time.Time
	var pending *v1.WorkerFrame
	for {
		if phase == drainRequested && pending == nil {
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Drain{Drain: &v1.WorkerDrain{}}}
		}

		// Keep reading cancellation and ACK frames even under send backpressure.
		var outCh chan<- *v1.WorkerFrame
		var tickCh <-chan time.Time
		var doneCh <-chan *v1.WorkerFrame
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
			if w.drainTimeout > 0 {
				drainDeadline = time.After(w.drainTimeout)
			}
		case <-drainDeadline:
			return ErrDrainTimeout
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
			if complete := pending.GetComplete(); complete != nil {
				// Mark delivery when ownership passes to the writer. An
				// ACK can race with Send returning on a different goroutine.
				active[complete.LeaseId].phase = awaitingAck
			} else if pending.GetDrain() != nil {
				phase = drainSent
			}
			pending = nil
		case <-tickCh:
			hb := &v1.WorkerHeartbeat{InflightLeaseIds: make([]uint64, 0, len(active))}
			for id := range active {
				hb.InflightLeaseIds = append(hb.InflightLeaseIds, id)
			}
			pending = &v1.WorkerFrame{Payload: &v1.WorkerFrame_Heartbeat{Heartbeat: hb}}
		case result := <-doneCh:
			a := active[result.GetComplete().LeaseId]
			if a == nil || a.phase != running {
				return ErrInvalid
			}
			a.phase = pendingSend
			pending = result
		case e := <-events:
			if e.err != nil {
				if e.err == io.EOF && phase == drainSent && len(active) == 0 {
					return nil
				}
				return w.receiveError(stream, e.err)
			}
			if !validFrame(e.frame, true) {
				return ErrInvalid
			}
			readTimer.Reset(silence)
			switch p := e.frame.Payload.(type) {
			case *v1.EngineFrame_Cancel:
				if w.OnCancel != nil {
					w.OnCancel(p.Cancel.LeaseId)
				}
				if a := active[p.Cancel.LeaseId]; a != nil {
					a.cancel()
				}
			case *v1.EngineFrame_Dispatch:
				d := p.Dispatch
				handler := w.Handlers[d.Kind]
				if d.LeaseId == 0 || d.FencingToken.GetShardId() != w.shard ||
					handler == nil || active[d.LeaseId] != nil || len(active) >= int(w.Credits) {
					return ErrInvalid
				}
				run, cancel := context.WithCancel(streamCtx)
				active[d.LeaseId] = &attempt{cancel: cancel, phase: running}
				go func() {
					defer cancel()
					completion := w.invoke(run, handler, d)
					select {
					case done <- completion:
					case <-streamCtx.Done():
					}
				}()
			case *v1.EngineFrame_CompleteAck:
				id := p.CompleteAck.LeaseId
				a := active[id]
				if a == nil || a.phase != awaitingAck {
					return ErrInvalid
				}
				a.cancel()
				delete(active, id)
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
