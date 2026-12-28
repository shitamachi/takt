// Package takt implements the single-shard control, worker and resource APIs.
package takt

import (
	"context"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

const (
	UpdateApplyWhenIdle  = v1.UpdateMode_UPDATE_MODE_APPLY_WHEN_IDLE
	UpdateImmediate      = v1.UpdateMode_UPDATE_MODE_IMMEDIATE_CANCEL_IN_FLIGHT
	UpdateContinue       = v1.UpdateMode_UPDATE_MODE_KEEP_IN_FLIGHT_CONTINUE
	HoldUntilFailureAck  = v1.RetentionHold_RETENTION_HOLD_UNTIL_FAILURE_ACK
	HoldUntilTerminalAck = v1.RetentionHold_RETENTION_HOLD_UNTIL_TERMINAL_ACK
	Reclaimable          = v1.RetentionHold_RETENTION_HOLD_RECLAIMABLE
	CallHealthy          = v1.CallOutcome_CALL_OUTCOME_HEALTHY
	CallResourceFailure  = v1.CallOutcome_CALL_OUTCOME_RESOURCE_FAILURE
	CallNeutral          = v1.CallOutcome_CALL_OUTCOME_NEUTRAL
)

type Monitor struct{ *v1.MonitorSpec }
type Job struct{ *v1.JobSpec }
type Policy struct{ *v1.SchedulePolicy }
type QuotaGuard = v1.QuotaGuard
type Invocation struct {
	ID, Kind, Namespace                   string
	EntityKind                            v1.EntityKind
	LeaseID, Window, Revision, DeadlineMS uint64
	PayloadVersion                        uint32
	Payload, Checkpoint                   []byte
	Governor                              *GovernorClient
}
type Handler func(context.Context, Invocation) (Outcome, error)
type Outcome struct{ value *v1.Outcome }

func FromProto(o *v1.Outcome) Outcome { return Outcome{o} }
func Completed() Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Completed{Completed: &v1.OutcomeCompleted{}}})
}
func Skipped() Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Skipped{Skipped: &v1.OutcomeSkipped{}}})
}
func Deferred(until uint64) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Deferred{Deferred: &v1.OutcomeDeferred{UntilMs: until}}})
}
func Retryable(until *uint64) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Retryable{Retryable: &v1.OutcomeRetryable{UntilMs: until}}})
}
func Failed(reason string) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_PermanentFailure{PermanentFailure: &v1.OutcomePermanentFailure{Reason: reason}}})
}
func Yield(until uint64, checkpoint []byte, rebuildable bool) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Yield{Yield: &v1.OutcomeYield{UntilMs: until, Checkpoint: checkpoint, Rebuildable: rebuildable}}})
}
func CompletionNext(next uint64, skipped bool, progress []byte) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_CompletionNext{CompletionNext: &v1.OutcomeCompletionNext{NextDueMs: next, Skipped: skipped, NextProgressCheckpoint: progress}}})
}
func PolicyResult(tag, variant uint32) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_PolicyResult{PolicyResult: &v1.OutcomePolicyResult{OutcomeTag: tag, Variant: variant}}})
}
func EmitBatch(next uint64, checkpoint []byte, children []Job, acks ...string) Outcome {
	page := &v1.OutcomeEmitBatch{NextDueMs: next, Checkpoint: checkpoint, AckFailureJobIds: acks}
	for _, j := range children {
		page.Children = append(page.Children, j.JobSpec)
	}
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_EmitBatch{EmitBatch: page}})
}
