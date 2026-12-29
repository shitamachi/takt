// Package takt implements the control, worker, and resource governance SDKs for Takt.
package takt

import (
	"context"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

// Typed protocol enum aliases so callers avoid raw protobuf integer constants.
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

// Monitor wraps a protobuf MonitorSpec with redacted logging.
type Monitor struct{ *v1.MonitorSpec }

// Job wraps a protobuf JobSpec with redacted logging.
type Job struct{ *v1.JobSpec }

// Policy wraps a protobuf SchedulePolicy with redacted logging.
type Policy struct{ *v1.SchedulePolicy }

// QuotaGuard aliases the protobuf quota charge specification.
type QuotaGuard = v1.QuotaGuard

// FencingToken identifies one monotonic fenced execution attempt on a shard.
type FencingToken struct {
	ShardID  uint32
	Term     uint64
	LogIndex uint64
	Attempt  uint64
}

// Invocation holds the metadata, payload, checkpoint, and lease-scoped GovernorClient for one attempt.
type Invocation struct {
	ID, Kind, Namespace                   string
	EntityKind                            v1.EntityKind
	LeaseID, Window, Revision, DeadlineMS uint64
	Token                                 FencingToken
	PayloadVersion                        uint32
	Payload, Checkpoint                   []byte
	Governor                              *GovernorClient
}

// Handler executes a single fenced invocation. Returning an error maps to Retryable.
type Handler func(context.Context, Invocation) (Outcome, error)

// Outcome represents the completion result returned by a Handler.
type Outcome struct{ value *v1.Outcome }

// FromProto wraps a raw protobuf Outcome.
func FromProto(o *v1.Outcome) Outcome { return Outcome{o} }

// Completed reports successful execution.
func Completed() Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Completed{Completed: &v1.OutcomeCompleted{}}})
}

// Skipped reports a deliberately skipped invocation.
func Skipped() Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Skipped{Skipped: &v1.OutcomeSkipped{}}})
}

// Deferred reschedules execution until at least until (UTC milliseconds).
func Deferred(until uint64) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Deferred{Deferred: &v1.OutcomeDeferred{UntilMs: until}}})
}

// Retryable requests a retry under the execution backoff policy, or at explicit until (UTC ms).
func Retryable(until *uint64) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Retryable{Retryable: &v1.OutcomeRetryable{UntilMs: until}}})
}

// Failed reports a permanent terminal failure with a non-sensitive reason string.
func Failed(reason string) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_PermanentFailure{PermanentFailure: &v1.OutcomePermanentFailure{Reason: reason}}})
}

// Yield suspends a job until until (UTC ms), saving a bounded checkpoint.
func Yield(until uint64, checkpoint []byte, rebuildable bool) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_Yield{Yield: &v1.OutcomeYield{UntilMs: until, Checkpoint: checkpoint, Rebuildable: rebuildable}}})
}

// CompletionNext advances a completion-driven monitor to its next due timestamp and progress checkpoint.
func CompletionNext(next uint64, skipped bool, progress []byte) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_CompletionNext{CompletionNext: &v1.OutcomeCompletionNext{NextDueMs: next, Skipped: skipped, NextProgressCheckpoint: progress}}})
}

// PolicyResult selects a declarative SchedulePolicy rule by numeric outcome tag and variant.
func PolicyResult(tag, variant uint32) Outcome {
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_PolicyResult{PolicyResult: &v1.OutcomePolicyResult{OutcomeTag: tag, Variant: variant}}})
}

// EmitBatch atomically advances a monitor checkpoint, enqueues same-shard child jobs, and optionally acknowledges held failures.
func EmitBatch(next uint64, checkpoint []byte, children []Job, acks ...string) Outcome {
	page := &v1.OutcomeEmitBatch{NextDueMs: next, Checkpoint: checkpoint, AckFailureJobIds: acks}
	for _, j := range children {
		page.Children = append(page.Children, j.JobSpec)
	}
	return FromProto(&v1.Outcome{Kind: &v1.Outcome_EmitBatch{EmitBatch: page}})
}
