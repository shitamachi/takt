package takt

import (
	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
	"github.com/zeebo/xxh3"
)

func dataShard(total uint32, key, id string) uint32 {
	if key == "" {
		key = id
	}
	return uint32(xxh3.HashString(key)%uint64(max(total, 1))) + 1
}
func target(total uint32, req any) uint32 {
	switch r := req.(type) {
	case *v1.SubmitJobRequest:
		return dataShard(total, r.GetSpec().GetShardKey(), r.GetSpec().GetId())
	case *v1.UpsertMonitorRequest:
		return dataShard(total, r.GetSpec().GetShardKey(), r.GetSpec().GetId())
	case interface {
		GetShardKey() string
		GetId() string
	}:
		return dataShard(total, r.GetShardKey(), r.GetId())
	case *v1.GetRequestInput:
		return dataShard(total, r.GetShardKey(), r.GetJobId())
	case *v1.GetFailedExclusiveRequest:
		if r.ShardKey != "" {
			return dataShard(total, r.ShardKey, "")
		}
		return max(1, r.ShardId)
	case interface{ GetShardId() uint32 }:
		return max(1, r.GetShardId())
	case interface{ GetFencingToken() *v1.FencingToken }:
		return r.GetFencingToken().GetShardId()
	}
	return 1
}
func poolName(req any) string {
	switch r := req.(type) {
	case *v1.AcquireBatchRequest:
		if len(r.Demands) > 0 {
			return r.Demands[0].Pool
		}
	case *v1.ReportCallRequest:
		return r.Pool
	case *v1.ReleaseResourceRequest:
		return r.Pool
	}
	return ""
}
