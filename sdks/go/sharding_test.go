package takt

import (
	"encoding/csv"
	"errors"
	"os"
	"strconv"
	"testing"

	v1 "github.com/shitamachi/takt/sdks/go/gen/takt/v1"
)

func TestCrossLanguageRouting(t *testing.T) {
	f, err := os.Open("../rust/tests/data/routing.tsv")
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Stat("../../Cargo.toml"); errors.Is(statErr, os.ErrNotExist) {
			t.Skip("cross-language fixture requires the repository checkout")
		}
	}
	must(t, err)
	defer f.Close()
	reader := csv.NewReader(f)
	reader.Comma = '\t'
	reader.FieldsPerRecord = 4
	rows, err := reader.ReadAll()
	must(t, err)
	if len(rows) == 0 {
		t.Fatal("empty routing vectors")
	}
	for _, row := range rows {
		id, key := row[0], row[1]
		total, err := strconv.ParseUint(row[2], 10, 32)
		must(t, err)
		want, err := strconv.ParseUint(row[3], 10, 32)
		must(t, err)
		for _, request := range []any{
			&v1.SubmitJobRequest{Spec: &v1.JobSpec{Id: id, ShardKey: key}},
			&v1.UpsertMonitorRequest{Spec: &v1.MonitorSpec{Id: id, ShardKey: key}},
			&v1.GetMonitorRequest{Id: id, ShardKey: key},
			&v1.GetJobRequest{Id: id, ShardKey: key},
			&v1.GetRequestInput{JobId: id, ShardKey: key},
			&v1.CancelJobRequest{Id: id, ShardKey: key},
			&v1.AcknowledgeJobRequest{Id: id, ShardKey: key},
		} {
			if got := target(uint32(total), request); got != uint32(want) {
				t.Fatalf("%T on %d shards routed to %d, want %d", request, total, got, want)
			}
		}
	}
}
