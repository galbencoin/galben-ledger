// Life cycle messages, progress and stable causes of the ledger.

package ledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/storage/disk"
)

func TestLedgerLogging(t *testing.T) {
	f := setup(t)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	l := must(OpenWithLogger(f.cfg, f.net, f.raw, nil, func() uint64 { return f.now }, logger))
	raw := f.mine(t, l, f.key)
	check(t, l.Close())
	got := logs.String()
	for _, want := range []string{`"[ledger] Ledger ready"`, `"[ledger] Block submitted"`, `"[ledger] Chain tip activated"`, `"[ledger] Ledger closed"`, `"[mining] Job built"`} {
		if strings.Count(got, want) != 1 {
			t.Fatal(want, got)
		}
	}
	if !strings.Contains(got, fmt.Sprintf(`"tip":"%x"`, raw[:64])) || strings.Contains(got, f.cfg.DataDir) {
		t.Fatal(got)
	}
	for want, err := range map[string]error{"none": nil, "storage_closed": disk.ErrClosed, "stale_job": ErrStaleMiningJob, "other": errors.New(f.cfg.DataDir)} {
		if name := Cause(err); name != want {
			t.Fatal(name, want)
		}
	}
}

func TestLedgerProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		l := &Ledger{logger: slog.New(slog.NewJSONHandler(&logs, nil))}
		step := l.progress("[ledger] Testing")
		for done := range uint64(20) {
			time.Sleep(time.Second)
			step(done, 30)
		}
		var row struct {
			Msg         string
			Done, Total uint64
			Percent     float64
			Elapsed     time.Duration
		}
		d := json.NewDecoder(&logs)
		for _, want := range []float64{30, 63.33} {
			if err := d.Decode(&row); err != nil || row.Percent != want || row.Msg != "[ledger] Testing" {
				t.Fatal(row, err)
			}
		}
		if d.More() || row.Done != 19 || row.Total != 30 || row.Elapsed != 20*time.Second {
			t.Fatal(row)
		}
	})
}
