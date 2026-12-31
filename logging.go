package ledger

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
)

// discard receives the messages of a ledger without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the ledger. It is never nil.
func (l *Ledger) log() *slog.Logger {
	if l.logger == nil {
		return discard
	}
	return l.logger
}

// hashValue formats a hash only if its message is written.
type hashValue state.Hash

// LogValue returns the hash in hexadecimal.
func (h hashValue) LogValue() slog.Value { return slog.StringValue(hex.EncodeToString(h[:])) }

// progressInterval separates two messages about the same operation.
const progressInterval = 10 * time.Second

// progress returns a function that reports the advance of a long operation at
// most once per interval. An operation that ends earlier adds no messages.
func (l *Ledger) progress(message string) func(done, total uint64) {
	start := time.Now()
	last := start
	return func(done, total uint64) {
		// Only the recovery of an opening has someone waiting for it.
		if l.db != nil {
			l.db.Report(disk.StageRecovering, done, total)
		}
		now := time.Now()
		if now.Sub(last) < progressInterval {
			return
		}
		last = now
		l.log().Info(message, "done", done, "total", total, "percent", percent(done, total), "elapsed", now.Sub(start).Round(time.Second))
	}
}

// percent rounds down to two decimals, so that only a finished operation shows
// 100.
func percent(done, total uint64) float64 {
	if done >= total {
		return 100
	}
	return math.Floor(float64(done)/float64(total)*10000) / 100
}

// Cause returns a stable category of an error that is safe to log. The text of
// the error can contain local paths.
func Cause(err error) string {
	switch {
	case errors.Is(err, disk.ErrUncertain):
		return "storage_uncertain"
	case errors.Is(err, disk.ErrClosed):
		return "storage_closed"
	case errors.Is(err, blockfile.ErrSpace):
		return "disk_space"
	case errors.Is(err, disk.ErrLocalCapacity):
		return "local_capacity"
	case errors.Is(err, disk.ErrDamaged):
		return "damaged_data"
	case errors.Is(err, ErrHistoryPending):
		return "history_pending"
	case errors.Is(err, ErrDeferred):
		return "deferred"
	case errors.Is(err, ErrStaleMiningJob):
		return "stale_job"
	case errors.Is(err, disk.ErrMissing):
		return "missing_data"
	case errors.Is(err, blockfile.ErrCorrupt):
		return "corrupt_data"
	}
	return validation.Cause(err)
}

// logIssue records when a background operation starts to fail, changes its
// cause or recovers. The caller holds mu and updates the issue afterwards.
func (l *Ledger) logIssue(op string, err error) {
	previous := l.issues[op]
	if err == nil {
		if previous != nil {
			l.log().Info("[ledger] Background operation recovered", "operation", op, "previous_cause", Cause(previous))
		}
		return
	}
	if previous != nil && Cause(previous) == Cause(err) {
		return
	}
	// A body that waits for a source is not a local failure.
	if errors.Is(err, ErrHistoryPending) {
		l.log().Info("[ledger] Waiting for a missing block body", "operation", op, "cause", Cause(err))
		return
	}
	l.log().Warn("[ledger] Background operation failed", "operation", op, "cause", Cause(err))
}

// logSubmission records the decision about a block received from a peer or
// mined by this node.
func (l *Ledger) logSubmission(raw []byte, local bool, r validation.Result, elapsed time.Duration) {
	if len(raw) < block.HashSize {
		return
	}
	l.log().Debug("[ledger] Block submitted", "block_id", hashValue(raw[:block.HashSize]), "local", local, "status", r.Status.String(), "cause", Cause(r.Err),
		"bytes", len(raw), "duration", elapsed)
}
