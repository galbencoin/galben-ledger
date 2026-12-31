// Progress and cancellation of the opening.

package ledger

import (
	"context"
	"errors"
	"slices"
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/storage/disk"
)

// countdown is a context that is cancelled after a number of checks.
type countdown struct {
	context.Context
	left int
}

func (c *countdown) Err() error {
	if c.left == 0 {
		return context.Canceled
	}
	c.left--
	return nil
}

func TestOpeningCancelled(t *testing.T) {
	f := setup(t)
	const depth = 5
	frames := f.history(t, depth, f.key)
	f.now = depth * block.MinimumBlockInterval
	// Store the branch, with an intent for its last block, and activate nothing.
	l := f.open(t, nil)
	v := l.View()
	for i, raw := range frames {
		var b block.Block
		check(t, b.UnmarshalBinary(raw))
		next := l.validator.ValidateBlock(v, &b, f.now).View()
		check(t, l.db.Stage(&b, v, next, i == depth-1))
		v = next
	}
	check(t, l.Close())
	open := func(left int, progress disk.Progress) (*Ledger, error) {
		return OpenWithProgress(&countdown{context.Background(), left}, f.cfg, f.net, f.raw, nil, func() uint64 { return f.now }, nil, progress)
	}
	cancelled := 0
	var recovered *Ledger
	for left := 0; recovered == nil; left++ {
		// A cancelled opening must leave the intent for the next one.
		var err error
		if recovered, err = open(left, nil); err != nil {
			cancelled++
			if !errors.Is(err, context.Canceled) {
				t.Fatal("wrong error", left, err)
			}
		}
	}
	if cancelled < 20 || recovered.View().Tip() != v.Tip() || recovered.MaintenanceError() != nil || len(recovered.db.Pending()) != 0 {
		t.Fatal("recovery after the cancellations", cancelled, recovered.View().Height(), recovered.MaintenanceError())
	}
	check(t, recovered.View().Audit())
	check(t, recovered.Close())
}

func TestOpeningStages(t *testing.T) {
	f := setup(t)
	frames := f.history(t, 2, f.key)
	f.now = 2 * block.MinimumBlockInterval
	l := f.open(t, nil)
	var b block.Block
	check(t, b.UnmarshalBinary(frames[0]))
	check(t, l.db.Save(&b, l.View(), l.validator.ValidateBlock(l.View(), &b, f.now).View()))
	check(t, l.Close())
	var stages []string
	l = must(OpenWithProgress(t.Context(), f.cfg, f.net, f.raw, nil, func() uint64 { return f.now }, nil, func(stage string, _, _ uint64) {
		stages = append(stages, stage)
	}))
	reported := len(stages)
	if l.View().Height() != 1 || !slices.Equal(stages, []string{disk.StageOpening, disk.StageRestoring, disk.StageRecovering}) {
		t.Fatal(l.View().Height(), stages)
	}
	// Later operations no longer belong to the opening.
	l.progress("[ledger] Testing")(1, 2)
	if len(stages) != reported {
		t.Fatal("progress reported after the opening")
	}
	check(t, l.Close())
}
