// Blocks and branches that wait for their activation time.

package ledger

import (
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
)

// waitingFixture returns a ledger with an active chain and its frames.
func waitingFixture(t *testing.T, depth int) (*fixture, *Ledger, [][]byte) {
	t.Helper()
	f := setup(t)
	frames := f.history(t, depth, f.key)
	f.now = uint64(depth) * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(frames))
	if l.View().Height() != uint64(depth) {
		t.Fatal("fixture chain not active")
	}
	return f, l, frames
}

// rival seals a block by a new producer on top of the given frames.
func (f *fixture) rival(t *testing.T, frames [][]byte) []byte {
	t.Helper()
	other := *f
	other.cfg.DataDir = t.TempDir()
	l := other.open(t, nil)
	if len(frames) != 0 {
		check(t, l.Adopt(frames))
	}
	return other.seal(l)
}

func (f *fixture) submit(t *testing.T, l *Ledger, raw []byte, want validation.Status) {
	t.Helper()
	if r := l.Submit(raw); r.Status != want {
		t.Fatal(r)
	}
}

// A lower branch must neither pause mining nor repeat its rollback per cycle.
func TestWaitingLowerBranch(t *testing.T) {
	const depth, cycles = 8, 5
	for _, common := range []int{0, 1, 3} {
		f, l, frames := waitingFixture(t, depth)
		tip := l.View()
		want := uint64(depth - common)
		if common == 0 {
			want = 0
		}
		first, second := f.rival(t, frames[:common]), f.rival(t, frames[:common])
		for i, raw := range [][]byte{first, second} {
			f.submit(t, l, raw, validation.PendingActivation)
			for range cycles {
				check(t, l.Process())
				if l.HasPendingActivation() {
					t.Fatal("lower branch reported as a pending activation", i)
				}
			}
			// Siblings share the rebuilt parent.
			if got := l.rollbacks.Load(); got != want || l.replays.Load() != 0 {
				t.Fatal("repeated rollback", i, got, want, l.replays.Load())
			}
		}
		f.now += block.MinimumBlockInterval
		check(t, l.Process())
		if got := l.rollbacks.Load(); got != want || l.View() != tip {
			t.Fatal("activation repeated the rollback or changed the tip", got, want)
		}
		for _, raw := range [][]byte{first, second} {
			if len(must(l.Block(frameID(raw)))) == 0 {
				t.Fatal("lower branch not archived")
			}
		}
		if len(l.pending)+len(l.prepared) != 0 || l.resolved != (resolution{}) {
			t.Fatal("finished family retained")
		}
	}
}

func TestPendingActivationOfBetterBlocks(t *testing.T) {
	f, l, frames := waitingFixture(t, 3)
	pending := func(step string, want bool) {
		t.Helper()
		if got := l.HasPendingActivation(); got != want {
			t.Fatal("wrong pause", step, got)
		}
	}
	// A sibling of the tip has the same work and cannot replace it.
	f.submit(t, l, f.rival(t, frames[:2]), validation.PendingActivation)
	pending("sibling", false)
	child := f.rival(t, frames)
	f.submit(t, l, child, validation.PendingActivation)
	pending("child", true)
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != frameID(child) {
		t.Fatal("child not activated")
	}
	pending("activated child", false)
	// A side branch counts once its last block has more work than the tip.
	branch := *f
	branch.cfg.DataDir = t.TempDir()
	branch.now = 2 * block.MinimumBlockInterval
	side := branch.open(t, nil)
	check(t, side.Adopt(frames[:2]))
	key := must(identity.GenerateKey())
	for range 2 {
		f.submit(t, l, branch.mine(t, side, key), validation.Valid)
		pending("side branch", false)
	}
	branch.now = f.now
	f.submit(t, l, branch.seal(side), validation.PendingActivation)
	pending("better side branch", true)
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Height() != 5 || l.View().Tip() == frameID(child) {
		t.Fatal("better branch not activated")
	}
	pending("activated branch", false)
	check(t, l.View().Audit())
}

// A local block left on a lower branch waits in the store without a pause.
func TestLocalLowerCandidate(t *testing.T) {
	f := setup(t)
	main := f.history(t, 1, f.key)
	side := f.history(t, 3, must(identity.GenerateKey()))
	f.now = block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	f.now = 3 * block.MinimumBlockInterval
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation || !l.HasPendingActivation() {
		t.Fatal("local block does not pause mining", r)
	}
	check(t, l.Adopt(side))
	for range 2 {
		if l.View().Tip() != frameID(side[2]) || len(l.db.LocalCandidates()) != 1 {
			t.Fatal("wrong fixture")
		}
		if l.HasPendingActivation() {
			t.Fatal("lower local block paused mining")
		}
		check(t, l.Close())
		l = f.open(t, nil)
	}
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != frameID(side[2]) || len(l.db.LocalCandidates()) != 0 || len(must(l.Block(frameID(raw)))) == 0 {
		t.Fatal("lower local block not archived")
	}
}

func TestParentRebuiltAfterTipChange(t *testing.T) {
	f, l, frames := waitingFixture(t, 4)
	f.submit(t, l, f.rival(t, frames[:1]), validation.PendingActivation)
	if l.rollbacks.Load() != 3 || l.resolved.parent.Height() != 1 {
		t.Fatal("parent not retained", l.rollbacks.Load())
	}
	child := f.rival(t, frames)
	f.submit(t, l, child, validation.PendingActivation)
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != frameID(child) || l.resolved != (resolution{}) {
		t.Fatal("stale parent retained")
	}
	f.submit(t, l, f.rival(t, frames[:1]), validation.PendingActivation)
	if l.resolved.base != l.View() || l.resolved.fork != 1 {
		t.Fatal("parent belongs to another tip")
	}
	check(t, l.MaintenanceError())
}

func TestDamagedUndoAboveGenesis(t *testing.T) {
	f := setup(t)
	frames, _, start := f.payments(t, 1, 3)
	side, now := start.branch(t, frames[0], 4)
	f.now = now
	l := f.open(t, nil)
	check(t, l.Adopt(frames))
	f.damageUndo(t, must(l.Record(frameID(frames[1]))))
	check(t, l.Adopt(side))
	if l.View().Tip() != frameID(side[3]) || l.replays.Load() == 0 {
		t.Fatal("damaged undo data stopped the reorganization")
	}
	check(t, l.MaintenanceError())
	check(t, l.View().Audit())
}

func TestPromotedBlocks(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	later := uint64(block.MinimumBlockInterval + protocol.MaxFutureTimestamp)
	f.now = later
	raw := f.seal(l)
	f.now = 0
	f.submit(t, l, raw, validation.PendingValidation)
	check(t, l.Process())
	if len(l.Promoted()) != 0 {
		t.Fatal("deferred block announced")
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Process())
	if ids := l.Promoted(); len(ids) != 1 || ids[0] != frameID(raw) || must(l.Frame(ids[0])) == nil || l.View().Tip() == ids[0] {
		t.Fatal("promotion not reported before the activation", len(ids))
	}
	if len(l.Promoted()) != 0 {
		t.Fatal("promotion reported twice")
	}
}

// A pruned node downloads the history of a waiting block once.
func TestWaitingBlockFetchesHistoryOnce(t *testing.T) {
	f := setup(t)
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	frames := f.history(t, 4, f.key)
	f.now = 4 * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(frames))
	records := map[state.Hash]disk.Record{}
	for _, raw := range frames[:3] {
		records[frameID(raw)] = must(l.Record(frameID(raw)))
	}
	check(t, l.Close())
	pruneFixture(t, f, records)
	requests := 0
	l = f.open(t, func(id state.Hash) ([]byte, error) {
		requests++
		return source(frames)[id], nil
	})
	f.submit(t, l, f.rival(t, frames[:2]), validation.PendingActivation)
	for range 5 {
		check(t, l.Process())
	}
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if requests != 2 || l.View().Tip() != frameID(frames[3]) {
		t.Fatal("history downloaded again", requests)
	}
}
