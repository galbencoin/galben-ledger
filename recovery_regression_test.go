// Regressions in the recovery of local and detached blocks.

package ledger

import (
	"errors"
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

func TestRemoteBeforeLocalActivation(t *testing.T) {
	for _, scenario := range []string{"count", "bytes", "higher work", "earlier activation"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup(t)
			l := f.open(t, nil)
			if scenario == "earlier activation" {
				f.now = block.MinimumBlockInterval
			}
			var locals [][]byte
			for range 2 {
				key := must(identity.GenerateKey())
				job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
				raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), key)
				if r.Status != validation.PendingActivation {
					t.Fatal(r)
				}
				locals = append(locals, raw)
			}
			f.now = 0
			if scenario == "higher work" {
				if r := l.Add(f.withdraw(identity.DeriveAddress(f.key.PublicKey()))); r.Status != validation.Valid {
					t.Fatal(r)
				}
				if r := l.Add(f.transfer(state.Address{77}, "0.00001")); r.Status != validation.PendingFunding {
					t.Fatal(r)
				}
			}
			remote := f.seal(l)
			f.now = block.MinimumBlockInterval + protocol.MaxFutureTimestamp
			future := f.seal(l)
			f.now = 0
			check(t, l.Close())
			if scenario == "bytes" {
				f.cfg.Validation.MaxPendingBlocksMemory = uint64(max(len(remote), len(locals[0]), len(locals[1]), len(future)))
			} else {
				f.cfg.Validation.MaxPendingBlocks = 1
			}
			l = f.open(t, nil)
			if scenario == "bytes" {
				if r := l.Submit(future); r.Status != validation.ResourceLimit {
					t.Fatal("deferred sibling consumed the recovery budget", r)
				}
			}
			if scenario == "earlier activation" {
				if r := l.Submit(remote); r.Status != validation.PendingActivation {
					t.Fatal("later locals blocked an earlier remote", r)
				}
			} else {
				if r := l.Submit(remote); r.Status != validation.ResourceLimit || !errors.Is(r.Err, validation.ErrCapacity) {
					t.Fatal("remote took the recovery slot", r)
				}
				if ready, _, used := l.queue.Stats(); ready != 0 || used != 0 {
					t.Fatal("rejected remote consumed capacity")
				}
			}
			f.now = block.MinimumBlockInterval
			check(t, l.Process())
			if scenario == "earlier activation" {
				if l.View().Tip() != frameID(remote) {
					t.Fatal("earlier remote did not activate")
				}
				f.now *= 2
			} else if l.View().Tip() != frameID(locals[0]) {
				t.Fatal("earlier durable sibling lost priority")
			}
			for range 2 {
				check(t, l.Process())
			}
			if scenario != "earlier activation" {
				if r := l.Submit(remote); r.Status != validation.Valid {
					t.Fatal("retry failed", r)
				}
			}
			want := frameID(locals[0])
			if scenario == "higher work" || scenario == "earlier activation" {
				want = frameID(remote)
			}
			if l.View().Tip() != want || l.HasPendingActivation() || len(l.db.LocalCandidates()) != 0 || len(l.db.Pending()) != 0 {
				t.Fatal("unexpected tip or unfinished recovery")
			}
			check(t, l.View().Audit())
		})
	}
}

func TestDetachedBlockCapacity(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	main := f.history(t, 2, f.key)
	side := f.history(t, 3, must(identity.GenerateKey()))
	f.now = 3 * block.MinimumBlockInterval
	check(t, l.Adopt(main))
	// Fill the queue with retained bodies to force a successful drain.
	l.mu.Lock()
	l.detached = make([]detachedBlock, transaction.MaxTransactionValidityBlocks)
	for i := range l.detached {
		l.detached[i] = detachedBlock{id: frameID(main[1]), height: 2}
	}
	l.mu.Unlock()
	check(t, l.Adopt(side))
	check(t, l.MaintenanceError())
	if len(l.detached) != 0 || l.ReinsertionStats().DroppedBlocks != 2 {
		t.Fatal("lost overflow count after draining", l.ReinsertionStats())
	}
	// Simulate another publication while a missing block is being fetched.
	l.mu.Lock()
	l.detached = []detachedBlock{{id: state.Hash{1}, height: 1}}
	l.mu.Unlock()
	released := false
	l.SetFetcher(func(state.Hash) ([]byte, func(), error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.detached = make([]detachedBlock, transaction.MaxTransactionValidityBlocks)
		l.detached[len(l.detached)-1].branch = &detachedBranch{blocks: 1, release: func() { released = true }}
		return nil, nil, disk.ErrMissing
	})
	l.retryDetached(true)
	if !released || l.ReinsertionStats().DroppedBlocks != 3 || !errors.Is(l.MaintenanceError(), validation.ErrCapacity) {
		t.Fatal("merge overflow was not recorded or released")
	}
}

func TestSiblingPublicationUsesSharedParent(t *testing.T) {
	f := setup(t)
	main := f.history(t, 1, must(identity.GenerateKey()))
	side := f.history(t, 1, f.key)
	f.now = block.MinimumBlockInterval
	other := *f
	other.cfg.DataDir = t.TempDir()
	builder := other.open(t, nil)
	check(t, builder.Adopt(side))
	parent := builder.View()
	first := other.seal(builder)
	if r := builder.Add(f.transfer(identity.Address{77}, "0.00001")); r.Status != validation.Valid {
		t.Fatal(r)
	}
	second := other.seal(builder)
	f.now = 2 * block.MinimumBlockInterval
	var l *Ledger
	var result validation.Result
	l, armed := f.openWithClock(t, func() { result = l.queue.Submit(parent, second) })
	check(t, l.Adopt(main))
	check(t, l.Adopt(side))
	if l.View().Tip() != frameID(main[0]) {
		t.Fatal("wrong initial tip")
	}
	// Admit the stronger sibling after the first claim is durable, before publication.
	l.queue.SetHistoryProtector(func(id state.Hash) (func(), error) {
		release, err := l.db.ProtectHistory(id)
		if err != nil {
			return nil, err
		}
		return func() {
			release()
			if result.Status != validation.Valid {
				armed.Store(true)
			}
		}, nil
	})
	if r := l.Submit(first); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if result.Status != validation.Valid || l.View().Tip() != frameID(second) {
		t.Fatal("missing second publication", result)
	}
	check(t, l.View().Audit())
	if l.ReinsertionStats().Attempts != 1 {
		t.Error("expected only the withdrawal from the original chain")
	}
}
