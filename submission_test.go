// Results of submitted blocks and requests for missing history.

package ledger

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// openWithClock runs hook once, on the first clock read after arming it.
func (f *fixture) openWithClock(t *testing.T, hook func()) (*Ledger, *atomic.Bool) {
	armed := new(atomic.Bool)
	l := must(Open(f.cfg, f.net, f.raw, nil, func() uint64 {
		if armed.CompareAndSwap(true, false) {
			hook()
		}
		return f.now
	}))
	t.Cleanup(func() { check(t, l.Close()) })
	return l, armed
}

func (f *fixture) seal(l *Ledger) []byte {
	key := must(identity.GenerateKey())
	job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
	return must(job.Seal(solve(job.Challenge(), true), l.View(), key, f.now))
}

func TestSubmitReportsOwnResult(t *testing.T) {
	t.Run("full queue", func(t *testing.T) {
		f := setup(t)
		f.cfg.Validation.MaxPendingBlocks = 1
		l := f.open(t, nil)
		ready := f.seal(l)
		// The other frames start beyond the clock window.
		later := uint64(block.MinimumBlockInterval + protocol.MaxFutureTimestamp)
		f.now = later
		future := [][]byte{f.seal(l), f.seal(l)}
		f.now = 0
		for _, raw := range future {
			if r := l.Submit(raw); r.Status != validation.PendingValidation {
				t.Fatal(r)
			}
		}
		f.now = later
		if r := l.Submit(ready); r.Status != validation.Valid || r.Err != nil || l.View().Tip() != frameID(ready) {
			t.Fatal("a sibling replaced the result of the active block", r)
		}
		if err := l.MaintenanceError(); !errors.Is(err, validation.ErrCapacity) {
			t.Fatal("hidden sibling failure", err)
		}
	})
	t.Run("changed tip", func(t *testing.T) {
		f := setup(t)
		var l *Ledger
		var sibling []byte
		l, armed := f.openWithClock(t, func() {
			// The queue lock is held. Adoption does not need it.
			done := make(chan error)
			go func() { done <- l.Adopt([][]byte{sibling}) }()
			check(t, <-done)
		})
		raw := f.seal(l)
		sibling = f.seal(l)
		f.now = block.MinimumBlockInterval
		// Arm at admission. The next queue clock read follows the base snapshot.
		l.now = func() uint64 { return f.now }
		l.queue.SetHistoryProtector(func(id state.Hash) (func(), error) {
			armed.Store(true)
			return l.db.ProtectHistory(id)
		})
		if r := l.Submit(raw); r.Status != validation.Valid || r.Err != nil || l.View().Tip() != frameID(sibling) {
			t.Fatal("stored block reported without context", r)
		}
		if err := l.MaintenanceError(); !errors.Is(err, state.ErrParent) || len(l.db.Pending()) != 1 {
			t.Fatal("lost the unfinished publication", err)
		}
		check(t, l.Process())
		check(t, l.MaintenanceError())
		if l.View().Tip() != frameID(sibling) || l.HasPendingActivation() || !bytes.Equal(must(l.Block(frameID(raw))), raw) {
			t.Fatal("alternative not resolved")
		}
	})
	t.Run("storage failure", func(t *testing.T) {
		f := setup(t)
		l := f.open(t, nil)
		raw := f.seal(l)
		f.now = block.MinimumBlockInterval
		failure := errors.New("write failed")
		id := frameID(raw)
		if l.accepted(id, &blockError{id, failure}) || !l.accepted(id, &blockError{state.Hash{1}, failure}) || l.accepted(id, &blockError{state.Hash{1}, disk.ErrUncertain}) {
			t.Fatal("wrong owner of a write failure")
		}
		dir := filepath.Join(f.cfg.Directory(f.net.Mode), "blocks")
		check(t, os.Rename(dir, dir+".paused"))
		if r := l.Submit(raw); r.Status != validation.MissingContext || r.Err == nil || l.View().Height() != 0 {
			t.Fatal("hidden write failure", r)
		}
		check(t, os.Rename(dir+".paused", dir))
		check(t, l.Process())
		if l.View().Tip() != id {
			t.Fatal("lost frame")
		}
	})
}

func TestLocalValidationOutsideLock(t *testing.T) {
	for _, scenario := range []string{"readers", "changed tip"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup(t)
			entered, resume := make(chan struct{}), make(chan struct{})
			l, armed := f.openWithClock(t, func() {
				close(entered)
				<-resume
			})
			raw, sibling := f.seal(l), f.seal(l)
			f.now = block.MinimumBlockInterval
			parent := l.View()
			result := make(chan validation.Result, 1)
			armed.Store(true)
			go func() { result <- l.submit(raw, parent) }()
			wait := func(done <-chan struct{}, failure string) {
				t.Helper()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					close(resume)
					t.Fatal(failure)
				}
			}
			wait(entered, "validation did not start")
			free := make(chan struct{})
			go func() {
				defer close(free)
				// A waiting writer would also block every new reader.
				l.report("test", nil)
				l.View()
				if scenario == "changed tip" {
					check(t, l.Adopt([][]byte{sibling}))
				}
			}()
			wait(free, "local validation blocked the ledger")
			close(resume)
			r := <-result
			if scenario == "readers" {
				if r.Status != validation.Valid || l.View().Tip() != frameID(raw) {
					t.Fatal(r)
				}
				return
			}
			if !errors.Is(r.Err, state.ErrParent) || l.View().Tip() != frameID(sibling) || l.HasPendingActivation() {
				t.Fatal("stale local block accepted", r)
			}
			if _, err := l.Record(frameID(raw)); !errors.Is(err, disk.ErrMissing) {
				t.Fatal("stale local block left a record", err)
			}
		})
	}
}

// missingIntent returns a ledger with a better branch whose body is lost.
func missingIntent(t *testing.T, f *fixture) (*Ledger, state.Hash, [][]byte) {
	t.Helper()
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	depth := config.MaxAlternativeBranchDepth + 1
	main := f.history(t, depth, f.key)
	side := f.history(t, depth+2, must(identity.GenerateKey()))
	f.now = uint64(depth+2) * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	v := l.initial
	for i, raw := range side {
		frame := must(disk.DecodeFrame(raw))
		next := frame.Validate(l.validator, v, f.now).View()
		check(t, l.db.StageFrame(frame, v, next, i == len(side)-1))
		v = next
	}
	gap := frameID(side[1])
	record := must(l.Record(gap))
	check(t, l.Close())
	pruneFixture(t, f, map[state.Hash]disk.Record{gap: record})
	return f.open(t, nil), gap, side
}

func TestHistoryRequestDelay(t *testing.T) {
	f := setup(t)
	l, gap, side := missingIntent(t, f)
	var requests atomic.Int32
	online := false
	l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
		if id != gap {
			t.Error("requested a retained body")
		}
		requests.Add(1)
		if online {
			return side[1], func() {}, nil
		}
		return nil, nil, disk.ErrMissing
	})
	clock := l.elapsed()
	l.elapsed = func() time.Time { return clock }
	expect := func(want int32) {
		t.Helper()
		for range 3 {
			if err := l.Process(); !errors.Is(err, ErrHistoryPending) || !l.HasPendingActivation() {
				t.Fatal("lost pending history", err)
			}
		}
		if got := requests.Load(); got != want {
			t.Fatal("unexpected requests", got, want)
		}
	}
	expect(1)
	// A child waiting for the same body shares its delay.
	child := f.history(t, 1, f.key)[0]
	if r := l.queue.DeferContext(l.initial.Config(), child); r.Status != validation.MissingContext {
		t.Fatal(r)
	}
	expect(1)
	clock = clock.Add(time.Second)
	expect(2)
	clock = clock.Add(time.Second)
	expect(2)
	clock = clock.Add(time.Second)
	expect(3)
	l.WakeHistory()
	expect(4)
	online = true
	l.WakeHistory()
	check(t, l.Process())
	if l.View().Tip() != frameID(side[len(side)-1]) || l.HasPendingActivation() || requests.Load() != 5 {
		t.Fatal("new source did not complete the branch", requests.Load())
	}
	check(t, l.MaintenanceError())
	checkBodies(t, l)
	check(t, l.View().Audit())
}

func TestSlowSourceKeepsLocalActivation(t *testing.T) {
	f := setup(t)
	l, _, _ := missingIntent(t, f)
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.Complete(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now += block.MinimumBlockInterval
	active := make(chan bool, 1)
	l.SetFetcher(func(state.Hash) ([]byte, func(), error) {
		select {
		case active <- l.View().Tip() == frameID(raw):
		default:
		}
		return nil, nil, disk.ErrMissing
	})
	if err := l.Process(); err != nil && !errors.Is(err, ErrHistoryPending) {
		t.Fatal(err)
	}
	if l.View().Tip() != frameID(raw) {
		t.Fatal("local block not activated")
	}
	if len(active) == 0 || !<-active {
		t.Fatal("eligible local block waited for a remote source")
	}
}

func TestNetworkFacade(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	if l.Now() != f.now || l.ReconstructionTimeout() <= 0 {
		t.Fatal("wrong clock or timeout")
	}
	tx := f.withdraw(state.Address{61})
	if r := l.CheckTransaction(tx); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if r := l.Add(tx); r.Status != validation.Valid {
		t.Fatal(r)
	}
	ctx := transaction.Context{ChainID: f.net.ChainID}
	id, raw := must(ctx.Hash(tx)), must(transaction.Marshal(tx))
	short := p2p.ShortID(raw)
	matches := l.MatchBatch([]p2p.Short{short, {}})
	if page := l.PoolPage(nil); len(page) != 1 || page[0] != id || len(l.PoolPage(id[:])) != 0 {
		t.Fatal("wrong pool page", page)
	}
	if !bytes.Equal(l.Match(short), raw) || len(matches) != 2 || !bytes.Equal(matches[0], raw) || matches[1] != nil {
		t.Fatal("wrong pool match")
	}
	frame := f.seal(l)
	var h block.Header
	check(t, h.UnmarshalBinary(frame[block.HashSize:block.HashSize+block.HeaderSize]))
	if !l.ReserveArrival(h, frameID(frame), l.Arrival()) || l.Reserve(h, frameID(frame)) {
		t.Fatal("reservation was not exclusive")
	}
	l.Cancel(h, frameID(frame))
	if r := l.Submit(frame); r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	if l.FrameSize(frameID(frame)) != len(frame) || l.FrameSize(state.Hash{1}) != 0 {
		t.Fatal("wrong queued frame size")
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Process())
	if l.FrameSize(frameID(frame)) != len(frame) {
		t.Fatal("wrong stored frame size")
	}
	if snapshot := l.ChainSnapshot(); snapshot.Height != 1 || snapshot.Tip != frameID(frame) {
		t.Fatal("wrong chain snapshot", snapshot)
	}
}
