// Adoption of branches while maintenance removes old bodies.

package ledger

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// checkBodies requires the archive guarantee: no active height without a body.
func checkBodies(t testing.TB, l *Ledger) {
	t.Helper()
	if l.cfg.PruneGiB != 0 {
		return
	}
	for h := uint64(0); h <= l.View().Height(); h++ {
		if _, err := l.Block(must(l.ActiveHash(h))); err != nil {
			t.Fatal("missing active body", h, err)
		}
	}
	if earliest := l.db.Earliest(); earliest != 0 {
		t.Fatal("incomplete archive announced", earliest)
	}
}

func pruneAll(l *Ledger) {
	for l.maintain() {
	}
}

// pruneDuring keeps maintenance running until the returned function is called.
func pruneDuring(l *Ledger) func() {
	var stopped atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stopped.Load() {
			l.maintain()
		}
	}()
	return func() {
		stopped.Store(true)
		<-done
	}
}

func frameID(raw []byte) state.Hash { return state.Hash(raw[:block.HashSize]) }

func TestAdoptionKeepsArchive(t *testing.T) {
	const limit = config.MaxAlternativeBranchDepth
	for _, depth := range []int{limit, limit + 1, limit + 2, limit + 8} {
		for _, mode := range []string{"blocks", "page"} {
			t.Run(mode, func(t *testing.T) {
				f := setup(t)
				main := f.history(t, depth, f.key)
				key := must(identity.GenerateKey())
				side := f.history(t, depth+1, key)
				f.now = uint64(depth+1) * block.MinimumBlockInterval
				reference := *f
				reference.cfg.DataDir = t.TempDir()
				want := reference.open(t, nil)
				check(t, want.Adopt(side))
				l := f.open(t, nil)
				check(t, l.Adopt(main))
				if mode == "page" {
					stop := pruneDuring(l)
					check(t, l.Adopt(side))
					stop()
				} else {
					cursor := l.Branch()
					for _, raw := range side {
						check(t, cursor.Adopt([][]byte{raw}))
						pruneAll(l)
					}
					if cursor.release != nil {
						t.Fatal("active branch retained its pin")
					}
				}
				for _, address := range []state.Address{{99}, identity.DeriveAddress(key.PublicKey())} {
					if got := must(l.Movements(address)); len(got) != len(must(want.Movements(address))) {
						t.Fatal("incomplete movements", depth, len(got))
					}
				}
				check(t, l.MaintenanceError())
				check(t, l.View().Audit())
				check(t, l.Close())
				l = f.open(t, nil)
				if l.View().Tip() != frameID(side[depth]) {
					t.Fatal("branch did not activate")
				}
				checkBodies(t, l)
				pruneAll(l)
				if _, err := l.Block(frameID(main[0])); depth > limit && !errors.Is(err, disk.ErrMissing) {
					t.Fatal("displaced branch was not pruned", err)
				}
			})
		}
	}
}

func TestAbandonedCursor(t *testing.T) {
	f := setup(t)
	depth := config.MaxAlternativeBranchDepth + 2
	main := f.history(t, depth, f.key)
	side := f.history(t, depth, must(identity.GenerateKey()))
	f.now = uint64(depth) * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	cursor := l.Branch()
	for _, raw := range side[:3] {
		check(t, cursor.Adopt([][]byte{raw}))
		pruneAll(l)
	}
	bad := bytes.Clone(side[3])
	bad[len(bad)-1] ^= 1
	if cursor.Adopt([][]byte{bad}) == nil {
		t.Fatal("invalid frame accepted")
	}
	pruneAll(l)
	if id, height, ok, err := cursor.ResumeChecked(); err != nil || !ok || id != frameID(side[2]) || height != 3 {
		t.Fatal("lost the last valid prefix")
	}
	for range 2 {
		cursor.Close()
	}
	pruneAll(l)
	for _, raw := range side[:3] {
		if _, err := l.Block(frameID(raw)); !errors.Is(err, disk.ErrMissing) {
			t.Fatal("abandoned branch retained", err)
		}
	}
	// A ledger can close before the owner of a cursor does.
	open := l.Branch()
	check(t, open.Adopt(side[:1]))
	check(t, l.Close())
	open.Close()
	(*Branch)(nil).Close()
}

func TestActivationRestoresGap(t *testing.T) {
	f := setup(t)
	depth := config.MaxAlternativeBranchDepth + 1
	main := f.history(t, depth, f.key)
	side := f.history(t, depth+1, must(identity.GenerateKey()))
	f.now = uint64(depth+1) * block.MinimumBlockInterval
	online := false
	l := f.open(t, func(id state.Hash) ([]byte, error) {
		for _, raw := range side {
			if online && frameID(raw) == id {
				return raw, nil
			}
		}
		return nil, disk.ErrMissing
	})
	check(t, l.Adopt(main))
	base, v := l.View(), l.initial
	for i, raw := range side {
		frame := must(disk.DecodeFrame(raw))
		next := frame.Validate(l.validator, v, f.now).View()
		check(t, l.db.StageFrame(frame, v, next, i == len(side)-1))
		pruneAll(l)
		v = next
	}
	if err := l.publish(base, v, 0); !errors.Is(err, ErrHistoryPending) || l.View() != base {
		t.Fatal("published an incomplete archive", err)
	}
	online = true
	check(t, l.publish(base, v, 0))
	if l.View() != v {
		t.Fatal("restored branch did not activate")
	}
	checkBodies(t, l)
	check(t, l.View().Audit())
}

// payments mines depth blocks with one transfer per sender on a common block.
// It returns the frames, the transfers and the funded starting point.
func (f *fixture) payments(t *testing.T, senders, depth int) ([][]byte, []*transaction.Transfer, fixture) {
	t.Helper()
	source := *f
	source.cfg.DataDir = t.TempDir()
	l := source.open(t, nil)
	keys := make([]*identity.PrivateKey, senders)
	for i := range keys {
		keys[i] = must(identity.GenerateKey())
		funds := transaction.Recipient{RecipientAddress: identity.DeriveAddress(keys[i].PublicKey()), Amount: amount("0.02")}
		if r := l.Add(must(transaction.NewGenesisWithdrawal(0, 20, f.source, funds))); r.Status != validation.Valid {
			t.Fatal(r)
		}
	}
	frames := [][]byte{source.mine(t, l, f.key)}
	start := source
	ctx := transaction.Context{ChainID: f.net.ChainID}
	var sent []*transaction.Transfer
	for range depth {
		for _, key := range keys {
			tx := must(transaction.NewTransfer(source.now, 200, key.PublicKey(), transaction.Recipient{RecipientAddress: state.Address{51}, Amount: amount("0.001")}, amount("0.00001")))
			check(t, ctx.Sign(tx, key))
			if r := l.Add(tx); r.Status != validation.Valid {
				t.Fatal(r)
			}
			sent = append(sent, tx)
		}
		frames = append(frames, source.mine(t, l, f.key))
	}
	return frames, sent, start
}

// branch mines an empty alternative on the common block.
func (f fixture) branch(t *testing.T, common []byte, depth int) ([][]byte, uint64) {
	t.Helper()
	f.cfg.DataDir = t.TempDir()
	l := f.open(t, nil)
	check(t, l.Adopt([][]byte{common}))
	key := must(identity.GenerateKey())
	var frames [][]byte
	for range depth {
		frames = append(frames, f.mine(t, l, key))
	}
	return frames, f.now
}

func TestDetachedPaymentsSurvivePruning(t *testing.T) {
	const senders = 40
	const depth = config.MaxAlternativeBranchDepth + 1
	f := setup(t)
	frames, sent, start := f.payments(t, senders, depth)
	first, _ := start.branch(t, frames[0], depth+1)
	second, now := start.branch(t, frames[0], depth+2)
	f.now = now
	for _, scenario := range []string{"one fork", "second fork"} {
		t.Run(scenario, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			l := f.open(t, nil)
			check(t, l.Adopt(frames))
			stop := pruneDuring(l)
			if scenario == "second fork" {
				// The first reinsertion finds the worker busy and stays queued.
				l.retrying.Store(true)
			}
			check(t, l.Adopt(first))
			tip := frameID(first[depth])
			if scenario == "second fork" {
				check(t, l.Adopt(second))
				tip = frameID(second[depth+1])
				l.retrying.Store(false)
			}
			check(t, l.Process())
			stop()
			ctx := transaction.Context{ChainID: f.net.ChainID}
			for _, tx := range sent {
				if l.PoolRaw(must(ctx.Hash(tx))) == nil {
					t.Fatal("lost a displaced payment")
				}
			}
			if stats := l.ReinsertionStats(); l.View().Tip() != tip || len(l.detached) != 0 || stats.ReadErrors != 0 || stats.Unavailable != 0 {
				t.Fatal("incomplete reinsertion", len(l.detached), stats)
			}
			check(t, l.MaintenanceError())
			pruneAll(l)
			if _, err := l.Block(frameID(frames[1])); !errors.Is(err, disk.ErrMissing) {
				t.Fatal("reinserted branch kept its pin", err)
			}
			checkBodies(t, l)
			check(t, l.View().Audit())
		})
	}
}

func TestUnavailableDetachedBody(t *testing.T) {
	f := setup(t)
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	depth := config.MaxAlternativeBranchDepth + 1
	main := f.history(t, depth, f.key)
	side := f.history(t, depth+1, must(identity.GenerateKey()))
	f.now = uint64(depth+1) * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	lost := frameID(main[1])
	record := must(l.Record(lost))
	check(t, l.Close())
	pruneFixture(t, f, map[state.Hash]disk.Record{lost: record})
	l = f.open(t, nil)
	bodies := map[state.Hash][]byte{lost: main[1]}
	online := false
	l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
		if !online || bodies[id] == nil {
			return nil, nil, disk.ErrMissing
		}
		return bodies[id], func() {}, nil
	})
	clock := l.elapsed()
	l.elapsed = func() time.Time { return clock }
	check(t, l.Adopt(side))
	for range 3 {
		check(t, l.Process())
	}
	// One local read and one request. The delay covers the later calls.
	if stats := l.ReinsertionStats(); len(l.detached) != 1 || stats.Unavailable != 1 || stats.ReadErrors != 2 {
		t.Fatal("wrong unavailable body accounting", len(l.detached), stats)
	}
	check(t, l.MaintenanceError())
	pruneAll(l)
	if _, err := l.Block(frameID(main[0])); !errors.Is(err, disk.ErrMissing) {
		t.Fatal("unavailable body kept the branch pinned", err)
	}
	online = true
	l.WakeHistory()
	check(t, l.Process())
	if stats := l.ReinsertionStats(); len(l.detached) != 0 || stats.Unavailable != 1 {
		t.Fatal("new source did not resolve the body", stats)
	}
}
