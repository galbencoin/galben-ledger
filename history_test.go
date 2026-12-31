// Pruned history, restarts and recovery of local blocks.

package ledger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
)

// Remove references in a closed test database to reproduce a retention gap
// without writing several GiB. Optional indexes are disabled in this fixture.
func pruneFixture(t *testing.T, f *fixture, records map[state.Hash]disk.Record) {
	t.Helper()
	db := must(pebble.Open(filepath.Join(f.cfg.Directory(f.net.Mode), "database"), &pebble.Options{}))
	defer func() { check(t, db.Close()) }()
	for id, r := range records {
		var data bytes.Buffer
		for _, field := range []any{r.Header, r.Work, r.Fees, blockfile.Ref{}} {
			check(t, binary.Write(&data, binary.BigEndian, field))
		}
		check(t, db.Set(append([]byte{'B'}, id[:]...), data.Bytes(), pebble.Sync))
	}
}

func TestPendingBranchHistory(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	l := f.open(t, nil)
	root := remote.View()
	f.mine(t, l, f.key)
	base := l.View()
	key := must(identity.GenerateKey())
	var b block.Block
	check(t, b.UnmarshalBinary(other.mine(t, remote, key)))
	check(t, l.db.Stage(&b, root, remote.View(), false))
	raw := other.mine(t, remote, key)
	revision := l.db.PruneRevision()
	if r := l.Submit(raw); r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	if l.db.PruneRevision() == revision || len(l.db.Pending()) != 0 || l.View() != base {
		t.Fatal("missing temporary protection or premature publication")
	}
	f.now = other.now
	check(t, l.Process())
	if l.View().Tip() != remote.View().Tip() || l.HasPendingActivation() {
		t.Fatal("branch did not activate")
	}
	check(t, l.View().Audit())
}

func TestPrunedCommonHistory(t *testing.T) {
	f := setup(t)
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	l := f.open(t, nil)
	one := f.mine(t, l, f.key)
	common := l.View()
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	check(t, remote.Adopt([][]byte{one}))
	two := f.mine(t, l, f.key)
	f.mine(t, l, f.key)
	base := l.View()
	key := must(identity.GenerateKey())
	parent := common
	bodies := map[state.Hash][]byte{common.Tip(): one, state.Hash(two[:64]): two}
	for i := range 3 {
		raw := other.mine(t, remote, key)
		var b block.Block
		check(t, b.UnmarshalBinary(raw))
		next := remote.View()
		check(t, l.db.Stage(&b, parent, next, i == 2))
		bodies[b.Hash] = raw
		parent = next
	}
	// The ordinary undo path needs no historical fetch.
	if must(l.ancestor(base, 1)).Tip() != common.Tip() || l.replays.Load() != 0 {
		t.Fatal("unnecessary replay")
	}
	gaps := map[state.Hash]disk.Record{}
	for _, id := range []state.Hash{common.Tip(), state.Hash(two[:64]), parent.Tip()} {
		gaps[id] = must(l.Record(id))
	}
	check(t, l.Close())
	pruneFixture(t, f, gaps)
	f.now = other.now
	l = f.open(t, nil)
	if !errors.Is(l.MaintenanceError(), ErrHistoryPending) || l.View().Tip() != base.Tip() {
		t.Fatal("missing source not reported")
	}
	check(t, l.Close())
	online := false
	l = f.open(t, func(id state.Hash) ([]byte, error) {
		if !online || bodies[id] == nil {
			return nil, disk.ErrMissing
		}
		return bodies[id], nil
	})
	if l.View().Tip() != base.Tip() || !l.HasPendingActivation() || !errors.Is(l.Process(), state.ErrContext) {
		t.Fatal("missing history treated as resolved")
	}
	comparison, err := l.CompareTip(parent.Tip())
	var dependency *DependencyError
	if !comparison.Better || comparison.Height != parent.Height() || !errors.As(err, &dependency) || bodies[dependency.ID] == nil || l.View().Tip() != base.Tip() {
		t.Fatal("missing validated branch dependency", comparison, err)
	}
	online = true
	l.WakeHistory()
	check(t, l.Process())
	if l.View().Tip() != parent.Tip() || l.HasPendingActivation() || !bytes.Equal(l.View().Metadata(), parent.Metadata()) {
		t.Fatal("replay mismatch")
	}
	check(t, l.MaintenanceError())
	check(t, l.View().Audit())
	check(t, l.Close())
	l = f.open(t, nil)
	if l.View().Tip() != parent.Tip() {
		t.Fatal("non-durable recovery")
	}
}

func TestCommitBeforeMemoryPublication(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	l := f.open(t, nil)
	parent := l.View()
	for i := range 2 {
		raw := other.mine(t, remote, f.key)
		var b block.Block
		check(t, b.UnmarshalBinary(raw))
		next := remote.View()
		check(t, l.db.Stage(&b, parent, next, i == 1))
		parent = next
	}
	check(t, l.db.Activate(l.View().Tip(), parent))
	if l.View().Height() != 0 || l.HasPendingActivation() {
		t.Fatal("unexpected memory update or pending intent")
	}
	check(t, l.Close())
	f.now = other.now
	for range 2 {
		l = f.open(t, nil)
		if !bytes.Equal(l.View().Metadata(), parent.Metadata()) || l.HasPendingActivation() {
			t.Fatal("committed generation replayed")
		}
		check(t, l.View().Audit())
		check(t, l.Close())
	}
}

func TestLocalActivationAcrossRestarts(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	f.mine(t, l, f.key)
	parent := l.View().Tip()
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	id := state.Hash(raw[:block.HashSize])
	records := l.db.LocalCandidates()
	if len(records) != 1 || records[0].ID != id || records[0].Parent != parent || len(l.db.Pending()) != 0 {
		t.Fatal("missing local record or premature intent")
	}
	order := records[0].Order
	if got := must(l.db.SaveLocal(id, order+1, raw)); got != order {
		t.Fatal("retry changed arrival order")
	}
	check(t, l.Close())
	for _, now := range []uint64{0, block.MinimumBlockInterval, 2*block.MinimumBlockInterval - 1} {
		f.now = now
		l = f.open(t, nil)
		check(t, l.Process())
		records = l.db.LocalCandidates()
		if l.View().Tip() != parent || !l.HasPendingActivation() || len(records) != 1 || records[0].Order != order {
			t.Fatal("lost or activated waiting block", now)
		}
		if !bytes.Equal(must(l.db.LocalFrame(id)), raw) || len(l.db.Pending()) != 0 {
			t.Fatal("waiting frame changed")
		}
		if now == 0 && block.MinimumBlockInterval > protocol.MaxFutureTimestamp && l.queue.ReadySize(id) != 0 {
			t.Fatal("future frame admitted before validation")
		}
		check(t, l.Close())
	}
	f.now = 2 * block.MinimumBlockInterval
	for range 2 {
		l = f.open(t, nil)
		if l.View().Tip() != id || l.HasPendingActivation() || len(l.db.LocalCandidates()) != 0 {
			t.Fatal("local activation was not consumed exactly once")
		}
		check(t, l.View().Audit())
		check(t, l.Close())
	}
}

func TestLocalIntentBeforePublication(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now = block.MinimumBlockInterval
	parent := l.View()
	next, frame, ok := l.queue.Take(parent)
	if !ok || !bytes.Equal(frame, raw) {
		t.Fatal("missing eligible local block")
	}
	var b block.Block
	check(t, b.UnmarshalBinary(frame))
	check(t, l.db.Save(&b, parent, next.View()))
	if len(l.db.LocalCandidates()) != 0 || len(l.db.Pending()) != 1 || l.View() != parent {
		t.Fatal("non-atomic local handoff")
	}
	check(t, l.Close())
	l = f.open(t, nil)
	if l.View().Tip() != b.Hash || l.HasPendingActivation() {
		t.Fatal("intent not recovered")
	}
}

func TestLocalChangedTip(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	sibling := other.mine(t, remote, must(identity.GenerateKey()))
	l := f.open(t, nil)
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Adopt([][]byte{sibling}))
	check(t, l.Close())
	l = f.open(t, nil)
	if l.View().Tip() != remote.View().Tip() || l.HasPendingActivation() {
		t.Fatal("equal-work alternative displaced the active tip")
	}
	if !bytes.Equal(must(l.Block(state.Hash(raw[:block.HashSize]))), raw) {
		t.Fatal("local alternative not resolved")
	}
}

func TestHistoryHeightAndErrors(t *testing.T) {
	f := setup(t)
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	l := f.open(t, nil)
	raw := f.mine(t, l, f.key)
	id := l.View().Tip()
	f.mine(t, l, f.key)
	record := must(l.Record(id))
	check(t, l.Close())
	pruneFixture(t, f, map[state.Hash]disk.Record{id: record})
	l = f.open(t, nil)
	base := l.View()
	disconnected := errors.New("disconnected")
	calls, held := 0, 0
	l.SetHistoryFetcher(func(hash state.Hash, height uint64, known bool) ([]byte, func(), error) {
		calls++
		if hash != id || !known || height != 1 {
			t.Fatal("missing local header hint")
		}
		held++
		release := func() { held-- }
		if calls == 1 {
			return nil, release, disconnected
		}
		return raw, release, nil
	}, nil)
	_, _, err := l.body(id)
	var dep *DependencyError
	if !errors.Is(err, ErrHistoryPending) || !errors.Is(err, disconnected) || !errors.As(err, &dep) || dep.ID != id || held != 0 || l.View() != base {
		t.Fatal("lost dependency or permit", err)
	}
	got, release, err := l.body(id)
	check(t, err)
	if !bytes.Equal(got, raw) || held != 1 {
		t.Fatal("wrong body or early release")
	}
	release()
	check(t, l.Close())
	if _, _, err := l.body(id); !errors.Is(err, disk.ErrClosed) || errors.Is(err, ErrHistoryPending) || calls != 2 || held != 0 {
		t.Fatal("local error triggered a remote request", err)
	}
}

func TestHistoryWake(t *testing.T) {
	a, b := state.Hash{1}, state.Hash{2}
	l := &Ledger{retries: map[state.Hash]retryState{
		a: {err: &DependencyError{a, ErrHistoryPending}},
		b: {err: state.ErrContext},
	}}
	l.WakeHistory()
	if len(l.retries) != 1 || l.retries[b].err != state.ErrContext || l.historyRevision == 0 {
		t.Fatal("new source did not selectively reset history backoff")
	}
}

func TestUncertainForkRecovery(t *testing.T) {
	for _, outcome := range []string{"absent", "visible"} {
		t.Run(outcome, func(t *testing.T) {
			f := setup(t)
			other := *f
			other.cfg.DataDir = t.TempDir()
			remote := other.open(t, nil)
			l := f.open(t, nil)
			if r := l.Add(f.withdraw(state.Address{31})); r.Status != validation.Valid {
				t.Fatal(r)
			}
			f.mine(t, l, f.key)
			base := l.View()
			parent := remote.View()
			producer := must(identity.GenerateKey())
			for i := range 2 {
				raw := other.mine(t, remote, producer)
				var b block.Block
				check(t, b.UnmarshalBinary(raw))
				next := remote.View()
				check(t, l.db.Stage(&b, parent, next, i == 1))
				parent = next
			}
			f.now = other.now
			failure := errors.New("injected activation failure")
			retry, err := l.commitWith(base, parent, 0, func(previous state.Hash, v *state.View) error {
				if outcome == "visible" {
					check(t, l.db.Activate(previous, v))
				}
				return errors.Join(disk.ErrUncertain, failure)
			})
			if retry || !errors.Is(err, failure) || !errors.Is(l.MaintenanceError(), failure) || l.View() != base || l.ReinsertionStats().Accepted != 0 {
				t.Fatal("uncertain activation published or lost its diagnostic", err)
			}
			if err = l.Process(); !errors.Is(err, disk.ErrClosed) {
				t.Fatal("admitted work after uncertain activation", err)
			}
			check(t, l.Close())
			want := uint64(0)
			if outcome == "absent" {
				want = 1
			}
			for range 2 {
				reopened := f.open(t, nil)
				check(t, reopened.Process())
				check(t, reopened.Process())
				check(t, reopened.MaintenanceError())
				if reopened.View().Tip() != parent.Tip() || reopened.HasPendingActivation() || uint64(reopened.ReinsertionStats().Accepted) != want || uint64(len(must(reopened.Transactions()))) != want {
					t.Fatal("incorrect fork replay or repeated payment", reopened.ReinsertionStats())
				}
				checkBodies(t, reopened)
				check(t, reopened.View().Audit())
				check(t, reopened.Close())
				want = 0
			}
			if !errors.Is(l.MaintenanceError(), failure) {
				t.Fatal("lost original diagnostic after recovery")
			}
		})
	}
}

func TestResumeRetainedPath(t *testing.T) {
	f := setup(t)
	f.cfg.TxIndex, f.cfg.AddressIndex = false, false
	main := f.history(t, 5, f.key)
	side := f.history(t, 4, must(identity.GenerateKey()))
	f.now = 5 * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	base := l.View()
	cursor := l.Branch()
	check(t, cursor.Adopt(side[:3]))
	last := state.Hash(side[2][:block.HashSize])
	gap := state.Hash(side[1][:block.HashSize])
	if id, h, ok, err := cursor.ResumeChecked(); err != nil || !ok || id != last || h != 3 || l.View() != base || l.HasPendingActivation() {
		t.Fatal("invalid checkpoint or premature publication", id == last, h, ok, l.View() == base, l.HasPendingActivation())
	}
	replays := l.replays.Load()
	check(t, cursor.Adopt(side[3:]))
	if l.replays.Load() != replays || l.View() != base {
		t.Fatal("replayed retained prefix")
	}
	last = state.Hash(side[3][:block.HashSize])
	record := must(l.Record(gap))
	check(t, l.Close())
	if _, _, ok, err := cursor.ResumeChecked(); ok || !errors.Is(err, disk.ErrClosed) {
		t.Fatal("closed cursor resumed")
	}
	pruneFixture(t, f, map[state.Hash]disk.Record{gap: record})
	requests := map[state.Hash]int{}
	l = f.open(t, func(id state.Hash) ([]byte, error) {
		requests[id]++
		if id == gap {
			return side[1], nil
		}
		return nil, disk.ErrMissing
	})
	base = l.View()
	v, fork, err := l.resolve(base, last, false)
	check(t, err)
	cursor = &Branch{l: l, base: base, view: v, fork: fork}
	if _, _, ok, _ := cursor.ResumeChecked(); ok || requests[gap] != 1 || len(requests) != 1 {
		t.Fatal("pruned interior body treated as retained", requests)
	}
	v, fork, err = l.resolve(base, last, true)
	check(t, err)
	cursor = &Branch{l: l, base: base, view: v, fork: fork}
	if id, h, ok, err := cursor.ResumeChecked(); err != nil || !ok || id != last || h != 4 || requests[gap] != 2 || len(requests) != 1 || l.HasPendingActivation() {
		t.Fatal("failed to rebuild only missing history", requests)
	}
}

func TestHistoryPersistencePrefix(t *testing.T) {
	f := setup(t)
	frames := f.history(t, 3, f.key)
	f.now = 3 * block.MinimumBlockInterval
	ref := *f
	ref.cfg.DataDir = t.TempDir()
	reference := ref.open(t, nil)
	cursor := reference.Branch()
	for _, raw := range frames {
		check(t, cursor.AdoptFrame(must(disk.DecodeFrame(raw))))
	}
	l := f.open(t, nil)
	root := l.View()
	parent := root
	for i, raw := range frames {
		frame := must(disk.DecodeFrame(raw))
		next := frame.Validate(l.validator, parent, f.now).View()
		if next == nil {
			t.Fatal("invalid history", i)
		}
		check(t, l.db.StageFrame(frame, parent, next, i == len(frames)-1))
		parent = next
		check(t, l.Close())
		l = f.open(t, nil)
		if i < len(frames)-1 && l.View().Tip() != root.Tip() {
			t.Fatal("incomplete prefix activated")
		}
		if len(l.db.Pending()) != 0 {
			t.Fatal("unexpected pending intent", i)
		}
		check(t, l.View().Audit())
	}
	if !bytes.Equal(reference.View().Metadata(), l.View().Metadata()) {
		t.Fatal("recovered history differs from single-block adoption")
	}
	for h := uint64(0); h <= reference.View().Height(); h++ {
		if must(reference.db.ActiveHash(h)) != must(l.db.ActiveHash(h)) {
			t.Fatal("height mismatch", h)
		}
	}
}

// Run with -bench=BenchmarkHistoryPersistence -benchmem on the target
// volume (set TMPDIR there). Exclude mining, database setup and teardown.
// Each sample starts with genesis and adopts the same frames one at a time.
func BenchmarkHistoryPersistence(b *testing.B) {
	f := setup(b)
	const depth = 32
	frames := f.history(b, depth, f.key)
	f.now = depth * block.MinimumBlockInterval
	var confirmation, slowest time.Duration
	var body, undo, syncBody, syncUndo, dirs time.Duration
	var records, activation, recordPublish, activePublish time.Duration
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		f.cfg.DataDir = b.TempDir()
		l := must(Open(f.cfg, f.net, f.raw, nil, func() uint64 { return f.now }))
		cursor := l.Branch()
		before := l.db.PersistenceStats()
		b.StartTimer()
		for _, raw := range frames {
			start := time.Now()
			if err := cursor.AdoptFrame(must(disk.DecodeFrame(raw))); err != nil {
				b.Fatal(err)
			}
			if l.View().Tip() != state.Hash(raw[:block.HashSize]) {
				b.Fatal("block not confirmed")
			}
			elapsed := time.Since(start)
			confirmation += elapsed
			slowest = max(slowest, elapsed)
		}
		b.StopTimer()
		after := l.db.PersistenceStats()
		check(b, l.Close())
		if after.PublishedRecords-before.PublishedRecords != depth || after.PublishedTips-before.PublishedTips != depth ||
			after.Records-before.Records != depth || after.Activations-before.Activations != depth || after.Builds != before.Builds {
			b.Fatal("expected one record and one activation per extension")
		}
		body += after.Body.Write - before.Body.Write
		undo += after.Undo.Write - before.Undo.Write
		syncBody += after.Body.Sync - before.Body.Sync
		syncUndo += after.Undo.Sync - before.Undo.Sync
		dirs += after.Body.DirSync - before.Body.DirSync + after.Undo.DirSync - before.Undo.DirSync
		records += after.Record - before.Record
		activation += after.Activation - before.Activation
		recordPublish += after.RecordPublish - before.RecordPublish
		activePublish += after.ActivePublish - before.ActivePublish
		b.StartTimer()
	}
	blocks := float64(b.N) * depth
	b.ReportMetric(blocks/b.Elapsed().Seconds(), "blocks/s")
	b.ReportMetric(float64(confirmation)/blocks, "confirm-ns/block")
	b.ReportMetric(float64(slowest), "max-confirm-ns")
	b.ReportMetric(float64(body)/blocks, "body-write-ns/block")
	b.ReportMetric(float64(undo)/blocks, "undo-write-ns/block")
	b.ReportMetric(float64(syncBody)/blocks, "body-sync-ns/block")
	b.ReportMetric(float64(syncUndo)/blocks, "undo-sync-ns/block")
	b.ReportMetric(float64(dirs)/blocks, "dir-sync-ns/block")
	b.ReportMetric(float64(records)/blocks, "record-commit-ns/block")
	b.ReportMetric(float64(activation)/blocks, "activation-commit-ns/block")
	b.ReportMetric(float64(recordPublish)/blocks, "record-publish-ns/block")
	b.ReportMetric(float64(activePublish)/blocks, "active-publish-ns/block")
}

func TestLocalRecoveryReducedLimits(t *testing.T) {
	for _, scenario := range []string{"count", "bytes", "oversized", "work", "clock"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup(t)
			l := f.open(t, nil)
			var frames [][]byte
			var ids []state.Hash
			for i := range 2 {
				if scenario == "work" && i == 1 {
					sender := identity.DeriveAddress(f.key.PublicKey())
					if r := l.Add(f.transfer(state.Address{17}, "0.00002")); r.Status != validation.PendingFunding {
						t.Fatal(r)
					}
					if r := l.Add(f.withdraw(sender)); r.Status != validation.Valid {
						t.Fatal(r)
					}
				}
				if scenario == "clock" && i == 0 {
					f.now = block.MinimumBlockInterval
				} else {
					f.now = 0
				}
				key := must(identity.GenerateKey())
				job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
				raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), key)
				if r.Status != validation.PendingActivation {
					t.Fatal(r)
				}
				frames = append(frames, raw)
				ids = append(ids, state.Hash(raw[:block.HashSize]))
			}
			before := l.db.LocalCandidates()
			winner := ids[0]
			switch scenario {
			case "count", "clock", "work":
				f.cfg.Validation.MaxPendingBlocks = 1
			case "bytes":
				f.cfg.Validation.MaxPendingBlocksMemory = uint64(max(len(frames[0]), len(frames[1])))
			case "oversized":
				f.cfg.Validation.MaxPendingBlocksMemory = uint64(min(len(frames[0]), len(frames[1])) - 1)
			}
			if scenario == "work" {
				if bytes.Compare(before[0].Work[:], before[1].Work[:]) >= 0 {
					t.Fatal("fixture did not produce a higher-work sibling")
				}
				winner = ids[1]
			}
			if scenario == "clock" {
				winner = ids[1]
			}
			check(t, l.Close())
			f.now = 0
			l = f.open(t, nil)
			if !l.HasPendingActivation() || !errors.Is(l.MaintenanceError(), disk.ErrLocalCapacity) {
				t.Fatal("missing recovery diagnostic")
			}
			after := l.db.LocalCandidates()
			if len(after) != len(before) || after[0] != before[0] || after[1] != before[1] {
				t.Fatal("durable metadata changed during restart")
			}
			if ready, _, used := l.queue.Stats(); ready != 0 || used != 0 {
				t.Fatal("ineligible records occupied recovery capacity")
			}
			for i, id := range ids {
				if !bytes.Equal(must(l.db.LocalFrame(id)), frames[i]) {
					t.Fatal("durable frame changed")
				}
				if order := must(l.db.SaveLocal(id, before[i].Order+10, frames[i])); order != before[i].Order {
					t.Fatal("existing record retry changed order")
				}
			}
			key := must(identity.GenerateKey())
			job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
			if raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), key); raw != nil || (!errors.Is(r.Err, disk.ErrLocalCapacity) && !errors.Is(r.Err, validation.ErrCapacity)) {
				t.Fatal("admitted new local work above budget", r)
			}
			signed := must(job.Seal(solve(job.Challenge(), true), l.View(), key, f.now))
			if _, err := l.db.SaveLocal(state.Hash(signed[:block.HashSize]), before[1].Order+1, signed); !errors.Is(err, disk.ErrLocalCapacity) {
				t.Fatal("storage admitted a new record above budget", err)
			}
			if scenario == "oversized" {
				q := must(validation.New(f.cfg.Validation)).NewPendingWithTimeout(func() uint64 { return f.now }, 0)
				if r := q.RestoreLocal(l.View(), frames[0], before[0].Order); r.Status != validation.PendingActivation {
					t.Fatal(r)
				}
				if r := q.Submit(l.View(), frames[1]); r.Status != validation.ResourceLimit {
					t.Fatal("oversized recovery allowed normal admission", r)
				}
				if r := q.DeferContext(l.initial.Config(), frames[1]); r.Status != validation.ResourceLimit {
					t.Fatal("oversized recovery allowed deferred admission", r)
				}
			}
			check(t, l.Close())
			f.now = block.MinimumBlockInterval
			l = f.open(t, nil)
			if l.View().Tip() != winner {
				t.Fatal("eligible sibling priority changed")
			}
			f.now = 2 * block.MinimumBlockInterval
			for range 2 {
				check(t, l.Process())
			}
			if l.HasPendingActivation() || len(l.db.LocalCandidates()) != 0 || l.View().Tip() != winner {
				t.Fatal("durable candidates not recovered")
			}
			for i, id := range ids {
				if !bytes.Equal(must(l.Block(id)), frames[i]) {
					t.Fatal("lost recovered alternative")
				}
			}
			check(t, l.MaintenanceError())
			check(t, l.View().Audit())
			check(t, l.Close())
			l = f.open(t, nil)
			if l.HasPendingActivation() || l.View().Tip() != winner {
				t.Fatal("recovery was not durable")
			}
		})
	}
}

func TestLocalRecoveryBeforeRemoteAdmission(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	var ids []state.Hash
	for range 2 {
		key := must(identity.GenerateKey())
		job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
		raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), key)
		if r.Status != validation.PendingActivation {
			t.Fatal(r)
		}
		ids = append(ids, state.Hash(raw[:block.HashSize]))
	}
	key := must(identity.GenerateKey())
	job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
	remote := must(job.Seal(solve(job.Challenge(), true), l.View(), key, f.now))
	check(t, l.Close())
	f.cfg.Validation.MaxPendingBlocks = 1
	l = f.open(t, nil)
	if ready, _, _ := l.queue.Stats(); ready != 0 {
		t.Fatal("future locals consumed capacity")
	}
	f.now = block.MinimumBlockInterval
	// Admission must also be protected when recovery is already running.
	if r := l.queue.Submit(l.View(), remote); r.Status != validation.ResourceLimit {
		t.Fatal("remote bypassed durable recovery", r)
	}
	if r := l.Submit(remote); r.Status != validation.ResourceLimit {
		t.Fatal("remote consumed recovery slot", r)
	}
	if l.queue.ReadySize(ids[0]) == 0 {
		t.Fatal("eligible persisted sibling was not restored")
	}
	check(t, l.Process())
	if l.View().Tip() != ids[0] {
		t.Fatal("earlier durable sibling lost priority")
	}
	check(t, l.Process())
	if l.HasPendingActivation() || len(l.db.LocalCandidates()) != 0 {
		t.Fatal("remaining local was not recovered")
	}
}

func TestProcessPreservesReservation(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	parent := l.View()
	first, second := f.seal(l), f.seal(l)
	var b block.Block
	check(t, b.UnmarshalBinary(first))
	if !l.ReserveArrival(b.Header, b.Hash, l.Arrival()) {
		t.Fatal("reservation")
	}
	// Simulate a scheduled family whose last frame expired during Sweep.
	l.pending[parent.Tip()] = 1
	check(t, l.Process())
	f.now = block.MinimumBlockInterval
	if r := l.Submit(second); r.Status != validation.Valid || l.View() != parent {
		t.Fatal("sibling bypassed reservation", r)
	}
	if r := l.Submit(first); r.Status != validation.Valid || l.View().Tip() != b.Hash {
		t.Fatal("lost original priority", r)
	}
}
