package ledger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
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
