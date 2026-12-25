package ledger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/crypto"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/mining"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

func must[T any](x T, err error) T {
	if err != nil {
		panic(err)
	}
	return x
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func amount(s string) state.Amount { return must(monetary.ParseGLB(s)) }

type fixture struct {
	key    *identity.PrivateKey
	net    protocol.NetworkConfig
	raw    []byte
	source state.ID
	now    uint64
	cfg    config.Config
}

func setup(t testing.TB) *fixture {
	sk := must(identity.GenerateKey())
	id := block.ChainID{1}
	g := must(genesis.CreateGenesisBlock(id, 0, sk))
	net := must(protocol.NewTestNetwork(id, g.Hash))
	net.Consensus.BaseDifficulty = 2
	c := must(config.Load(map[string]string{"GALBEN_DATA_DIR": t.TempDir(), "GALBEN_MIN_FREE_DISK_GIB": "0", "GALBEN_DB_CACHE_MIB": "4", "GALBEN_TX_INDEX": "true", "GALBEN_ADDRESS_INDEX": "true"}))
	ctx := g.Header.Context(id)
	return &fixture{sk, net, must(g.MarshalBinary()), must(ctx.Hash(g.Body[0])), 0, c}
}

func (f *fixture) open(t *testing.T, fetch Fetch) *Ledger {
	l := must(Open(f.cfg, f.net, f.raw, fetch, func() uint64 { return f.now }))
	t.Cleanup(func() { check(t, l.Close()) })
	return l
}

func (f *fixture) withdraw(a state.Address) *transaction.GenesisWithdrawal {
	return must(transaction.NewGenesisWithdrawal(0, 20, f.source, transaction.Recipient{RecipientAddress: a, Amount: amount("10")}))
}

func (f *fixture) transfer(a state.Address, fee string) *transaction.Transfer {
	x := must(transaction.NewTransfer(0, 20, f.key.PublicKey(), transaction.Recipient{RecipientAddress: a, Amount: amount("9")}, amount(fee)))
	ctx := transaction.Context{ChainID: f.net.ChainID}
	if err := ctx.Sign(x, f.key); err != nil {
		panic(err)
	}
	return x
}

// The test worker receives exactly the header prefix. No body or key material
// is needed to return a nonce on this low-difficulty test network.
func solve(prefix mining.Challenge, valid bool) mining.Nonce {
	var n mining.Nonce
	for i := uint64(0); ; i++ {
		binary.BigEndian.PutUint64(n[8:], i)
		hash := crypto.SHA3Sum512(append(prefix[:], n[:]...))
		if (bytes.Compare(hash[:], prefix[len(prefix)-block.TargetSize:]) < 0) == valid {
			return n
		}
	}
}

func (f *fixture) mine(t *testing.T, l *Ledger, key *identity.PrivateKey) []byte {
	t.Helper()
	j := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.Complete(j, solve(j.Challenge(), true), key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	before := l.View()
	check(t, l.Process())
	if l.View() != before {
		t.Fatal("early activation")
	}
	f.now += 300
	check(t, l.Process())
	if l.View().Tip() != state.Hash(raw[:64]) {
		t.Fatal("activation")
	}
	return raw
}

func TestPoolMiningRestart(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	sender := identity.DeriveAddress(f.key.PublicKey())
	dest := state.Address{17}
	low := f.transfer(dest, "0.00001")
	high := f.transfer(dest, "0.00002")
	first := must(l.Build(f.key.PublicKey(), dest, nil))
	if l.Add(low).Status != validation.PendingFunding || l.Add(low).Status != validation.Duplicate {
		t.Fatal("pending or duplicate")
	}
	if !errors.Is(l.Add(f.transfer(state.Address{18}, "0.00002")).Err, mempool.ErrConflict) {
		t.Fatal("conflict")
	}
	if l.Add(high).Status != validation.PendingFunding || !errors.Is(l.Add(low).Err, mempool.ErrConflict) {
		t.Fatal("fee replacement")
	}
	wd := f.withdraw(sender)
	if l.Add(wd).Status != validation.Valid {
		t.Fatal("withdrawal")
	}
	f.now = 10
	if !l.Refresh(first) {
		t.Fatal("refresh")
	}
	f.now = 0
	if _, r := l.Complete(first, solve(first.Challenge(), false), f.key); r.Err == nil {
		t.Fatal("invalid nonce")
	}
	raw := f.mine(t, l, f.key)
	if _, r := l.Complete(first, solve(first.Challenge(), true), f.key); !errors.Is(r.Err, state.ErrParent) {
		t.Fatal("stale job", r)
	}
	if l.Add(high).Status != validation.Invalid || len(must(l.Transactions())) != 0 {
		t.Fatal("replay")
	}
	if l.View().Balance(dest) != amount("9") || l.View().Balance(sender) != amount("0.99998") {
		t.Fatal("net settlement")
	}
	ctx := transaction.Context{ChainID: f.net.ChainID}
	id := must(ctx.Hash(high))
	if *must(l.Transaction(id)).(*transaction.Transfer) != *high || len(must(l.Movements(dest))) != 1 {
		t.Fatal("indexes")
	}
	l.maintain()
	check(t, l.MaintenanceError())
	if _, err := os.Stat(filepath.Join(f.cfg.Directory(f.net.Mode), "snapshots")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if l.Add(f.withdraw(dest)).Status != validation.Valid {
		t.Fatal("mempool")
	}
	tip := l.View().Tip()
	check(t, l.Close())
	files := must(filepath.Glob(filepath.Join(f.cfg.Directory(f.net.Mode), "blocks", "blk*.dat")))
	name := files[len(files)-1]
	size := must(os.Stat(name)).Size()
	file := must(os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0600))
	must(file.Write([]byte("unpublished")))
	check(t, file.Close())
	l = f.open(t, nil)
	if must(os.Stat(name)).Size() != size || l.View().Tip() != tip || !bytes.Equal(must(l.Block(tip)), raw) || len(must(l.Transactions())) != 0 {
		t.Fatal("restart or tail recovery")
	}
	check(t, l.View().Audit())
	if l.View().Balance(dest) != amount("9") {
		t.Fatal("lost balance")
	}
	check(t, l.Close())
	f.cfg.AddressIndex = false
	f.cfg.TxIndex = false
	l = f.open(t, nil)
	if _, e := l.Transaction(id); !errors.Is(e, disk.ErrIndex) {
		t.Fatal(e)
	}
	check(t, l.Close())
	f.cfg.TxIndex = true
	l = f.open(t, nil)
	if *must(l.Transaction(id)).(*transaction.Transfer) != *high {
		t.Fatal("index rebuild")
	}
}

func TestDeepForkAndRecovery(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	producer := must(identity.GenerateKey())
	var frames [][]byte
	for range 6 {
		frames = append(frames, other.mine(t, remote, producer))
	}
	id := state.Hash(frames[0][:64])
	var supplied []byte
	l := f.open(t, func(h state.Hash) ([]byte, error) {
		if h == id && supplied != nil {
			return supplied, nil
		}
		return nil, disk.ErrMissing
	})
	dest := state.Address{31}
	wd := f.withdraw(dest)
	l.Add(wd)
	for range 4 {
		f.mine(t, l, f.key)
	}
	if r := l.Submit(frames[0]); r.Status != validation.Valid {
		t.Fatal(r)
	}
	l.maintain()
	check(t, l.MaintenanceError())
	if !bytes.Equal(must(l.Block(id)), frames[0]) {
		t.Fatal("premature deletion")
	}
	f.mine(t, l, f.key)
	old := l.View()
	l.maintain()
	check(t, l.MaintenanceError())
	if _, e := l.Block(id); !errors.Is(e, disk.ErrMissing) {
		t.Fatal("retained old alternative", e)
	}
	if must(l.Record(id)).Header.Height != 1 {
		t.Fatal("lost header")
	}
	f.now = 1800
	if err := l.Adopt(frames[1:]); !errors.Is(err, state.ErrContext) || l.View() != old {
		t.Fatal("missing history", err)
	}
	supplied = frames[1]
	if err := l.Adopt(frames[1:]); !errors.Is(err, block.ErrHash) || l.View() != old {
		t.Fatal("wrong recovery data", err)
	}
	supplied = frames[0]
	entered, resume := make(chan struct{}), make(chan struct{})
	l.SetFetcher(func(h state.Hash) ([]byte, func(), error) {
		close(entered)
		<-resume
		return supplied, func() {}, nil
	})
	done := make(chan error, 1)
	go func() { done <- l.Adopt(frames[1:2]) }()
	<-entered
	reader := make(chan *state.View, 1)
	go func() { reader <- l.View() }()
	select {
	case view := <-reader:
		if view != old {
			t.Error("early publication")
		}
	case <-time.After(2 * time.Second):
		t.Error("blocked reader")
	}
	close(resume)
	check(t, <-done)
	l.SetFetcher(nil)
	bad := bytes.Clone(frames[5])
	bad[len(bad)-1] ^= 1
	if err := l.Adopt(append(frames[1:5:5], bad)); err == nil || l.View() != old {
		t.Fatal("partial publish")
	}
	check(t, l.Adopt(frames[1:5]))
	if l.View() != old {
		t.Fatal("tie displaced active branch")
	}
	check(t, l.Adopt(frames[5:]))
	firstSide := must(l.Record(state.Hash(frames[3][:64])))
	lastSide := must(l.Record(state.Hash(frames[4][:64])))
	if firstSide.Body.File != lastSide.Body.File || firstSide.Undo[0].File != lastSide.Undo[0].File {
		t.Fatal("split consecutive side records")
	}
	if l.View().Tip() != remote.View().Tip() || l.View().Balance(dest) != amount("0") || len(must(l.Movements(dest))) != 0 {
		t.Fatal("switch")
	}
	if stats := l.ReinsertionStats(); stats.Accepted != 1 {
		t.Fatal(stats)
	}
	if txs := must(l.Transactions()); len(txs) != 1 || *txs[0].(*transaction.GenesisWithdrawal) != *wd {
		t.Fatal("detached transaction")
	}
	check(t, l.View().Audit())
	check(t, l.Close())
	l = f.open(t, nil)
	if l.View().Tip() != remote.View().Tip() {
		t.Fatal("generation switch")
	}
}

func TestConcurrentAccess(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			l.Add(f.withdraw(state.Address{byte(i + 1)}))
			l.Transactions()
			l.View()
			l.maintain()
			l.Block(f.net.GenesisBlockHash)
		})
	}
	wg.Wait()
	if len(must(l.Transactions())) != 8 {
		t.Fatal("lost admission")
	}
}

func TestCircularFundingAndStake(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	other := must(identity.GenerateKey())
	a, b := identity.DeriveAddress(f.key.PublicKey()), identity.DeriveAddress(other.PublicKey())
	ctx := transaction.Context{ChainID: f.net.ChainID}
	for _, pair := range []struct {
		key  *identity.PrivateKey
		dest state.Address
	}{{f.key, b}, {other, a}} {
		x := must(transaction.NewTransfer(0, 20, pair.key.PublicKey(), transaction.Recipient{RecipientAddress: pair.dest, Amount: amount("20")}, amount("0.00001")))
		check(t, ctx.Sign(x, pair.key))
		if l.Add(x).Status != validation.PendingFunding || l.Add(f.withdraw(pair.dest)).Status != validation.Valid {
			t.Fatal("admission")
		}
	}
	f.mine(t, l, f.key)
	for _, addr := range []state.Address{a, b} {
		if l.View().Balance(addr) != amount("9.99999") {
			t.Fatal("circular settlement")
		}
	}
	for range 9 {
		f.mine(t, l, f.key)
	}
	if _, e := l.Build(f.key.PublicKey(), a, nil); e == nil {
		t.Fatal("missing stake")
	}
	stake := must(transaction.NewStakeDeposit(other.PublicKey(), amount("5"), amount("0.00001")))
	ctx.PreviousBlockHash = l.View().Tip()
	ctx.PublicKey = f.key.PublicKey()
	check(t, ctx.Sign(stake, other))
	stakes := []*transaction.StakeDeposit{stake}
	if _, e := l.Build(other.PublicKey(), a, stakes); e == nil {
		t.Fatal("producer binding")
	}
	job := must(l.Build(f.key.PublicKey(), a, stakes))
	stake.Signature[0] ^= 1
	if _, r := l.Complete(job, solve(job.Challenge(), true), f.key); r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now += 300
	check(t, l.Process())
	if l.View().Account(b).LockedBalance != amount("5") {
		t.Fatal("stake")
	}
	check(t, l.View().Audit())
}

func TestParallelSiblingValidation(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	a, b := *f, *f
	a.cfg.DataDir = t.TempDir()
	b.cfg.DataDir = t.TempDir()
	one := a.mine(t, a.open(t, nil), a.key)
	two := b.mine(t, b.open(t, nil), must(identity.GenerateKey()))
	var wg sync.WaitGroup
	for _, frame := range [][]byte{one, two} {
		wg.Go(func() {
			if r := l.Submit(frame); r.Status != validation.PendingActivation {
				t.Error(r)
			}
		})
	}
	wg.Wait()
	f.now = 300
	check(t, l.Process())
	if l.View().Height() != 1 {
		t.Fatal("selection")
	}
	for _, frame := range [][]byte{one, two} {
		if !bytes.Equal(must(l.Block(state.Hash(frame[:64]))), frame) {
			t.Fatal("lost sibling")
		}
	}
}

func TestDeferredChild(t *testing.T) {
	f := setup(t)
	remote := *f
	remote.cfg.DataDir = t.TempDir()
	source := remote.open(t, nil)
	one := remote.mine(t, source, remote.key)
	two := remote.mine(t, source, remote.key)
	f.now = 600
	l := f.open(t, nil)
	if r := l.Submit(two); r.Status != validation.MissingContext {
		t.Fatal(r)
	}
	if l.View().Height() != 0 {
		t.Fatal("unverified child")
	}
	clock := time.Now()
	l.elapsed = func() time.Time { return clock }
	id := state.Hash(one[:64])
	for i, delay := range []time.Duration{time.Second, time.Second, 2 * time.Second} {
		if i == 2 {
			clock = clock.Add(time.Second)
		}
		if !errors.Is(l.Process(), state.ErrContext) || l.retries[id].delay != delay {
			t.Fatal("missing parent retry", delay)
		}
	}
	if r := l.Submit(one); r.Status != validation.Valid {
		t.Fatal(r)
	}
	check(t, l.Process())
	if l.View().Tip() != source.View().Tip() {
		t.Fatal("deferred child not retried")
	}
}

func TestDurableRecovery(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	one := other.mine(t, remote, f.key)
	two := other.mine(t, remote, f.key)
	f.now = 600
	l := f.open(t, nil)
	bad := bytes.Clone(two)
	bad[len(bad)-1] ^= 1
	if l.Adopt([][]byte{one, bad}) == nil {
		t.Fatal("invalid suffix accepted")
	}
	check(t, l.Close())
	dir := filepath.Join(f.cfg.Directory(f.net.Mode), "snapshots")
	check(t, os.MkdirAll(dir, 0700))
	name := filepath.Join(dir, "snapshot-00000000000000000001-old.dat")
	check(t, os.WriteFile(name, []byte("legacy"), 0600))
	l = f.open(t, nil)
	if l.View().Height() != 0 || len(l.db.Pending()) != 0 {
		t.Fatal("incomplete adoption published")
	}
	var b block.Block
	check(t, b.UnmarshalBinary(one))
	next := l.validator.ValidateBlock(l.View(), &b, f.now).View()
	check(t, l.db.Save(&b, l.View(), next))
	if len(l.db.Pending()) != 1 {
		t.Fatal("missing intent for existing record")
	}
	check(t, l.Close())
	f.now = 0
	l = f.open(t, nil)
	if !errors.Is(l.MaintenanceError(), ErrDeferred) || l.View().Height() != 0 || !l.HasPendingActivation() {
		t.Fatal("clock rollback lost intent", l.MaintenanceError())
	}
	check(t, l.Close())
	f.now = 600
	for range 2 {
		l = f.open(t, nil)
		if l.View().Tip() != b.Hash || len(l.db.Pending()) != 0 {
			t.Fatal("recovery")
		}
		check(t, l.View().Audit())
		check(t, l.Close())
	}
	if string(must(os.ReadFile(name))) != "legacy" {
		t.Fatal("changed legacy file")
	}
}

func TestFetchOutsidePublication(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	entered, resume := make(chan struct{}), make(chan struct{})
	released := make(chan struct{})
	l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
		close(entered)
		<-resume
		return []byte{1}, func() { close(released) }, nil
	})
	done := make(chan error, 1)
	go func() { _, err := l.replay(l.View(), state.Hash{1}, false); done <- err }()
	<-entered
	view := make(chan *state.View, 1)
	go func() { view <- l.View() }()
	select {
	case <-view:
	case <-time.After(2 * time.Second):
		close(resume)
		t.Fatal("blocked reader")
	}
	close(resume)
	if !errors.Is(<-done, block.ErrHash) {
		t.Fatal("wrong frame")
	}
	select {
	case <-released:
	default:
		t.Fatal("permit retained")
	}
}

func TestIndependentMaintenance(t *testing.T) {
	l := setup(t).open(t, nil)
	l.report("recovery", state.ErrContext)
	l.report("detached", disk.ErrMissing)
	l.report("recovery", nil)
	if err := l.MaintenanceError(); errors.Is(err, state.ErrContext) || !errors.Is(err, disk.ErrMissing) {
		t.Fatal(err)
	}
}

func TestRetryFailedSave(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	raw, r := l.Complete(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now = 300
	dir := filepath.Join(f.cfg.Directory(f.net.Mode), "blocks")
	check(t, os.Rename(dir, dir+".paused"))
	if l.Process() == nil || l.View().Height() != 0 {
		t.Fatal("expected storage failure")
	}
	check(t, os.Rename(dir+".paused", dir))
	check(t, l.Process())
	if l.View().Tip() != state.Hash(raw[:64]) {
		t.Fatal("lost frame")
	}
	if n, m, b := l.queue.Stats(); n+m != 0 || b != 0 {
		t.Fatal(n, m, b)
	}
}

func TestBranchProfiles(t *testing.T) {
	f := setup(t)
	depth := 8
	if os.Getenv("GALBEN_LONG_TESTS") == "1" {
		depth = 1000
	}
	a, b := f.history(t, depth, f.key), f.history(t, depth, must(identity.GenerateKey()))
	f.now = uint64(depth) * 300
	var reference *state.View
	for _, profile := range []struct {
		name                    string
		prune, cache, pool, mem uint64
		workers, p2p            int
		index                   bool
	}{
		{"limited", 5, 32, 32, 288, 1, 384, false}, {"limitedArchive", 0, 32, 32, 288, 1, 384, false}, {"reference", 0, 128, 256, 512, 2, 768, false}, {"large", 0, 512, 512, 1024, 4, 1536, true}, {"largePruned", 5, 512, 512, 1024, 4, 1536, true},
	} {
		t.Run(profile.name, func(t *testing.T) {
			c := f.cfg
			c.DataDir = t.TempDir()
			c.PruneGiB, c.DBCacheMiB, c.MempoolMiB = profile.prune, profile.cache, profile.pool
			c.TxIndex, c.AddressIndex = profile.index, profile.index
			c.Validation.MaxPendingBlocksMemory = profile.mem * config.MiB
			c.Validation.MaxConcurrentBlockValidations = profile.workers
			if profile.workers == 1 {
				c.Validation.MaxSignatureWorkers = 1
			}
			c.P2P.MemoryMiB, c.P2P.MaxConcurrentBlockDownloads = profile.p2p, profile.workers
			l := must(Open(c, f.net, f.raw, nil, func() uint64 { return f.now }))
			defer l.Close()
			check(t, l.Adopt(a))
			before := l.View()
			cursor := l.Branch()
			start := time.Now()
			for _, frame := range b {
				check(t, cursor.Adopt([][]byte{frame}))
			}
			t.Logf("depth=%d forward=%d replay=%d undo=%d elapsed=%v", depth, cursor.validated, l.replays.Load(), l.rollbacks.Load(), time.Since(start))
			if cursor.validated != uint64(depth) || l.replays.Load() != 0 || l.rollbacks.Load() != uint64(depth) || l.View() != before {
				t.Fatal("prefix replay or displaced tie")
			}
			check(t, l.View().Audit())
			if reference == nil {
				reference = before
			}
			if !bytes.Equal(reference.Metadata(), before.Metadata()) || reference.Work().Cmp(before.Work()) != 0 {
				t.Fatal("profile mismatch")
			}
			check(t, reference.Walk(func(r state.Record) error {
				if before.Record(r.Key) != r {
					return state.ErrParent
				}
				return nil
			}))
		})
	}
}

func TestRebaseMatchesFullValidation(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	sender := identity.DeriveAddress(f.key.PublicKey())
	transfer := f.transfer(state.Address{3}, "0.00002")
	first := f.withdraw(sender)
	other := f.withdraw(state.Address{7})
	pool := mempool.New(l.validator, l.initial, 32*config.MiB)
	for _, tx := range []transaction.Transaction{transfer, first, other} {
		pool.Add(tx, 0)
	}
	l.Add(first)
	f.mine(t, l, f.key)
	parent := l.initial
	for _, v := range []*state.View{l.View(), l.initial} {
		before, _, err := pool.Snapshot(parent.Tip())
		parent = v
		check(t, err)
		ref := mempool.New(l.validator, v, 32*config.MiB)
		for _, tx := range before {
			ref.Add(tx, f.now)
		}
		pool.Rebase(v, nil, f.now)
		count, used, pending, _ := pool.Stats()
		n, u, p, _ := ref.Stats()
		if count != n || used != u || pending != p {
			t.Fatal(count, used, pending, n, u, p)
		}
		a, _, err := pool.Snapshot(v.Tip())
		check(t, err)
		b, _, err := ref.Snapshot(v.Tip())
		check(t, err)
		for i, tx := range a {
			if !bytes.Equal(must(transaction.Marshal(tx)), must(transaction.Marshal(b[i]))) {
				t.Fatal("order mismatch")
			}
		}
	}
}

func TestBatchFeeReplacement(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	ctx := transaction.Context{ChainID: f.net.ChainID}
	recipients := []transaction.Recipient{{RecipientAddress: identity.Address{1}, Amount: amount("1")}, {RecipientAddress: identity.Address{2}, Amount: amount("2")}}
	add := func(fee string) validation.Result {
		tx := must(transaction.NewBatchTransfer(0, 20, f.key.PublicKey(), recipients, amount(fee)))
		check(t, ctx.Sign(tx, f.key))
		return l.Add(tx)
	}
	if add("0.00001").Status != validation.PendingFunding || add("0.00002").Status != validation.PendingFunding {
		t.Fatal("replacement")
	}
	recipients[0], recipients[1] = recipients[1], recipients[0]
	if !errors.Is(add("0.00003").Err, mempool.ErrConflict) {
		t.Fatal("recipient order changed")
	}
}

func (f *fixture) history(t testing.TB, depth int, key *identity.PrivateKey) [][]byte {
	v := must(genesis.InitializeGenesisState(f.net, f.raw))
	validator := must(validation.New(f.cfg.Validation))
	pool := mempool.New(validator, v, 32*config.MiB)
	if pool.Add(f.withdraw(identity.DeriveAddress(key.PublicKey())), 0).Status != validation.Valid {
		t.Fatal("funding")
	}
	var frames [][]byte
	for i := range depth {
		now := uint64(i) * 300
		var stakes []*transaction.StakeDeposit
		if i >= 10 {
			stake := must(transaction.NewStakeDeposit(key.PublicKey(), amount("5"), amount("0.00001")))
			ctx := transaction.Context{ChainID: f.net.ChainID, PreviousBlockHash: v.Tip(), PublicKey: key.PublicKey()}
			check(t, ctx.Sign(stake, key))
			stakes = append(stakes, stake)
		}
		job := must(mining.Build(v, pool, key.PublicKey(), identity.Address{99}, stakes, now))
		raw := must(job.Complete(solve(job.Challenge(), true), v, validator, key, now))
		r := validator.ValidateBytes(v, raw, now+300)
		if r.Status != validation.Valid {
			t.Fatal(i, r)
		}
		v = r.View()
		pool.Rebase(v, nil, now+300)
		frames = append(frames, raw)
	}
	return frames
}

func BenchmarkReopen(b *testing.B) {
	f := setup(b)
	const depth = 128
	frames := f.history(b, depth, f.key)
	f.now = depth * 300
	open := func() *Ledger { return must(Open(f.cfg, f.net, f.raw, nil, func() uint64 { return f.now })) }
	l := open()
	check(b, l.Adopt(frames))
	tip := l.View().Tip()
	check(b, l.Close())
	b.ReportAllocs()
	for b.Loop() {
		l = open()
		if l.View().Tip() != tip {
			b.Fatal("tip changed")
		}
		check(b, l.Close())
	}
}

func TestReservedMaintenance(t *testing.T) {
	f := setup(t)
	owner := f.open(t, nil)
	// Drive the scheduler deterministically without waiting for its timer.
	l := &Ledger{db: owner.db, dirty: true, issues: make(map[string]error)}
	l.busy.Add(1)
	defer l.busy.Add(-1)
	for range pruneDeferrals {
		if !l.maintain() {
			t.Fatal("lost work during foreground access")
		}
	}
	if stats := l.PruneStats(); stats.Interruptions != pruneDeferrals || l.pruneSince.IsZero() {
		t.Fatal(stats)
	}
	if l.maintain() || l.dirty || l.PruneStats().PendingAge != 0 {
		t.Fatal("reserved maintenance did not complete")
	}
	check(t, l.MaintenanceError())
}
