// Main behavior of the ledger: mining, reorganizations, recovery and
// concurrency.

package ledger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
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

// Open opens a ledger without a logger.
func Open(c config.Config, net protocol.NetworkConfig, raw []byte, fetch Fetch, clock func() uint64) (*Ledger, error) {
	return OpenWithLogger(c, net, raw, fetch, clock, nil)
}

// Adopt evaluates consecutive frames as one branch.
func (l *Ledger) Adopt(frames [][]byte) error {
	c := l.Branch()
	defer c.Close()
	return c.Adopt(frames)
}

// SetFetcher installs a source that ignores the height hint. Nil removes it.
func (l *Ledger) SetFetcher(fetch func(state.Hash) ([]byte, func(), error)) {
	if fetch == nil {
		l.SetHistoryFetcher(nil, nil)
		return
	}
	l.SetHistoryFetcher(func(id state.Hash, _ uint64, _ bool) ([]byte, func(), error) { return fetch(id) }, nil)
}

// ReinsertionStats returns the counters of detached blocks and transactions.
func (l *Ledger) ReinsertionStats() ReinsertionStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	stats := l.reinsertion
	stats.ReinsertionStats = l.pool.ReinsertionStats()
	return stats
}

// Movements returns the history of an address, which must fit in one page.
func (l *Ledger) Movements(a state.Address) ([]disk.Location, error) {
	rows, next, err := l.MovementsPage(a, nil, disk.MaxMovementsPerPage)
	if err == nil && next != nil {
		err = errors.New("more than one page of movements")
	}
	return rows, err
}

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
	net := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: id, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 1000, DifficultyGrowthInterval: 105120}}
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
	return must(transaction.NewGenesisWithdrawal(0, 20, f.source, transaction.Recipient{RecipientAddress: a, Amount: amount("0.1")}))
}

func (f *fixture) transfer(a state.Address, fee string) *transaction.Transfer {
	x := must(transaction.NewTransfer(0, 20, f.key.PublicKey(), transaction.Recipient{RecipientAddress: a, Amount: amount("0.09")}, amount(fee)))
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
	raw, r := l.CompleteFresh(j, solve(j.Challenge(), true), key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	before := l.View()
	check(t, l.Process())
	if l.View() != before {
		t.Fatal("early activation")
	}
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != state.Hash(raw[:64]) {
		t.Fatal("activation")
	}
	return raw
}

func TestCompleteFresh(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	pay := identity.DeriveAddress(f.key.PublicKey())
	first := must(l.Build(f.key.PublicKey(), pay, nil))
	if l.Add(f.withdraw(pay)).Status != validation.Valid {
		t.Fatal("withdrawal")
	}
	if l.Refresh(first) {
		t.Fatal("premature mempool refresh")
	}
	f.now = uint64(f.cfg.MiningRefresh / time.Second)
	if !l.Refresh(first) {
		t.Fatal("mempool refresh")
	}
	next := must(l.Build(f.key.PublicKey(), pay, nil))
	f.now += block.MinimumBlockInterval
	if raw, r := l.CompleteFresh(next, solve(next.Challenge(), true), f.key); raw != nil || !errors.Is(r.Err, ErrStaleMiningJob) {
		t.Fatal("expired candidate", r)
	}
	current := must(l.Build(f.key.PublicKey(), pay, nil))
	if raw, r := l.CompleteFresh(current, solve(current.Challenge(), true), f.key); len(raw) == 0 || r.Status != validation.PendingActivation {
		t.Fatal("fresh candidate", r)
	}
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	if raw, r := l.CompleteFresh(current, solve(current.Challenge(), true), f.key); raw != nil || !errors.Is(r.Err, ErrStaleMiningJob) {
		t.Fatal("old parent", r)
	}
}

// A newer mempool renews the template. A solution already found stays valid.
func TestCompleteAfterMempoolChange(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	l.cfg.MiningRefresh = 2 * time.Second
	pay := identity.DeriveAddress(f.key.PublicKey())
	job := must(l.Build(f.key.PublicKey(), pay, nil))
	if l.Add(f.withdraw(pay)).Status != validation.Valid {
		t.Fatal("withdrawal")
	}
	f.now = 2
	if !l.Refresh(job) {
		t.Fatal("mempool refresh")
	}
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if len(raw) == 0 || r.Status != validation.PendingActivation {
		t.Fatal("valid solution discarded", r)
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != state.Hash(raw[:64]) || len(must(l.Transactions())) != 1 {
		t.Fatal("block not activated or payment lost")
	}
}

// Construction can take longer than the refresh interval while payments keep
// arriving. The finished job must still reach the worker.
func TestSlowBuildKeepsJob(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	pay := identity.DeriveAddress(f.key.PublicKey())
	interval := uint64(f.cfg.MiningRefresh / time.Second)
	if interval >= block.MinimumBlockInterval {
		l.cfg.MiningRefresh, interval = 2*time.Second, 2
	}
	reads := 0
	l.now = func() uint64 {
		if reads++; reads == 2 {
			f.now += interval
			if r := l.pool.AddWithLock(f.withdraw(pay), f.now, nil); r.Status != validation.Valid {
				t.Error(r)
			}
		}
		return f.now
	}
	job := must(l.Build(f.key.PublicKey(), pay, nil))
	if reads != 2 || l.Refresh(job) {
		t.Fatal("finished job discarded")
	}
	f.now += interval - 1
	if l.Refresh(job) {
		t.Fatal("premature mempool refresh")
	}
	f.now++
	if !l.Refresh(job) {
		t.Fatal("mempool refresh")
	}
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
	f.now = uint64(f.cfg.MiningRefresh / time.Second)
	if !l.Refresh(first) {
		t.Fatal("refresh")
	}
	f.now = 0
	if _, r := l.CompleteFresh(first, solve(first.Challenge(), false), f.key); r.Err == nil {
		t.Fatal("invalid nonce")
	}
	raw := f.mine(t, l, f.key)
	if _, r := l.CompleteFresh(first, solve(first.Challenge(), true), f.key); !errors.Is(r.Err, ErrStaleMiningJob) {
		t.Fatal("stale job", r)
	}
	if l.Add(high).Status != validation.Invalid || len(must(l.Transactions())) != 0 {
		t.Fatal("replay")
	}
	if l.View().Balance(dest) != amount("0.09") || l.View().Balance(sender) != amount("0.00998") {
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
	if l.View().Balance(dest) != amount("0.09") {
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

func waitForBarrier(t *testing.T, entered <-chan struct{}, done <-chan error) {
	t.Helper()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("worker exited before reaching the barrier", err)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not reach the barrier")
	}
}

func waitForWorker(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not finish after release")
		return nil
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
	f.now = 6 * block.MinimumBlockInterval
	if err := l.Adopt(frames[1:]); !errors.Is(err, state.ErrContext) || l.View() != old {
		t.Fatal("missing history", err)
	}
	supplied = frames[1]
	if err := l.Adopt(frames[1:]); !errors.Is(err, block.ErrHash) || l.View() != old {
		t.Fatal("wrong recovery data", err)
	}
	supplied = frames[0]
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	l.SetFetcher(func(h state.Hash) ([]byte, func(), error) {
		close(entered)
		<-resume
		return supplied, func() {}, nil
	})
	done := make(chan error, 1)
	go func() { done <- l.Adopt(frames[1:2]) }()
	waitForBarrier(t, entered, done)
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
	unblock()
	check(t, waitForWorker(t, done))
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
	checkBodies(t, l)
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
		x := must(transaction.NewTransfer(0, 20, pair.key.PublicKey(), transaction.Recipient{RecipientAddress: pair.dest, Amount: amount("0.2")}, amount("0.00001")))
		check(t, ctx.Sign(x, pair.key))
		if l.Add(x).Status != validation.PendingFunding || l.Add(f.withdraw(pair.dest)).Status != validation.Valid {
			t.Fatal("admission")
		}
	}
	parent := l.View()
	raw := f.mine(t, l, f.key)
	var candidate block.Block
	check(t, candidate.UnmarshalBinary(raw))
	if len(raw) > block.MaxBlockSize || len(candidate.Body) != block.RewardPaymentCount+4 || len(candidate.Body) > block.MaxTransactionsPerBlock {
		t.Fatal("unexpected circular template size")
	}
	if fees := must(transaction.TotalFees(candidate.Body)); fees != amount("0.00002") {
		t.Fatal("incorrect template fees", fees)
	}
	if r := l.validator.ValidateBytes(parent, raw, f.now); r.Status != validation.Valid || r.View().Tip() != l.View().Tip() {
		t.Fatal("completed template failed validation", r)
	}
	for _, addr := range []state.Address{a, b} {
		if l.View().Balance(addr) != amount("0.09999") {
			t.Fatal("circular settlement")
		}
	}
	// Mature a reward for the staker; genesis reserves may hold only 1 GLB.
	job := must(l.Build(f.key.PublicKey(), b, nil))
	if _, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key); r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now += block.MinimumBlockInterval
	check(t, l.Process())
	for range 8 {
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
	job = must(l.Build(f.key.PublicKey(), a, stakes))
	stake.Signature[0] ^= 1
	if _, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key); r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now += block.MinimumBlockInterval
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
	f.now = block.MinimumBlockInterval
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
	f.now = 2 * block.MinimumBlockInterval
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
	f.now = 2 * block.MinimumBlockInterval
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
	f.now = 2 * block.MinimumBlockInterval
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
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	released := make(chan struct{})
	l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
		close(entered)
		<-resume
		return []byte{1}, func() { close(released) }, nil
	})
	done := make(chan error, 1)
	go func() { _, err := l.replay(l.View(), state.Hash{1}, false); done <- err }()
	waitForBarrier(t, entered, done)
	view := make(chan *state.View, 1)
	go func() { view <- l.View() }()
	select {
	case <-view:
	case <-time.After(2 * time.Second):
		unblock()
		t.Fatal("blocked reader")
	}
	unblock()
	if !errors.Is(waitForWorker(t, done), block.ErrHash) {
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
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if r.Status != validation.PendingActivation {
		t.Fatal(r)
	}
	f.now = block.MinimumBlockInterval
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
	f.now = uint64(depth) * block.MinimumBlockInterval
	var reference *state.View
	for _, profile := range []struct {
		name                    string
		prune, cache, pool, mem uint64
		workers, p2p            int
		index                   bool
	}{
		{"limited", 5, 32, 32, 288, 1, config.MinTransferMiB, false}, {"limitedArchive", 0, 32, 32, 288, 1, config.MinTransferMiB, false}, {"reference", 0, 128, 256, 512, 2, config.MinTransferMiB, false}, {"large", 0, 512, 512, 1024, 4, 1536, true}, {"largePruned", 5, 512, 512, 1024, 4, 1536, true},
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
			// The branch starts at genesis, whose state needs no rollback.
			if cursor.validated != uint64(depth) || l.replays.Load() != 0 || l.rollbacks.Load() != 0 || l.View() != before {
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
		pool.AddWithLock(tx, 0, nil)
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
			ref.AddWithLock(tx, f.now, nil)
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
	recipients := []transaction.Recipient{{RecipientAddress: identity.Address{1}, Amount: amount("0.01")}, {RecipientAddress: identity.Address{2}, Amount: amount("0.02")}}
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
	if pool.AddWithLock(f.withdraw(identity.DeriveAddress(key.PublicKey())), 0, nil).Status != validation.Valid {
		t.Fatal("funding")
	}
	var frames [][]byte
	for i := range depth {
		now := uint64(i) * block.MinimumBlockInterval
		var stakes []*transaction.StakeDeposit
		if i >= 10 {
			stake := must(transaction.NewStakeDeposit(key.PublicKey(), amount("5"), amount("0.00001")))
			ctx := transaction.Context{ChainID: f.net.ChainID, PreviousBlockHash: v.Tip(), PublicKey: key.PublicKey()}
			check(t, ctx.Sign(stake, key))
			stakes = append(stakes, stake)
		}
		reward := identity.Address{99}
		if depth > 10 {
			reward = identity.DeriveAddress(key.PublicKey())
		}
		job := must(mining.Build(v, pool, key.PublicKey(), reward, stakes, now))
		raw := must(job.Seal(solve(job.Challenge(), true), v, key, now))
		r := validator.ValidateBytes(v, raw, now+block.MinimumBlockInterval)
		if r.Status != validation.Valid {
			t.Fatal(i, r)
		}
		v = r.View()
		pool.Rebase(v, nil, now+block.MinimumBlockInterval)
		frames = append(frames, raw)
	}
	return frames
}

func BenchmarkReopen(b *testing.B) {
	f := setup(b)
	const depth = 128
	frames := f.history(b, depth, f.key)
	f.now = depth * block.MinimumBlockInterval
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
	if l.deferrals != pruneDeferrals {
		t.Fatal(l.deferrals)
	}
	if l.maintain() || l.dirty || l.deferrals != 0 {
		t.Fatal("reserved maintenance did not complete")
	}
	check(t, l.MaintenanceError())
}

func TestLocalSiblingOrder(t *testing.T) {
	for _, restart := range []bool{false, true} {
		f := setup(t)
		l := f.open(t, nil)
		var ids []state.Hash
		for _, key := range []*identity.PrivateKey{f.key, must(identity.GenerateKey())} {
			job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
			raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), key)
			if r.Status != validation.PendingActivation {
				t.Fatal(r)
			}
			ids = append(ids, state.Hash(raw[:block.HashSize]))
		}
		if restart {
			check(t, l.Close())
			l = f.open(t, nil)
		}
		f.now = block.MinimumBlockInterval
		check(t, l.Process())
		if l.View().Tip() != ids[0] || l.HasPendingActivation() || len(must(l.Block(ids[1]))) == 0 {
			t.Fatal("sibling order changed", restart)
		}
		check(t, l.Close())
	}
}

func TestLocalLostAcknowledgement(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	parent := l.View()
	job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
	var signed []byte
	l.queue.SetLocalStore(func(id state.Hash, order uint64, raw []byte) (uint64, error) {
		signed = bytes.Clone(raw)
		if _, err := l.db.SaveLocal(id, order, raw); err != nil {
			return 0, err
		}
		return 0, disk.ErrClosed
	}, l.db.DropLocal, 0)
	raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
	if raw != nil || !errors.Is(r.Err, disk.ErrClosed) || r.Status == validation.PendingActivation {
		t.Fatal("acknowledged an uncertain write")
	}
	before := l.db.LocalCandidates()
	if len(before) != 1 || l.queue.ReadySize(before[0].ID) != 0 {
		t.Fatal("unexpected queue admission")
	}
	l.queue.SetLocalStore(l.db.SaveLocal, l.db.DropLocal, before[0].Order)
	if retry := l.submit(signed, parent); retry.Status != validation.PendingActivation {
		t.Fatal(retry)
	}
	if after := l.db.LocalCandidates(); len(after) != 1 || after[0] != before[0] {
		t.Fatal("retry duplicated or reordered the record")
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != before[0].ID || l.HasPendingActivation() {
		t.Fatal("retry did not resolve the candidate")
	}
}

func TestLocalLostAcknowledgementRecovery(t *testing.T) {
	for _, scenario := range []string{"automatic", "before write", "siblings", "remote retry", "immediate sibling", "intent"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup(t)
			l := f.open(t, nil)
			parent := l.View()
			job := must(l.Build(f.key.PublicKey(), identity.Address{99}, nil))
			var signed []byte
			lost := errors.New("local acknowledgement lost")
			l.queue.SetLocalStore(func(id state.Hash, order uint64, raw []byte) (uint64, error) {
				signed = bytes.Clone(raw)
				if scenario != "before write" {
					if _, err := l.db.SaveLocal(id, order, raw); err != nil {
						return 0, err
					}
				}
				return 0, lost
			}, l.db.DropLocal, 0)
			raw, r := l.CompleteFresh(job, solve(job.Challenge(), true), f.key)
			if raw != nil || !errors.Is(r.Err, lost) {
				t.Fatal("acknowledged failed publication", r)
			}
			id := state.Hash(signed[:block.HashSize])
			if l.queue.ReadySize(id) != 0 {
				t.Fatal("failed publication entered queue")
			}
			l.queue.SetLocalStore(l.db.SaveLocal, l.db.DropLocal, 0)
			if scenario == "before write" {
				if l.HasPendingActivation() {
					t.Fatal("created a phantom candidate")
				}
				f.now = block.MinimumBlockInterval
				check(t, l.Process())
				if l.View() != parent || l.HasPendingActivation() {
					t.Fatal("recovered a candidate that was not persisted")
				}
				check(t, l.MaintenanceError())
				return
			}
			records := l.db.LocalCandidates()
			if len(records) != 1 || records[0].ID != id || !l.HasPendingActivation() {
				t.Fatal("missing durable candidate")
			}
			var alternative []byte
			if scenario == "siblings" || scenario == "remote retry" {
				key := must(identity.GenerateKey())
				job = must(l.Build(key.PublicKey(), identity.Address{99}, nil))
				other, r := l.CompleteFresh(job, solve(job.Challenge(), true), key)
				if r.Status != validation.PendingActivation || len(other) == 0 {
					t.Fatal(r)
				}
				alternative = other
				if scenario == "remote retry" {
					if r := l.Submit(signed); r.Status != validation.PendingActivation {
						t.Fatal(r)
					}
				}
			}
			if scenario == "immediate sibling" {
				key := must(identity.GenerateKey())
				job = must(l.Build(key.PublicKey(), identity.Address{99}, nil))
				alternative = must(job.Seal(solve(job.Challenge(), true), parent, key, f.now))
				f.now = block.MinimumBlockInterval
				if r := l.Submit(alternative); r.Status != validation.Valid || l.View().Tip() != id {
					t.Fatal("immediate submission bypassed earlier durable candidate", r)
				}
			}
			if scenario == "intent" {
				f.now = block.MinimumBlockInterval
				var b block.Block
				check(t, b.UnmarshalBinary(signed))
				r := l.validator.ValidateBytes(parent, signed, f.now)
				if r.Status != validation.Valid {
					t.Fatal(r)
				}
				check(t, l.db.Save(&b, parent, r.View()))
				if len(l.db.LocalCandidates()) != 0 || len(l.db.Pending()) != 1 {
					t.Fatal("handoff did not publish one intent")
				}
			} else if scenario == "automatic" {
				// Reconcile even before activation, without re-sending the frame.
				check(t, l.Process())
				if l.queue.ReadySize(id) == 0 || l.View() != parent || l.db.LocalCandidates()[0] != records[0] {
					t.Fatal("candidate was not restored at its original order")
				}
			}
			f.now = block.MinimumBlockInterval
			for range 3 {
				check(t, l.Process())
			}
			if l.View().Tip() != id || l.HasPendingActivation() || len(l.db.LocalCandidates()) != 0 || len(l.db.Pending()) != 0 {
				t.Fatal("candidate not resolved without restart")
			}
			if !bytes.Equal(must(l.Block(id)), signed) {
				t.Fatal("recovered frame changed")
			}
			if alternative != nil && !bytes.Equal(must(l.Block(state.Hash(alternative[:block.HashSize]))), alternative) {
				t.Fatal("lost sibling during recovery")
			}
			check(t, l.MaintenanceError())
			check(t, l.View().Audit())
		})
	}
}

// A new durable record may appear after a reconciliation snapshot. The next
// Process must see the newer revision even if the previous scan succeeded.
func TestLocalReconciliationRevision(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	parent := l.View()
	var frames [][]byte
	for range 2 {
		key := must(identity.GenerateKey())
		job := must(l.Build(key.PublicKey(), identity.Address{99}, nil))
		frames = append(frames, must(job.Seal(solve(job.Challenge(), true), parent, key, f.now)))
	}
	first, second := state.Hash(frames[0][:block.HashSize]), state.Hash(frames[1][:block.HashSize])
	must(l.db.SaveLocal(first, 1, frames[0]))
	revision, records := l.db.LocalCandidatesSince(0)
	if len(records) != 1 || records[0].ID != first {
		t.Fatal("missing first revision")
	}
	if current, unchanged := l.db.LocalCandidatesSince(revision); current != revision || unchanged != nil {
		t.Fatal("unchanged revision enumerated records")
	}
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	l.queue.SetHistoryProtector(func(id state.Hash) (func(), error) {
		close(started)
		<-release
		return l.db.ProtectHistory(id)
	})
	done := make(chan error, 1)
	go func() { done <- l.Process() }()
	waitForBarrier(t, started, done)
	must(l.db.SaveLocal(second, 2, frames[1]))
	unblock()
	check(t, waitForWorker(t, done))
	l.queue.SetHistoryProtector(l.db.ProtectHistory)
	if l.queue.ReadySize(first) == 0 || l.queue.ReadySize(second) != 0 {
		t.Fatal("unexpected initial snapshot")
	}
	check(t, l.Process())
	if l.queue.ReadySize(second) == 0 {
		t.Fatal("lost revision published during recovery")
	}
	f.now = block.MinimumBlockInterval
	check(t, l.Process())
	if l.View().Tip() != first || l.HasPendingActivation() {
		t.Fatal("reconciliation changed arrival order")
	}
	current, empty := l.db.LocalCandidatesSince(revision)
	if current == revision || len(empty) != 0 {
		t.Fatal("durable handoff did not change revision")
	}
	check(t, l.Process())
	check(t, l.MaintenanceError())
}

func TestDetachedPaymentCapacity(t *testing.T) {
	for _, scenario := range []string{"space", "expiry", "confirmed", "second fork"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup(t)
			l := f.open(t, nil)
			keys := []*identity.PrivateKey{f.key, must(identity.GenerateKey())}
			for _, key := range keys {
				if r := l.Add(f.withdraw(identity.DeriveAddress(key.PublicKey()))); r.Status != validation.Valid {
					t.Fatal(r)
				}
			}
			common := f.mine(t, l, f.key)
			base := *f
			ctx := transaction.Context{ChainID: f.net.ChainID}
			until := uint64(20)
			if scenario == "expiry" {
				until = 4
			}
			var size uint64
			var payments []*transaction.Transfer
			for i, key := range keys {
				tx := must(transaction.NewTransfer(f.now, until, key.PublicKey(), transaction.Recipient{RecipientAddress: state.Address{byte(41 + i)}, Amount: amount("0.01")}, amount("0.00001")))
				check(t, ctx.Sign(tx, key))
				if r := l.Add(tx); r.Status != validation.Valid {
					t.Fatal(r)
				}
				if i == 0 {
					_, size, _, _ = l.pool.Stats()
				}
				payments = append(payments, tx)
			}
			detached := f.mine(t, l, f.key)
			if len(must(l.Transactions())) != 0 {
				t.Fatal("payments were not mined")
			}
			// A new pool with room for exactly one funded transfer.
			l.mu.Lock()
			l.pool = mempool.New(l.validator, l.active, size)
			l.mu.Unlock()
			fork := func(depth int, payment *transaction.Transfer) {
				t.Helper()
				other := base
				other.cfg.DataDir = t.TempDir()
				remote := other.open(t, nil)
				check(t, remote.Adopt([][]byte{common}))
				if payment != nil {
					if r := remote.Add(payment); r.Status != validation.Valid {
						t.Fatal(r)
					}
				}
				producer := must(identity.GenerateKey())
				var frames [][]byte
				for range depth {
					frames = append(frames, other.mine(t, remote, producer))
				}
				f.now = other.now
				check(t, l.Adopt(frames))
				if l.View().Tip() != remote.View().Tip() {
					t.Fatal("fork did not activate")
				}
			}
			fork(2, nil)
			stats := l.ReinsertionStats()
			if stats.Accepted != 1 || stats.Attempts != 2 || stats.Capacity != 1 || stats.Queued != 1 || stats.Waiting != 1 || stats.WaitingBytes != size {
				t.Fatal("wrong initial reinsertion", stats)
			}
			first, second := payments[0], payments[1]
			if l.PoolRaw(must(ctx.Hash(first))) == nil {
				first, second = second, first
			}
			if l.PoolRaw(must(ctx.Hash(first))) == nil || l.PoolRaw(must(ctx.Hash(second))) != nil {
				t.Fatal("wrong admitted set")
			}
			// A second visit must not duplicate the capacity reservation.
			check(t, l.reinsertBlock(l.View(), state.Hash(detached[:block.HashSize]), false))
			if stats = l.ReinsertionStats(); stats.Coalesced != 1 || stats.Queued != 1 || stats.Waiting != 1 || stats.Duplicates != 1 {
				t.Fatal("repeated detachment", stats)
			}
			switch scenario {
			case "confirmed":
				fork(3, second)
			case "second fork":
				fork(3, first)
			default:
				f.mine(t, l, f.key)
			}
			check(t, l.Process())
			check(t, l.Process())
			stats = l.ReinsertionStats()
			if stats.Waiting != 0 || stats.WaitingBytes != 0 || stats.Queued != 1 {
				t.Fatal("retry retained after resolution", stats)
			}
			switch scenario {
			case "expiry":
				if stats.Expired != 1 || stats.Discarded != 1 || len(must(l.Transactions())) != 0 {
					t.Fatal("expired payment recovered", stats)
				}
			case "confirmed":
				if stats.Conflicts != 1 || stats.Discarded != 1 || l.PoolRaw(must(ctx.Hash(second))) != nil || l.PoolRaw(must(ctx.Hash(first))) == nil {
					t.Fatal("confirmed payment retried", stats)
				}
			default:
				if stats.Accepted != 2 || stats.Recovered != 1 || stats.Discarded != 0 || len(must(l.Transactions())) != 1 || !bytes.Equal(l.PoolRaw(must(ctx.Hash(second))), must(transaction.Marshal(second))) {
					t.Fatal("missing or repeated payment", stats)
				}
			}
			checkBodies(t, l)
			check(t, l.View().Audit())
		})
	}
}

func TestDetachedPendingFunding(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	tx := f.transfer(state.Address{7}, "0.00001")
	l.pool.Reinsert(tx, f.now)
	l.pool.Reinsert(tx, f.now)
	check(t, l.Process())
	stats := l.ReinsertionStats()
	if stats.PendingFunding != 1 || stats.Duplicates != 1 || stats.Attempts != 2 || stats.Queued != 0 || stats.Discarded != 0 {
		t.Fatal("pending funding was not treated as admission", stats)
	}
}

func TestCloseDrainsLedger(t *testing.T) {
	for _, operation := range []string{"read", "branch", "recovery"} {
		t.Run(operation, func(t *testing.T) {
			f := setup(t)
			f.cfg.TxIndex, f.cfg.AddressIndex = false, false
			f.now = block.MinimumBlockInterval
			frames := f.history(t, 1, f.key)
			id := state.Hash(frames[0][:block.HashSize])
			l := f.open(t, nil)
			genesis := l.View().Tip()
			entered, resume := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			var once sync.Once
			pause := func() {
				once.Do(func() {
					close(entered)
					<-resume
				})
			}
			unblock := sync.OnceFunc(func() { close(resume) })
			switch operation {
			case "read":
				// Hold the view lock after admission, before reading Earliest.
				l.mu.Lock()
				unblock = sync.OnceFunc(l.mu.Unlock)
				go func() {
					if l.NetworkStatus().Tip != genesis {
						done <- errors.New("admitted status read was interrupted")
						return
					}
					done <- nil
				}()
				deadline := time.Now().Add(5 * time.Second)
				for l.busy.Load() == 0 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if l.busy.Load() == 0 {
					unblock()
					t.Fatal("read did not enter")
				}
				close(entered)
				id = genesis
			case "branch":
				cursor := l.Branch()
				l.now = func() uint64 { pause(); return f.now }
				go func() { done <- cursor.Adopt(frames) }()
			case "recovery":
				var b block.Block
				check(t, b.UnmarshalBinary(frames[0]))
				next := l.validator.ValidateBlock(l.View(), &b, f.now).View()
				check(t, l.db.Save(&b, l.View(), next))
				record := must(l.Record(id))
				check(t, l.Close())
				pruneFixture(t, f, map[state.Hash]disk.Record{id: record})
				l = f.open(t, nil)
				l.SetFetcher(func(hash state.Hash) ([]byte, func(), error) {
					if hash != id {
						return nil, nil, disk.ErrMissing
					}
					return frames[0], pause, nil
				})
				go func() { done <- l.Process() }()
			}
			defer unblock()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("operation did not reach the barrier")
			}
			cursor := l.Branch()
			closed := make(chan error, 2)
			for range 2 {
				go func() { closed <- l.Close() }()
			}
			select {
			case <-l.Stopping():
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown waited for a worker lock before stopping admission")
			}
			if l.busy.Load() != 1 {
				t.Fatal("nested or missing admission", l.busy.Load())
			}
			_, readErr := l.Block(genesis)
			_, frameErr := l.Frame(genesis)
			_, compareErr := l.CompareTip(id)
			for _, err := range []error{readErr, frameErr, compareErr, cursor.Adopt(frames), l.Adopt(frames), l.Process(), l.Submit(nil).Err} {
				if !errors.Is(err, disk.ErrClosed) {
					t.Fatal("accepted new work during shutdown", err)
				}
			}
			select {
			case err := <-closed:
				t.Fatal("premature close", err)
			default:
			}
			unblock()
			select {
			case err := <-done:
				check(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("admitted operation did not finish")
			}
			for range 2 {
				select {
				case err := <-closed:
					check(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("concurrent close did not finish")
				}
			}
			check(t, l.Close())
			reopened := f.open(t, nil)
			if reopened.View().Tip() != id || reopened.HasPendingActivation() || l.busy.Load() != 0 {
				t.Fatal("shutdown lost or retained work")
			}
			check(t, reopened.View().Audit())
		})
	}
}

type admissionBarrier struct {
	sync.Locker
	ready, resume chan struct{}
}

func (g *admissionBarrier) Lock() {
	close(g.ready)
	<-g.resume
	g.Locker.Lock()
}

func TestAdmissionAcrossPublication(t *testing.T) {
	f := setup(t)
	frames := f.history(t, 1, f.key)
	f.now = block.MinimumBlockInterval
	l := f.open(t, nil)
	ref := mempool.New(l.validator, l.initial, f.cfg.MempoolMiB*config.MiB)
	dest := state.Address{17}
	low := f.transfer(dest, "0.00001")
	high := f.transfer(dest, "0.00002")
	first := f.withdraw(state.Address{23})
	second := f.withdraw(state.Address{24})
	paid := f.withdraw(identity.DeriveAddress(f.key.PublicKey()))
	pause := func(tx transaction.Transaction) func() validation.Result {
		g := &admissionBarrier{l.mu.RLocker(), make(chan struct{}), make(chan struct{})}
		done := make(chan validation.Result, 1)
		go func() { done <- l.pool.AddWithLock(tx, f.now, g) }()
		select {
		case <-g.ready:
		case r := <-done:
			t.Fatal("admission ended before confirmation", r)
		case <-time.After(5 * time.Second):
			t.Fatal("confirmation blocked")
		}
		release := sync.OnceFunc(func() { close(g.resume) })
		t.Cleanup(release)
		return func() validation.Result {
			release()
			return <-done
		}
	}
	finishLow := pause(low)
	finishDuplicate := pause(low)
	originalHigh := must(transaction.Unmarshal(must(transaction.Marshal(high))))
	finishHigh := pause(high)
	finishFirst := pause(first)
	finishPaid := pause(paid)
	// The caller's object is no longer needed after preparation.
	high.Timestamp++
	check(t, l.Adopt(frames))
	ref.Rebase(l.View(), nil, f.now)
	if r := l.Add(second); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if r := finishLow(); r.Status != validation.Valid {
		t.Fatal("funding not recomputed", r)
	}
	if r := finishDuplicate(); r.Status != validation.Duplicate {
		t.Fatal("duplicate admitted", r)
	}
	if r := finishHigh(); r.Status != validation.Valid {
		t.Fatal("replacement failed", r)
	}
	if r := finishFirst(); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if r := finishPaid(); !errors.Is(r.Err, state.ErrHistory) {
		t.Fatal("withdrawal history not rechecked", r)
	}
	for _, tx := range []transaction.Transaction{low, low, originalHigh, first, second, paid} {
		ref.AddWithLock(tx, f.now, nil)
	}
	n, used, pending, rev := ref.Stats()
	if a, b, c, d := l.pool.Stats(); a != n || b != used || c != pending || d != rev {
		t.Fatal("accounting differs from sequential admission", a, b, c, d, n, used, pending, rev)
	}
	want, _, err := ref.Snapshot(l.View().Tip())
	check(t, err)
	got := must(l.Transactions())
	if len(got) != len(want) {
		t.Fatal("transaction count differs")
	}
	for i := range got {
		if !bytes.Equal(must(transaction.Marshal(got[i])), must(transaction.Marshal(want[i]))) {
			t.Fatal("transaction or arrival order differs", i)
		}
	}
}

func (f *fixture) spend(key *identity.PrivateKey, to state.Address, ts uint64, value, fee string) *transaction.Transfer {
	tx := must(transaction.NewTransfer(ts, 20, key.PublicKey(), transaction.Recipient{RecipientAddress: to, Amount: amount(value)}, amount(fee)))
	ctx := transaction.Context{ChainID: f.net.ChainID}
	if err := ctx.Sign(tx, key); err != nil {
		panic(err)
	}
	return tx
}

// Local retries must use the classification of the pool, which adds up the
// payments of the sender, and not the result for one isolated payment.
func TestCheckTransactionUsesPoolFunding(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	if r := l.Add(f.withdraw(identity.DeriveAddress(f.key.PublicKey()))); r.Status != validation.Valid {
		t.Fatal(r)
	}
	f.mine(t, l, f.key)
	first := f.spend(f.key, state.Address{5}, 1, "0.06", "0.00001")
	second := f.spend(f.key, state.Address{5}, 2, "0.06", "0.00001")
	if r := l.CheckTransaction(second); r.Status != validation.Valid {
		t.Fatal("isolated payment", r)
	}
	if r := l.Add(first); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if r := l.Add(second); r.Status != validation.PendingFunding || !errors.Is(r.Err, state.ErrBalance) {
		t.Fatal("overspent admission", r)
	}
	if r := l.CheckTransaction(first); r.Status != validation.Valid {
		t.Fatal(r)
	}
	if r := l.CheckTransaction(second); r.Status != validation.PendingFunding || !errors.Is(r.Err, state.ErrBalance) {
		t.Fatal("pool classification ignored", r)
	}
}

func TestSenderOrderAcrossBlocks(t *testing.T) {
	f := setup(t)
	l := f.open(t, nil)
	key := must(identity.GenerateKey())
	sender := identity.DeriveAddress(key.PublicKey())
	ctx := transaction.Context{ChainID: f.net.ChainID}
	// A chained payment waits for its credit and both share a block.
	chained := f.spend(key, state.Address{5}, 0, "0.04", "0.00001")
	if r := l.Add(chained); r.Status != validation.PendingFunding {
		t.Fatal(r)
	}
	if r := l.Add(f.withdraw(sender)); r.Status != validation.Valid {
		t.Fatal(r)
	}
	f.mine(t, l, f.key)
	if len(must(l.Transactions())) != 0 {
		t.Fatal("chained payment not mined with its credit")
	}
	older := f.spend(key, state.Address{5}, 1, "0.04", "0.00001")
	newer := f.spend(key, state.Address{5}, 2, "0.04", "0.00002")
	for _, tx := range []*transaction.Transfer{newer, older} {
		if r := l.Add(tx); r.Status != validation.Valid && r.Status != validation.PendingFunding {
			t.Fatal(r)
		}
	}
	f.mine(t, l, f.key)
	if l.PoolRaw(must(ctx.Hash(older))) != nil || l.PoolRaw(must(ctx.Hash(newer))) == nil {
		t.Fatal("newer payment invalidated the older one")
	}
	if r := l.Add(must(transaction.NewGenesisWithdrawal(f.now, 20, f.source, transaction.Recipient{RecipientAddress: sender, Amount: amount("0.1")}))); r.Status != validation.Valid {
		t.Fatal(r)
	}
	f.mine(t, l, f.key)
	if len(must(l.Transactions())) != 0 || l.View().Balance(state.Address{5}) != amount("0.12") {
		t.Fatal("remaining payment not mined")
	}
}

// Readers no longer hold mu, so the tip can change under them.
func TestPoolReadersAcrossPublication(t *testing.T) {
	f := setup(t)
	frames := f.history(t, 8, f.key)
	f.now = 8 * block.MinimumBlockInterval
	l := f.open(t, nil)
	for i := range byte(8) {
		if r := l.Add(f.withdraw(state.Address{100 + i})); r.Status != validation.Valid {
			t.Fatal(r)
		}
	}
	done := make(chan struct{})
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, err := l.Transactions(); err != nil {
					t.Error(err)
				}
				if job, err := l.Build(f.key.PublicKey(), identity.Address{99}, nil); err != nil || job == nil {
					t.Error("missing job", err)
				}
			}
		})
	}
	for i := range frames {
		check(t, l.Adopt(frames[:i+1]))
	}
	close(done)
	readers.Wait()
	if l.View().Height() != 8 || len(must(l.Transactions())) != 8 {
		t.Fatal("publication or pool changed", l.View().Height())
	}
}

func BenchmarkConcurrentAdmission(b *testing.B) {
	f := setup(b)
	l := must(Open(f.cfg, f.net, f.raw, nil, func() uint64 { return 0 }))
	defer l.Close()
	if r := l.Add(f.transfer(state.Address{17}, "0.00001")); r.Status != validation.PendingFunding {
		b.Fatal(r)
	}
	// A competing payment exercises verification on every iteration.
	tx := f.transfer(state.Address{18}, "0.00002")
	var calls, elapsed [3]atomic.Int64
	var sequence atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			kind := 0
			switch sequence.Add(1) % 8 {
			case 0:
				kind = 2
			case 1, 3, 5:
				kind = 1
			}
			start := time.Now()
			switch kind {
			case 0:
				if r := l.Add(tx); !errors.Is(r.Err, mempool.ErrConflict) {
					b.Error(r)
				}
			case 1:
				if _, err := l.Transactions(); err != nil {
					b.Error(err)
				}
			case 2:
				l.mu.Lock()
				l.mu.Unlock()
			}
			elapsed[kind].Add(time.Since(start).Nanoseconds())
			calls[kind].Add(1)
		}
	})
	b.StopTimer()
	for i, metric := range []string{"ns/add", "ns/read", "ns/ledger-lock"} {
		if n := calls[i].Load(); n > 0 {
			b.ReportMetric(float64(elapsed[i].Load())/float64(n), metric)
		}
	}
}

func TestMovementPages(t *testing.T) {
	f := setup(t)
	main := f.history(t, 4, f.key)
	side := f.history(t, 5, must(identity.GenerateKey()))
	f.now = 5 * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	address := state.Address{99}
	all := must(l.Movements(address))
	if len(all) != 8 {
		t.Fatal("expected two reward movements per block", len(all))
	}
	for i, loc := range all {
		if loc.Height != uint64(i/2+1) || loc.Block != must(l.ActiveHash(loc.Height)) || i%2 == 1 && loc.Offset <= all[i-1].Offset {
			t.Fatal("unexpected height or position", i, loc)
		}
	}
	_, cursor, err := l.MovementsPage(address, nil, 1)
	check(t, err)
	if cursor == nil {
		t.Fatal("missing continuation")
	}
	// Index a competing branch without changing the active tip.
	check(t, l.Adopt(side[:3]))
	page, _, err := l.MovementsPage(address, cursor, 3)
	check(t, err)
	if !slices.Equal(page, all[1:4]) {
		t.Fatal("side branch changed the active page")
	}
	for _, size := range []int{1, 3, disk.MaxMovementsPerPage} {
		var after *disk.MovementCursor
		var got []disk.Location
		for {
			part, next, err := l.MovementsPage(address, after, size)
			check(t, err)
			if len(part) != min(size, len(all)-len(got)) || len(part) == 0 {
				t.Fatal("short, empty or oversized page", size, len(part))
			}
			got = append(got, part...)
			if next == nil {
				break
			}
			after = next
		}
		if !slices.Equal(got, all) {
			t.Fatal("missing, duplicated or reordered movements", size)
		}
	}
	for _, limit := range []int{-1, 0, disk.MaxMovementsPerPage + 1} {
		if _, _, err := l.MovementsPage(address, nil, limit); !errors.Is(err, disk.ErrMovementLimit) {
			t.Fatal("invalid page size accepted", limit, err)
		}
	}
	bad := *cursor
	bad.Offset++
	if _, _, err := l.MovementsPage(address, &bad, 1); !errors.Is(err, disk.ErrInvalidCursor) {
		t.Fatal("invalid offset accepted", err)
	}
	if _, _, err := l.MovementsPage(state.Address{98}, cursor, 1); !errors.Is(err, disk.ErrInvalidCursor) {
		t.Fatal("wrong address accepted", err)
	}
	check(t, l.Adopt(side[3:]))
	if _, _, err := l.MovementsPage(address, cursor, 3); !errors.Is(err, disk.ErrCursorExpired) {
		t.Fatal("cursor survived reorganization", err)
	}
	got, next, err := l.MovementsPage(address, nil, disk.MaxMovementsPerPage)
	check(t, err)
	if next != nil || len(got) != 10 {
		t.Fatal("unexpected reorganized history")
	}
	for _, loc := range got {
		if loc.Block != must(l.ActiveHash(loc.Height)) {
			t.Fatal("detached block returned")
		}
	}
	check(t, l.Close())
	if _, _, err := l.MovementsPage(address, nil, 1); !errors.Is(err, disk.ErrClosed) {
		t.Fatal("closed ledger admitted page", err)
	}
	f.cfg.AddressIndex = false
	l = f.open(t, nil)
	if _, _, err := l.MovementsPage(address, nil, 1); !errors.Is(err, disk.ErrIndex) {
		t.Fatal("disabled address index accepted page", err)
	}
}
