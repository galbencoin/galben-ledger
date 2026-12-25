// Package ledger coordinates local validation, durable fork choice and mining.
package ledger

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/mining"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// Fetch supplies missing historical bytes, never trusted state.
type Fetch func(state.Hash) ([]byte, error)

// Publication takes mu before store, queue or pool locks. Network callbacks
// run without any of these locks and must return an owned frame.
type Ledger struct {
	mu                 sync.RWMutex
	cfg                config.Config
	db                 *disk.Store
	initial, active    *state.View
	validator          *validation.Validator
	queue              *validation.Pending
	pool               *mempool.Pool
	fetch              Fetch
	now                func() uint64
	pending            map[state.Hash]uint64
	sequence           uint64
	retries            map[state.Hash]retryState
	elapsed            func() time.Time
	busy               atomic.Int32
	replays, rollbacks atomic.Uint64
	stop, done         chan struct{}
	closed, dirty      bool
	pruneSince         time.Time
	prunedRevision     uint64
	interruptions      uint64
	deferrals          int
	fetchFrame         func(state.Hash) ([]byte, func(), error)
	issues             map[string]error
	detached           []detachedBlock
	retrying           atomic.Bool
	reinsertion        ReinsertionStats
}

func Open(c config.Config, net protocol.NetworkConfig, raw []byte, fetch Fetch, clock func() uint64) (*Ledger, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	initial, err := genesis.InitializeGenesisState(net, raw)
	if err != nil {
		return nil, err
	}
	db, err := disk.Open(c, net)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			db.Close()
		}
	}()
	active, err := db.Restore()
	if errors.Is(err, disk.ErrMissing) {
		var g block.Block
		if err = g.UnmarshalBinary(raw); err != nil {
			return nil, err
		}
		if err = db.Save(&g, nil, initial); err != nil {
			return nil, err
		}
		if err = db.Activate(state.Hash{}, initial); err != nil {
			return nil, err
		}
		active = initial
	} else if err != nil {
		return nil, err
	}
	if _, err = db.Block(initial.Tip()); err != nil {
		return nil, err
	}
	if _, err = db.Block(active.Tip()); err != nil {
		return nil, err
	}
	validator, err := validation.New(c.Validation)
	if err != nil {
		return nil, err
	}
	if clock == nil {
		clock = func() uint64 { return uint64(time.Now().Unix()) }
	}
	l := &Ledger{cfg: c, db: db, initial: initial, active: active, validator: validator, queue: validator.NewPending(clock), pool: mempool.New(validator, active, c.MempoolMiB*config.MiB), now: clock, pending: map[state.Hash]uint64{}, stop: make(chan struct{}), done: make(chan struct{}), dirty: true}
	l.queue.SetHistoryProtector(db.ProtectHistory)
	l.retries = make(map[state.Hash]retryState)
	l.elapsed = time.Now
	l.issues = make(map[string]error)
	l.fetch = fetch
	l.report("recovery", l.recoverPending())
	success = true
	go l.background()
	return l, nil
}

const (
	pruneDelay     = 25 * time.Millisecond
	pruneDeferrals = 3
)

func (l *Ledger) background() {
	defer close(l.done)
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-timer.C:
			delay := time.Second
			if l.maintain() {
				delay = pruneDelay
			}
			timer.Reset(delay)
		}
	}
}

type PruneStats struct {
	disk.PruneStats
	PendingAge    time.Duration
	Interruptions uint64
}

func (l *Ledger) PruneStats() PruneStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	stats := PruneStats{PruneStats: l.db.PruneStats(), Interruptions: l.interruptions}
	if !l.pruneSince.IsZero() {
		stats.PendingAge = time.Since(l.pruneSince)
	}
	return stats
}

// Each call releases both locks before scheduling the next unit. After
// repeated deferrals, queue one writer even under continuous foreground use.
func (l *Ledger) maintain() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	if !l.dirty && l.db.PruneRevision() == l.prunedRevision {
		if err := l.db.CheckPressure(); err != nil {
			l.issues["prune"] = err
			l.dirty = true
			return false
		}
		if l.db.PruneRevision() == l.prunedRevision {
			return false
		}
	}
	revision := l.db.PruneRevision()
	if l.pruneSince.IsZero() {
		l.pruneSince = time.Now()
	}
	l.dirty = true
	reserved := l.deferrals >= pruneDeferrals
	if !reserved && l.busy.Load() != 0 {
		l.deferrals++
		l.interruptions++
		return true
	}
	more, err := l.db.PruneStep(reserved)
	if errors.Is(err, disk.ErrBusy) {
		l.deferrals++
		l.interruptions++
		return true
	}
	l.deferrals = 0
	if err != nil {
		l.issues["prune"] = err
		return false
	}
	delete(l.issues, "prune")
	l.dirty = more
	if !more {
		l.prunedRevision = revision
		if l.db.PruneStats().Blocked == "" {
			l.pruneSince = time.Time{}
		}
	}
	return more
}

func (l *Ledger) MaintenanceError() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var result error
	for op, e := range l.issues {
		result = errors.Join(result, fmt.Errorf("%s: %w", op, e))
	}
	return result
}

func (l *Ledger) report(op string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil {
		delete(l.issues, op)
	} else {
		l.issues[op] = err
	}
}

func (l *Ledger) Close() error {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		<-l.done
		return nil
	}
	l.closed = true
	close(l.stop)
	err := l.db.Close()
	l.mu.Unlock()
	<-l.done
	return err
}

func (l *Ledger) View() *state.View { l.mu.RLock(); defer l.mu.RUnlock(); return l.active }
func (l *Ledger) Block(id state.Hash) ([]byte, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	return l.db.Block(id)
}

func (l *Ledger) Record(id state.Hash) (disk.Record, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	return l.db.Record(id)
}

func (l *Ledger) ActiveHash(height uint64) (state.Hash, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	return l.db.ActiveHash(height)
}

func (l *Ledger) Movements(a state.Address) ([]disk.Location, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	return l.db.Movements(a)
}

func (l *Ledger) Transaction(id state.ID) (transaction.Transaction, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	return l.db.Transaction(id)
}

func (l *Ledger) Add(tx transaction.Transaction) validation.Result {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return validation.Result{Err: disk.ErrClosed}
	}
	return l.pool.Add(tx, l.now())
}

func (l *Ledger) Transactions() ([]transaction.Transaction, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, disk.ErrClosed
	}
	items, _, err := l.pool.Snapshot(l.active.Tip())
	return items, err
}

func (l *Ledger) Build(pk identity.PublicKey, reward identity.Address, stakes []*transaction.StakeDeposit) (*mining.Job, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, disk.ErrClosed
	}
	return mining.Build(l.active, l.pool, pk, reward, stakes, l.now())
}

func (l *Ledger) Refresh(j *mining.Job) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.closed || j == nil || j.Refresh(l.active, l.pool, l.now(), l.cfg.MiningRefresh)
}

func (l *Ledger) Complete(job *mining.Job, nonce mining.Nonce, signer block.Signer) ([]byte, validation.Result) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	if job == nil {
		return nil, validation.Result{Err: block.ErrFormat}
	}
	l.mu.RLock()
	parent, closed := l.active, l.closed
	l.mu.RUnlock()
	if closed {
		return nil, validation.Result{Err: disk.ErrClosed}
	}
	raw, err := job.Seal(nonce, parent, signer, l.now())
	if err != nil {
		return nil, validation.Result{Err: err}
	}
	r := l.submit(raw, parent)
	if r.Status != validation.PendingActivation && r.Status != validation.Valid {
		return nil, r
	}
	return raw, r
}

func (l *Ledger) StorageUsage() (disk.Usage, error) { return l.db.Usage() }
