// Package ledger coordinates local validation, durable fork choice and mining.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

// Fetch supplies missing historical bytes, never trusted state. External
// providers must return on their own or arrange cancellation by their owner.
// Close waits for callbacks and frame releases. Do not call Close from them.
type Fetch func(state.Hash) ([]byte, error)

// Publication takes mu before store, queue or pool locks. Network callbacks
// run without any of these locks and must return an owned frame.
// Disk access and callbacks require admission. In-memory snapshots remain
// readable during shutdown. Callbacks must return before Close can finish
// and must not wait for Close themselves.
//
// The queue holds validated blocks until their activation time, and pending
// keeps the parents with queued work in arrival order. The retries and
// sources maps hold the delays after a failed attempt or a failed download.
// The detached list contains blocks of abandoned branches whose transactions
// still have to return to the pool. Active is the published state, and every
// change to it goes through commitWith.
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
	prepared           map[state.Hash]bool
	resolved           resolution
	sequence           uint64
	retries, sources   map[state.Hash]retryState
	elapsed            func() time.Time
	busy               atomic.Int32
	replays, rollbacks atomic.Uint64
	stop, done         chan struct{}
	admission          sync.Mutex
	operations         sync.WaitGroup
	closeOnce          sync.Once
	closeErr           error
	dirty              bool
	prunedRevision     uint64
	deferrals          int
	fetchHistory       func(state.Hash, uint64, bool) ([]byte, func(), error)
	historyResolved    func(state.Hash)
	historyRevision    uint64
	issues             map[string]error
	detached           []detachedBlock
	retrying           atomic.Bool
	restoring          atomic.Bool
	waiting            []disk.LocalCandidate
	waitingRevision    uint64
	reinsertion        ReinsertionStats
	logger, jobLogger  *slog.Logger
}

// OpenWithLogger opens the storage, restores or initializes the state, and
// recovers the work that was unfinished when the node stopped. A nil clock
// selects the system time.
func OpenWithLogger(c config.Config, net protocol.NetworkConfig, raw []byte, fetch Fetch, clock func() uint64, logger *slog.Logger) (*Ledger, error) {
	return OpenWithProgress(context.Background(), c, net, raw, fetch, clock, logger, nil)
}

// OpenWithProgress is OpenWithLogger with cancellation and an optional report
// of the advance. The context only limits the opening. After a cancelled one,
// the next opening finishes the work that is left.
func OpenWithProgress(ctx context.Context, c config.Config, net protocol.NetworkConfig, raw []byte, fetch Fetch, clock func() uint64, logger *slog.Logger, progress disk.Progress) (*Ledger, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	initial, err := genesis.InitializeGenesisState(net, raw)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	db, err := disk.OpenWithProgress(ctx, c, net, logger, progress)
	if err != nil {
		return nil, err
	}
	// Close the database if any of the following steps fails.
	success := false
	defer func() {
		if !success {
			db.Close()
		}
	}()
	active, err := db.Restore()
	// New database: store and activate the genesis block.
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
	// The configuration supplies the genesis body, so repair it without a
	// download.
	if _, err = db.Block(initial.Tip()); errors.Is(err, disk.ErrDamaged) {
		var frame *disk.Frame
		if frame, err = disk.DecodeFrame(raw); err == nil {
			err = db.Repair(frame)
		}
	}
	if err != nil {
		return nil, err
	}
	// The state does not depend on this body. Process requests a valid copy.
	if _, err = db.Block(active.Tip()); err != nil && !errors.Is(err, disk.ErrDamaged) {
		return nil, err
	}
	validator, err := validation.NewWithLogger(c.Validation, logger)
	if err != nil {
		return nil, err
	}
	// The rest of the ledger uses this clock, so that all decisions agree.
	if clock == nil {
		clock = func() uint64 { return uint64(time.Now().Unix()) }
	}
	l := &Ledger{cfg: c, db: db, initial: initial, active: active, validator: validator, queue: validator.NewPendingWithTimeout(clock, c.ReconstructionTimeout), pool: mempool.NewWithLogger(validator, active, c.MempoolMiB*config.MiB, logger), now: clock, pending: map[state.Hash]uint64{}, prepared: map[state.Hash]bool{}, stop: make(chan struct{}), done: make(chan struct{}), dirty: true}
	if logger != nil {
		l.logger = logger.With("component", "ledger")
		l.jobLogger = logger.With("component", "mining")
	}
	// Install the storage hooks that the queue needs.
	l.queue.SetHistoryProtector(db.ProtectHistory)
	l.retries, l.sources = make(map[state.Hash]retryState), make(map[state.Hash]retryState)
	l.elapsed = time.Now
	l.issues = make(map[string]error)
	l.fetch = fetch
	l.waitingRevision, l.waiting = db.LocalCandidatesSince(0)
	var last uint64
	if len(l.waiting) != 0 {
		last = l.waiting[len(l.waiting)-1].Order
	}
	l.queue.SetLocalStore(db.SaveLocal, db.DropLocal, last)
	// Hold a slot for each recovered block that will be eligible before the
	// new one.
	l.queue.SetRecoveryGuard(func(parent, id state.Hash, through uint64, admitted func(state.Hash) bool) bool {
		if db.LocalLimitError() == nil {
			return false
		}
		for _, c := range db.LocalCandidates() {
			if c.Parent == parent && c.ID != id && c.Activation <= through && !admitted(c.ID) {
				return true
			}
		}
		return false
	})
	// Finish the activations and local blocks that were pending.
	if n := len(db.Pending()); n != 0 || len(l.waiting) != 0 {
		l.log().Info("[ledger] Recovering unfinished blocks", "pending_activations", n, "local_candidates", len(l.waiting))
		db.Report(disk.StageRecovering, 0, uint64(n+len(l.waiting)))
	}
	if len(l.waiting) == 0 {
		missing, err := l.recoverPending()
		l.report("recovery", errors.Join(err, l.recoverHistory(missing)))
	} else {
		l.report("recovery", l.Process())
	}
	// Do not continue on top of an uncertain write.
	if err = db.PersistenceError(); err != nil {
		return nil, err
	}
	// The intents that a cancelled recovery leaves are still stored.
	if err = db.Interrupted(); err != nil {
		return nil, err
	}
	db.Opened()
	success = true
	l.log().Info("[ledger] Ledger ready", "height", l.View().Height(), "tip", hashValue(l.View().Tip()), "earliest", db.Earliest(), "duration", time.Since(start).Round(time.Millisecond))
	go l.background()
	return l, nil
}

// Pause between maintenance steps, and deferrals before taking a turn.
const (
	pruneDelay     = 25 * time.Millisecond
	pruneDeferrals = 3
)

// background runs the maintenance until the ledger closes. The interval is
// short only while there is work left.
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

// Each call releases both locks before scheduling the next unit. After
// repeated deferrals, queue one writer even under continuous foreground use.
func (l *Ledger) maintain() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	defer l.stopOnPersistenceError()
	select {
	case <-l.stop:
		return false
	default:
	}
	// Nothing has changed since the last complete pass.
	if !l.dirty && l.db.PruneRevision() == l.prunedRevision {
		if err := l.db.CheckPressure(); err != nil {
			l.logIssue("prune", err)
			l.issues["prune"] = err
			l.dirty = true
			return false
		}
		if l.db.PruneRevision() == l.prunedRevision {
			return false
		}
	}
	revision := l.db.PruneRevision()
	l.dirty = true
	// After several deferrals, wait for the lock instead of giving up.
	reserved := l.deferrals >= pruneDeferrals
	if !reserved && l.busy.Load() != 0 {
		l.deferrals++
		return true
	}
	more, err := l.db.PruneStep(reserved)
	if errors.Is(err, disk.ErrBusy) {
		l.deferrals++
		return true
	}
	l.deferrals = 0
	l.logIssue("prune", err)
	if err != nil {
		l.issues["prune"] = err
		return false
	}
	delete(l.issues, "prune")
	l.dirty = more
	if !more {
		l.prunedRevision = revision
	}
	return more
}

// MaintenanceError joins the background errors that are still active.
func (l *Ledger) MaintenanceError() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var result error
	if l.db != nil {
		result = l.db.PersistenceError()
		if err := l.db.LocalLimitError(); err != nil {
			result = errors.Join(result, fmt.Errorf("local recovery: %w", err))
		}
	}
	for op, e := range l.issues {
		result = errors.Join(result, fmt.Errorf("%s: %w", op, e))
	}
	return result
}

// report records or clears the last error of a background operation.
func (l *Ledger) report(op string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logIssue(op, err)
	if err == nil {
		delete(l.issues, op)
	} else {
		l.issues[op] = err
	}
}

// Only outer operations enter the gate. Internal calls keep their caller's
// admission through publication and cleanup, even after stop is closed.
func (l *Ledger) begin() bool {
	if l.stopOnPersistenceError() {
		return false
	}
	l.admission.Lock()
	defer l.admission.Unlock()
	select {
	case <-l.stop:
		return false
	default:
		l.operations.Add(1)
		l.busy.Add(1)
		return true
	}
}

// end closes an operation accepted by begin.
func (l *Ledger) end() {
	l.stopOnPersistenceError()
	l.busy.Add(-1)
	l.operations.Done()
}

// Any uncertain durable write, not only an activation, ends admission.
func (l *Ledger) stopOnPersistenceError() bool {
	if l.db == nil || l.db.PersistenceError() == nil {
		return false
	}
	l.BeginClose()
	return true
}

// Stopping closes when admission ends. Providers can use it to cancel I/O.
func (l *Ledger) Stopping() <-chan struct{} { return l.stop }

// BeginClose stops admission and maintenance without waiting. The owner
// must still call Close after cancelling its own network operations.
func (l *Ledger) BeginClose() {
	l.admission.Lock()
	defer l.admission.Unlock()
	select {
	case <-l.stop:
	default:
		close(l.stop)
		l.log().Debug("[ledger] New operations rejected; stopping")
	}
}

// Close waits outside all worker locks and shares the storage result.
func (l *Ledger) Close() error {
	l.BeginClose()
	l.closeOnce.Do(func() {
		start := time.Now()
		<-l.done
		l.operations.Wait()
		l.closeErr = l.db.Close()
		if l.closeErr != nil {
			l.log().Error("[ledger] Close storage failed", "cause", Cause(l.closeErr))
		}
		l.log().Info("[ledger] Ledger closed", "height", l.View().Height(), "replayed_blocks", l.replays.Load(), "undone_blocks", l.rollbacks.Load(), "duration", time.Since(start).Round(time.Millisecond))
	})
	return l.closeErr
}

// ReconstructionTimeout returns how long a compact block reservation lasts.
func (l *Ledger) ReconstructionTimeout() time.Duration { return l.queue.ReconstructionTimeout() }

// View returns the active state. It can be used after later changes.
func (l *Ledger) View() *state.View { l.mu.RLock(); defer l.mu.RUnlock(); return l.active }

// Block returns the frame of a stored block.
func (l *Ledger) Block(id state.Hash) ([]byte, error) {
	if !l.begin() {
		return nil, disk.ErrClosed
	}
	defer l.end()
	return l.db.Block(id)
}

// Record returns the stored entry of a block, even if its body was pruned.
func (l *Ledger) Record(id state.Hash) (disk.Record, error) {
	if !l.begin() {
		return disk.Record{}, disk.ErrClosed
	}
	defer l.end()
	return l.db.Record(id)
}

// ActiveHash returns the hash of the active block at height.
func (l *Ledger) ActiveHash(height uint64) (state.Hash, error) {
	if !l.begin() {
		return state.Hash{}, disk.ErrClosed
	}
	defer l.end()
	return l.db.ActiveHash(height)
}

// MovementsPage returns retained active movements in ascending height and
// offset order. Use nil initially and restart on disk.ErrCursorExpired.
func (l *Ledger) MovementsPage(a state.Address, after *disk.MovementCursor, limit int) ([]disk.Location, *disk.MovementCursor, error) {
	return l.MovementsPageFrom(a, 0, after, limit)
}

// MovementsPageFrom is MovementsPage without the movements below a height.
func (l *Ledger) MovementsPageFrom(a state.Address, height uint64, after *disk.MovementCursor, limit int) ([]disk.Location, *disk.MovementCursor, error) {
	if !l.begin() {
		return nil, nil, disk.ErrClosed
	}
	defer l.end()
	return l.db.MovementsPageFrom(a, height, after, limit)
}

// Earliest returns the first height whose block bodies are available from there
// to the tip. It is zero if the history is complete.
func (l *Ledger) Earliest() uint64 { return l.db.Earliest() }

// Transaction returns a confirmed transaction by its identifier.
func (l *Ledger) Transaction(id state.ID) (transaction.Transaction, error) {
	if !l.begin() {
		return nil, disk.ErrClosed
	}
	defer l.end()
	return l.db.Transaction(id)
}

// Add validates a transaction and admits it to the local pool.
func (l *Ledger) Add(tx transaction.Transaction) validation.Result {
	if !l.begin() {
		return validation.Result{Err: disk.ErrClosed}
	}
	defer l.end()
	// Only the final pool mutation must be serialized with publication.
	return l.pool.AddWithLock(tx, l.now(), l.mu.RLocker())
}

// Publication can replace the tip between reading the view and the pool.
const poolAttempts = 8

// withPool runs fn without holding mu, so slow readers never delay publication.
func (l *Ledger) withPool(fn func(*state.View) error) error {
	var err error
	for range poolAttempts {
		if err = fn(l.View()); !errors.Is(err, state.ErrParent) {
			break
		}
	}
	return err
}

// Transactions returns the content of the pool in priority order.
func (l *Ledger) Transactions() ([]transaction.Transaction, error) {
	if !l.begin() {
		return nil, disk.ErrClosed
	}
	defer l.end()
	var items []transaction.Transaction
	err := l.withPool(func(v *state.View) (err error) {
		items, _, err = l.pool.Snapshot(v.Tip())
		return err
	})
	return items, err
}

// Build creates a mining job on top of the active tip.
func (l *Ledger) Build(pk identity.PublicKey, reward identity.Address, stakes []*transaction.StakeDeposit) (*mining.Job, error) {
	if !l.begin() {
		return nil, disk.ErrClosed
	}
	defer l.end()
	var job *mining.Job
	err := l.withPool(func(v *state.View) (err error) {
		job, err = mining.BuildWithLogger(v, l.pool, pk, reward, stakes, l.now(), l.jobLogger)
		return err
	})
	if err != nil {
		return nil, err
	}
	job.Ready(l.now())
	return job, nil
}

// Refresh reports whether the job must be replaced by a new one.
func (l *Ledger) Refresh(j *mining.Job) bool {
	if !l.begin() {
		return true
	}
	defer l.end()
	l.mu.RLock()
	defer l.mu.RUnlock()
	return j == nil || j.Refresh(l.active, l.pool, l.now(), l.cfg.MiningRefresh)
}

// ErrStaleMiningJob reports a job that expired or was built on another tip.
var ErrStaleMiningJob = errors.New("stale mining job")

// CompleteFresh seals the block, submits it as local work and returns its
// frame. It uses the ledger clock and the active parent to reject expired or
// superseded requests before sealing. Submission still checks the parent. A
// newer mempool does not invalidate a solution.
func (l *Ledger) CompleteFresh(job *mining.Job, nonce mining.Nonce, signer block.Signer) ([]byte, validation.Result) {
	if !l.begin() {
		return nil, validation.Result{Err: disk.ErrClosed}
	}
	defer l.end()
	if job == nil {
		return nil, validation.Result{Err: block.ErrFormat}
	}
	l.mu.RLock()
	parent, now := l.active, l.now()
	stale := job.Expired(parent, now)
	l.mu.RUnlock()
	if stale {
		return nil, validation.Result{Err: ErrStaleMiningJob}
	}
	raw, err := job.Seal(nonce, parent, signer, now)
	if err != nil {
		return nil, validation.Result{Err: err}
	}
	r := l.submit(raw, parent)
	if r.Status != validation.PendingActivation && r.Status != validation.Valid {
		return nil, r
	}
	return raw, r
}
