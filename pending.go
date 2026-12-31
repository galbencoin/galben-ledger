package ledger

import (
	"bytes"
	"errors"
	"sort"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
)

// Cancel releases the reservation of a block that could not be reconstructed.
func (l *Ledger) Cancel(h block.Header, id state.Hash) { l.queue.Cancel(h, id) }

// Submit queues a candidate. Process is also called by the host on clock
// boundaries to retry future frames and release eligible siblings.
func (l *Ledger) Submit(raw []byte) validation.Result {
	if !l.begin() {
		return validation.Result{Err: disk.ErrClosed}
	}
	defer l.end()
	return l.submit(raw, nil)
}

// Validation against immutable parents can proceed concurrently. Serialize
// only the handoff to fork choice and the durable commit.
func (l *Ledger) submit(raw []byte, expected *state.View) (result validation.Result) {
	start := time.Now()
	defer func() { l.logSubmission(raw, expected != nil, result, time.Since(start)) }()
	// Local jobs must keep their exact parent. SaveLocal checks it again with
	// the durable tip, so validation needs no lock and leaves no stale record.
	var parent *state.View
	var r validation.Result
	if expected != nil {
		if expected != l.View() {
			return validation.Result{Err: state.ErrParent}
		}
		parent, r = expected, l.queue.SubmitLocal(expected, raw)
		if r.Status != validation.Valid && r.Status != validation.PendingActivation && r.Status != validation.PendingValidation {
			return r
		}
	} else {
		parent, r = l.enqueue(raw)
	}
	if parent == nil && r.Status != validation.MissingContext {
		return r
	}

	// The parent is not available. Keep the frame until it arrives.
	if parent == nil {
		if errors.Is(r.Err, state.ErrContext) || errors.Is(r.Err, ErrDeferred) {
			deferred := l.queue.DeferContext(l.initial.Config(), raw)
			if deferred.Status != validation.MissingContext {
				return deferred
			}
			var h block.Header
			if err := h.UnmarshalBinary(raw[block.HashSize : block.HashSize+block.HeaderSize]); err != nil {
				return validation.Result{Err: err}
			}
			l.schedule(h.PreviousBlockHash)
		}
		return r
	}
	if !l.queue.HasParent(parent.Tip()) {
		return r
	}
	l.schedule(parent.Tip())
	// The block can activate now, so do not wait for the next Process.
	if r.Status == validation.Valid {
		// An earlier durable sibling may have lost its queue acknowledgement.
		// Reconcile before the immediate path selects an eligible candidate.
		if err := l.restoreLocals(true); err != nil {
			l.report("recovery", err)
		}
		if err := l.process(parent.Tip()); err != nil {
			if !l.accepted(state.Hash(raw[:block.HashSize]), err) {
				return validation.Result{Status: validation.MissingContext, Err: err}
			}
			l.report("recovery", err)
		}
	}
	return r
}

// blockError names the queued block that failed. A zero ID means a sibling
// that could not leave the future list.
type blockError struct {
	id state.Hash
	error
}

func (e *blockError) Unwrap() error { return e.error }

// accepted reports whether a family error leaves the submitted block valid.
// A stored block has a durable intent. A failed sibling leaves it queued.
func (l *Ledger) accepted(id state.Hash, err error) bool {
	if errors.Is(err, disk.ErrUncertain) || errors.Is(err, disk.ErrClosed) {
		return false
	}
	if rec, e := l.db.Record(id); e == nil && rec.Body.Length != 0 {
		return true
	}
	var failed *blockError
	return errors.As(err, &failed) && failed.id != id
}

// enqueue finds or rebuilds the parent and submits the frame to the queue. It
// returns the parent only if the block was accepted.
func (l *Ledger) enqueue(raw []byte) (*state.View, validation.Result) {
	base := l.View()
	if len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize {
		return nil, validation.Result{Err: block.ErrFormat}
	}
	var h block.Header
	if err := h.UnmarshalBinary(raw[block.HashSize : block.HashSize+block.HeaderSize]); err != nil {
		return nil, validation.Result{Err: err}
	}
	id := state.Hash(raw[:block.HashSize])
	// The block is already active.
	if rec, e := l.db.Record(id); e == nil && rec.Body.Length != 0 {
		active, err := l.db.ActiveHash(rec.Header.Height)
		if err == nil && active == id {
			return nil, validation.Result{Status: validation.Duplicate}
		}
	}
	parent, _, err := l.parentView(base, h.PreviousBlockHash, false)
	if err != nil {
		return nil, validation.Result{Status: validation.MissingContext, Err: err}
	}
	// A reduced durable budget can leave eligible local siblings outside
	// the queue. Recover them before spending a scarce admission slot.
	if l.db.LocalLimitError() != nil {
		if err := l.restoreLocals(true); err != nil {
			l.report("recovery", err)
		}
	}
	r := l.queue.Submit(parent, raw)
	if r.Status == validation.PendingActivation || r.Status == validation.PendingValidation || r.Status == validation.Valid {
		return parent, r
	}
	if r.Status == validation.Invalid && r.Err != nil {
		r.Err = l.invalidFrame(raw, r.Err)
	}
	return nil, r
}

// invalidFrame identifies a frame that failed on top of a validated parent.
func (l *Ledger) invalidFrame(raw []byte, err error) error {
	cfg := l.initial.Config()
	frame, e := disk.DecodeFrameWithRules(raw, block.RulesFor(cfg))
	if e != nil {
		return &InvalidBlockError{ID: state.Hash(raw[:block.HashSize]), Err: err}
	}
	return invalidBlock(frame, cfg, err)
}

// retryState holds the delay after a failure. It doubles from one second to
// one minute.
type retryState struct {
	next  time.Time
	delay time.Duration
	err   error
}

// after returns the state that follows one more failure.
func (r retryState) after(now time.Time, err error) retryState {
	delay := min(time.Minute, max(time.Second, 2*r.delay))
	return retryState{now.Add(delay), delay, err}
}

// awaiting returns the last failure while a missing body waits for its next
// request. The delay is shared by every block that depends on that body.
func (l *Ledger) awaiting(id state.Hash) (uint64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if retry := l.sources[id]; l.elapsed().Before(retry.next) {
		return l.historyRevision, retry.err
	}
	return l.historyRevision, nil
}

// postpone delays the next request for the body named by a failed one. A
// source that arrived during the request invalidates the failure.
func (l *Ledger) postpone(revision uint64, err error) {
	var missing *DependencyError
	if !errors.Is(err, ErrHistoryPending) || !errors.As(err, &missing) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if revision == l.historyRevision {
		l.sources[missing.ID] = l.sources[missing.ID].after(l.elapsed(), err)
	}
}

// WakeHistory invalidates only history backoff, including any failed
// request still in flight when the new source became available.
func (l *Ledger) WakeHistory() {
	if !l.begin() {
		return
	}
	defer l.end()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.wakeHistory()
}

// wakeHistory runs with mu held.
func (l *Ledger) wakeHistory() {
	l.historyRevision++
	for id, retry := range l.retries {
		if errors.Is(retry.err, ErrHistoryPending) {
			delete(l.retries, id)
		}
	}
	clear(l.sources)
}

// Wake a waiting family as soon as its parent is durably available.
func (l *Ledger) wakeParent(id state.Hash) {
	l.mu.Lock()
	delete(l.retries, id)
	l.mu.Unlock()
}

// Restore eligible siblings in priority order when capacity is reduced.
// Keep only metadata for entries blocked by time, history or queue pressure.
func (l *Ledger) restoreLocals(changedOnly bool) error {
	if !l.restoring.CompareAndSwap(false, true) {
		return nil
	}
	defer l.restoring.Store(false)
	// A synced local record can exist even when queue admission returned an
	// error. The store revision also changes on the atomic L-to-J handoff.
	// Retain retries when unchanged; replace metadata only on a new revision.
	if revision, candidates := l.db.LocalCandidatesSince(l.waitingRevision); revision != l.waitingRevision {
		l.waitingRevision, l.waiting = revision, candidates
	} else if changedOnly {
		// Eligibility can change without a storage revision.
		now := l.now()
		due := false
		for _, c := range l.waiting {
			if c.Activation <= now {
				due = true
				break
			}
		}
		if !due {
			return nil
		}
	}
	var result error
	over := l.db.LocalLimitError() != nil
	now := l.now()
	if over {
		// A reduced budget may not fit all siblings. Select eligible
		// families in arrival order, then use the queue's work/arrival
		// priority within each family before reading any bodies.
		first := make(map[state.Hash]uint64)
		for _, c := range l.waiting {
			if c.Activation <= now && (first[c.Parent] == 0 || c.Order < first[c.Parent]) {
				first[c.Parent] = c.Order
			}
		}
		for _, c := range l.waiting {
			if first[c.Parent] == 0 {
				first[c.Parent] = c.Order
			}
		}
		sort.SliceStable(l.waiting, func(i, j int) bool {
			a, b := l.waiting[i], l.waiting[j]
			if a.Parent != b.Parent {
				return first[a.Parent] < first[b.Parent]
			}
			if cmp := bytes.Compare(a.Work[:], b.Work[:]); cmp != 0 {
				return cmp > 0
			}
			return a.Order < b.Order
		})
	}
	retry := l.waiting[:0]
	for i, c := range l.waiting {
		// Do not let an ineligible frame occupy the only recovery slot.
		if over && c.Activation > now {
			retry = append(retry, c)
			continue
		}
		if l.queue.ReconcileLocal(c.ID, c.Order) {
			l.schedule(c.Parent)
			continue
		}
		if !l.queue.CanRestoreLocal(c.ID, c.Size()) {
			if over {
				retry = append(retry, l.waiting[i:]...)
				break
			}
			retry = append(retry, c)
			continue
		}
		done, err := l.restoreLocal(c)
		if !done {
			retry = append(retry, c)
		}
		result = errors.Join(result, err)
	}
	if done := len(l.waiting) - len(retry); done != 0 {
		l.log().Debug("[ledger] Local blocks restored", "blocks", done, "waiting", len(retry))
	}
	if len(retry) == 0 {
		retry = nil
	} else if over {
		sort.Slice(retry, func(i, j int) bool { return retry[i].Order < retry[j].Order })
	}
	l.waiting = retry
	return result
}

// restoreLocal returns one stored block to the queue. The result reports
// whether the record needs no further attempts.
func (l *Ledger) restoreLocal(c disk.LocalCandidate) (bool, error) {
	raw, err := l.db.LocalFrame(c.ID)
	if errors.Is(err, disk.ErrMissing) {
		// Another path already handed this block to durable fork choice.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	parent, _, err := l.parentView(l.View(), c.Parent, false)
	if err != nil {
		return false, err
	}
	r := l.queue.RestoreLocal(parent, raw, c.Order)
	switch r.Status {
	case validation.Valid, validation.PendingActivation:
		l.schedule(c.Parent)
		return true, nil
	case validation.PendingValidation, validation.ResourceLimit:
		return false, nil
	case validation.Duplicate:
		if l.queue.ReconcileLocal(c.ID, c.Order) {
			l.schedule(c.Parent)
			return true, nil
		}
		return false, nil
	case validation.Invalid:
		err = l.db.DropLocal(c.ID)
		return err == nil, errors.Join(r.Err, err)
	default:
		return false, r.Err
	}
}

// Process advances everything that depends on time: expired reservations,
// activations, retries, missing history and detached transactions. The host
// calls it periodically.
func (l *Ledger) Process() error {
	if !l.begin() {
		return disk.ErrClosed
	}
	defer l.end()
	l.mu.RLock()
	l.queue.Sweep()
	l.mu.RUnlock()
	l.mu.Lock()
	// Forget the sources that nobody has requested for a while.
	for id, retry := range l.sources {
		if l.elapsed().Sub(retry.next) > time.Minute {
			delete(l.sources, id)
		}
	}
	l.mu.Unlock()
	missing, recovery := l.recoverPending()
	recovery = errors.Join(recovery, l.restoreLocals(false))
	l.mu.RLock()
	ids := l.order()
	base := l.active
	l.mu.RUnlock()
	// A slow source must not delay families that only need local data.
	gaps := make(map[state.Hash]state.Hash)
	for _, id := range ids {
		if l.waitingTime(id) {
			continue
		}
		if gap, ok := l.missing(base, id); ok {
			gaps[id] = gap
		}
	}
	// Process first the families that do not need to wait for a download.
	sort.SliceStable(ids, func(i, j int) bool {
		_, first := gaps[ids[i]]
		_, second := gaps[ids[j]]
		return !first && second
	})
	var err error
	for _, id := range ids {
		// Drop the families that have no work left.
		l.mu.Lock()
		if l.queue.Retire(id) {
			l.forget(id)
			delete(l.retries, id)
			l.mu.Unlock()
			continue
		}
		// A live reservation keeps the family open after its last frame
		// expires. Wait for a frame before requesting more history.
		if !l.queue.HasParent(id) {
			delete(l.retries, id)
			l.mu.Unlock()
			continue
		}
		retry := l.retries[id]
		revision := l.historyRevision
		l.mu.Unlock()
		if l.waitingTime(id) {
			continue
		}
		if l.elapsed().Before(retry.next) {
			err = errors.Join(err, retry.err)
			continue
		}
		if _, e := l.awaiting(gaps[id]); e != nil {
			err = errors.Join(err, e)
			continue
		}
		if e := l.process(id); e != nil {
			l.postpone(revision, e)
			if errors.Is(e, state.ErrContext) && !errors.Is(e, ErrDeferred) {
				l.mu.Lock()
				stale := revision != l.historyRevision && errors.Is(e, ErrHistoryPending)
				if !stale && l.pending[id] != 0 && l.active.Tip() != id {
					l.retries[id] = retry.after(l.elapsed(), e)
				}
				l.mu.Unlock()
			}
			err = errors.Join(err, e)
		}
	}
	recovery = errors.Join(recovery, l.recoverHistory(missing))
	l.report("recovery", recovery)
	// Retry owned frames before a missing detached block can delay the cycle.
	l.mu.RLock()
	l.pool.RetryReinsertions(l.now())
	l.mu.RUnlock()
	l.retryDetached(true)
	l.repairDamaged()
	return errors.Join(recovery, err)
}

// process activates the eligible blocks of one parent. Each block is stored
// with its intent before it becomes visible.
func (l *Ledger) process(id state.Hash) error {
	base := l.View()
	parent, fork, err := l.parentView(base, id, true)
	if err != nil {
		return err
	}
	// The parent has been rebuilt, so waitingTime can skip this work next
	// time.
	l.mu.Lock()
	if l.pending[id] != 0 {
		l.prepared[id] = true
	}
	l.mu.Unlock()
	// Check again the frames that were ahead of the clock.
	var promotion error
	for _, retry := range l.queue.RetryFuture(parent) {
		if retry.Status == validation.ResourceLimit || retry.Status == validation.MissingContext {
			promotion = retry.Err
		}
	}
	for {
		r, raw, ok := l.queue.Take(parent)
		if !ok {
			// An empty queue also returns a zero Result. Only a definitive
			// rejection with an error has removed a sibling from the queue.
			if r.Status == validation.Invalid && r.Err != nil {
				continue
			}
			if r.Err != nil {
				return r.Err
			}
			break
		}
		var b block.Block
		if err = b.UnmarshalWithRules(raw, block.RulesFor(parent.Config())); err != nil {
			hash := state.Hash(raw[:block.HashSize])
			if e := l.db.DropLocal(hash); e != nil {
				l.queue.Release(hash)
				return &blockError{hash, errors.Join(err, e)}
			}
			l.queue.Discard(hash)
			return &blockError{hash, err}
		}
		// Save first. If the process stops here, the intent completes the
		// activation.
		if err = l.db.Save(&b, parent, r.View()); err != nil {
			l.queue.Release(b.Hash)
			return &blockError{b.Hash, err}
		}
		// The stored intent protects the history from now on.
		l.queue.Saved(b.Hash)
		l.mu.Lock()
		l.dirty = true
		delete(l.retries, b.Hash)
		l.mu.Unlock()
		if err = l.publish(base, r.View(), fork); err != nil {
			l.queue.Release(b.Hash)
			return &blockError{b.Hash, err}
		}
		// Confirm removes the block from the queue only after it has been
		// published.
		l.queue.Confirm(b.Hash)
		if l.View() == r.View() {
			base = r.View()
			fork = parent.Height()
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.retries, id)
	if l.queue.Retire(id) {
		l.forget(id)
	}
	if promotion != nil {
		return &blockError{error: promotion}
	}
	return nil
}

// waitingTime reports whether a family only waits for the clock. Its parent
// was rebuilt once, which also restored the bodies that its branch needs. The
// cost grows with the length of the chain, so do not repeat it on every cycle.
func (l *Ledger) waitingTime(id state.Hash) bool {
	l.mu.RLock()
	prepared := l.prepared[id]
	l.mu.RUnlock()
	return prepared && !l.queue.Due(id)
}

// forget runs with mu held, after the queue has retired the family.
func (l *Ledger) forget(id state.Hash) {
	delete(l.pending, id)
	delete(l.prepared, id)
	if len(l.pending) == 0 {
		l.resolved = resolution{}
	}
}

// order returns the parents with queued work in arrival order. The caller
// holds mu.
func (l *Ledger) order() []state.Hash {
	ids := make([]state.Hash, 0, len(l.pending))
	for id := range l.pending {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return l.pending[ids[i]] < l.pending[ids[j]] })
	return ids
}

// schedule registers a parent so that Process visits it.
func (l *Ledger) schedule(id state.Hash) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending[id] == 0 && l.queue.HasParent(id) {
		l.sequence++
		l.pending[id] = l.sequence
	}
}
