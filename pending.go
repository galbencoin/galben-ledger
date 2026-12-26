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

func (l *Ledger) Reserve(h block.Header, id state.Hash) bool {
	if !l.begin() {
		return false
	}
	defer l.end()
	return l.queue.Reserve(h, id)
}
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
func (l *Ledger) submit(raw []byte, expected *state.View) validation.Result {
	// Local jobs must retain their exact parent through queue insertion.
	var parent *state.View
	var r validation.Result
	if expected != nil {
		l.mu.RLock()
		if expected != l.active {
			l.mu.RUnlock()
			return validation.Result{Err: state.ErrParent}
		}
		parent, r = expected, l.queue.SubmitLocal(expected, raw)
		l.mu.RUnlock()
		if r.Status != validation.Valid && r.Status != validation.PendingActivation && r.Status != validation.PendingValidation {
			return r
		}
	} else {
		parent, r = l.enqueue(raw)
	}
	if parent == nil && r.Status != validation.MissingContext {
		return r
	}

	if parent == nil {
		if errors.Is(r.Err, state.ErrContext) || errors.Is(r.Err, ErrDeferred) {
			deferred := l.queue.DeferContext(raw)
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
	if r.Status == validation.Valid {
		// An earlier durable sibling may have lost its queue acknowledgement.
		// Reconcile before the immediate path selects an eligible candidate.
		if err := l.restoreLocals(true); err != nil {
			l.report("recovery", err)
		}
		if err := l.process(parent.Tip()); err != nil {
			return validation.Result{Status: validation.MissingContext, Err: err}
		}
	}
	return r
}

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
	if rec, e := l.db.Record(id); e == nil && rec.Body.Length != 0 {
		active, err := l.db.ActiveHash(rec.Header.Height)
		if err == nil && active == id {
			return nil, validation.Result{Status: validation.Duplicate}
		}
	}
	parent, _, err := l.resolve(base, h.PreviousBlockHash, false)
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
	return nil, r
}

type retryState struct {
	next  time.Time
	delay time.Duration
	err   error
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
	l.historyRevision++
	for id, retry := range l.retries {
		if errors.Is(retry.err, ErrHistoryPending) {
			delete(l.retries, id)
		}
	}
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
	if len(retry) == 0 {
		retry = nil
	} else if over {
		sort.Slice(retry, func(i, j int) bool { return retry[i].Order < retry[j].Order })
	}
	l.waiting = retry
	return result
}

func (l *Ledger) restoreLocal(c disk.LocalCandidate) (bool, error) {
	raw, err := l.db.LocalFrame(c.ID)
	if errors.Is(err, disk.ErrMissing) {
		// Another path already handed this block to durable fork choice.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	parent, _, err := l.resolve(l.View(), c.Parent, false)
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

func (l *Ledger) Process() error {
	if !l.begin() {
		return disk.ErrClosed
	}
	defer l.end()
	l.mu.RLock()
	l.queue.Sweep()
	l.mu.RUnlock()
	err := errors.Join(l.recoverPending(), l.restoreLocals(false))
	l.mu.RLock()
	ids := l.order()
	l.mu.RUnlock()
	l.report("recovery", err)
	for _, id := range ids {
		l.mu.Lock()
		if l.queue.Retire(id) {
			delete(l.pending, id)
			delete(l.retries, id)
			l.mu.Unlock()
			continue
		}
		retry := l.retries[id]
		revision := l.historyRevision
		l.mu.Unlock()
		if l.elapsed().Before(retry.next) {
			err = errors.Join(err, retry.err)
			continue
		}
		if e := l.process(id); e != nil {
			if errors.Is(e, state.ErrContext) && !errors.Is(e, ErrDeferred) {
				l.mu.Lock()
				stale := revision != l.historyRevision && errors.Is(e, ErrHistoryPending)
				if !stale && l.pending[id] != 0 && l.active.Tip() != id {
					delay := min(time.Minute, max(time.Second, 2*retry.delay))
					l.retries[id] = retryState{l.elapsed().Add(delay), delay, e}
				}
				l.mu.Unlock()
			}
			err = errors.Join(err, e)
		}
	}
	// Retry owned frames before a missing detached block can delay the cycle.
	l.mu.RLock()
	l.pool.RetryReinsertions(l.now())
	l.mu.RUnlock()
	l.retryDetached(true)
	return err
}

func (l *Ledger) process(id state.Hash) error {
	base := l.View()
	parent, fork, err := l.resolve(base, id, true)
	if err != nil {
		return err
	}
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
				return errors.Join(err, e)
			}
			l.queue.Discard(hash)
			return err
		}
		if err = l.db.Save(&b, parent, r.View()); err != nil {
			l.queue.Release(b.Hash)
			return err
		}
		l.queue.Saved(b.Hash)
		l.mu.Lock()
		l.dirty = true
		delete(l.retries, b.Hash)
		l.mu.Unlock()
		if err = l.publish(base, r.View(), fork); err != nil {
			l.queue.Release(b.Hash)
			return err
		}
		l.queue.Confirm(b.Hash)
		if l.View() == r.View() {
			base = r.View()
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.retries, id)
	if l.queue.Retire(id) {
		delete(l.pending, id)
	}
	return promotion
}

func (l *Ledger) order() []state.Hash {
	ids := make([]state.Hash, 0, len(l.pending))
	for id := range l.pending {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return l.pending[ids[i]] < l.pending[ids[j]] })
	return ids
}

func (l *Ledger) schedule(id state.Hash) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pending[id] == 0 && l.queue.HasParent(id) {
		l.sequence++
		l.pending[id] = l.sequence
	}
}
