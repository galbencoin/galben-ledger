package ledger

import (
	"errors"
	"sort"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/validation"
)

func (l *Ledger) Reserve(h block.Header, id state.Hash) bool { return l.queue.Reserve(h, id) }
func (l *Ledger) Cancel(h block.Header, id state.Hash)       { l.queue.Cancel(h, id) }

// Submit queues a candidate. Process is also called by the host on clock
// boundaries to retry future frames and release eligible siblings.
func (l *Ledger) Submit(raw []byte) validation.Result {
	l.busy.Add(1)
	defer l.busy.Add(-1)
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
		if l.closed {
			l.mu.RUnlock()
			return validation.Result{Err: disk.ErrClosed}
		}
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
	l.mu.RLock()
	closed := l.closed
	l.mu.RUnlock()
	if closed {
		return validation.Result{Err: disk.ErrClosed}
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
		if err := l.process(parent.Tip()); err != nil {
			return validation.Result{Status: validation.MissingContext, Err: err}
		}
	}
	return r
}

func (l *Ledger) enqueue(raw []byte) (*state.View, validation.Result) {
	l.mu.RLock()
	base, closed := l.active, l.closed
	l.mu.RUnlock()

	if closed {
		return nil, validation.Result{Err: disk.ErrClosed}
	}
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

// Wake a waiting family as soon as its parent is durably available.
func (l *Ledger) wakeParent(id state.Hash) {
	l.mu.Lock()
	delete(l.retries, id)
	l.mu.Unlock()
}

func (l *Ledger) Process() error {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return disk.ErrClosed
	}
	l.queue.Sweep()
	ids := l.order()
	l.mu.RUnlock()
	err := l.recoverPending()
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
		l.mu.Unlock()
		if l.elapsed().Before(retry.next) {
			err = errors.Join(err, retry.err)
			continue
		}
		if e := l.process(id); e != nil {
			if errors.Is(e, state.ErrContext) && !errors.Is(e, ErrDeferred) {
				l.mu.Lock()
				if l.pending[id] != 0 && l.active.Tip() != id {
					delay := min(time.Minute, max(time.Second, 2*retry.delay))
					l.retries[id] = retryState{l.elapsed().Add(delay), delay, e}
				}
				l.mu.Unlock()
			}
			err = errors.Join(err, e)
		}
	}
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
			break
		}
		var b block.Block
		if err = b.UnmarshalBinary(raw); err != nil {
			l.queue.Discard(state.Hash(raw[:block.HashSize]))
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
