package ledger

import (
	"errors"
	"fmt"

	"galben.org/node/internal/block"
	"galben.org/node/internal/chain"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// ErrDeferred is a temporary protocol clock condition, not missing history.
var ErrDeferred = errors.New("block not yet eligible for activation")

// ErrHistoryPending means that a pruned body needs an external source.
var ErrHistoryPending = errors.New("historical body awaiting a source")

// DependencyError identifies the missing record or body during replay.
type DependencyError struct {
	ID  state.Hash
	Err error
}

func (e *DependencyError) Error() string { return e.Err.Error() }
func (e *DependencyError) Unwrap() error { return e.Err }

// SetFetcher transfers ownership of a transport permit with each frame.
func (l *Ledger) SetFetcher(fetch func(state.Hash) ([]byte, func(), error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fetchFrame = fetch
}

func (l *Ledger) body(id state.Hash) ([]byte, func(), error) {
	release := func() {}
	raw, err := l.db.Block(id)
	if errors.Is(err, disk.ErrMissing) {
		l.mu.RLock()
		fetch := l.fetchFrame
		closed := l.closed
		l.mu.RUnlock()
		if closed {
			return nil, nil, disk.ErrClosed
		}
		if fetch != nil {
			raw, release, err = fetch(id)
		} else if l.fetch != nil {
			raw, err = l.fetch(id)
		}
		if err != nil {
			return nil, nil, &DependencyError{id, fmt.Errorf("%w: %w: %x: %w", state.ErrContext, ErrHistoryPending, id, err)}
		}
	}
	if err != nil {
		return nil, nil, err
	}
	if len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize || state.Hash(raw[:block.HashSize]) != id {
		release()
		return nil, nil, block.ErrHash
	}
	return raw, release, nil
}

func (l *Ledger) replay(parent *state.View, id state.Hash, save bool) (*state.View, error) {
	l.replays.Add(1)
	raw, release, err := l.body(id)
	if err != nil {
		return nil, err
	}
	defer release()
	var b block.Block
	if err = b.UnmarshalBinary(raw); err != nil {
		return nil, err
	}
	r := l.validator.ValidateBlock(parent, &b, l.now())
	if r.Err != nil {
		return nil, r.Err
	}
	if r.Status != validation.Valid {
		return nil, ErrDeferred
	}
	if save {
		if err = l.db.Stage(&b, parent, r.View(), false); err != nil {
			return nil, err
		}
		l.wakeParent(id)
	}
	return r.View(), nil
}

func (l *Ledger) ancestor(base *state.View, height uint64) (*state.View, error) {
	v := base
	for v.Height() > height {
		data, err := l.db.Undo(v.Tip())
		if errors.Is(err, disk.ErrMissing) {
			break
		}
		if err != nil {
			return nil, err
		}
		header, ok := v.Header(v.Height())
		if !ok {
			return nil, state.ErrContext
		}
		l.rollbacks.Add(1)
		v, err = v.Undo(data)
		if err == nil && (v.Height() != header.Height-1 || v.Tip() != header.PreviousBlockHash) {
			return nil, state.ErrParent
		}
		if err != nil {
			return nil, err
		}
	}
	if v.Height() == height {
		return v, nil
	}
	v = l.initial
	for v.Height() < height {
		id, e := viewHash(base, v.Height()+1)
		if e != nil {
			return nil, e
		}
		v, e = l.replay(v, id, false)
		if e != nil {
			return nil, e
		}
	}
	return v, nil
}

func viewHash(base *state.View, height uint64) (state.Hash, error) {
	h, ok := base.Header(height)
	if !ok {
		return state.Hash{}, state.ErrContext
	}
	return h.Hash()
}

// resolve rebuilds the exact branch from its common ancestor without
// publishing any provisional changes. A retention limit is never a fork rule.
func (l *Ledger) resolve(base *state.View, id state.Hash, save bool) (*state.View, uint64, error) {
	root, err := l.db.ActiveHash(0)
	if err != nil {
		return nil, 0, fmt.Errorf("read active genesis: %w", err)
	}
	if root != l.initial.Tip() || root != base.Config().GenesisBlockHash {
		return nil, 0, state.ErrParent
	}
	if id == base.Tip() {
		return base, base.Height(), nil
	}
	var path []state.Hash
	for {
		r, err := l.db.Record(id)
		if errors.Is(err, disk.ErrMissing) {
			return nil, 0, &DependencyError{id, fmt.Errorf("%w: %x", state.ErrContext, id)}
		}
		if err != nil {
			return nil, 0, err
		}
		h := r.Header.Height
		if h <= base.Height() {
			active, e := viewHash(base, h)
			if e != nil {
				return nil, 0, e
			}
			if active == id {
				v, e := l.ancestor(base, h)
				if e != nil {
					return nil, 0, e
				}
				for i := len(path) - 1; i >= 0; i-- {
					v, e = l.replay(v, path[i], save)
					if e != nil {
						return nil, 0, e
					}
				}
				return v, h, nil
			}
		}
		if h == 0 {
			return nil, 0, state.ErrParent
		}
		path = append(path, id)
		id = r.Header.PreviousBlockHash
	}
}

func rank(v *state.View, active bool) chain.Rank {
	h, _ := v.Header(v.Height())
	return chain.Rank{Work: v.Work(), Height: v.Height(), Parent: h.PreviousBlockHash, Active: active}
}

func (l *Ledger) publish(base, v *state.View, fork uint64) error {
	retry, err := l.commit(base, v, fork)
	if retry {
		l.retryDetached(false)
	}
	return err
}

func (l *Ledger) commit(base, v *state.View, fork uint64) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false, disk.ErrClosed
	}
	if base != l.active {
		return false, state.ErrParent
	}
	h, ok := v.Header(v.Height())
	if !ok {
		return false, state.ErrContext
	}
	if h.ActivationTimestamp > l.now() {
		return false, ErrDeferred
	}
	genesis, ok := v.Header(0)
	root, err := genesis.Hash()
	if !ok || err != nil || root != l.initial.Tip() || root != v.Config().GenesisBlockHash {
		return false, state.ErrParent
	}
	old := l.active
	if !chain.Better(rank(v, false), rank(old, true)) {
		return false, l.db.Resolve(v.Tip())
	}
	if err := l.db.Activate(old.Tip(), v); err != nil {
		return false, err
	}
	l.active = v
	l.dirty = true
	now := l.now()
	l.pool.Rebase(v, nil, now)
	if fork < old.Height() {
		for h := fork; h < old.Height(); {
			h++
			if expiredHeight(v, h) {
				continue
			}
			id, err := viewHash(old, h)
			if err != nil {
				l.issues["detached"] = err
				continue
			}
			if len(l.detached) >= transaction.MaxTransactionValidityBlocks {
				l.issues["detached"] = validation.ErrCapacity
				break
			}
			l.detached = append(l.detached, detachedBlock{id, h})
		}
	}
	return len(l.detached) > 0, nil
}

// ReinsertionStats counts individual attempts, including retries.
type ReinsertionStats struct {
	Accepted, Duplicates, Expired, Conflicts, PendingFunding, Capacity, ReadErrors, Unexpected uint64
}

func (l *Ledger) ReinsertionStats() ReinsertionStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.reinsertion
}

type detachedBlock struct {
	id     state.Hash
	height uint64
}

func expiredHeight(v *state.View, h uint64) bool {
	return h < v.Height() && v.Height()-h >= transaction.MaxTransactionValidityBlocks
}

func (l *Ledger) retryDetached(remote bool) {
	if !l.retrying.CompareAndSwap(false, true) {
		return
	}
	defer l.retrying.Store(false)
	l.mu.Lock()
	pending := l.detached
	l.detached = nil
	l.mu.Unlock()
	if len(pending) == 0 {
		return
	}
	var result error
	retry := pending[:0]
	for _, item := range pending {
		v := l.View()
		if expiredHeight(v, item.height) {
			continue
		}
		if err := l.reinsertBlock(v, item.id, remote); err != nil {
			retry = append(retry, item)
			result = err
		}
	}
	l.mu.Lock()
	l.detached = append(retry, l.detached...)
	if len(l.detached) > transaction.MaxTransactionValidityBlocks {
		l.detached = l.detached[:transaction.MaxTransactionValidityBlocks]
		result = validation.ErrCapacity
	}
	if result == nil {
		delete(l.issues, "detached")
	} else {
		l.issues["detached"] = result
	}
	l.mu.Unlock()
}

func (l *Ledger) reinsertBlock(v *state.View, id state.Hash, remote bool) error {
	var raw []byte
	var err error
	if remote {
		var release func()
		raw, release, err = l.body(id)
		if err == nil {
			defer release()
		}
	} else {
		raw, err = l.db.Block(id)
	}
	if err != nil {
		l.mu.Lock()
		l.reinsertion.ReadErrors++
		l.mu.Unlock()
		return fmt.Errorf("%x: %w", id, err)
	}
	var b block.Block
	if err = b.UnmarshalBinary(raw); err != nil {
		return err
	}
	if b.Hash != id {
		return block.ErrHash
	}
	if err = b.Verify(v.Config().ChainID); err != nil {
		return err
	}
	var counts ReinsertionStats
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.reinsertion.Accepted += counts.Accepted
		l.reinsertion.Duplicates += counts.Duplicates
		l.reinsertion.Expired += counts.Expired
		l.reinsertion.Conflicts += counts.Conflicts
		l.reinsertion.PendingFunding += counts.PendingFunding
		l.reinsertion.Capacity += counts.Capacity
		l.reinsertion.Unexpected += counts.Unexpected
	}()
	for _, tx := range b.Body[2:] {
		if tx.TypeCode() == transaction.TypeStakeDeposit {
			continue
		}
		l.mu.RLock()
		if l.closed || l.active != v {
			l.mu.RUnlock()
			return state.ErrParent
		}
		r := l.pool.Add(tx, l.now())
		l.mu.RUnlock()
		switch {
		case r.Status == validation.Valid:
			counts.Accepted++
		case r.Status == validation.Duplicate:
			counts.Duplicates++
		case r.Status == validation.PendingFunding:
			counts.PendingFunding++
		case r.Status == validation.ResourceLimit:
			counts.Capacity++
		case errors.Is(r.Err, transaction.ErrValidity):
			counts.Expired++
		case errors.Is(r.Err, state.ErrHistory) || errors.Is(r.Err, state.ErrReserve) || errors.Is(r.Err, mempool.ErrConflict):
			counts.Conflicts++
		default:
			counts.Unexpected++
		}
	}
	return nil
}

// Branch keeps one private, validated cursor across download pages.
// A cursor is owned by a single synchronization worker.
type Branch struct {
	l          *Ledger
	base, view *state.View
	fork       uint64
	validated  uint64
}

func (l *Ledger) Branch() *Branch { return &Branch{l: l} }

// Adopt evaluates a contiguous historical branch as one unit. Individual
// validated records may survive interruption, but the active tip changes once.
func (l *Ledger) Adopt(frames [][]byte) error {
	return l.Branch().Adopt(frames)
}

func (c *Branch) Adopt(frames [][]byte) error {
	l := c.l
	l.busy.Add(1)
	defer l.busy.Add(-1)
	l.mu.RLock()
	base, closed := l.active, l.closed
	l.mu.RUnlock()
	if closed {
		return disk.ErrClosed
	}
	if len(frames) == 0 {
		return block.ErrFormat
	}
	var v *state.View
	var fork uint64
	for i, raw := range frames {
		var b block.Block
		if err := b.UnmarshalBinary(raw); err != nil {
			return err
		}
		if i == 0 {
			var err error
			if c.base == base && c.view != nil && c.view.Tip() == b.Header.PreviousBlockHash {
				v, fork = c.view, c.fork
			} else {
				v, fork, err = l.resolve(base, b.Header.PreviousBlockHash, true)
			}
			if err != nil {
				return err
			}
		}
		r := l.validator.ValidateBlock(v, &b, l.now())
		if r.Err != nil {
			return r.Err
		}
		if r.Status != validation.Valid {
			return ErrDeferred
		}
		c.validated++
		if err := l.db.Stage(&b, v, r.View(), i == len(frames)-1); err != nil {
			return err
		}
		l.mu.Lock()
		l.dirty = true
		delete(l.retries, b.Hash)
		l.mu.Unlock()
		v = r.View()
	}
	if err := l.publish(base, v, fork); err != nil {
		return err
	}
	c.base, c.view, c.fork = base, v, fork
	if l.View() == v {
		c.base, c.fork = v, v.Height()
	}
	return nil
}

// Comparison describes the locally validated record, even if activation fails.
type Comparison struct {
	Height uint64
	Known  bool
	Better bool
}

// Compare uses only locally validated work. A stored header is not a decision.
func (l *Ledger) Compare(id state.Hash) error {
	_, err := l.CompareTip(id)
	return err
}

func (l *Ledger) CompareTip(id state.Hash) (Comparison, error) {
	l.busy.Add(1)
	defer l.busy.Add(-1)
	base := l.View()
	rec, err := l.db.Record(id)
	if err != nil {
		return Comparison{}, err
	}
	candidate := chain.Rank{Work: rec.AccumulatedWork(), Height: rec.Header.Height}
	c := Comparison{Height: rec.Header.Height, Known: true, Better: chain.Better(candidate, rank(base, true))}
	if !c.Better {
		return c, l.db.Resolve(id)
	}
	v, fork, err := l.resolve(base, id, true)
	if err != nil {
		return c, err
	}
	return c, l.publish(base, v, fork)
}

func (l *Ledger) recoverPending() error {
	var result error
	for _, id := range l.db.Pending() {
		if err := l.Compare(id); err != nil {
			result = errors.Join(result, fmt.Errorf("%x: %w", id, err))
		}
	}
	return result
}
