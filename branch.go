package ledger

import (
	"errors"
	"fmt"

	"galben.org/node/internal/block"
	"galben.org/node/internal/chain"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// ErrDeferred is a temporary protocol clock condition, not missing history.
var ErrDeferred = errors.New("block not yet eligible for activation")

// ErrHistoryPending means that a pruned body needs an external source.
var ErrHistoryPending = errors.New("historical body awaiting a source")

// errGap stops an archive activation before a height loses its body.
var errGap = fmt.Errorf("%w: %w: incomplete archive branch", state.ErrContext, ErrHistoryPending)

// DependencyError identifies the missing record or body during replay.
type DependencyError struct {
	ID  state.Hash
	Err error
}

// unavailable builds the error for a body that no source has supplied yet.
func unavailable(id state.Hash, err error) *DependencyError {
	return &DependencyError{id, fmt.Errorf("%w: %w: %x: %w", state.ErrContext, ErrHistoryPending, id, err)}
}

// Error and Unwrap implement the error interfaces.
func (e *DependencyError) Error() string { return e.Err.Error() }
func (e *DependencyError) Unwrap() error { return e.Err }

// InvalidBlockError reports a block that breaks the consensus rules on top of
// a validated parent. No local or temporary condition produces it. Committed
// is false when the signature or the body does not match the header. Another
// source can then still supply a valid copy.
type InvalidBlockError struct {
	ID        state.Hash
	Committed bool
	Err       error
}

// Error and Unwrap implement the error interfaces.
func (e *InvalidBlockError) Error() string { return e.Err.Error() }
func (e *InvalidBlockError) Unwrap() error { return e.Err }

// invalidBlock classifies the failure of a decoded frame.
func invalidBlock(frame *disk.Frame, cfg protocol.NetworkConfig, err error) *InvalidBlockError {
	return &InvalidBlockError{frame.Hash(), frame.Verify(cfg.ChainID, block.RulesFor(cfg)) == nil, err}
}

// SetHistoryFetcher transfers ownership of a transport permit with each frame
// and supplies a local height hint when the header survived pruning. Neither
// callback runs under the ledger lock. Use Stopping to interrupt downloads or
// supply a provider that returns independently.
func (l *Ledger) SetHistoryFetcher(fetch func(state.Hash, uint64, bool) ([]byte, func(), error), resolved func(state.Hash)) {
	if !l.begin() {
		return
	}
	defer l.end()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.fetchHistory, l.historyResolved = fetch, resolved
	l.wakeHistory()
}

// body returns a frame from storage or from the external source, together
// with a function that releases its transport permit.
func (l *Ledger) body(id state.Hash) ([]byte, func(), error) {
	release := func() {}
	raw, err := l.db.Block(id)
	l.mu.RLock()
	history, resolved := l.fetchHistory, l.historyResolved
	l.mu.RUnlock()
	// A damaged body needs the same external source as a pruned one.
	// Prefer the history callback over the one given to OpenWithLogger.
	if errors.Is(err, disk.ErrMissing) || errors.Is(err, disk.ErrDamaged) {
		resolved = nil
		local := err
		if history != nil {
			rec, e := l.db.Record(id)
			if e != nil && !errors.Is(e, disk.ErrMissing) {
				return nil, nil, e
			}
			raw, release, err = history(id, rec.Header.Height, e == nil)
		} else if l.fetch != nil {
			raw, err = l.fetch(id)
		}
		if err != nil {
			if release != nil {
				release()
			}
			if errors.Is(local, disk.ErrDamaged) {
				err = fmt.Errorf("%w: %w", local, err)
			}
			return nil, nil, unavailable(id, err)
		}
		if release == nil {
			release = func() {}
		}
	}
	if err != nil {
		return nil, nil, err
	}
	// Reject a frame of another block before decoding it.
	if len(raw) < block.FixedSize || len(raw) > block.MaxBlockSize || state.Hash(raw[:block.HashSize]) != id {
		release()
		return nil, nil, block.ErrHash
	}
	if resolved != nil {
		resolved(id)
	}
	return raw, release, nil
}

// replay validates one block of a branch again and returns the next state.
// With save, it also restores the body and undo data in storage.
func (l *Ledger) replay(parent *state.View, id state.Hash, save bool) (*state.View, error) {
	l.replays.Add(1)
	raw, release, err := l.body(id)
	if err != nil {
		return nil, err
	}
	defer release()
	frame, err := disk.DecodeFrameWithRules(raw, block.RulesFor(parent.Config()))
	if err != nil {
		return nil, err
	}
	r := frame.Validate(l.validator, parent, l.now())
	if r.Err != nil {
		return nil, r.Err
	}
	if r.Status != validation.Valid {
		return nil, ErrDeferred
	}
	if err = l.db.Repair(frame); err != nil {
		return nil, err
	}
	if save {
		if err = l.db.StageFrame(frame, parent, r.View(), false); err != nil {
			return nil, err
		}
		l.wakeParent(id)
	}
	return r.View(), nil
}

// ancestor returns the state of the active chain at an earlier height. It
// applies undo data, or replays from genesis if any is missing.
func (l *Ledger) ancestor(base *state.View, height uint64) (*state.View, error) {
	if height == 0 {
		return l.initial, nil
	}
	v := base
	for v.Height() > height {
		if err := l.db.Interrupted(); err != nil {
			return nil, err
		}
		data, err := l.db.Undo(v.Tip())
		if errors.Is(err, disk.ErrDamaged) {
			// Without its reference, every later rollback also selects a replay.
			if err = l.db.DiscardUndo(v.Tip()); err == nil {
				break
			}
		}
		if errors.Is(err, disk.ErrMissing) {
			break
		}
		if err != nil {
			return nil, err
		}
		header, ok := v.Header(v.Height())
		if !ok || header.Height != v.Height() {
			return nil, fmt.Errorf("read rollback header at height %d: %w", v.Height(), state.ErrContext)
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
	// Start from genesis, which is always available.
	v = l.initial
	l.log().Info("[ledger] Undo data unavailable; replaying the chain from genesis", "height", height)
	replayed := l.progress("[ledger] Replaying the chain from genesis")
	for v.Height() < height {
		if err := l.db.Interrupted(); err != nil {
			return nil, err
		}
		replayed(v.Height(), height)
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

// viewHash returns the hash of the block at height in a branch.
func viewHash(base *state.View, height uint64) (state.Hash, error) {
	h, ok := base.Header(height)
	if !ok || h.Height != height {
		return state.Hash{}, fmt.Errorf("read branch header at height %d: %w", height, state.ErrContext)
	}
	id, err := h.Hash()
	if err != nil {
		return state.Hash{}, fmt.Errorf("hash branch header at height %d: %w", height, err)
	}
	return id, nil
}

// resolution is the parent of a waiting family, rebuilt from an active view.
type resolution struct {
	base, parent *state.View
	fork         uint64
	saved        bool
}

// parentView reuses the last rebuilt parent while the active view is the same.
// It retains a single view, so alternative branches cannot pin more memory.
func (l *Ledger) parentView(base *state.View, id state.Hash, save bool) (*state.View, uint64, error) {
	l.mu.RLock()
	last := l.resolved
	l.mu.RUnlock()
	if last.base == base && last.parent.Tip() == id && (last.saved || !save) {
		return last.parent, last.fork, nil
	}
	v, fork, err := l.resolve(base, id, save)
	if err != nil || v == base {
		return v, fork, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active == base {
		// A parent on the active chain has no branch bodies to restore.
		l.resolved = resolution{base, v, fork, save || fork == v.Height()}
	}
	return v, fork, nil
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
	// Walk back to the first block shared with the active chain, collecting
	// the blocks to replay.
	var path []state.Hash
	for {
		if err := l.db.Interrupted(); err != nil {
			return nil, 0, err
		}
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
				rebuilt := l.progress("[ledger] Rebuilding a branch")
				for i := len(path) - 1; i >= 0; i-- {
					if e = l.db.Interrupted(); e != nil {
						return nil, 0, e
					}
					rebuilt(uint64(len(path)-1-i), uint64(len(path)))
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

// missing returns the first body that resolve would request from a source.
// It reads only records, so finding a gap never repeats a replay.
func (l *Ledger) missing(base *state.View, id state.Hash) (gap state.Hash, found bool) {
	var fork uint64
	for {
		r, err := l.db.Record(id)
		if err != nil {
			return state.Hash{}, false
		}
		fork = r.Header.Height
		if fork <= base.Height() {
			if active, err := viewHash(base, fork); err != nil || active == id {
				break
			}
		}
		if fork == 0 {
			return state.Hash{}, false
		}
		if r.Body.Length == 0 || l.db.IsDamaged(id) {
			gap, found = id, true
		}
		id = r.Header.PreviousBlockHash
	}
	// Check that the active chain can go back to the common ancestor.
	for h := base.Height(); fork != 0 && h > fork; h-- {
		if _, r := l.activeRecord(base, h); len(r.Undo) != 0 {
			continue
		}
		// Without undo data the ancestor is replayed from genesis.
		for h = 1; h <= fork && l.db.Interrupted() == nil; h++ {
			if id, r := l.activeRecord(base, h); r.Body.Length == 0 || l.db.IsDamaged(id) {
				return id, true
			}
		}
		break
	}
	return gap, found
}

// activeRecord returns the stored entry of a block of the given branch.
func (l *Ledger) activeRecord(base *state.View, height uint64) (state.Hash, disk.Record) {
	id, err := viewHash(base, height)
	if err != nil {
		return id, disk.Record{}
	}
	r, _ := l.db.Record(id)
	return id, r
}

// activeRank describes the active tip for the comparison of branches.
func activeRank(v *state.View) (chain.Rank, error) {
	h, ok := v.Header(v.Height())
	if !ok || h.Height != v.Height() {
		return chain.Rank{}, fmt.Errorf("read active header at height %d: %w", v.Height(), state.ErrContext)
	}
	return chain.Rank{Work: v.Work(), Height: h.Height, Parent: h.PreviousBlockHash, Active: true}, nil
}

// publish makes a state active, restoring missing bodies first if necessary.
func (l *Ledger) publish(base, v *state.View, fork uint64) error {
	retry, err := l.commit(base, v, fork)
	if errors.Is(err, errGap) {
		// The stored intent pins the path, so restored bodies cannot expire.
		if _, fork, err = l.resolve(base, v.Tip(), true); err == nil {
			retry, err = l.commit(base, v, fork)
		}
	}
	if retry {
		l.retryDetached(false)
	}
	return err
}

// commit publishes a state with the regular storage activation.
func (l *Ledger) commit(base, v *state.View, fork uint64) (bool, error) {
	return l.commitWith(base, v, fork, l.db.Activate)
}

// commitWith is the only place that changes the active tip. It repeats every
// condition under the lock, because the state may have changed since
// validation.
func (l *Ledger) commitWith(base, v *state.View, fork uint64, activate func(state.Hash, *state.View) error) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.issues["activation"]; err != nil {
		return false, err
	}
	// Another block was published in the meantime.
	if base != l.active {
		return false, state.ErrParent
	}
	h, ok := v.Header(v.Height())
	if !ok || h.Height != v.Height() {
		return false, fmt.Errorf("read candidate header at height %d: %w", v.Height(), state.ErrContext)
	}
	if h.ActivationTimestamp > l.now() {
		return false, ErrDeferred
	}
	root, err := viewHash(v, 0)
	if err != nil {
		return false, err
	}
	if root != l.initial.Tip() || root != v.Config().GenesisBlockHash {
		return false, state.ErrParent
	}
	old := l.active
	current, err := activeRank(old)
	if err != nil {
		return false, err
	}
	candidate := chain.Rank{Work: v.Work(), Height: h.Height, Parent: h.PreviousBlockHash}
	// The candidate no longer wins, so its intent is not needed.
	if !chain.Better(candidate, current) {
		return false, l.db.Resolve(v.Tip())
	}
	// Archive nodes must not lose any body of the active chain.
	if l.cfg.PruneBytes() == 0 {
		ancestor, err := viewHash(v, fork)
		if err != nil {
			return false, err
		}
		if !l.db.RetainedPath(v.Tip(), v.Height(), ancestor, fork) {
			return false, errGap
		}
	}
	// The change becomes durable here, before it is visible to anyone.
	if err := activate(old.Tip(), v); err != nil {
		if errors.Is(err, disk.ErrUncertain) {
			l.logIssue("activation", err)
			l.issues["activation"] = err
			// Close waits for this operation. Only stop admission here.
			l.BeginClose()
		}
		return false, err
	}
	l.active = v
	l.resolved = resolution{}
	l.dirty = true
	now := l.now()
	// Move the pool to the new tip and queue the transactions of the old
	// branch.
	l.pool.Rebase(v, nil, now)
	l.log().Debug("[ledger] Chain tip activated", "height", v.Height(), "tip", hashValue(v.Tip()), "blocks", v.Height()-fork)
	if fork < old.Height() {
		l.log().Info("[ledger] Chain reorganized", "height", v.Height(), "tip", hashValue(v.Tip()), "fork_height", fork, "detached_blocks", old.Height()-fork, "attached_blocks", v.Height()-fork)
		branch := new(detachedBranch)
		for h := fork; h < old.Height(); {
			h++
			if expiredHeight(v, h) {
				continue
			}
			id, err := viewHash(old, h)
			if err != nil {
				l.logIssue("detached", err)
				l.issues["detached"] = err
				continue
			}
			if len(l.detached) >= transaction.MaxTransactionValidityBlocks {
				l.logIssue("detached", validation.ErrCapacity)
				l.issues["detached"] = validation.ErrCapacity
				l.reinsertion.DroppedBlocks += old.Height() - h + 1
				break
			}
			l.detached = append(l.detached, detachedBlock{id: id, height: h, branch: branch})
			branch.blocks++
		}
		// Maintenance needs mu, so no body can expire before this pin. The new
		// tip is already durable. A closed store must not fail its activation.
		if branch.blocks != 0 {
			if release, err := l.db.ProtectHistory(old.Tip()); err == nil {
				branch.release = release
			}
		}
	}
	return len(l.detached) > 0, nil
}

// Unavailable counts displaced blocks first found without a local body.
// They are retried until they expire and do not raise a maintenance error.
// DroppedBlocks counts blocks skipped due to queue capacity since the ledger
// opened.
type ReinsertionStats struct {
	mempool.ReinsertionStats
	ReadErrors, Unavailable, DroppedBlocks uint64
}

// detachedBlock is an abandoned block whose transactions may return to the
// pool.
type detachedBlock struct {
	id      state.Hash
	height  uint64
	branch  *detachedBranch
	missing bool
}

// A displaced branch stays pinned until each block is reinserted, expires,
// is dropped or proves unavailable. Only the reinsertion worker calls done.
type detachedBranch struct {
	release func()
	blocks  int
}

// done marks one block as finished and releases the branch after the last
// one.
func (b *detachedBranch) done() {
	if b == nil {
		return
	}
	b.blocks--
	if b.blocks == 0 && b.release != nil {
		b.release()
	}
}

// expiredHeight reports whether all the transactions of a block at height h
// have expired. No transaction can be valid for longer than the window.
func expiredHeight(v *state.View, h uint64) bool {
	return h < v.Height() && v.Height()-h >= transaction.MaxTransactionValidityBlocks
}

// retryDetached processes the queue of detached blocks. Only one goroutine
// runs it at a time. With remote, it can request missing bodies.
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
			item.branch.done()
			continue
		}
		revision, err := l.awaiting(item.id)
		if err != nil {
			retry = append(retry, item)
			continue
		}
		err = l.reinsertBlock(v, item.id, remote)
		if err == nil {
			item.branch.done()
			continue
		}
		if errors.Is(err, disk.ErrMissing) || errors.Is(err, disk.ErrDamaged) || errors.Is(err, ErrHistoryPending) {
			// A lost body has nothing left to pin and must not stop mining.
			if !item.missing {
				item.branch.done()
				item.branch, item.missing = nil, true
				l.mu.Lock()
				l.reinsertion.Unavailable++
				l.mu.Unlock()
			}
			l.postpone(revision, err)
		} else {
			result = err
		}
		retry = append(retry, item)
	}
	if done := len(pending) - len(retry); done != 0 {
		l.log().Debug("[ledger] Detached blocks returned to the pool", "blocks", done, "waiting", len(retry))
	}
	var dropped []detachedBlock
	l.mu.Lock()
	// Blocks detached during this call go after the retries.
	l.detached = append(retry, l.detached...)
	if n := transaction.MaxTransactionValidityBlocks; len(l.detached) > n {
		l.detached, dropped = l.detached[:n:n], l.detached[n:]
		l.reinsertion.DroppedBlocks += uint64(len(dropped))
		result = validation.ErrCapacity
	}
	l.logIssue("detached", result)
	if result == nil {
		delete(l.issues, "detached")
	} else {
		l.issues["detached"] = result
	}
	l.mu.Unlock()
	for _, item := range dropped {
		item.branch.done()
	}
}

// reinsertBlock returns the transactions of a block to the pool.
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
	if err = b.UnmarshalWithRules(raw, block.RulesFor(v.Config())); err != nil {
		return err
	}
	if b.Hash != id {
		return block.ErrHash
	}
	if err = b.VerifyWithRules(v.Config().ChainID, block.RulesFor(v.Config())); err != nil {
		return err
	}
	// Skip the subsidy and the fee payment. Stake deposits are only valid for
	// the abandoned parent.
	for _, tx := range b.Body[2:] {
		if tx.TypeCode() == transaction.TypeStakeDeposit {
			continue
		}
		l.mu.RLock()
		if err := l.issues["activation"]; err != nil {
			l.mu.RUnlock()
			return err
		}
		// The tip changed, so the caller must start again with the new one.
		if l.active != v {
			l.mu.RUnlock()
			return state.ErrParent
		}
		l.pool.Reinsert(tx, l.now())
		l.mu.RUnlock()
	}
	return nil
}

// Branch keeps one private, validated cursor across download pages.
// A cursor is owned by a single synchronization worker. Its last staged block
// stays pinned until the branch activates or the owner calls Close.
type Branch struct {
	l          *Ledger
	base, view *state.View
	fork       uint64
	validated  uint64
	release    func()
}

// A cursor holds no admission between pages. Each Adopt joins independently.
func (l *Ledger) Branch() *Branch { return &Branch{l: l} }

// Close releases the pinned history. It is idempotent and leaves the cursor
// usable. A nil cursor holds nothing.
func (c *Branch) Close() {
	if c == nil || c.release == nil {
		return
	}
	c.release()
	c.release = nil
}

// protect pins a stored block before releasing the previous pin.
func (c *Branch) protect(id state.Hash) error {
	release, err := c.l.db.ProtectHistory(id)
	if err != nil {
		return err
	}
	c.Close()
	c.release = release
	return nil
}

// ResumeChecked returns a locator anchor only for the exact active view and a
// still-linked, retained side path. It never stages or publishes a prefix. The
// error distinguishes an obsolete cursor from a failed anchor read.
func (c *Branch) ResumeChecked() (state.Hash, uint64, bool, error) {
	l := c.l
	if c.view == nil {
		return state.Hash{}, 0, false, nil
	}
	if !l.begin() {
		return state.Hash{}, 0, false, disk.ErrClosed
	}
	defer l.end()
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.active != c.base {
		return state.Hash{}, 0, false, nil
	}
	ancestor, err := viewHash(c.base, c.fork)
	if err != nil {
		return state.Hash{}, 0, false, err
	}
	common, err := viewHash(c.view, c.fork)
	if err != nil {
		return state.Hash{}, 0, false, err
	}
	if common != ancestor || !l.db.RetainedPath(c.view.Tip(), c.view.Height(), ancestor, c.fork) {
		return state.Hash{}, 0, false, nil
	}
	return c.view.Tip(), c.view.Height(), true, nil
}

// Adopt validates and stores consecutive frames, and then tries to activate
// the last one. Individual validated records may survive interruption, but the
// active tip changes once. Later calls continue from the same cursor.
func (c *Branch) Adopt(frames [][]byte) error {
	return c.adopt(len(frames), func(i int) (*disk.Frame, error) {
		return disk.DecodeFrameWithRules(frames[i], block.RulesFor(c.l.initial.Config()))
	})
}

// AdoptFrame borrows a decoded download for this call only. The cursor
// retains the resulting view, never the frame or a transport permit.
func (c *Branch) AdoptFrame(frame *disk.Frame) error {
	return c.adopt(1, func(int) (*disk.Frame, error) {
		if frame == nil {
			return nil, block.ErrFormat
		}
		return frame, nil
	})
}

// adopt is the common path for encoded and decoded frames.
func (c *Branch) adopt(count int, get func(int) (*disk.Frame, error)) error {
	l := c.l
	if !l.begin() {
		return disk.ErrClosed
	}
	defer l.end()
	base := l.View()
	if count == 0 {
		return block.ErrFormat
	}
	var v *state.View
	var fork uint64
	for i := range count {
		frame, err := get(i)
		if err != nil {
			return err
		}
		if i == 0 {
			h := frame.Header()
			// Continue from the state left by the previous call.
			if c.base == base && c.view != nil && c.view.Tip() == h.PreviousBlockHash {
				v, fork = c.view, c.fork
			} else {
				// Pin a known parent first, so that maintenance cannot remove
				// the bodies that resolve restores.
				if _, e := l.db.Record(h.PreviousBlockHash); e == nil {
					if err = c.protect(h.PreviousBlockHash); err != nil {
						return err
					}
				}
				v, fork, err = l.resolve(base, h.PreviousBlockHash, true)
			}
			if err != nil {
				return err
			}
		}
		r := frame.Validate(l.validator, v, l.now())
		if r.Err != nil {
			if r.Status == validation.Invalid {
				return invalidBlock(frame, v.Config(), r.Err)
			}
			return r.Err
		}
		if r.Status != validation.Valid {
			return ErrDeferred
		}
		c.validated++
		if err := l.db.Repair(frame); err != nil {
			return err
		}
		// Only the last frame of the group receives an activation intent.
		if err := l.db.StageFrame(frame, v, r.View(), i == count-1); err != nil {
			return err
		}
		if err := c.protect(frame.Hash()); err != nil {
			return err
		}
		// Only the last frame has an intent before its pin. Restore any other
		// body that expired in between. A retained body is not rewritten.
		if i < count-1 {
			if err := l.db.StageFrame(frame, v, r.View(), false); err != nil {
				return err
			}
		}
		l.mu.Lock()
		l.dirty = true
		delete(l.retries, frame.Hash())
		l.mu.Unlock()
		v = r.View()
	}
	// Publishing also succeeds if the branch does not win yet.
	if err := l.publish(base, v, fork); err != nil {
		return err
	}
	c.base, c.view, c.fork = base, v, fork
	if l.View() == v {
		c.base, c.fork = v, v.Height()
		c.Close()
	}
	return nil
}

// Comparison describes the locally validated record, even if activation fails.
type Comparison struct {
	Height uint64
	Known  bool
	Better bool
}

// CompareTip activates a stored block if its branch wins, and returns the
// comparison. It uses only locally validated work, since a stored header is not
// a decision. It can request missing bodies.
func (l *Ledger) CompareTip(id state.Hash) (Comparison, error) {
	if !l.begin() {
		return Comparison{}, disk.ErrClosed
	}
	defer l.end()
	return l.compareTip(id, true)
}

// compareTip is CompareTip for internal callers. Without remote, it fails
// with ErrHistoryPending instead of requesting a body.
func (l *Ledger) compareTip(id state.Hash, remote bool) (Comparison, error) {
	base := l.View()
	rec, err := l.db.Record(id)
	if err != nil {
		return Comparison{}, err
	}
	current, err := activeRank(base)
	if err != nil {
		return Comparison{}, err
	}
	candidate := chain.Rank{Work: rec.AccumulatedWork(), Height: rec.Header.Height}
	c := Comparison{Height: rec.Header.Height, Known: true, Better: chain.Better(candidate, current)}
	if !c.Better {
		// The block loses, so remove its intent.
		return c, l.db.Resolve(id)
	}
	if _, gap := l.missing(base, id); gap && !remote {
		return c, ErrHistoryPending
	}
	// Without an intent, nothing else pins the bodies that resolve restores.
	release, err := l.db.ProtectHistory(id)
	if err != nil {
		return c, err
	}
	defer release()
	v, fork, err := l.resolve(base, id, true)
	if err != nil {
		return c, err
	}
	return c, l.publish(base, v, fork)
}

// recoverPending resolves every intent with local data in sequence order and
// returns the others. Only recoverHistory asks a source for their bodies.
func (l *Ledger) recoverPending() ([]state.Hash, error) {
	var missing []state.Hash
	var result error
	ids := l.db.Pending()
	recovered := l.progress("[ledger] Recovering pending activations")
	for i, id := range ids {
		if err := l.db.Interrupted(); err != nil {
			return nil, errors.Join(result, err)
		}
		recovered(uint64(i), uint64(len(ids)))
		_, err := l.compareTip(id, false)
		if errors.Is(err, ErrHistoryPending) {
			missing = append(missing, id)
		} else if err != nil {
			result = errors.Join(result, fmt.Errorf("%x: %w", id, err))
			if errors.Is(err, disk.ErrUncertain) {
				return nil, result
			}
		}
	}
	return missing, result
}

// repairDamaged requests at most one damaged body per call, so that several
// slow requests cannot stall the cycle. The report names a single block.
func (l *Ledger) repairDamaged() {
	var result error
	requested := false
	for _, id := range l.db.Damaged() {
		revision, err := l.awaiting(id)
		if err == nil && requested {
			err = unavailable(id, disk.ErrDamaged)
		} else if err == nil {
			requested = true
			err = l.repairBody(id)
			l.postpone(revision, err)
		}
		if result == nil {
			result = err
		}
	}
	l.report("damage", result)
}

// repairBody needs no state: the header commits to the body and its signatures.
func (l *Ledger) repairBody(id state.Hash) error {
	raw, release, err := l.body(id)
	if errors.Is(err, block.ErrHash) {
		return unavailable(id, err)
	}
	if err != nil {
		return err
	}
	defer release()
	cfg := l.initial.Config()
	frame, err := disk.DecodeFrameWithRules(raw, block.RulesFor(cfg))
	if err == nil {
		err = frame.Verify(cfg.ChainID, block.RulesFor(cfg))
	}
	if err != nil {
		// Another source can still supply a valid copy.
		return unavailable(id, err)
	}
	return l.db.Repair(frame)
}

// recoverHistory completes the intents that need bodies from a source.
func (l *Ledger) recoverHistory(ids []state.Hash) error {
	var result error
	for _, id := range ids {
		gap, _ := l.missing(l.View(), id)
		revision, err := l.awaiting(gap)
		if err == nil {
			_, err = l.compareTip(id, true)
			l.postpone(revision, err)
		}
		if err != nil {
			result = errors.Join(result, fmt.Errorf("%x: %w", id, err))
			if errors.Is(err, disk.ErrUncertain) {
				break
			}
		}
	}
	return result
}
