package ledger

import (
	"galben.org/node/internal/block"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// NetworkStatus builds the status message that this node sends to its peers.
func (l *Ledger) NetworkStatus() p2p.Status {
	if !l.begin() {
		return p2p.Status{}
	}
	defer l.end()
	l.mu.RLock()
	defer l.mu.RUnlock()
	v := l.active
	s := p2p.Status{Chain: v.Config().ChainID, Genesis: l.initial.Tip(), Tip: v.Tip(), Height: v.Height(), Earliest: l.db.Earliest()}
	v.Work().FillBytes(s.Work[:])
	return s
}

// Arrival takes a position in the local arrival order.
func (l *Ledger) Arrival() validation.Arrival {
	if !l.begin() {
		return validation.Arrival{}
	}
	defer l.end()
	return l.queue.Arrival()
}

// ReserveArrival reserves a producer slot with a position taken earlier.
func (l *Ledger) ReserveArrival(h block.Header, id state.Hash, a validation.Arrival) bool {
	if !l.begin() {
		return false
	}
	defer l.end()
	return l.queue.ReserveArrival(h, id, a)
}

// Frame returns a block from the queue or from storage, so that peers can
// also download blocks that wait for activation.
func (l *Ledger) Frame(id state.Hash) ([]byte, error) {
	if !l.begin() {
		return nil, disk.ErrClosed
	}
	defer l.end()
	if b := l.queue.ReadyFrame(id); b != nil {
		return b, nil
	}
	return l.db.Block(id)
}

// PoolPage, PoolRaw and Match give the network access to the pool.
func (l *Ledger) PoolPage(cursor []byte) []state.ID { return l.pool.Page(cursor) }
func (l *Ledger) PoolRaw(id state.ID) []byte        { return l.pool.Raw(id) }
func (l *Ledger) Match(k p2p.Short) []byte          { return l.pool.Match(k) }

// Now returns the ledger clock in Unix seconds, or zero after closing.
func (l *Ledger) Now() uint64 {
	if !l.begin() {
		return 0
	}
	defer l.end()
	return l.now()
}

// FrameSize returns the length of a block without reading it, or zero.
func (l *Ledger) FrameSize(id state.Hash) int {
	if !l.begin() {
		return 0
	}
	defer l.end()
	if n := l.queue.ReadySize(id); n != 0 {
		return n
	}
	if r, e := l.db.Record(id); e == nil {
		return int(r.Body.Length)
	}
	return 0
}

// CheckTransaction evaluates a transaction against the active state without
// admitting it to the pool.
func (l *Ledger) CheckTransaction(tx transaction.Transaction) validation.Result {
	if !l.begin() {
		return validation.Result{Err: disk.ErrClosed}
	}
	defer l.end()
	v := l.View()
	r := l.validator.ValidateTransaction(v, tx, l.now())
	if r.Status != validation.Valid {
		return r
	}
	// The pool also accounts for the other payments of the sender.
	ctx := transaction.Context{ChainID: v.Config().ChainID}
	id, err := ctx.Hash(tx)
	if err != nil {
		return validation.Result{Err: err}
	}
	if l.pool.PendingFunding(id) {
		return validation.Result{Status: validation.PendingFunding, Err: state.ErrBalance}
	}
	return r
}

// HasPendingActivation reports whether a waiting block can replace the active
// tip. Blocks of branches that would lose the comparison do not count. They are
// cheap to produce on an old parent. No state is rebuilt here.
func (l *Ledger) HasPendingActivation() bool {
	if !l.begin() {
		return false
	}
	defer l.end()
	tip, err := activeRank(l.View())
	return err != nil || l.queue.CanReplace(tip) || l.db.HasPending(tip)
}

// Promoted returns the deferred blocks accepted since the last call. They were
// not relayed on arrival, so the host must announce them.
func (l *Ledger) Promoted() []state.Hash { return l.queue.Promoted() }

// MatchBatch resolves several short identifiers at once.
func (l *Ledger) MatchBatch(keys []p2p.Short) [][]byte { return l.pool.MatchBatch(keys) }
