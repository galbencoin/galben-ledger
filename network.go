package ledger

import (
	"galben.org/node/internal/block"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/disk"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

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
func (l *Ledger) Arrival() validation.Arrival {
	if !l.begin() {
		return validation.Arrival{}
	}
	defer l.end()
	return l.queue.Arrival()
}
func (l *Ledger) ReserveArrival(h block.Header, id state.Hash, a validation.Arrival) bool {
	if !l.begin() {
		return false
	}
	defer l.end()
	return l.queue.ReserveArrival(h, id, a)
}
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
func (l *Ledger) PoolPage(cursor []byte) []state.ID { return l.pool.Page(cursor) }
func (l *Ledger) PoolRaw(id state.ID) []byte        { return l.pool.Raw(id) }
func (l *Ledger) Match(k p2p.Short) []byte          { return l.pool.Match(k) }
func (l *Ledger) Now() uint64 {
	if !l.begin() {
		return 0
	}
	defer l.end()
	return l.now()
}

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

func (l *Ledger) CheckTransaction(tx transaction.Transaction) validation.Result {
	if !l.begin() {
		return validation.Result{Err: disk.ErrClosed}
	}
	defer l.end()
	return l.validator.ValidateTransaction(l.View(), tx, l.now())
}

func (l *Ledger) HasPendingActivation() bool {
	if !l.begin() {
		return false
	}
	defer l.end()
	ready, _, _ := l.queue.Stats()
	return ready != 0 || l.db.HasPending()
}

func (l *Ledger) MatchBatch(keys []p2p.Short) [][]byte { return l.pool.MatchBatch(keys) }
