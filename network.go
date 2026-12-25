package ledger

import (
	"galben.org/node/internal/block"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/state"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

func (l *Ledger) NetworkStatus() p2p.Status {
	l.mu.RLock()
	defer l.mu.RUnlock()
	v := l.active
	s := p2p.Status{Chain: v.Config().ChainID, Genesis: l.initial.Tip(), Tip: v.Tip(), Height: v.Height(), Earliest: l.db.Earliest()}
	v.Work().FillBytes(s.Work[:])
	return s
}
func (l *Ledger) Arrival() validation.Arrival { return l.queue.Arrival() }
func (l *Ledger) ReserveArrival(h block.Header, id state.Hash, a validation.Arrival) bool {
	return l.queue.ReserveArrival(h, id, a)
}
func (l *Ledger) Frame(id state.Hash) ([]byte, error) {
	if b := l.queue.ReadyFrame(id); b != nil {
		return b, nil
	}
	return l.Block(id)
}
func (l *Ledger) PoolPage(cursor []byte) []state.ID { return l.pool.Page(cursor) }
func (l *Ledger) PoolRaw(id state.ID) []byte        { return l.pool.Raw(id) }
func (l *Ledger) Match(k p2p.Short) []byte          { return l.pool.Match(k) }
func (l *Ledger) Now() uint64                       { return l.now() }

func (l *Ledger) FrameSize(id state.Hash) int {
	if n := l.queue.ReadySize(id); n != 0 {
		return n
	}
	if r, e := l.Record(id); e == nil {
		return int(r.Body.Length)
	}
	return 0
}

func (l *Ledger) CheckTransaction(tx transaction.Transaction) validation.Result {
	return l.validator.ValidateTransaction(l.View(), tx, l.now())
}

func (l *Ledger) HasPendingActivation() bool {
	ready, _, _ := l.queue.Stats()
	return ready != 0 || l.db.HasPending()
}

func (l *Ledger) MatchBatch(keys []p2p.Short) [][]byte { return l.pool.MatchBatch(keys) }
