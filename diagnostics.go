package ledger

import "galben.org/node/internal/state"

// MempoolStats reports the pool's accounted memory, not process memory.
type MempoolStats struct {
	Transactions            int
	UsedBytes, PendingBytes uint64
	Revision                uint64
}

// ChainSnapshot captures the published tip and pool at the same publication
// boundary. PendingBytes is the memory charged to pending-funding entries.
type ChainSnapshot struct {
	Tip     state.Hash
	Height  uint64
	Mempool MempoolStats
}

// ChainSnapshot returns the active tip and the state of the pool.
func (l *Ledger) ChainSnapshot() ChainSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	count, used, pending, revision := l.pool.Stats()
	return ChainSnapshot{
		Tip: l.active.Tip(), Height: l.active.Height(),
		Mempool: MempoolStats{Transactions: count, UsedBytes: used, PendingBytes: pending, Revision: revision},
	}
}
