//go:build testnet

// Experimental rules across restarts and in the mempool.

package ledger

import (
	"bytes"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/mempool"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

func TestTestnetRulesAcrossRestart(t *testing.T) {
	f := setup(t)
	r := block.DefaultRules()
	r.MinimumBlockInterval, r.ASRWindow = 3, 2
	r.StakeActivationHeight, r.StakeLockBlocks = 12, 3
	r.MaxTransactionsPerBlock, r.MaxRecipientsPerTransaction = 3, 2
	r.MaxBlockSize = block.MinOrdinaryBlockSize + transaction.StakeDepositSize
	f.net.Rules = r
	f.cfg.ReconstructionTimeout = 2 * time.Second
	l := f.open(t, nil)
	if l.ReconstructionTimeout() != 2*time.Second {
		t.Fatal("priority timeout not applied")
	}
	key := f.key
	pay := identity.DeriveAddress(key.PublicKey())
	var frames [][]byte
	for h := uint64(1); h <= 15; h++ {
		view := l.View()
		window := must(view.Ancestors())
		if len(window) != int(min(h, r.ASRWindow)) || window[0].Height != h-uint64(len(window)) {
			t.Fatal("wrong ASR window", h)
		}
		var stakes []*transaction.StakeDeposit
		if h >= r.StakeActivationHeight {
			if _, err := l.Build(key.PublicKey(), pay, nil); err == nil {
				t.Fatal("missing stake accepted", h)
			}
			ctx := transaction.Context{ChainID: f.net.ChainID, PreviousBlockHash: view.Tip(), PublicKey: key.PublicKey()}
			stake := must(transaction.NewStakeDeposit(key.PublicKey(), amount("5"), amount("0.00001")))
			check(t, ctx.Sign(stake, key))
			stakes = append(stakes, stake)
		}
		job := must(l.Build(key.PublicKey(), pay, stakes))
		raw, result := l.CompleteFresh(job, solve(job.Challenge(), true), key)
		if result.Status != validation.PendingActivation {
			t.Fatal(h, result)
		}
		var b block.Block
		check(t, b.UnmarshalWithRules(raw, r))
		if b.Header.ActivationTimestamp != 3*h || b.Header.FirstBlockHash != window[0].Hash || !bytes.Equal(raw, must(b.MarshalWithRules(r))) {
			t.Fatal("unexpected header or encoding", h)
		}
		if h >= 12 && len(raw) != r.MaxBlockSize {
			t.Fatal("unexpected frame size", h, len(raw))
		}
		if h == 11 && b.CheckBodyWithRules(block.DefaultRules()) == nil {
			t.Fatal("default profile accepted a missing deposit")
		}
		f.now = 3*h - 1
		check(t, l.Process())
		if l.View().Height() != h-1 {
			t.Fatal("activated early", h)
		}
		f.now++
		check(t, l.Process())
		if l.View().Height() != h {
			t.Fatal("not activated", h)
		}
		frames = append(frames, raw)
		if h == 13 {
			tip := l.View().Tip()
			check(t, l.Close())
			l = f.open(t, nil)
			if l.View().Tip() != tip || l.View().Config().Rules != r {
				t.Fatal("restart changed chain or rules")
			}
		}
		if h >= 12 {
			a := l.View().Account(pay)
			want := []string{"5", "10", "15", "15"}[h-12]
			if a.LockedBalance != amount(want) {
				t.Fatal("wrong locked balance", h, a)
			}
			funds := monetary.Sum(a.AvailableBalance, a.ImmatureBalance)
			if h >= 14 {
				funds.Add(funds, amount("5").Units())
			}
			if l.View().NextFunds(pay).Cmp(funds) != 0 {
				t.Fatal("premature or late release", h)
			}
		}
		check(t, l.View().Audit())
	}
	// Replay all frames on an independent ledger with the same profile.
	f.cfg.DataDir = t.TempDir()
	other := f.open(t, nil)
	check(t, other.Adopt(frames))
	if other.View().Tip() != l.View().Tip() || other.View().Account(pay) != l.View().Account(pay) {
		t.Fatal("historical replay diverged")
	}
}

func TestOrdinaryTransactionLimits(t *testing.T) {
	f := setup(t)
	r := block.DefaultRules()
	r.MaxTransactionsPerBlock, r.MaxRecipientsPerTransaction = 3, 2
	f.net.Rules = r
	l := f.open(t, nil)
	for i := byte(1); i <= 2; i++ {
		if result := l.Add(f.withdraw(identity.Address{i})); result.Status != validation.Valid {
			t.Fatal(result)
		}
	}
	raw := f.mine(t, l, f.key)
	var b block.Block
	check(t, b.UnmarshalWithRules(raw, r))
	if len(b.Body) != 3 {
		t.Fatal("wrong transaction count", len(b.Body))
	}
	ctx := transaction.Context{ChainID: f.net.ChainID}
	recipients := []transaction.Recipient{}
	for i := byte(1); i <= 3; i++ {
		recipients = append(recipients, transaction.Recipient{RecipientAddress: identity.Address{i}, Amount: amount("0.1")})
	}
	for _, count := range []int{3, 2} {
		tx := must(transaction.NewBatchTransfer(f.now, 20, f.key.PublicKey(), recipients[:count], amount("0.00001")))
		check(t, ctx.Sign(tx, f.key))
		result := l.Add(tx)
		if count == 3 && result.Status != validation.Invalid || count == 2 && result.Status != validation.PendingFunding {
			t.Fatal(count, result)
		}
	}
}

// A payment that does not fit in the block keeps the newer ones waiting.
func TestReducedBlockSizeKeepsSenderOrder(t *testing.T) {
	f := setup(t)
	r := block.DefaultRules()
	r.MaxBlockSize = block.MinOrdinaryBlockSize + 2*transaction.TransferSize + transaction.GenesisWithdrawalSize
	f.net.Rules = r
	l := f.open(t, nil)
	other := must(identity.GenerateKey())
	for _, key := range []*identity.PrivateKey{f.key, other} {
		if result := l.Add(f.withdraw(identity.DeriveAddress(key.PublicKey()))); result.Status != validation.Valid {
			t.Fatal(result)
		}
	}
	f.mine(t, l, f.key)
	var recipients []transaction.Recipient
	for i := byte(1); i <= 20; i++ {
		recipients = append(recipients, transaction.Recipient{RecipientAddress: identity.Address{i}, Amount: amount("0.001")})
	}
	ctx := transaction.Context{ChainID: f.net.ChainID}
	older := must(transaction.NewBatchTransfer(1, 20, f.key.PublicKey(), recipients, amount("0.00001")))
	check(t, ctx.Sign(older, f.key))
	newer := f.spend(f.key, identity.Address{5}, 2, "0.01", "0.00001")
	for _, tx := range []transaction.Transaction{f.spend(other, identity.Address{5}, 1, "0.01", "0.0001"), older, newer} {
		if result := l.Add(tx); result.Status != validation.Valid {
			t.Fatal(result)
		}
	}
	for _, left := range []int{2, 1, 0} {
		f.mine(t, l, f.key)
		if n := len(must(l.Transactions())); n != left {
			t.Fatal("wrong remaining payments", n, left)
		}
		if left == 1 && l.PoolRaw(must(ctx.Hash(newer))) == nil {
			t.Fatal("newer payment mined first")
		}
	}
}

func TestStakeAdmissionAndRebase(t *testing.T) {
	for _, tc := range []struct {
		name         string
		count, extra int
	}{
		{"no slot", 3, transaction.TransferSize},
		{"no bytes", 4, 0},
		{"one byte short", 4, transaction.GenesisWithdrawalSize - 1},
		{"exact withdrawal", 4, transaction.GenesisWithdrawalSize},
		{"exact transfer", 4, transaction.TransferSize},
		{"exact batch", 4, transaction.BatchTransferBaseSize + 2*transaction.RecipientSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t)
			r := block.DefaultRules()
			r.StakeActivationHeight = 2
			r.MaxTransactionsPerBlock = tc.count
			r.MaxBlockSize = block.MinOrdinaryBlockSize + transaction.StakeDepositSize + tc.extra
			check(t, block.ValidateRules(r))
			f.net.Rules = r
			l := f.open(t, nil)
			before := l.View()
			f.mine(t, l, f.key)
			after := l.View()
			recipients := []transaction.Recipient{{RecipientAddress: identity.Address{8}, Amount: amount("0.1")}, {RecipientAddress: identity.Address{9}, Amount: amount("0.1")}}
			batch := must(transaction.NewBatchTransfer(0, 20, f.key.PublicKey(), recipients, amount("0.0001")))
			ctx := transaction.Context{ChainID: f.net.ChainID}
			check(t, ctx.Sign(batch, f.key))
			for _, tx := range []transaction.Transaction{f.withdraw(identity.Address{1}), f.transfer(identity.Address{2}, "0.0001"), batch} {
				pool := mempool.New(l.validator, before, 1<<20)
				want := validation.PendingFunding
				if _, ok := tx.(*transaction.GenesisWithdrawal); ok {
					want = validation.Valid
				}
				size := len(must(transaction.Marshal(tx)))
				beforeStatus := want
				if size > transaction.StakeDepositSize+tc.extra {
					beforeStatus = validation.Invalid
				}
				if got := pool.AddWithLock(tx, f.now, nil); got.Status != beforeStatus {
					t.Fatal("before stake", got)
				}
				pool.Rebase(after, nil, f.now)
				entries, _, err := pool.Snapshot(after.Tip())
				check(t, err)
				fits := tc.count > 3 && size <= tc.extra
				if (len(entries) == 1) != fits {
					t.Fatalf("%T retained %d, fits %v", tx, len(entries), fits)
				}
				got := l.validator.ValidateTransaction(after, tx, f.now)
				if fits && got.Status != want || !fits && (got.Status != validation.Invalid || got.Err != transaction.ErrFormat) {
					t.Fatalf("%T: %v", tx, got)
				}
				pool.Rebase(before, []transaction.Transaction{tx}, f.now)
				entries, _, err = pool.Snapshot(before.Tip())
				check(t, err)
				if (len(entries) == 1) != (beforeStatus != validation.Invalid) {
					t.Fatal("reinsertion", len(entries))
				}
			}
		})
	}
}

func TestStakeRebaseDiscardsIneligibleRetry(t *testing.T) {
	f := setup(t)
	r := block.DefaultRules()
	r.StakeActivationHeight = 2
	r.MaxTransactionsPerBlock = 3
	f.net.Rules = r
	l := f.open(t, nil)
	before := l.View()
	// The withdrawal fits the retry queue but exceeds the withdrawal quota.
	pool := mempool.New(l.validator, before, 1024)
	pool.Rebase(before, []transaction.Transaction{f.withdraw(identity.Address{1})}, 0)
	if stats := pool.ReinsertionStats(); stats.Waiting != 1 {
		t.Fatal(stats)
	}
	f.mine(t, l, f.key)
	pool.Rebase(l.View(), nil, f.now)
	if stats := pool.ReinsertionStats(); stats.Waiting != 0 || stats.WaitingBytes != 0 || stats.Discarded != 1 || stats.Expired != 0 || stats.Premature != 0 {
		t.Fatal(stats)
	}
}
