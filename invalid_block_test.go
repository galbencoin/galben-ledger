// Classification of blocks that break the consensus rules.

package ledger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"galben.org/node/internal/block"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/storage/disk"
)

func TestInvalidBlockError(t *testing.T) {
	f := setup(t)
	other := *f
	other.cfg.DataDir = t.TempDir()
	remote := other.open(t, nil)
	raw := other.mine(t, remote, f.key)
	l := f.open(t, nil)
	root := l.View()
	adopt := func(raw []byte) (*InvalidBlockError, error) {
		c := l.Branch()
		defer c.Close()
		err := c.AdoptFrame(must(disk.DecodeFrame(raw)))
		var invalid *InvalidBlockError
		errors.As(err, &invalid)
		return invalid, err
	}
	if invalid, err := adopt(raw); !errors.Is(err, ErrDeferred) || invalid != nil {
		t.Fatal("clock condition reported as invalid", err)
	}
	f.now = other.now
	var b block.Block
	check(t, b.UnmarshalBinary(raw))
	b.Header.ActivityProof[0] ^= 1
	for i := uint64(0); ; i++ {
		binary.BigEndian.PutUint64(b.Header.Nonce[8:], i)
		b.Hash = must(b.Header.Hash())
		if b.CheckPreliminaryPoW(f.net.Consensus) == nil {
			break
		}
	}
	check(t, b.Sign(f.net.ChainID, f.key))
	if invalid, err := adopt(must(b.MarshalBinary())); invalid == nil || !invalid.Committed || invalid.ID != b.Hash {
		t.Fatal("consensus failure not identified", err)
	}
	signature := bytes.Clone(raw)
	signature[len(signature)-1] ^= 1
	if invalid, err := adopt(signature); invalid == nil || invalid.Committed || !errors.Is(err, identity.ErrSignature) {
		t.Fatal("altered signature attributed to the chain", err)
	}
	payment := bytes.Clone(raw)
	payment[block.HashSize+block.HeaderSize+2] ^= 1
	if invalid, err := adopt(payment); invalid == nil || invalid.Committed || !errors.Is(err, block.ErrMerkleRoot) {
		t.Fatal("altered body attributed to the chain", err)
	}
	if l.View() != root {
		t.Fatal("rejected block changed the active chain")
	}
	if _, err := adopt(raw); err != nil || l.View().Tip() != remote.View().Tip() {
		t.Fatal("valid copy rejected", err)
	}
	check(t, l.Close())
	if invalid, err := adopt(raw); !errors.Is(err, disk.ErrClosed) || invalid != nil {
		t.Fatal("storage condition reported as invalid", err)
	}
}
