// Damaged bodies and undo data, and their repair from an external source.

package ledger

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/state"
	"galben.org/node/internal/storage/blockfile"
	"galben.org/node/internal/storage/disk"
)

func (f *fixture) damage(t *testing.T, dir, prefix string, r blockfile.Ref) {
	t.Helper()
	path := filepath.Join(f.cfg.Directory(f.net.Mode), dir, fmt.Sprintf("%s%06d.dat", prefix, r.File))
	file := must(os.OpenFile(path, os.O_RDWR, 0))
	defer func() { check(t, file.Close()) }()
	var b [1]byte
	offset := int64(r.Offset + blockfile.HeaderSize + r.Length/2)
	must(file.ReadAt(b[:], offset))
	b[0] ^= 1
	must(file.WriteAt(b[:], offset))
}

func (f *fixture) damageBody(t *testing.T, r disk.Record) { f.damage(t, "blocks", "blk", r.Body) }
func (f *fixture) damageUndo(t *testing.T, r disk.Record) { f.damage(t, "undo", "rev", r.Undo[0]) }

func source(branches ...[][]byte) map[state.Hash][]byte {
	bodies := make(map[state.Hash][]byte)
	for _, frames := range branches {
		for _, raw := range frames {
			bodies[frameID(raw)] = raw
		}
	}
	return bodies
}

func TestDamagedUndoReorganization(t *testing.T) {
	for _, position := range []int{0, 2} {
		f := setup(t)
		main := f.history(t, 3, f.key)
		side := f.history(t, 4, must(identity.GenerateKey()))
		f.now = 4 * block.MinimumBlockInterval
		l := f.open(t, nil)
		check(t, l.Adopt(main))
		f.damageUndo(t, must(l.Record(frameID(main[position]))))
		check(t, l.Adopt(side))
		if l.View().Tip() != frameID(side[3]) || l.MaintenanceError() != nil {
			t.Fatal("damaged undo data stopped the reorganization", l.MaintenanceError())
		}
		check(t, l.View().Audit())
		check(t, l.Close())
		l = f.open(t, nil)
		if l.View().Tip() != frameID(side[3]) {
			t.Fatal("reorganization lost")
		}
		checkBodies(t, l)
	}
}

func TestDamagedBodyAtOpen(t *testing.T) {
	f := setup(t)
	main := f.history(t, 3, f.key)
	f.now = 3 * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	tip := frameID(main[2])
	root := l.initial.Tip()
	f.damageBody(t, must(l.Record(tip)))
	f.damageBody(t, must(l.Record(root)))
	check(t, l.Close())
	bodies := source(main)
	online := false
	requests := 0
	l = f.open(t, func(id state.Hash) ([]byte, error) {
		requests++
		if !online || bodies[id] == nil {
			return nil, disk.ErrMissing
		}
		return bodies[id], nil
	})
	clock := l.elapsed()
	l.elapsed = func() time.Time { return clock }
	// The caller supplies the genesis bytes, so that body needs no source.
	if raw := must(l.Block(root)); !bytes.Equal(raw, f.raw) {
		t.Fatal("genesis not repaired")
	}
	if _, err := l.Block(tip); !errors.Is(err, disk.ErrDamaged) || l.View().Tip() != tip {
		t.Fatal("unexpected tip", err)
	}
	for range 3 {
		check(t, l.Process())
	}
	var missing *DependencyError
	if err := l.MaintenanceError(); requests != 1 || !errors.As(err, &missing) || missing.ID != tip || !errors.Is(err, ErrHistoryPending) || !errors.Is(err, disk.ErrDamaged) {
		t.Fatal("damage not reported or requested without delay", requests, err)
	}
	// The chain can advance before a source answers.
	raw := f.mine(t, l, f.key)
	online = true
	l.WakeHistory()
	check(t, l.Process())
	check(t, l.MaintenanceError())
	if !bytes.Equal(must(l.Block(tip)), main[2]) || l.View().Tip() != frameID(raw) {
		t.Fatal("tip body not repaired")
	}
	check(t, l.Close())
	l = f.open(t, nil)
	checkBodies(t, l)
}

func TestInvalidRepairSource(t *testing.T) {
	f := setup(t)
	main := f.history(t, 3, f.key)
	f.now = 3 * block.MinimumBlockInterval
	l := f.open(t, nil)
	check(t, l.Adopt(main))
	ids := []state.Hash{frameID(main[0]), frameID(main[1])}
	for _, id := range ids {
		f.damageBody(t, must(l.Record(id)))
		if _, err := l.Block(id); !errors.Is(err, disk.ErrDamaged) {
			t.Fatal(err)
		}
	}
	bodies := source(main)
	requests, released := 0, 0
	forged := true
	l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
		requests++
		raw := bytes.Clone(bodies[id])
		if forged && id == ids[0] {
			raw[len(raw)/2] ^= 1
		} else if forged {
			raw = bodies[frameID(main[2])]
		}
		return raw, func() { released++ }, nil
	})
	clock := l.elapsed()
	l.elapsed = func() time.Time { return clock }
	for turn := range 4 {
		check(t, l.Process())
		// One request per cycle, and none while a failed one is delayed.
		if want := min(turn+1, len(ids)); requests != want || released != want {
			t.Fatal("wrong request pace", turn, requests, released)
		}
		if err := l.MaintenanceError(); !errors.Is(err, ErrHistoryPending) {
			t.Fatal("forged copy accepted or misreported", err)
		}
	}
	forged = false
	l.WakeHistory()
	for range ids {
		check(t, l.Process())
	}
	check(t, l.MaintenanceError())
	checkBodies(t, l)
}

func TestDamagedBranchBody(t *testing.T) {
	f := setup(t)
	main := f.history(t, 3, f.key)
	side := f.history(t, 4, must(identity.GenerateKey()))
	f.now = 4 * block.MinimumBlockInterval
	bodies := source(side)
	for _, route := range []string{"replay", "adoption", "detached"} {
		t.Run(route, func(t *testing.T) {
			f.cfg.DataDir = t.TempDir()
			requests := 0
			l := f.open(t, func(id state.Hash) ([]byte, error) {
				requests++
				if bodies[id] == nil {
					return nil, disk.ErrMissing
				}
				return bodies[id], nil
			})
			check(t, l.Adopt(main))
			damaged := frameID(side[0])
			if route == "detached" {
				damaged = frameID(main[1])
			} else {
				check(t, l.Adopt(side[:2]))
			}
			f.damageBody(t, must(l.Record(damaged)))
			switch route {
			case "replay":
				// The first frame needs the whole stored prefix.
				check(t, l.Adopt(side[2:]))
			case "adoption":
				if _, err := l.Block(damaged); !errors.Is(err, disk.ErrDamaged) {
					t.Fatal(err)
				}
				check(t, l.Adopt(side))
			default:
				check(t, l.Adopt(side))
				if len(l.detached) != 1 || l.ReinsertionStats().Unavailable != 1 {
					t.Fatal("damaged detached body not retried", len(l.detached))
				}
			}
			if l.View().Tip() != frameID(side[3]) || (route == "replay") != (requests == 1) {
				t.Fatal("wrong activation or requests", requests)
			}
			if err := l.MaintenanceError(); err != nil && !errors.Is(err, ErrHistoryPending) {
				t.Fatal("damage reported as a storage failure", err)
			}
			checkBodies(t, l)
			check(t, l.View().Audit())
		})
	}
}

// Bodies restored for a stored prefix must survive until the branch activates.
func TestRestoredPrefixKeepsBodies(t *testing.T) {
	f := setup(t)
	depth := config.MaxAlternativeBranchDepth + 4
	main := f.history(t, depth, f.key)
	side := f.history(t, depth+1, must(identity.GenerateKey()))
	f.now = uint64(depth+1) * block.MinimumBlockInterval
	bodies := source(side)
	for _, route := range []string{"adopt", "compare"} {
		for _, prune := range []uint64{0, config.MinimumPruneGiB} {
			t.Run(fmt.Sprintf("%s/%d", route, prune), func(t *testing.T) {
				f.cfg.DataDir, f.cfg.PruneGiB = t.TempDir(), prune
				l := f.open(t, nil)
				check(t, l.Adopt(main))
				v := l.initial
				for i, raw := range side {
					if i == depth && route == "adopt" {
						break
					}
					frame := must(disk.DecodeFrame(raw))
					next := frame.Validate(l.validator, v, f.now).View()
					check(t, l.db.StageFrame(frame, v, next, false))
					v = next
				}
				pruneAll(l)
				if _, err := l.Block(frameID(side[0])); !errors.Is(err, disk.ErrMissing) {
					t.Fatal("fixture kept the prefix", err)
				}
				requests := 0
				l.SetFetcher(func(id state.Hash) ([]byte, func(), error) {
					requests++
					// A slow request gives maintenance several turns.
					for range 200 {
						l.maintain()
					}
					return bodies[id], func() {}, nil
				})
				if route == "adopt" {
					check(t, l.Adopt(side[depth:]))
				} else {
					check(t, l.Compare(frameID(side[depth])))
				}
				if l.View().Tip() != frameID(side[depth]) {
					t.Fatal("branch did not activate")
				}
				for _, raw := range side {
					if !bytes.Equal(must(l.Block(frameID(raw))), raw) {
						t.Fatal("wrong body")
					}
				}
				if l.db.Earliest() != 0 || requests > len(side) {
					t.Fatal("restored bodies were removed or requested again", l.db.Earliest(), requests)
				}
				pruneAll(l)
				if _, err := l.Block(frameID(main[0])); !errors.Is(err, disk.ErrMissing) {
					t.Fatal("temporary pin retained", err)
				}
			})
		}
	}
}
