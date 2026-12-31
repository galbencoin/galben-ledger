# galben-ledger

Coordinates the Galben blockchain ledger, persistent storage, validation and transaction pool.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/ledger`).

## Features

- Block submission, pending processing and branch adoption
- Active chain state and transaction queries
- Mining job coordination and ledger maintenance

## Lifecycle

`OpenWithLogger` receives the local configuration, the network configuration and the original genesis bytes. A new data directory is initialized with the genesis block. An existing one is restored and audited, and unfinished local blocks are recovered.

`OpenWithProgress` is the same operation with a context and an optional function that receives the progress of the storage and of the ledger. Cancelling the context interrupts the opening. The next start continues from the last durable state.

A background task prunes storage. The owner must call `Process` periodically, because activation times and future timestamps depend on the clock. `galben-p2p-service` calls it once per second.

`Close` stops new operations, waits for the active ones and closes the storage. `BeginClose` only stops new operations and `Stopping` signals that moment. Do not call `Close` from a fetch callback.

## Operations

| Area | Functions |
| --- | --- |
| Blocks | `Submit`, `Process`, `Promoted`, `Block`, `Record`, `ActiveHash`, `Frame` |
| Branches | `Branch`, `CompareTip` |
| State | `View`, `ChainSnapshot`, `NetworkStatus`, `HasPendingActivation` |
| Transactions | `Add`, `CheckTransaction`, `Transaction`, `Transactions` |
| Address history | `MovementsPage`, `MovementsPageFrom`, `Earliest` |
| Mining | `Build`, `Refresh`, `CompleteFresh` |
| Maintenance | `MaintenanceError` |

- `Transaction` requires the transaction index, and address history requires the address index.
- `HasPendingActivation` reports a waiting block that can replace the active tip. Blocks with less work, or with the same work and height, do not count.
- `Promoted` returns, once, the blocks that waited for the local clock and are now valid. The host is responsible for relaying them.
- `Add` only admits a transaction to the local pool. The host is responsible for relaying it.
- `CompleteFresh` rejects expired jobs and jobs for another tip with `ErrStaleMiningJob`. A mempool change alone does not make a job stale.

## Recovering local blocks

If a restart reduces the pending block count or byte budget below the stored backlog, the ledger restores eligible local blocks in batches. A new sibling can receive `ResourceLimit` even before activation if an earlier stored sibling will be eligible by then. Retry after `Process` frees capacity. A single oversized inherited block can be restored into an empty queue. Recovery preserves the original arrival order for equal work and does not change the active chain tie-break rule.

## Branch adoption

The ledger activates a branch only when it has more accumulated work than the active tip, or the same work and a greater height. It validates every block of the branch before changing the active tip, and the change is durable before it becomes visible. The ledger tries to return eligible transactions from detached blocks to the pool.

The reinsertion queue holds at most `transaction.MaxTransactionValidityBlocks` detached blocks. When the queue is full, including overflow when retries merge with newly detached blocks, the ledger omits the blocks that do not fit and `MaintenanceError` reports `validation.ErrCapacity`.

A reorganization can start at any depth. If a required block body has been pruned, the ledger requests it through the fetch callback passed to `OpenWithLogger`, or the one set later with `SetHistoryFetcher`. Until a source answers, the affected branch reports `ErrHistoryPending`. `Process` retries each missing body after a delay of one second to one minute, and `WakeHistory` clears these delays when a new source appears.

A body that fails its checksum is requested in the same way and replaced in storage after verification. `Process` requests at most one of these bodies per call. Damaged undo data makes a reorganization replay the chain from genesis, as when the data has been pruned.

`Branch` returns a cursor for adopting a branch in several calls. The cursor protects its blocks from pruning until the branch activates. Call its `Close` method when the cursor is no longer needed.

A cursor and `Submit` return `InvalidBlockError` when a block breaks the consensus rules on top of a validated parent. Clock conditions, missing history and storage failures return other errors. If `Committed` is false, the signature or the body does not match the header and another source can still supply a valid copy.

## Failures

If the result of a durable write is uncertain, the ledger stops accepting operations. Close it and open it again to recover. `MaintenanceError` reports this condition and any other background error.

`MaintenanceError` also names one damaged block body until a valid copy replaces it. The error matches both `disk.ErrDamaged` and `ErrHistoryPending`. The damaged body can belong to the active tip, and the ledger still opens because the state does not depend on it.

## Flow

A new block follows this path:

```text
Submit(frame)
  -> find or rebuild the parent state      parentView, resolve, replay
  -> validate and queue                    validation.Pending
  -> wait for the activation time          Process, called by the host
  -> store with an intent                  disk.Store.Save
  -> compare with the active tip           chain.Better
  -> activate                              disk.Store.Activate
  -> publish the new state                 View, mempool.Rebase
```

If the parent is unknown, the queue keeps the frame and the network layer looks for the missing branch. Blocks downloaded in order use `Branch.AdoptFrame`, which skips the queue and activates the branch once it wins.

Every `Process` call performs these steps in order:

1. Remove expired reservations and deferred frames.
2. Finish the stored intents that only need local data, and restore local blocks.
3. Process each parent with queued work, leaving those that need a download for last.
4. Request missing history, retry detached transactions and request one damaged body.

## Ports and adapters

| Port | Direction | Adapters |
| --- | --- | --- |
| `Fetch` or `SetHistoryFetcher` | Outbound | `galben-p2p-service` downloads the missing body from a peer. Tests use functions in memory. |
| `clock func() uint64` in `OpenWithLogger` | Outbound | System time by default |
| `block.Signer` in `CompleteFresh` | Outbound | `*identity.PrivateKey` or an external signer |
| `*slog.Logger` in `OpenWithLogger` | Outbound, optional | `[ledger]` messages, and those of the storage, validation, mempool and mining modules |
| Hooks of `validation.Pending` | Connected here | `disk.Store` implements them |
| Ledger methods | Inbound | `galben-p2p-service` for blocks and peers, and `galben-node` for queries, transactions and mining |

The ledger does not open network connections. It connects these internal modules:

| Module | Role |
| --- | --- |
| `galben-validation` | Validates candidates and orders them until activation |
| `galben-storage-disk` | Stores blocks, undo data and the active state |
| `galben-mempool` | Keeps the unconfirmed transactions |
| `galben-mining` | Builds and seals jobs |
| `galben-chain` | Ranks the competing tips |
| `galben-genesis` | Creates the initial state |

## Example

```go
package ledger_test

import (
	"context"
	"errors"
	"log"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/ledger"
	"galben.org/node/internal/protocol"
)

// run opens a ledger without network sources and drives it until ctx ends.
func run(ctx context.Context, cfg config.Config, net protocol.NetworkConfig, genesis []byte) (err error) {
	l, err := ledger.OpenWithLogger(cfg, net, genesis, nil, nil, nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, l.Close()) }()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-l.Stopping():
			return l.MaintenanceError()
		case <-tick.C:
			if err := l.Process(); err != nil {
				log.Print(err)
			}
		}
	}
}
```

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The Pebble version pinned in `go.mod`.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

Set `GALBEN_LONG_TESTS=1` to run `TestBranchProfiles` with 1,000-block branches instead of 8.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
