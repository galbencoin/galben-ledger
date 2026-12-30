# galben-ledger

Coordinates the Galben blockchain ledger, persistent storage, validation and transaction pool.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/ledger`).

## Features

- Block submission, pending processing and branch adoption
- Active chain state and transaction queries
- Mining job coordination and ledger maintenance

## Lifecycle

`Open` and `OpenWithLogger` receive the local configuration, the network configuration and the original genesis bytes. A new data directory is initialized with the genesis block. An existing one is restored and audited, and unfinished local blocks are recovered.

A background task prunes storage. The owner must call `Process` periodically, because activation times and future timestamps depend on the clock. `galben-p2p-service` calls it once per second.

`Close` stops new operations, waits for the active ones and closes the storage. `BeginClose` only stops new operations and `Stopping` signals that moment. Do not call `Close` from a fetch callback.

## Operations

| Area | Functions |
| --- | --- |
| Blocks | `Submit`, `Process`, `Promoted`, `Block`, `Record`, `ActiveHash`, `Frame` |
| Branches | `Adopt`, `Branch`, `Compare`, `CompareTip` |
| State | `View`, `ChainSnapshot`, `NetworkStatus`, `HasPendingActivation` |
| Transactions | `Add`, `CheckTransaction`, `Transaction`, `Transactions` |
| Address history | `Movements`, `MovementsPage`, `LatestMovementsPage` |
| Mining | `Build`, `Refresh`, `CompleteFresh`, `Complete` |
| Maintenance | `MaintenanceError`, `StorageUsage`, `PruneStats`, `ReinsertionStats` |

- `Transaction` requires the transaction index, and address history requires the address index.
- `HasPendingActivation` reports a waiting block that can replace the active tip. Blocks with less work, or with the same work and height, do not count.
- `Promoted` returns, once, the blocks that waited for the local clock and are now valid. The host is responsible for relaying them.
- `Add` only admits a transaction to the local pool. The host is responsible for relaying it.
- `CompleteFresh` rejects expired jobs and jobs for another tip with `ErrStaleMiningJob`. A mempool change alone does not make a job stale. `Complete` does not apply this check.

## Recovering local blocks

If a restart reduces the pending block count or byte budget below the stored backlog, the ledger restores eligible local blocks in batches. A new sibling can receive `ResourceLimit` even before activation if an earlier stored sibling will be eligible by then. Retry after `Process` frees capacity. A single oversized inherited block can be restored into an empty queue. Recovery preserves the original arrival order for equal work and does not change the active chain tie-break rule.

## Branch adoption

The ledger activates a branch only when it has more accumulated work than the active tip, or the same work and a greater height. It validates every block of the branch before changing the active tip, and the change is durable before it becomes visible. The ledger tries to return eligible transactions from detached blocks to the pool.

The reinsertion queue holds at most `transaction.MaxTransactionValidityBlocks` detached blocks. `ReinsertionStats().DroppedBlocks` counts blocks omitted because the queue was full, including overflow when retries merge with newly detached blocks. It counts blocks, not individual transactions. The count survives successful retries and resets when the ledger reopens.

A reorganization can start at any depth. If a required block body has been pruned, the ledger requests it through the fetch callback passed to `Open`, or the one set later with `SetFetcher` or `SetHistoryFetcher`. Until a source answers, the affected branch reports `ErrHistoryPending`. `Process` retries each missing body after a delay of one second to one minute, and `WakeHistory` clears these delays when a new source appears.

A body that fails its checksum is requested in the same way and replaced in storage after verification. `Process` requests at most one of these bodies per call. Damaged undo data makes a reorganization replay the chain from genesis, as when the data has been pruned.

`Branch` returns a cursor for adopting a branch in several calls. The cursor protects its blocks from pruning until the branch activates. Call its `Close` method when the cursor is no longer needed.

A cursor and `Submit` return `InvalidBlockError` when a block breaks the consensus rules on top of a validated parent. Clock conditions, missing history and storage failures return other errors. If `Committed` is false, the signature or the body does not match the header and another source can still supply a valid copy.

## Failures

If the result of a durable write is uncertain, the ledger stops accepting operations. Close it and open it again to recover. `MaintenanceError` reports this condition and any other background error.

`MaintenanceError` also names one damaged block body until a valid copy replaces it. The error matches both `disk.ErrDamaged` and `ErrHistoryPending`. The damaged body can belong to the active tip, and the ledger still opens because the state does not depend on it.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The Pebble version pinned in `go.mod`.

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

Set `GALBEN_LONG_TESTS=1` to run `TestBranchProfiles` with 1,000-block branches instead of 8.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
