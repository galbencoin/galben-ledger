# galben-ledger

Coordinates the Galben blockchain ledger, persistent storage, validation and transaction pool.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/ledger`).

## Features

- Block submission, pending processing and branch adoption
- Active chain state and transaction queries
- Mining job coordination and ledger maintenance

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
