module galben.org/node/internal/ledger

go 1.27.4

require (
	galben.org/node/internal/poas/asr v0.0.0 // indirect
	galben.org/node/internal/poas/pos v0.0.0 // indirect
	galben.org/node/internal/poas/pow v0.0.0 // indirect
	galben.org/node/internal/storage v0.0.0 // indirect
	galben.org/node/internal/storage/memory v0.0.0 // indirect
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/RaduBerinde/axisds v0.1.0 // indirect
	github.com/RaduBerinde/btreemap v0.0.0-20260105202824-d3184786f603 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cloudflare/circl v1.6.5 // indirect
	github.com/cockroachdb/crlib v0.0.0-20261124235842-79757bfad8dc // indirect
	github.com/cockroachdb/errors v1.14.0 // indirect
	github.com/cockroachdb/logtags v0.0.0-20241215232642-bb51bb14a506 // indirect
	github.com/cockroachdb/redact v1.1.8 // indirect
	github.com/cockroachdb/swiss v0.0.0-20261218144157-2fbc58d11793 // indirect
	github.com/cockroachdb/tokenbucket v0.0.0-20250429170803-42689b6311bb // indirect
	github.com/getsentry/sentry-go v0.50.1 // indirect
	github.com/gogo/protobuf v1.3.2 // indirect
	github.com/golang/snappy v1.0.0 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/minio/minlz v1.3.3 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pandatix/go-abnf v0.6.0 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.75.0 // indirect
	github.com/prometheus/procfs v0.23.0 // indirect
	github.com/rogpeppe/go-internal v1.16.0 // indirect
	github.com/zeebo/xxh3 v1.2.1 // indirect
	golang.org/x/exp v0.0.0-20261221221335-b60be12c2001 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

require (
	galben.org/node/internal/block v0.0.0
	galben.org/node/internal/chain v0.0.0
	galben.org/node/internal/config v0.0.0
	galben.org/node/internal/crypto v0.0.0
	galben.org/node/internal/genesis v0.0.0
	galben.org/node/internal/identity v0.0.0
	galben.org/node/internal/mempool v0.0.0
	galben.org/node/internal/mining v0.0.0
	galben.org/node/internal/monetary v0.0.0
	galben.org/node/internal/p2p v0.0.0
	galben.org/node/internal/protocol v0.0.0
	galben.org/node/internal/state v0.0.0
	galben.org/node/internal/storage/blockfile v0.0.0
	galben.org/node/internal/storage/disk v0.0.0
	galben.org/node/internal/transaction v0.0.0
	galben.org/node/internal/validation v0.0.0
	github.com/cockroachdb/pebble/v2 v2.1.7
)

replace (
	galben.org/node/internal/block v0.0.0 => ../galben-block
	galben.org/node/internal/chain v0.0.0 => ../galben-chain
	galben.org/node/internal/config v0.0.0 => ../galben-config
	galben.org/node/internal/crypto v0.0.0 => ../galben-crypto
	galben.org/node/internal/genesis v0.0.0 => ../galben-genesis
	galben.org/node/internal/identity v0.0.0 => ../galben-identity
	galben.org/node/internal/mempool v0.0.0 => ../galben-mempool
	galben.org/node/internal/mining v0.0.0 => ../galben-mining
	galben.org/node/internal/monetary v0.0.0 => ../galben-monetary
	galben.org/node/internal/p2p v0.0.0 => ../galben-p2p
	galben.org/node/internal/p2p/compact v0.0.0 => ../galben-p2p-compact
	galben.org/node/internal/p2p/discovery v0.0.0 => ../galben-p2p-discovery
	galben.org/node/internal/p2p/gossip v0.0.0 => ../galben-p2p-gossip
	galben.org/node/internal/p2p/peers v0.0.0 => ../galben-p2p-peers
	galben.org/node/internal/p2p/service v0.0.0 => ../galben-p2p-service
	galben.org/node/internal/p2p/sync v0.0.0 => ../galben-p2p-sync
	galben.org/node/internal/p2p/transport v0.0.0 => ../galben-p2p-transport
	galben.org/node/internal/poas/asr v0.0.0 => ../galben-poas-asr
	galben.org/node/internal/poas/pos v0.0.0 => ../galben-poas-pos
	galben.org/node/internal/poas/pow v0.0.0 => ../galben-poas-pow
	galben.org/node/internal/protocol v0.0.0 => ../galben-protocol
	galben.org/node/internal/state v0.0.0 => ../galben-state
	galben.org/node/internal/storage v0.0.0 => ../galben-storage
	galben.org/node/internal/storage/blockfile v0.0.0 => ../galben-storage-blockfile
	galben.org/node/internal/storage/disk v0.0.0 => ../galben-storage-disk
	galben.org/node/internal/storage/memory v0.0.0 => ../galben-storage-memory
	galben.org/node/internal/transaction v0.0.0 => ../galben-transaction
	galben.org/node/internal/validation v0.0.0 => ../galben-validation
)
