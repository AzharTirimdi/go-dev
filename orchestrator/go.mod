module github.com/AzharTirimdi/backup-orchestrator/orchestrator

go 1.26.5

require (
	github.com/AzharTirimdi/backup-orchestrator/common v0.0.0
	github.com/google/uuid v1.6.0
	github.com/segmentio/kafka-go v0.4.51
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
)

replace github.com/AzharTirimdi/backup-orchestrator/common => ../common
