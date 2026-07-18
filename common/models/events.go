package models

type BackupRequested struct {
	JobID string `json:"jobId"`
}

type SnapshotCompleted struct {
	JobID   string `json:"jobId"`
	Service string `json:"service"`
	Status  string `json:"status"`
}

type RollbackTriggered struct {
	JobID string `json:"jobId"`
}

type SnapshotFailed struct {
	JobID   string `json:"jobId"`
	Service string `json:"service"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
}

const (
	TopicBackupRequested   = "backup.requested"
	TopicSnapshotCompleted = "snapshot.completed"
	TopicSnapshotFailed    = "snapshot.failed"
	TopicRollbackTriggered = "rollback.triggered"
)
