package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/AzharTirimdi/backup-orchestrator/common/config"
	"github.com/AzharTirimdi/backup-orchestrator/common/kafkautil"
	"github.com/AzharTirimdi/backup-orchestrator/common/models"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type JobState struct {
	JobID    string
	Services map[string]string
	Failed   bool
}

var (
	jobs   = make(map[string]*JobState)
	jobsMu sync.Mutex

	expectedServices = []string{"orders", "inventory", "files"}

	requestWriter  *kafka.Writer
	rollbackWriter *kafka.Writer
)

func backupHandler(w http.ResponseWriter, r *http.Request) {
	jobID := uuid.New().String()

	jobsMu.Lock()
	state := &JobState{JobID: jobID, Services: make(map[string]string)}
	for _, svc := range expectedServices {
		state.Services[svc] = "pending"
	}
	jobs[jobID] = state
	jobsMu.Unlock()

	err := kafkautil.PublishJSON(r.Context(), requestWriter, jobID, models.BackupRequested{JobID: jobID})

	if err != nil {
		slog.Error("failed to publish backup.requested", "jobId", jobID, "error", err)
		http.Error(w, "failed to start backup job", http.StatusInternalServerError)
		return
	}

	slog.Info("backup job started", "jobId", jobID)
	fmt.Fprintf(w, "backup job started: %s\n", jobID)
}

func allCompleted(state *JobState) bool {
	for _, status := range state.Services {
		if status != "completed" {
			return false
		}
	}
	return true
}

func consumeCompletions(cfg config.Config) {
	reader := kafkautil.NewReader(cfg.KafkaBroker, models.TopicSnapshotCompleted, "orchestrator-group")
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Error("error reading snapshot.completed", "error", err)
			continue
		}

		var payload models.SnapshotCompleted
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
			slog.Error("failed to unmarshal snapshot.completed", "error", err)
			continue
		}
		jobID := string(msg.Key)

		jobsMu.Lock()
		state, exists := jobs[jobID]
		if exists {
			state.Services[payload.Service] = "completed"
			slog.Info("service completed", "jobId", jobID, "service", payload.Service)
			if allCompleted(state) {
				slog.Info("ALL SERVICES COMPLETED", "jobId", jobID)
			}
		} else {
			slog.Warn("completion for unknown job", "jobId", jobID, "service", payload.Service)
		}
		jobsMu.Unlock()
	}
}

func consumeFailures(cfg config.Config) {
	reader := kafkautil.NewReader(cfg.KafkaBroker, models.TopicSnapshotFailed, "orchestrator-group")
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Error("error reading snapshot.failed", "error", err)
			continue
		}

		jobID := string(msg.Key)

		jobsMu.Lock()
		state, exists := jobs[jobID]
		if exists && !state.Failed {
			state.Failed = true
			slog.Warn("FAILURE detected, triggering rollback", "jobId", jobID)
			if err := kafkautil.PublishJSON(context.Background(), rollbackWriter, jobID, models.RollbackTriggered{JobID: jobID}); err != nil {
				slog.Error("failed to publish rollback.triggered", "jobId", jobID, "error", err)
			}
		} else if !exists {
			slog.Warn("failure for unknown job", "jobId", jobID)
		}
		jobsMu.Unlock()
	}
}

func main() {
	cfg := config.Load("orchestrator", "9090")

	requestWriter = kafkautil.NewWriter(cfg.KafkaBroker, models.TopicBackupRequested)
	rollbackWriter = kafkautil.NewWriter(cfg.KafkaBroker, models.TopicRollbackTriggered)
	defer requestWriter.Close()
	defer rollbackWriter.Close()

	go consumeCompletions(cfg)
	go consumeFailures(cfg)

	http.HandleFunc("/backup", backupHandler)
	slog.Info("orchestrator starting", "port", cfg.Port)
	http.ListenAndServe(":"+cfg.Port, nil)
}
