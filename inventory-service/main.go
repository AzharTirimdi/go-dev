package main

import (
	"context"
	"log/slog"
	"math/rand"
	"net/http"

	"github.com/AzharTirimdi/backup-orchestrator/common/config"
	"github.com/AzharTirimdi/backup-orchestrator/common/kafkautil"
	"github.com/AzharTirimdi/backup-orchestrator/common/models"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("inventory-service is healthy"))
}

func consumeBackupRequests(cfg config.Config) {
	slog.Info("inventory-service : backup request consumer goroutine started", "broker", cfg.KafkaBroker)

	reader := kafkautil.NewReader(cfg.KafkaBroker, models.TopicBackupRequested, "inventory-service-group")
	defer reader.Close()

	completedWriter := kafkautil.NewWriter(cfg.KafkaBroker, models.TopicSnapshotCompleted)
	defer completedWriter.Close()

	failedWriter := kafkautil.NewWriter(cfg.KafkaBroker, models.TopicSnapshotFailed)
	defer failedWriter.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Error("error reading backup.requested", "error", err)
			continue
		}

		jobID := string(msg.Key)
		slog.Info("received backup request", "jobId", jobID)
		slog.Info("taking snapshot", "jobId", jobID)

		if rand.Intn(100) < 40 {
			slog.Warn("snapshot FAILED", "jobId", jobID)
			payload := models.SnapshotFailed{JobID: jobID, Service: "inventory", Status: "failed", Reason: "simulated failure"}
			if err := kafkautil.PublishJSON(context.Background(), failedWriter, jobID, payload); err != nil {
				slog.Error("error publishing snapshot.failed", "jobId", jobID, "error", err)
			}
			continue
		}

		slog.Info("snapshot succeeded", "jobId", jobID)
		payload := models.SnapshotCompleted{JobID: jobID, Service: "inventory", Status: "completed"}
		slog.Info("about to publish", "jobId", jobID, "payload", payload)

		err = kafkautil.PublishJSON(context.Background(), completedWriter, jobID, payload)
		if err != nil {
			slog.Error("FAILED to publish snapshot.completed", "jobId", jobID, "error", err)
		} else {
			slog.Info("successfully published snapshot.completed", "jobId", jobID)
		}
	}
}

func main() {
	cfg := config.Load("inventory-service", "8082")

	http.HandleFunc("/health", healthHandler)

	go consumeBackupRequests(cfg)

	slog.Info("inventory-service starting", "port", cfg.Port)
	http.ListenAndServe(":"+cfg.Port, nil)
}
