package main

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/AzharTirimdi/backup-orchestrator/common/config"
	"github.com/AzharTirimdi/backup-orchestrator/common/kafkautil"
	"github.com/AzharTirimdi/backup-orchestrator/common/models"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("orders-service is healthy"))
}

func consumeBackupRequests(cfg config.Config) {
	slog.Info("orders-service : backup request consumer goroutine started", "broker", cfg.KafkaBroker)

	reader := kafkautil.NewReader(cfg.KafkaBroker, models.TopicBackupRequested, "orders-service-group")
	defer reader.Close()

	writer := kafkautil.NewWriter(cfg.KafkaBroker, models.TopicSnapshotCompleted)
	defer writer.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Error("error reading backup.requested", "error", err)
			continue
		}

		jobID := string(msg.Key)
		slog.Info("received backup request", "jobId", jobID)
		slog.Info("taking snapshot", "jobId", jobID)

		payload := models.SnapshotCompleted{JobID: jobID, Service: "orders", Status: "completed"}

		slog.Info("about to publish", "jobId", jobID, "payload", payload)

		err = kafkautil.PublishJSON(context.Background(), writer, jobID, payload)
		if err != nil {
			slog.Error("FAILED to publish snapshot.completed", "jobId", jobID, "error", err)
		} else {
			slog.Info("successfully published snapshot.completed", "jobId", jobID)
		}
	}
}

func consumeRollbacks(cfg config.Config) {
	reader := kafkautil.NewReader(cfg.KafkaBroker, models.TopicRollbackTriggered, "orders-service-group")
	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			slog.Error("error reading rollback.triggered", "error", err)
			continue
		}
		jobID := string(msg.Key)
		slog.Warn("ROLLBACK - undoing snapshot", "jobId", jobID)
	}
}

func main() {
	cfg := config.Load("orders-service", "8081")

	http.HandleFunc("/health", healthHandler)

	go consumeBackupRequests(cfg)
	go consumeRollbacks(cfg)

	slog.Info("orders-service starting", "port", cfg.Port)
	http.ListenAndServe(":"+cfg.Port, nil)
}
